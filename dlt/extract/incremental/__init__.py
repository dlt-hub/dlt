from copy import copy
from typing import (
    Generic,
    ClassVar,
    Any,
    List,
    Optional,
    Type,
    Dict,
    FrozenSet,
    Union,
    Literal,
    Tuple,
    cast,
)
from datetime import datetime  # noqa: I251
import inspect
from functools import wraps

from dlt.common import logger
from dlt.common.pendulum import pendulum, ensure_pendulum_dt
from dlt.common.time import to_py_datetime
from dlt.common.data_types.typing import TDataType
from dlt.common.exceptions import (
    PipelineStateNotAvailable,
    SourceSectionNotAvailable,
    ValueErrorWithKnownValues,
)
from dlt.common.libs import is_arrow_object, is_pandas_frame, is_polars_frame
from dlt.common.jsonpath import compile_path, extract_simple_field_name
from dlt.common.typing import (
    TDataItem,
    TDataItems,
    TFun,
    TSortOrder,
    get_args,
    extract_inner_type,
    get_generic_type_argument_from_instance,
    is_optional_type,
    is_subclass,
    TColumnNames,
    TypedDict,
    resolve_single_annotation,
    Self,
)
from dlt.common.configuration import configspec, ConfigurationValueError
from dlt.common.configuration.specs import BaseConfiguration
from dlt.common.data_types.type_helpers import (
    coerce_from_date_types,
    py_type_to_sc_type,
)
from dlt.common.data_writers.writers import count_rows_in_items
from dlt.common.utils import get_callable_name, simple_repr, without_none
from dlt.common.incremental.typing import (
    IncrementalColumnState,
    TCursorValue,
    LastValueFunc,
    OnCursorValueMissing,
    IncrementalArgs,
    TIncrementalRange,
)

from dlt.extract.exceptions import IncrementalUnboundError
from dlt.extract.incremental.exceptions import (
    ExternalSchedulerNotAvailable,
    IncrementalCursorPathMissing,
    IncrementalPrimaryKeyMissing,
    JoinSchedulerError,
)
from dlt.extract.incremental.context import TimeIntervalContext, get_interval_context
from dlt.extract.items import HintsMeta, SupportsPipe, TTableHintTemplate
from dlt.extract.items_transform import ItemTransform
from dlt.extract.state import resource_state
from dlt.extract.utils import (
    digest_dedup_value,
    has_legacy_dedup_hashes,
    resolve_column_value,
)
from dlt.extract.incremental.transform import (
    JsonIncremental,
    ArrowIncremental,
    ModelIncremental,
    IncrementalTransform,
)
from dlt.extract.incremental.lag import apply_lag_with_suppression

from dlt.common.libs.sqlglot import sge as exp


class IncrementalMetricsRow(TypedDict, total=False):
    unfiltered_items_count: int
    unfiltered_batches_count: int
    initial_unique_hashes_count: int
    final_unique_hashes_count: int


class IncrementalCustomMetrics(TypedDict, total=False):
    incremental: List[IncrementalMetricsRow]


ARGS_WITH_DEFAULTS = frozenset(
    ("last_value_func", "on_cursor_value_missing", "range_start", "range_end")
)
"""`Incremental` args with non-`None` defaults, `merge` overrides them only when set explicitly"""


@configspec
class Incremental(
    ItemTransform[TDataItem, IncrementalCustomMetrics], BaseConfiguration, Generic[TCursorValue]
):
    """Adds incremental extraction for a resource by storing a cursor value in persistent state.

    The cursor could for example be a timestamp for when the record was created and you can use this to load only
    new records created since the last run of the pipeline.

    To use this the resource function should have an argument either type annotated with `Incremental` or a default `Incremental` instance.
    For example:

    >>> @dlt.resource(primary_key='id')
    >>> def some_data(created_at=dlt.sources.incremental('created_at', '2023-01-01T00:00:00Z'):
    >>>    yield from request_data(created_after=created_at.last_value)

    When the resource has a `primary_key` specified this is used to deduplicate overlapping items with the same cursor value.

    Alternatively you can use this class as transform step and add it to any resource. For example:
    >>> @dlt.resource
    >>> def some_data():
    >>>     last_value = dlt.sources.incremental.from_existing_state("some_data", "item.ts")
    >>>     ...
    >>>
    >>> r = some_data().add_step(dlt.sources.incremental("item.ts", initial_value=now, primary_key="delta"))
    >>> info = p.run(r, destination="duckdb")

    Args:
        cursor_path: The name or a JSON path to a cursor field. Uses the same names of fields as in your JSON document, before they are normalized to store in the database.
        initial_value: Optional value used for `last_value` when no state is available, e.g. on the first run of the pipeline. If not provided `last_value` will be `None` on the first run.
        last_value_func: Callable used to determine which cursor value to save in state. It is called with a list of the stored state value and all cursor vals from currently processing items. Default is `max`
        primary_key: Optional primary key used to deduplicate data. If not provided, a primary key defined by the resource will be used. Pass a tuple to define a compound key. Pass empty tuple to disable unique checks
        end_value: Optional value used to load a limited range of records between `initial_value` and `end_value`.
            Use in conjunction with `initial_value`, e.g. load records from given month `incremental(initial_value="2022-01-01T00:00:00Z", end_value="2022-02-01T00:00:00Z")`
            Note, when this is set the incremental filtering is stateless and `initial_value` always supersedes any previous incremental value in state.
        row_order: Declares that data source returns rows in descending (desc) or ascending (asc) order as defined by `last_value_func`. If row order is know, Incremental class
                    is able to stop requesting new rows by closing pipe generator. This prevents getting more data from the source. Defaults to None, which means that
                    row order is not known.
        allow_external_schedulers: If set to True, allows dlt to look for external schedulers from which it will take "initial_value" and "end_value" resulting in loading only
            specified range of data. Currently Airflow scheduler is detected: "data_interval_start" and "data_interval_end" are taken from the context and passed Incremental class.
            The values passed explicitly to Incremental will be ignored.
            Note that if logical "end date" is present then also "end_value" will be set which means that resource state is not used and exactly this range of date will be loaded
            Defaults to None in which case the runtime may enable it via `TimeIntervalContext`. Set to False to opt out unconditionally.
        on_cursor_value_missing: Specify what happens when the cursor_path does not exist in a record or a record has `None` at the cursor_path: raise, include, exclude
        lag: Optional value used to define a lag or attribution window. Interpreted as seconds for datetime cursors and as days for date cursors, as declared by the `Incremental` type argument or `initial_value`. For other types, it uses the + or - operator depending on the last_value_func.
        range_start: Decide whether the incremental filtering range is `open` or `closed` on the start value side. Default is `closed`.
            Setting this to `open` means that items with the same cursor value as the last value from the previous run (or `initial_value`) are excluded from the result.
            The `open` range disables deduplication logic so it can serve as an optimization when you know cursors don't overlap between pipeline runs.
        range_end: Decide whether the incremental filtering range is `open` or `closed` on the end value side. Default is `open` (exact `end_value` is excluded).
            Setting this to `closed` means that items with the exact same cursor value as the `end_value` are included in the result.
    """

    # this is config/dataclass so declare members
    cursor_path: str = None
    # TODO: Support typevar here
    initial_value: Optional[Any] = None
    end_value: Optional[Any] = None
    row_order: Optional[TSortOrder] = None
    allow_external_schedulers: Optional[bool] = None
    on_cursor_value_missing: OnCursorValueMissing = "raise"
    lag: Optional[float] = None
    duplicate_cursor_warning_threshold: ClassVar[int] = 200
    range_start: TIncrementalRange = "closed"
    range_end: TIncrementalRange = "open"

    # incremental acting as empty
    EMPTY: ClassVar["Incremental[Any]"] = None
    placement_affinity: ClassVar[float] = 1  # stick to end

    def __init__(
        self,
        cursor_path: str = None,
        initial_value: Optional[TCursorValue] = None,
        last_value_func: Optional[Union[LastValueFunc[TCursorValue], Literal["min", "max"]]] = None,
        primary_key: Optional[TTableHintTemplate[TColumnNames]] = None,
        end_value: Optional[TCursorValue] = None,
        row_order: Optional[TSortOrder] = None,
        allow_external_schedulers: Optional[bool] = None,
        on_cursor_value_missing: Optional[OnCursorValueMissing] = None,
        lag: Optional[float] = None,
        range_start: Optional[TIncrementalRange] = None,
        range_end: Optional[TIncrementalRange] = None,
    ) -> None:
        # make sure that path is valid
        if cursor_path:
            compile_path(cursor_path)
        self.cursor_path = cursor_path
        self._explicit_args: FrozenSet[str] = frozenset(
            name
            for name, value in (
                ("last_value_func", last_value_func),
                ("on_cursor_value_missing", on_cursor_value_missing),
                ("range_start", range_start),
                ("range_end", range_end),
            )
            if value is not None
        )
        """Args from `ARGS_WITH_DEFAULTS` that were passed explicitly"""
        if last_value_func is None:
            last_value_func = max
        on_cursor_value_missing = on_cursor_value_missing or "raise"
        range_start = range_start or "closed"
        range_end = range_end or "open"
        if isinstance(last_value_func, str):
            if last_value_func == "min":
                last_value_func = min
            elif last_value_func == "max":
                last_value_func = max
            else:
                raise ValueError(
                    f"Unknown `{last_value_func=:}` passed as string. Provide a"
                    " callable to use a custom function."
                )
        self.last_value_func = last_value_func
        self.initial_value = initial_value
        """Initial value of last_value"""
        self.end_value = end_value
        self._start_value: Optional[TCursorValue] = initial_value
        """Value of last_value at the beginning of current pipeline run"""
        self.resource_name: Optional[str] = None
        # TODO: deprecate primary_key, use deduplication_key
        self._primary_key: Optional[TTableHintTemplate[TColumnNames]] = primary_key
        self.row_order = row_order
        self.allow_external_schedulers = allow_external_schedulers
        if on_cursor_value_missing not in ["raise", "include", "exclude"]:
            raise ValueErrorWithKnownValues(
                "on_cursor_value_missing", on_cursor_value_missing, ["raise", "include", "exclude"]
            )

        self.on_cursor_value_missing = on_cursor_value_missing

        self._cached_state: IncrementalColumnState = None
        """State dictionary cached on first access"""
        self._cached_state_start_value: TCursorValue = None
        """Start value to be written to cached state if data arrives"""

        self.lag = lag
        super().__init__(lambda x: x)  # TODO:

        self.end_out_of_range: bool = False
        """Becomes true on the first item that is out of range of `end_value`. I.e. when using `max` function this means a value that is equal or higher"""
        self.start_out_of_range: bool = False
        """Becomes true on the first item that is out of range of `start_value`. I.e. when using `max` this is a value that is lower than `start_value`"""

        self._transformers: Dict[Type[IncrementalTransform], IncrementalTransform] = {}
        self._bound_pipe: SupportsPipe = None
        """Bound pipe"""
        self.range_start = range_start
        self.range_end = range_end
        self._incremental_metrics: IncrementalMetricsRow = {
            "unfiltered_items_count": 0,
            "unfiltered_batches_count": 0,
            "initial_unique_hashes_count": 0,
            "final_unique_hashes_count": 0,
        }
        self._custom_metrics: IncrementalCustomMetrics = {
            "incremental": [self._incremental_metrics],
        }
        self._dedup_key_from_hints: Optional[bool] = False if primary_key is not None else None
        """Tells if dedup key was set from resource hints, to prevent overrides of directly set values"""
        self._advanced: bool = False
        """If true, stops processing further rows"""
        self._current_last_value: Any = None

    @property
    def primary_key(self) -> Optional[TTableHintTemplate[TColumnNames]]:
        return self._primary_key

    @primary_key.setter
    def primary_key(self, value: str) -> None:
        # set deduplication key directly
        self.set_deduplication_key(value, from_hints=False)

    def set_deduplication_key(
        self, value: Optional[TTableHintTemplate[TColumnNames]], from_hints: bool
    ) -> None:
        """Set deduplication key. Manage priority with `from_hints` flag so values coming
        from hints never overwrite values set directly"""
        # do not allow to set primary key is it is being set from resource hints
        # but was already set directly on incremental
        if from_hints and self._dedup_key_from_hints is False:
            return
        # set key in incremental and data type transformers
        self._primary_key = value
        self._dedup_key_from_hints = from_hints
        if self._transformers:
            for transform in self._transformers.values():
                transform.primary_key = value

    @classmethod
    def from_existing_state(
        cls, resource_name: str, cursor_path: str
    ) -> "Incremental[TCursorValue]":
        """Create Incremental instance from existing state."""
        state = Incremental._get_state(resource_name, cursor_path)
        i = cls(cursor_path, state["initial_value"])
        i.resource_name = resource_name
        return i

    def merge(self, other: "Incremental[TCursorValue]") -> "Incremental[TCursorValue]":
        """Create a new incremental instance which merges the two instances.
        Only properties which are not `None` from `other` override the current instance properties.
        Properties with defaults (`ARGS_WITH_DEFAULTS`) override only when set explicitly in `other`.

        This supports use cases with partial overrides, such as:
        >>> def my_resource(updated=incremental('updated', initial_value='1970-01-01'))
        >>>     ...
        >>>
        >>> my_resource(updated=incremental(initial_value='2023-01-01', end_value='2023-02-01'))
        """
        # func, resource name and primary key are not part of the dict
        kwargs = dict(
            self,
            last_value_func=self.last_value_func,
            primary_key=self._primary_key,
            lag=self.lag,
        )
        other_explicit = other._explicit_fields()
        for key, value in dict(
            other,
            last_value_func=other.last_value_func,
            primary_key=other._primary_key,
            lag=other.lag,
        ).items():
            if value is None or (key in ARGS_WITH_DEFAULTS and key not in other_explicit):
                continue
            kwargs[key] = value
        # preserve Generic param information
        if hasattr(self, "__orig_class__"):
            constructor = self.__orig_class__
        else:
            constructor = (
                other.__orig_class__ if hasattr(other, "__orig_class__") else other.__class__
            )
        constructor = extract_inner_type(constructor)
        merged = constructor(**kwargs)
        # the constructor got all args so it marked all of them as explicit
        merged._explicit_args = self._explicit_fields() | other_explicit
        merged.resource_name = self.resource_name
        if other.resource_name:
            merged.resource_name = other.resource_name
        if other._dedup_key_from_hints is not None:
            merged._dedup_key_from_hints = other._dedup_key_from_hints
        # _advanced and _current_last_value are per-bind, set by bind() — not copied
        merged.__is_resolved__ = other.__is_resolved__
        merged.__exception__ = other.__exception__
        return merged  # type: ignore

    def _explicit_fields(self) -> FrozenSet[str]:
        """Args set explicitly in `__init__` or by config resolution."""
        return self._explicit_args.union(self.__resolved_fields_set__ or ())

    def copy(self, with_transient_state: bool = False) -> "Incremental[TCursorValue]":
        """Creates a copy of this incremental with the same configuration.

        The copy is never bound to a pipe. By default it also carries no transient state.

        Args:
            with_transient_state (bool): When `True`, also copy the transient state (the cached
                state, `start_value` and last value) so the copy resolves the same range. The
                copy owns its state and evolves it independently. Defaults to `False`.

        Returns:
            Incremental[TCursorValue]: The copied instance.
        """
        # merge copies the configured fields (including resource_name), never the bound pipe
        new = self.merge(self)
        if with_transient_state:
            try:
                state = self._cached_state if self._cached_state is not None else self.get_state()
                new._cached_state = copy(state)
                new._current_last_value = self._current_last_value
                new._start_value = self._start_value
            except (IncrementalUnboundError, SourceSectionNotAvailable, PipelineStateNotAvailable):
                pass
        return new

    def with_cursor(self, cursor: str) -> "Incremental[TCursorValue]":
        """Creates a copy of this incremental that reads a different cursor.

        The copy carries the runtime state (see `copy`), so it filters on `cursor` using the
        same range and evolves its own state independently.

        Args:
            cursor (str): Cursor path (column name or JSONPath) for the copy.

        Returns:
            Incremental[TCursorValue]: The copy reading from `cursor`.
        """
        new = self.copy(with_transient_state=True)
        new.cursor_path = cursor
        return new

    def advance(self, last_value: TCursorValue) -> Self:
        """Set the range end to `last_value` and passes rows through unfiltered.

        Use when the range was already applied elsewhere, ie. pushed down to SQL. A `None`
        value leaves the range as is and only disables filtering.

        Args:
            last_value (TCursorValue): The value to set the range end to.

        Returns:
            Incremental[TCursorValue]: This instance, so calls can be chained.
        """
        if last_value is not None:
            self._current_last_value = last_value
            if self._cached_state is not None:
                self._cached_state["last_value"] = last_value
                if self.end_value is None and self.is_unique_cursor():
                    self._cached_state["unique_hashes"] = [self.cursor_value_hash(last_value)]
                else:
                    self._cached_state["unique_hashes"] = []
        self._advanced = True
        return self

    def is_unique_cursor(self) -> bool:
        """True when the primary key is exactly the cursor column, so cursor values are unique."""
        pk = self.primary_key
        if not pk or callable(pk):
            return False
        cursor = self.get_cursor_column_name()
        if not cursor:
            return False
        return ([pk] if isinstance(pk, str) else list(pk)) == [cursor]

    def cursor_value_hash(self, value: Any, legacy: bool = False) -> str:
        """Dedup hash of a cursor value, `legacy` matches hashes written before 1.29"""
        if self.is_unique_cursor():
            # hash the shape the row transforms hash: a sequence primary key yields a list
            cursor = self.get_cursor_column_name()
            value = resolve_column_value(self.primary_key, {cursor: value})
        return digest_dedup_value(value, legacy)

    def unique_boundary_consumed(self) -> bool:
        """True when state marks the row at `last_value` as already loaded."""
        # a non-unique cursor never records the boundary row, so it is never known-consumed
        if not self.is_unique_cursor():
            return False

        state = self._cached_state
        if not state or not state.get("unique_hashes"):
            return False
        hashes = state["unique_hashes"]
        return (
            self.cursor_value_hash(state["last_value"], has_legacy_dedup_hashes(hashes)) in hashes
        )

    def get_cursor_column_name(self) -> Optional[str]:
        """Return the name of the cursor column if the cursor path resolves to a single column"""
        return extract_simple_field_name(self.cursor_path)

    def get_current_range(
        self, apply_lag: bool = True
    ) -> Tuple[Optional[TCursorValue], Optional[TCursorValue]]:
        """Resolve current `(start, end)` cursor range based on internal incremental state

        Args:
            apply_lag (bool): When True, the returned `start` is the lag-adjusted
                `start_value` set by `bind()`. When False, the raw `start_value`
                persisted in cached state is returned.

        Returns:
            Tuple[Optional[TCursorValue], Optional[TCursorValue]]: `(start, end)` range.
                Datetime bounds respect the declared or inferred cursor type.
        """
        # end: explicit end_value beats the last value of the cursor
        end = self.end_value
        # an advanced cursor sets the end via _current_last_value, even when unbound
        if end is None and self._current_last_value is not None:
            end = self._get_last_value()
        start: Optional[TCursorValue] = None
        try:
            s = self._cached_state or self.get_state()
            if apply_lag:
                # lag was applied in bind()
                start = self._start_value
            else:
                # raw start as persisted into state by bind()
                start = s.get("start_value")
        except (IncrementalUnboundError, SourceSectionNotAvailable, PipelineStateNotAvailable):
            # unbound: no state to read from. lag needs a live last_value to step
            # back from — there is none — so it is a no-op here regardless of self.lag
            start = self.initial_value
        return self._public_cursor_value(start), self._public_cursor_value(end)

    def on_resolved(self) -> None:
        compile_path(self.cursor_path)
        if self.end_value is not None and self.initial_value is None:
            raise ConfigurationValueError(
                "Incremental `end_value` was specified without `initial_value`. "
                "`initial_value` is required when using `end_value`."
            )
        # Ensure end value is "higher" than initial value
        try:
            if (
                self.end_value is not None
                and self.last_value_func([self.end_value, self.initial_value]) != self.end_value
            ):
                if self.last_value_func in (min, max):
                    adject = "higher" if self.last_value_func is max else "lower"
                    msg = (
                        f"Incremental `initial_value={self.initial_value}` is {adject} than"
                        f" `end_value={self.end_value}`. `end_value` must be {adject} than"
                        " `initial_value`."
                    )
                else:
                    msg = (
                        f"Incremental `initial_value={self.initial_value}` is greater than"
                        f" `end_value={self.end_value}` as determined by the custom"
                        " `last_value_func`. The result of"
                        f" `{get_callable_name(self.last_value_func)}([end_value, initial_value])`"
                        " must equal `end_value`"
                    )
                raise ConfigurationValueError(msg)
        except ConfigurationValueError:
            raise
        except Exception as exc:
            raise ConfigurationValueError(
                f"Incremental `initial_value={self.initial_value}` and `end_value={self.end_value}`"
                " are not comparable. Make sure they are of the same type and tz-awareness: "
                + str(exc)
            ) from exc

    def parse_native_representation(self, native_value: Any) -> None:
        if isinstance(native_value, Incremental):
            if self is self.EMPTY:
                raise ValueError("Trying to resolve EMPTY Incremental")
            if native_value is self.EMPTY:
                raise ValueError(
                    "Do not use `EMPTY` Incremental as default or explicit values. "
                    "Pass `None` to reset an incremental."
                )
            merged = self.merge(native_value)
            # copy all config fields so fields added later are not left out
            for key, value in merged.items():
                setattr(self, key, value)
            self.last_value_func = merged.last_value_func
            self.resource_name = merged.resource_name
            self._primary_key = merged._primary_key
            self._dedup_key_from_hints = merged._dedup_key_from_hints
            self._explicit_args = merged._explicit_args
            # also copy the orig class to preserve cursor type
            if constructor := getattr(self, "__orig_class__", None):
                pass
            elif constructor := getattr(native_value, "__orig_class__", None):
                pass
            if constructor is not None:
                self.__orig_class__ = constructor
        else:  # TODO: Maybe check if callable(getattr(native_value, '__lt__', None))
            # Passing bare value `incremental=44` gets parsed as initial_value
            self.initial_value = native_value

    def _apply_init_value(self, init_value: Any = None) -> None:
        # Incremental is a Mapping, base class would copy fields with `update` and drop explicit args
        if isinstance(init_value, Incremental):
            self.parse_native_representation(init_value)
        else:
            super()._apply_init_value(init_value)

    def as_dict_nondefault(self) -> Dict[str, Any]:
        """Gets non-default config values and values set explicitly, even if equal to defaults"""
        nondefault = super().as_dict_nondefault()
        nondefault.update({key: self[key] for key in self._explicit_fields() if key in self})
        return nondefault

    def get_state(self) -> IncrementalColumnState:
        """Returns or creates an Incremental state for a particular cursor column

        If end_value is set, a mock state is created that will be discarded after extract step
        Otherwise state is taken from current pipeline and will be persisted in it
        """
        if self.end_value is not None:
            # End value uses mock state. We don't want to write it.
            return {
                "initial_value": self.initial_value,
                "last_value": self.initial_value,
                "unique_hashes": [],
                "start_value": self.initial_value,
            }

        if not self.resource_name:
            raise IncrementalUnboundError(self.cursor_path)

        bound_state = Incremental._get_state(self.resource_name, self.cursor_path)
        if len(bound_state) == 0:
            # set the default like this, setdefault evaluates the default no matter if it is needed or not. and our default is heavy
            bound_state.update(
                {
                    "initial_value": self.initial_value,
                    "last_value": self.initial_value,
                    "unique_hashes": [],
                    "start_value": self.initial_value,
                }
            )
        return bound_state

    @staticmethod
    def _get_state(resource_name: str, cursor_path: str) -> IncrementalColumnState:
        """Retrieve the state from currently active pipeline"""
        state: IncrementalColumnState = (
            resource_state(resource_name).setdefault("incremental", {}).setdefault(cursor_path, {})
        )
        # if state params is empty
        return state

    def _public_cursor_value(self, value: Optional[TCursorValue]) -> Optional[TCursorValue]:
        """Restore datetime values to the declared or inferred cursor type."""
        if isinstance(value, datetime):
            cursor_type = self.get_incremental_value_type()
            if cursor_type is pendulum.DateTime:
                return cast(TCursorValue, ensure_pendulum_dt(value))
            if cursor_type is datetime:
                return cast(TCursorValue, to_py_datetime(value))
        return value

    @property
    def start_value(self) -> Optional[TCursorValue]:
        """Cursor value at binding, respecting the cursor's datetime type."""
        return self._public_cursor_value(self._start_value)

    @start_value.setter
    def start_value(self, value: Optional[TCursorValue]) -> None:
        self._start_value = value

    @property
    def last_value(self) -> Optional[TCursorValue]:
        """Current cursor value, respecting the cursor's datetime type."""
        return self._public_cursor_value(self._get_last_value())

    def _get_last_value(self) -> Optional[TCursorValue]:
        # if incremental advanced - return as is
        if self._current_last_value is not None:
            return self._current_last_value  # type: ignore[no-any-return]
        s = self._cached_state if self._cached_state is not None else self.get_state()
        return apply_lag_with_suppression(  # type: ignore[no-any-return]
            self.lag,
            self.last_value_func,
            self.initial_value,
            self.end_value,
            s["last_value"],
            self.resource_name,
            self.get_incremental_value_type(),
        )

    @property
    def unprocessed_values(self) -> set[Any]:
        unprocessed_ids = get_unprocessed_ids(self.initial_value)
        # hack because you need to store a cursor that is within the existing values
        self.last_value_func = lambda x: x
        self.initial_value = self.initial_value[0]
        return set(unprocessed_ids)

    def _transform_item(
        self, transformer: IncrementalTransform, row: TDataItem
    ) -> Optional[TDataItem]:
        row, self.start_out_of_range, self.end_out_of_range = transformer(row)
        # if we know that rows are ordered we can close the generator automatically
        # mind that closing pipe will not immediately close processing. it only closes the
        # generator so this page will be fully processed
        # TODO: we cannot close partially evaluated transformer gen. to implement that
        # we'd need to pass the source gen along with each yielded item and close this particular gen
        # NOTE: with that implemented we could implement add_limit as a regular transform having access to gen
        if self.can_close() and not self._bound_pipe.has_parent:
            self._bound_pipe.close()
        return row

    def get_incremental_value_type(self) -> Type[Any]:
        """Infers the type of incremental value from a class of an instance if those preserve the Generic arguments information."""
        return get_generic_type_argument_from_instance(self, self.initial_value)

    def _join_external_scheduler(self, ctx: TimeIntervalContext) -> None:
        """Joins external scheduler interval from TimeIntervalContext."""

        interval = ctx.interval
        if interval is None:
            raise ExternalSchedulerNotAvailable(self.resource_name)

        param_type = self.get_incremental_value_type()

        if param_type is Any:
            raise JoinSchedulerError(
                self.resource_name,
                "Could not find the Python data type of Incremental class participating in external"
                " schedule. Please add type hint when declaring incremental argument in your"
                " resource or pass default value or initial_value from which the type can be"
                " inferred.",
            )

        time_coercable_types: Tuple[TDataType, ...] = ("timestamp", "date", "double", "bigint")

        data_type = py_type_to_sc_type(param_type)
        if data_type not in time_coercable_types:
            if data_type == "text":
                str_info = (
                    " Please convert your cursor field from str to datetime using ie. add_map"
                    " on resource. dlt "
                    "will not coerce cursor fields to datetime automatically for comparison. "
                )
            else:
                str_info = ""
            raise JoinSchedulerError(
                self.resource_name,
                "Declared data type of Incremental class must be safely coercable to"
                f" datetime so they can be compared.{str_info}"
                f"Incremental data type is {data_type}, coercable data types are"
                f" {time_coercable_types}. ",
            )

        # save configured range before overwriting with scheduler values
        configured_initial = self.initial_value
        configured_end = self.end_value

        try:
            start, end = interval

            self.initial_value = coerce_from_date_types(data_type, start)
            self.end_value = coerce_from_date_types(data_type, end)  # end_value must be set

            # adapt scheduler values tz-awareness to match configured range
            if configured_initial is not None and isinstance(self.initial_value, datetime):
                self.initial_value = IncrementalTransform._adapt_timezone(
                    configured_initial, self.initial_value, "initial_value", self.resource_name
                )
            if configured_end is not None and isinstance(self.end_value, datetime):
                self.end_value = IncrementalTransform._adapt_timezone(
                    configured_end, self.end_value, "end_value", self.resource_name
                )

            # clip scheduler range against configured initial/end values using last_value_func
            # same pattern as lag.apply_lag: func((a, b)) == a means a "wins"
            if configured_initial is not None:
                if (
                    self.last_value_func((configured_initial, self.initial_value))
                    == configured_initial
                ):
                    self.initial_value = configured_initial
            if configured_end is not None:
                if self.last_value_func((configured_end, self.end_value)) == self.end_value:
                    self.end_value = configured_end

            logger.info(
                f"Joined external scheduler: initial value: {self.initial_value},"
                f" end value: {self.end_value} (raw: {start}, {end})"
            )
        except (TypeError, ValueError) as ex:
            raise JoinSchedulerError(
                self.resource_name,
                "Could not coerce external scheduler dates into last value type"
                f" {param_type}. ({ex})",
            ) from ex

    def bind(self, pipe: SupportsPipe) -> "Incremental[TCursorValue]":
        """Called by pipe just before evaluation"""
        # bind the resource/pipe name
        if self.is_partial():
            raise IncrementalCursorPathMissing(pipe.name, None, None)
        self.resource_name = pipe.name
        self._bound_pipe = pipe
        self._current_last_value = None
        self._cached_state = None
        self._advanced = False
        ctx = get_interval_context()
        if self.allow_external_schedulers is not None:
            should_join = self.allow_external_schedulers
        else:
            should_join = bool(ctx.allow_external_schedulers)
        if should_join:
            self._join_external_scheduler(ctx)
        # cache state
        self._cached_state = self.get_state()
        # set start value from last value, in case of a new state those are equal
        self.start_value = self._get_last_value()
        logger.info(
            f"Bind incremental on {self.resource_name} with initial_value: {self.initial_value},"
            f" start_value: {self.start_value}, end_value: {self.end_value}, func:"
            f" {get_callable_name(self.last_value_func)}, row_order: {self.row_order}, on_missing:"
            f" {self.on_cursor_value_missing}, range_start: {self.range_start}, range_end:"
            f" {self.range_end}"
        )
        # save existing last value as future start value that will be used only
        # if last value really advances
        self._cached_state_start_value = self._cached_state["last_value"]
        # Clear transforms so we get new instances
        self._transformers.clear()
        return self

    def can_close(self) -> bool:
        """Checks if incremental is out of range and can be closed.

        Returns true only when `row_order` was set and
        1. results are ordered ascending and are above the range end (end_value)
        2. results are ordered descending and are below or equal the range start (start_value)
        """
        # ordered ascending, check if we cross the range end
        return (
            self.row_order == "asc"
            and self.end_out_of_range
            or self.row_order == "desc"
            and self.start_out_of_range
        )

    @classmethod
    def ensure_instance(cls, value: "TIncrementalConfig") -> "Incremental[TCursorValue]":
        if isinstance(value, Incremental):
            return value
        return cls(**value)

    def __repr__(self) -> str:
        kwargs = {
            "cursor_path": self.cursor_path,
            "initial_value": self.initial_value,
            "end_value": self.end_value,
            "last_value_func": get_callable_name(self.last_value_func),
            "primary_key": self._primary_key,
            "lag": self.lag,
            "range_start": None if self.range_start == "closed" else self.range_start,
            "range_end": None if self.range_end == "open" else self.range_end,
            "on_cursor_value_missing": (
                None if self.on_cursor_value_missing == "raise" else self.on_cursor_value_missing
            ),
            "resource_name": self.resource_name,
        }
        return simple_repr("dlt.sources.incremental", **without_none(kwargs))

    def __str__(self) -> str:
        return self.__repr__()

    def _make_or_get_transformer(self, cls: Type[IncrementalTransform]) -> IncrementalTransform:
        if transformer := self._transformers.get(cls):
            return transformer
        transformer = self._transformers[cls] = cls(
            self.resource_name,
            self.cursor_path,
            self.initial_value,
            self._start_value,
            self.end_value,
            self.last_value_func,
            self._primary_key,
            set(self._cached_state["unique_hashes"]),
            self.on_cursor_value_missing,
            self.lag,
            self.range_start,
            self.range_end,
        )
        # ModelIncremental needs a back-reference so it can auto-apply
        # `relation.incremental(self)` when the user yields a bare relation.
        if isinstance(transformer, ModelIncremental):
            transformer._incremental = self
        return transformer

    def _get_transform(self, items: TDataItems) -> IncrementalTransform:
        """Gets transform implementation that handles particular data item type"""
        # Lazy import to avoid failure with a partially-initialised
        # `dlt.extract` during dlt startup.
        # TODO: we should consider creating a registry for transforms
        from dlt.dataset.relation import Relation

        # assume list is all of the same type
        for item in items if isinstance(items, list) else [items]:
            if is_arrow_object(item) or is_pandas_frame(item) or is_polars_frame(item):
                return self._make_or_get_transformer(ArrowIncremental)
            elif isinstance(item, Relation):
                return self._make_or_get_transformer(ModelIncremental)
            return self._make_or_get_transformer(JsonIncremental)
        return self._make_or_get_transformer(JsonIncremental)

    def __call__(self, rows: TDataItems, meta: Any = None) -> Optional[TDataItems]:
        # the extractor applies hints after this step, rows must be hashed with the key they bring
        if isinstance(meta, HintsMeta) and not meta.create_table_variant:
            if (primary_key := meta.hints.get("primary_key")) is not None:
                self.set_deduplication_key(primary_key, from_hints=True)
        # NOTE: we also forward empty lists, so special empty list types are preserved
        # example: MaterializedEmptyList
        if rows is None or (isinstance(rows, list) and len(rows) == 0):
            return rows

        # collect metrics
        self._incremental_metrics["unfiltered_items_count"] += count_rows_in_items(rows)
        self._incremental_metrics["unfiltered_batches_count"] += 1

        if self._advanced:
            return rows

        transformer = self._get_transform(rows)
        if isinstance(rows, list):
            rows = [
                item
                for item in (self._transform_item(transformer, row) for row in rows)
                if item is not None
            ]
            # return None if fully consumed like FilterItem (Incremental is just a very complicated FilterItem)
            if len(rows) == 0:
                rows = None
        else:
            rows = self._transform_item(transformer, rows)

        cached_state = self._cached_state
        # ensure last_value maintains forward-only progression when lag is applied
        if self.lag and (cached_last_value := cached_state.get("last_value")) is not None:
            transformer.last_value = self.last_value_func(
                (transformer.last_value, cached_last_value)
            )
        # writing back state
        self._current_last_value = cached_state["last_value"] = transformer.last_value
        if rows is not None:
            cached_state["start_value"] = self._cached_state_start_value

        if transformer.boundary_deduplication:
            # compute hashes for new last rows
            # NOTE: object transform uses last_rows to pass rows to dedup, arrow computes
            #  hashes directly
            unique_hashes = {
                unique_hash
                for row in transformer.last_rows
                if (
                    unique_hash := transformer.compute_unique_value(
                        row, self.primary_key, transformer.unique_hashes_legacy
                    )
                )
                is not None
            }
            initial_hash_list = cached_state.get("unique_hashes")
            initial_hash_count = len(initial_hash_list) if initial_hash_list else 0
            self._incremental_metrics["initial_unique_hashes_count"] = initial_hash_count

            # add directly computed hashes
            unique_hashes.update(transformer.unique_hashes)
            # keep hashes, not rows: the next page must not hash these rows again
            transformer.unique_hashes = unique_hashes
            transformer.last_rows = []
            # sorted: set order depends on the hash seed and can change the state in a new process
            cached_state["unique_hashes"] = sorted(unique_hashes)
            final_hash_count = len(cached_state["unique_hashes"])
            self._incremental_metrics["final_unique_hashes_count"] = final_hash_count

            self._check_duplicate_cursor_threshold(initial_hash_count, final_hash_count)
        else:
            cached_state["unique_hashes"] = []
        if rows is None and isinstance(meta, HintsMeta):
            # an empty list carries the hints of a filtered out page to the resource
            return []
        return rows

    def _check_duplicate_cursor_threshold(
        self, initial_hash_count: int, final_hash_count: int
    ) -> None:
        if initial_hash_count <= Incremental.duplicate_cursor_warning_threshold < final_hash_count:
            logger.warning(
                f"Large number of records ({final_hash_count}) sharing the same value of cursor"
                f" field '{self.cursor_path}' on resource '{self.resource_name}'. This can happen"
                " if the cursor field has a low resolution (e.g., only stores dates without"
                " times), causing many records to share the same cursor value. Consider using a"
                " cursor column with higher resolution to reduce the deduplication state size."
            )


Incremental.EMPTY = Incremental[Any]()
Incremental.EMPTY.__is_resolved__ = True

TIncrementalConfig = Union[Incremental[Any], IncrementalArgs]


class IncrementalResourceWrapper(ItemTransform[TDataItem, IncrementalCustomMetrics]):
    placement_affinity: ClassVar[float] = 1  # stick to end

    _incremental: Optional[Incremental[Any]] = None
    """Keeps the injectable incremental"""
    _from_hints: bool = False
    """If True, incremental was set explicitly from hints"""
    _resource_name: str = None

    def __init__(self) -> None:
        """Creates a wrapper over a resource function that accepts Incremental instance in its argument to perform incremental loading.

        The wrapper delays instantiation of the Incremental to the moment of actual execution and is currently used by `dlt.resource` decorator.
        The wrapper explicitly (via `resource_name`) parameter binds the Incremental state to a resource state.
        Note that wrapper implements `FilterItem` transform interface and functions as a processing step in the before-mentioned resource pipe.
        """
        self._primary_key: Optional[TTableHintTemplate[TColumnNames]] = None
        self.incremental_state: IncrementalColumnState = None
        self._allow_external_schedulers: bool = None
        self._bound_pipe: SupportsPipe = None

    @property
    def primary_key(self) -> Optional[TTableHintTemplate[TColumnNames]]:
        return self._primary_key

    @primary_key.setter
    def primary_key(self, value: Optional[TTableHintTemplate[TColumnNames]]) -> None:
        if self._incremental is not None:
            self._incremental.set_deduplication_key(value, from_hints=True)
            self._primary_key = self._incremental.primary_key
        else:
            self._primary_key = value

    def set_deduplication_key(
        self, value: Optional[TTableHintTemplate[TColumnNames]], from_hints: Literal[True]
    ) -> None:
        """Set deduplication key, wrapper is always called from resource so from_hints must be always True"""
        assert from_hints is True
        self.primary_key = value

    @staticmethod
    def should_wrap(sig: inspect.Signature) -> bool:
        return IncrementalResourceWrapper.get_incremental_arg(sig) is not None

    @staticmethod
    def get_incremental_arg(sig: inspect.Signature) -> Optional[inspect.Parameter]:
        incremental_param: Optional[inspect.Parameter] = None
        for p in sig.parameters.values():
            annotation = extract_inner_type(
                resolve_single_annotation(p.annotation, globalns=globals())
            )
            if is_subclass(annotation, Incremental) or isinstance(p.default, Incremental):
                incremental_param = p
                break
        return incremental_param

    @staticmethod
    def inject_implicit_incremental_arg(
        incremental: Optional[Union[Incremental[Any], "IncrementalResourceWrapper"]],
        sig: inspect.Signature,
        func_args: Tuple[Any],
        func_kwargs: Dict[str, Any],
        fallback: Optional[Incremental[Any]] = None,
    ) -> Tuple[Tuple[Any], Dict[str, Any], Optional[Incremental[Any]]]:
        """Inject the incremental instance into function arguments
        if the function has an incremental argument without default in its signature and it is not already set in the arguments.

        Returns:
            Tuple of the new args, kwargs and the incremental instance that was injected (if any)
        """
        if isinstance(incremental, IncrementalResourceWrapper):
            incremental = incremental.incremental
        if not incremental:
            if not fallback:
                return func_args, func_kwargs, None
            incremental = fallback
        incremental_param = IncrementalResourceWrapper.get_incremental_arg(sig)
        if incremental_param:
            bound_args = sig.bind_partial(*func_args, **func_kwargs)
            if not bound_args.arguments.get(incremental_param.name):
                bound_args.arguments[incremental_param.name] = incremental
                return bound_args.args, bound_args.kwargs, incremental
        return func_args, func_kwargs, None

    def wrap(self, sig: inspect.Signature, func: TFun) -> TFun:
        """Wrap the callable to inject an `Incremental` object configured for the resource."""
        incremental_param = self.get_incremental_arg(sig)
        assert incremental_param, "Please use `should_wrap` to decide if to call this function"

        @wraps(func)
        def _wrap(*args: Any, **kwargs: Any) -> Any:
            p = incremental_param
            assert p is not None
            new_incremental: Incremental[Any] = None
            bound_args = sig.bind(*args, **kwargs)

            # self._incremental is passed via apply_hints or via decorator
            # and it is used as explicit value if not provided by user
            if self._incremental and p.name not in bound_args.arguments:
                bound_args.arguments[p.name] = self._incremental

            if p.name in bound_args.arguments:
                explicit_value = bound_args.arguments[p.name]
                if explicit_value is Incremental.EMPTY or p.default is Incremental.EMPTY:
                    raise ValueError(
                        "Do not use `EMPTY` Incremental as default or explicit values. "
                        "Pass `None` to reset an incremental."
                    )
                elif isinstance(explicit_value, Incremental):
                    # Explicit Incremental instance is merged with default
                    # allowing e.g. to only update initial_value/end_value but keeping default cursor_path
                    if isinstance(p.default, Incremental):
                        new_incremental = p.default.merge(explicit_value)
                    else:
                        new_incremental = explicit_value.copy()
                elif isinstance(p.default, Incremental):
                    # Passing only initial value explicitly updates the default instance
                    new_incremental = p.default.copy()
                    new_incremental.initial_value = explicit_value
            elif isinstance(p.default, Incremental):
                new_incremental = p.default.copy()

            if (not new_incremental or new_incremental.is_partial()) and not self._incremental:
                if is_optional_type(p.annotation):
                    bound_args.arguments[p.name] = None  # Remove partial spec
                    return func(*bound_args.args, **bound_args.kwargs)
                raise ValueError(
                    f"`{p.name}` incremental argument has no default. Please wrap its typing in"
                    " `Optional[]` to allow no incremental"
                )
            # pass Generic information from annotation
            target = new_incremental or self._incremental
            if (
                target
                and not hasattr(target, "__orig_class__")
                and p.annotation
                and get_args(p.annotation)
            ):
                target.__orig_class__ = p.annotation

            # set the incremental only if not yet set or if it was passed explicitly
            # NOTE: the _incremental may be also set by applying hints to the resource see `set_template` in `DltResource`
            if (new_incremental and p.name in bound_args.arguments) or not self._incremental:
                self.set_incremental(new_incremental)
            if not self._incremental.is_resolved():
                self._incremental.resolve()
            # in case of transformers the bind will be called before this wrapper is set: because transformer is called for a first time late in the pipe
            if self._resource_name:
                # rebind internal _incremental from wrapper that already holds
                # instance of a Pipe
                self.bind(None)
            bound_args.arguments[p.name] = self._incremental
            return func(*bound_args.args, **bound_args.kwargs)

        return _wrap  # type: ignore

    @property
    def incremental(self) -> Optional[Incremental[Any]]:
        return self._incremental

    def set_incremental(
        self, incremental: Optional[TIncrementalConfig], from_hints: bool = False
    ) -> None:
        """Sets the incremental. If incremental was set from_hints, it can only be changed in the same manner"""
        if self._from_hints and not from_hints:
            # do not accept incremental if apply hints were used
            return
        if incremental is not None:
            incremental = Incremental.ensure_instance(incremental)
        self._from_hints = from_hints
        self._incremental = incremental
        # sync primary_key between wrapper and inner incremental
        if incremental is not None:
            if self._primary_key is not None:
                incremental.set_deduplication_key(self._primary_key, from_hints=True)
            if incremental._primary_key is not None:
                self._primary_key = incremental.primary_key

    @property
    def allow_external_schedulers(self) -> bool:
        """Allows the Incremental instance to get its initial and end values from external schedulers like Airflow"""
        if self._incremental:
            return self._incremental.allow_external_schedulers
        return self._allow_external_schedulers

    @allow_external_schedulers.setter
    def allow_external_schedulers(self, value: bool) -> None:
        self._allow_external_schedulers = value
        if self._incremental:
            self._incremental.allow_external_schedulers = value

    @property
    def custom_metrics(self) -> IncrementalCustomMetrics:
        """Returns custom metrics of the Incremental object itself if exists"""
        if self._incremental:
            return self._incremental.custom_metrics
        return {}

    def bind(self, pipe: SupportsPipe) -> "IncrementalResourceWrapper":
        # if pipe is None we are re-binding internal incremental
        pipe = pipe or self._bound_pipe
        self._bound_pipe = pipe
        self._resource_name = pipe.name
        if self._incremental:
            if self._allow_external_schedulers is not None:
                self._incremental.allow_external_schedulers = self._allow_external_schedulers
            self._incremental.bind(pipe)
        return self

    def __call__(self, item: TDataItems, meta: Any = None) -> Optional[TDataItems]:
        if not self._incremental:
            return item
        return self._incremental(item, meta)


def incremental_config_to_instance(cfg: TIncrementalConfig) -> Incremental[Any]:
    if isinstance(cfg, Incremental):
        return cfg
    return Incremental(**cfg)


def _get_unprocessed_ids_query(
    ids: list[str],
    processed_table: str,
    id_column: str,
) -> exp.Select:
    if not ids:
        raise ValueError("ids list must not be empty")

    unnest_subquery = exp.Subquery(
        this=exp.select(
            exp.alias_(
                exp.Anonymous(
                    this="unnest",
                    expressions=[exp.Array(expressions=[exp.Literal.string(v) for v in ids])],
                ),
                id_column,
            )
        ),
        alias="i",
    )

    return (
        exp.select(f"i.{id_column}")
        .from_(unnest_subquery)
        .join(f"{processed_table} AS p", join_type="LEFT", on=f"p.{id_column} = i.{id_column}")
        .where(f"p.{id_column} IS NULL")
    )


def get_unprocessed_ids(ids: list[Any]) -> set[Any]:
    import dlt

    resource = dlt.current.resource()
    if not (pk := resource._hints.get("primary_key")):
        raise ValueError("Missing `primary_key` hint.")

    table_name: str = resource.table_name  # type: ignore[assignment]
    dataset = dlt.current.pipeline().dataset()

    # table doesn't exist; no ids were processed
    if table_name not in dataset.tables:
        return set(ids)

    query = _get_unprocessed_ids_query(
        ids=ids,
        processed_table=table_name,
        id_column=pk,  # type: ignore[arg-type]
    )
    unprocessed_ids = {r[0] for r in dataset(query, _execute_raw_query=True).fetchall()}
    return unprocessed_ids


__all__ = [
    "Incremental",
    "IncrementalResourceWrapper",
    "IncrementalColumnState",
    "IncrementalCursorPathMissing",
    "IncrementalPrimaryKeyMissing",
    "IncrementalUnboundError",
    "TIncrementalConfig",
    "LastValueFunc",
    "TCursorValue",
]
