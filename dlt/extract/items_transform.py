import inspect
import re
import time

from abc import ABC, abstractmethod
from typing import (
    Any,
    Callable,
    ClassVar,
    Generic,
    Iterator,
    List,
    Mapping,
    Optional,
    Pattern,
    Sequence,
    Tuple,
    Union,
    Dict,
    cast,
)

from dlt.common.data_writers.writers import count_rows_in_items
from dlt.common.schema.typing import TTableSchema
from dlt.common.typing import TAny, TDataItem, TDataItems, TypeVar

from dlt.extract.utils import (
    wrap_iterator,
)

from dlt.extract.items import HintsMeta, SupportsPipe


ItemTransformFunctionWithMeta = Callable[[TDataItem, str], TAny]
ItemTransformFunctionNoMeta = Callable[[TDataItem], TAny]
ItemTransformFunc = Union[ItemTransformFunctionWithMeta[TAny], ItemTransformFunctionNoMeta[TAny]]

MetricsFunctionWithMeta = Callable[[TDataItems, Any, Dict[str, Any]], None]

TCustomMetrics = TypeVar(
    "TCustomMetrics", covariant=True, bound=Mapping[str, Any], default=Dict[str, Any]
)

REPattern = Pattern[str]


class BaseItemTransform(Generic[TCustomMetrics]):
    def __init__(self) -> None:
        self._custom_metrics: TCustomMetrics = cast(TCustomMetrics, {})

    @property
    def custom_metrics(self) -> TCustomMetrics:
        return self._custom_metrics


class ItemTransform(BaseItemTransform[TCustomMetrics], ABC, Generic[TAny, TCustomMetrics]):
    _f_meta: ItemTransformFunctionWithMeta[TAny] = None
    _f: ItemTransformFunctionNoMeta[TAny] = None

    placement_affinity: ClassVar[float] = 0
    """Tell how strongly an item sticks to start (-1) or end (+1) of pipe."""

    def __init__(self, transform_f: ItemTransformFunc[TAny]) -> None:
        super().__init__()
        # inspect the signature
        sig = inspect.signature(transform_f)
        # TODO: use TypeGuard here to get rid of type ignore
        if len(sig.parameters) == 1:
            self._f = transform_f  # type: ignore
        else:  # TODO: do better check
            self._f_meta = transform_f  # type: ignore

    def bind(
        self: "ItemTransform[TAny, TCustomMetrics]", pipe: SupportsPipe
    ) -> "ItemTransform[TAny, TCustomMetrics]":
        return self

    @abstractmethod
    def __call__(self, item: TDataItems, meta: Any = None) -> Optional[TDataItems]:
        """Transforms `item` (a list of TDataItem or a single TDataItem) and returns or yields TDataItems. Returns None to consume item (filter out)"""
        pass


class FilterItem(ItemTransform[bool, Dict[str, Any]]):
    # mypy needs those to type correctly
    _f_meta: ItemTransformFunctionWithMeta[bool]
    _f: ItemTransformFunctionNoMeta[bool]

    def __call__(self, item: TDataItems, meta: Any = None) -> Optional[TDataItems]:
        if isinstance(item, list):
            # preserve type of empty lists
            if len(item) == 0:
                return item

            if self._f_meta:
                item = [i for i in item if self._f_meta(i, meta)]
            else:
                item = [i for i in item if self._f(i)]
            if not item:
                # item was fully consumed by the filter
                return None
            return item
        else:
            if self._f_meta:
                return item if self._f_meta(item, meta) else None
            else:
                return item if self._f(item) else None


class MapItem(ItemTransform[TDataItem, Dict[str, Any]]):
    # mypy needs those to type correctly
    _f_meta: ItemTransformFunctionWithMeta[TDataItem]
    _f: ItemTransformFunctionNoMeta[TDataItem]

    def __call__(self, item: TDataItems, meta: Any = None) -> Optional[TDataItems]:
        if isinstance(item, list):
            # preserve type of empty lists
            if len(item) == 0:
                return item

            if self._f_meta:
                return [self._f_meta(i, meta) for i in item]
            else:
                return [self._f(i) for i in item]
        else:
            if self._f_meta:
                return self._f_meta(item, meta)
            else:
                return self._f(item)


class YieldMapItem(ItemTransform[Iterator[TDataItem], Dict[str, Any]]):
    # mypy needs those to type correctly
    _f_meta: ItemTransformFunctionWithMeta[TDataItem]
    _f: ItemTransformFunctionNoMeta[TDataItem]

    def __call__(self, item: TDataItems, meta: Any = None) -> Optional[TDataItems]:
        if isinstance(item, list):
            # preserve type of empty lists
            if len(item) == 0:
                yield item

            for i in item:
                if self._f_meta:
                    yield from self._f_meta(i, meta)
                else:
                    yield from self._f(i)
        else:
            if self._f_meta:
                yield from self._f_meta(item, meta)
            else:
                yield from self._f(item)


class ValidateItem(ItemTransform[TDataItem, Dict[str, Any]]):
    """Base class for validators of data items.

    Subclass should implement the `__call__` method to either return the data item(s) or raise `extract.exceptions.ValidationError`.
    See `PydanticValidator` for possible implementation.
    """

    placement_affinity: ClassVar[float] = 0.9  # stick to end but less than incremental

    table_name: str

    def bind(self, pipe: SupportsPipe) -> ItemTransform[TDataItem, Dict[str, Any]]:
        self.table_name = pipe.name
        return self

    def compute_table_schema(
        self, item: TDataItem = None, meta: Any = None
    ) -> Optional[TTableSchema]:
        """Computes table schema enforced by this validator. For dynamic (item dependent) or
        schemas with discriminator field use item and meta.

        Return None if no authoritative schema can be computed
        """
        return None


class LimitItem(ItemTransform[TDataItem, Dict[str, Any]]):
    placement_affinity: ClassVar[float] = 1.1  # stick to end right behind incremental

    def __init__(
        self, max_items: Optional[int], max_time: Optional[float], count_rows: bool
    ) -> None:
        BaseItemTransform.__init__(self)
        self.max_items = max_items if max_items is not None else -1
        self.max_time = max_time
        self.count_rows = count_rows

    def __eq__(self, other: object) -> bool:
        """Compares limit settings, ignores the iteration state."""
        if not isinstance(other, LimitItem):
            return NotImplemented
        return (self.max_items, self.max_time, self.count_rows) == (
            other.max_items,
            other.max_time,
            other.count_rows,
        )

    def __hash__(self) -> int:
        return hash((self.max_items, self.max_time, self.count_rows))

    def bind(self, pipe: SupportsPipe) -> "LimitItem":
        # we also wrap iterators to make them stoppable
        if isinstance(pipe.gen, Iterator):
            pipe.replace_gen(wrap_iterator(pipe.gen))

        self.pipe = pipe
        self.gen = pipe.gen
        self.count = 0
        self.exhausted = False
        self.start_time = time.monotonic()
        if self.max_items == 0:
            pipe.cut_off(pipe.gen_idx)

        return self

    def limit(self, chunk_size: int) -> Optional[int]:
        """Calculate the maximum number of rows to which result is limited. Limit works in chunks
        that controlled by the data source and this must be provided in `chunk_size`.
        `chunk_size` will be ignore if counting rows (`count_rows` is `True`). Mind that
        this count method will not split batches so you may get more items (up to the full last batch)
        than `limit` method indicates.
        """
        if self.max_items in (None, -1):
            return None
        return self.max_items * (1 if self.count_rows else chunk_size)

    def __call__(self, item: TDataItems, meta: Any = None) -> Optional[TDataItems]:
        # do not count None
        if item is None:
            return None

        # do not return any late arriving items
        if self.exhausted:
            return None

        # an empty list that carries hints is not a page
        if isinstance(meta, HintsMeta) and isinstance(item, list) and not item:
            return item

        if self.count_rows:
            self.count += count_rows_in_items(item)
        else:
            # NOTE: we count empty batches/pages in this mode
            self.count += 1

        # detect when the limit is reached, max time or yield count
        if (
            (self.count >= self.max_items and self.max_items >= 0)
            or (self.max_time and time.monotonic() - self.start_time > self.max_time)
            or self.max_items == 0
        ):
            self.exhausted = True
            if inspect.isgenerator(self.gen):
                self.gen.close()
            # items still in flight must not pass the steps before the limit, ie. incremental
            self.pipe.cut_off(next(i for i in range(len(self.pipe)) if self.pipe[i] is self))

            # if max items is not 0, we return the last item
            # otherwise never return anything
            if self.max_items != 0:
                return item
            return None

        return item


class MetricsItem(ItemTransform[None, Dict[str, Any]]):
    """Collects custom metrics from data flowing through the pipe without modifying items.

    The metrics function receives items, optionally meta, and a metrics dictionary that it can
    update in-place. The items are passed through unchanged.
    """

    _metrics_f: MetricsFunctionWithMeta = None

    def __init__(self, metrics_f: MetricsFunctionWithMeta) -> None:
        BaseItemTransform.__init__(self)
        self._metrics_f = metrics_f

    def __call__(self, item: TDataItems, meta: Any = None) -> Optional[TDataItems]:
        self._metrics_f(item, meta, self._custom_metrics)
        return item


def _compile_filter_pattern(pattern: Union[str, REPattern]) -> REPattern:
    if isinstance(pattern, re.Pattern):
        return pattern
    if pattern.startswith("re:"):
        return re.compile(pattern[3:])
    return re.compile(pattern)


def filter_item_fields(
    item: Mapping[str, Any],
    excludes: Sequence[Union[str, REPattern]],
    includes: Optional[Sequence[Union[str, REPattern]]] = None,
    separator: str = "__",
) -> Dict[str, Any]:
    """Filters fields of a nested dictionary using path-based exclude and include regexes.

    Paths are joined with `separator` (default `"__"`). If an element's path matches any
    pattern in `excludes`, it is removed unless its path or any descendant path matches
    a pattern in `includes`, in which case only matching descendants are preserved.
    List elements inherit the parent list's path to match dlt's relational path convention.

    Returns a new filtered dictionary without mutating `item`.
    """
    if not excludes:
        return dict(item)

    compiled_excludes = [_compile_filter_pattern(p) for p in excludes]
    compiled_includes = [_compile_filter_pattern(p) for p in (includes or ())]
    return _filter_mapping_with_compiled(item, compiled_excludes, compiled_includes, separator)


def _filter_mapping_with_compiled(
    item: Mapping[str, Any],
    compiled_excludes: Sequence[REPattern],
    compiled_includes: Sequence[REPattern],
    separator: str = "__",
) -> Dict[str, Any]:
    def _matches(path: str, patterns: Sequence[REPattern]) -> bool:
        return any(p.search(path) is not None for p in patterns)

    def _filter_value(
        value: Any,
        path: str,
        parent_excluded: bool,
    ) -> Tuple[bool, Any]:
        is_excluded = parent_excluded or _matches(path, compiled_excludes)
        is_included = _matches(path, compiled_includes) if is_excluded else False
        effective_excluded = is_excluded and not is_included

        if isinstance(value, Mapping):
            if not value:
                return (not effective_excluded), {}
            filtered_dict: Dict[str, Any] = {}
            for k, v in value.items():
                child_path = f"{path}{separator}{k}" if path else str(k)
                keep, filtered_v = _filter_value(v, child_path, effective_excluded)
                if keep:
                    filtered_dict[k] = filtered_v
            if filtered_dict:
                return True, filtered_dict
            return False, {}

        if isinstance(value, list):
            if not value:
                return (not effective_excluded), []
            has_containers = any(isinstance(el, (Mapping, list)) for el in value)
            if not has_containers:
                if not effective_excluded:
                    return True, list(value)
                return False, []
            filtered_list: List[Any] = []
            for el in value:
                if isinstance(el, (Mapping, list)):
                    keep, filtered_el = _filter_value(el, path, effective_excluded)
                    if keep:
                        filtered_list.append(filtered_el)
                elif not effective_excluded:
                    filtered_list.append(el)
            if filtered_list:
                return True, filtered_list
            return False, []

        if not effective_excluded:
            return True, value
        return False, None

    result: Dict[str, Any] = {}
    for key, val in item.items():
        keep, filtered_val = _filter_value(val, str(key), False)
        if keep:
            result[key] = filtered_val
    return result


class FilterFieldsItem(ItemTransform[TDataItem, Dict[str, Any]]):
    """Item transform that filters nested dictionary fields using exclude/include path regexes.

    Can be attached to any dlt resource at the extract stage via `resource.add_step(FilterFieldsItem(...))`.
    Items whose fields are all excluded are dropped (returns `None` when a single item or entire
    batch is filtered out).
    """

    def __init__(
        self,
        excludes: Sequence[Union[str, REPattern]],
        includes: Optional[Sequence[Union[str, REPattern]]] = None,
        separator: str = "__",
    ) -> None:
        BaseItemTransform.__init__(self)
        self.excludes = [_compile_filter_pattern(p) for p in excludes]
        self.includes = [_compile_filter_pattern(p) for p in (includes or ())]
        self.separator = separator

    def _filter_one(self, item: TDataItem) -> Optional[TDataItem]:
        if not isinstance(item, Mapping):
            return item
        if not self.excludes:
            return dict(item)
        filtered = _filter_mapping_with_compiled(
            item, self.excludes, self.includes, self.separator
        )
        return filtered if filtered else None

    def __call__(self, item: TDataItems, meta: Any = None) -> Optional[TDataItems]:
        if isinstance(item, list):
            if len(item) == 0:
                return item
            filtered_items = []
            for el in item:
                filtered_el = self._filter_one(el)
                if filtered_el is not None:
                    filtered_items.append(filtered_el)
            return filtered_items if filtered_items else None
        return self._filter_one(item)
