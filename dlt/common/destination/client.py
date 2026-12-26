from abc import ABC, abstractmethod
import dataclasses
import contextlib
import os
import sqlglot
import sqlglot.expressions as sge
import traceback
from threading import BoundedSemaphore
from types import TracebackType
from typing import (
    Callable,
    ClassVar,
    Optional,
    NamedTuple,
    Literal,
    Sequence,
    Iterable,
    Type,
    List,
    ContextManager,
    Dict,
    Any,
    TypeVar,
    Tuple,
    IO,
    NoReturn,
    TYPE_CHECKING,
    cast,
)
from typing_extensions import Annotated
import datetime
from datetime import timezone

from dlt.common import logger
from dlt.common.json import json
from dlt.common.configuration.specs.base_configuration import extract_inner_hint
from dlt.common.configuration import configspec, NotResolved
from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.configuration.specs import (
    BaseConfiguration,
    CredentialsConfiguration,
    known_sections,
)
from dlt.common.destination.attach import TAttachInfo, TAttachType
from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.destination.utils import (
    resolve_replace_strategy,
    verify_nested_write_disposition,
    verify_schema_capabilities,
    verify_supported_data_types,
)
from dlt.common.exceptions import TerminalException
from dlt.common.metrics import LoadJobMetrics
from dlt.common.normalizers.naming import NamingConvention

from dlt.common.schema import Schema, TSchemaTables
from dlt.common.schema.typing import (
    C_DLT_LOAD_ID,
    TLoaderReplaceStrategy,
    TTableFormat,
    TTableSchema,
)
from dlt.common.destination.capabilities import DestinationCapabilitiesContext
from dlt.common.destination.exceptions import (
    DestinationSchemaTampered,
    DestinationTerminalException,
)
from dlt.common.destination.utils import prepare_load_table
from dlt.common.storages import FileStorage
from dlt.common.storages.load_storage import ParsedLoadJobFileName
from dlt.common.storages.load_package import LoadJobInfo, TPipelineStateDoc
from dlt.common.typing import is_optional_type

if TYPE_CHECKING:
    from dlt.common.libs.sqlglot import TSqlGlotDialect

TDestinationDwhClient = TypeVar("TDestinationDwhClient", bound="DestinationClientDwhConfiguration")

DEFAULT_FILE_LAYOUT = "{table_name}/{load_id}.{file_id}.{ext}"


class StorageSchemaInfo(NamedTuple):
    version_hash: str
    schema_name: str
    version: int
    engine_version: int
    inserted_at: datetime.datetime
    schema: str

    @classmethod
    def from_normalized_mapping(
        cls, normalized_doc: Dict[str, Any], naming_convention: NamingConvention
    ) -> "StorageSchemaInfo":
        """Instantiate this class from mapping where keys are normalized according to given naming convention

        Args:
            normalized_doc: Mapping with normalized keys (e.g. {Version: ..., SchemaName: ...})
            naming_convention: Naming convention that was used to normalize keys

        Returns:
            StorageSchemaInfo: Instance of this class
        """
        return cls(
            version_hash=normalized_doc[naming_convention.normalize_identifier("version_hash")],
            schema_name=normalized_doc[naming_convention.normalize_identifier("schema_name")],
            version=normalized_doc[naming_convention.normalize_identifier("version")],
            engine_version=normalized_doc[naming_convention.normalize_identifier("engine_version")],
            inserted_at=normalized_doc[naming_convention.normalize_identifier("inserted_at")],
            schema=normalized_doc[naming_convention.normalize_identifier("schema")],
        )

    def to_normalized_mapping(self, naming_convention: NamingConvention) -> Dict[str, Any]:
        """Convert this instance to mapping where keys are normalized according to given naming convention

        Args:
            naming_convention: Naming convention that should be used to normalize keys

        Returns:
            Dict[str, Any]: Mapping with normalized keys (e.g. {Version: ..., SchemaName: ...})
        """
        return {
            naming_convention.normalize_identifier(key): value
            for key, value in self._asdict().items()
        }


@dataclasses.dataclass
class StateInfo:
    version: int
    engine_version: int
    pipeline_name: str
    state: str
    created_at: datetime.datetime
    version_hash: Optional[str] = None
    _dlt_load_id: Optional[str] = None

    def as_doc(self) -> TPipelineStateDoc:
        doc: TPipelineStateDoc = dataclasses.asdict(self)  # type: ignore[assignment]
        if self._dlt_load_id is None:
            doc.pop(C_DLT_LOAD_ID)  # type: ignore[misc]
        if self.version_hash is None:
            doc.pop("version_hash")
        return doc

    @classmethod
    def from_normalized_mapping(
        cls, normalized_doc: Dict[str, Any], naming_convention: NamingConvention
    ) -> "StateInfo":
        """Instantiate this class from mapping where keys are normalized according to given naming convention

        Args:
            normalized_doc: Mapping with normalized keys (e.g. {Version: ..., PipelineName: ...})
            naming_convention: Naming convention that was used to normalize keys

        Returns:
            StateInfo: Instance of this class
        """
        return cls(
            version=normalized_doc[naming_convention.normalize_identifier("version")],
            engine_version=normalized_doc[naming_convention.normalize_identifier("engine_version")],
            pipeline_name=normalized_doc[naming_convention.normalize_identifier("pipeline_name")],
            state=normalized_doc[naming_convention.normalize_identifier("state")],
            created_at=normalized_doc[naming_convention.normalize_identifier("created_at")],
            version_hash=normalized_doc.get(naming_convention.normalize_identifier("version_hash")),
            _dlt_load_id=normalized_doc.get(naming_convention.normalize_identifier(C_DLT_LOAD_ID)),
        )


@configspec
class DestinationClientConfiguration(BaseConfiguration):
    destination_type: Annotated[str, NotResolved()] = dataclasses.field(
        default=None, init=False, repr=False, compare=False
    )  # which destination to load data to
    credentials: Optional[CredentialsConfiguration] = None
    destination_name: Optional[str] = None  # name of the destination
    environment: Optional[str] = None

    __recommended_sections__: ClassVar[Sequence[str]] = (known_sections.DESTINATION, "")

    def data_location(self) -> Optional[str]:
        """Returns the data location that the query engine of this destination can access
        with the supplied credentials.

        The location is limited to data that the engine accesses without an additional
        attach to another location and without federation.

        Returns:
            Optional[str]: `None` when the destination has no data location, for example a
                reverse ETL sink. Such a destination has no query engine, so it accesses no data.

        Raises:
            ConfigurationValueError: When the location cannot be computed from this configuration.
        """
        return None

    def _no_data_location(self, reason: str) -> NoReturn:
        """Raises when a data location cannot be computed. This method does not return a blank
        location, because two blank locations compare equal."""
        raise ConfigurationValueError(
            "dlt cannot determine the data location of destination"
            f" `{self.destination_type}`: {reason}. A resolved configuration always identifies the"
            " data location it accesses."
        )

    # TODO: If we ever clean up fingerprinting across all destinations, consider making
    # the default `digest128(self.data_location())`. This will break telemetry
    # semantics, so it must be a deliberate cutover.
    def fingerprint(self) -> str:
        """Returns a destination fingerprint derived from selected configuration fields."""
        return ""

    def is_same_location(self, other: "DestinationClientConfiguration") -> bool:
        """Checks if `self` and `other` have the same destination type. Also checks if they
        store data in the same location.

        Raises:
            ConfigurationValueError: When either location cannot be computed.
        """
        if self.destination_type != other.destination_type:
            return False
        # a destination without a data location matches no destination, not even another
        # destination without one
        location = self.data_location()
        return location is not None and location == other.data_location()

    def can_read_from(self, other: "DestinationClientConfiguration") -> bool:
        """Returns True if `self` can read data from `other`.
        In case of SQL engines it is an ability to SELECT / JOIN

        This check must be as wide as possible. On many destinations it describes all data
        that the query engine joins together. A destination that federates or attaches data
        locations also includes that data, when it implements the attach interface.
        Only duckdb implements the interface now.
        """
        if not isinstance(other, DestinationClientConfiguration):
            return False
        return self.is_same_location(other)

    def can_write_from(self, other: "DestinationClientConfiguration") -> bool:
        """Returns true if `self` can write data from `other`
        In case of SQL engines it is an ability to INSERT FROM
        """
        # a model job attaches only the foreign datasets it joins, never the one it selects from.
        # that dataset must already be at this data location
        if not isinstance(other, DestinationClientConfiguration):
            return False
        return self.is_same_location(other)

    def __str__(self) -> str:
        """Return displayable destination location"""
        return str(self.credentials)

    @classmethod
    def credentials_type(
        cls, config: "DestinationClientConfiguration" = None
    ) -> Type[CredentialsConfiguration]:
        """Figure out credentials type, using hint resolvers for dynamic types

        For correct type resolution of filesystem, config should have bucket_url populated
        """
        key = "credentials"
        type_ = cls.get_resolvable_fields()[key]
        if key in cls.__hint_resolvers__ and config is not None:
            try:
                # Type hint for this field is created dynamically
                type_ = cls.__hint_resolvers__[key](config)
            except Exception:
                # we suppress failed hint resolutions
                pass
        return extract_inner_hint(type_)


class WithAttachableEngine:
    """Marks a destination with a query engine that attaches foreign datasets. A foreign engine
    can attach the datasets of this destination in turn.

    This class must come first in the list of mixins, so that `can_read_from` here overrides
    the base class.
    """

    def attach_type(self) -> Optional["TAttachType"]:
        """Returns the engine type that can run the attach statements of this destination."""
        return "duckdb"

    def can_attach(self, attach_type: "TAttachType") -> bool:
        """Checks if the engine of this destination can run `attach_type` statements."""
        # a duckdb query engine runs the plain duckdb statements and the motherduck statements
        return attach_type in ("duckdb", "motherduck")

    def needs_attach(self, other: DestinationClientConfiguration) -> bool:
        """Checks if this query engine must attach `other`, or if it already accesses the data
        of `other`."""
        return True

    def can_read_from(self, other: DestinationClientConfiguration) -> bool:
        """Returns True when this query engine already accesses `other`, or can attach it."""
        if super().can_read_from(other):  # type: ignore[misc]
            return True
        attach_type = other.attach_type() if isinstance(other, WithAttachableEngine) else None
        return attach_type is not None and self.can_attach(attach_type)


@configspec
class DestinationClientDwhConfiguration(DestinationClientConfiguration):
    """Configuration of a destination that supports datasets/schemas"""

    dataset_name: Annotated[str, NotResolved()] = dataclasses.field(
        default=None, init=False, repr=False, compare=False
    )  # dataset cannot be resolved
    """dataset name in the destination to load data to, for schemas that are not default schema, it is used as dataset prefix"""
    default_schema_name: Annotated[Optional[str], NotResolved()] = dataclasses.field(
        default=None, init=False, repr=False, compare=False
    )
    """name of default schema to be used to name effective dataset to load data to"""
    schema_dataset_names: Annotated[Optional[Dict[str, str]], NotResolved()] = dataclasses.field(
        default=None, init=False, repr=False, compare=False
    )
    """dataset name of each schema, used as it is, without normalization. other schemas are stored in `dataset_name`"""
    replace_strategy: Optional[TLoaderReplaceStrategy] = None
    """How to handle replace disposition for this destination, uses first strategy from caps if not declared"""
    staging_dataset_name_layout: str = "%s_staging"
    """Layout for staging dataset, where %s is replaced with dataset name. placeholder is optional"""
    enable_dataset_name_normalization: bool = True
    """Whether to normalize the dataset name. Affects staging dataset as well."""
    info_tables_query_threshold: int = 1000
    """Threshold for information schema tables query, if exceeded tables will be filtered in code."""
    use_transactions_for_sql_jobs: bool = True
    """If the destination supports transactions, SQL jobs (merge, staging replace) run in one"""

    def _bind_dataset_name(
        self: TDestinationDwhClient,
        dataset_name: str,
        default_schema_name: str = None,
        schema_dataset_names: Optional[Dict[str, str]] = None,
    ) -> TDestinationDwhClient:
        """Binds the dataset, default schema name and dataset names of schemas to the configuration

        This method is intended to be used internally.
        """
        self.dataset_name = dataset_name
        self.default_schema_name = default_schema_name
        self.schema_dataset_names = schema_dataset_names
        return self

    def normalize_dataset_name(self, schema: Schema) -> str:
        """Builds full db dataset (schema) name out of configured dataset name and schema name: {dataset_name}_{schema.name}. The resulting name is normalized.

        If default schema name is None or equals schema.name, the schema suffix is skipped. A name
        of another dataset in `schema_dataset_names` is returned as it is.
        """
        dataset_name = self._make_dataset_name(schema.name)
        if not dataset_name or self._has_schema_dataset_name(schema.name):
            return dataset_name
        else:
            return self._normalize_identifier(dataset_name, schema.naming)

    def normalize_staging_dataset_name(self, schema: Schema) -> str:
        """Builds staging dataset name out of dataset_name and staging_dataset_name_layout."""
        if "%s" in self.staging_dataset_name_layout:
            # staging dataset name is never empty, otherwise table names must clash
            dataset_name = self._make_dataset_name(schema.name)
            # fill the placeholder
            dataset_name = self.staging_dataset_name_layout % (dataset_name or "")
            if self._has_schema_dataset_name(schema.name):
                return dataset_name
        else:
            # no placeholder, then layout is a full name. so you can have a single staging dataset
            dataset_name = self.staging_dataset_name_layout

        return self._normalize_identifier(dataset_name, schema.naming)

    def _normalize_identifier(self, identifier: str, naming: NamingConvention) -> str:
        norm_ident = (
            naming.normalize_table_identifier(identifier)
            if self.enable_dataset_name_normalization
            else identifier
        )
        if norm_ident != identifier:
            logger.warning(
                f"Due to normalization dataset name got changed from '{identifier}' to"
                f" '{norm_ident} which will be used to create db schemas or folders. `dataset_name`"
                " field in the pipeline instance will not be changed. We suggest that you use"
                " dataset names that do not need to be normalized or disable dataset name"
                " normalization via `enable_dataset_name_normalization` on destination"
                " configuration."
            )
        return norm_ident

    @classmethod
    def needs_dataset_name(cls) -> bool:
        """Checks if configuration requires dataset name to be present. Empty datasets are allowed
        ie. for schema-less destinations like weaviate or clickhouse
        """
        fields = cls.get_resolvable_fields()
        dataset_name_type = fields["dataset_name"]
        return not is_optional_type(dataset_name_type)

    def _has_schema_dataset_name(self, schema_name: str) -> bool:
        """Tells if the schema is mapped to another dataset than `dataset_name`"""
        mapped_dataset_name = (self.schema_dataset_names or {}).get(schema_name)
        return mapped_dataset_name is not None and mapped_dataset_name != self.dataset_name

    def _make_dataset_name(self, schema_name: str) -> str:
        if not schema_name:
            raise ValueError("`schema_name` is `None` or empty")

        # an explicit mapping, also an empty one, replaces the default names
        if self.schema_dataset_names is not None:
            return self.schema_dataset_names.get(schema_name, self.dataset_name)
        # if default schema is None then suffix is not added
        if self.default_schema_name is not None and schema_name != self.default_schema_name:
            return (self.dataset_name or "") + "_" + schema_name
        return self.dataset_name


@configspec
class DestinationClientStagingConfiguration(DestinationClientDwhConfiguration):
    """Configuration of a staging destination, able to store files with desired `layout` at `bucket_url`.

    Also supports datasets and can act as standalone destination.
    """

    as_staging_destination: bool = False
    bucket_url: str = None
    # layout of the destination files
    layout: str = DEFAULT_FILE_LAYOUT
    warn_unsafe_layout_separators: bool = True
    """Warns when a `layout` separator around `{table_name}` can also occur inside a table name."""


@configspec
class DestinationClientDwhWithStagingConfiguration(DestinationClientDwhConfiguration):
    """Configuration of a destination that can take data from staging destination"""

    staging_config: Optional[DestinationClientStagingConfiguration] = None
    """configuration of the staging, if present, injected at runtime"""
    truncate_tables_on_staging_destination_before_load: bool = True
    """If dlt should truncate the tables on staging destination before loading data."""


TLoadJobState = Literal["ready", "running", "failed", "retry", "completed"]
TJobRerunDecision = Literal["run", "completed"]
"""Outcome of `JobClientBase.get_rerun_decision`: run the job again or treat it as completed"""
TJobCompletedCallback = Callable[[TLoadJobState, Optional[str], Optional[str]], None]
"""Receives terminal state, failed message and external job id of a job"""


class LoadJob(ABC):
    """
    A stateful load job, represents one job file
    """

    def __init__(self, file_path: str) -> None:
        self._file_path = file_path
        self._file_name = FileStorage.get_file_name_from_file_path(file_path)
        # NOTE: we only accept a full filepath in the constructor
        assert self._file_name != self._file_path
        self._parsed_file_name = ParsedLoadJobFileName.parse(self._file_name)
        self._started_at: datetime.datetime = None
        self._finished_at: datetime.datetime = None
        # the job file moves to another folder when the job completes
        self._file_size: Optional[int] = None
        with contextlib.suppress(OSError):
            self._file_size = os.path.getsize(file_path)
        self._external_job_id: Optional[str] = None

    def job_id(self) -> str:
        """The job id that is derived from the file name and does not changes during job lifecycle"""
        return self._parsed_file_name.job_id()

    def file_name(self) -> str:
        """A name of the job file"""
        return self._file_name

    def job_file_info(self) -> ParsedLoadJobFileName:
        return self._parsed_file_name

    @abstractmethod
    def state(self) -> TLoadJobState:
        """Returns current state. Should poll external resource if necessary."""
        pass

    @abstractmethod
    def failed_message(self) -> str:
        """The error message in failed or retry states"""
        pass

    @abstractmethod
    def exception(self) -> BaseException:
        """The exception associated with failed or retry states"""
        pass

    @abstractmethod
    def set_final_state(
        self,
        state: TLoadJobState,
        failed_message: Optional[str] = None,
        external_job_id: Optional[str] = None,
    ) -> None:
        """Forces the job into a terminal state without running it."""
        pass

    def metrics(self) -> Optional[LoadJobMetrics]:
        return LoadJobMetrics(
            self._parsed_file_name.job_id(),
            self._file_path,
            self._parsed_file_name.table_name,
            self._started_at,
            self._finished_at,
            self.state(),
            None,
            self._parsed_file_name.retry_count,
            file_size=self._file_size,
            external_job_id=self._external_job_id,
        )


class RunnableLoadJob(LoadJob, ABC):
    """Loads a single job file on a worker thread.

    Starts in `ready` state and ends in `completed`, `failed` or `retry` state. The loader polls
    the state with `state()` and gets error information with `exception()` and `failed_message()`.
    `__init__` may raise a terminal or transient exception to fail or retry the job immediately.
    """

    def __init__(self, file_path: str) -> None:
        """
        File name is also a job id (or job id is deterministically derived) so it must be globally unique
        """
        super().__init__(file_path)
        self._state: TLoadJobState = "ready"
        self._started_at = datetime.datetime.now(timezone.utc)
        self._exception: BaseException = None
        # explicit message for restored jobs; otherwise the traceback is derived from the exception
        self._failed_message: str = None

        # variables needed by most jobs, set by the loader in set_run_vars
        self._schema: Schema = None
        self._load_table: PreparedTableSchema = None
        self._load_id: str = None
        # set by run_managed method
        self._job_client: "JobClientBase" = None
        self._done_event: BoundedSemaphore = None
        # set by set_run_vars, invoked in run_managed when job reaches terminal state
        self._on_completed: Optional[TJobCompletedCallback] = None
        self._final_state_persisted = False
        self._restored = False

    def set_run_vars(
        self,
        load_id: str,
        schema: Schema,
        load_table: PreparedTableSchema,
        on_completed: Optional[TJobCompletedCallback] = None,
        restored: bool = False,
    ) -> None:
        """Called by the loader right before the job is run.

        `restored` marks a job resumed from started jobs.
        """
        self._load_id = load_id
        self._schema = schema
        self._load_table = load_table
        self._on_completed = on_completed
        self._restored = restored

    def is_rerun(self) -> bool:
        """Tells if the job may have run before: it was resumed from started jobs or is retried."""
        return self._restored or self._parsed_file_name.retry_count > 0

    def set_final_state(
        self,
        state: TLoadJobState,
        failed_message: Optional[str] = None,
        external_job_id: Optional[str] = None,
    ) -> None:
        """Forces the job into a terminal state without running it.

        Used when resuming a job with a pending transition: the destination already completed
        or failed the job, so it does not run again.
        """
        assert state in ("completed", "failed")
        self._state = state
        self._failed_message = failed_message
        self._external_job_id = external_job_id
        if failed_message:
            # failed state is always caused by a terminal exception
            self._exception = DestinationTerminalException(failed_message)
        self._finished_at = datetime.datetime.now(timezone.utc)

    @property
    def load_table_name(self) -> str:
        return self._load_table["name"]

    @property
    def load_id(self) -> str:
        return self._load_id

    def run_managed(
        self,
        job_client: "JobClientBase",
        done_event: BoundedSemaphore,
        /,
    ) -> None:
        """Runs the job with a connected `job_client` and sets its terminal state."""
        # only jobs that are not running and have not reached a final state may be started
        assert self._state in ("ready", "retry")
        self._job_client = job_client
        self._done_event = done_event

        next_state: TLoadJobState = None
        try:
            self._state = "running"
            # open client connection only when running
            with self._job_client:
                self._job_client.prepare_load_job_execution(self)
                self._run_unless_completed()
                next_state = "completed"
                # persist before closing the connection, closing may block or fail after the commit
                self._persist_final_state(next_state)
        except Exception as ex:
            if next_state != "completed":
                is_terminal = isinstance(ex, (TerminalException, AssertionError))
                next_state = "failed" if is_terminal else "retry"
                self._exception = ex
                logger.exception(
                    f"{'Terminal' if is_terminal else 'Transient'} exception in job"
                    f" {self.job_id()} in file {self._file_path}"
                )
            elif self._final_state_persisted:
                # the completion is persisted, a retry would load the data twice
                logger.warning(
                    f"Job {self.job_id()} in file {self._file_path} completed, ignoring exception"
                    f" raised when closing the destination client: {ex!r}"
                )
            else:
                raise
        finally:
            # an exception not caught above (ie. KeyboardInterrupt) leaves an unfinished job
            # running, a completed job is released
            if next_state is not None:
                self._release(next_state)

    def _run_unless_completed(self) -> None:
        """Runs the job unless the destination finds that an earlier attempt completed it."""
        if self.is_rerun() and self._job_client.get_rerun_decision(self) == "completed":
            logger.info(
                f"Job {self.job_id()} in file {self._file_path} was completed by an earlier"
                " attempt, skipping execution"
            )
            return
        self.run()

    def _persist_final_state(self, next_state: TLoadJobState) -> None:
        """Persists terminal state so resume can skip re-execution."""
        if self._on_completed:
            self._on_completed(next_state, self.failed_message(), self._external_job_id)
        self._final_state_persisted = True
        self._finished_at = datetime.datetime.now(timezone.utc)

    def _release(self, next_state: TLoadJobState) -> None:
        """Release job from polling"""
        assert next_state in ("completed", "retry", "failed")
        try:
            # `completed` is persisted in `run_managed` before the client closes
            if next_state == "failed":
                self._persist_final_state(next_state)
        finally:
            # set final job state after callback and _finished_at to prevent races with completion loop
            self._state = next_state
        # wake up waiting threads, retried jobs do not release the event
        if self._done_event and next_state != "retry":
            with contextlib.suppress(ValueError):
                self._done_event.release()

    @abstractmethod
    def run(self) -> None:
        """Loads the job file on a worker thread. Raise a terminal or transient exception to fail
        or retry the job.

        The data must be committed in the destination when `run` returns: the job is recorded as
        completed before the job client closes, and is not run again if closing fails.
        """
        raise NotImplementedError()

    def state(self) -> TLoadJobState:
        """Returns current state. Should poll external resource if necessary."""
        return self._state

    def failed_message(self) -> str:
        # restored jobs carry the message explicitly; otherwise format the exception's traceback
        if self._failed_message is not None:
            return self._failed_message
        if self._exception is None:
            return None
        return "".join(
            traceback.format_exception(
                type(self._exception), self._exception, self._exception.__traceback__
            )
        )

    def exception(self) -> BaseException:
        return self._exception


class FollowupJobRequest:
    """Base class for follow up jobs that should be created"""

    should_run_last: bool = False
    """Starts alone, after all other jobs of the load package completed"""

    @abstractmethod
    def new_file_path(self) -> str:
        """Path to a newly created temporary job file. If empty, no followup job should be created"""
        pass


class HasFollowupJobs:
    """Adds a trait that allows to create single or table chain followup jobs"""

    def create_followup_jobs(self, final_state: TLoadJobState) -> List[FollowupJobRequest]:
        """Return list of jobs requests for jobs that should be created. `final_state` is state to which this job transits"""
        return []


class JobClientBase(ABC):
    def __init__(
        self,
        schema: Schema,
        config: DestinationClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        self.schema = schema
        self.config = config
        self.capabilities = capabilities

    @abstractmethod
    def initialize_storage(self, truncate_tables: Optional[Iterable[str]] = None) -> None:
        """Prepares storage to be used ie. creates database schema or file system folder. Truncates requested tables."""
        pass

    @abstractmethod
    def is_storage_initialized(self) -> bool:
        """Returns if storage is ready to be read/written."""
        pass

    @abstractmethod
    def drop_storage(self) -> None:
        """Brings storage back into not initialized state. Typically data in storage is destroyed."""
        pass

    def verify_schema(
        self, only_tables: Iterable[str] = None, new_jobs: Iterable[ParsedLoadJobFileName] = None
    ) -> List[PreparedTableSchema]:
        """Verifies schema before loading, returns a list of verified loaded tables."""
        if exceptions := verify_schema_capabilities(
            self.schema,
            self.capabilities,
            self.config.destination_type,
            warnings=False,
        ):
            for exception in exceptions:
                logger.error(str(exception))
            raise exceptions[0]

        prepared_tables = [
            self.prepare_load_table(table_name)
            for table_name in set(
                list(only_tables or self.schema.data_table_names(seen_data_only=True))
            )
        ]
        if exceptions := verify_nested_write_disposition(
            self.schema, prepared_tables, self.prepare_load_table
        ):
            for exception in exceptions:
                logger.error(str(exception))
            raise exceptions[0]
        if exceptions := verify_supported_data_types(
            prepared_tables,
            new_jobs,
            self.capabilities,
            self.config.destination_type,
            warnings=False,
        ):
            for exception in exceptions:
                logger.error(str(exception))
            raise exceptions[0]
        return prepared_tables

    def update_stored_schema(
        self,
        only_tables: Iterable[str] = None,
        expected_update: TSchemaTables = None,
        force: bool = False,
        include_existing_tables: bool = False,
    ) -> Optional[TSchemaTables]:
        """Updates storage to the current schema.

        Implementations should not assume that `expected_update` is the exact difference between destination state and the self.schema. This is only the case if
        destination has single writer and no other processes modify the schema.

        Args:
            only_tables (Sequence[str], optional): Updates only listed tables. Defaults to None.
            expected_update (TSchemaTables, optional): Update that is expected to be applied to the destination
            force (bool): force full schema migration regardless of previous updates
            include_existing_tables (bool): Also adds missing columns to tables outside of `only_tables` that already exist in the destination.
        Returns:
            Optional[TSchemaTables]: Returns an update that was applied at the destination.
        """
        # make sure that schema being saved was not modified from the moment it was loaded from storage
        version_hash = self.schema.version_hash
        if self.schema.is_modified:
            raise DestinationSchemaTampered(
                self.schema.name, version_hash, self.schema.stored_version_hash
            )
        return expected_update

    def prepare_load_table(self, table_name: str) -> PreparedTableSchema:
        """Prepares a table schema to be loaded by filling missing hints and doing other modifications requires by given destination.

        Returns: prepared table, note: table schema for `table_name` is cloned
        """
        return prepare_load_table(
            self.schema.tables, self.schema.get_table(table_name), self.capabilities
        )

    @abstractmethod
    def create_load_job(
        self, table: PreparedTableSchema, file_path: str, load_id: str, restore: bool = False
    ) -> LoadJob:
        """Creates a load job for a particular `table` with content in `file_path`. Table is already prepared to be loaded."""
        pass

    def prepare_load_job_execution(  # noqa: B027, optional override
        self, job: RunnableLoadJob
    ) -> None:
        """Prepare the connected job client for a load job, including load-specific query-tag context when supported."""
        pass

    def get_rerun_decision(self, job: RunnableLoadJob) -> TJobRerunDecision:
        """Decides if a resumed or retried job runs again or was completed by an earlier attempt.

        Called on a connected client. Implementations may prepare `job` before it runs. A job
        decided `completed` skips `run()`, so its followup jobs must not depend on state set in
        `run()`. Raise a transient or terminal exception to retry or fail the job.

        Args:
            job (RunnableLoadJob): The resumed or retried job.

        Returns:
            TJobRerunDecision: `run` to run the job or `completed` to skip it.
        """
        return "run"

    def should_truncate_table_before_load(self, table_name: str) -> bool:
        return self.prepare_load_table(table_name)["write_disposition"] == "replace"

    def create_table_chain_completed_followup_jobs(
        self,
        table_chain: Sequence[PreparedTableSchema],
        completed_table_chain_jobs: Optional[Sequence[LoadJobInfo]] = None,
    ) -> List[FollowupJobRequest]:
        """Creates a list of followup jobs that should be executed after a table chain is completed. Tables are already prepared to be loaded."""
        return []

    @abstractmethod
    def complete_load(self, load_id: str) -> None:
        """Marks the load package with `load_id` as completed in the destination. Before such commit is done, the data with `load_id` is invalid."""
        pass

    @abstractmethod
    def __enter__(self) -> "JobClientBase":
        pass

    @abstractmethod
    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> None:
        pass


class WithStateSync(ABC):
    @abstractmethod
    def get_stored_schema(self, schema_name: str = None) -> Optional[StorageSchemaInfo]:
        """Retrieves newest schema with given name from destination storage.

        If no name is provided, the newest schema found is retrieved.
        Returns None if the schema is not found or if the dataset/storage tables
        do not exist (DestinationUndefinedEntity is suppressed by SQL implementations).
        """
        pass

    @abstractmethod
    def get_stored_schema_by_hash(self, version_hash: str) -> StorageSchemaInfo:
        """Retrieves the stored schema by hash.

        Returns None if not found or if the dataset/storage tables do not exist
        (DestinationUndefinedEntity is suppressed by SQL implementations).
        """
        pass

    @abstractmethod
    def get_stored_state(self, pipeline_name: str) -> Optional[StateInfo]:
        """Loads compressed state from destination storage.

        Returns None if no state is found for the given pipeline name.
        Raises DestinationUndefinedEntity if the state or loads tables do not exist
        on the destination (e.g. pipeline never ran).
        """
        pass


class WithStagingDataset(ABC):
    """Adds capability to use staging dataset and request it from the loader"""

    @abstractmethod
    def should_load_data_to_staging_dataset(self, table_name: str) -> bool:
        return False

    @abstractmethod
    def with_staging_dataset(self) -> ContextManager["JobClientBase"]:
        """Executes job client methods on staging dataset"""
        return self  # type: ignore

    @staticmethod
    def create_dataset_names(
        schema: Schema, config: DestinationClientDwhConfiguration
    ) -> Tuple[str, str]:
        """
        Creates regular and staging dataset names for given schema and config.
        Raises a value error if the staging name is same as final dataset name.
        returns (dataset_name, staging_dataset_name)

        """
        dataset_name = config.normalize_dataset_name(schema)
        staging_dataset_name = config.normalize_staging_dataset_name(schema)

        if dataset_name == staging_dataset_name:
            logger.error(
                f"Staging dataset name '{staging_dataset_name}' is the same as final dataset name"
                f" '{dataset_name}'."
            )

            raise ValueError(
                f"The staging dataset name '{staging_dataset_name}' is identical to the final"
                f" dataset name '{dataset_name}'. This configuration will cause data loss because"
                " setup commands will truncate the final dataset when they should only truncate"
                " the staging dataset.\nTo fix this, modify the `staging_dataset_name_layout`"
                " setting in your destination configuration. For more information, see:"
                " https://dlthub.com/docs/dlt-ecosystem/staging#staging-dataset"
            )

        return (dataset_name, staging_dataset_name)


class SupportsStagingDestination(ABC):
    """Adds capability to support a staging destination for the load"""

    def should_load_data_to_staging_dataset_on_staging_destination(self, table_name: str) -> bool:
        """If set to True, and staging destination is configured, the data will be loaded to staging dataset on staging destination
        instead of a regular dataset on staging destination. Currently it is used by Athena Iceberg which uses staging dataset
        on staging destination to copy data to iceberg tables stored on regular dataset on staging destination.
        The default is to load data to regular dataset on staging destination from where warehouses like Snowflake (that have their
        own storage) will copy data.
        """
        return False

    @abstractmethod
    def should_truncate_table_before_load_on_staging_destination(self, table_name: str) -> bool:
        """If set to True, data in `table` will be truncated on staging destination (regular dataset). This is the default behavior which
        can be changed with a config flag.
        For Athena + Iceberg this setting is always False - Athena uses regular dataset to store Iceberg tables and we avoid touching it.
        For Athena we truncate those tables only on "replace" write disposition.
        """
        pass

    def should_drop_table_on_staging_destination(self, dropped_table: TTableSchema) -> bool:
        """Tells if `dropped_table` should be dropped on staging destination (regular dataset) in addition to dropping the table on
        final destination. This stays False for all the destinations except Athena, non-iceberg where staging destination
        holds actual data which needs to be deleted.
        Note that `dropped_table` may not longer be present in schema. It is present only if it got recreated.
        """
        return False


class SupportsOpenTables(ABC):
    """Provides access to data stored in one of open table formats (iceberg or delta) and intended to
    be implemented by job clients.

    """

    @abstractmethod
    def get_open_table_catalog(
        self, table_format: TTableFormat, catalog_name: Optional[str] = None
    ) -> Any:
        """Gets the catalog that keeps tables' metadata. Currently only pyiceberg Catalog is supported"""

    @abstractmethod
    def get_open_table_location(self, table_format: TTableFormat, table_name: str) -> str:
        """Computes location in which table is stored which is typically a "folder" with table
        data and metadata. Does not verify if table exists.
        Returns:
            str: fully formed url with table location
        """

    @abstractmethod
    def load_open_table(self, table_format: TTableFormat, table_name: str, **kwargs: Any) -> Any:
        """Loads table `table_name` metadata via catalog or directly and returns populated and authenticated
        table client. Currently pyiceberg Table or DeltaTable is returned.
        * table must be present in schema of job client
        * table must physically exist in storage
        * table may be present in associated catalog and may be automatically registered if destination configuration allows for that
        * otherwise table is not found

        raised DestinationUndefinedEntity if table not found
        """

    @abstractmethod
    def is_open_table(self, table_format: TTableFormat, table_name: str) -> bool:
        """Checks if `table_name` is stored with open table format `table_format`. Does not load table. Does not check if
        table exists
        """


class SqlModel:
    """A SQL query with the dialect that parses it. A model also carries optional attach info
    for the foreign datasets that the query engine attaches before the query runs.

    Serializes to the `.model` file format and parses it back: a `dialect:` line, an optional
    `attach:` JSON line, then the SQL body. dlt encrypts the `secret`-flagged statements in
    that JSON line.

    The generated file has no anti-tamper protection. dlt encrypts the text so that a backup
    of the pipeline working directory does not leak sensitive information.
    """

    __slots__ = ("_query", "_dialect", "_attach", "_attach_text")

    def __init__(
        self,
        query: str,
        dialect: Optional[str] = None,
        attach: Optional[List[TAttachInfo]] = None,
    ) -> None:
        self._query = query
        self._dialect = dialect
        self._attach = attach
        self._attach_text: Optional[str] = None

    def to_sql(self) -> str:
        return self._query

    def to_model(self) -> "SqlModel":
        return self

    @property
    def query_dialect(self) -> "TSqlGlotDialect":
        return cast("TSqlGlotDialect", self._dialect)

    @property
    def attach(self) -> Optional[List[TAttachInfo]]:
        """Serializable attach info that attaches the foreign datasets again before the query runs.

        Decrypts the `secret`-flagged statements of a model that comes from a file. Only a step
        that runs these statements needs the encryption key.
        """
        if self._attach is None and self._attach_text is not None:
            attach: List[TAttachInfo] = json.loads(self._attach_text)
            self._decrypt_attach_statements(attach)
            self._attach = attach
        return self._attach

    def with_query(self, query: str, dialect: Optional[str] = None) -> "SqlModel":
        """Returns a copy of this model. The copy carries the new `query` and `dialect`.

        The new model keeps the attach info in its stored form. This method therefore rewrites
        a model that comes from a file, and does not decrypt the secrets it carries.

        Args:
            query (str): The SQL query that replaces the query of this model.
            dialect (Optional[str]): The dialect of `query`.

        Returns:
            SqlModel: A new model with the same attach info.

        Raises:
            ValueError: If the parsed query is not a `sqlglot.exp.Select`.
        """
        model = self.from_query_string(query, dialect, attach=self._attach)
        model._attach_text = self._attach_text
        return model

    def __str__(self) -> str:
        """Serializes to `.model` text: a dialect line, an optional attach line, then the SQL body.

        This method encrypts the `secret`-flagged attach statements with the active pipeline
        encryption.
        """
        header = "dialect: " + (self._dialect or "") + "\n"
        if self._attach_text is not None:
            # this step copies the stored text without change, so it never needs an encryption
            # key that it does not have
            header += "attach: " + self._attach_text + "\n"
        elif self._attach:
            header += self._serialize_attach(self._attach)
        return header + self._query + "\n"

    @classmethod
    def from_query_string(
        cls,
        query: str,
        dialect: Optional[str] = None,
        attach: Optional[List[TAttachInfo]] = None,
    ) -> "SqlModel":
        """Creates a `SqlModel` from a raw SQL query string. The method raises when the query
        is not a SELECT.

        Args:
            query: The raw SQL query string.
            dialect: The SQL dialect to use for parsing.
            attach: Serializable attach info that dlt carries to the load step.

        Returns:
            An instance of `SqlModel` with the normalized query and dialect.

        Raises:
            ValueError: If the parsed query is not a `sqlglot.exp.Select`.
        """
        parsed_query = sqlglot.parse_one(query, read=dialect)
        if not isinstance(parsed_query, sge.Select):
            raise ValueError(
                "The query is not a SELECT statement. `SqlModel` accepts only SELECT statements."
            )
        normalized_query = parsed_query.sql(dialect=dialect)
        return cls(query=normalized_query, dialect=dialect, attach=attach)

    @classmethod
    def from_file(
        cls,
        file_obj: IO[str],
        fallback_dialect: Optional["TSqlGlotDialect"] = None,
    ) -> "SqlModel":
        """Creates a `SqlModel` from the `.model` text that `str(model)` writes.

        Reads the `dialect:` line, and uses `fallback_dialect` when that line has no dialect.
        Then reads an optional `attach:` line and keeps it in its stored form. The rest of the
        file is the SQL body. This method parses neither the SQL nor the `attach:` line. It
        decrypts the secrets of the `attach:` line only when a caller reads `attach`.

        Args:
            file_obj (IO[str]): A file-like object opened in text mode.
            fallback_dialect (Optional[str]): The dialect to use when the first line has no
                dialect.

        Returns:
            An instance of `SqlModel` with the stored query, dialect and attach info.
        """
        first_line = file_obj.readline()
        # e.g. something like: "dialect: clickhouse\n"
        parts = first_line.split(":", 1)
        parsed_dialect = cast("TSqlGlotDialect", parts[1].strip() if len(parts) > 1 else "")
        dialect = parsed_dialect if parsed_dialect else fallback_dialect

        # an optional "attach: <json>\n" line precedes the SQL. a line that is not an attach
        # line belongs to the SQL body
        attach_text: Optional[str] = None
        next_line = file_obj.readline()
        if next_line.startswith("attach:"):
            attach_text = next_line.split(":", 1)[1].strip()
            sql_statement = file_obj.read()
        else:
            sql_statement = next_line + file_obj.read()

        model = cls(query=sql_statement, dialect=dialect)
        model._attach_text = attach_text
        return model

    @staticmethod
    def _serialize_attach(attach: Sequence[TAttachInfo]) -> str:
        """Serializes the attach info. Encrypts in place only the statements with the `secret`
        flag."""
        if any(s["secret"] for info in attach for s in info["statements"]):
            from dlt.common.encryption import pipeline_encryption

            encryption = pipeline_encryption()
            attach = [
                {
                    **info,
                    "statements": [
                        ({**s, "sql": encryption.encrypt_text(s["sql"])} if s["secret"] else s)
                        for s in info["statements"]
                    ],
                }
                for info in attach
            ]
        return "attach: " + json.dumps(attach) + "\n"

    @staticmethod
    def _decrypt_attach_statements(attach: List[TAttachInfo]) -> None:
        """Decrypts in place the `secret`-flagged attach statements."""
        if not any(s["secret"] for info in attach for s in info["statements"]):
            return
        from dlt.common.encryption import pipeline_encryption

        encryption = pipeline_encryption()
        hint = (
            "This SQL model carries foreign-dataset credentials. dlt encrypted them with a key"
            " that is not available here. Set a permanent `pipeline_salt`, for example"
            " `pipelines.<pipeline_name>.pipeline_salt` in secrets.toml. Then run the pipeline"
            " again to reproduce the key across pipeline instances. As an alternative, materialize"
            " your data eagerly so that dlt creates no model job."
        )
        for info in attach:
            for statement in info["statements"]:
                if statement["secret"]:
                    try:
                        statement["sql"] = encryption.decrypt_text(statement["sql"])
                    except ValueError as e:
                        raise ValueError(f"{e} {hint}") from e
