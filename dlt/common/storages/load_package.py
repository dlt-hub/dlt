import contextlib
import os
from copy import deepcopy
import threading

import datetime  # noqa: 251
import humanize
from pendulum.datetime import DateTime
from typing import (
    ClassVar,
    Dict,
    Iterable,
    List,
    NamedTuple,
    Literal,
    Optional,
    Sequence,
    Set,
    cast,
    Any,
    Tuple,
)
import semver

from dlt.common.typing import (
    NotRequired,
    TypedDict,
    get_args,
    DictStrAny,
    SupportsHumanize,
    TRefreshMode,
)
from dlt.common.pendulum import pendulum
from dlt.common.json import json
from dlt.common.configuration import configspec
from dlt.common.configuration.specs import ContainerInjectableContext
from dlt.common.configuration.exceptions import ContextDefaultCannotBeCreated
from dlt.common.configuration.container import Container
from dlt.common.data_writers import DataWriter, new_file_id
from dlt.common.destination import TLoaderFileFormat
from dlt.common.exceptions import TerminalValueError
from dlt.common.schema import Schema, TSchemaTables
from dlt.common.schema.typing import TStoredSchema, TTableSchemaColumns, TTableSchema
from dlt.common.storages import FileStorage
from dlt.common.storages.exceptions import (
    LoadPackageAlreadyCompleted,
    LoadPackageCancelled,
    LoadPackageInconsistent,
    LoadPackageNotCompleted,
    LoadPackageNotFound,
    CurrentLoadPackageStateNotAvailable,
)
from dlt.common.utils import flatten_list_or_items, uniq_id
from dlt.common.versioned_state import (
    generate_state_version_hash,
    bump_state_version_if_modified,
    TVersionedState,
    default_versioned_state,
    json_decode_state,
    json_encode_state,
)
from dlt.common.time import precise_time, increasing_precise_time

TJobFileFormat = Literal["sql", "reference", TLoaderFileFormat]
"""Loader file formats with internal job types"""

JOB_EXCEPTION_EXTENSION = ".exception"
TExceptionType = Literal["terminal", "transient"]

PARTIAL_LOAD_DOCS_URL = (
    "https://dlthub.com/docs/running-in-production/running#partially-loaded-packages"
)


class TPipelineStateDoc(TypedDict, total=False):
    """Corresponds to the StateInfo Tuple"""

    version: int
    engine_version: int
    pipeline_name: str
    state: str
    created_at: datetime.datetime
    version_hash: str
    _dlt_load_id: NotRequired[str]


class TLoadPackageDropTablesState(TypedDict):
    refresh: NotRequired[TRefreshMode]
    """Refresh mode that generated the drop/truncate lists below"""
    dropped_tables: NotRequired[List[TTableSchema]]
    """List of tables that are to be dropped from the schema and destination (i.e. when `refresh` mode is used)"""
    truncated_tables: NotRequired[List[TTableSchema]]
    """List of tables that are to be truncated in the destination (i.e. when `refresh='drop_data'` mode is used)"""


class TLoadPackageState(TVersionedState, TLoadPackageDropTablesState, total=False):
    created_at: datetime.datetime
    """Timestamp when the load package was created, in UTC"""
    pipeline_state: NotRequired[TPipelineStateDoc]
    """Pipeline state, added at the end of the extraction phase"""

    """A section of state that does not participate in change merging and version control"""
    destination_state: NotRequired[Dict[str, Any]]
    """private space for destinations to store state relevant only to the load package"""
    placeholders: NotRequired[Dict[str, Dict[str, Any]]]
    """Placeholder values resolved for this package, by table name"""
    load_metrics: NotRequired[Dict[str, Any]]
    """Per-job load metrics, persisted so they survive process restarts"""
    applied_dropped_tables: NotRequired[List[str]]
    """Names of `dropped_tables` actually dropped at the destination by the load step"""
    applied_truncated_tables: NotRequired[List[str]]
    """Names of `truncated_tables` actually truncated at the destination by the load step"""

    abort_requested: NotRequired[bool]
    """Flag indicating the package should be aborted on next load"""
    abort_cleaned_up: NotRequired[bool]
    """Tells that the state is restored and newer packages are deleted, only the archive is left"""


class TLoadPackage(TypedDict, total=False):
    load_id: str
    """Load id"""
    state: TLoadPackageState
    """State of the load package"""


# allows to upgrade state when restored with a new version of state logic/schema
LOAD_PACKAGE_STATE_ENGINE_VERSION = 1


def generate_loadpackage_state_version_hash(state: TLoadPackageState) -> str:
    return generate_state_version_hash(state)


def bump_loadpackage_state_version_if_modified(state: TLoadPackageState) -> Tuple[int, str, str]:
    return bump_state_version_if_modified(state, exclude_attrs=["load_metrics"])


def migrate_load_package_state(
    state: DictStrAny, from_engine: int, to_engine: int
) -> TLoadPackageState:
    # TODO: if you start adding new versions, we need proper tests for these migrations!
    # NOTE: do not touch destinations state, it is not versioned
    if from_engine == to_engine:
        return cast(TLoadPackageState, state)

    # check state engine
    if from_engine != to_engine:
        raise Exception("No upgrade path for loadpackage state")

    state["_state_engine_version"] = from_engine
    return cast(TLoadPackageState, state)


def default_load_package_state() -> TLoadPackageState:
    return {
        **default_versioned_state(),
        "_state_engine_version": LOAD_PACKAGE_STATE_ENGINE_VERSION,
    }


def create_load_id() -> str:
    """Creates new package load id which is the current unix timestamp converted to string.
    Load ids must have the following properties:
    - They must maintain increase order over time for a particular dlt schema loaded to particular destination and dataset
    `dlt` executes packages in order of load ids
    `dlt` considers a state with the highest load id to be the most up to date when restoring state from destination
    """
    return str(increasing_precise_time())


# folders to manage load jobs in a single load package
TPackageJobState = Literal["new_jobs", "failed_jobs", "started_jobs", "completed_jobs"]
WORKING_FOLDERS: Set[TPackageJobState] = set(get_args(TPackageJobState))
TLoadPackageStatus = Literal["new", "extracted", "normalized", "loaded", "aborted"]


class ParsedLoadJobFileName(NamedTuple):
    """Represents a file name of a job in load package. The file name contains name of a table, number of times the job was retried, extension
    and a 5 bytes random string to make job file name unique.
    The job id does not contain retry count and is immutable during loading of the data
    """

    table_name: str
    file_id: str
    retry_count: int
    file_format: TJobFileFormat
    is_compressed: bool = False

    def job_id(self) -> str:
        """Unique identifier of the job"""
        compression_extension = ".gz" if self.is_compressed else ""
        return f"{self.table_name}.{self.file_id}.{self.file_format}{compression_extension}"

    def file_name(self) -> str:
        """A name of the file with the data to be loaded"""
        compression_extension = ".gz" if self.is_compressed else ""
        return f"{self.table_name}.{self.file_id}.{int(self.retry_count)}.{self.file_format}{compression_extension}"

    def with_retry(self) -> "ParsedLoadJobFileName":
        """Returns a job with increased retry count"""
        return self._replace(retry_count=self.retry_count + 1)

    def to_reference_file_name(self) -> str:
        """Returns a file name for a reference job"""
        return f"{self.table_name}.{self.file_id}.{self.retry_count}.reference"

    def to_exception_file_name(self) -> str:
        """Returns a file name for an exception"""
        return f"{self.table_name}.{self.file_id}.{self.retry_count}{JOB_EXCEPTION_EXTENSION}"

    def full_extension(self) -> str:
        """Returns the full file extension"""
        return f"{self.file_format}.gz" if self.is_compressed else f"{self.file_format}"

    @staticmethod
    def parse(file_name: str) -> "ParsedLoadJobFileName":
        parts = os.path.basename(file_name).split(".")

        if len(parts) == 4:
            # No compression extension: table_name.file_id.retry_count.file_format
            return ParsedLoadJobFileName(
                parts[0], parts[1], int(parts[2]), cast(TJobFileFormat, parts[3]), False
            )
        elif len(parts) == 5 and parts[4] == "gz":
            # With compression extension: table_name.file_id.retry_count.file_format.gz
            return ParsedLoadJobFileName(
                parts[0], parts[1], int(parts[2]), cast(TJobFileFormat, parts[3]), True
            )
        else:
            raise TerminalValueError(parts)

    @staticmethod
    def new_file_id() -> str:
        return new_file_id()

    def __str__(self) -> str:
        return self.job_id()


def group_jobs_by_table_name(
    jobs: Iterable[ParsedLoadJobFileName],
) -> dict[str, list[ParsedLoadJobFileName]]:
    """Returns dictionary with table names as keys and list of jobs for those tables as values."""

    jobs_by_table_name: dict[str, list[ParsedLoadJobFileName]] = {}
    for job in jobs:
        jobs_by_table_name.setdefault(job.table_name, []).append(job)
    return jobs_by_table_name


class PendingTransition(NamedTuple):
    """Terminal state of a load job recorded before the loader moves its file"""

    state: str
    failed_message: Optional[str] = None
    external_job_id: Optional[str] = None


class LoadJobInfo(NamedTuple):
    state: TPackageJobState
    file_path: str
    file_size: int
    created_at: datetime.datetime
    elapsed: float
    job_file_info: ParsedLoadJobFileName
    failed_message: str
    external_job_id: Optional[str] = None
    """Id of the destination job that loaded the file, if the destination reports one"""

    def asdict(self) -> DictStrAny:
        d = self._asdict()
        # flatten
        del d["job_file_info"]
        d.update(self.job_file_info._asdict())
        d["job_id"] = self.job_file_info.job_id()
        return d

    def asstr(self, verbosity: int = 0) -> str:
        elapsed_msg = (
            humanize.precisedelta(datetime.timedelta(seconds=self.elapsed))
            if self.elapsed
            else "---"
        )
        msg = (
            f"Job: {self.job_file_info.job_id()}, table: {self.job_file_info.table_name} in"
            f" {self.state}. "
        )
        msg += (
            f"File type: {self.job_file_info.file_format}, size:"
            f" {humanize.naturalsize(self.file_size, binary=True, gnu=True)}. "
        )
        msg += f"Started on: {self.created_at} and completed in {elapsed_msg}."
        if self.external_job_id:
            msg += f" External job id: {self.external_job_id}."
        if self.failed_message and verbosity > 0:
            msg += "\n" + self.failed_message
        return msg

    def __str__(self) -> str:
        return self.asstr(verbosity=0)


class _LoadPackageInfo(NamedTuple):
    load_id: str
    package_path: str
    state: TLoadPackageStatus
    schema: Schema
    schema_update: TSchemaTables
    completed_at: datetime.datetime
    jobs: Dict[TPackageJobState, List[LoadJobInfo]]
    refresh: Optional[TRefreshMode] = None
    """Refresh mode the package was extracted with"""
    # both lists below show tables requested via the package state; when the package is
    # loaded they show what the load step actually dropped/truncated. regular truncation
    # of replace tables during a normal load is not included
    dropped_tables: Optional[Sequence[str]] = ()
    """Names of tables dropped in the destination"""
    truncated_tables: Optional[Sequence[str]] = ()
    """Names of tables truncated in the destination"""
    has_pending_transitions: bool = False
    """True when jobs committed to the destination but were not yet moved (crash mid-load)"""


class LoadPackageInfo(SupportsHumanize, _LoadPackageInfo):
    @property
    def schema_name(self) -> str:
        return self.schema.name

    @property
    def schema_hash(self) -> str:
        return self.schema.version_hash

    @property
    def schema_migrated(self) -> bool:
        """True when the schema was applied (migrated) at the destination for this package."""
        return bool(self.schema_update)

    def asdict(self) -> DictStrAny:
        d = self._asdict()
        # job as list
        d["jobs"] = [job.asdict() for job in flatten_list_or_items(iter(self.jobs.values()))]  # type: ignore
        d["schema_hash"] = self.schema_hash
        d["schema_name"] = self.schema_name
        d["schema_migrated"] = self.schema_migrated
        # flatten update into list of columns
        tables: List[DictStrAny] = deepcopy(list(self.schema_update.values()))  # type: ignore
        for table in tables:
            table.pop("filters", None)
            columns: List[DictStrAny] = []
            table["schema_name"] = self.schema_name
            table["load_id"] = self.load_id
            for column in table["columns"].values():
                column["table_name"] = table["name"]
                column["schema_name"] = self.schema_name
                column["load_id"] = self.load_id
                columns.append(column)
            table["columns"] = columns
        d.pop("schema_update")
        d.pop("schema")
        d["tables"] = tables

        return d

    def asstr(self, verbosity: int = 0) -> str:
        completed_msg = (
            f"The package was {self.state.upper()} at {self.completed_at}"
            if self.completed_at
            else "The package is NOT YET LOADED to the destination"
        )
        msg = (
            f"The package with load id {self.load_id} for schema {self.schema_name} is in"
            f" {self.state.upper()} state. It updated schema for {len(self.schema_update)} tables."
            f" {completed_msg}.\n"
        )
        if self.refresh:
            msg += f"The package was extracted with refresh '{self.refresh}'.\n"
        if verbosity > 0:
            if self.dropped_tables:
                msg += f"Dropped tables: {', '.join(self.dropped_tables)}.\n"
            if self.truncated_tables:
                msg += f"Truncated tables: {', '.join(self.truncated_tables)}.\n"
        msg += "Jobs details:\n"
        msg += "\n".join(job.asstr(verbosity) for job in flatten_list_or_items(iter(self.jobs.values())))  # type: ignore
        return msg

    def __str__(self) -> str:
        return self.asstr(verbosity=0)


class PackageStorage:
    NEW_JOBS_FOLDER: ClassVar[TPackageJobState] = "new_jobs"
    FAILED_JOBS_FOLDER: ClassVar[TPackageJobState] = "failed_jobs"
    STARTED_JOBS_FOLDER: ClassVar[TPackageJobState] = "started_jobs"
    COMPLETED_JOBS_FOLDER: ClassVar[TPackageJobState] = "completed_jobs"
    LAST_JOBS_FOLDER: ClassVar[str] = ".last_jobs"
    """Folder in `new_jobs` with jobs that run last: alone, after all other jobs completed"""
    EXCEPTIONS_FOLDER: ClassVar[str] = ".exceptions"

    SCHEMA_FILE_NAME: ClassVar[str] = "schema.json"
    SCHEMA_UPDATES_FILE_NAME = (  # updates to the tables in schema created by normalizer
        "schema_updates.json"
    )
    APPLIED_SCHEMA_UPDATES_FILE_NAME = (
        "applied_" + "schema_updates.json"
    )  # updates applied to the destination
    PACKAGE_COMPLETED_FILE_NAME = (  # completed package marker file, currently only to store data with os.stat
        "package_completed.json"
    )
    LOAD_PACKAGE_STATE_FILE_NAME = (  # internal state of the load package, will not be synced to the destination
        "load_package_state.json"
    )
    CANCEL_PACKAGE_FILE_NAME = "_cancelled"
    PENDING_TRANSITIONS_FOLDER: ClassVar[str] = ".pending_transitions"
    JOB_IMPORTS_FOLDER: ClassVar[str] = ".job_imports"
    JOB_IMPORT_COMMITTED_FILE_NAME: ClassVar[str] = ".committed"
    PROGRESS_DIR = ".progress"
    RESTORE_FOLDER: ClassVar[str] = ".restore"
    RESTORE_SCHEMAS_FOLDER: ClassVar[str] = ".restore/schemas"
    RESTORE_STATE_FILE_NAME: ClassVar[str] = "state.json"

    def __init__(self, storage: FileStorage, initial_state: TLoadPackageStatus) -> None:
        """Creates storage that manages load packages with root at `storage` and initial package state `initial_state`"""
        self.storage = storage
        self.initial_state = initial_state

    #
    # List jobs
    #

    def get_package_path(self, load_id: str) -> str:
        """Gets path of the package relative to storage root"""
        return load_id

    def get_job_state_folder_path(self, load_id: str, state: TPackageJobState) -> str:
        """Gets path to the jobs in `state` in package `load_id`, relative to the storage root"""
        return os.path.join(self.get_package_path(load_id), state)

    def get_last_jobs_folder_path(self, load_id: str) -> str:
        """Gets path to the jobs that run last in package `load_id`, relative to the storage root"""
        return os.path.join(
            self.get_job_state_folder_path(load_id, PackageStorage.NEW_JOBS_FOLDER),
            PackageStorage.LAST_JOBS_FOLDER,
        )

    def get_job_file_path(self, load_id: str, state: TPackageJobState, file_name: str) -> str:
        """Get path to job with `file_name` in `state` in package `load_id`, relative to the storage root"""
        return os.path.join(self.get_job_state_folder_path(load_id, state), file_name)

    def get_new_job_file_path(self, load_id: str, file_name: str) -> str:
        """Gets path to new job `file_name` in package `load_id`, also of a job that runs last"""
        file_path = self.get_job_file_path(load_id, PackageStorage.NEW_JOBS_FOLDER, file_name)
        if self.storage.has_file(file_path):
            return file_path
        return os.path.join(self.get_last_jobs_folder_path(load_id), file_name)

    @staticmethod
    def is_last_job(job_file_path: str) -> bool:
        """Tells if a new job listed by `list_new_jobs` runs last"""
        return os.path.basename(os.path.dirname(job_file_path)) == PackageStorage.LAST_JOBS_FOLDER

    def list_packages(self) -> Sequence[str]:
        """Lists all load ids in storage, earliest first

        NOTE: Load ids are sorted alphabetically. This class does not store package creation time separately.
        """
        loads = self.storage.list_folder_dirs(".", to_root=False)
        # start from the oldest packages
        return sorted(loads)

    def list_new_jobs(self, load_id: str) -> Sequence[str]:
        """Lists new jobs of package `load_id`, the jobs that run last at the end"""
        new_jobs = self.storage.list_folder_files(
            self.get_job_state_folder_path(load_id, PackageStorage.NEW_JOBS_FOLDER)
        )
        # packages of older versions have no folder of last jobs
        with contextlib.suppress(FileNotFoundError):
            new_jobs += self.storage.list_folder_files(self.get_last_jobs_folder_path(load_id))
        return new_jobs

    def list_started_jobs(self, load_id: str) -> Sequence[str]:
        return self.storage.list_folder_files(
            self.get_job_state_folder_path(load_id, PackageStorage.STARTED_JOBS_FOLDER)
        )

    def list_failed_jobs(self, load_id: str) -> Sequence[str]:
        return [
            file
            for file in self.storage.list_folder_files(
                self.get_job_state_folder_path(load_id, PackageStorage.FAILED_JOBS_FOLDER)
            )
            if not file.endswith(JOB_EXCEPTION_EXTENSION)
        ]

    def list_retried_new_jobs(self, load_id: str) -> Sequence[Tuple[str, TPackageJobState]]:
        """Lists (job file, folder) tuples of jobs pending a retry. Reads pending transitions
        but does not resolve them."""
        retry_jobs: List[Tuple[str, TPackageJobState]] = []
        for job_file in self.list_new_jobs(load_id):
            job = ParsedLoadJobFileName.parse(job_file)
            if job.retry_count == 0:
                continue
            retry_jobs.append((job_file, "new_jobs"))
        # started jobs without a recorded completed/failed outcome are pending a retry
        # (interrupted or retry transition)
        for job_file in self.list_started_jobs(load_id):
            pending = self.load_pending_transition(load_id, os.path.basename(job_file))
            if pending is not None and pending.state in ("completed", "failed"):
                continue
            retry_jobs.append((job_file, "started_jobs"))
        return retry_jobs

    def list_job_with_states_for_table(
        self, load_id: str, table_name: str
    ) -> Sequence[Tuple[TPackageJobState, ParsedLoadJobFileName]]:
        return self.filter_jobs_for_table(self.list_all_jobs_with_states(load_id), table_name)

    def list_all_jobs_with_states(
        self, load_id: str
    ) -> Sequence[Tuple[TPackageJobState, ParsedLoadJobFileName]]:
        info = self.get_load_package_jobs(load_id)
        state_jobs = []
        for state, jobs in info.items():
            state_jobs.extend([(state, job) for job in jobs])
        return state_jobs

    def list_failed_jobs_infos(self, load_id: str) -> Sequence[LoadJobInfo]:
        """List all failed jobs and associated error messages for a load package with `load_id`"""
        if not self.is_package_completed(load_id):
            raise LoadPackageNotCompleted(load_id)
        failed_jobs: List[LoadJobInfo] = []
        package_path = self.get_package_path(load_id)
        package_created_at = pendulum.from_timestamp(
            os.path.getmtime(
                self.storage.make_full_path(
                    os.path.join(package_path, PackageStorage.PACKAGE_COMPLETED_FILE_NAME)
                )
            )
        )
        load_metrics = self.get_load_package_state(load_id).get("load_metrics")
        for file in self.list_failed_jobs(load_id):
            failed_jobs.append(
                self._read_job_file_info(
                    load_id,
                    "failed_jobs",
                    ParsedLoadJobFileName.parse(file),
                    package_created_at,
                    load_metrics,
                )
            )
        return failed_jobs

    def is_package_completed(self, load_id: str) -> bool:
        package_path = self.get_package_path(load_id)
        return self.storage.has_file(
            os.path.join(package_path, PackageStorage.PACKAGE_COMPLETED_FILE_NAME)
        )

    #
    # Move jobs
    #

    def import_jobs(
        self,
        load_id: str,
        job_file_paths: Sequence[str],
        last_job_file_paths: Sequence[str] = (),
    ) -> None:
        """Adds jobs to `new_jobs` of package `load_id` and jobs that run last to its folder of
        last jobs. After a crash all of them or none are added, see `complete_job_imports`"""
        if not job_file_paths and not last_job_file_paths:
            return
        # the import folder has the layout of `new_jobs`
        import_folder = os.path.join(
            self.get_package_path(load_id), PackageStorage.JOB_IMPORTS_FOLDER, uniq_id()
        )
        last_jobs_folder = os.path.join(import_folder, PackageStorage.LAST_JOBS_FOLDER)
        self.storage.create_folder(last_jobs_folder)
        for job_file_path in job_file_paths:
            self.storage.atomic_import(job_file_path, import_folder)
        for job_file_path in last_job_file_paths:
            self.storage.atomic_import(job_file_path, last_jobs_folder)
        # a single file appears atomically, also on file systems without atomic folder renames
        self.storage.save(
            os.path.join(import_folder, PackageStorage.JOB_IMPORT_COMMITTED_FILE_NAME), ""
        )
        self._move_imported_jobs(load_id, import_folder)

    def complete_job_imports(self, load_id: str) -> None:
        """Finishes committed imports of new jobs that a crash interrupted, discards the others"""
        imports_folder = os.path.join(
            self.get_package_path(load_id), PackageStorage.JOB_IMPORTS_FOLDER
        )
        # packages created by older dlt versions have none of the folders
        self.storage.create_folder(imports_folder, exists_ok=True)
        self.storage.create_folder(self.get_last_jobs_folder_path(load_id), exists_ok=True)
        for import_folder in self.storage.list_folder_dirs(imports_folder):
            committed_file = os.path.join(
                import_folder, PackageStorage.JOB_IMPORT_COMMITTED_FILE_NAME
            )
            if self.storage.has_file(committed_file):
                self._move_imported_jobs(load_id, import_folder)
            else:
                self.storage.delete_folder(import_folder, recursively=True)

    def start_job(self, load_id: str, file_name: str) -> str:
        started_path = self.get_job_file_path(
            load_id, PackageStorage.STARTED_JOBS_FOLDER, file_name
        )
        self.storage.atomic_rename(self.get_new_job_file_path(load_id, file_name), started_path)
        return self.storage.make_full_path(started_path)

    def fail_job(self, load_id: str, file_name: str, failed_message: Optional[str]) -> str:
        # save the exception to failed jobs
        if failed_message:
            self.storage.save(
                self.get_job_file_path(
                    load_id, PackageStorage.FAILED_JOBS_FOLDER, file_name + JOB_EXCEPTION_EXTENSION
                ),
                failed_message,
            )

        # move to failed jobs
        return self._move_job(
            load_id,
            PackageStorage.STARTED_JOBS_FOLDER,
            PackageStorage.FAILED_JOBS_FOLDER,
            file_name,
        )

    def fail_retried_job(self, load_id: str, file_name: str) -> str:
        """
        Fails a retried job that is currently in new_jobs. Copies the last exception to
        failed_jobs/; the full per-retry history is kept in the exceptions folder.
        """
        source_fn = ParsedLoadJobFileName.parse(file_name)
        _, failed_message = self.get_last_job_exception(load_id, source_fn)
        if failed_message:
            self.storage.save(
                self.get_job_file_path(
                    load_id, PackageStorage.FAILED_JOBS_FOLDER, file_name + JOB_EXCEPTION_EXTENSION
                ),
                failed_message,
            )

        return self._move_job(
            load_id,
            PackageStorage.NEW_JOBS_FOLDER,
            PackageStorage.FAILED_JOBS_FOLDER,
            file_name,
        )

    def retry_job(
        self,
        load_id: str,
        file_name: str,
        failed_message: str,
        exception_type: TExceptionType,
    ) -> str:
        self._save_job_exception(
            load_id,
            file_name,
            failed_message,
            exception_type=exception_type,
        )
        # when retrying job we must increase the retry count
        source_fn = ParsedLoadJobFileName.parse(file_name)
        dest_fn = source_fn.with_retry()
        # move it directly to new file name
        return self._move_job(
            load_id,
            PackageStorage.STARTED_JOBS_FOLDER,
            PackageStorage.NEW_JOBS_FOLDER,
            file_name,
            dest_fn.file_name(),
        )

    def retry_failed_job(self, load_id: str, file_name: str) -> str:
        """
        Retry a job that is currently in failed_jobs.
        Moves exception to exceptions/ folder and job to new_jobs with retry count increased.
        """
        job_info = ParsedLoadJobFileName.parse(file_name)

        failed_exception_path = self.get_job_file_path(
            load_id, PackageStorage.FAILED_JOBS_FOLDER, file_name + JOB_EXCEPTION_EXTENSION
        )
        exception_message: Optional[str] = None
        if self.storage.has_file(failed_exception_path):
            exception_message = self.storage.load(failed_exception_path)
            self.storage.delete(failed_exception_path)

        if exception_message:
            self._save_job_exception(
                load_id,
                file_name,
                exception_message,
                exception_type="terminal",  # since it was in failed jobs
            )

        dest_fn = job_info.with_retry()
        return self._move_job(
            load_id,
            PackageStorage.FAILED_JOBS_FOLDER,
            PackageStorage.NEW_JOBS_FOLDER,
            file_name,
            dest_fn.file_name(),
        )

    def complete_job(self, load_id: str, file_name: str) -> str:
        return self._move_job(
            load_id,
            PackageStorage.STARTED_JOBS_FOLDER,
            PackageStorage.COMPLETED_JOBS_FOLDER,
            file_name,
        )

    #
    # Pending transitions
    #

    def _pending_transition_path(self, load_id: str, file_name: str) -> str:
        return os.path.join(
            self.get_package_path(load_id),
            PackageStorage.PENDING_TRANSITIONS_FOLDER,
            file_name,
        )

    def save_pending_transition(
        self,
        load_id: str,
        file_name: str,
        state: str,
        failed_message: Optional[str] = None,
        external_job_id: Optional[str] = None,
    ) -> None:
        """Atomically saves a pending transition marker."""
        rel_path = self._pending_transition_path(load_id, file_name)
        transition = PendingTransition(state, failed_message, external_job_id)
        self.storage.save(rel_path, json.dumps(transition._asdict()))

    def load_pending_transition(self, load_id: str, file_name: str) -> Optional[PendingTransition]:
        """Returns the pending transition marker of a job file if it exists."""
        rel_path = self._pending_transition_path(load_id, file_name)
        if self.storage.has_file(rel_path):
            data = json.loads(self.storage.load(rel_path))
            # markers of older dlt versions have no external job id
            return PendingTransition(
                data["state"], data["failed_message"], data.get("external_job_id")
            )
        return None

    def list_pending_transitions(self, load_id: str) -> Sequence[str]:
        """Lists file names in the pending transitions folder."""
        folder = os.path.join(
            self.get_package_path(load_id),
            PackageStorage.PENDING_TRANSITIONS_FOLDER,
        )
        if self.storage.has_folder(folder):
            return self.storage.list_folder_files(folder, to_root=False)
        return []

    def clear_pending_transition(self, load_id: str, file_name: str) -> None:
        """Removes a pending transition marker file."""
        rel_path = self._pending_transition_path(load_id, file_name)
        if self.storage.has_file(rel_path):
            self.storage.delete(rel_path)

    #
    # Create and drop entities
    #

    def create_package(
        self, load_id: str, initial_state: TLoadPackageState = None, schema: Schema = None
    ) -> None:
        self.storage.create_folder(load_id)
        # create processing directories
        self.storage.create_folder(os.path.join(load_id, PackageStorage.NEW_JOBS_FOLDER))
        self.storage.create_folder(os.path.join(load_id, PackageStorage.COMPLETED_JOBS_FOLDER))
        self.storage.create_folder(os.path.join(load_id, PackageStorage.FAILED_JOBS_FOLDER))
        self.storage.create_folder(os.path.join(load_id, PackageStorage.STARTED_JOBS_FOLDER))
        self.storage.create_folder(os.path.join(load_id, PackageStorage.EXCEPTIONS_FOLDER))
        self.storage.create_folder(os.path.join(load_id, PackageStorage.PENDING_TRANSITIONS_FOLDER))
        self.storage.create_folder(self.get_last_jobs_folder_path(load_id))
        self.storage.create_folder(os.path.join(load_id, PackageStorage.JOB_IMPORTS_FOLDER))
        # `.restore` is created lazily by save_pipeline_state; its presence means a snapshot exists
        # use initial state or create a new by loading non existing state
        state = self.get_load_package_state(load_id) if initial_state is None else initial_state
        if not state.get("created_at"):
            # try to parse load_id as unix timestamp
            try:
                created_at = float(load_id)
            except Exception:
                created_at = precise_time()
            state["created_at"] = datetime.datetime.fromtimestamp(
                created_at, tz=datetime.timezone.utc
            )
        self.save_load_package_state(load_id, state)
        if schema:
            self.save_schema(load_id, schema)

    def migrate_package(
        self, load_id: str, from_version: semver.Version, to_version: semver.Version
    ) -> None:
        """Migrates load package using load/normalize storage version"""
        if from_version == "1.0.0" and from_version < to_version:
            self.storage.create_folder(
                os.path.join(load_id, PackageStorage.PENDING_TRANSITIONS_FOLDER), exists_ok=True
            )
            from_version = semver.Version.parse("1.0.1")
        if from_version == "1.0.1" and from_version < to_version:
            self.storage.create_folder(
                os.path.join(load_id, PackageStorage.EXCEPTIONS_FOLDER), exists_ok=True
            )

    def complete_loading_package(self, load_id: str, load_state: TLoadPackageStatus) -> str:
        """Completes loading the package by writing marker file with`package_state. Returns path to the completed package"""
        load_path = self.get_package_path(load_id)
        if self.is_package_completed(load_id):
            raise LoadPackageAlreadyCompleted(load_id)
        # save marker file
        self.storage.save(
            os.path.join(load_path, PackageStorage.PACKAGE_COMPLETED_FILE_NAME), load_state
        )
        # TODO: also modify state
        return load_path

    def remove_completed_jobs(self, load_id: str) -> None:
        """Deletes completed jobs. If package has failed jobs, nothing gets deleted."""
        has_failed_jobs = len(self.list_failed_jobs(load_id)) > 0
        # delete completed jobs
        if not has_failed_jobs:
            self.storage.delete_folder(
                self.get_job_state_folder_path(load_id, PackageStorage.COMPLETED_JOBS_FOLDER),
                recursively=True,
            )

    def is_empty_package(self, load_id: str) -> bool:
        # a package that is being processed (applied schema update already written) is never considered empty.
        applied_schema_update_file = os.path.join(
            self.get_package_path(load_id), PackageStorage.APPLIED_SCHEMA_UPDATES_FILE_NAME
        )
        if self.storage.has_file(applied_schema_update_file):
            return False
        package_state = self.get_load_package_state(load_id)
        # package with jobs or any drop/truncate commands is not empty
        dropped_tables = package_state.get("dropped_tables", [])
        truncated_tables = package_state.get("truncated_tables", [])
        return (
            len(dropped_tables) == 0
            and len(truncated_tables) == 0
            and len(self.list_new_jobs(load_id)) == 0
        )

    def get_schema_update_file(self, load_id: str) -> Optional[TSchemaTables]:
        """Reads the update file from load package `load_id` and returns its content.
        Returns none if update file is already processed
        """
        package_path = self.get_package_path(load_id)
        if not self.storage.has_folder(package_path):
            raise FileNotFoundError(package_path)
        schema_update_file = os.path.join(package_path, PackageStorage.SCHEMA_UPDATES_FILE_NAME)
        if self.storage.has_file(schema_update_file):
            schema_update: TSchemaTables = json.loads(self.storage.load(schema_update_file))
            return schema_update
        else:
            return None

    def delete_package(self, load_id: str, not_exists_ok: bool = False) -> None:
        package_path = self.get_package_path(load_id)
        if not self.storage.has_folder(package_path):
            if not_exists_ok:
                return
            raise LoadPackageNotFound(load_id)
        self.storage.delete_folder(package_path, recursively=True)

    def load_schema(self, load_id: str) -> Schema:
        return Schema.from_dict(self._load_schema(load_id), validate_schema=False)

    def schema_name(self, load_id: str) -> str:
        """Gets schema name associated with the package"""
        schema_dict: TStoredSchema = self._load_schema(load_id)  # type: ignore[assignment]
        return schema_dict["name"]

    def save_schema(self, load_id: str, schema: Schema) -> str:
        # save a schema to a temporary load package
        dump = json.dumps(schema.to_dict())
        return self.storage.save(os.path.join(load_id, PackageStorage.SCHEMA_FILE_NAME), dump)

    def save_schema_updates(self, load_id: str, schema_update: TSchemaTables) -> None:
        with self.storage.open_file(
            os.path.join(load_id, PackageStorage.SCHEMA_UPDATES_FILE_NAME), mode="wb"
        ) as f:
            json.dump(schema_update, f)

    def cancel(self, load_id: str) -> None:
        """Sets cancel flag currently used for inter-process signalling"""
        package_path = self.get_package_path(load_id)
        if not self.storage.has_folder(package_path):
            raise LoadPackageNotFound(load_id)
        self.storage.touch_file(os.path.join(package_path, self.CANCEL_PACKAGE_FILE_NAME))

    def raise_if_cancelled(self, load_id: str) -> None:
        """Raise an exception if package is cancelled"""
        package_path = self.get_package_path(load_id)
        if not self.storage.has_folder(package_path):
            raise LoadPackageNotFound(load_id)
        if self.storage.has_file(os.path.join(package_path, self.CANCEL_PACKAGE_FILE_NAME)):
            raise LoadPackageCancelled(load_id)

    #
    # Progress reporting (inter-process signalling for normalize workers)
    #

    def get_progress_dir(self, load_id: str) -> str:
        """Gets the relative path to the progress directory within a package."""
        return os.path.join(self.get_package_path(load_id), self.PROGRESS_DIR)

    def create_progress_dir(self, load_id: str) -> None:
        """Creates the progress directory within a package."""
        self.storage.create_folder(self.get_progress_dir(load_id), exists_ok=True)

    def write_progress(self, load_id: str, table_counts: Dict[str, int]) -> None:
        """Writes buffered table→count pairs as a JSON progress file (atomic via rename)."""
        if not table_counts:
            return
        progress_dir = self.get_progress_dir(load_id)
        file_path = os.path.join(progress_dir, uniq_id() + ".progress.json")
        self.storage.save(file_path, json.dumps(table_counts))

    def collect_progress(self, load_id: str) -> Dict[str, int]:
        """Reads and deletes all progress files, returning aggregated table→items_count."""
        result: Dict[str, int] = {}
        progress_dir = self.get_progress_dir(load_id)
        try:
            files = self.storage.list_folder_files(progress_dir, to_root=True)
        except OSError:
            return result
        for file_path in files:
            if not file_path.endswith(".progress.json"):
                continue
            try:
                data = self.storage.load(file_path)
                self.storage.delete(file_path)
            except OSError:
                # can't read or delete — retry next poll
                continue
            try:
                counts: Dict[str, int] = json.loads(data)
                for table, count in counts.items():
                    result[table] = result.get(table, 0) + count
            except (ValueError, KeyError):
                pass
        return result

    def cleanup_progress(self, load_id: str) -> None:
        """Removes the progress directory and all its contents."""
        try:
            self.storage.delete_folder(self.get_progress_dir(load_id), recursively=True)
        except NotADirectoryError:
            pass

    #
    # Load package state
    #

    def get_load_package_state(self, load_id: str) -> TLoadPackageState:
        package_path = self.get_package_path(load_id)
        if not self.storage.has_folder(package_path):
            raise LoadPackageNotFound(load_id)
        try:
            state_dump = self.storage.load(self.get_load_package_state_path(load_id))
            state = json_decode_state(state_dump)
            return migrate_load_package_state(
                state, state["_state_engine_version"], LOAD_PACKAGE_STATE_ENGINE_VERSION
            )
        except FileNotFoundError:
            return default_load_package_state()

    def save_load_package_state(self, load_id: str, state: TLoadPackageState) -> None:
        package_path = self.get_package_path(load_id)
        if not self.storage.has_folder(package_path):
            raise LoadPackageNotFound(load_id)
        bump_loadpackage_state_version_if_modified(state)
        self.storage.save(
            self.get_load_package_state_path(load_id),
            json_encode_state(state),
        )

    def get_load_package_state_path(self, load_id: str) -> str:
        package_path = self.get_package_path(load_id)
        return os.path.join(package_path, PackageStorage.LOAD_PACKAGE_STATE_FILE_NAME)

    def set_abort_flag(self, load_id: str) -> None:
        """Mark a package to be aborted on the next load.

        Args:
            load_id: Load package ID to mark for abort
        """
        state = self.get_load_package_state(load_id)
        state["abort_requested"] = True
        # aborting again deletes also the packages extracted after an interrupted abort
        state.pop("abort_cleaned_up", None)
        self.save_load_package_state(load_id, state)

    def has_abort_flag(self, load_id: str) -> bool:
        """Check if a package is marked for abort.

        Args:
            load_id: Load package ID to check

        Returns:
            True if the package is marked for abort
        """
        state = self.get_load_package_state(load_id)
        return state.get("abort_requested", False)

    def save_pipeline_state(
        self, load_id: str, state_blob: Optional[str], schema_blobs: Dict[str, str]
    ) -> bool:
        """Saves local pipeline state and schema blobs taken at package start to `.restore`.
        No-op when a snapshot already exists. Returns True when the snapshot was written."""
        if self.can_restore_pipeline_state(load_id):
            return False
        restore_path = os.path.join(load_id, PackageStorage.RESTORE_FOLDER)
        # create the folder so an empty snapshot (no state, no schemas) is still recorded
        self.storage.create_folder(restore_path)
        if state_blob is not None:
            self.storage.save(
                os.path.join(restore_path, PackageStorage.RESTORE_STATE_FILE_NAME), state_blob
            )
        if schema_blobs:
            self.storage.create_folder(os.path.join(load_id, PackageStorage.RESTORE_SCHEMAS_FOLDER))
        for name, blob in schema_blobs.items():
            self.storage.save(
                os.path.join(load_id, PackageStorage.RESTORE_SCHEMAS_FOLDER, f"{name}.schema.json"),
                blob,
            )
        return True

    def can_restore_pipeline_state(self, load_id: str) -> bool:
        # a snapshot is written into a temporary package and promoted atomically, so it is never
        # partially visible - the presence of the `.restore` folder means the snapshot exists
        return self.storage.has_folder(os.path.join(load_id, PackageStorage.RESTORE_FOLDER))

    def load_pipeline_state(self, load_id: str) -> Tuple[Optional[str], Dict[str, str]]:
        """Loads (state blob, schema blobs by name) from `.restore` of a package.

        Raises:
            FileNotFoundError: If the package has no completed snapshot.
        """
        if not self.can_restore_pipeline_state(load_id):
            raise FileNotFoundError(os.path.join(load_id, PackageStorage.RESTORE_FOLDER))
        state_blob: Optional[str] = None
        state_path = os.path.join(
            load_id, PackageStorage.RESTORE_FOLDER, PackageStorage.RESTORE_STATE_FILE_NAME
        )
        if self.storage.has_file(state_path):
            state_blob = self.storage.load(state_path)
        schema_blobs: Dict[str, str] = {}
        schemas_path = os.path.join(load_id, PackageStorage.RESTORE_SCHEMAS_FOLDER)
        with contextlib.suppress(FileNotFoundError):
            for schema_file in self.storage.list_folder_files(schemas_path, to_root=False):
                name = schema_file[: -len(".schema.json")]
                schema_blobs[name] = self.storage.load(os.path.join(schemas_path, schema_file))
        return state_blob, schema_blobs

    #
    # Abort package
    #
    def abort_package(self, load_id: str) -> None:
        """Aborts a package by moving all retried jobs in new_jobs to failed_jobs. Raises
        `LoadPackageInconsistent` when jobs are still in started_jobs. Does NOT complete
        the package - that's the loader's responsibility."""
        if started_jobs := self.list_started_jobs(load_id):
            # loader replays pending transitions of started jobs before aborting
            raise LoadPackageInconsistent(
                load_id,
                f"{len(started_jobs)} started jobs must be resolved before the package can be"
                " aborted. run the pipeline to replay their pending transitions",
            )
        for job_file, _ in self.list_retried_new_jobs(load_id):
            self.fail_retried_job(load_id, os.path.basename(job_file))

    #
    # Get package info
    #

    def get_load_package_jobs(
        self, load_id: str
    ) -> Dict[TPackageJobState, List[ParsedLoadJobFileName]]:
        """Gets all jobs in a package and returns them as lists assigned to a particular state."""
        package_path = self.get_package_path(load_id)
        if not self.storage.has_folder(package_path):
            raise LoadPackageNotFound(load_id)
        all_jobs: Dict[TPackageJobState, List[ParsedLoadJobFileName]] = {}
        for state in WORKING_FOLDERS:
            jobs: List[ParsedLoadJobFileName] = []
            with contextlib.suppress(FileNotFoundError):
                # we ignore if load package lacks one of working folders. completed_jobs may be deleted on archiving
                if state == PackageStorage.NEW_JOBS_FOLDER:
                    files = self.list_new_jobs(load_id)
                else:
                    files = self.storage.list_folder_files(
                        self.get_job_state_folder_path(load_id, state)
                    )
                for file in files:
                    if not file.endswith(JOB_EXCEPTION_EXTENSION):
                        jobs.append(ParsedLoadJobFileName.parse(file))
            all_jobs[state] = jobs
        return all_jobs

    def get_load_package_info(self, load_id: str) -> LoadPackageInfo:
        """Gets information on normalized/completed package with given load_id, all jobs and their statuses.

        Will reach to the file system to get additional stats, mtime, also collects exceptions for failed jobs.
        NOTE: do not call this function often. it should be used only to generate metrics
        """
        package_path = self.get_package_path(load_id)
        package_jobs = self.get_load_package_jobs(load_id)

        package_created_at: DateTime = None
        package_state = self.initial_state
        applied_update: TSchemaTables = {}

        # check if package completed
        completed_file_path = os.path.join(package_path, PackageStorage.PACKAGE_COMPLETED_FILE_NAME)
        if self.storage.has_file(completed_file_path):
            package_created_at = pendulum.from_timestamp(
                os.path.getmtime(self.storage.make_full_path(completed_file_path))
            )
            package_state = self.storage.load(completed_file_path)

        # check if schema updates applied
        applied_schema_update_file = os.path.join(
            package_path, PackageStorage.APPLIED_SCHEMA_UPDATES_FILE_NAME
        )
        if self.storage.has_file(applied_schema_update_file):
            applied_update = json.loads(self.storage.load(applied_schema_update_file))
        schema = Schema.from_dict(self._load_schema(load_id), validate_schema=False)
        load_package_state = self.get_load_package_state(load_id)

        # read jobs with all statuses, external job ids come from the persisted job metrics
        all_job_infos: Dict[TPackageJobState, List[LoadJobInfo]] = {}
        for state, jobs in package_jobs.items():
            all_job_infos[state] = [
                self._read_job_file_info(
                    load_id, state, job, package_created_at, load_package_state.get("load_metrics")
                )
                for job in jobs
            ]

        # read refresh mode and drop/truncate info from package state. the load step records
        # the tables it actually dropped/truncated, until then the requested tables are used
        dropped_tables = load_package_state.get("applied_dropped_tables") or [
            table["name"] for table in load_package_state.get("dropped_tables", [])
        ]
        truncated_tables = load_package_state.get("applied_truncated_tables") or [
            table["name"] for table in load_package_state.get("truncated_tables", [])
        ]

        return LoadPackageInfo(
            load_id,
            self.storage.make_full_path(package_path),
            package_state,
            schema,
            applied_update,
            package_created_at,
            all_job_infos,
            refresh=load_package_state.get("refresh"),
            dropped_tables=dropped_tables or [],
            truncated_tables=truncated_tables or [],
            has_pending_transitions=bool(self.list_pending_transitions(load_id)),
        )

    def get_job_failed_message(self, load_id: str, job: ParsedLoadJobFileName) -> str:
        """Get exception message of a failed job."""
        rel_path = self.get_job_file_path(load_id, "failed_jobs", job.file_name())
        if not self.storage.has_file(rel_path):
            raise FileNotFoundError(rel_path)
        failed_message: str = None
        with contextlib.suppress(FileNotFoundError):
            failed_message = self.storage.load(rel_path + JOB_EXCEPTION_EXTENSION)
        return failed_message

    def get_last_job_exception(
        self, load_id: str, job: ParsedLoadJobFileName
    ) -> Tuple[TExceptionType, Optional[str]]:
        """Gets exception type and message saved at the last retry of a job in new_jobs.
        Exception type defaults to `transient` when unknown - such job may be retried."""
        rel_path = self.get_job_file_path(load_id, "new_jobs", job.file_name())
        if not self.storage.has_file(rel_path):
            raise FileNotFoundError(rel_path)
        # exception was saved at previous retry count
        prev_retry_job = job._replace(retry_count=job.retry_count - 1)
        exception_path = os.path.join(
            self.get_package_path(load_id),
            PackageStorage.EXCEPTIONS_FOLDER,
            prev_retry_job.to_exception_file_name(),
        )
        exception_type: TExceptionType = "transient"
        failed_message: Optional[str] = None
        with contextlib.suppress(FileNotFoundError):
            exception_type, failed_message = self._parse_job_exception(
                self.storage.load(exception_path)
            )
        return exception_type, failed_message

    def list_job_exceptions(
        self, load_id: str, job: ParsedLoadJobFileName
    ) -> List[Tuple[int, TExceptionType, str]]:
        """Reads all exception messages recorded for a job across its retries, oldest first,
        as (retry number, exception type, message) tuples."""
        exceptions_folder = os.path.join(
            self.get_package_path(load_id), PackageStorage.EXCEPTIONS_FOLDER
        )
        job_prefix = f"{job.table_name}.{job.file_id}."
        result: List[Tuple[int, TExceptionType, str]] = []
        with contextlib.suppress(FileNotFoundError):
            for exc_file in self.storage.list_folder_files(exceptions_folder, to_root=False):
                if not (
                    exc_file.startswith(job_prefix) and exc_file.endswith(JOB_EXCEPTION_EXTENSION)
                ):
                    continue
                retry_part = exc_file[len(job_prefix) : -len(JOB_EXCEPTION_EXTENSION)]
                if not retry_part.isdigit():
                    continue
                exc_type, message = self._parse_job_exception(
                    self.storage.load(os.path.join(exceptions_folder, exc_file))
                )
                result.append((int(retry_part), exc_type, message))
        return sorted(result)

    @staticmethod
    def _parse_job_exception(content: str) -> Tuple[TExceptionType, str]:
        """Parses a `.exception` file: first line `retry: <type>`, remainder the message.
        Unknown type defaults to `transient`."""
        exception_type: TExceptionType = "transient"
        message = content
        with contextlib.suppress(ValueError, IndexError):
            first_line, message = content.split("\n", 1)
            if first_line.split(": ", 1)[1] == "terminal":
                exception_type = "terminal"
        return exception_type, message

    def job_to_job_info(
        self, load_id: str, state: TPackageJobState, job: ParsedLoadJobFileName
    ) -> LoadJobInfo:
        """Creates partial job info by converting job object. size, mtime and failed message will not be populated"""
        full_path = os.path.join(
            self.storage.storage_path, self.get_job_file_path(load_id, state, job.file_name())
        )
        return LoadJobInfo(
            state,
            full_path,
            0,
            None,
            0,
            job,
            None,
        )

    def _read_job_file_info(
        self,
        load_id: str,
        state: TPackageJobState,
        job: ParsedLoadJobFileName,
        now: DateTime = None,
        load_metrics: Dict[str, Any] = None,
    ) -> LoadJobInfo:
        """Creates job info by reading additional props from storage and `load_metrics` of the package"""
        failed_message = None
        external_job_id = None
        # metrics are kept per job id, use them only if they come from this attempt
        job_metrics = (load_metrics or {}).get(job.job_id())
        if job_metrics and job_metrics.get("retry_count") == job.retry_count:
            external_job_id = job_metrics.get("external_job_id")
        job_file_path = self.get_job_file_path(load_id, state, job.file_name())
        if state == "failed_jobs":
            failed_message = self.get_job_failed_message(load_id, job)
        elif state == "new_jobs":
            job_file_path = self.get_new_job_file_path(load_id, job.file_name())
            if job.retry_count > 0:
                # exception recorded at the last retry
                _, failed_message = self.get_last_job_exception(load_id, job)
        full_path = os.path.join(self.storage.storage_path, job_file_path)
        st = os.stat(full_path)
        return LoadJobInfo(
            state,
            full_path,
            st.st_size,
            pendulum.from_timestamp(st.st_mtime),
            PackageStorage._job_elapsed_time_seconds(full_path, now.timestamp() if now else None),
            job,
            failed_message,
            external_job_id,
        )

    #
    # Utils
    #

    def _move_job(
        self,
        load_id: str,
        source_folder: TPackageJobState,
        dest_folder: TPackageJobState,
        file_name: str,
        new_file_name: str = None,
    ) -> str:
        # ensure we move file names, not paths
        assert file_name == FileStorage.get_file_name_from_file_path(file_name)

        dest_path = self.get_job_file_path(load_id, dest_folder, new_file_name or file_name)
        self.storage.atomic_rename(
            self.get_job_file_path(load_id, source_folder, file_name), dest_path
        )
        return self.storage.make_full_path(dest_path)

    def _move_imported_jobs(self, load_id: str, import_folder: str) -> None:
        new_jobs_folder = self.get_job_state_folder_path(load_id, PackageStorage.NEW_JOBS_FOLDER)
        for folder in (import_folder, os.path.join(import_folder, PackageStorage.LAST_JOBS_FOLDER)):
            # a crash may interrupt the delete below
            if not self.storage.has_folder(folder):
                continue
            for job_file in self.storage.list_folder_files(folder):
                if os.path.basename(job_file) == PackageStorage.JOB_IMPORT_COMMITTED_FILE_NAME:
                    continue
                self.storage.atomic_rename(
                    job_file,
                    os.path.join(new_jobs_folder, os.path.relpath(job_file, import_folder)),
                )
        self.storage.delete_folder(import_folder, recursively=True)

    def _load_schema(self, load_id: str) -> DictStrAny:
        schema_path = os.path.join(load_id, PackageStorage.SCHEMA_FILE_NAME)
        return json.loads(self.storage.load(schema_path))  # type: ignore[no-any-return]

    def _save_job_exception(
        self,
        load_id: str,
        file_name: str,
        exception_message: str,
        exception_type: TExceptionType,
    ) -> None:
        """Save exception message for a job in the exceptions folder

        Args:
            load_id: Load package ID
            file_name: Current job file name (with retry count)
            exception_message: Full exception traceback/message
            exception_type: "terminal" or "transient"

        The exception file is stored as: exceptions/job_name.retry_N.exception
        First line indicates: "retry: terminal" or "retry: transient"
        """
        job_info = ParsedLoadJobFileName.parse(file_name)
        exception_file_name = job_info.to_exception_file_name()
        exception_path = os.path.join(
            self.get_package_path(load_id),
            PackageStorage.EXCEPTIONS_FOLDER,
            exception_file_name,
        )
        first_line = f"retry: {exception_type}"
        content = f"{first_line}\n{exception_message}"
        self.storage.save(exception_path, content)

    @staticmethod
    def build_job_file_name(
        table_name: str,
        file_id: str,
        retry_count: int = 0,
        validate_components: bool = True,
        loader_file_format: TLoaderFileFormat = None,
    ) -> str:
        if validate_components:
            FileStorage.validate_file_name_component(table_name)
        fn = f"{table_name}.{file_id}.{int(retry_count)}"
        if loader_file_format:
            format_spec = DataWriter.writer_spec_from_file_format(loader_file_format, "object")
            return fn + f".{format_spec.file_extension}"
        return fn

    @staticmethod
    def is_package_partially_loaded(package_info: LoadPackageInfo) -> bool:
        """Checks if a package may have modified the destination: some jobs completed while
        others did not, the schema was migrated at the destination while jobs remained, a
        pending new job was retried more than once (an earlier attempt may have written), or
        a job committed but was not yet moved."""
        if package_info.has_pending_transitions:
            return True
        all_jobs_count = sum(len(package_info.jobs[job_state]) for job_state in WORKING_FOLDERS)
        completed_jobs_count = len(package_info.jobs["completed_jobs"])
        not_completed = all_jobs_count - completed_jobs_count
        # some jobs completed, or the schema was migrated at the destination, while others did not
        if not_completed > 0 and (completed_jobs_count or package_info.schema_update):
            return True
        # a pending job retried more than once may have written on an earlier attempt
        for job in package_info.jobs["new_jobs"]:
            if job.job_file_info.retry_count > 1:
                return True
        return False

    @staticmethod
    def partially_loaded_warning(load_id: str) -> str:
        """Warning shown for a package that may have modified the destination inconsistently."""
        return (
            f"Package {load_id} is partially loaded. Data in the destination could be modified by"
            " one of the completed load jobs while others were not yet executed or were retried, so"
            " the destination may be in an inconsistent state. We recommend that you retry the load"
            f" or review the incident before dropping pending packages. See {PARTIAL_LOAD_DOCS_URL}"
            " for details."
        )

    @staticmethod
    def _job_elapsed_time_seconds(file_path: str, now_ts: float = None) -> float:
        return (now_ts or precise_time()) - os.path.getmtime(file_path)

    @staticmethod
    def filter_jobs_for_table(
        all_jobs: Iterable[Tuple[TPackageJobState, ParsedLoadJobFileName]], table_name: str
    ) -> Sequence[Tuple[TPackageJobState, ParsedLoadJobFileName]]:
        return [job for job in all_jobs if job[1].table_name == table_name]


@configspec
class LoadPackageStateInjectableContext(ContainerInjectableContext):
    storage: PackageStorage = None
    load_id: str = None
    can_create_default: ClassVar[bool] = False
    global_affinity: ClassVar[bool] = False

    def commit(self) -> None:
        with self.state_save_lock:
            self.storage.save_load_package_state(self.load_id, self.state)

    def on_resolved(self) -> None:
        self.state_save_lock = threading.Lock()
        self.state = self.storage.get_load_package_state(self.load_id)


def load_package_state() -> TLoadPackage:
    """Get full load package state present in current context. Across all threads this will be the same in memory dict."""
    container = Container()
    # get injected state if present. injected load package state is typically "managed" so changes will be persisted
    # if you need to save the load package state during a load, you need to call commit_load_package_state
    try:
        state_ctx = container[LoadPackageStateInjectableContext]
    except ContextDefaultCannotBeCreated:
        raise CurrentLoadPackageStateNotAvailable()
    return TLoadPackage(state=state_ctx.state, load_id=state_ctx.load_id)


def commit_load_package_state() -> None:
    """Commit load package state present in current context. This is thread safe."""
    container = Container()
    try:
        state_ctx = container[LoadPackageStateInjectableContext]
    except ContextDefaultCannotBeCreated:
        raise CurrentLoadPackageStateNotAvailable()
    state_ctx.commit()


def destination_state() -> DictStrAny:
    """Get segment of load package state that is specific to the current destination."""
    lp = load_package_state()
    return lp["state"].setdefault("destination_state", {})


def clear_destination_state(commit: bool = True) -> None:
    """Clear segment of load package state that is specific to the current destination. Optionally commit to load package."""
    lp = load_package_state()
    lp["state"].pop("destination_state", None)
    if commit:
        commit_load_package_state()
