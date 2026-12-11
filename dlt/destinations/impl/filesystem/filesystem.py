import posixpath
import os
import time as _time
import base64
import weakref
from contextlib import contextmanager
from types import TracebackType
from typing import (
    ClassVar,
    List,
    Type,
    Iterable,
    Iterator,
    Optional,
    Tuple,
    Sequence,
    Set,
    cast,
    Any,
    Dict,
    TYPE_CHECKING,
)
from fsspec import AbstractFileSystem
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
    RetryCallState,
)

from dlt.common import logger, time, json
from dlt.common.destination.utils import resolve_merge_strategy, resolve_replace_strategy
from dlt.common.metrics import LoadJobMetrics
from dlt.common.schema.exceptions import TableNotFound
from dlt.common.schema.typing import (
    C_DLT_LOAD_ID,
    C_DLT_LOADS_TABLE_LOAD_ID,
    TTableFormat,
    TTableSchemaColumns,
    UPSERT_MERGE_STRATEGIES,
)
from dlt.common.storages.exceptions import (
    CurrentLoadPackageStateNotAvailable,
    NoMigrationPathException,
    UnsupportedStorageVersionException,
)
from dlt.common.storages.fsspec_filesystem import (
    AZURE_BLOB_STORAGE_PROTOCOLS,
    GCS_PROTOCOLS,
    S3_PROTOCOLS,
    glob_files,
)
from datetime import datetime, timezone

from dlt.common.runners import create_thread_pool
from dlt.common.time import ensure_datetime_in_tz
from dlt.common.typing import ConfigValue, DictStrAny
from dlt.common.schema import Schema, TSchemaTables
from dlt.common.schema.utils import (
    get_columns_names_with_prop,
    get_nested_tables,
    has_table_seen_data,
    is_nested_table,
)
from dlt.common.storages import FileStorage, fsspec_from_config
from dlt.common.storages.load_package import (
    LoadJobInfo,
    ParsedLoadJobFileName,
    TPipelineStateDoc,
    load_package_state as current_load_package,
)
from dlt.destinations.sql_client import WithSqlClient, SqlClientBase
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.client import (
    FollowupJobRequest,
    PreparedTableSchema,
    SupportsOpenTables,
    TLoadJobState,
    RunnableLoadJob,
    JobClientBase,
    HasFollowupJobs,
    WithStagingDataset,
    WithStateSync,
    StorageSchemaInfo,
    StateInfo,
    LoadJob,
)
from dlt.common.destination.exceptions import (
    TableFormatNotSupported,
    WriteDispositionNotSupported,
    DestinationUndefinedEntity,
    OpenTableCatalogNotSupported,
    OpenTableFormatNotSupported,
)
from dlt.common.exceptions import MissingDependencyException
from dlt.common.schema.exceptions import SchemaCorruptedException
from dlt.destinations.job_impl import (
    ReferenceFollowupJobRequest,
    FinalizedLoadJob,
    FinalizedLoadJobWithFollowupJobs,
)
from dlt.destinations.impl.filesystem.configuration import (
    FilesystemDestinationClientConfiguration,
    HfFilesystemDestinationClientConfiguration,
)
from dlt.destinations.impl.filesystem.iceberg_adapter import (
    TABLE_PROPERTIES_HINT,
    get_partition_specs,
)
from dlt.destinations import path_utils
from dlt.destinations.exceptions import ReservedTableFilePath
from dlt.destinations.fs_client import FSClientBase
from dlt.destinations.utils import (
    verify_schema_merge_disposition,
    verify_schema_replace_disposition,
    verify_unsupported_merge_options,
)

CURRENT_VERSION: int = 2
SUPPORTED_VERSIONS: set[int] = {1, CURRENT_VERSION}

INIT_FILE_NAME = "init"
FILENAME_SEPARATOR = "__"
# s3 matches the botocore connection pool, sftp, gdrive and memory clients are not thread-safe
DEFAULT_DELETE_WORKERS: Dict[str, int] = {
    **{p: 10 for p in S3_PROTOCOLS},
    **{p: 32 for p in GCS_PROTOCOLS},
    **{p: 16 for p in AZURE_BLOB_STORAGE_PROTOCOLS},
    "file": 8,
}


class FilesystemLoadJob(RunnableLoadJob):
    def __init__(
        self,
        file_path: str,
    ) -> None:
        super().__init__(file_path)
        self._job_client: FilesystemClient = None

    def run(self) -> None:
        self.__is_local_filesystem = self._job_client.config.is_local_filesystem
        # We would like to avoid failing for local filesystem where
        # deeply nested directory will not exist before writing a file.
        # It `auto_mkdir` is disabled by default in fsspec so we made some
        # trade offs between different options and decided on this.
        remote_path = self.make_remote_path()
        if (
            not self._job_client.config.as_staging_destination
            and self._job_client.storage_versions[0] == 1
            and remote_path.endswith(".gz")
        ):
            remote_path = remote_path[:-3]
        if self.__is_local_filesystem:
            # use os.path for local file name
            self._job_client.fs_client.makedirs(os.path.dirname(remote_path), exist_ok=True)
        self._job_client.fs_client.put_file(self._file_path, remote_path)

    @property
    def load_package_timestamp(self) -> Optional[datetime]:
        # package state is optional
        try:
            # UTC, never the context timezone: this timestamp renders into the object path
            return ensure_datetime_in_tz(
                current_load_package()["state"]["created_at"], timezone.utc
            )
        except CurrentLoadPackageStateNotAvailable:
            return None

    def make_remote_file_path(self, file_name: str) -> str:
        """Returns path on remote filesystem to move file to, without scheme and dataset."""
        return path_utils.create_path(
            layout=self._job_client.config.layout,
            file_name=file_name,
            schema_name=self._job_client.schema.name,
            load_id=self._load_id,
            current_datetime=self._job_client.config.current_datetime,
            load_package_timestamp=self.load_package_timestamp,
            extra_placeholders=self._job_client.config.extra_placeholders,
        )

    def make_remote_path(self) -> str:
        """Returns path on remote filesystem to move file(s) to, without scheme, but with dataset.

        For local filesystem a native path is used.
        """
        remote_file_path = self.make_remote_file_path(self._file_name)
        # pick local filesystem pathlib or posix for buckets
        pathlib = self._job_client.config.pathlib
        # path.join does not normalize separators and available
        # normalization functions are very invasive and may strip the trailing separator
        return pathlib.join(  # type: ignore[no-any-return]
            self._job_client.dataset_path,
            path_utils.normalize_path_sep(pathlib, remote_file_path),
        )

    def make_remote_url(self) -> str:
        """Returns path on a remote filesystem as a full url including scheme."""
        return self._job_client.make_remote_url(self.make_remote_path())

    def metrics(self) -> Optional[LoadJobMetrics]:
        m = super().metrics()
        # job client not available before run_managed called
        if not self._job_client:
            return m
        return m._replace(remote_url=self.make_remote_url())


class ReferenceFollowupJob(FilesystemLoadJob):
    def __init__(self, file_path: str) -> None:
        super().__init__(file_path=file_path)
        self.file_paths = ReferenceFollowupJobRequest.resolve_references(self._file_path)

    def make_remote_path(self) -> str:
        return self._job_client.get_table_dir(self.load_table_name)


class TableFormatLoadFilesystemJob(ReferenceFollowupJob):
    @property
    def arrow_dataset(self) -> Any:
        from dlt.common.libs.pyarrow import open_local_arrow_dataset

        return open_local_arrow_dataset(self.file_paths)

    @property
    def _partition_columns(self) -> List[str]:
        return get_columns_names_with_prop(self._load_table, "partition")


class DeltaLoadFilesystemJob(TableFormatLoadFilesystemJob):
    def run(self) -> None:
        from dlt.common.libs.pyarrow import pyarrow as pa, get_local_dataset_reader
        from dlt.common.libs.deltalake import (
            write_delta_table,
            merge_delta_table,
            DeltaTable,
            deltalake_storage_options,
            get_delta_destination_scope,
        )

        logger.info(
            f"Will copy file(s) {self.file_paths} to delta table {self.make_remote_url()} [arrow"
            f" buffer: {pa.total_allocated_bytes()}]"
        )
        storage_options = deltalake_storage_options(
            self._job_client.config.credentials,
            self._job_client.config.deltalake_storage_options,
        )
        try:
            delta_table: DeltaTable = self._job_client.load_open_table(
                "delta", self.load_table_name
            )
        except DestinationUndefinedEntity:
            delta_table = None

        is_merge = self._load_table["write_disposition"] == "merge"
        predicate = None
        if is_merge and self._load_table.get("x-merge-strategy") == "delete-insert":
            # replaces the destination scope, also on the first load
            predicate = get_delta_destination_scope(self._load_table)

        with get_local_dataset_reader(self.file_paths) as arrow_rbr:  # RecordBatchReader
            if is_merge and predicate is None and delta_table is not None:
                merge_delta_table(
                    table=delta_table,
                    data=arrow_rbr,
                    schema=self._load_table,
                    load_table_name=self.load_table_name,
                    streamed_exec=self._job_client.config.deltalake_streamed_exec,
                )
            else:
                location = self._job_client.get_open_table_location("delta", self.load_table_name)
                write_delta_table(
                    table_or_uri=location if delta_table is None else delta_table,
                    data=arrow_rbr,
                    write_disposition=self._load_table["write_disposition"],
                    partition_by=self._partition_columns,
                    storage_options=storage_options,
                    configuration=self._job_client.config.deltalake_configuration,
                    predicate=predicate,
                )
        # release memory ASAP by deleting objects explicitly
        del delta_table
        logger.info(
            f"Copied {self.file_paths} to delta table {self.make_remote_url()} [arrow buffer:"
            f" {pa.total_allocated_bytes()}]"
        )


class IcebergLoadFilesystemJob(TableFormatLoadFilesystemJob):
    def run(self) -> None:
        from dlt.common.libs.pyiceberg import (
            write_iceberg_table,
            merge_iceberg_table,
            create_table,
        )

        arrow_dataset = self.arrow_dataset
        try:
            table = self._job_client.load_open_table(
                "iceberg",
                self.load_table_name,
                schema=arrow_dataset.schema,
            )
        except DestinationUndefinedEntity:
            location = self._job_client.get_open_table_location("iceberg", self.load_table_name)
            table_id = f"{self._job_client.dataset_name}.{self.load_table_name}"

            # merge config-level defaults with per-table adapter overrides
            config_properties = self._job_client.config.iceberg_table_properties
            adapter_properties: Optional[Dict[str, str]] = self._load_table.get(
                TABLE_PROPERTIES_HINT
            )  # type: ignore[assignment]
            if config_properties or adapter_properties:
                properties = {**(config_properties or {}), **(adapter_properties or {})}
            else:
                properties = None

            create_table(
                self._job_client.get_open_table_catalog("iceberg"),
                table_id,
                table_location=location,
                schema=arrow_dataset.schema,
                properties=properties,
                partition_fields=[
                    (spec.source_column, spec.get_transform(), spec.partition_field)
                    for spec in get_partition_specs(self._load_table, self._schema.name)
                ],
            )
            # run again with created table
            self.run()
            return

        if self._load_table["write_disposition"] == "merge" and table is not None:
            merge_iceberg_table(
                table=table,
                data=arrow_dataset.to_table(),
                schema=self._load_table,
                load_table_name=self.load_table_name,
            )
        else:
            write_iceberg_table(
                table=table,
                data=arrow_dataset.to_table(),
                write_disposition=self._load_table["write_disposition"],
            )


class HfFilesystemUploadJob(HasFollowupJobs, FilesystemLoadJob):
    """Pre-uploads a single file to HF LFS storage without creating a commit.

    File content is uploaded to HF's content-addressed storage via preupload_lfs_files.
    The actual git commit is created later by HfFilesystemCommitJob once all uploads
    in the table chain complete.
    """

    _job_client: "HfFilesystemClient"

    def run(self) -> None:
        from huggingface_hub import CommitOperationAdd

        operation = CommitOperationAdd(
            path_in_repo=self.make_remote_file_path(self._file_name),
            path_or_fileobj=self._file_path,
        )
        start = _time.monotonic()
        self._job_client.hf_api.preupload_lfs_files(
            repo_id=self._job_client.repo_id,
            additions=[operation],
            repo_type="dataset",
        )
        elapsed = _time.monotonic() - start
        logger.info(
            f"HF pre-upload of {self._file_name} to {self._job_client.repo_id}"
            f" completed in {elapsed:.1f}s"
        )


def _is_hf_conflict(exc: BaseException) -> bool:
    """Return True for HF Hub commit conflict errors (409 or 412)."""
    from huggingface_hub.errors import HfHubHTTPError

    return (
        isinstance(exc, HfHubHTTPError)
        and hasattr(exc, "response")
        and exc.response is not None
        and exc.response.status_code in (409, 412)
    )


def _log_hf_retry(retry_state: RetryCallState) -> None:
    """Log warning on each tenacity retry for HF commit conflicts."""
    exc = retry_state.outcome.exception()
    wait = retry_state.next_action.sleep if retry_state.next_action else 0
    logger.warning(
        f"HF commit conflict on attempt {retry_state.attempt_number},"
        f" retrying after {wait:.1f}s: {exc}"
    )


class HfFilesystemCommitJob(ReferenceFollowupJob):
    """Commits pre-uploaded files to a HF dataset repo.

    Files are already in HF's content-addressed storage (uploaded by HfFilesystemUploadJob).
    create_commit internally detects pre-uploaded blobs and only creates the git commit.
    Retries on 409/412 commit conflicts with exponential backoff via tenacity.
    Other errors propagate to dlt load engine for dlt-level retry.
    """

    def __init__(self, file_path: str) -> None:
        super().__init__(file_path)
        self._job_client: HfFilesystemClient = None

    @retry(
        retry=retry_if_exception(_is_hf_conflict),
        wait=wait_exponential(multiplier=1, max=30),
        stop=stop_after_attempt(5),
        reraise=True,
        before_sleep=_log_hf_retry,
    )
    def run(self) -> None:
        from huggingface_hub import CommitOperationAdd

        operations: List[Any] = [
            CommitOperationAdd(path_in_repo=self.make_path_in_repo(path), path_or_fileobj=path)
            for path in self.file_paths
        ]

        # for replace disposition, delete existing table files in the same atomic commit
        delete_ops = self._get_delete_operations()
        if delete_ops:
            operations = delete_ops + operations

        table_names = list(
            dict.fromkeys(
                ParsedLoadJobFileName.parse(self._job_client.pathlib.basename(path)).table_name
                for path in self.file_paths
            )
        )
        tables_str = ", ".join(table_names)

        start = _time.monotonic()
        self._job_client.hf_api.create_commit(
            repo_id=self._job_client.repo_id,
            operations=operations,
            commit_message=f"Load {self._load_id}: add files to {tables_str}",
            repo_type="dataset",
        )
        elapsed = _time.monotonic() - start
        n_adds = len(self.file_paths)
        n_deletes = len(delete_ops) if delete_ops else 0
        logger.info(
            f"HF commit to {self._job_client.repo_id} for {tables_str}"
            f" ({n_adds} added, {n_deletes} deleted) completed in {elapsed:.1f}s"
        )
        self._job_client.fs_client.invalidate_cache()

    def _get_delete_operations(self) -> List[Any]:
        """Return CommitOperationDelete ops for tables with replace write disposition."""
        table_names_to_replace = []
        for path in self.file_paths:
            file_name = self._job_client.pathlib.basename(path)
            parsed = ParsedLoadJobFileName.parse(file_name)
            table = self._job_client.prepare_load_table(parsed.table_name)
            if (
                table["write_disposition"] == "replace"
                and parsed.table_name not in table_names_to_replace
            ):
                table_names_to_replace.append(parsed.table_name)

        return self._job_client._collect_delete_operations(table_names_to_replace)

    def make_path_in_repo(self, file_path: str) -> str:
        """Returns path relative to repo root, without namespace and repo name."""
        file_name = self._job_client.pathlib.basename(file_path)
        return self.make_remote_file_path(file_name)


class FilesystemLoadJobWithFollowup(HasFollowupJobs, FilesystemLoadJob):
    def create_followup_jobs(self, final_state: TLoadJobState) -> List[FollowupJobRequest]:
        jobs = super().create_followup_jobs(final_state)
        if final_state == "completed":
            ref_job = ReferenceFollowupJobRequest(
                original_file_name=self.file_name(),
                remote_paths=[self._job_client.make_remote_url(self.make_remote_path())],
            )
            jobs.append(ref_job)
        return jobs


class FilesystemClient(
    FSClientBase,
    WithSqlClient,
    JobClientBase,
    WithStagingDataset,
    WithStateSync,
    SupportsOpenTables,
):
    fs_client: AbstractFileSystem
    # a path (without the scheme) to a location in the bucket where dataset is present
    bucket_path: str
    # name of the dataset
    dataset_name: str
    batch_table_chain: ClassVar[bool] = False
    """If True, uses single reference followup job for entire table chain. If False, uses separate reference followup job for each table in chain."""

    def __init__(
        self,
        schema: Schema,
        config: FilesystemDestinationClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        super().__init__(schema, config, capabilities)
        self.fs_client, fs_path = fsspec_from_config(config)
        self.is_local_filesystem = config.is_local_filesystem
        self.bucket_path = (
            config.make_local_path(config.bucket_url) if self.is_local_filesystem else fs_path
        )
        # pick local filesystem pathlib or posix for buckets
        self.pathlib = os.path if self.is_local_filesystem else posixpath

        self.config: FilesystemDestinationClientConfiguration = config
        # verify files layout. we need {table_name} and only allow {schema_name} before it, otherwise tables
        # cannot be replaced and we cannot initialize folders consistently
        self.table_prefix_layout = path_utils.get_table_prefix_layout(
            config.layout,
            naming=self.schema.naming if config.warn_unsafe_layout_separators else None,
        )
        self._is_table_noext_file_layout = path_utils.is_table_noext_file_layout(config.layout)
        self.dataset_name = self.config.normalize_dataset_name(self.schema)
        # the sql client references this client, a strong reference would form a cycle that
        # keeps its in-memory database open until a gc pass
        self._sql_client: Optional["weakref.ref[SqlClientBase[Any]]"] = None
        # iceberg catalog
        self._catalog: Any = None
        # dataset names with namespaces created in the catalog
        self._catalog_namespaces: Set[str] = set()
        # tables receiving data files in this load, set in `verify_schema`
        self._tables_with_jobs: Set[str] = set()

        # storage versions
        self._cached_initial_storage_version: int = None
        self._cached_storage_version: int = None

    @property
    def sql_client_class(self) -> Type[SqlClientBase[Any]]:
        from dlt.destinations.impl.filesystem.sql_client import FilesystemSqlClient

        return FilesystemSqlClient

    @property
    def sql_client(self) -> SqlClientBase[Any]:
        # we use an inner import here, since the sql client depends on duckdb and will
        # only be used for read access on data, some users will not need the dependency
        from dlt.destinations.impl.filesystem.sql_client import FilesystemSqlClient

        client = self._sql_client() if self._sql_client is not None else None
        if client is None:
            client = FilesystemSqlClient(self, self.dataset_name)
            self._sql_client = weakref.ref(client)
        return client

    @sql_client.setter
    def sql_client(self, client: SqlClientBase[Any]) -> None:
        self._sql_client = weakref.ref(client) if client is not None else None

    @property
    def storage_versions(self) -> Tuple[int, int]:
        """Returns cached storage versions, loading it once from filesystem if not already cached"""
        if self._cached_initial_storage_version is None or self._cached_storage_version is None:
            self._cached_initial_storage_version, self._cached_storage_version = (
                self.get_storage_versions()
            )
        return self._cached_initial_storage_version, self._cached_storage_version

    @property
    def init_file_path(self) -> str:
        """Returns the path to the init file for the current dataset"""
        return str(self.pathlib.join(self.dataset_path, INIT_FILE_NAME))

    def create_dataset(self) -> None:
        """Creates empty dataset directory."""
        self.fs_client.makedirs(self.dataset_path)

    def drop_dataset(self) -> None:
        """Removes dataset directory with all its content."""
        self.fs_client.rm(self.dataset_path, recursive=True)

    def drop_storage(self) -> None:
        if self.is_storage_initialized():
            self.drop_dataset()

    @property
    def dataset_path(self) -> str:
        """A path within a bucket to tables in a dataset
        NOTE: dataset_name changes if with_staging_dataset is active
        """
        return self.pathlib.join(self.bucket_path, self.dataset_name, "")  # type: ignore[no-any-return]

    @contextmanager
    def with_staging_dataset(self) -> Iterator["FilesystemClient"]:
        current_dataset_name = self.dataset_name
        try:
            _, self.dataset_name = WithStagingDataset.create_dataset_names(self.schema, self.config)
            yield self
        finally:
            # restore previous dataset name
            self.dataset_name = current_dataset_name

    def initialize_storage(self, truncate_tables: Iterable[str] = None) -> None:
        # clean up existing files for tables selected for truncating
        if truncate_tables and self.fs_client.isdir(self.dataset_path):
            # get all dirs with table data to delete. the table data are guaranteed to be files in those folders
            # TODO: when we do partitioning it is no longer the case and we may remove folders below instead
            truncate_names = [
                t for t in truncate_tables if not self._replaced_atomically_in_load(t)
            ]
            if truncate_names:
                logger.info(f"Will truncate tables {truncate_names}")
                self.truncate_tables(truncate_names)

        # check if init file already exists
        if self.fs_client.exists(self.init_file_path):
            current_version = self.get_storage_versions()[0]

            # check if migration is needed
            if current_version != CURRENT_VERSION:
                if current_version > CURRENT_VERSION:
                    # version cannot be downgraded
                    raise NoMigrationPathException(
                        self.dataset_path, current_version, current_version, CURRENT_VERSION
                    )

                # migrate and verify
                self.migrate_storage(current_version, CURRENT_VERSION)
                migrated_version = self.get_storage_versions()[1]
                if migrated_version != CURRENT_VERSION:
                    raise ValueError(
                        f"Migration failed: expected {CURRENT_VERSION}, got {migrated_version}"
                    )

            return

        self.create_dataset()

        # we set the version to "2" to indicate that .gz extension is added by default
        # version "1" corresponds to an empty init file and indicates that .gz is not added to compressed files
        self.fs_client.write_text(
            self.init_file_path,
            json.dumps({"initial_version": CURRENT_VERSION, "current_version": CURRENT_VERSION}),
            encoding="utf-8",
        )

    def migrate_storage(self, from_version: int, to_version: int) -> None:
        """Migrate storage from one version to another"""

        if from_version == 1 and from_version < to_version:
            # Migration from version 1 to 2,
            # which is basically replacing the empty init file with:
            # {"initial_version": 1, "current_version": 2}
            self.fs_client.write_text(
                self.init_file_path,
                json.dumps({"initial_version": 1, "current_version": 2}),
                encoding="utf-8",
            )

        # Reset cached current version, initial version may stay
        self._cached_storage_version = None

    def get_storage_versions(self) -> Tuple[int, int]:
        """Returns initial and current storage versions.
        1. If the init file is empty, we assume legacy version 1 where .gz extension was not added to compressed files.
        2. For any other non-empty content we parse it as json, expect version key to have a supported value.
        """
        version_info_str = self.fs_client.read_text(self.init_file_path, encoding="utf-8")

        # If empty, both initial and current versions are 1
        if not version_info_str.strip():
            return 1, 1

        try:
            version_dict: Dict[str, int] = json.loads(version_info_str)
            initial_version: int = version_dict["initial_version"]
            current_version: int = version_dict["current_version"]
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(
                f"Invalid content in {self.init_file_path}: {version_info_str!r}"
            ) from exc

        if initial_version not in SUPPORTED_VERSIONS or current_version not in SUPPORTED_VERSIONS:
            raise UnsupportedStorageVersionException(
                self.dataset_path,
                initial_version,
                current_version,
                SUPPORTED_VERSIONS,
            )

        return initial_version, current_version

    def drop_tables(self, *tables: str, delete_schema: bool = True) -> None:
        wipe_names = [t for t in tables if not self._drop_open_table_in_catalog(t)]
        if wipe_names:
            self._delete_table_files(wipe_names)
        if not delete_schema:
            return
        # Delete all stored schemas
        for filename, fileparts in self._iter_stored_schema_files():
            if fileparts[0] == self.schema.name:
                self._delete_file(filename)

    def _drop_open_table_in_catalog(self, table_name: str) -> bool:
        """Drops iceberg tables from a persistent catalog. Returns True when the catalog also
        handles file deletion; caller deletes table files otherwise."""
        if table_name in self.schema.tables:
            if not self.is_open_table("iceberg", table_name):
                return False
        else:
            # dropped tables may be gone from the schema, detect iceberg via the metadata dir
            metadata_dir = self.pathlib.join(self.get_table_dir(table_name), "metadata")
            if not self.fs_client.exists(metadata_dir):
                return False
        try:
            from dlt.common.libs.pyiceberg import is_ephemeral_catalog, drop_iceberg_table
        except MissingDependencyException:
            return False

        catalog = self.get_open_table_catalog("iceberg")
        if is_ephemeral_catalog(catalog):
            return False
        dropped = drop_iceberg_table(
            catalog,
            f"{self.dataset_name}.{table_name}",
            purge=self.config.iceberg_use_catalog_purge,
        )
        # without catalog purge dlt deletes the table files itself
        return dropped and self.config.iceberg_use_catalog_purge

    def get_storage_tables(
        self, table_names: Iterable[str]
    ) -> Iterable[Tuple[str, TTableSchemaColumns]]:
        """Yields tables that have files in storage, returns columns from current schema"""
        for table_name in table_names:
            table_dir = self.get_table_dir(table_name)
            if (
                # TODO: isdir is sufficient if table_dir == table prefix
                #   since this method is used currently only for tests we do not need to improve it
                self.fs_client.isdir(table_dir)
                and len(self.list_table_files(table_name)) > 0
            ):
                if table_name in self.schema.tables:
                    yield (table_name, self.schema.get_table_columns(table_name))
                else:
                    yield (table_name, {"_column": {}})
            else:
                # if no columns we assume that table does not exist
                yield (table_name, {})

    def get_storage_table(self, table_name: str) -> Tuple[str, TTableSchemaColumns]:
        return list(self.get_storage_tables([table_name]))[0]

    def _replaced_atomically_in_load(self, table_name: str) -> bool:
        """Open tables with data jobs and replace disposition are overwritten atomically by
        their load job and must not be truncated up front."""
        if table_name not in self._tables_with_jobs:
            return False
        try:
            table = self.prepare_load_table(table_name)
        except TableNotFound:
            return False
        return (
            table.get("table_format") in ("delta", "iceberg")
            and table["write_disposition"] == "replace"
        )

    def truncate_tables(self, table_names: List[str]) -> None:
        """Truncates tables. Delta tables and iceberg tables in a persistent catalog are emptied
        with a transactional delete that preserves the table and its history; all other tables
        get their files deleted."""
        wipe_names: List[str] = []
        for table_name in table_names:
            truncated = False
            for table_format in ("delta", "iceberg"):
                if self.is_open_table(table_format, table_name):
                    truncated = self._truncate_open_table(table_format, table_name)
                    break
            if not truncated:
                wipe_names.append(table_name)
        if wipe_names:
            self._delete_table_files(wipe_names)

    def _truncate_open_table(self, table_format: TTableFormat, table_name: str) -> bool:
        """Returns False when transactional truncate does not apply so caller falls back to
        deleting table files."""
        if table_format == "iceberg":
            from dlt.common.libs.pyiceberg import is_ephemeral_catalog, truncate_iceberg_table

            # ephemeral catalog tables are not tracked between loads, delete files instead
            if is_ephemeral_catalog(self.get_open_table_catalog("iceberg")):
                return False
        try:
            table = self.load_open_table(table_format, table_name)
        except DestinationUndefinedEntity:
            return False
        if table_format == "delta":
            from dlt.common.libs.deltalake import truncate_delta_table

            truncate_delta_table(table)
        else:
            truncate_iceberg_table(table)
        return True

    def _delete_table_files(self, table_names: List[str]) -> None:
        """Deletes all files belonging to `table_names`, including open table metadata and
        transaction logs."""
        table_dirs = set(self.get_table_dirs(table_names))
        table_prefixes = [self.get_table_prefix(t) for t in table_names]
        files: List[str] = []
        for table_dir in table_dirs:
            if self.fs_client.exists(table_dir):
                files.extend(self.list_files_with_prefixes(table_dir, table_prefixes))
        self._delete_files(files)

    def _delete_files(self, files: List[str]) -> None:
        # s3 bulk delete does not report errors like access denied, so dlt deletes files one by one
        workers = self.config.max_delete_workers or DEFAULT_DELETE_WORKERS.get(
            self.config.protocol, 1
        )
        with create_thread_pool(min(workers, len(files))) as pool:
            # the list call consumes the iterator and raises the first error
            list(pool.map(self._delete_file, files))

    def _delete_file(self, file_path: str) -> None:
        try:
            # NOTE: must use rm_file to get errors on delete
            self.fs_client.rm_file(file_path)
        except FileNotFoundError:
            # File doesn't exist - deletion goal already achieved
            return
        except Exception as e:
            # OneLake API quirk: returns HTTP 200 instead of HTTP 202 for delete operations
            # Azure SDK treats this as an error, but the delete actually succeeded
            if "Operation returned an invalid status 'OK'" in str(e):
                # Verify deletion succeeded by checking if file still exists
                if not self.fs_client.exists(file_path):
                    return  # Delete succeeded despite the error
            # If it's NotImplementedError, try the fallback rm() method
            if isinstance(e, NotImplementedError):
                try:
                    self.fs_client.rm(file_path)
                except FileNotFoundError:
                    # File doesn't exist - deletion goal already achieved
                    return
                except Exception as rm_e:
                    # OneLake API quirk: returns HTTP 200 instead of HTTP 202 for delete operations
                    # Azure SDK treats this as an error, but the delete actually succeeded
                    if "Operation returned an invalid status 'OK'" in str(rm_e):
                        # Verify deletion succeeded by checking if file still exists
                        if not self.fs_client.exists(file_path):
                            return  # Delete succeeded despite the error
                    raise
                if self.fs_client.exists(file_path):
                    raise FileExistsError(file_path)
            else:
                raise

    def verify_schema(
        self, only_tables: Iterable[str] = None, new_jobs: Iterable[ParsedLoadJobFileName] = None
    ) -> List[PreparedTableSchema]:
        self._tables_with_jobs = {job.table_name for job in new_jobs or ()}
        loaded_tables = super().verify_schema(only_tables, new_jobs)
        if self._is_table_noext_file_layout:
            # raises on a table file that would replace dlt files, before anything is written
            for table in loaded_tables:
                self.get_table_prefix(table["name"])
        # TODO: finetune verify_schema_merge_disposition ie. hard deletes are not supported
        # Delta merge predicates name the merged tables by their `source` and `target` aliases
        if exceptions := verify_schema_merge_disposition(
            self.schema,
            loaded_tables,
            self.capabilities,
            warnings=True,
            # the source filter selects the merge source, so it cannot read the target
            source_filter_placeholders=("staging_table",),
            destination_scope_placeholders=("table",),
        ):
            # filesystem falls back to append when merge is not supported
            filtered = []
            for exception in exceptions:
                if isinstance(exception, WriteDispositionNotSupported):
                    logger.warning(str(exception))
                else:
                    filtered.append(exception)
                    logger.error(str(exception))
            if filtered:
                raise filtered[0]
        if exceptions := verify_schema_replace_disposition(
            self.schema,
            loaded_tables,
            self.capabilities,
            self.config.replace_strategy,
            warnings=True,
        ):
            for exception in exceptions:
                logger.error(str(exception))
            raise exceptions[0]
        if exceptions := self.verify_schema_table_format(loaded_tables):
            for exception in exceptions:
                logger.error(str(exception))
            raise exceptions[0]
        return loaded_tables

    def verify_schema_table_format(
        self, load_tables: Sequence[PreparedTableSchema]
    ) -> List[Exception]:
        exception_log: List[Exception] = []
        for table in load_tables:
            # from now on validate only top level tables
            if is_nested_table(table):
                continue
            table_format = table.get("table_format")
            if table_format and table_format not in self.capabilities.supported_table_formats:
                message = f"supported table formats are {self.capabilities.supported_table_formats}"
                if self.config.protocol == "hf":
                    message = "the `hf` protocol does not support table formats"
                exception_log.append(TableFormatNotSupported(table_format, table["name"], message))
            elif table_format and self._is_table_noext_file_layout:
                message = "a layout ending with `{table_name}{noext}` writes each table to one file"
                exception_log.append(TableFormatNotSupported(table_format, table["name"], message))
            if table_format == "delta":
                merge_strategy = resolve_merge_strategy(
                    self.schema.tables, table, self.capabilities, is_prepared=True
                )
                # the job merges each Delta table alone, so root row conditions miss nested rows
                has_nested_tables = any(
                    has_table_seen_data(nested_table)
                    for nested_table in get_nested_tables(
                        self.schema.tables, table["name"], include_self=False
                    )
                )
                if merge_strategy == "cdc":
                    if get_columns_names_with_prop(table, "merge_key"):
                        # `merge_key` selects rows by staged values with a subquery. Delta
                        # predicates have no subqueries
                        exception_log.append(
                            SchemaCorruptedException(
                                self.schema.name,
                                "dlt does not support `merge_key` with the `cdc` merge strategy"
                                f" on Delta table `{table['name']}`. Use `destination_scope`"
                                " instead.",
                            )
                        )
                elif merge_strategy == "delete-insert":
                    exception_log.extend(self._verify_delta_delete_insert(table, has_nested_tables))
                # upsert has no destination scope
                has_merge_conditions = "x-merge-source-filter" in table or (
                    merge_strategy == "cdc" and "x-merge-destination-scope" in table
                )
                if (
                    merge_strategy in UPSERT_MERGE_STRATEGIES
                    and has_nested_tables
                    and has_merge_conditions
                ):
                    exception_log.append(
                        SchemaCorruptedException(
                            self.schema.name,
                            "dlt does not support `source_filter` or `destination_scope` with the"
                            f" `{merge_strategy}` merge strategy on Delta table `{table['name']}`."
                            " The table has nested tables. Remove the merge conditions or the"
                            " nested data.",
                        )
                    )
                if (
                    merge_strategy in UPSERT_MERGE_STRATEGIES
                    and has_nested_tables
                    and get_columns_names_with_prop(table, "hard_delete")
                ):
                    exception_log.append(
                        SchemaCorruptedException(
                            self.schema.name,
                            "dlt does not support the `hard_delete` hint with the"
                            f" `{merge_strategy}` merge strategy on Delta table `{table['name']}`."
                            " The table has nested tables. Remove the `hard_delete` hint or the"
                            " nested data.",
                        )
                    )
            elif table_format == "iceberg":
                # pyiceberg merges Arrow data: it cannot apply a SQL condition and it compares
                # all columns, `_dlt_load_id` included, so every row changes
                exception_log.extend(
                    verify_unsupported_merge_options(
                        self.schema,
                        [table],
                        self.capabilities,
                        "iceberg",
                        ("source_filter", "skip_unchanged_rows"),
                    )
                )
        return exception_log

    def _verify_delta_delete_insert(
        self, table: PreparedTableSchema, has_nested_tables: bool
    ) -> List[Exception]:
        """Verifies a Delta table that replaces its `destination_scope` with `delete-insert`."""
        unsupported: List[str] = []
        if "x-merge-destination-scope" not in table:
            return [
                SchemaCorruptedException(
                    self.schema.name,
                    f"Delta table `{table['name']}` uses the `delete-insert` merge strategy without"
                    " `destination_scope`. Set `destination_scope` to the rows that the load"
                    " replaces, or use the `upsert` merge strategy to merge by primary key.",
                )
            ]
        if has_nested_tables:
            unsupported.append("nested tables")
        if get_columns_names_with_prop(table, "merge_key"):
            unsupported.append("`merge_key`")
        if get_columns_names_with_prop(table, "hard_delete"):
            unsupported.append("the `hard_delete` hint")
        if "x-merge-source-filter" in table:
            unsupported.append("`source_filter`")
        return [
            SchemaCorruptedException(
                self.schema.name,
                f"dlt does not support {item} with the `delete-insert` merge strategy on Delta"
                f" table `{table['name']}`.",
            )
            for item in unsupported
        ]

    def update_stored_schema(
        self,
        only_tables: Iterable[str] = None,
        expected_update: TSchemaTables = None,
        force: bool = False,
        include_existing_tables: bool = False,
    ) -> TSchemaTables:
        applied_update = super().update_stored_schema(
            only_tables, expected_update, force, include_existing_tables
        )

        # don't store schema when used as staging
        if not self.config.as_staging_destination:
            # check if schema with hash exists
            current_hash = self.schema.stored_version_hash
            stored = self._get_stored_schema_by_hash_or_newest(current_hash)
            if not stored or force:
                logger.info(
                    f"Schema with hash {self.schema.stored_version_hash} not found in the storage."
                    " upgrading"
                    if not stored
                    else (
                        f"Schema with hash {self.schema.stored_version_hash} found in storage but"
                        " update is enforced (tables to truncate/drop), ensuring table dirs"
                    )
                )
                # create destination dirs for all tables
                # TODO: find only tables with changes
                table_names = only_tables or self.schema.tables.keys()
                dirs_to_create = self.get_table_dirs(table_names)
                for _, directory in zip(table_names, dirs_to_create):
                    self.fs_client.makedirs(directory, exist_ok=True)
                # do not write a duplicate schema file when the hash is already stored
                if not stored:
                    self._update_schema_in_storage(self.schema)

        # we assume that expected_update == applied_update so table schemas in dest were not
        # externally changed
        return applied_update

    def prepare_load_table(self, table_name: str) -> PreparedTableSchema:
        table = super().prepare_load_table(table_name)
        if self.config.as_staging_destination:
            if table["write_disposition"] in ("merge", "replace"):
                table["write_disposition"] = "append"
            table.pop("table_format", None)
        merge_strategy = resolve_merge_strategy(
            self.schema.tables, table, self.capabilities, is_prepared=True
        )
        if table["write_disposition"] == "merge":
            if merge_strategy is None:
                # no supported merge strategies, fall back to append
                logger.warning(f"Falling back to `append` on `{table_name}`.")
                table["write_disposition"] = "append"
            else:
                table["x-merge-strategy"] = merge_strategy  # type: ignore[typeddict-unknown-key]
        if table["write_disposition"] == "replace":
            replace_strategy = resolve_replace_strategy(
                table, self.config.replace_strategy, self.capabilities
            )
            assert replace_strategy, f"Must be able to get replace strategy for {table_name}"
            table["x-replace-strategy"] = replace_strategy  # type: ignore[typeddict-unknown-key]
        if self.schema.is_dlt_built_in_table(table["name"]):
            table.pop("table_format", None)
        return table

    def get_table_dir(
        self, table_name: str, remote: bool = False, schema_name: Optional[str] = None
    ) -> str:
        """Returns a directory containing table files, ending with separator.
        Note that many tables can share the same table dir
        """
        table_prefix = self.get_table_prefix(table_name, schema_name=schema_name)
        table_dir: str = self.pathlib.dirname(table_prefix) + self.pathlib.sep
        if remote:
            table_dir = self.make_remote_url(table_dir)
        return table_dir

    def get_table_prefix(self, table_name: str, schema_name: Optional[str] = None) -> str:
        """For table prefixes that are folders, trailing separator will be preserved"""
        if self.schema.is_dlt_built_in_table(table_name):
            # built-in tables do not respect layout, each table is a folder
            # it is crucial to append and keep "/" at the end
            table_prefix = self.pathlib.join(table_name, "")
        else:
            prefix_placeholders = set(path_utils.get_placeholders(self.table_prefix_layout))
            prefix_extra_placeholders = {
                key: value
                for key, value in (self.config.extra_placeholders or {}).items()
                if key in prefix_placeholders
            }
            params = path_utils.prepare_params(
                extra_placeholders=prefix_extra_placeholders,
                schema_name=schema_name or self.schema.name,
                table_name=table_name,
            )
            table_prefix = self.table_prefix_layout.format(
                schema_name=params.get("schema_name", schema_name or self.schema.name),
                table_name=params.get("table_name", table_name),
            )
        table_prefix = str(
            self.pathlib.join(
                self.dataset_path, path_utils.normalize_path_sep(self.pathlib, table_prefix)
            )
        )
        if self._is_table_noext_file_layout and not self.schema.is_dlt_built_in_table(table_name):
            self._verify_table_file_path(table_name, table_prefix)
        return table_prefix

    def _verify_table_file_path(self, table_name: str, file_path: str) -> None:
        """Raises when the file of `table_name` would replace a file or a folder of dlt."""
        # windows and macos local filesystems ignore case
        folded_path = file_path.lower()
        reserved = {path.lower() for path in self._reserved_paths()}
        # files named `init` are skipped when listing, wherever they are
        if self.pathlib.basename(folded_path) == INIT_FILE_NAME or folded_path in reserved:
            raise ReservedTableFilePath(self.config.layout, table_name, file_path)

    def _reserved_paths(self) -> Set[str]:
        """Paths in the dataset where dlt keeps its files."""
        # only built-in tables are folders outside of the layout
        return {
            self.pathlib.join(self.dataset_path, t) for t in self.schema.dlt_built_in_table_names()
        }

    def get_table_dirs(self, table_names: Iterable[str], remote: bool = False) -> List[str]:
        """Gets directories where table data is stored."""
        return [self.get_table_dir(t, remote=remote) for t in table_names]

    def list_table_files(self, table_name: str, schema_name: Optional[str] = None) -> List[str]:
        """gets list of files associated with one table"""
        table_dir = self.get_table_dir(table_name, schema_name=schema_name)
        # we need the table prefix so we separate table files if in the same folder
        table_prefix = self.get_table_prefix(table_name, schema_name=schema_name)
        try:
            return self.list_files_with_prefixes(table_dir, [table_prefix])
        except FileNotFoundError as file_ex:
            raise DestinationUndefinedEntity(file_ex)

    def list_files_with_prefixes(self, table_dir: str, prefixes: List[str]) -> List[str]:
        """returns all files in a directory that match given prefixes"""
        result = []
        # we fallback to our own glob implementation that is tested to return consistent results for
        # filesystems we support. we were not able to use `find` or `walk` because they were selecting
        # files wrongly (on azure walk on path1/path2/ would also select files from path1/path2_v2/ but returning wrong dirs)
        for details in glob_files(self.fs_client, self.make_remote_url(table_dir), "**"):
            file = details["file_name"]
            # glob_files returns posix relative paths, local paths on windows use backslashes
            relative_path = details["relative_path"].replace("/", self.pathlib.sep)
            filepath = self.pathlib.join(table_dir, relative_path)
            # skip INIT files, do not remove: backward compat
            if file == INIT_FILE_NAME:
                continue
            for p in prefixes:
                if self._matches_table_prefix(filepath, p):
                    result.append(filepath)
                    break
        return result

    def _matches_table_prefix(self, filepath: str, prefix: str) -> bool:
        """Tells if `filepath` belongs to the table with `prefix`."""
        # dlt tables keep their folders in any layout, so their prefix ends with a separator
        if self._is_table_noext_file_layout and not prefix.endswith(self.pathlib.sep):
            # the prefix is the table file
            return filepath == prefix
        return filepath.startswith(prefix)

    def is_storage_initialized(self) -> bool:
        return self.fs_client.exists(self.init_file_path)  # type: ignore[no-any-return]

    @staticmethod
    def get_reference_followup_job_class(
        table: PreparedTableSchema,
    ) -> Optional[Type[ReferenceFollowupJob]]:
        # NOTE: we import deltalake/pyiceberg libs here to raise early if deps are not present
        if table.get("table_format") == "delta":
            import dlt.common.libs.deltalake

            return DeltaLoadFilesystemJob
        elif table.get("table_format") == "iceberg":
            import dlt.common.libs.pyiceberg

            return IcebergLoadFilesystemJob
        return None

    def get_load_job_class(self, table: PreparedTableSchema, file_path: str) -> Type[LoadJob]:
        if table["name"] == self.schema.state_table_name and not self.config.as_staging_destination:
            # skip the state table, we create a jsonl file in the complete_load step
            # this does not apply to scenarios where we are using filesystem as staging
            # where we want to load the state the regular way
            return FinalizedLoadJob
        elif reference_followup_job_class := self.get_reference_followup_job_class(table):
            if ReferenceFollowupJobRequest.is_reference_job(file_path):
                return reference_followup_job_class
            else:
                return FinalizedLoadJobWithFollowupJobs
        elif self.config.as_staging_destination:
            return FilesystemLoadJobWithFollowup
        else:
            return FilesystemLoadJob

    def create_load_job(
        self, table: PreparedTableSchema, file_path: str, load_id: str, restore: bool = False
    ) -> LoadJob:
        return self.get_load_job_class(table, file_path)(file_path)

    def make_remote_url(self, remote_path: str) -> str:
        """Returns uri to the remote filesystem to which copy the file"""
        if self.is_local_filesystem:
            return self.config.make_file_url(remote_path)
        else:
            return self.config.make_url(remote_path)

    def __enter__(self) -> "FilesystemClient":
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> None:
        pass

    def should_load_data_to_staging_dataset(self, table_name: str) -> bool:
        return False

    #
    # state stuff
    #

    def _write_to_json_file(self, filepath: str, data: DictStrAny) -> None:
        self.fs_client.write_text(filepath, json.dumps(data), encoding="utf-8")

    def _to_path_safe_string(self, s: str) -> str:
        """for base64 strings"""
        return base64.b64decode(s).hex() if s else None

    def _list_dlt_table_files(
        self, table_name: str, pipeline_name: str = None
    ) -> Iterator[Tuple[str, List[str]]]:
        all_files = self.list_table_files(table_name)
        if len(all_files) == 0:
            if not self.is_storage_initialized():
                raise DestinationUndefinedEntity(table_name)
        for filepath in all_files:
            filename = os.path.splitext(os.path.basename(filepath))[0]
            fileparts = filename.rsplit(
                FILENAME_SEPARATOR, maxsplit=2
            )  # name, load_id, version_hash
            if len(fileparts) != 3:
                continue
            # Filters only if pipeline_name provided
            if pipeline_name is None or fileparts[0] == pipeline_name:
                yield filepath, fileparts

    def _store_load(self, load_id: str) -> None:
        # write entry to load "table"
        # TODO: this is also duplicate across all destinations. DRY this.
        load_data = {
            C_DLT_LOADS_TABLE_LOAD_ID: load_id,
            "schema_name": self.schema.name,
            "status": 0,
            "inserted_at": datetime.now(timezone.utc).isoformat(),
            "schema_version_hash": self.schema.version_hash,
        }
        filepath = self.pathlib.join(
            self.dataset_path,
            self.schema.loads_table_name,
            f"{self.schema.name}{FILENAME_SEPARATOR}{load_id}.jsonl",
        )
        self._write_to_json_file(filepath, load_data)

    def complete_load(self, load_id: str) -> None:
        # store current state
        self._store_current_state(load_id)
        self._store_load(load_id)
        self._warn_on_replaced_files()

    def _warn_on_replaced_files(self) -> None:
        """Warns when jobs of the load package copied several files to the same path."""
        try:
            load_metrics = current_load_package()["state"].get("load_metrics", {})
        except CurrentLoadPackageStateNotAvailable:
            return
        copied: Dict[str, List[str]] = {}
        for metrics in load_metrics.values():
            # reference jobs report the table folder, not a copied file
            if (
                metrics["state"] != "completed"
                or not metrics["remote_url"]
                or ReferenceFollowupJobRequest.is_reference_job(metrics["file_path"])
            ):
                continue
            copied.setdefault(metrics["remote_url"], []).append(
                os.path.basename(metrics["file_path"])
            )
        for remote_url, file_names in copied.items():
            if len(file_names) > 1:
                logger.warning(
                    f"Files {', '.join(file_names)} of the load package were copied to"
                    f" `{remote_url}`, the last one replaced the others. Add `{{file_id}}` to"
                    " the layout to give each file its own path."
                )

    #
    # state read/write
    #

    def _get_state_file_name(self, pipeline_name: str, version_hash: str, load_id: str) -> str:
        """gets full path for schema file for a given hash"""
        return self.pathlib.join(  # type: ignore[no-any-return]
            self.get_table_dir(self.schema.state_table_name),
            f"{pipeline_name}{FILENAME_SEPARATOR}{load_id}{FILENAME_SEPARATOR}{self._to_path_safe_string(version_hash)}.jsonl",
        )

    def _cleanup_pipeline_states(self, pipeline_name: str) -> None:
        state_table_files = list(
            self._list_dlt_table_files(self.schema.state_table_name, pipeline_name)
        )

        if len(state_table_files) > self.config.max_state_files:
            # filter and collect a list of state files
            state_file_info: List[Dict[str, Any]] = [
                {
                    "load_id": float(fileparts[1]),  # convert load_id to float for comparison
                    "filepath": filepath,
                }
                for filepath, fileparts in state_table_files
            ]

            # sort state file info by load_id in descending order
            state_file_info.sort(key=lambda x: x["load_id"], reverse=True)

            # keeping only the most recent MAX_STATE_HISTORY files
            files_to_delete = state_file_info[self.config.max_state_files :]

            # delete the old files
            for file_info in files_to_delete:
                self._delete_file(file_info["filepath"])

    def _store_current_state(self, load_id: str) -> None:
        # don't save the state this way when used as staging
        if self.config.as_staging_destination:
            return

        # get state doc from current pipeline
        try:
            pipeline_state_doc = current_load_package()["state"].get("pipeline_state")
        except CurrentLoadPackageStateNotAvailable:
            pipeline_state_doc = None

        if not pipeline_state_doc:
            return

        # get paths
        pipeline_name = pipeline_state_doc["pipeline_name"]
        hash_path = self._get_state_file_name(
            pipeline_name, self.schema.stored_version_hash, load_id
        )

        # write
        self._write_to_json_file(hash_path, cast(DictStrAny, pipeline_state_doc))

        # perform state cleanup only if max_state_files is set to a positive value
        if self.config.max_state_files >= 1:
            self._cleanup_pipeline_states(pipeline_name)

    def get_stored_state(self, pipeline_name: str) -> Optional[StateInfo]:
        # search newest state
        selected_path = None
        newest_load_id = "0"
        for filepath, fileparts in self._list_dlt_table_files(self.schema.state_table_name):
            if fileparts[0] == pipeline_name and fileparts[1] > newest_load_id:
                newest_load_id = fileparts[1]
                selected_path = filepath

        # Load compressed state from destination
        if selected_path:
            state_json: TPipelineStateDoc = json.loads(
                self.fs_client.read_text(selected_path, encoding="utf-8")
            )
            # we had dlt_load_id stored until version 0.5 and since we do not have any version control
            # we always migrate
            if load_id := state_json.pop("dlt_load_id", None):  # type: ignore[typeddict-item]
                state_json[C_DLT_LOAD_ID] = load_id  # type: ignore[literal-required]
            return StateInfo(**state_json)

        return None

    #
    # Schema read/write
    #

    def _get_schema_file_name(self, version_hash: str, load_id: str) -> str:
        """gets full path for schema file for a given hash"""

        return self.pathlib.join(  # type: ignore[no-any-return]
            self.get_table_dir(self.schema.version_table_name),
            f"{self.schema.name}{FILENAME_SEPARATOR}{load_id}{FILENAME_SEPARATOR}{self._to_path_safe_string(version_hash)}.jsonl",
        )

    def _iter_stored_schema_files(self) -> Iterator[Tuple[str, List[str]]]:
        """Iterator over all stored schema files"""
        for filepath, fileparts in self._list_dlt_table_files(self.schema.version_table_name):
            yield filepath, fileparts

    def _get_stored_schema_by_hash_or_newest(
        self, version_hash: str = None, schema_name: str = None
    ) -> Optional[StorageSchemaInfo]:
        """Get the schema by supplied hash, falls back to getting the newest version matching the existing schema name"""
        version_hash = self._to_path_safe_string(version_hash)
        # find newest schema for pipeline or by version hash
        try:
            selected_path = None
            newest_load_id = "0"
            for filepath, fileparts in self._iter_stored_schema_files():
                if (
                    not version_hash
                    and (fileparts[0] == schema_name or (not schema_name))
                    and fileparts[1] > newest_load_id
                ):
                    newest_load_id = fileparts[1]
                    selected_path = filepath
                elif fileparts[2] == version_hash:
                    selected_path = filepath
                    break

            if selected_path:
                info = json.loads(self.fs_client.read_text(selected_path, encoding="utf-8"))
                # UTC, never the context timezone: runs compare these across each other
                info["inserted_at"] = ensure_datetime_in_tz(info["inserted_at"], timezone.utc)
                return StorageSchemaInfo(**info)
        except DestinationUndefinedEntity:
            # ignore missing table
            pass

        return None

    def _update_schema_in_storage(self, schema: Schema) -> None:
        # get paths
        schema_id = str(time.precise_time())
        filepath = self._get_schema_file_name(schema.stored_version_hash, schema_id)

        # TODO: duplicate of weaviate implementation, should be abstracted out
        version_info = {
            "version_hash": schema.stored_version_hash,
            "schema_name": schema.name,
            "version": schema.version,
            "engine_version": schema.ENGINE_VERSION,
            "inserted_at": datetime.now(timezone.utc),
            "schema": json.dumps(schema.to_dict()),
        }

        # we always keep tabs on what the current schema is
        self._write_to_json_file(filepath, version_info)

    def get_stored_schema(self, schema_name: str = None) -> Optional[StorageSchemaInfo]:
        """Retrieves newest schema from destination storage"""
        return self._get_stored_schema_by_hash_or_newest(schema_name=schema_name)

    def get_stored_schema_by_hash(self, version_hash: str) -> Optional[StorageSchemaInfo]:
        return self._get_stored_schema_by_hash_or_newest(version_hash)

    def create_table_chain_completed_followup_jobs(
        self,
        table_chain: Sequence[PreparedTableSchema],
        completed_table_chain_jobs: Optional[Sequence[LoadJobInfo]] = None,
    ) -> List[FollowupJobRequest]:
        assert completed_table_chain_jobs is not None
        jobs = super().create_table_chain_completed_followup_jobs(
            table_chain, completed_table_chain_jobs
        )
        if self.get_reference_followup_job_class(table_chain[0]):
            jobs.extend(
                self.get_reference_followup_job_requests(
                    table_chain,
                    completed_table_chain_jobs,
                )
            )
        return jobs

    def get_reference_followup_job_requests(
        self,
        table_chain: Sequence[PreparedTableSchema],
        completed_table_chain_jobs: Optional[Sequence[LoadJobInfo]],
    ) -> List["ReferenceFollowupJobRequest"]:
        def get_job_file_paths(*table_names: str) -> List[str]:
            return [
                job.file_path
                for job in completed_table_chain_jobs
                if job.job_file_info.table_name in table_names
            ]

        if self.batch_table_chain:
            job_file_paths = get_job_file_paths(*[t["name"] for t in table_chain])
            file_name = FileStorage.get_file_name_from_file_path(job_file_paths[0])
            return [ReferenceFollowupJobRequest(file_name, job_file_paths)]
        else:
            jobs = []
            for table in table_chain:
                job_file_paths = get_job_file_paths(table["name"])
                if job_file_paths:
                    file_name = FileStorage.get_file_name_from_file_path(job_file_paths[0])
                    jobs.append(ReferenceFollowupJobRequest(file_name, job_file_paths))
                else:
                    # jobless tables in replace chains are truncated in `initialize_storage`
                    pass
            return jobs

    # SupportsOpenTables implementation

    def load_open_table(self, table_format: TTableFormat, table_name: str, **kwargs: Any) -> Any:
        """Locates, loads and returns native table client for table `table_name` in delta or iceberg formats"""

        try:
            prepared_table = self.prepare_load_table(table_name)
        except TableNotFound:
            raise DestinationUndefinedEntity(table_name)
        detected_format = prepared_table.get("table_format")
        if detected_format != table_format:
            raise OpenTableFormatNotSupported(table_format, table_name, detected_format)
        table_location = self.get_open_table_location(table_format, table_name)

        if table_format == "iceberg":
            catalog = self.get_open_table_catalog("iceberg")
            from dlt.common.libs.pyiceberg import evolve_table, NoSuchTableError

            table_id = f"{self.dataset_name}.{table_name}"
            try:
                return evolve_table(
                    catalog=catalog,
                    fs_client=self.fs_client,
                    config=self.config,
                    table_id=table_id,
                    table_location=table_location,
                    **kwargs,
                )
            except (NoSuchTableError, FileNotFoundError):
                raise DestinationUndefinedEntity(table_name)
        elif table_format == "delta":
            from dlt.common.libs.deltalake import deltalake_storage_options, DeltaTable

            storage_options = deltalake_storage_options(
                self.config.credentials, self.config.deltalake_storage_options
            )

            if not DeltaTable.is_deltatable(table_location, storage_options):
                raise DestinationUndefinedEntity(table_name)
            return DeltaTable(table_location, storage_options=storage_options)
        else:
            raise NotImplementedError(
                f"Can't load tables using `{table_format=:}` with `filesystem` destination."
            )

    def get_open_table_catalog(
        self, table_format: TTableFormat, catalog_name: Optional[str] = None
    ) -> Any:
        """Gets a native catalog for a table with format `table_format`

        Returns: currently pyiceberg Catalog is supported
        """
        if table_format != "iceberg":
            raise OpenTableCatalogNotSupported(table_format, "filesystem")

        if not self._catalog:
            from dlt.common.libs.pyiceberg import get_catalog

            self._catalog = get_catalog(
                iceberg_catalog_name=catalog_name or ConfigValue,
                credentials=self.config.credentials,
            )
            logger.info(f"Successfully loaded catalog '{self._catalog.name}' ")

        # create namespace for the active dataset, main and staging dataset share the catalog
        if self.dataset_name not in self._catalog_namespaces:
            from pyiceberg.exceptions import NamespaceAlreadyExistsError

            try:
                self._catalog.create_namespace(
                    self.dataset_name,
                    properties=self.config.iceberg_namespace_properties or {},
                )
                logger.info(f"Created Iceberg namespace: {self.dataset_name}")
            except NamespaceAlreadyExistsError as e:
                logger.debug(f"Namespace {self.dataset_name} already exists or error: {e}")
            self._catalog_namespaces.add(self.dataset_name)

        return self._catalog

    def get_open_table_location(
        self, table_format: TTableFormat, table_name: str, schema_name: Optional[str] = None
    ) -> str:
        """All tables have location, also those in "native" table format. Native format
        in case of filesystem is a set of parquet/csv/jsonl files where a table may
        be placed in a separate folder or share common prefix define in the layout.
        Locations of native tables will are normalized to include trailing separator
        if path is a "folder" (includes buckets)
        Note: location is fully formed url
        """
        prefix = self.get_table_prefix(table_name, schema_name=schema_name)
        location = self.make_remote_url(prefix)
        if self.config.is_local_filesystem and os.name == "nt":
            # pyiceberg cannot deal with windows absolute urls
            location = location.replace("file:///", "file://")
        return location

    def is_open_table(self, table_format: TTableFormat, table_name: str) -> bool:
        if self.schema.is_dlt_built_in_table(table_name):
            return False
        try:
            prepared_table = self.prepare_load_table(table_name)
        except TableNotFound:
            return False
        detected_format = prepared_table.get("table_format")
        return table_format == detected_format


# NOTE: HfFilesystemClient uses both fsspec and HfApi clients. We manually invalidate fsspec client
# cache after each filesystem mutation executed through HfApi to ensure consistency.
class HfFilesystemClient(FilesystemClient):
    batch_table_chain: ClassVar[bool] = True

    def __init__(
        self,
        schema: Schema,
        config: HfFilesystemDestinationClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        from huggingface_hub import HfApi

        super().__init__(schema, config, capabilities)
        self.config: HfFilesystemDestinationClientConfiguration = config
        self.hf_api = HfApi(**config.credentials.to_hf_api_credentials())

    @property
    def repo_id(self) -> str:
        return self.config.hf_namespace + "/" + self.dataset_name

    def create_dataset(self) -> None:
        self.hf_api.create_repo(repo_id=self.repo_id, repo_type="dataset")
        if self.config.hf_dataset_card:
            self._safe_card_operation("initialize dataset card", self.init_dataset_card)
        self.fs_client.invalidate_cache()

    def drop_dataset(self) -> None:
        self.hf_api.delete_repo(repo_id=self.repo_id, repo_type="dataset")
        self.fs_client.invalidate_cache()

    def complete_load(self, load_id: str) -> None:
        if self.config.hf_dataset_card:
            self._safe_card_operation(
                "update dataset card metadata", self.update_dataset_card_metadata, load_id
            )
        super().complete_load(load_id)

    def _collect_delete_operations(self, table_names: List[str]) -> List[Any]:
        """Collect CommitOperationDelete ops for files belonging to given tables."""
        from huggingface_hub import CommitOperationDelete

        ops: List[Any] = []
        table_dirs = set(self.get_table_dirs(table_names))
        table_prefixes = [self.get_table_prefix(t) for t in table_names]
        for table_dir in table_dirs:
            if self.fs_client.exists(table_dir):
                for file_path in self.list_files_with_prefixes(table_dir, table_prefixes):
                    path_in_repo = self.pathlib.relpath(file_path, self.dataset_path)
                    ops.append(CommitOperationDelete(path_in_repo=path_in_repo))
        return ops

    def _hf_commit_operations(self, operations: List[Any], commit_message: str) -> None:
        """Commit operations to HF repo and invalidate fsspec cache."""
        if not operations:
            return
        self.hf_api.create_commit(
            repo_id=self.repo_id,
            operations=operations,
            commit_message=commit_message,
            repo_type="dataset",
        )
        self.fs_client.invalidate_cache()

    def truncate_tables(self, table_names: List[str]) -> None:
        """Truncates tables in a single HF commit.
        Note: tables won't be present in storage but dlt schemas are not reset
        """
        ops = self._collect_delete_operations(table_names)
        self._hf_commit_operations(ops, f"Truncate tables: {', '.join(table_names)}")

    def drop_tables(self, *tables: str, delete_schema: bool = True) -> None:
        """Drop tables and optionally schema files in a single HF commit."""
        from huggingface_hub import CommitOperationDelete

        ops = self._collect_delete_operations(list(tables))
        if delete_schema:
            for filepath, fileparts in self._iter_stored_schema_files():
                if fileparts[0] == self.schema.name:
                    path_in_repo = self.pathlib.relpath(filepath, self.dataset_path)
                    ops.append(CommitOperationDelete(path_in_repo=path_in_repo))
        self._hf_commit_operations(ops, f"Drop tables: {', '.join(tables)}")

    def should_truncate_table_before_load(self, table_name: str) -> bool:
        # HF handles replace atomically in the commit job (delete + add in one commit)
        return False

    def get_load_job_class(self, table: PreparedTableSchema, file_path: str) -> Type[LoadJob]:
        if table["name"] == self.schema.state_table_name and not self.config.as_staging_destination:
            return FinalizedLoadJob
        elif ReferenceFollowupJobRequest.is_reference_job(file_path):
            return HfFilesystemCommitJob
        else:
            return HfFilesystemUploadJob

    def _reserved_paths(self) -> Set[str]:
        from huggingface_hub.constants import REPOCARD_NAME

        return super()._reserved_paths() | {self.pathlib.join(self.dataset_path, REPOCARD_NAME)}

    def to_path_in_repo(self, path: str) -> str:
        """Strips dataset path prefix to return path relative to repo root."""
        return self.pathlib.relpath(path, self.dataset_path)  # type: ignore[no-any-return]

    def list_table_files_in_repo(self, table_name: str) -> List[str]:
        """Lists files for `table_name` with paths relative to repo root."""
        return [self.to_path_in_repo(path) for path in self.list_table_files(table_name)]

    @staticmethod
    def get_reference_followup_job_class(
        table: PreparedTableSchema,
    ) -> Type[HfFilesystemCommitJob]:
        return HfFilesystemCommitJob

    def _safe_card_operation(self, operation: str, func: Any, *args: Any) -> None:
        """Run a dataset card operation with retry and exception swallowing.

        Card operations are non-critical — a failure should not break data loads.
        """
        try:
            retry(
                wait=wait_exponential(multiplier=1, max=10),
                stop=stop_after_attempt(3),
                reraise=True,
            )(func)(*args)
        except Exception as ex:
            logger.warning(
                f"Failed to {operation} for {self.repo_id} after retries,"
                f" skipping: {type(ex).__name__}: {ex}"
            )

    @contextmanager
    def _hf_endpoint_env(self) -> Iterator[None]:
        """Temporarily sets HF_ENDPOINT env var as specified in credentials.

        Useful for methods that do not allow passing endpoint as argument.

        Behavior in all four cases:
        1. no endpoint in credentials, HF_ENDPOINT not set: no-op
        2. no endpoint in credentials, HF_ENDPOINT set: no-op
        3. endpoint in credentials, HF_ENDPOINT not set: sets HF_ENDPOINT to credentials endpoint temporarily
        4. endpoint in credentials, HF_ENDPOINT set: overrides HF_ENDPOINT with credentials endpoint temporarily
        """
        if endpoint := self.config.credentials.hf_endpoint:
            old = os.environ.get("HF_ENDPOINT")
            os.environ["HF_ENDPOINT"] = endpoint
            try:
                yield
            finally:
                if old is None:
                    del os.environ["HF_ENDPOINT"]
                else:
                    os.environ["HF_ENDPOINT"] = old
        else:
            yield

    def init_dataset_card(self) -> None:
        from huggingface_hub import DatasetCard

        with self._hf_endpoint_env():
            # TODO: make dataset card content configurable
            DatasetCard(content="").push_to_hub(
                repo_id=self.repo_id,
                token=self.config.credentials.hf_token,
                repo_type="dataset",
                commit_message="Initialize dataset card",
            )

    @staticmethod
    def create_dataset_card_metadata_config(
        config_name: str, data_file_paths: List[str]
    ) -> Dict[str, Any]:
        return {
            "config_name": config_name,
            "data_files": [{"split": "train", "path": data_file_paths}],
        }

    def create_dataset_card_metadata_configs(self) -> List[Dict[str, Any]]:
        return [
            self.create_dataset_card_metadata_config(
                config_name=table_name, data_file_paths=self.list_table_files_in_repo(table_name)
            )
            for table_name in self.schema.data_table_names(seen_data_only=True)
        ]

    def create_dataset_card_metadata(self) -> Dict[str, Any]:
        return {"configs": self.create_dataset_card_metadata_configs()}

    def update_dataset_card_metadata(self, load_id: str) -> None:
        from huggingface_hub import metadata_update

        table_names = list(self.schema.data_table_names(seen_data_only=True))
        with self._hf_endpoint_env():
            metadata_update(
                repo_id=self.repo_id,
                metadata=self.create_dataset_card_metadata(),
                repo_type="dataset",
                overwrite=True,
                token=self.config.credentials.hf_token,
                commit_message=(
                    f"Load {load_id}: update dataset card metadata for {', '.join(table_names)}"
                ),
            )
