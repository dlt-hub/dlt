from copy import deepcopy
from textwrap import dedent
from typing import Any, Dict, Iterable, Literal, Optional, List, Sequence, cast
from urllib.parse import ParseResult, urlparse

import clickhouse_connect

from dlt.common.configuration.specs import (
    CredentialsConfiguration,
    AzureCredentialsWithoutDefaults,
    AwsCredentialsWithoutDefaults,
)
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.client import (
    PreparedTableSchema,
    SupportsStagingDestination,
    HasFollowupJobs,
    RunnableLoadJob,
    FollowupJobRequest,
    LoadJob,
)
from dlt.common.schema import Schema, TColumnSchema
from dlt.common.schema.typing import TColumnType, C_DLT_LOADS_TABLE_LOAD_ID, C_DLT_LOAD_ID
from dlt.common import logger
from dlt.common.schema.utils import (
    get_columns_names_with_prop,
    get_dedup_sort_tuple,
    get_first_column_name_with_prop,
    is_nullable_column,
)
from dlt.common.storages import FileStorage
from dlt.common.storages.configuration import FilesystemConfiguration, ensure_canonical_az_url
from dlt.common.storages.fsspec_filesystem import AZURE_BLOB_STORAGE_PROTOCOLS
from dlt.common.storages.load_package import ParsedLoadJobFileName
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.destinations.exceptions import LoadJobTerminalException
from dlt.destinations.impl.clickhouse.configuration import (
    ClickHouseClientConfiguration,
)
from dlt.destinations.impl.clickhouse.sql_client import ClickHouseSqlClient
from dlt.destinations.impl.clickhouse.typing import (
    CODEC_HINT,
    EXCHANGE_CAPABLE_DATABASE_ENGINES,
    HINT_TO_CLICKHOUSE_ATTR,
    PARTITION_HINT,
    SETTINGS_HINT,
    SORT_HINT,
    TABLE_ENGINE_TYPE_TO_CLICKHOUSE_ATTR,
    TMergeTreeSettings,
    TMergeTreeSettingsValue,
)
from dlt.destinations.impl.clickhouse.typing import (
    TTableEngineType,
    TABLE_ENGINE_TYPE_HINT,
    FILE_FORMAT_TO_TABLE_FUNCTION_MAPPING,
    SUPPORTED_FILE_FORMATS,
)
from dlt.destinations.impl.clickhouse.utils import (
    convert_storage_to_http_scheme,
)
from dlt.common.data_writers.escape import escape_clickhouse_literal
from dlt.common.utils import uniq_id
from dlt.destinations.job_client_impl import (
    ModelLoadJob,
    SqlJobClientBase,
    SqlJobClientWithStagingDataset,
    SqlLoadJob,
)
from dlt.destinations.job_impl import ReferenceFollowupJobRequest
from dlt.destinations.sql_client import SqlClientBase
from dlt.destinations.sql_jobs import SqlMergeFollowupJob, SqlStagingReplaceFollowupJob
from dlt.destinations.utils import get_deterministic_temp_table_name
from dlt.destinations.path_utils import get_file_format_and_compression


NON_REPLICATED_DEDUPLICATION_WINDOW = 1000
"""Number of recent inserts that plain MergeTree tables created by dlt remember for deduplication"""


def gen_insert_settings_sql(deduplication_token: Optional[str]) -> str:
    """Generates the SETTINGS clause of an INSERT. ClickHouse skips the rows of an insert that
    repeats `deduplication_token`. It does not deduplicate an insert without a token."""
    if deduplication_token is None:
        return "SETTINGS insert_deduplicate = 0"
    return f"SETTINGS insert_deduplication_token = {escape_clickhouse_literal(deduplication_token)}"


def _get_temp_table_name(table_name: str, op: str, sql_client: SqlClientBase[Any]) -> str:
    # Deterministic name for crash recovery - orphaned temp tables can be identified and cleaned up
    with sql_client.with_staging_dataset():
        return sql_client.make_qualified_table_name(
            SqlMergeFollowupJob._shorten_table_name(
                get_deterministic_temp_table_name(table_name, op), sql_client
            )
        )


def _gen_followup_insert_sql(
    table_name: str, columns: str, select_sql: str, idempotent: bool
) -> str:
    # the job file keeps the token, so a retry of the job sends the same one
    deduplication_token = None if idempotent else uniq_id()
    settings_sql = gen_insert_settings_sql(deduplication_token)
    return f"INSERT INTO {table_name}({columns}) {settings_sql} {select_sql}"


def _get_dedup_insert_settings(
    config: ClickHouseClientConfiguration, deduplication_token: str
) -> Dict[str, Any]:
    # a retry sends the same token, so ClickHouse skips the rows inserted before
    return {
        **config.get_dedup_insert_settings(),
        "insert_deduplication_token": deduplication_token,
    }


class ClickHouseSqlLoadJob(SqlLoadJob):
    """Runs merge, replace and scd2 jobs with the idempotent merge settings."""

    def _execute(self, fragments: List[str], in_transaction: bool) -> None:
        sql_client = cast(ClickHouseSqlClient, self._sql_client)
        with sql_client.with_query_settings(sql_client.config.get_idempotent_merge_settings()):
            super()._execute(fragments, in_transaction)


class ClickHouseModelLoadJob(ModelLoadJob):
    def run(self) -> None:
        sql_client = cast(ClickHouseSqlClient, self._job_client.sql_client)
        with sql_client.with_query_settings(
            _get_dedup_insert_settings(sql_client.config, f"{self._load_id}.{self.job_id()}")
        ):
            super().run()


class ClickHouseLoadJob(RunnableLoadJob, HasFollowupJobs):
    def __init__(
        self,
        file_path: str,
        config: ClickHouseClientConfiguration,
        staging_credentials: Optional[CredentialsConfiguration] = None,
    ) -> None:
        super().__init__(file_path)
        self._job_client: "ClickHouseClient" = None
        self._staging_credentials = staging_credentials
        self._config = config

    def _get_table_function(
        self,
        *,
        bucket_scheme: str,
        bucket_url: ParseResult,
        compression: str,
        clickhouse_format: str,
    ) -> str:
        """Creates the ClickHouse table function for loading from cloud storage.

        Args:
            bucket_scheme: The scheme of the bucket URL (e.g., 's3', 'gs', 'azure').
            bucket_url: The parsed URL of the bucket.
            compression: The compression type to use ('auto', 'gz', 'none').
            clickhouse_format: The ClickHouse format to use for loading data.

        Returns:
            The ClickHouse table function string.

        Raises:
            LoadJobTerminalException: If the bucket scheme is not supported or if
                credentials are missing.
        """
        if bucket_scheme in ("s3", "gs", "gcs"):
            if not isinstance(self._staging_credentials, AwsCredentialsWithoutDefaults):
                raise LoadJobTerminalException(
                    self._file_path,
                    dedent(
                        """
                        Google Cloud Storage buckets must be configured using the S3 compatible access pattern.
                        Please provide the necessary S3 credentials (access key ID and secret access key), to access the GCS bucket through the S3 API.
                        Refer to https://dlthub.com/docs/dlt-ecosystem/destinations/filesystem#using-s3-compatible-storage.
                    """,
                    ).strip(),
                )

            bucket_http_url = convert_storage_to_http_scheme(
                bucket_url,
                endpoint=self._staging_credentials.endpoint_url,
                use_https=self._config.staging_use_https,
            )
            sess_creds = self._staging_credentials.to_session_credentials()
            access_key_id = sess_creds["aws_access_key_id"]
            secret_access_key = sess_creds["aws_secret_access_key"]
            auth = "NOSIGN"
            if self._config.credentials.s3_extra_credentials:
                # use extra credentials for S3 compatible storage
                # https://clickhouse.com/docs/sql-reference/table-functions/s3#using-s3-credentials-clickhouse-cloud
                extra_credential_args = [
                    f"{k} = {escape_clickhouse_literal(v)}"
                    for k, v in self._config.credentials.s3_extra_credentials.items()
                ]
                auth = f"extra_credentials({', '.join(extra_credential_args)})"
            elif access_key_id and secret_access_key:
                session_token = sess_creds["aws_session_token"]
                if session_token:
                    auth = f"'{access_key_id}','{secret_access_key}','{session_token}'"
                else:
                    auth = f"'{access_key_id}','{secret_access_key}'"

            return f"s3('{bucket_http_url}',{auth},'{clickhouse_format}','auto','{compression}')"

        elif bucket_scheme in AZURE_BLOB_STORAGE_PROTOCOLS:
            if not isinstance(self._staging_credentials, AzureCredentialsWithoutDefaults):
                raise LoadJobTerminalException(
                    self._file_path,
                    "Unsigned Azure Blob Storage access from ClickHouse isn't supported as yet.",
                )

            # Authenticated access.
            account_name = self._staging_credentials.azure_storage_account_name
            account_host = (
                self._staging_credentials.azure_account_host
                or f"{account_name}.blob.core.windows.net"
            )
            storage_account_url = ensure_canonical_az_url("", "https", account_name, account_host)
            account_key = self._staging_credentials.azure_storage_account_key

            # build table func
            return f"azureBlobStorage('{storage_account_url}','{bucket_url.netloc}','{bucket_url.path}','{account_name}','{account_key}','{clickhouse_format}','{compression}')"

        else:
            raise LoadJobTerminalException(
                self._file_path,
                f"ClickHouse loader does not support `{bucket_scheme}` filesystem.",
            )

    def run(self) -> None:
        client = self._job_client.sql_client

        bucket_path = None
        bucket_url = None
        bucket_scheme = None
        file_name = self._file_name

        if ReferenceFollowupJobRequest.is_reference_job(self._file_path):
            bucket_path = ReferenceFollowupJobRequest.resolve_reference(self._file_path)
            file_name = FileStorage.get_file_name_from_file_path(bucket_path)
            bucket_url = urlparse(bucket_path)
            bucket_scheme = bucket_url.scheme

        compression = "auto"

        file_format, is_compressed = get_file_format_and_compression(file_name)
        clickhouse_format: str = FILE_FORMAT_TO_TABLE_FUNCTION_MAPPING[
            cast(SUPPORTED_FILE_FORMATS, file_format)
        ]

        if file_format == "jsonl":
            # Auto does not work for jsonl. So we set it to 'none' if not compressed
            compression = "gz" if is_compressed else "none"

        insert_settings = _get_dedup_insert_settings(
            self._config, f"{self._load_id}.{self.job_id()}"
        )

        # Don't use the DBAPI driver for local files.
        if not bucket_path or bucket_scheme == "file":
            file_path = (
                self._file_path
                if not bucket_path
                else FilesystemConfiguration.make_local_path(bucket_path)
            )
            try:
                client.insert_file(
                    file_path,
                    self.load_table_name,
                    clickhouse_format,
                    compression,
                    insert_settings,
                )
            except clickhouse_connect.driver.exceptions.Error as e:
                raise LoadJobTerminalException(
                    self._file_path,
                    f"ClickHouse connection failed due to `{e}`.",
                ) from e
            return

        qualified_table_name = client.make_qualified_table_name(self.load_table_name)

        if not (bucket_scheme and bucket_url):
            raise LoadJobTerminalException(
                self._file_path, "Cannot determine bucket scheme and URL from the file path."
            )

        table_function = self._get_table_function(
            bucket_scheme=bucket_scheme,
            bucket_url=bucket_url,
            compression=compression,
            clickhouse_format=clickhouse_format,
        )

        statement = f"INSERT INTO {qualified_table_name} SELECT * FROM {table_function}"
        with client.begin_transaction(), client.with_query_settings(insert_settings):
            client.execute_sql(statement)


class ClickHouseMergeJob(SqlMergeFollowupJob):
    @classmethod
    def _new_temp_table_name(cls, table_name: str, op: str, sql_client: SqlClientBase[Any]) -> str:
        return _get_temp_table_name(table_name, op, sql_client)

    # temp table engine should match configured table engine
    TEMP_TABLE_ENGINE: Dict[TTableEngineType, str] = {
        "merge_tree": "MergeTree",
        "replacing_merge_tree": "MergeTree",
        "shared_merge_tree": "SharedMergeTree",
        "replicated_merge_tree": "ReplicatedMergeTree",
    }

    @classmethod
    def _to_temp_table(
        cls,
        select_sql: str,
        temp_table_name: str,
        unique_column: str,
        sql_client: SqlClientBase[Any],
    ) -> str:
        # CREATE OR REPLACE avoids slow DROP TABLE ... SYNC on replicated clusters.
        engine = cls.TEMP_TABLE_ENGINE.get(sql_client.config.table_engine_type, "MergeTree")
        return (
            f"CREATE OR REPLACE TABLE {temp_table_name} ENGINE ="
            f" {engine} PRIMARY KEY {unique_column} AS {select_sql}"
        )

    @classmethod
    def gen_key_table_clauses(
        cls,
        root_table_name: str,
        staging_root_table_name: str,
        primary_keys: Sequence[str],
        merge_keys: Sequence[str],
        for_delete: bool,
        source_filter: Optional[str] = None,
    ) -> List[str]:
        staging_rows = staging_root_table_name
        if source_filter:
            staging_rows = f"(SELECT * FROM {staging_root_table_name} WHERE {source_filter})"
        if for_delete:
            # ClickHouse lightweight DELETE doesn't support table aliases or
            # correlated subqueries with qualified column references.
            sql: List[str] = []
            for cols in (primary_keys, merge_keys):
                if cols:
                    col_tuple = ", ".join(cols)
                    sql.append(
                        f"FROM {root_table_name} WHERE ({col_tuple}) IN"
                        f" (SELECT {col_tuple} FROM {staging_rows})"
                    )
            return sql
        key_clauses = cls._gen_key_table_clauses(primary_keys, merge_keys)
        join_conditions = " OR ".join([c.format(d="d", s="s") for c in key_clauses])
        return [f"FROM {root_table_name} AS d JOIN {staging_rows} AS s ON {join_conditions}"]

    @classmethod
    def gen_update_table_prefix(cls, table_name: str) -> str:
        return f"ALTER TABLE {table_name} UPDATE"

    @classmethod
    def gen_merge_key_present_clause(
        cls,
        table_name: str,
        staging_root_table_name: str,
        merge_keys: Sequence[str],
        sql_client: SqlClientBase[Any],
        source_filter: Optional[str] = None,
    ) -> Optional[str]:
        # mutations do not support correlated subqueries
        if not merge_keys:
            return None
        return cls._gen_keys_in_staging_cond(staging_root_table_name, merge_keys, source_filter)

    @classmethod
    def requires_temp_table_for_delete(cls) -> bool:
        return False

    @classmethod
    def gen_insert_sql(
        cls, table_name: str, columns: str, select_sql: str, *, idempotent: bool
    ) -> str:
        return _gen_followup_insert_sql(table_name, columns, select_sql, idempotent)


class ClickHouseStagingReplaceJob(SqlStagingReplaceFollowupJob):
    """Replaces destination tables with staging tables.

    `staging-optimized` atomically replaces each destination table with a copy of its staging
    table. It requires the `Atomic`, `Replicated` or `Shared` database engine.
    `insert-from-staging` truncates and copies the tables.
    """

    @classmethod
    def gen_insert_sql(
        cls, table_name: str, columns: str, select_sql: str, *, idempotent: bool
    ) -> str:
        return _gen_followup_insert_sql(table_name, columns, select_sql, idempotent)

    @classmethod
    def generate_sql(
        cls,
        table_chain: Sequence[PreparedTableSchema],
        sql_client: SqlClientBase[Any],
    ) -> List[str]:
        if table_chain[0]["x-replace-strategy"] != "staging-optimized":  # type: ignore[typeddict-item]
            return super().generate_sql(table_chain, sql_client)
        sql: List[str] = []
        engine = cast(ClickHouseSqlClient, sql_client).get_database_engine()
        for table in table_chain:
            with sql_client.with_staging_dataset():
                staging_table_name = sql_client.make_qualified_table_name(table["name"])
            table_name = sql_client.make_qualified_table_name(table["name"])
            # the staging table stays intact, so a retry gives the same result
            if engine != "Replicated":
                sql.append(f"CREATE OR REPLACE TABLE {table_name} CLONE AS {staging_table_name}")
                continue
            # CLONE AS in steps, because `Replicated` databases reject it
            clone_table_name = _get_temp_table_name(table["name"], "replace", sql_client)
            sql.extend(
                [
                    f"CREATE OR REPLACE TABLE {clone_table_name} AS {staging_table_name}",
                    # the swap waits until all replicas have the parts
                    (
                        f"ALTER TABLE {clone_table_name} ATTACH PARTITION ALL FROM"
                        f" {staging_table_name} SETTINGS alter_sync = 2"
                    ),
                    f"EXCHANGE TABLES {clone_table_name} AND {table_name}",
                    f"TRUNCATE TABLE {clone_table_name}",
                ]
            )
        return sql


class ClickHouseClient(SqlJobClientWithStagingDataset, SupportsStagingDestination):
    def __init__(
        self,
        schema: Schema,
        config: ClickHouseClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        dataset_name, staging_dataset_name = SqlJobClientWithStagingDataset.create_dataset_names(
            schema, config
        )
        self.sql_client: ClickHouseSqlClient = ClickHouseSqlClient(  # type: ignore[override]
            dataset_name,
            staging_dataset_name,
            list(schema.tables.keys()),
            config.credentials,
            capabilities,
            config,
        )
        super().__init__(schema, config, self.sql_client)
        self.config: ClickHouseClientConfiguration = config
        self.active_hints = deepcopy(HINT_TO_CLICKHOUSE_ATTR)
        self.type_mapper = self.capabilities.get_type_mapper()

    def prepare_load_table(self, table_name: str) -> Optional[PreparedTableSchema]:
        table = super().prepare_load_table(table_name)

        self._set_internal_table_sort_hints(table)

        if SORT_HINT not in table:
            table[SORT_HINT] = get_columns_names_with_prop(table, "sort")  # type: ignore[typeddict-unknown-key]

        if PARTITION_HINT not in table:
            table[PARTITION_HINT] = get_columns_names_with_prop(table, "partition")  # type: ignore[typeddict-unknown-key]

        return table

    def _set_internal_table_sort_hints(self, table: PreparedTableSchema) -> None:
        # Match dlt metadata access patterns to avoid ORDER BY tuple() full scans
        if SORT_HINT in table:
            return
        if table["name"] == self.schema.version_table_name:
            table[SORT_HINT] = ["schema_name", "inserted_at"]  # type: ignore[typeddict-unknown-key]
        elif table["name"] == self.schema.state_table_name:
            table[SORT_HINT] = ["pipeline_name", C_DLT_LOAD_ID]  # type: ignore[typeddict-unknown-key]
        elif table["name"] == self.schema.loads_table_name:
            table[SORT_HINT] = [C_DLT_LOADS_TABLE_LOAD_ID]  # type: ignore[typeddict-unknown-key]

    def _create_merge_followup_jobs(
        self, table_chain: Sequence[PreparedTableSchema]
    ) -> List[FollowupJobRequest]:
        return [ClickHouseMergeJob.from_table_chain(table_chain, self.sql_client)]

    def _create_replace_followup_jobs(
        self, table_chain: Sequence[PreparedTableSchema]
    ) -> List[FollowupJobRequest]:
        root_table = table_chain[0]
        if root_table["x-replace-strategy"] == "staging-optimized":  # type: ignore[typeddict-item]
            # without transactions, a job per table lets a retry replace only the failed tables
            return [
                ClickHouseStagingReplaceJob.from_table_chain([table], self.sql_client)
                for table in table_chain
            ]
        if root_table["x-replace-strategy"] == "insert-from-staging":  # type: ignore[typeddict-item]
            return [ClickHouseStagingReplaceJob.from_table_chain(table_chain, self.sql_client)]
        return []

    def verify_schema(
        self,
        only_tables: Iterable[str] = None,
        new_jobs: Iterable[ParsedLoadJobFileName] = None,
    ) -> List[PreparedTableSchema]:
        loaded_tables = super().verify_schema(only_tables, new_jobs)
        # probe the database engine early so staging-optimized fails fast at init,
        # before any data is extracted or loaded into staging
        if any(table.get("x-replace-strategy") == "staging-optimized" for table in loaded_tables):
            self._verify_database_supports_exchange()
        return loaded_tables

    def _verify_database_supports_exchange(self) -> None:
        # `Replicated` derives from `Atomic` and supports EXCHANGE, but reports its own engine
        # name in system.databases, so every exchange-capable engine must be listed explicitly
        engine = self.sql_client.get_database_engine(cached=False)
        if engine not in EXCHANGE_CAPABLE_DATABASE_ENGINES:
            supported = " or ".join(EXCHANGE_CAPABLE_DATABASE_ENGINES)
            raise DestinationTerminalException(
                f"ClickHouse replace_strategy='staging-optimized' requires the {supported}"
                f" database engine to use EXCHANGE TABLES (current: {engine}). Either choose"
                " 'insert-from-staging' or 'truncate-and-insert', or recreate the database with"
                " ENGINE = Atomic."
            )

    def _get_column_def_sql(self, c: TColumnSchema, table: PreparedTableSchema = None) -> str:
        # Build column definition.
        # The primary key and sort order definition is defined outside column specification.
        hints_ = " ".join(
            self.active_hints.get(hint)
            for hint in self.active_hints.keys()
            if c.get(cast(str, hint), False) is True and hint not in ("primary_key", "sort")
        )

        if codec := c.get(CODEC_HINT):
            hints_ += f"CODEC({codec}) "

        # Alter table statements only accept `Nullable` modifiers.
        # JSON type isn't nullable in ClickHouse.
        type_with_nullability_modifier = (
            f"Nullable({self.type_mapper.to_destination_type(c,table)})"
            if is_nullable_column(c)
            else self.type_mapper.to_destination_type(c, table)
        )

        return (
            f"{self.sql_client.escape_column_name(c['name'])} {type_with_nullability_modifier} {hints_}"
            .strip()
        )

    def complete_load(self, load_id: str) -> None:
        with self.sql_client.with_query_settings(_get_dedup_insert_settings(self.config, load_id)):
            super().complete_load(load_id)

    def create_load_job(
        self, table: PreparedTableSchema, file_path: str, load_id: str, restore: bool = False
    ) -> LoadJob:
        if SqlLoadJob.is_sql_job(file_path):
            return ClickHouseSqlLoadJob(file_path)
        if ModelLoadJob.is_model_job(file_path):
            return ClickHouseModelLoadJob(file_path)
        return super().create_load_job(table, file_path, load_id, restore) or ClickHouseLoadJob(
            file_path,
            config=self.config,
            staging_credentials=(
                self.config.staging_config.credentials if self.config.staging_config else None
            ),
        )

    def _get_key(
        self,
        table_schema: PreparedTableSchema,
        key_type: Literal["sort", "partition"],
    ) -> Optional[str]:
        """Returns sort or partition key based on hint."""

        hint = table_schema.get(SORT_HINT if key_type == "sort" else PARTITION_HINT)
        if not hint:
            return None

        assert isinstance(hint, (str, list, tuple))

        if isinstance(hint, str):
            # it's a SQL expression; return as is
            return hint
        elif isinstance(hint, (list, tuple)):
            # it's a sequence of column names; generate expression
            norm_hint_columns = [self.schema.naming.normalize_identifier(col) for col in hint]
            return "(" + ", ".join(norm_hint_columns) + ")"

    def _get_settings_clause(self, settings_hint: TMergeTreeSettings) -> str:
        def to_clickhouse_literal(val: TMergeTreeSettingsValue) -> str:
            if isinstance(val, str):
                escaped_str = self.capabilities.escape_literal(val)
                return cast(str, escaped_str)
            elif isinstance(val, bool):
                return "true" if val else "false"
            return str(val)

        clauses = [f"{key} = {to_clickhouse_literal(val)}" for key, val in settings_hint.items()]

        return ", ".join(clauses)

    def _get_table_update_sql(
        self, table_name: str, new_columns: Sequence[TColumnSchema], generate_alter: bool
    ) -> List[str]:
        table = self.prepare_load_table(table_name)
        sql = SqlJobClientBase._get_table_update_sql(self, table_name, new_columns, generate_alter)

        if generate_alter:
            return sql

        # Default to 'MergeTree' if the user didn't explicitly set a table engine hint.
        # Clickhouse Cloud will automatically pick `SharedMergeTree` for this option,
        # so it will work on both local and cloud instances of CH.
        table_type = cast(
            TTableEngineType,
            table.get(
                cast(str, TABLE_ENGINE_TYPE_HINT),
                self.config.table_engine_type,
            ),
        )
        # for ReplacingMergeTree, wire dedup_sort and hard_delete hints as engine params
        engine_params = ""
        if table_type == "replacing_merge_tree":
            if table.get("write_disposition") == "append":
                dedup_sort = get_dedup_sort_tuple(table)
                hard_delete_col = get_first_column_name_with_prop(table, "hard_delete")
                if dedup_sort is not None:
                    ver_col = self.sql_client.escape_column_name(dedup_sort[0])
                    if hard_delete_col is not None:
                        is_deleted = self.sql_client.escape_column_name(hard_delete_col)
                        engine_params = f"({ver_col}, {is_deleted})"
                    else:
                        engine_params = f"({ver_col})"
                elif hard_delete_col is not None:
                    logger.warning(
                        "Table '%s' has hard_delete hint but no dedup_sort column."
                        " hard_delete requires dedup_sort (ClickHouse requires a"
                        " version column when is_deleted is used). hard_delete"
                        " hint will be ignored.",
                        table_name,
                    )
            else:
                logger.warning(
                    "Table '%s' uses replacing_merge_tree with '%s' write"
                    " disposition. ReplacingMergeTree is only supported for"
                    " append. Falling back to MergeTree.",
                    table_name,
                    table.get("write_disposition"),
                )
                table_type = "merge_tree"

        engine_name = TABLE_ENGINE_TYPE_TO_CLICKHOUSE_ATTR.get(table_type)
        sql[0] = f"{sql[0]}\nENGINE = {engine_name}{engine_params}"

        sort_key = self._get_key(table, "sort")

        # PRIMARY KEY
        if primary_key_list := [
            self.sql_client.escape_column_name(c["name"])
            for c in new_columns
            if c.get("primary_key")
        ]:
            sql[0] += "\nPRIMARY KEY (" + ", ".join(primary_key_list) + ")"
        elif not sort_key:
            # an explicit empty primary key would override the index ClickHouse derives from ORDER BY
            sql[0] += "\nPRIMARY KEY tuple()"

        # ORDER BY
        if sort_key:
            sql[0] += f"\nORDER BY {sort_key}"

        # PARTITION BY
        if part_key := self._get_key(table, "partition"):
            sql[0] += f"\nPARTITION BY {part_key}"

        # SETTNGS
        settings_hint = cast(TMergeTreeSettings, table.get(SETTINGS_HINT) or {})
        if (
            table_type in ("merge_tree", "replacing_merge_tree")
            and "non_replicated_deduplication_window" not in settings_hint
        ):
            # plain MergeTree tables then deduplicate retried inserts like replicated tables do
            settings_hint = {
                **settings_hint,
                "non_replicated_deduplication_window": NON_REPLICATED_DEDUPLICATION_WINDOW,
            }
        if settings_hint:
            settings_clause = self._get_settings_clause(settings_hint)
            sql[0] += f"\nSETTINGS {settings_clause}"

        return sql

    def _gen_not_null(self, v: bool) -> str:
        # ClickHouse fields are not nullable by default.
        # We use the `Nullable` modifier instead of NULL / NOT NULL modifiers to cater for ALTER statement.
        return ""

    def _from_db_type(
        self, ch_t: str, precision: Optional[int], scale: Optional[int]
    ) -> TColumnType:
        return self.type_mapper.from_destination_type(ch_t, precision, scale)

    def should_truncate_table_before_load_on_staging_destination(self, table_name: str) -> bool:
        return self.config.truncate_tables_on_staging_destination_before_load
