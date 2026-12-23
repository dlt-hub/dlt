from typing import Optional, Sequence, List, Dict, Literal, Any

from dlt.common import logger
from dlt.common.data_writers.escape import escape_snowflake_literal
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.client import (
    FollowupJobRequest,
    HasFollowupJobs,
    LoadJob,
    PreparedTableSchema,
    RunnableLoadJob,
    CredentialsConfiguration,
    SupportsStagingDestination,
)
from dlt.common.schema.utils import get_columns_names_with_prop
from dlt.common.storages.file_storage import FileStorage
from dlt.destinations.sql_jobs import SqlStagingReplaceFollowupJob
from dlt.destinations.sql_client import SqlClientBase
from dlt.common.schema import TColumnSchema, Schema, TColumnHint
from dlt.common.schema.typing import TColumnType, TTableSchema, TTableSchemaColumns

from dlt.common.utils import uniq_id
from dlt.destinations.impl.snowflake.utils import gen_copy_sql
from dlt.destinations.job_client_impl import SqlJobClientWithStagingDataset

from dlt.destinations.impl.snowflake.configuration import SnowflakeClientConfiguration
from dlt.destinations.impl.snowflake.sql_client import SnowflakeSqlClient
from dlt.destinations.job_impl import ReferenceFollowupJobRequest
from dlt.destinations.sql_jobs import SqlMergeFollowupJob
from dlt.destinations.path_utils import get_file_format_and_compression

SUPPORTED_HINTS: Dict[TColumnHint, str] = {"unique": "UNIQUE"}
COLUMN_COMMENT_HINT: Literal["x-snowflake-column-comment"] = "x-snowflake-column-comment"
# marks an existing nested column re-emitted for in-place structured type migration
X_SEEN_DATA_HINT: Literal["x-seen-data"] = "x-seen-data"


class SnowflakeMergeJob(SqlMergeFollowupJob):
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
        key_clauses = cls._gen_key_table_clauses(primary_keys, merge_keys)
        return [
            f"FROM {root_table_name} AS d WHERE EXISTS (SELECT 1 FROM {staging_root_table_name} AS"
            f" s WHERE {cls._gen_staging_rows_cond(clause.format(d='d', s='s'), source_filter)})"
            for clause in key_clauses
        ]


class SnowflakeStagingReplaceJob(SqlStagingReplaceFollowupJob):
    @classmethod
    def generate_sql(
        cls,
        table_chain: Sequence[PreparedTableSchema],
        sql_client: SqlClientBase[Any],
    ) -> List[str]:
        sql: List[str] = []
        for table in table_chain:
            with sql_client.with_staging_dataset():
                staging_table_name = sql_client.make_qualified_table_name(table["name"])
            table_name = sql_client.make_qualified_table_name(table["name"])
            sql.append(
                f"ALTER TABLE {table_name} SWAP WITH {staging_table_name}",
            )

        return sql


class SnowflakeLoadJob(RunnableLoadJob, HasFollowupJobs):
    def __init__(
        self,
        file_path: str,
        config: SnowflakeClientConfiguration,
        stage_name: Optional[str] = None,
        keep_staged_files: bool = True,
        staging_credentials: Optional[CredentialsConfiguration] = None,
    ) -> None:
        super().__init__(file_path)
        self._keep_staged_files = keep_staged_files
        self._staging_credentials = staging_credentials
        self._config = config
        self._stage_name = stage_name
        self._job_client: "SnowflakeClient" = None

    def run(self) -> None:
        self._sql_client = self._job_client.sql_client

        # resolve reference
        is_local_file = not ReferenceFollowupJobRequest.is_reference_job(self._file_path)
        file_url = (
            self._file_path
            if is_local_file
            else ReferenceFollowupJobRequest.resolve_reference(self._file_path)
        )
        # take file name
        file_name = FileStorage.get_file_name_from_file_path(file_url)
        file_format, _ = get_file_format_and_compression(file_name)

        qualified_table_name = self._sql_client.make_qualified_table_name(self.load_table_name)
        # this means we have a local file
        stage_folder: str = ""
        stage_file_path: str = ""
        if is_local_file:
            if not self._stage_name:
                # Use implicit table stage by default: "SCHEMA_NAME"."%TABLE_NAME"
                self._stage_name = self._sql_client.make_qualified_table_name(
                    "%" + self.load_table_name
                )
            stage_folder = f'@{self._stage_name}/"{self._load_id}"'
            stage_file_path = f"{stage_folder}/{file_name}"

        stage_bucket_url = None
        if self._config.staging_config and self._config.staging_config.bucket_url:
            stage_bucket_url = self._config.staging_config.bucket_url

        # null fields in structured columns only load with the vectorized scanner
        use_vectorized_scanner = self._config.use_vectorized_scanner or (
            self._config.use_nested_types and file_format == "parquet"
        )

        copy_sql = gen_copy_sql(
            file_url=file_url,
            qualified_table_name=qualified_table_name,
            loader_file_format=file_format,  # type: ignore[arg-type]
            is_case_sensitive=self._sql_client.capabilities.generates_case_sensitive_identifiers(),
            stage_name=self._stage_name,
            stage_bucket_url=stage_bucket_url,
            local_stage_file_path=stage_file_path,
            staging_credentials=self._staging_credentials,
            csv_format=self._config.csv_format,
            use_vectorized_scanner=use_vectorized_scanner,
        )

        with self._sql_client.begin_transaction():
            # PUT and COPY in one tx if local file, otherwise only copy
            if is_local_file:
                # backslash is an escape character in snowflake string literals, forward
                # slashes are valid in PUT file URIs also on Windows
                file_uri = "file://" + self._file_path.replace("\\", "/")
                self._sql_client.execute_sql(
                    f"PUT {escape_snowflake_literal(file_uri)}"
                    f" {escape_snowflake_literal(stage_folder)} OVERWRITE = TRUE, AUTO_COMPRESS ="
                    " FALSE"
                )
            self._sql_client.execute_sql(copy_sql)
            if stage_file_path and not self._keep_staged_files:
                self._sql_client.execute_sql(f"REMOVE {escape_snowflake_literal(stage_file_path)}")


class SnowflakeClient(SqlJobClientWithStagingDataset, SupportsStagingDestination):
    def __init__(
        self,
        schema: Schema,
        config: SnowflakeClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        dataset_name, staging_dataset_name = SqlJobClientWithStagingDataset.create_dataset_names(
            schema, config
        )
        sql_client = SnowflakeSqlClient(
            dataset_name,
            staging_dataset_name,
            config.credentials,
            capabilities,
            config.query_tag,
        )
        super().__init__(schema, config, sql_client)
        self.config: SnowflakeClientConfiguration = config
        self.sql_client: SnowflakeSqlClient = sql_client  # type: ignore
        self.type_mapper = self.capabilities.get_type_mapper(
            config.use_decfloat, config.use_timestamp_tz
        )
        self.active_hints = SUPPORTED_HINTS if self.config.create_indexes else {}

    def create_load_job(
        self, table: PreparedTableSchema, file_path: str, load_id: str, restore: bool = False
    ) -> LoadJob:
        job = super().create_load_job(table, file_path, load_id, restore)

        if not job:
            job = SnowflakeLoadJob(
                file_path,
                self.config,
                stage_name=self.config.stage_name,
                keep_staged_files=self.config.keep_staged_files,
                staging_credentials=(
                    self.config.staging_config.credentials if self.config.staging_config else None
                ),
            )
        return job

    def _create_merge_followup_jobs(
        self, table_chain: Sequence[PreparedTableSchema]
    ) -> List[FollowupJobRequest]:
        return [SnowflakeMergeJob.from_table_chain(table_chain, self.sql_client)]

    def _create_replace_followup_jobs(
        self, table_chain: Sequence[PreparedTableSchema]
    ) -> List[FollowupJobRequest]:
        root_table = table_chain[0]
        if (
            root_table["x-replace-strategy"] == "staging-optimized"  # type: ignore[typeddict-item]
            and self.config.enable_atomic_swap
        ):
            # each swap commits, a job per table lets a retry swap only the failed tables
            return [
                SnowflakeStagingReplaceJob.from_table_chain([table], self.sql_client)
                for table in table_chain
            ]
        return super()._create_replace_followup_jobs(table_chain)

    def _make_add_column_sql(
        self, new_columns: Sequence[TColumnSchema], table: PreparedTableSchema = None
    ) -> List[str]:
        # Override because snowflake requires multiple columns in a single ADD COLUMN clause
        return [
            "ADD COLUMN\n" + ",\n".join(self._get_column_def_sql(c, table) for c in new_columns)
        ]

    def _get_column_def_sql(self, column: TColumnSchema, table: PreparedTableSchema = None) -> str:
        column_def_sql = super()._get_column_def_sql(column, table)

        if column.get(COLUMN_COMMENT_HINT) or column.get("description"):
            comment = column.get(COLUMN_COMMENT_HINT) or column.get("description")
            escaped_comment = escape_snowflake_literal(comment)
            column_def_sql = f"{column_def_sql} COMMENT {escaped_comment}"
        return column_def_sql

    def _get_constraints_sql(
        self, table_name: str, new_columns: Sequence[TColumnSchema], generate_alter: bool
    ) -> str:
        # "primary_key": "PRIMARY KEY"
        if self.config.create_indexes:
            partial: TTableSchema = {
                "name": table_name,
                "columns": {c["name"]: c for c in new_columns},
            }
            # Add PK constraint if pk_columns exist
            pk_columns = get_columns_names_with_prop(partial, "primary_key")
            if pk_columns:
                if generate_alter:
                    logger.warning(
                        f"PRIMARY KEY on {table_name} constraint cannot be added in ALTER TABLE and"
                        " is ignored"
                    )
                else:
                    pk_constraint_name = list(
                        self._norm_and_escape_columns(f"PK_{table_name}_{uniq_id(4)}")
                    )[0]
                    quoted_pk_cols = ", ".join(
                        self.sql_client.escape_column_name(col) for col in pk_columns
                    )
                    return f",\nCONSTRAINT {pk_constraint_name} PRIMARY KEY ({quoted_pk_cols})"
        return ""

    def _get_cluster_sql(self, cluster_column_names: Sequence[str]) -> str:
        if cluster_column_names:
            cluster_column_names_str = ",".join(
                [self.sql_client.escape_column_name(col) for col in cluster_column_names]
            )
            return f"CLUSTER BY ({cluster_column_names_str})"
        else:
            return "DROP CLUSTERING KEY"

    def _get_alter_cluster_sql(self, table_name: str, cluster_column_names: Sequence[str]) -> str:
        qualified_name = self.sql_client.make_qualified_table_name(table_name)
        return self._make_alter_table(qualified_name) + self._get_cluster_sql(cluster_column_names)

    def _add_cluster_sql(
        self,
        sql: List[str],
        table_name: str,
        generate_alter: bool,
    ) -> List[str]:
        """Adds CLUSTER BY / DROP CLUSTERING KEY clause to SQL statements based on cluster hints.

        This method modifies the input `sql` list in place and also returns it.
        """

        cluster_column_names = [
            c["name"]
            for c in self.schema.get_table_columns(table_name).values()
            if c.get("cluster")
        ]

        if generate_alter:
            # altering -> need to issue separate ALTER TABLE statement for cluster operations
            stmt = self._get_alter_cluster_sql(table_name, cluster_column_names)
            sql.append(stmt)
        elif not generate_alter and cluster_column_names:
            # creating -> can append CLUSTER BY clause to CREATE TABLE statement
            sql[0] = sql[0] + self._get_cluster_sql(cluster_column_names)

        return sql

    def _create_table_update(
        self, table_name: str, storage_columns: TTableSchemaColumns
    ) -> Sequence[TColumnSchema]:
        updates = list(super()._create_table_update(table_name, storage_columns))
        if not self.capabilities.supports_nested_types:
            return updates
        # re-emit existing nested columns so their structured type is migrated in place: we cannot
        # detect nested changes (reflection collapses ARRAY/OBJECT to `json`), and ALTER SET DATA
        # TYPE is a metadata-only no-op when unchanged and evolves additively when a field was added
        new_names = {c["name"] for c in updates}
        for col_name, col in self.schema.get_table_columns(table_name).items():
            if (
                col_name not in new_names
                and col.get("data_type") == "json"
                and col.get("x-nested-type")
            ):
                updates.append({**col, X_SEEN_DATA_HINT: True})  # type: ignore[typeddict-unknown-key]
        return updates

    def _get_table_update_sql(
        self, table_name: str, new_columns: Sequence[TColumnSchema], generate_alter: bool
    ) -> List[str]:
        migrate = [c for c in new_columns if c.get(X_SEEN_DATA_HINT)]
        add = [c for c in new_columns if not c.get(X_SEEN_DATA_HINT)]
        if add or not generate_alter:
            sql = super()._get_table_update_sql(table_name, add, generate_alter)
        else:
            sql = []
        if migrate:
            qualified_name = self.sql_client.make_qualified_table_name(table_name)
            table = self.prepare_load_table(table_name)
            for c in migrate:
                col_name = self.sql_client.escape_column_name(c["name"])
                col_type = self.type_mapper.to_destination_type(c, table)
                sql.append(
                    self._make_alter_table(qualified_name)
                    + f"ALTER COLUMN {col_name} SET DATA TYPE {col_type}"
                )
        return self._add_cluster_sql(sql, table_name, generate_alter)

    def _from_db_type(
        self, bq_t: str, precision: Optional[int], scale: Optional[int]
    ) -> TColumnType:
        return self.type_mapper.from_destination_type(bq_t, precision, scale)

    def should_truncate_table_before_load_on_staging_destination(self, table_name: str) -> bool:
        return self.config.truncate_tables_on_staging_destination_before_load
