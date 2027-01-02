from typing import Dict, Iterable, Optional

from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.schema import TColumnHint, Schema
from dlt.common.destination.client import (
    PreparedTableSchema,
    RunnableLoadJob,
    HasFollowupJobs,
    LoadJob,
)
from dlt.common.schema.typing import TColumnType
from dlt.common.schema.utils import is_complete_column
from dlt.common.storages.load_storage import ParsedLoadJobFileName

from dlt.destinations.insert_job_client import InsertValuesJobClient

from dlt.destinations.impl.duckdb.sql_client import DuckDbSqlClient
from dlt.destinations.impl.duckdb.configuration import DuckDbClientConfiguration


HINT_TO_POSTGRES_ATTR: Dict[TColumnHint, str] = {"unique": "UNIQUE"}


class DuckDbCopyJob(RunnableLoadJob, HasFollowupJobs):
    def __init__(self, file_path: str) -> None:
        super().__init__(file_path)
        self._job_client: "DuckDbClient" = None

    def run(self) -> None:
        self._sql_client = self._job_client.sql_client

        qualified_table_name = self._sql_client.make_qualified_table_name(self.load_table_name)
        parsed_file = ParsedLoadJobFileName.parse(self._file_path)
        select_clause = "*"
        if parsed_file.file_format == "parquet":
            source_format = "read_parquet"
            options = ", union_by_name=true"
        elif parsed_file.file_format in ["jsonl", "typed-jsonl"]:
            # NOTE: loading JSON does not work in practice on duckdb: the missing keys fail the load instead of being interpreted as NULL
            source_format = "read_json"  # newline delimited, compression auto
            options = ""
            if parsed_file.file_format == "jsonl" and self._load_table:
                table_columns = self._load_table["columns"]
                if any(col.get("data_type") == "binary" for col in table_columns.values()):
                    # JsonlWriter encodes bytes as base64 strings; declare explicit columns so
                    # read_json returns VARCHAR (and NULL for columns absent from this file) and
                    # decode binary columns with from_base64()
                    type_mapper = self._job_client.type_mapper
                    column_types = []
                    select_columns = []
                    for col_name, col in table_columns.items():
                        if not is_complete_column(col):
                            continue
                        escaped_col = self._sql_client.escape_column_name(col_name)
                        escaped_key = "'" + col_name.replace("'", "''") + "'"
                        if col.get("data_type") == "binary":
                            db_type = "VARCHAR"
                            select_columns.append(f"from_base64({escaped_col}) AS {escaped_col}")
                        else:
                            db_type = type_mapper.to_destination_type(col, self._load_table)
                            select_columns.append(escaped_col)
                        column_types.append(f"{escaped_key}: '{db_type}'")
                    options = f", columns = {{{', '.join(column_types)}}}"
                    select_clause = ", ".join(select_columns)
        else:
            raise ValueError(self._file_path)

        escaped_file_path = self._file_path.replace("'", "''")
        self._sql_client.execute_sql(
            f"INSERT INTO {qualified_table_name} BY NAME SELECT {select_clause} FROM"
            f" {source_format}('{escaped_file_path}' {options})"
        )


class DuckDbClient(InsertValuesJobClient):
    def __init__(
        self,
        schema: Schema,
        config: DuckDbClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        dataset_name, staging_dataset_name = InsertValuesJobClient.create_dataset_names(
            schema, config
        )
        sql_client = DuckDbSqlClient(
            dataset_name,
            staging_dataset_name,
            config.credentials,
            capabilities,
        )
        super().__init__(schema, config, sql_client)
        self.config: DuckDbClientConfiguration = config
        self.sql_client: DuckDbSqlClient = sql_client  # type: ignore
        self.active_hints = HINT_TO_POSTGRES_ATTR if self.config.create_indexes else {}
        self.type_mapper = self.capabilities.get_type_mapper()

    def create_load_job(
        self, table: PreparedTableSchema, file_path: str, load_id: str, restore: bool = False
    ) -> LoadJob:
        job = super().create_load_job(table, file_path, load_id, restore)
        if not job:
            job = DuckDbCopyJob(file_path)
        return job

    def initialize_storage(self, truncate_tables: Iterable[str] = None) -> None:
        self.sql_client.warn_if_catalog_equals_dataset_name()
        super().initialize_storage(truncate_tables)

    def _from_db_type(
        self, pq_t: str, precision: Optional[int], scale: Optional[int]
    ) -> TColumnType:
        return self.type_mapper.from_destination_type(pq_t, precision, scale)

    # def _make_add_column_sql(
    #     self, new_columns: Sequence[TColumnSchema], table: PreparedTableSchema = None
    # ) -> List[str]:
    #     # skip nullability on duckdb
    #     new_columns = list(new_columns)
    #     for idx, c in enumerate(new_columns):
    #         if not has_default_column_prop_value("nullable", c.get("nullable")):
    #             logger.warning(
    #                 f"Adding new NOT NULL column '{c['name']}' to existing table '{table['name']}'"
    #                 " on duckdb. NOT NULL will be ignored."
    #             )
    #             # make copy so original new column is not changed
    #             new_columns[idx] = copy(c)
    #             new_columns[idx]["nullable"] = True

    #     return [f"ADD COLUMN {self._get_column_def_sql(c, table)}" for c in new_columns]
