from typing import TYPE_CHECKING, Any, ClassVar, Dict, Optional, Sequence, Type, Union

from dlt.common.data_types.typing import TDataType
from dlt.common.destination import Destination, DestinationCapabilitiesContext
from dlt.common.destination.configuration import ParquetFormatConfiguration
from dlt.common.data_writers.escape import escape_databricks_identifier, escape_databricks_literal
from dlt.common.arithmetics import DEFAULT_NUMERIC_PRECISION, DEFAULT_NUMERIC_SCALE
from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.exceptions import TerminalValueError
from dlt.common.schema.typing import TColumnSchema, TColumnType, TTableSchema
from dlt.common.typing import TLoaderFileFormat

from dlt.destinations.type_mapping import TypeMapperImpl
from dlt.destinations.impl.databricks.configuration import (
    DEFAULT_DATABRICKS_INSERT_API,
    DatabricksClientConfiguration,
    DatabricksCredentials,
    DatabricksZerobusConfiguration,
)
from dlt.destinations.impl.databricks.databricks_adapter import INSERT_API_HINT
from dlt.destinations.impl.databricks.typing import TDatabricksInsertApi
from dlt.destinations.utils import parse_db_data_type_str_with_precision

if TYPE_CHECKING:
    from dlt.common.libs.ibis import BaseBackend
    from dlt.common.schema import Schema
    from dlt.destinations.impl.databricks.databricks import DatabricksClient


class DatabricksTypeMapper(TypeMapperImpl):
    UNSUPPORTED_TYPES: ClassVar[
        dict[tuple[TDatabricksInsertApi, TLoaderFileFormat], frozenset[TDataType]]
    ] = {
        (DEFAULT_DATABRICKS_INSERT_API, "parquet"): frozenset({"time"}),
        (DEFAULT_DATABRICKS_INSERT_API, "jsonl"): frozenset({"decimal", "wei", "binary", "date"}),
        (DEFAULT_DATABRICKS_INSERT_API, "model"): frozenset(),
        ("zerobus", "parquet"): frozenset({"decimal", "wei"}),
        ("zerobus", "jsonl"): frozenset({"decimal", "wei", "binary", "json"}),
        ("zerobus", "model"): frozenset(),
    }

    sct_to_unbound_dbt = {
        "json": "STRING",  # Json type stored as string
        "text": "STRING",
        "double": "DOUBLE",
        "bool": "BOOLEAN",
        "date": "DATE",
        "timestamp": "TIMESTAMP",  # TIMESTAMP for local timezone
        "bigint": "BIGINT",
        "binary": "BINARY",
        "decimal": "DECIMAL",  # DECIMAL(p,s) format
        "time": "STRING",
    }

    dbt_to_sct = {
        "STRING": "text",
        "DOUBLE": "double",
        "FLOAT": "double",
        "BOOLEAN": "bool",
        "DATE": "date",
        "TIMESTAMP": "timestamp",
        "TIMESTAMP_NTZ": "timestamp",
        "BIGINT": "bigint",
        "INT": "bigint",
        "SMALLINT": "bigint",
        "TINYINT": "bigint",
        "BINARY": "binary",
        "DECIMAL": "decimal",
    }

    sct_to_dbt = {
        "decimal": "DECIMAL(%i,%i)",
        "wei": "DECIMAL(%i,%i)",
    }

    def ensure_supported_type(
        self,
        column: TColumnSchema,
        table: PreparedTableSchema,
        loader_file_format: TLoaderFileFormat,
    ) -> None:
        insert_api = table[INSERT_API_HINT]  # type: ignore[typeddict-item]
        unsupported_types = self.UNSUPPORTED_TYPES[(insert_api, loader_file_format)]

        if insert_api == "copy_into":
            if loader_file_format == "jsonl":
                if column["data_type"] == "timestamp" and column.get("timezone") is False:
                    raise TerminalValueError(
                        "Cannot load naive timestamps from json, use parquet", column["data_type"]
                    )
            elif loader_file_format == "parquet":
                if column["data_type"] == "time":
                    raise TerminalValueError(
                        "Spark can't read Time from parquet. Convert your time column to string"
                        " or change file format.",
                        column["data_type"],
                    )

        if column["data_type"] in unsupported_types:
            raise TerminalValueError(
                f"The `{insert_api}` insert API does not support data type"
                f" `{column['data_type']}` with loader file format `{loader_file_format}`.",
                column["data_type"],
            )

    def to_db_integer_type(self, column: TColumnSchema, table: PreparedTableSchema = None) -> str:
        precision = column.get("precision")
        if precision is None:
            return "BIGINT"
        if precision <= 8:
            return "TINYINT"
        if precision <= 16:
            return "SMALLINT"
        if precision <= 32:
            return "INT"
        if precision <= 64:
            return "BIGINT"
        raise TerminalValueError(
            f"bigint with `{precision=:}` can't be mapped to Databricks integer type"
        )

    def to_db_datetime_type(
        self,
        column: TColumnSchema,
        table: PreparedTableSchema = None,
    ) -> str:
        return "TIMESTAMP" if column.get("timezone", True) else "TIMESTAMP_NTZ"

    def from_destination_type(
        self, db_type: str, precision: Optional[int] = None, scale: Optional[int] = None
    ) -> TColumnType:
        # precision and scale arguments here are meaningless as they're not included separately in information schema
        # We use full_data_type from databricks, e.g. "bigint", "decimal(10,2)" or "varchar(50)"
        db_type, precision, scale = parse_db_data_type_str_with_precision(db_type.upper())
        if db_type == "DECIMAL":
            if (precision, scale) == self.wei_precision():
                return dict(data_type="wei", precision=precision, scale=scale)
        else:
            precision = scale = None
        if db_type == "TIMESTAMP_NTZ":
            return dict(data_type="timestamp", timezone=False)
        return super().from_destination_type(db_type, precision, scale)


class databricks(Destination[DatabricksClientConfiguration, "DatabricksClient"]):
    spec = DatabricksClientConfiguration

    def _raw_capabilities(self) -> DestinationCapabilitiesContext:
        caps = DestinationCapabilitiesContext()
        caps.supports_session_timezone = True
        caps.preferred_loader_file_format = "parquet"
        caps.supported_loader_file_formats = ["jsonl", "parquet", "model"]
        caps.preferred_staging_file_format = "parquet"
        caps.supported_staging_file_formats = ["jsonl", "parquet"]
        caps.supported_table_formats = ["delta", "iceberg"]
        caps.type_mapper = DatabricksTypeMapper
        caps.escape_identifier = escape_databricks_identifier
        # databricks identifiers are case insensitive and stored in lower case
        # https://docs.databricks.com/en/sql/language-manual/sql-ref-identifiers.html
        caps.escape_literal = escape_databricks_literal
        caps.casefold_identifier = str.lower
        caps.has_case_sensitive_identifiers = False
        caps.decimal_precision = (DEFAULT_NUMERIC_PRECISION, DEFAULT_NUMERIC_SCALE)
        caps.wei_precision = (DEFAULT_NUMERIC_PRECISION, 0)
        caps.supports_timestamp_precision_configuration = False
        caps.supports_binary_precision_configuration = False
        caps.max_identifier_length = 255
        caps.max_column_identifier_length = 255
        caps.max_query_length = 2 * 1024 * 1024
        caps.is_max_query_length_in_bytes = True
        caps.max_text_data_type_length = 16 * 1024 * 1024
        caps.is_max_text_data_type_length_in_bytes = True
        caps.supports_ddl_transactions = False
        caps.supports_transactions = False
        caps.supports_truncate_command = True
        caps.alter_add_multi_column = True
        caps.supports_multiple_statements = False
        caps.supports_clone_table = True
        caps.supported_merge_strategies = ["delete-insert", "upsert", "scd2", "insert-only", "cdc"]
        caps.supported_replace_strategies = [
            "truncate-and-insert",
            "insert-from-staging",
            "staging-optimized",
        ]
        caps.sqlglot_dialect = "databricks"
        # Databricks timestamps always have microsecond precision
        caps.parquet_format = ParquetFormatConfiguration(coerce_timestamps="us")

        return caps

    @property
    def client_class(self) -> Type["DatabricksClient"]:
        from dlt.destinations.impl.databricks.databricks import DatabricksClient

        return DatabricksClient

    def create_ibis_backend(
        self, client: "DatabricksClient", read_only: bool = False, schemas: "Sequence[Schema]" = ()
    ) -> "BaseBackend":
        """Create an ibis databricks backend for the client's dataset."""
        from dlt.helpers.ibis import ibis

        return ibis.databricks.connect(
            **client.config.credentials.to_connector_params(),
            schema=client.sql_client.dataset_name,
        )

    def __init__(
        self,
        credentials: Union[DatabricksCredentials, Dict[str, Any], str] = None,
        is_staging_external_location: bool = False,
        staging_credentials_name: str = None,
        destination_name: str = None,
        environment: str = None,
        staging_volume_name: str = None,
        create_indexes: bool = False,
        insert_api: TDatabricksInsertApi = DEFAULT_DATABRICKS_INSERT_API,
        zerobus: DatabricksZerobusConfiguration = None,
        **kwargs: Any,
    ) -> None:
        """Configure the Databricks destination to use in a pipeline.

        All arguments provided here supersede other configuration sources such as environment variables and dlt config files.

        Args:
            credentials (Union[DatabricksCredentials, Dict[str, Any], str], optional): Credentials to connect to the databricks database. Can be an instance of `DatabricksCredentials` or
                a connection string in the format `databricks://user:password@host:port/database`
            is_staging_external_location (bool, optional): If true, the temporary credentials are not propagated to the COPY command
            staging_credentials_name (str, optional): If set, credentials with given name will be used in copy command
            destination_name (str, optional): Name of the destination, can be used in config section to differentiate between multiple of the same type
            environment (str, optional): Environment of the destination
            staging_volume_name (str, optional): Fully qualified name of the Databricks managed volume for temporary storage, e.g., `catalog.database.volume`.
                When omitted, dlt creates or reuses `_dlt_staging_load_volume` in the destination catalog and dataset.
            create_indexes (bool, optional): Whether PRIMARY KEY or FOREIGN KEY constrains should be created
            insert_api (TDatabricksInsertApi, optional): Ingestion backend for `append` write
                disposition. Can be overridden per resource via `databricks_adapter`.
            zerobus (DatabricksZerobusConfiguration, optional): Zerobus configuration including Zerobus endpoint, credentials, batch size, and optional Arrow stream settings.
            **kwargs (Any): Additional arguments passed to the destination config
        """
        super().__init__(
            credentials=credentials,
            is_staging_external_location=is_staging_external_location,
            staging_credentials_name=staging_credentials_name,
            destination_name=destination_name,
            environment=environment,
            staging_volume_name=staging_volume_name,
            create_indexes=create_indexes,
            insert_api=insert_api,
            zerobus=zerobus,
            **kwargs,
        )


databricks.register()
