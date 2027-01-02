import re
import sys
from typing import Any, Dict, Sequence, Type, Union, TYPE_CHECKING, Optional, cast

import sqlglot.expressions as sge

from dlt.common import logger
from dlt.common.arithmetics import DEFAULT_NUMERIC_PRECISION, DEFAULT_NUMERIC_SCALE
from dlt.common.data_writers.escape import (
    escape_clickhouse_identifier,
    escape_clickhouse_literal,
    format_clickhouse_datetime_literal,
)
from dlt.common.destination import Destination, DestinationCapabilitiesContext

from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.exceptions import TerminalValueError
from dlt.common.libs.sqlglot import TSqlGlotExpr
from dlt.common.schema.typing import TColumnSchema, TColumnType
from dlt.destinations.type_mapping import TypeMapperImpl
from dlt.destinations.impl.clickhouse.configuration import (
    ClickHouseClientConfiguration,
    ClickHouseCredentials,
)
from dlt.destinations.impl.clickhouse.typing import TDatasetMode


if TYPE_CHECKING:
    from dlt.common.libs.ibis import BaseBackend
    from dlt.common.schema import Schema
    from dlt.destinations.impl.clickhouse.clickhouse import ClickHouseClient
    from clickhouse_driver.dbapi import Connection  # type: ignore[import-untyped]
else:
    Connection = Any


class ClickHouseTypeMapper(TypeMapperImpl):
    sct_to_unbound_dbt = {
        "json": "String",
        "text": "String",
        "double": "Float64",
        "bool": "Boolean",
        "date": "Date",
        "timestamp": "DateTime64(6,'UTC')",
        "time": "String",
        "bigint": "Int64",
        "binary": "String",
        "wei": "Decimal",
    }

    sct_to_dbt = {
        "decimal": "Decimal(%i,%i)",
        "wei": "Decimal(%i,%i)",
        "timestamp": "DateTime64(%i,'UTC')",
    }

    dbt_to_sct = {
        "String": "text",
        "Float64": "double",
        "Float32": "double",
        "Bool": "bool",
        "Date": "date",
        "DateTime": "timestamp",
        "DateTime64": "timestamp",
        "Time": "timestamp",
        "Int8": "bigint",
        "Int16": "bigint",
        "Int32": "bigint",
        "Int64": "bigint",
        "UInt8": "bigint",
        "UInt16": "bigint",
        "UInt32": "bigint",
        "Object('json')": "json",
        "Decimal": "decimal",
    }

    def from_destination_type(
        self, db_type: str, precision: Optional[int] = None, scale: Optional[int] = None
    ) -> TColumnType:
        # Remove "Nullable" wrapper.
        db_type = re.sub(r"^Nullable\((?P<type>.+)\)$", r"\g<type>", db_type)

        # Handle DateTime types with and without timezone
        if db_type == "DateTime":
            # Legacy DateTime type without timezone and without precision
            return cast(TColumnType, dict(data_type="timestamp", timezone=False))

        if db_type == "DateTime('UTC')":
            # Legacy DateTime type with UTC timezone
            return cast(TColumnType, dict(data_type="timestamp", timezone=True))

        # Handle DateTime64 types with various formats
        if datetime_match := re.match(
            r"DateTime64(?:\((?P<precision>\d+)(?:,?\s*'(?P<timezone>[^']+)')?\))?",
            db_type,
        ):
            has_timezone = bool(datetime_match["timezone"])

            if datetime_match["precision"]:
                precision = int(datetime_match["precision"])

            column_type = cast(
                TColumnType,
                dict(
                    data_type="timestamp",
                    timezone=has_timezone,
                ),
            )

            if precision is not None:
                column_type["precision"] = precision

            return column_type

        # Extract precision and scale, parameters and remove from string.
        if decimal_match := re.match(
            r"Decimal\((?P<precision>\d+)\s*(?:,\s*(?P<scale>\d+))?\)", db_type
        ):
            precision_str, scale_str = decimal_match.groups()
            precision = int(precision_str)
            scale = int(scale_str) if scale_str else 0
            db_type = "Decimal"

        if db_type == "Decimal" and (precision, scale) == self.capabilities.wei_precision:
            return cast(TColumnType, dict(data_type="wei"))

        if db_type in ("UInt8", "UInt16", "UInt32"):
            # the values need more bits in a signed type
            precision = scale = None

        return super().from_destination_type(db_type, precision, scale)

    def to_db_datetime_type(
        self,
        column: TColumnSchema,
        table: PreparedTableSchema = None,
    ) -> str:
        """Map timestamp type to appropriate ClickHouse datetime type with or without timezone."""
        column_name = column["name"]
        table_name = table.get("name")
        timezone = column.get("timezone", True)
        precision = column.get(
            "precision", self.capabilities.timestamp_precision
        )  # Default precision is 6 for microseconds

        if precision and precision > self.capabilities.max_timestamp_precision:
            logger.warn(
                f"ClickHouse only supports microsecond precision (6) for column '{column_name}' in"
                f" table '{table_name}'. Will use precision 6."
            )
            precision = self.capabilities.max_timestamp_precision

        if timezone:
            return f"DateTime64({precision},'UTC')"
        else:
            return f"DateTime64({precision})"

    def to_db_integer_type(self, column: TColumnSchema, table: PreparedTableSchema = None) -> str:
        """Map integer precision to the appropriate ClickHouse integer type."""
        precision = column.get("precision")
        if precision is None:
            return "Int64"
        if precision <= 8:
            return "Int8"
        if precision <= 16:
            return "Int16"
        if precision <= 32:
            return "Int32"
        if precision <= 64:
            return "Int64"
        raise TerminalValueError(
            f"bigint with `{precision=:}` can't be mapped to ClickHouse integer type"
        )


def _clickhouse_null_safe_aggregate(agg: sge.AggFunc) -> TSqlGlotExpr:
    """Rewrite `MAX`/`MIN` to the `*OrNull` combinator.

    ClickHouse aggregates over an empty set return the column type's default
    sentinel (epoch for non-`Nullable(DateTime)`, `0` for non-`Nullable`
    integers), not `NULL`. The `*OrNull` combinator widens the result to
    `Nullable(T)` so the empty case yields `NULL`, matching standard SQL.
    """
    if isinstance(agg, sge.Max):
        return sge.func("maxOrNull", agg.this)
    if isinstance(agg, sge.Min):
        return sge.func("minOrNull", agg.this)
    return agg


class clickhouse(Destination[ClickHouseClientConfiguration, "ClickHouseClient"]):
    spec = ClickHouseClientConfiguration

    def _raw_capabilities(self) -> DestinationCapabilitiesContext:
        caps = DestinationCapabilitiesContext()
        caps.supports_session_timezone = True
        caps.preferred_loader_file_format = "jsonl"
        caps.supported_loader_file_formats = ["parquet", "jsonl", "model"]
        caps.preferred_staging_file_format = "jsonl"
        caps.supported_staging_file_formats = ["parquet", "jsonl"]
        caps.type_mapper = ClickHouseTypeMapper

        caps.format_datetime_literal = format_clickhouse_datetime_literal
        caps.escape_identifier = escape_clickhouse_identifier
        caps.escape_literal = escape_clickhouse_literal
        caps.null_safe_aggregate = _clickhouse_null_safe_aggregate
        # docs are very unclear https://clickhouse.com/docs/en/sql-reference/syntax
        # taking into account other sources: identifiers are case sensitive
        caps.has_case_sensitive_identifiers = True
        # and store as is in the information schema
        caps.casefold_identifier = str

        # https://stackoverflow.com/questions/68358686/what-is-the-maximum-length-of-a-column-in-clickhouse-can-it-be-modified
        caps.max_identifier_length = 255
        caps.max_column_identifier_length = 255

        # ClickHouse has no max `String` type length.
        caps.max_text_data_type_length = sys.maxsize

        caps.schema_supports_numeric_precision = True
        # Use 'Decimal128' with these defaults.
        # https://clickhouse.com/docs/en/sql-reference/data-types/decimal
        caps.decimal_precision = (DEFAULT_NUMERIC_PRECISION, DEFAULT_NUMERIC_SCALE)
        # Use 'Decimal256' with these defaults.
        caps.wei_precision = (76, 0)
        caps.timestamp_precision = 6

        # https://clickhouse.com/docs/en/operations/settings/settings#max_query_size
        caps.is_max_query_length_in_bytes = True
        caps.max_query_length = 262144

        # ClickHouse has limited support for transactional semantics, especially for `ReplicatedMergeTree`,
        # the default ClickHouse Cloud engine. It does, however, provide atomicity for individual DDL operations like `ALTER TABLE`.
        # https://clickhouse-driver.readthedocs.io/en/latest/dbapi.html#clickhouse_driver.dbapi.connection.Connection.commit
        # https://clickhouse.com/docs/en/guides/developer/transactional#transactions-commit-and-rollback
        caps.supports_transactions = False
        caps.supports_ddl_transactions = False

        caps.supports_truncate_command = True

        caps.supported_merge_strategies = ["delete-insert", "scd2"]
        caps.supported_replace_strategies = [
            "truncate-and-insert",
            "insert-from-staging",
            "staging-optimized",
        ]
        caps.enforces_nulls_on_alter = False

        caps.sqlglot_dialect = "clickhouse"
        # Nullable(DateTime) cast rejects offset-suffixed string literals
        caps.supports_tz_aware_datetime_in_cast = False

        return caps

    @property
    def client_class(self) -> Type["ClickHouseClient"]:
        from dlt.destinations.impl.clickhouse.clickhouse import ClickHouseClient

        return ClickHouseClient

    def create_ibis_backend(
        self, client: "ClickHouseClient", read_only: bool = False, schemas: "Sequence[Schema]" = ()
    ) -> "BaseBackend":
        """Create an ibis clickhouse backend for the client's dataset."""
        from dlt.helpers.ibis import ibis

        credentials = client.config.credentials
        return ibis.clickhouse.connect(
            host=credentials.host,
            port=credentials.http_port,
            database=client.sql_client.catalog_name(quote=False),
            user=credentials.username,
            password=credentials.password,
            secure=bool(credentials.secure),
        )

    def __init__(
        self,
        credentials: Union[ClickHouseCredentials, str, Dict[str, Any], Type[Connection]] = None,
        destination_name: str = None,
        environment: str = None,
        select_sequential_consistency: int = None,
        query_settings: Dict[str, Any] = None,
        dataset_mode: TDatasetMode = None,
        database_engine: str = None,
        **kwargs: Any,
    ) -> None:
        """Configure the ClickHouse destination to use in a pipeline.

        All arguments provided here supersede other configuration sources such as environment
        variables and dlt config files.

        Args:
            credentials (Union[ClickHouseCredentials, str, Dict[str, Any], Type[Connection]], optional): Credentials to connect to the clickhouse database. Can be an instance of `ClickHouseCredentials` or
                a connection string in the format `clickhouse://user:password@host:port/database`
            destination_name (str, optional): Name of the destination, can be used in config section to differentiate between multiple of the same type
            environment (str, optional): Environment of the destination
            select_sequential_consistency (int, optional): Ensures read-after-write consistency on ClickHouse Cloud and clusters. Defaults to 1.
            query_settings (Dict[str, Any], optional): ClickHouse settings sent with every query.
            dataset_mode (TDatasetMode, optional): How a dataset is stored: `prefix` prefixes the names of its tables in the database of the credentials,
                `database` stores it as a database named like the dataset. Defaults to `prefix`.
            database_engine (str, optional): Engine of the databases that dlt creates in `database` mode, ie. `Shared`. Defaults to the engine of the server.
            **kwargs (Any): Additional arguments passed to the destination config
        """
        super().__init__(
            credentials=credentials,
            destination_name=destination_name,
            environment=environment,
            select_sequential_consistency=select_sequential_consistency,
            query_settings=query_settings,
            dataset_mode=dataset_mode,
            database_engine=database_engine,
            **kwargs,
        )


clickhouse.register()
