from typing import TYPE_CHECKING, Any, Callable, Literal, Optional, Union

from typing_extensions import TypeAlias

from dlt.common.schema.typing import (
    _TTableSchemaBase,
    TWriteDisposition,
    TTableReferenceParam,
)

if TYPE_CHECKING:
    from dlt.common.destination.reference import Destination

AnyDestination_CO: TypeAlias = "Destination[Any, Any]"

TLoadJobState = Literal["ready", "running", "failed", "retry", "completed"]

# TODO: type Destination properly
TDestinationReferenceArg = Union[str, AnyDestination_CO, Callable[..., AnyDestination_CO], None]


TSqlGlotDialect = Literal[
    "athena",
    "bigquery",
    "clickhouse",
    "databricks",
    "doris",
    "drill",
    "dremio",
    "druid",
    "duckdb",
    "dune",
    "fabric",
    "hive",
    "materialize",
    "mysql",
    "oracle",
    "postgres",
    "presto",
    "prql",
    "redshift",
    "risingwave",
    "snowflake",
    "spark",
    "spark2",
    "sqlite",
    "starrocks",
    "tableau",
    "teradata",
    "trino",
    "tsql",
]


class PreparedTableSchema(_TTableSchemaBase, total=False):
    """Table schema with all hints prepared to be loaded"""

    write_disposition: TWriteDisposition
    references: Optional[TTableReferenceParam]
    _x_prepared: bool  # needed for the type checker
