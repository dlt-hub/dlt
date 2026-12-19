from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.destinations.impl.postgres.factory import postgres
    from dlt.destinations.impl.snowflake.factory import snowflake
    from dlt.destinations.impl.filesystem.factory import filesystem
    from dlt.destinations.impl.duckdb.factory import duckdb
    from dlt.destinations.impl.ducklake.factory import ducklake
    from dlt.destinations.impl.dummy.factory import dummy
    from dlt.destinations.impl.mssql.factory import mssql
    from dlt.destinations.impl.fabric.factory import fabric
    from dlt.destinations.impl.bigquery.factory import bigquery
    from dlt.destinations.impl.athena.factory import athena
    from dlt.destinations.impl.redshift.factory import redshift
    from dlt.destinations.impl.qdrant.factory import qdrant
    from dlt.destinations.impl.lancedb.factory import lancedb
    from dlt.destinations.impl.lance.factory import lance
    from dlt.destinations.impl.motherduck.factory import motherduck
    from dlt.destinations.impl.weaviate.factory import weaviate
    from dlt.destinations.impl.destination.factory import destination
    from dlt.destinations.impl.synapse.factory import synapse
    from dlt.destinations.impl.databricks.factory import databricks
    from dlt.destinations.impl.dremio.factory import dremio
    from dlt.destinations.impl.clickhouse.factory import clickhouse
    from dlt.destinations.impl.sqlalchemy.factory import sqlalchemy

_LAZY_NAMES: TLazyNames = {
    "postgres": ("dlt.destinations.impl.postgres.factory", "postgres"),
    "snowflake": ("dlt.destinations.impl.snowflake.factory", "snowflake"),
    "filesystem": ("dlt.destinations.impl.filesystem.factory", "filesystem"),
    "duckdb": ("dlt.destinations.impl.duckdb.factory", "duckdb"),
    "ducklake": ("dlt.destinations.impl.ducklake.factory", "ducklake"),
    "dummy": ("dlt.destinations.impl.dummy.factory", "dummy"),
    "mssql": ("dlt.destinations.impl.mssql.factory", "mssql"),
    "fabric": ("dlt.destinations.impl.fabric.factory", "fabric"),
    "bigquery": ("dlt.destinations.impl.bigquery.factory", "bigquery"),
    "athena": ("dlt.destinations.impl.athena.factory", "athena"),
    "redshift": ("dlt.destinations.impl.redshift.factory", "redshift"),
    "qdrant": ("dlt.destinations.impl.qdrant.factory", "qdrant"),
    "lancedb": ("dlt.destinations.impl.lancedb.factory", "lancedb"),
    "lance": ("dlt.destinations.impl.lance.factory", "lance"),
    "motherduck": ("dlt.destinations.impl.motherduck.factory", "motherduck"),
    "weaviate": ("dlt.destinations.impl.weaviate.factory", "weaviate"),
    "destination": ("dlt.destinations.impl.destination.factory", "destination"),
    "synapse": ("dlt.destinations.impl.synapse.factory", "synapse"),
    "databricks": ("dlt.destinations.impl.databricks.factory", "databricks"),
    "dremio": ("dlt.destinations.impl.dremio.factory", "dremio"),
    "clickhouse": ("dlt.destinations.impl.clickhouse.factory", "clickhouse"),
    "sqlalchemy": ("dlt.destinations.impl.sqlalchemy.factory", "sqlalchemy"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


__all__ = [
    "postgres",
    "snowflake",
    "filesystem",
    "duckdb",
    "ducklake",
    "dummy",
    "mssql",
    "fabric",
    "bigquery",
    "athena",
    "redshift",
    "qdrant",
    "lancedb",
    "lance",
    "motherduck",
    "weaviate",
    "synapse",
    "databricks",
    "dremio",
    "clickhouse",
    "destination",
    "sqlalchemy",
]
