import warnings
from typing import Any, cast, Sequence

from dlt.common.exceptions import MissingDependencyException, ValueErrorWithKnownValues
from dlt.common.destination import TDestinationReferenceArg, Destination
from dlt.common.destination.client import JobClientBase
from dlt.common.schema import Schema
from dlt.common.libs.sqlglot import TSqlGlotDialect

try:
    import ibis  # noqa: I251
    import sqlglot
    import sqlglot.expressions as sge
    from ibis import BaseBackend, Expr, Table  # noqa: I251
    import ibis.backends.sql.compilers as sc
    from ibis.backends.sql.compilers.base import SQLGlotCompiler
except ImportError:
    raise MissingDependencyException("dlt ibis helpers", ["ibis-framework"])


# Map dlt data types to ibis data types
DATA_TYPE_MAP = {
    "text": "string",
    "double": "float64",
    "bool": "boolean",
    "timestamp": "timestamp",
    "bigint": "int64",
    "binary": "binary",
    "json": "string",  # Store JSON as string in ibis
    "decimal": "decimal",
    "wei": "int64",  # Wei is a large integer
    "date": "date",
    "time": "time",
}


def create_ibis_backend(
    destination: TDestinationReferenceArg,
    client: JobClientBase,
    read_only: bool = False,
    schemas: Sequence[Schema] = (),
) -> BaseBackend:
    """Create a given ibis backend for a destination client and dataset."""
    if not isinstance(destination, Destination):
        destination = Destination.from_reference(destination)
    return destination.create_ibis_backend(client, read_only=read_only, schemas=schemas)


# TODO: remove the duckdb 2 proxies once ibis ships duckdb 2 support (ibis-project/ibis#12206)
class _DuckDB2RelationProxy:
    """Maps the DuckDB 1.x Arrow fetch methods used by ibis onto a DuckDB 2 relation."""

    def __init__(self, rel: Any) -> None:
        self._rel = rel

    def fetch_arrow_table(self) -> Any:
        return self._rel.to_arrow_table()

    def fetch_record_batch(self, rows_per_batch: int = 1_000_000) -> Any:
        return self._rel.to_arrow_reader(batch_size=rows_per_batch)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._rel, name)


class _DuckDB2ConnectionProxy:
    """Maps the DuckDB 1.x Arrow fetch methods used by ibis onto a DuckDB 2 connection."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self._reader: Any = None

    def _close_reader(self) -> None:
        # an open reader blocks every next query, duckdb 1.x ended it silently instead
        if self._reader is not None:
            self._reader.close()
            self._reader = None

    def execute(self, *args: Any, **kwargs: Any) -> Any:
        self._close_reader()
        res = self._conn.execute(*args, **kwargs)
        return self if res is self._conn else _DuckDB2ConnectionProxy(res)

    def sql(self, *args: Any, **kwargs: Any) -> Any:
        self._close_reader()
        from dlt.destinations.impl.duckdb.sql_client import abort_unread_result

        # ibis leaves `execute()` results partly read (ie. `fetchone()`), which blocks relations
        abort_unread_result(self._conn)
        rel = self._conn.sql(*args, **kwargs)
        return _DuckDB2RelationProxy(rel) if rel is not None else None

    def fetch_arrow_table(self) -> Any:
        # ibis fetches results of `execute()`, duckdb warns that this copies the rows
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message="Arrow output on a DB-API result")
            return self._conn.to_arrow_table()

    def fetch_record_batch(self, rows_per_batch: int = 1_000_000) -> Any:
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message="Arrow output on a DB-API result")
            self._reader = self._conn.to_arrow_reader(batch_size=rows_per_batch)
        return self._reader

    # dunder methods are not routed through __getattr__
    def __enter__(self) -> "_DuckDB2ConnectionProxy":
        self._conn.__enter__()
        return self

    def __exit__(self, *args: Any) -> Any:
        return self._conn.__exit__(*args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


def duckdb_backend_from_connection(conn: Any) -> BaseBackend:
    """Create an ibis duckdb backend that takes ownership of `conn`. Supports DuckDB 1.x and 2.x."""
    if hasattr(conn, "fetch_arrow_table"):
        return ibis.duckdb.from_connection(conn)

    from ibis.backends.duckdb import Backend

    class _DuckDB2Backend(Backend):
        def to_pyarrow_batches(
            self,
            expr: Expr,
            /,
            *,
            params: Any = None,
            limit: Any = None,
            chunk_size: int = 1_000_000,
            **kwargs: Any,
        ) -> Any:
            # DuckDB 2 buffers the entire DB-API result when converting it to Arrow.
            relation = self._to_duckdb_relation(expr, params=params, limit=limit)
            reader = relation.to_arrow_reader(batch_size=chunk_size)
            # Return the native reader so its schema matches the batches and close() releases
            # the result. The proxy also closes abandoned readers before the next query.
            cast(_DuckDB2ConnectionProxy, self.con)._reader = reader
            return reader

    return _DuckDB2Backend.from_connection(_DuckDB2ConnectionProxy(conn))


def create_unbound_ibis_table(schema: Schema, dataset_name: str, table_name: str) -> Table:
    """Create an unbound ibis table from a dlt schema. No additional identifiers normalization, quoting
    or escaping is performed.
    """
    table_schema = schema.tables[table_name]

    # Convert dlt table schema columns to ibis schema
    ibis_schema = {
        col_name: DATA_TYPE_MAP[col_info.get("data_type", "text")]
        for col_name, col_info in table_schema.get("columns", {}).items()
    }

    # create unbound ibis table and return in dlt wrapper
    unbound_table = ibis.table(schema=ibis_schema, name=table_name, database=dataset_name)

    return unbound_table


def _get_ibis_to_sqlglot_compiler(dialect: TSqlGlotDialect) -> SQLGlotCompiler:
    """Get the compiler for a given dialect."""
    if dialect == "athena":
        compiler = sc.AthenaCompiler()
    elif dialect == "bigquery":
        compiler = sc.BigQueryCompiler()
    elif dialect == "clickhouse":
        compiler = sc.ClickHouseCompiler()
    elif dialect == "databricks":
        compiler = sc.DatabricksCompiler()
    elif dialect == "druid":
        compiler = sc.DruidCompiler()
    elif dialect == "duckdb":
        compiler = sc.DuckDBCompiler()
    elif dialect == "fabric":
        compiler = sc.MSSQLCompiler()
    elif dialect == "mysql":
        compiler = sc.MySQLCompiler()
    elif dialect == "oracle":
        compiler = sc.OracleCompiler()
    elif dialect == "postgres":
        compiler = sc.PostgresCompiler()
    elif dialect == "presto":
        compiler = sc.TrinoCompiler()
    elif dialect == "redshift":
        compiler = sc.PostgresCompiler()
    elif dialect == "risingwave":
        compiler = sc.RisingWaveCompiler()
    elif dialect == "snowflake":
        compiler = sc.SnowflakeCompiler()
    # NOTE I'm unsure if both `spark` and `spark2` are supported by the same compiler
    elif dialect == "spark":
        compiler = sc.PySparkCompiler()
    elif dialect == "spark2":
        compiler = sc.PySparkCompiler()
    elif dialect == "sqlite":
        compiler = sc.SQLiteCompiler()
    elif dialect == "trino":
        compiler = sc.TrinoCompiler()
    elif dialect == "tsql":
        compiler = sc.MSSQLCompiler()
    else:
        compiler = sc.DuckDBCompiler()

    return compiler


def compile_ibis_to_sqlglot(ibis_expr: Expr, dialect: TSqlGlotDialect) -> sge.Query:
    """Compile an ibis expression to a sqlglot query."""
    compiler = _get_ibis_to_sqlglot_compiler(dialect)
    return cast(sge.Query, compiler.to_sqlglot(ibis_expr))
