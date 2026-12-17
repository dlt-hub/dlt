import warnings
from typing import Optional, cast

import pytest

# this try/except should trigger for python <3.10 because ibis is not supported
try:
    import ibis
except ImportError:
    pytest.skip(allow_module_level=True)

import ibis
import ibis.expr.types as ir
import duckdb
import pandas as pd
from packaging.version import Version

import dlt
from dlt.common.libs.ibis import _DltBackend, _to_ibis_schema
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.schema.typing import TColumnSchema
from dlt.helpers.ibis import duckdb_backend_from_connection

from tests.load.read_dataset_fixtures import preserve_module_environ_per_destination_config
from tests.load.test_read_interfaces import populated_pipeline
from tests.load.utils import DestinationTestConfiguration, destinations_configs
from tests.utils import (
    auto_module_test_run_context,
    auto_module_test_storage,
)


# NOTE: this fixture is consumed by `populated_pipeline`, and overrides the `destination_config`
# fixture from `test_read_interfaces.py` to limit to `duckdb` destination for this module
@pytest.fixture(
    scope="module",
    params=destinations_configs(
        default_sql_configs=True,
        subset=["duckdb"],
        file_format=None,
    ),
    ids=lambda x: x.name,
)
def destination_config(request: pytest.FixtureRequest) -> DestinationTestConfiguration:
    return cast(DestinationTestConfiguration, request.param)


def test_instantiate_backend():
    _DltBackend()


def test_connect_to_backend(populated_pipeline: dlt.Pipeline):
    backend = _DltBackend.from_dataset(populated_pipeline.dataset())
    assert isinstance(backend, _DltBackend)


def test_list_tables(populated_pipeline: dlt.Pipeline):
    backend = _DltBackend.from_dataset(populated_pipeline.dataset())
    expected_table_names = [
        "_dlt_version",
        "_dlt_loads",
        "items",
        "double_items",
        "orderable_in_chain",
        "daily_items",
        "_dlt_pipeline_state",
        "items__children",
    ]

    assert backend.list_tables() == expected_table_names


def test_get_schema(populated_pipeline: dlt.Pipeline):
    backend = _DltBackend.from_dataset(populated_pipeline.dataset())
    expected_schema = ibis.Schema(
        {
            "id": ibis.dtype("int64", nullable=True),
            "decimal": ibis.dtype("decimal", nullable=True),
            "other_decimal": ibis.dtype("decimal", nullable=True),
            "created_at": ibis.dtype("timestamp('UTC')", nullable=True),
            "_dlt_load_id": ibis.dtype("string", nullable=False),
            "_dlt_id": ibis.dtype("string", nullable=False),
        }
    )

    ibis_schema = backend.get_schema("items")

    assert expected_schema.equals(ibis_schema)


def test_get_bound_table(populated_pipeline: dlt.Pipeline):
    backend = _DltBackend.from_dataset(populated_pipeline.dataset())
    expected_schema = ibis.Schema(
        {
            "id": ibis.dtype("int64", nullable=True),
            "decimal": ibis.dtype("decimal", nullable=True),
            "other_decimal": ibis.dtype("decimal", nullable=True),
            "created_at": ibis.dtype("timestamp('UTC')", nullable=True),
            "_dlt_load_id": ibis.dtype("string", nullable=False),
            "_dlt_id": ibis.dtype("string", nullable=False),
        }
    )

    table = backend.table("items")

    assert isinstance(table, ir.Table)
    assert table.schema().equals(expected_schema)


def test_execute_expression(populated_pipeline: dlt.Pipeline):
    backend = _DltBackend.from_dataset(populated_pipeline.dataset())
    expected_schema = ibis.Schema(
        {
            "_dlt_id": ibis.dtype("string", nullable=False),
            "id": ibis.dtype("int64", nullable=True),
        }
    )

    table = backend.table("items")
    expr = table.select("_dlt_id", "id")
    table2 = backend.execute(expr)

    assert isinstance(table2, pd.DataFrame)
    assert expr.schema().equals(expected_schema)
    assert set(table2.columns) == set(expected_schema.names)


def test_user_workflow(populated_pipeline: dlt.Pipeline):
    expected_columns = ["_dlt_id", "id"]

    dataset = populated_pipeline.dataset()
    # close conn to data source to release duckdb database file
    con = dataset.ibis()
    try:
        table = con.table("items")
        result = table.select("_dlt_id", "id").execute()

        assert isinstance(result, pd.DataFrame)
        assert set(result.columns) == set(expected_columns)
    finally:
        con.disconnect()


def test_table_to_pandas(populated_pipeline: dlt.Pipeline):
    expected_columns = ["id", "decimal", "other_decimal", "created_at", "_dlt_load_id", "_dlt_id"]

    dataset = populated_pipeline.dataset()
    con = dataset.ibis()
    try:
        result = con.table("items").to_pandas()

        assert isinstance(result, pd.DataFrame)
        assert set(result.columns) == set(expected_columns)
    finally:
        con.disconnect()


def test_table_to_pyarrow(populated_pipeline: dlt.Pipeline):
    expected_columns = ["id", "decimal", "other_decimal", "created_at", "_dlt_load_id", "_dlt_id"]

    dataset = populated_pipeline.dataset()
    con = dataset.ibis()
    try:
        result = con.table("items").to_pyarrow()

        assert isinstance(result, pa.Table)
        assert set(result.column_names) == set(expected_columns)
    finally:
        con.disconnect()


def test_backend_to_pyarrow_keeps_tz_aware_timestamps(populated_pipeline: dlt.Pipeline) -> None:
    dataset = populated_pipeline.dataset()
    backend = _DltBackend.from_dataset(dataset)
    table = backend.table("items").select("id", "created_at").order_by("id")

    result = backend.to_pyarrow(table)

    assert result.schema.field("created_at").type == pa.timestamp("us", tz="UTC")
    expected = dataset.table("items").select("created_at").order_by("id").arrow()
    assert result["created_at"].to_pylist() == expected["created_at"].to_pylist()


@pytest.mark.parametrize(
    "timezone,expected_dtype",
    [(None, "timestamp('UTC')"), (True, "timestamp('UTC')"), (False, "timestamp")],
    ids=["default", "tz-aware", "naive"],
)
def test_ibis_schema_timestamp_timezone(timezone: Optional[bool], expected_dtype: str) -> None:
    column: TColumnSchema = {"name": "ts", "data_type": "timestamp", "nullable": True}
    if timezone is not None:
        column["timezone"] = timezone

    ibis_schema = _to_ibis_schema({"name": "t", "columns": {"ts": column}})

    assert ibis_schema["ts"] == ibis.dtype(expected_dtype)


def test_raw_sql(populated_pipeline: dlt.Pipeline) -> None:
    backend = _DltBackend.from_dataset(populated_pipeline.dataset())
    cursor = backend.raw_sql("SELECT id FROM items ORDER BY id")
    rows = cursor.fetchall()
    assert len(rows) > 0
    assert [row[0] for row in rows] == sorted(row[0] for row in rows)


def test_to_pyarrow_batches(populated_pipeline: dlt.Pipeline) -> None:
    backend = _DltBackend.from_dataset(populated_pipeline.dataset())
    table = backend.table("items")
    with warnings.catch_warnings():
        warnings.filterwarnings("error", message="Arrow output on a DB-API result")
        batches = list(backend.to_pyarrow_batches(table, chunk_size=2))
    assert len(batches) > 1
    assert batches[0].schema.names == list(table.columns)
    total = sum(batch.num_rows for batch in batches)
    assert total == backend.to_pyarrow(table).num_rows > 0


@pytest.mark.skipif(Version(duckdb.__version__) < Version("2.0.0"), reason="DuckDB 2 only")
def test_duckdb2_native_arrow_batches() -> None:
    evaluated = 0

    def count_row(value: int) -> int:
        nonlocal evaluated
        evaluated += 1
        return value

    with duckdb.connect(config={"threads": 1}) as conn:
        conn.create_function("count_row", count_row, side_effects=True)
        backend = duckdb_backend_from_connection(conn)
        table = backend.sql(
            "SELECT count_row(i) AS id, TIME '01:02:03' AS t, INTERVAL '1 month' AS span"
            " FROM range(1000000) AS rows(i)"
        )
        with table.to_pyarrow_batches(chunk_size=1000) as reader:
            batch = reader.read_next_batch()
            assert batch.num_rows == 1000
            assert reader.schema == batch.schema
            # Allow DuckDB to read ahead, but not to evaluate the entire result.
            assert 1000 <= evaluated < 1_000_000

        # Bypass the proxy to verify that closing the reader itself released the result.
        assert conn.sql("SELECT 1").fetchall() == [(1,)]
        reader = backend.to_pyarrow_batches(table, limit=10, chunk_size=3)
        assert reader.read_next_batch().num_rows == 3
        assert backend.raw_sql("SELECT 2").fetchall() == [(2,)]


@pytest.mark.skipif(Version(duckdb.__version__) < Version("2.0.0"), reason="DuckDB 2 only")
@pytest.mark.parametrize("arrow", [True, False])
def test_duckdb2_memtable_after_partial_read(arrow: bool) -> None:
    with duckdb.connect() as conn:
        backend = duckdb_backend_from_connection(conn)
        query = "SELECT * FROM range(10000)"
        if arrow:
            reader = backend.sql(query).to_pyarrow_batches(chunk_size=10)
            assert reader.read_next_batch().num_rows == 10
        else:
            assert backend.raw_sql(query).fetchone() == (0,)

        # Ibis registers the in-memory table before submitting the next SQL query.
        assert backend.to_pyarrow(ibis.memtable({"id": [1]})).to_pydict() == {"id": [1]}


def test_mutating_ops_not_supported(populated_pipeline: dlt.Pipeline) -> None:
    backend = _DltBackend.from_dataset(populated_pipeline.dataset())
    table = backend.table("items")
    with pytest.raises(NotImplementedError):
        backend.create_table("new_table", table)
    with pytest.raises(NotImplementedError):
        backend.create_view("new_view", table)
    with pytest.raises(NotImplementedError):
        backend.drop_table("items")
    with pytest.raises(NotImplementedError):
        backend.drop_view("items")


def test_duckdb_backend_from_connection() -> None:
    conn = duckdb.connect()
    conn.execute("CREATE TABLE items AS SELECT range AS id FROM range(10)")
    backend = duckdb_backend_from_connection(conn)

    with warnings.catch_warnings():
        # On DuckDB 1.x Ibis calls deprecated fetch methods directly.
        if Version(duckdb.__version__) >= Version("2.0.0"):
            warnings.simplefilter("error")
        assert backend.list_tables() == ["items"]
        table = backend.table("items")
        assert backend.to_pyarrow(table.filter(table.id > 4)).num_rows == 5
        batches = list(backend.to_pyarrow_batches(table, chunk_size=3))
        assert sum(batch.num_rows for batch in batches) == 10
        assert backend.sql("SELECT id FROM items").count().execute() == 10
        assert backend.raw_sql("SELECT 1").fetchall() == [(1,)]
        # a partly read `execute()` result does not block the next relation
        assert backend.settings["threads"]
        assert backend.to_pyarrow(table).num_rows == 10
        # a partly read batch stream does not block the next queries
        reader = backend.to_pyarrow_batches(table, chunk_size=3)
        assert reader.read_next_batch().num_rows == 3
        assert backend.list_tables() == ["items"]
        assert backend.to_pyarrow(table).num_rows == 10

    # the backend connection supports context management
    with backend.con as con:
        assert con.execute("SELECT 2").fetchall() == [(2,)]
