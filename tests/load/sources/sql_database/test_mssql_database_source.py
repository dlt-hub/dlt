from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional

import pytest

import dlt
from dlt.common.destination.reference import TDestinationReferenceArg
from dlt.common.exceptions import MissingDependencyException
from dlt.common.libs.pyarrow import pyarrow as pa

from dlt.common.time import ensure_pendulum_datetime
from dlt.common.utils import uniq_id

from dlt.extract.exceptions import ResourceExtractionError
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources import DltResource

from tests.load.sources.sql_database.arrow_parity import (
    assert_same_batches,
    create_mssql_fuzz_table,
    read_arrow_batches,
)
from tests.load.sources.sql_database.utils import (
    assert_extracted_uuids_are_strings,
    assert_incremental_chunks,
)
from tests.pipeline.utils import (
    assert_load_info,
    assert_schema_on_data,
    assert_table_counts,
    load_tables_to_dicts,
)
from tests.utils import capture_dlt_logger

try:
    from dlt.sources.sql_database import (
        ReflectionLevel,
        TableBackend,
        sql_database,
        sql_table,
    )
    from dlt.sources.sql_database.helpers import remove_nullability_adapter
    from tests.load.sources.sql_database.mssql_source import DECIMALS_ROW, MSSQLSourceDB
    import sqlalchemy as sa
except MissingDependencyException:
    pytest.skip("Tests require sql alchemy", allow_module_level=True)


pytestmark = pytest.mark.mssql


PANDAS_MIXED_OFFSETS = "pandas backend yields a DATETIMEOFFSET column with mixed offsets as strings"
CONNECTORX_DATETIMEOFFSET = (
    "connectorx (0.4.5 to 0.4.7a1) returns DATETIMEOFFSET as the instant minus its offset"
)


def make_pipeline(destination_name: TDestinationReferenceArg) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="sql_database" + uniq_id(),
        destination=destination_name,
        dataset_name="test_sql_pipeline_" + uniq_id(),
        dev_mode=False,
    )


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_all_data_types(
    mssql_db: MSSQLSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
    request: pytest.FixtureRequest,
) -> None:
    if backend == "pandas" and reflection_level == "minimal":
        # without a reflected type nothing turns the strings back into timestamps
        request.applymarker(pytest.mark.xfail(strict=True, reason=PANDAS_MIXED_OFFSETS))
    source = sql_database(
        credentials=mssql_db.credentials,
        schema=mssql_db.schema,
        reflection_level=reflection_level,
        backend=backend,
    )

    pipeline = make_pipeline("duckdb")

    pipeline.extract(source, loader_file_format="parquet")
    pipeline.normalize()
    info = pipeline.load()
    assert_load_info(info)

    schema = pipeline.default_schema
    table = schema.tables["app_user"]

    # check tz-awareness
    assert table["columns"]["some_datetimeoffset"].get("timezone", True) is True
    # timezones are inferred from data or set explicitly, just not on sqlalchemy minimal
    ntz_flag = reflection_level == "minimal"
    assert table["columns"]["some_datetime2"].get("timezone", True) is ntz_flag
    assert table["columns"]["some_smalldatetime"].get("timezone", True) is ntz_flag

    assert_schema_on_data(
        table,
        load_tables_to_dicts(pipeline, "app_user")["app_user"],
        False,
        backend in ["sqlalchemy", "pyarrow"],
    )
    # check duckdb schema
    with pipeline.sql_client() as client:
        import duckdb

        duckdb_conn: duckdb.DuckDBPyConnection = client.native_connection
        columns = {r[0]: r[1] for r in duckdb_conn.sql("DESCRIBE app_user").fetchall()}
        assert columns["some_datetimeoffset"] == "TIMESTAMP WITH TIME ZONE"
        ntz_dt = "TIMESTAMP WITH TIME ZONE" if reflection_level == "minimal" else "TIMESTAMP"
        assert columns["some_datetime2"] == ntz_dt
        assert columns["some_smalldatetime"] == ntz_dt


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_sql_table_incremental_datetime_ntz(
    mssql_db: MSSQLSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
) -> None:
    if backend == "connectorx":
        pytest.importorskip("sqlalchemy", minversion="2.0")
    table = sql_table(
        credentials=mssql_db.credentials,
        table="app_user",
        schema=mssql_db.schema,
        backend=backend,
        reflection_level=reflection_level,
        incremental=dlt.sources.incremental(
            "some_smalldatetime",
            initial_value=ensure_pendulum_datetime("1999-01-01T00:00:00+00:00").naive(),
            row_order="asc",
            range_start="open",
        ),
        chunk_size=10,
    )

    pipeline = make_pipeline("duckdb")
    info = mssql_db.table_infos["app_user"]
    assert_incremental_chunks(
        pipeline,
        table,
        "some_smalldatetime",
        timezone=False,
        row_count=info["row_count"],
        cursor_values=[row["some_smalldatetime"] for row in info["rows"]],
    )


@pytest.mark.parametrize(
    "backend",
    [
        "sqlalchemy",
        "pyarrow",
        pytest.param(
            "pandas",
            marks=pytest.mark.xfail(
                strict=True,
                reason=PANDAS_MIXED_OFFSETS,
            ),
        ),
        pytest.param(
            "connectorx",
            marks=pytest.mark.xfail(
                strict=True,
                reason=CONNECTORX_DATETIMEOFFSET,
            ),
        ),
    ],
)
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_sql_table_incremental_datetime_tz(
    mssql_db: MSSQLSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
) -> None:
    if backend == "connectorx":
        pytest.importorskip("sqlalchemy", minversion="2.0")
    table = sql_table(
        credentials=mssql_db.credentials,
        table="app_user",
        schema=mssql_db.schema,
        backend=backend,
        reflection_level=reflection_level,
        incremental=dlt.sources.incremental(
            "some_datetimeoffset",
            initial_value=datetime(1999, 1, 1, tzinfo=timezone.utc),
            row_order="asc",
            range_start="open",
        ),
        chunk_size=10,
    )

    pipeline = make_pipeline("duckdb")
    info = mssql_db.table_infos["app_user"]
    assert_incremental_chunks(
        pipeline,
        table,
        "some_datetimeoffset",
        timezone=True,
        row_count=info["row_count"],
        cursor_values=[row["some_datetimeoffset"] for row in info["rows"]],
    )


@pytest.mark.no_load
@pytest.mark.parametrize("timestamp_precision", (6, 7))
def test_sql_table_high_datetime(
    mssql_db: MSSQLSourceDB,
    timestamp_precision: int,
) -> None:
    """Tests datetime that goes beyond arrow nanosecond timestamp"""

    # mock user with high created_at so it is out of range
    user_id = mssql_db.get_random_user_id()
    mssql_db.update_row({"some_datetime2": "2918-08-01 00:00:00.000"}, f"id = {user_id}")

    table = sql_table(
        credentials=mssql_db.credentials,
        table="app_user",
        schema=mssql_db.schema,
        backend="pyarrow",
        reflection_level="full_with_precision",
        incremental=dlt.sources.incremental(
            "some_datetime2", initial_value=ensure_pendulum_datetime("2918-08-01 00:00:00.000")
        ),
    )

    # if we set precision to 7, this will force arrow into nanoseconds and it will fail with overflow
    pipeline = make_pipeline(dlt.destinations.mssql(timestamp_precision=timestamp_precision))

    if timestamp_precision == 7:
        with pytest.raises(PipelineStepFailed):
            pipeline.extract(table)
    else:
        # this will pass
        pipeline.extract(table)
        # now load and check record
        pipeline = make_pipeline("duckdb")
        info = pipeline.run(table)
        assert_load_info(info)
        assert_table_counts(pipeline, {"app_user": 1}, "app_user")
        assert (
            load_tables_to_dicts(pipeline, "app_user")["app_user"][0]["some_datetime2"]
            == ensure_pendulum_datetime("2918-08-01 00:00:00.000").naive()
        )


@pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy", "pandas"])
def test_uniqueidentifier_data_type(
    mssql_db: MSSQLSourceDB,
    backend: TableBackend,
) -> None:
    """UNIQUEIDENTIFIER as merge key must not create duplicates due to casing mismatch.

    Reproduces the user case from #3299: initial load followed by incremental merge with
    both updates and inserts must not create duplicate rows.
    """
    import uuid

    pipeline = make_pipeline("duckdb")
    rc = mssql_db.table_infos["app_user"]["row_count"]

    # reuse sql_table resource for both loads
    table = sql_table(
        credentials=mssql_db.credentials,
        table="app_user",
        schema=mssql_db.schema,
        backend=backend,
        reflection_level="full",
        write_disposition="merge",
        primary_key="some_uniqueidentifier",
        incremental=dlt.sources.incremental(
            "updated_at",
            initial_value=ensure_pendulum_datetime("1999-01-01T00:00:00+00:00"),
        ),
    )

    # 1. initial full load with UUID as merge primary key
    info = pipeline.run(table, loader_file_format="parquet")
    assert_load_info(info)

    # schema must have data_type="text" for the UNIQUEIDENTIFIER column
    uid_col = pipeline.default_schema.tables["app_user"]["columns"]["some_uniqueidentifier"]
    assert uid_col["data_type"] == "text"

    rows_after_initial = load_tables_to_dicts(pipeline, "app_user")["app_user"]
    assert len(rows_after_initial) == rc
    for val in (row["some_uniqueidentifier"] for row in rows_after_initial):
        uuid.UUID(val)  # validates well-formed

    # 2. update 3 existing rows' updated_at AND insert 10 new rows, then merge
    # updated_at set far in the future so updated rows enter the incremental window
    future_ts = ensure_pendulum_datetime("2030-01-01T00:00:00+00:00")
    for i, row in enumerate(rows_after_initial[:3]):
        mssql_db.update_row(
            {"updated_at": future_ts.add(seconds=i)},
            f"id = {row['id']}",
        )
    mssql_db.generate_users(n=10)

    info = pipeline.run(table, loader_file_format="parquet")
    assert_load_info(info)

    rows_after_merge = load_tables_to_dicts(pipeline, "app_user")["app_user"]
    # merge must not create duplicates: rc initial + 10 new
    assert len(rows_after_merge) == rc + 10


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_uniqueidentifier_yields_str(
    mssql_db: MSSQLSourceDB,
    backend: TableBackend,
) -> None:
    """The resource must yield UNIQUEIDENTIFIER values as Python str, never uuid.UUID objects."""
    import uuid

    if backend == "connectorx":
        pytest.importorskip("sqlalchemy", minversion="2.0")

    table = sql_table(
        credentials=mssql_db.credentials,
        table="app_user",
        schema=mssql_db.schema,
        backend=backend,
        reflection_level="full",
    )

    all_uuids: List[str] = []
    for item in table:
        all_uuids.extend(assert_extracted_uuids_are_strings("some_uniqueidentifier", item))

    assert len(all_uuids) == mssql_db.table_infos["app_user"]["row_count"]
    for val in all_uuids:
        uuid.UUID(val)  # validates well-formed


@pytest.mark.parametrize(
    "backend,backend_kwargs",
    [
        ("pyarrow", {}),
        ("connectorx", {"return_type": "arrow"}),
        ("connectorx", {"return_type": "arrow_stream"}),
    ],
    ids=["pyarrow", "connectorx-arrow", "connectorx-arrow_stream"],
)
@pytest.mark.usefixtures("mssql_db_with_decimals")
def test_decimal_precision(
    mssql_db: MSSQLSourceDB,
    backend: TableBackend,
    backend_kwargs: Dict[str, Any],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Decimals and MONEY keep precision, connectorx warns on columns it rounds or reads as floats."""
    if backend == "connectorx":
        pytest.importorskip("sqlalchemy", minversion="2.0")

    table = sql_table(
        credentials=mssql_db.credentials,
        table="decimals",
        schema=mssql_db.schema,
        backend=backend,
        reflection_level="full",
        backend_kwargs=backend_kwargs,
    )
    pipeline = make_pipeline("duckdb")
    with capture_dlt_logger(caplog) as caplog:
        info = pipeline.run(table)
    assert_load_info(info)

    row = load_tables_to_dicts(pipeline, "decimals")["decimals"][0]
    # does not fit float64: connectorx<0.4.6 returned it as double
    assert row["amount"] == DECIMALS_ROW["amount"]
    assert row["big_amount"] == DECIMALS_ROW["big_amount"]
    balance = pipeline.default_schema.get_table("decimals")["columns"]["balance"]
    assert (balance["data_type"], balance["precision"], balance["scale"]) == ("decimal", 19, 4)

    warnings = [r.message for r in caplog.records if "lower precision" in r.message]
    if backend == "pyarrow":
        assert row["rate"] == DECIMALS_ROW["rate"]
        assert row["balance"] == DECIMALS_ROW["balance"]
        assert warnings == []
    else:
        # connectorx rounds to its fixed scale of 10 and reads MONEY as double
        assert row["rate"] == Decimal("1.1234567891")
        assert len(warnings) == 1
        assert "`rate`" in warnings[0]
        assert "`balance`" in warnings[0]
        assert "`amount`" not in warnings[0]
        assert "`big_amount`" not in warnings[0]


@pytest.mark.usefixtures("mssql_db_with_decimals")
def test_connectorx_decimal_out_of_range(mssql_db: MSSQLSourceDB) -> None:
    """connectorx fails on values above ~7.9e18 even if the column precision allows them."""
    pytest.importorskip("sqlalchemy", minversion="2.0")

    # fits DECIMAL(35,2)
    mssql_db.update_row(
        {"big_amount": Decimal("123456789012345678901.23")}, "id = 1", table="decimals"
    )

    table = sql_table(
        credentials=mssql_db.credentials,
        table="decimals",
        schema=mssql_db.schema,
        backend="connectorx",
        reflection_level="full",
    )
    pipeline = make_pipeline("duckdb")
    # the value cannot be rescaled to the fixed scale of 10 within 96 bits of rust_decimal
    with pytest.raises(PipelineStepFailed, match="decimal scale is not equal to expected scale"):
        pipeline.extract(table)


mssql_python_only = pytest.mark.parametrize("mssql_driver", ["mssqlpython"], indirect=True)


@mssql_python_only
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_mssql_python_native_arrow_matches_row_loader(
    mssql_db: MSSQLSourceDB, reflection_level: ReflectionLevel
) -> None:
    native, rows = (
        pa.concat_tables(
            read_arrow_batches(mssql_db, "app_user", native, reflection_level=reflection_level)
        )
        for native in (True, False)
    )

    if reflection_level != "minimal":
        assert native.schema == rows.schema
    assert native.num_rows == mssql_db.table_infos["app_user"]["row_count"]
    assert native.sort_by("id").to_pylist() == rows.sort_by("id").to_pylist()


@mssql_python_only
@pytest.mark.parametrize("tz", [None, "Europe/Warsaw"], ids=["no-tz", "tz-warsaw"])
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
@pytest.mark.parametrize("seed", [1, 2], ids=lambda seed: f"seed-{seed}")
def test_mssql_python_native_arrow_matches_rows_for_random_data(
    mssql_db: MSSQLSourceDB, reflection_level: ReflectionLevel, seed: int, tz: Optional[str]
) -> None:
    # the first chunk has only NULL values
    create_mssql_fuzz_table(mssql_db, "random_types", 400, seed, null_rows=150)

    options: Dict[str, Any] = dict(
        backend_kwargs={"tz": tz} if tz else None,
        reflection_level=reflection_level,
        chunk_size=150,
    )

    native = read_arrow_batches(mssql_db, "random_types", **options)
    regular = read_arrow_batches(mssql_db, "random_types", native=False, **options)

    assert sum(batch.num_rows for batch in native) == 400
    assert_same_batches(native, regular, same_types=reflection_level != "minimal")


@mssql_python_only
def test_mssql_python_native_arrow_minimal_keeps_driver_types(mssql_db: MSSQLSourceDB) -> None:
    with mssql_db.engine.begin() as conn:
        conn.execute(sa.text(f"""
            CREATE TABLE {mssql_db.schema}.driver_types (
                tiny tinyint, small smallint, number int, amount decimal(18, 2), price money,
                ratio real, clock time(7), zoned datetimeoffset, empty int
            )"""))
        conn.execute(
            sa.text(f"""
            INSERT INTO {mssql_db.schema}.driver_types VALUES
            (200, -5, 7, 1.50, 2.5, 1.5, '01:02:03.1234567', '2024-01-01 00:00:00 +02:00', NULL)""")
        )

    batch = read_arrow_batches(mssql_db, "driver_types", reflection_level="minimal")[0]

    assert {field.name: field.type for field in batch.schema} == {
        # tinyint is unsigned
        "tiny": pa.int16(),
        "small": pa.int16(),
        "number": pa.int32(),
        "amount": pa.decimal128(18, 2),
        "price": pa.decimal128(19, 4),
        "ratio": pa.float32(),
        "clock": pa.time64("us"),
        "zoned": pa.timestamp("us", "UTC"),
        "empty": pa.int32(),
    }

    pipeline = make_pipeline("duckdb")
    pipeline.run(batch, table_name="driver_types")
    assert load_tables_to_dicts(pipeline, "driver_types")["driver_types"][0]["tiny"] == 200


def create_mssql_edge_table(mssql_db: MSSQLSourceDB) -> None:
    with mssql_db.engine.begin() as conn:
        conn.execute(sa.text(f"""
            CREATE TABLE {mssql_db.schema}.edge_cases (
                id int NOT NULL PRIMARY KEY,
                amount decimal(10, 2) NOT NULL,
                name nvarchar(50) NOT NULL,
                uid uniqueidentifier NOT NULL,
                happened datetime2(7) NOT NULL,
                zoned datetimeoffset(7) NOT NULL,
                clock time(7) NOT NULL,
                sparse_amount decimal(10, 2) NULL,
                variant sql_variant NULL
            )"""))
        conn.execute(sa.text(f"""
            INSERT INTO {mssql_db.schema}.edge_cases VALUES
            (1, 1.50, N'zażółć', '6F9619FF-8B86-D011-B42D-00C04FC964FF', '2024-01-01 12:00:00.1234567',
                '2024-01-01 12:00:00.1234567 +05:30', '01:02:03.9876543', NULL, N'text'),
            (2, -2.25, N'b', 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', '0001-01-01 00:00:00.0009999',
                '2024-07-01 00:00:00.0009999 +05:30', '23:59:59.9999999', NULL, N'42'),
            (3, 0, N'c', 'B0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A12', '9999-12-31 23:59:59.9999999',
                '2024-12-31 23:59:59.9999999 +05:30', '00:00:00', 12.5, NULL)"""))


def select_duplicate_names(query: Any, table: Any) -> Any:
    return sa.text(f"SELECT id, amount, name, name AS amount FROM {table.fullname}")


@mssql_python_only
@pytest.mark.parametrize("reflection_level", ["minimal", "full"])
@pytest.mark.parametrize(
    "options",
    [
        # the driver cannot read sql_variant as Arrow, rows are converted instead
        {"excluded_columns": ["zoned"]},
        {
            "excluded_columns": ["variant", "zoned"],
            "table_adapter_callback": remove_nullability_adapter,
        },
        {"excluded_columns": ["variant", "zoned"], "chunk_size": 2},
        # rows keep the first of the columns with the same name
        {"query_adapter_callback": select_duplicate_names},
    ],
    ids=["sql-variant", "nullability-removed", "null-chunk", "duplicate-names"],
)
def test_mssql_python_native_arrow_edge_cases(
    mssql_db: MSSQLSourceDB, reflection_level: ReflectionLevel, options: Dict[str, Any]
) -> None:
    create_mssql_edge_table(mssql_db)
    options = {"reflection_level": reflection_level, **options}

    native = read_arrow_batches(mssql_db, "edge_cases", **options)
    regular = read_arrow_batches(mssql_db, "edge_cases", native=False, **options)

    assert_same_batches(native, regular, same_types=reflection_level != "minimal")


@mssql_python_only
def test_mssql_python_native_arrow_not_supported_loads_rows(
    mssql_db: MSSQLSourceDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The driver raises this error for `vector` columns, which need SQL Server 2025."""
    mssql_python = pytest.importorskip("mssql_python")

    def raise_not_supported(self: Any, batch_size: int) -> Any:
        raise mssql_python.NotSupportedError("vectors", "Arrow vector conversion")

    monkeypatch.setattr(mssql_python.Cursor, "arrow_reader", raise_not_supported)

    batches = read_arrow_batches(mssql_db, "app_user")

    assert sum(batch.num_rows for batch in batches) == 50


@mssql_python_only
@pytest.mark.parametrize(
    "options",
    [
        {"timestamp_precision": 3},
        {
            "columns": {
                "happened": {"data_type": "timestamp", "precision": 3, "timezone": False},
                "zoned": {"data_type": "timestamp", "precision": 3},
                "clock": {"data_type": "time", "precision": 3},
            }
        },
    ],
    ids=["destination-precision", "hinted-precision"],
)
def test_mssql_python_native_arrow_truncates_times(
    mssql_db: MSSQLSourceDB, options: Dict[str, Any]
) -> None:
    create_mssql_edge_table(mssql_db)
    options = {"reflection_level": "full", "excluded_columns": ["variant"], **options}

    native = read_arrow_batches(mssql_db, "edge_cases", **options)
    regular = read_arrow_batches(mssql_db, "edge_cases", native=False, **options)

    assert_same_batches(native, regular)
    assert native[0].schema.field("happened").type == pa.timestamp("ms")
    assert native[0].schema.field("clock").type == pa.time32("ms")


@mssql_python_only
def test_mssql_python_native_arrow_does_not_truncate_decimals(mssql_db: MSSQLSourceDB) -> None:
    create_mssql_edge_table(mssql_db)

    with pytest.raises(ResourceExtractionError, match="would cause data loss"):
        read_arrow_batches(
            mssql_db,
            "edge_cases",
            columns={"amount": {"data_type": "bigint"}},
            reflection_level="full",
            excluded_columns=["variant"],
        )


@mssql_python_only
def test_mssql_python_native_arrow_extracts_null_chunk(mssql_db: MSSQLSourceDB) -> None:
    create_mssql_edge_table(mssql_db)
    table = sql_table(
        credentials=mssql_db.credentials,
        table="edge_cases",
        schema=mssql_db.schema,
        backend="pyarrow",
        reflection_level="minimal",
        excluded_columns=["variant"],
        chunk_size=2,
    )
    pipeline = make_pipeline("duckdb")
    pipeline.extract(table)

    # a column that is NULL in the first chunk has the type of the driver
    column = pipeline.default_schema.get_table_columns("edge_cases")["sparse_amount"]
    assert (column["data_type"], column["precision"], column["scale"]) == ("decimal", 10, 2)


@mssql_python_only
def test_mssql_python_native_arrow_query_adapter_keeps_case(mssql_db: MSSQLSourceDB) -> None:
    create_mssql_edge_table(mssql_db)

    def select_uid_as_text(query: Any, table: Any) -> Any:
        return sa.select(table.c.id, sa.cast(table.c.uid, sa.String(36)).label("uid"))

    options: Dict[str, Any] = dict(
        reflection_level="minimal", query_adapter_callback=select_uid_as_text
    )
    native = read_arrow_batches(mssql_db, "edge_cases", **options)
    regular = read_arrow_batches(mssql_db, "edge_cases", native=False, **options)

    # only a uniqueidentifier result is lower case, a string keeps the case of the database
    assert_same_batches(native, regular, same_types=False)
    assert native[0]["uid"][0].as_py() == "6F9619FF-8B86-D011-B42D-00C04FC964FF"


@mssql_python_only
def test_mssql_python_native_arrow_chunks(mssql_db: MSSQLSourceDB) -> None:
    batches = read_arrow_batches(mssql_db, "app_user", chunk_size=20)

    assert [batch.num_rows for batch in batches] == [20, 20, 10]


@mssql_python_only
def test_mssql_python_native_arrow_limit_closes_cursor(mssql_db: MSSQLSourceDB) -> None:
    table = sql_table(
        credentials=mssql_db.credentials,
        table="app_user",
        schema=mssql_db.schema,
        backend="pyarrow",
        chunk_size=20,
    )
    batches = [item for item in table.add_limit(1) if isinstance(item, pa.Table)]

    assert [batch.num_rows for batch in batches] == [20]
    # the connection was released with the unread rows
    assert mssql_db.query(f"select count(*) as c from {mssql_db.schema}.app_user")[0]["c"] == 50
