from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Callable, Dict, Iterator, List, Optional, Set, Type, cast
import pytest

from dlt.common.exceptions import DependencyVersionException
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.schema import TColumnSchema
from dlt.common.utils import assert_min_pkg_version

try:
    assert_min_pkg_version(pkg_name="sqlalchemy", version="2.0.0")
except DependencyVersionException:
    pytest.skip("Tests require sql alchemy 2.0.0 or higher", allow_module_level=True)


from tests.load.sources.sql_database.test_sql_database_source import (
    add_default_arrow_decimal_precision,
)
from tests.load.sources.sql_database.arrow_parity import (
    ORACLE_FUZZ_COLUMNS,
    assert_same_arrow,
    assert_same_batches,
    insert_oracle_fuzz_rows,
    read_arrow_batches,
)
from tests.load.sources.sql_database.utils import assert_incremental_chunks
from tests.pipeline.utils import assert_load_info, assert_schema_on_data, load_tables_to_dicts

import dlt
from dlt.common.configuration.container import Container
from dlt.common.configuration.specs import TimezoneContext
from dlt.common.utils import uniq_id
from dlt.common.incremental.typing import TIncrementalRange
from dlt.extract.exceptions import ResourceExtractionError

try:
    import oracledb
    import sqlalchemy as sa

    from tests.load.sources.sql_database.oracle_source import OracleSourceDB, TZ_PROBE_COLUMNS

    from dlt.sources.sql_database import ReflectionLevel, TableBackend, sql_database, sql_table
    from dlt.sources.sql_database.oracle_arrow import OracleArrowReader
except Exception:
    pytest.skip(
        "Oracle tests require sqlalchemy oracle dialect and driver", allow_module_level=True
    )

pytestmark = [pytest.mark.oracle, pytest.mark.serial]

# Oracle reads Arrow from the driver only when enabled, `pyarrow-native` runs every test that way
BACKENDS = [
    "sqlalchemy",
    "pyarrow",
    pytest.param("pyarrow", marks=pytest.mark.native_arrow, id="pyarrow-native"),
    "pandas",
]


@pytest.fixture(autouse=True)
def enable_native_arrow(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    if request.node.get_closest_marker("native_arrow"):
        monkeypatch.setattr(OracleArrowReader, "enabled_by_default", True)


def make_pipeline(destination_name: str) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="sql_database_oracle_" + uniq_id(),
        destination=destination_name,
        dataset_name="test_sql_oracle_" + uniq_id(),
        dev_mode=False,
    )


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_all_data_types(
    oracle_db: OracleSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
) -> None:
    # init dialect exclude_tablespaces=tuple()
    # or actually create a new user and work with it
    source = sql_database(
        credentials=oracle_db.credentials,
        schema=oracle_db.schema,
        reflection_level=reflection_level,
        backend=backend,
        table_names=["app_user"],
        # defer_table_reflect=True,
    )

    pipeline = make_pipeline("duckdb")

    pipeline.extract(source, loader_file_format="parquet")
    pipeline.normalize()
    info = pipeline.load()
    assert_load_info(info)

    table = pipeline.default_schema.tables["app_user"]
    # timezone flags: tz and local tz columns should be tz-aware, ntz depends on reflection level
    assert table["columns"]["some_timestamp_tz"].get("timezone", True) is True
    assert table["columns"]["some_timestamp_ltz"].get("timezone", True) is True
    ntz_flag = reflection_level == "minimal"
    assert table["columns"]["some_timestamp_ntz"].get("timezone", True) is ntz_flag

    rows = load_tables_to_dicts(pipeline, "app_user")["app_user"]
    for col in ("some_timestamp_tz", "some_timestamp_ltz", "some_timestamp_ntz"):
        _assert_loaded_source_values(oracle_db, "app_user", rows, col, table["columns"][col])


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
@pytest.mark.parametrize("session_zone", [None, "-07:00"], ids=lambda zone: zone or "dlt_engine")
def test_sql_table_incremental_datetime_ntz(
    oracle_db: OracleSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
    session_zone: Optional[str],
) -> None:
    # a plain TIMESTAMP is compared without any time zone, so the session zone must not matter
    table = sql_table(
        credentials=(
            _session_engine(oracle_db, session_zone) if session_zone else oracle_db.credentials
        ),
        table="app_user",
        schema=oracle_db.schema,
        backend=backend,
        reflection_level=reflection_level,
        incremental=dlt.sources.incremental(
            "some_timestamp_ntz",
            initial_value=datetime(1999, 1, 1),
            row_order="asc",
            range_start="open",
        ),
        chunk_size=10,
    )

    pipeline = make_pipeline("duckdb")
    rc = oracle_db.table_infos["app_user"]["row_count"]
    assert_incremental_chunks(
        pipeline,
        table,
        "some_timestamp_ntz",
        timezone=False,
        row_count=rc,
        cursor_values=_cursor_values(oracle_db, "some_timestamp_ntz"),
    )


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
@pytest.mark.parametrize("cursor", ["some_timestamp_tz", "some_timestamp_ltz"])
def test_sql_table_incremental_datetime_tz_aware(
    oracle_db: OracleSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
    cursor: str,
) -> None:
    # chunks of 10 rows surface a cursor that does not round trip as skipped or repeated rows
    table = sql_table(
        credentials=oracle_db.credentials,
        table="app_user",
        schema=oracle_db.schema,
        backend=backend,
        reflection_level=reflection_level,
        incremental=dlt.sources.incremental(
            cursor,
            initial_value=datetime(1999, 1, 1, tzinfo=timezone.utc),
            row_order="asc",
            range_start="open",
        ),
        chunk_size=10,
    )

    pipeline = make_pipeline("duckdb")
    rc = oracle_db.table_infos["app_user"]["row_count"]
    assert_incremental_chunks(
        pipeline,
        table,
        cursor,
        timezone=True,
        row_count=rc,
        cursor_values=_cursor_values(oracle_db, cursor),
    )


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("cursor", ["some_timestamp_tz", "some_timestamp_ltz"])
@pytest.mark.parametrize("session_zone", ["-07:00", "+05:00", "Europe/Warsaw"])
def test_sql_table_incremental_datetime_tz_aware_session_zone(
    oracle_db: OracleSourceDB,
    backend: TableBackend,
    cursor: str,
    session_zone: str,
) -> None:
    """Incremental on zoned cursors does not depend on the session time zone of a user Engine."""
    table = sql_table(
        credentials=_session_engine(oracle_db, session_zone),
        table="app_user",
        schema=oracle_db.schema,
        backend=backend,
        incremental=dlt.sources.incremental(
            cursor,
            initial_value=datetime(1999, 1, 1, tzinfo=timezone.utc),
            row_order="asc",
            range_start="open",
        ),
        chunk_size=10,
    )

    pipeline = make_pipeline("duckdb")
    rc = oracle_db.table_infos["app_user"]["row_count"]
    assert_incremental_chunks(
        pipeline,
        table,
        cursor,
        timezone=True,
        row_count=rc,
        cursor_values=_cursor_values(oracle_db, cursor),
    )


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("session_zone", ["+00:00", "-07:00", "Europe/Warsaw"])
@pytest.mark.parametrize("range_start", ["open", "closed"])
def test_sql_table_incremental_zoned_initial_value(
    oracle_db: OracleSourceDB,
    session_zone: str,
    range_start: TIncrementalRange,
    backend: TableBackend,
) -> None:
    """The bound cursor keeps its microseconds and is compared as a UTC instant."""
    expected = oracle_db.tz_probe_source("ts_tz")
    cutoff = expected[1]
    assert cutoff.microsecond != 0
    table = sql_table(
        credentials=_session_engine(oracle_db, session_zone),
        table="tz_probe",
        schema=oracle_db.schema,
        backend=backend,
        incremental=dlt.sources.incremental(
            "ts_tz",
            initial_value=cutoff.replace(tzinfo=timezone.utc),
            range_start=range_start,
            on_cursor_value_missing="exclude",
        ),
    )

    pipeline = make_pipeline("duckdb")
    assert_load_info(pipeline.run(table))
    loaded_ids = {int(row["id"]) for row in load_tables_to_dicts(pipeline, "tz_probe")["tz_probe"]}
    expected_ids = {
        id_
        for id_, value in expected.items()
        if value is not None and (value > cutoff or (range_start == "closed" and value == cutoff))
    }
    assert loaded_ids == expected_ids


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_zoned_timestamps_load(
    oracle_db: OracleSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
) -> None:
    """Every Oracle datetime type round trips from the Python values the table was written from."""
    table = sql_table(
        credentials=oracle_db.credentials,
        table="tz_probe",
        schema=oracle_db.schema,
        backend=backend,
        reflection_level=reflection_level,
    )

    pipeline = make_pipeline("duckdb")
    assert_load_info(pipeline.run(table))

    columns = pipeline.default_schema.tables["tz_probe"]["columns"]
    if reflection_level != "minimal":
        for col in ("ts_tz", "ts9_tz", "ts_tz_named", "ts_ltz"):
            assert columns[col]["timezone"] is True, col
        for col in ("ts_naive", "d"):
            assert columns[col]["timezone"] is False, col

    rows = load_tables_to_dicts(pipeline, "tz_probe")["tz_probe"]
    for col in TZ_PROBE_COLUMNS:
        # Oracle agrees with Python on what was written
        assert oracle_db.tz_probe_expected(col) == oracle_db.tz_probe_source(col), col
        _assert_loaded_source_values(oracle_db, "tz_probe", rows, col, columns[col])


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize(
    "context_tz", ["UTC", "Europe/Warsaw", "America/Los_Angeles", "Asia/Kolkata"]
)
def test_zoned_timestamps_context_timezone(
    oracle_db: OracleSourceDB, backend: TableBackend, context_tz: str
) -> None:
    """Zoned values keep their instant and naive values their wall clock in any context timezone."""
    with Container().injectable_context(TimezoneContext(context_tz)):
        pipeline = make_pipeline("duckdb")
        table = sql_table(
            credentials=oracle_db.credentials,
            table="tz_probe",
            schema=oracle_db.schema,
            backend=backend,
        )
        assert_load_info(pipeline.run(table))
        rows = load_tables_to_dicts(pipeline, "tz_probe")["tz_probe"]
        columns = pipeline.default_schema.tables["tz_probe"]["columns"]
        for col in TZ_PROBE_COLUMNS:
            _assert_loaded_source_values(oracle_db, "tz_probe", rows, col, columns[col])

        cursor = "some_timestamp_tz"
        app_user = sql_table(
            credentials=oracle_db.credentials,
            table="app_user",
            schema=oracle_db.schema,
            backend=backend,
            incremental=dlt.sources.incremental(cursor, row_order="asc", range_start="open"),
            chunk_size=10,
        )
        assert_incremental_chunks(
            make_pipeline("duckdb"),
            app_user,
            cursor,
            timezone=True,
            row_count=oracle_db.table_infos["app_user"]["row_count"],
            cursor_values=_cursor_values(oracle_db, cursor),
        )


@pytest.mark.parametrize(
    "session_zone",
    [None, "+00:00", "-07:00", "+05:00", "UTC", "Europe/Warsaw"],
    ids=lambda zone: zone or "client_default",
)
def test_oracledb_zoned_reads(oracle_db: OracleSourceDB, session_zone: Optional[str]) -> None:
    """Pins the `oracledb` behavior that the Oracle notes in the troubleshooting docs describe."""
    tz_probe = oracle_db.tz_probe_table
    expected_wall = oracle_db.tz_probe_expected("ts_naive")
    expected_utc = oracle_db.tz_probe_expected("ts_tz")
    offset = _fixed_offset(session_zone)

    with _session_engine(oracle_db, session_zone).connect() as conn:

        def select(expr: str) -> Dict[int, Any]:
            return {
                int(id_): value
                for id_, value in conn.execute(sa.text(f"SELECT id, {expr} FROM {tz_probe}"))
            }

        assert conn.execute(sa.text("SELECT DBTIMEZONE FROM DUAL")).scalar() == "+05:00"

        # SYS_EXTRACT_UTC returns the instant for every zoned type in any session zone
        for col in ("ts_tz", "ts9_tz", "ts_tz_named", "ts_ltz"):
            assert select(f"SYS_EXTRACT_UTC({col})") == oracle_db.tz_probe_expected(col), col

        # read directly, WITH TIME ZONE drops the offset and keeps the wall clock
        assert select("ts_tz") == expected_wall
        # WITH LOCAL TIME ZONE arrives in the database time zone, not in the session one
        assert select("ts_ltz") == {
            id_: None if value is None else value + timedelta(hours=5)
            for id_, value in expected_utc.items()
        }
        # a value stored with a region name cannot be read at all
        with pytest.raises(sa.exc.DBAPIError, match="DPY-3022"):
            select("ts_tz_named")

        # SYS_EXTRACT_UTC on a plain TIMESTAMP shifts it by the session offset, DATE is rejected
        if offset is not None:
            assert select("SYS_EXTRACT_UTC(ts_naive)") == {
                id_: None if value is None else value - offset
                for id_, value in expected_wall.items()
            }
        with pytest.raises(sa.exc.DBAPIError, match="ORA-30175"):
            select("SYS_EXTRACT_UTC(d)")

        # a bound naive datetime is read in the session time zone, FROM_TZ anchors it to UTC
        def ids_equal_to(bind_expr: str, as_timestamp: bool = True) -> Set[int]:
            cursor = cast(oracledb.Cursor, conn.connection.cursor())
            # a datetime is bound as DATE unless told otherwise, which drops the fraction
            if as_timestamp:
                cursor.setinputsizes(p=oracledb.DB_TYPE_TIMESTAMP)
            cursor.execute(
                f"SELECT id FROM {tz_probe} WHERE ts_tz = {bind_expr}", p=expected_utc[1]
            )
            return {int(r[0]) for r in cursor}

        anchored = "FROM_TZ(CAST(:p AS TIMESTAMP), '+00:00')"
        assert ids_equal_to(anchored) == {1}
        assert ids_equal_to(anchored, as_timestamp=False) == set()
        if offset is not None:
            assert ids_equal_to(":p") == ({1} if offset == timedelta(0) else set())

        # a region name as session zone breaks only values that carry it
        current_timestamp = sa.text("SELECT CURRENT_TIMESTAMP FROM DUAL")
        if session_zone in ("UTC", "Europe/Warsaw"):
            with pytest.raises(sa.exc.DBAPIError, match="DPY-3022"):
                conn.execute(current_timestamp).fetchall()
        else:
            conn.execute(current_timestamp).fetchall()


def _assert_loaded_source_values(
    oracle_db: OracleSourceDB,
    table: str,
    rows: List[Dict[str, Any]],
    col: str,
    column: TColumnSchema,
) -> None:
    """Compares loaded `col` to the source values without normalizing them.

    Aware values compare by instant, naive by wall clock and naive never equals aware. A naive
    source value is expected aware in UTC only when the loaded column has `timezone`.
    """
    source = oracle_db.table_infos[table]["rows"]
    aware = column.get("timezone", True)
    for row in rows:
        expected = source[int(row["id"])][col]
        if expected is not None and expected.tzinfo is None and aware:
            expected = expected.replace(tzinfo=timezone.utc)
        assert row[col] == expected, (col, row["id"], row[col], expected)


def _cursor_values(oracle_db: OracleSourceDB, cursor: str) -> List[datetime]:
    return [row[cursor] for row in oracle_db.table_infos["app_user"]["rows"].values()]


def _fixed_offset(session_zone: Optional[str]) -> Optional[timedelta]:
    if session_zone is None or session_zone[0] not in "+-":
        return None
    sign = -1 if session_zone[0] == "-" else 1
    hours, minutes = session_zone[1:].split(":")
    return sign * timedelta(hours=int(hours), minutes=int(minutes))


ARROW_TYPES_COLUMNS = """
    id NUMBER(10) PRIMARY KEY,
    n_p NUMBER(10), n_ps NUMBER(10,2), n19 NUMBER(19), n38 NUMBER(38), n38_10 NUMBER(38,10),
    n_scale NUMBER(*,5), n_neg NUMBER(5,-2), n_unc NUMBER, int_ INTEGER,
    f FLOAT, bf BINARY_FLOAT, bd BINARY_DOUBLE,
    ch CHAR(5), nch NCHAR(5), vc VARCHAR2(40), nvc NVARCHAR2(40), cl CLOB, ncl NCLOB,
    bl BLOB, rw RAW(16),
    d DATE, ts0 TIMESTAMP(0), ts3 TIMESTAMP(3), ts6 TIMESTAMP(6), ts9 TIMESTAMP(9),
    tstz TIMESTAMP(6) WITH TIME ZONE, tsltz TIMESTAMP(6) WITH LOCAL TIME ZONE,
    bool_ BOOLEAN
"""
# SQL literals per row: typical values, extremes and NULLs
ARROW_TYPES_ROWS: List[Dict[str, str]] = [
    dict(
        id="1",
        n_p="1234567890",
        n_ps="12345678.91",
        n19="1234567890123456789",
        n38="99999999999999999999999999999999999999",
        n38_10="1234567890123456789012345678.1234567890",
        n_scale="12345678901234567890123456.12345",
        n_neg="12300",
        n_unc="12345678901234567890.123456789",
        int_="42",
        f="1.5",
        bf="1.5",
        bd="2.718281828459045",
        ch="'ab'",
        nch="n'ab'",
        vc="'hello'",
        nvc="n'zażółć'",
        cl="'clob text'",
        ncl="n'nclob text'",
        bl="hextoraw('DEADBEEF')",
        rw="hextoraw('0102030405060708090A0B0C0D0E0F10')",
        d="date '2024-03-10'",
        ts0="timestamp '2024-03-10 12:34:56'",
        ts3="timestamp '2024-03-10 12:34:56.123'",
        ts6="timestamp '2024-03-10 12:34:56.123456'",
        ts9="timestamp '2024-03-10 12:34:56.123456789'",
        tstz="timestamp '2024-03-10 12:34:56.123456 +05:30'",
        tsltz="timestamp '2024-03-10 12:34:56.123456 -07:00'",
        bool_="true",
    ),
    dict(
        id="2",
        n_p="-9999999999",
        n_ps="-0.01",
        n19="-9999999999999999999",
        n38="-99999999999999999999999999999999999999",
        n38_10="-0.0000000001",
        n_scale="-0.00001",
        n_neg="-99900",
        n_unc="-0.000000001",
        int_="-42",
        f="-1e100",
        bf="-1.5",
        bd="1.7976931348623157E+308d",
        ch="'x'",
        d="date '0001-01-01'",
        ts0="timestamp '0001-01-01 00:00:00'",
        ts3="timestamp '1970-01-01 00:00:00.001'",
        ts6="timestamp '9999-12-31 23:59:59.999999'",
        tstz="timestamp '1950-06-15 08:00:00 +05:45'",
        tsltz="timestamp '1950-06-15 08:00:00 +05:45'",
        bool_="false",
    ),
    dict(id="3"),
]


@pytest.fixture
def oracle_table_factory(oracle_db: OracleSourceDB) -> Iterator[Callable[..., str]]:
    created: List[str] = []

    def drop(table: str) -> None:
        with oracle_db.engine.begin() as conn:
            conn.execute(
                sa.text(
                    f"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {table} PURGE'; EXCEPTION WHEN OTHERS"
                    " THEN IF SQLCODE != -942 THEN RAISE; END IF; END;"
                )
            )

    def create(name: str, columns: str, rows: List[Dict[str, str]]) -> str:
        table = f"{oracle_db.schema}.{name}"
        drop(table)
        created.append(table)
        with oracle_db.engine.begin() as conn:
            conn.execute(sa.text(f"CREATE TABLE {table} ({columns})"))
            for row in rows:
                conn.execute(
                    sa.text(
                        f"INSERT INTO {table} ({', '.join(row)}) VALUES ({', '.join(row.values())})"
                    )
                )
        return name

    yield create
    for table in created:
        drop(table)


def read_arrow(
    oracle_db: OracleSourceDB,
    table: str,
    native: bool = True,
    engine: Optional[sa.engine.Engine] = None,
    **kwargs: Any,
) -> Any:
    batches = read_arrow_batches(oracle_db, table, native, engine, **kwargs)
    # without type hints every batch has the decimal types of its own values
    return pa.concat_tables(batches, promote_options="permissive")


def spy_on_native_batches(monkeypatch: pytest.MonkeyPatch) -> List[str]:
    queries: List[str] = []
    fetch_batches = OracleArrowReader._fetch_batches

    def spy(self: OracleArrowReader, raw: Any, sql: str, *args: Any) -> Any:
        queries.append(sql)
        return fetch_batches(self, raw, sql, *args)

    monkeypatch.setattr(OracleArrowReader, "_fetch_batches", spy)
    return queries


@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_native_arrow_matches_rows_for_all_types(
    oracle_db: OracleSourceDB,
    oracle_table_factory: Callable[..., str],
    reflection_level: ReflectionLevel,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = oracle_table_factory("arrow_types", ARROW_TYPES_COLUMNS, ARROW_TYPES_ROWS)
    queries = spy_on_native_batches(monkeypatch)

    native = read_arrow(oracle_db, table, reflection_level=reflection_level)
    rows = read_arrow(oracle_db, table, native=False, reflection_level=reflection_level)

    # unconstrained NUMBER is fetched as text and negative scale NUMBER too, all other types as is
    assert len(queries) == 1
    assert "to_char(" in queries[0].lower()
    if reflection_level == "minimal":
        driver_types = {field.name: field.type for field in native.schema}
        assert driver_types["n_ps"] == pa.decimal128(10, 2)
        assert driver_types["int_"] == pa.decimal128(38, 0)
        assert driver_types["bf"] == pa.float32()
        # a number without declared precision has the largest scale of its values
        assert driver_types["n_unc"].precision == 38
    else:
        assert native.schema == rows.schema
    assert native.sort_by("id").to_pylist() == rows.sort_by("id").to_pylist()


@pytest.mark.parametrize("tz", [None, "Europe/Warsaw"], ids=["no-tz", "tz-warsaw"])
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
@pytest.mark.parametrize("seed", [1, 2], ids=lambda seed: f"seed-{seed}")
def test_native_arrow_matches_rows_for_random_data(
    oracle_db: OracleSourceDB,
    oracle_table_factory: Callable[..., str],
    reflection_level: ReflectionLevel,
    seed: int,
    tz: Optional[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = oracle_table_factory("random_types", ORACLE_FUZZ_COLUMNS, [])
    insert_oracle_fuzz_rows(oracle_db, table, 400, seed)
    queries = spy_on_native_batches(monkeypatch)
    options: Dict[str, Any] = dict(
        reflection_level=reflection_level,
        chunk_size=150,
        backend_kwargs={"tz": tz} if tz else None,
    )

    native = read_arrow_batches(oracle_db, table, **options)
    regular = read_arrow_batches(oracle_db, table, native=False, **options)

    assert len(queries) == 1
    assert sum(batch.num_rows for batch in native) == 400
    assert_same_batches(native, regular, same_types=reflection_level != "minimal")


@pytest.mark.parametrize("reflection_level", ["minimal", "full"])
def test_native_arrow_nanosecond_timestamps(
    oracle_db: OracleSourceDB,
    oracle_table_factory: Callable[..., str],
    reflection_level: ReflectionLevel,
) -> None:
    table = oracle_table_factory(
        "nanoseconds",
        "id NUMBER(10), ts9 TIMESTAMP(9), ts9tz TIMESTAMP(9) WITH TIME ZONE",
        [
            dict(
                id="1",
                ts9="timestamp '2024-03-10 12:34:56.123456789'",
                ts9tz="timestamp '2024-03-10 12:34:56.123456789 +05:30'",
            ),
            dict(id="2", ts9="timestamp '9999-12-31 23:59:59.999999999'"),
            dict(id="3", ts9="timestamp '0001-01-01 00:00:00'"),
        ],
    )

    native = read_arrow(oracle_db, table, reflection_level=reflection_level).sort_by("id")
    rows = read_arrow(oracle_db, table, native=False, reflection_level=reflection_level).sort_by(
        "id"
    )

    # python and the driver have microseconds, the digits below are dropped, not wrapped around
    assert native["ts9"].to_pylist() == [
        datetime(2024, 3, 10, 12, 34, 56, 123456),
        datetime(9999, 12, 31, 23, 59, 59, 999999),
        datetime(1, 1, 1),
    ]
    assert native.to_pylist() == rows.to_pylist()


def test_native_arrow_keeps_exact_decimals(
    oracle_db: OracleSourceDB, oracle_table_factory: Callable[..., str]
) -> None:
    table = oracle_table_factory(
        "exact_numbers",
        "id NUMBER(10), n_unc NUMBER, n_neg NUMBER(5,-2), n38_10 NUMBER(38,10), n_big NUMBER(38)",
        [
            dict(
                id="1",
                n_unc="12345678901234567890.123456789",
                n_neg="12300",
                n38_10="1234567890123456789012345678.1234567891",
                n_big="99999999999999999999999999999999999999",
            ),
            dict(id="2", n_unc="-0.5", n_neg="-99900", n38_10="0.1", n_big="1"),
        ],
    )

    for native in (True, False):
        batch = read_arrow(oracle_db, table, native, reflection_level="full_with_precision")
        values = batch.sort_by("id").to_pylist()
        assert values[0]["n_unc"] == Decimal("12345678901234567890.123456789")
        assert values[1]["n_unc"] == Decimal("-0.5")
        assert values[0]["n_neg"] == Decimal("12300")
        assert values[1]["n_neg"] == Decimal("-99900")
        assert values[0]["n38_10"] == Decimal("1234567890123456789012345678.1234567891")
        assert values[0]["n_big"] == Decimal("99999999999999999999999999999999999999")


def test_native_arrow_does_not_round_decimals_silently(
    oracle_db: OracleSourceDB, oracle_table_factory: Callable[..., str]
) -> None:
    # the default dlt decimal type has 9 fractional digits, this value has 18
    table = oracle_table_factory(
        "too_precise", "id NUMBER(10), n_unc NUMBER", [dict(id="1", n_unc="1.123456789012345678")]
    )

    errors = []
    for native in (True, False):
        with pytest.raises(Exception) as exc_info:
            read_arrow(oracle_db, table, native, reflection_level="full")
        errors.append(type(exc_info.value))
    assert errors[0] is errors[1]

    # the exact type from a hint reads the value as it is
    items = read_arrow_batches(
        oracle_db,
        table,
        columns={"n_unc": {"data_type": "decimal", "precision": 38, "scale": 18}},
        reflection_level="full",
    )
    assert items[0]["n_unc"].to_pylist() == [Decimal("1.123456789012345678")]

    # a fraction does not fit an integer type
    with pytest.raises(ResourceExtractionError, match="data_type=bigint"):
        read_arrow_batches(
            oracle_db, table, columns={"n_unc": {"data_type": "bigint"}}, reflection_level="full"
        )


@pytest.mark.parametrize(
    "hint",
    [
        {"data_type": "text"},
        {"data_type": "double"},
        {"data_type": "decimal", "precision": 76, "scale": 30},
    ],
    ids=["text", "double", "decimal256"],
)
def test_native_arrow_number_text_matches_rows_for_hints(
    oracle_db: OracleSourceDB, oracle_table_factory: Callable[..., str], hint: TColumnSchema
) -> None:
    # a number without precision is read as text
    numbers = ["0.5", "-0.25", "12", "12345678901234567890.123456789", "NULL"]
    table = oracle_table_factory(
        "hinted_numbers",
        "id NUMBER(10), n_unc NUMBER",
        [dict(id=str(id_), n_unc=number) for id_, number in enumerate(numbers)],
    )
    options: Dict[str, Any] = dict(reflection_level="full", columns={"n_unc": hint})

    native = read_arrow_batches(oracle_db, table, **options)
    regular = read_arrow_batches(oracle_db, table, native=False, **options)

    assert_same_batches(native, regular)


def test_native_arrow_fails_on_too_large_number(
    oracle_db: OracleSourceDB, oracle_table_factory: Callable[..., str]
) -> None:
    # the default dlt decimal type has 29 integer digits, arrow wraps this number around
    table = oracle_table_factory(
        "too_large", "id NUMBER(10), n_unc NUMBER", [dict(id="1", n_unc="5" * 32)]
    )

    for native in (True, False):
        with pytest.raises(ResourceExtractionError):
            read_arrow(oracle_db, table, native, reflection_level="full")
    # without a type hint the number is read as it is
    batch = read_arrow(oracle_db, table, reflection_level="minimal")
    assert batch["n_unc"].to_pylist() == [Decimal("5" * 32)]


@pytest.mark.parametrize(
    "options",
    [
        {"timestamp_precision": 3},
        {
            "columns": {
                "ts6": {"data_type": "timestamp", "precision": 3, "timezone": False},
                "ts6tz": {"data_type": "timestamp", "precision": 3},
            }
        },
    ],
    ids=["destination-precision", "hinted-precision"],
)
def test_native_arrow_truncates_timestamps(
    oracle_db: OracleSourceDB,
    oracle_table_factory: Callable[..., str],
    options: Dict[str, Any],
) -> None:
    table = oracle_table_factory(
        "microseconds",
        "id NUMBER(10), ts6 TIMESTAMP(6), ts6tz TIMESTAMP(6) WITH TIME ZONE",
        [
            dict(
                id="1",
                ts6="timestamp '2024-03-10 12:34:56.123999'",
                ts6tz="timestamp '2024-03-10 12:34:56.123999 +05:30'",
            ),
            dict(id="2", ts6="timestamp '9999-12-31 23:59:59.999999'", ts6tz="NULL"),
            dict(id="3", ts6="timestamp '0001-01-01 00:00:00.000999'", ts6tz="NULL"),
        ],
    )

    native = read_arrow_batches(oracle_db, table, reflection_level="full", **options)
    regular = read_arrow_batches(oracle_db, table, native=False, reflection_level="full", **options)

    assert_same_batches(native, regular)
    assert native[0].schema.field("ts6").type == pa.timestamp("ms")


@pytest.mark.parametrize("reflection_level", ["minimal", "full"])
def test_native_arrow_reads_numbers_in_any_session_territory(
    oracle_db: OracleSourceDB,
    oracle_table_factory: Callable[..., str],
    reflection_level: ReflectionLevel,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = oracle_table_factory(
        "territory_numbers",
        "id NUMBER(10), n_unc NUMBER, n_neg NUMBER(5,-2)",
        [dict(id="1", n_unc="-0.5", n_neg="12300"), dict(id="2", n_unc="1234.125", n_neg="NULL")],
    )
    engine = sa.create_engine(oracle_db.database_url, poolclass=sa.pool.NullPool)

    @sa.event.listens_for(engine, "connect")
    def _set_territory(dbapi_connection: Any, connection_record: Any) -> None:
        cursor = dbapi_connection.cursor()
        # the decimal separator of this territory is a comma
        cursor.execute("ALTER SESSION SET NLS_TERRITORY = 'GERMANY'")
        cursor.close()

    queries = spy_on_native_batches(monkeypatch)
    native = read_arrow(oracle_db, table, engine=engine, reflection_level=reflection_level)
    rows = read_arrow(
        oracle_db, table, native=False, engine=engine, reflection_level=reflection_level
    )

    assert len(queries) == 1
    assert native.sort_by("id").to_pylist() == rows.sort_by("id").to_pylist()
    assert native.sort_by("id")["n_unc"].to_pylist()[0] == Decimal("-0.5")


def test_native_arrow_infers_null_chunks_and_huge_numbers(
    oracle_db: OracleSourceDB,
    oracle_table_factory: Callable[..., str],
) -> None:
    rows = [dict(id=str(i), n_unc="NULL", ts="NULL") for i in range(1, 4)]
    rows += [
        dict(id="4", n_unc="1E125", ts="TIMESTAMP '2024-01-02 03:04:05'"),
        dict(id="5", n_unc="1E-130", ts="NULL"),
        dict(id="6", n_unc="-12.5", ts="NULL"),
    ]
    table = oracle_table_factory("sparse", "id NUMBER(10), n_unc NUMBER, ts TIMESTAMP", rows)
    options: Dict[str, Any] = dict(reflection_level="minimal", chunk_size=3)

    # the first chunk has only NULL values, the second numbers beyond 76 digits
    native = read_arrow_batches(oracle_db, table, **options)
    regular = read_arrow_batches(oracle_db, table, native=False, **options)

    def parse_numbers(batch: Any) -> Any:
        numbers = [None if n is None else Decimal(n) for n in batch["n_unc"].to_pylist()]
        return [*zip(batch["id"].to_pylist(), numbers, batch["ts"].to_pylist())]

    # such numbers are text, only the notation differs
    assert [parse_numbers(batch) for batch in native] == [parse_numbers(b) for b in regular]
    # the type of a number without declared precision comes from its values
    assert native[0].schema.field("n_unc").type == pa.null()
    assert native[0].schema.field("ts").type == pa.timestamp("us")


def test_native_arrow_is_opt_in(oracle_db: OracleSourceDB, monkeypatch: pytest.MonkeyPatch) -> None:
    queries = spy_on_native_batches(monkeypatch)
    resource = sql_table(
        credentials=oracle_db.credentials,
        table="app_user",
        schema=oracle_db.schema,
        backend="pyarrow",
    )

    assert sum(item.num_rows for item in resource if isinstance(item, pa.Table)) == 50
    assert queries == []


@pytest.mark.parametrize("tz", [None, "Europe/Warsaw"], ids=["no-tz", "tz-warsaw"])
@pytest.mark.parametrize("session_zone", [None, "+00:00", "-07:00", "Europe/Warsaw"], ids=str)
@pytest.mark.parametrize("reflection_level", ["minimal", "full"])
def test_native_arrow_zoned_timestamps(
    oracle_db: OracleSourceDB,
    session_zone: Optional[str],
    reflection_level: ReflectionLevel,
    tz: Optional[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queries = spy_on_native_batches(monkeypatch)
    engine = _session_engine(oracle_db, session_zone)
    options: Dict[str, Any] = dict(
        engine=engine,
        reflection_level=reflection_level,
        backend_kwargs={"tz": tz} if tz else None,
    )

    native = read_arrow(oracle_db, "tz_probe", **options).sort_by("id")
    rows = read_arrow(oracle_db, "tz_probe", native=False, **options).sort_by("id")

    assert len(queries) == 1
    assert native.to_pylist() == rows.to_pylist()
    if reflection_level == "full":
        assert native.schema == rows.schema
    # `tz` applies to the reflected type, without it zoned values are labeled UTC
    label = tz if tz and reflection_level == "full" else "UTC"
    # every zoned type is the same instant, no matter the offset, region or session zone
    for column in ("ts_tz", "ts9_tz", "ts_tz_named", "ts_ltz"):
        assert native.schema.field(column).type.tz == label, column
        values = {
            id_: None if value is None else value.astimezone(timezone.utc).replace(tzinfo=None)
            for id_, value in zip(native["id"].to_pylist(), native[column].to_pylist())
        }
        assert values == oracle_db.tz_probe_expected(column), column
    # a plain TIMESTAMP and DATE are the stored wall clock
    for column in ("ts_naive", "d"):
        assert native.schema.field(column).type.tz is None, column
        assert dict(zip(native["id"].to_pylist(), native[column].to_pylist())) == (
            oracle_db.tz_probe_expected(column)
        ), column


@pytest.mark.parametrize("range_start", ["open", "closed"])
@pytest.mark.parametrize("value_zone", [None, timezone.utc, timezone(timedelta(hours=2))], ids=str)
def test_native_arrow_incremental_keeps_timestamp_fraction(
    oracle_db: OracleSourceDB,
    range_start: str,
    value_zone: Optional[timezone],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queries = spy_on_native_batches(monkeypatch)
    # rows 1 and 7 have exactly this wall clock, a literal without fraction would not exclude them
    initial_value = datetime(2024, 7, 2, 13, 45, 10, 123456, tzinfo=value_zone)

    def read(native: bool) -> List[int]:
        resource = sql_table(
            credentials=oracle_db.credentials,
            table="tz_probe",
            schema=oracle_db.schema,
            backend="pyarrow",
            backend_kwargs={"native_arrow": native},
            incremental=dlt.sources.incremental(
                "ts_naive", initial_value=initial_value, range_start=range_start  # type: ignore[arg-type]
            ),
        )
        return sorted(
            id_ for item in resource if isinstance(item, pa.Table) for id_ in item["id"].to_pylist()
        )

    native_ids = read(True)
    # an aware value cannot be a literal, then the table is read as rows
    assert len(queries) == (1 if value_zone is None else 0)
    assert native_ids == read(False)
    if value_zone is None:
        assert ({1, 7} <= set(native_ids)) is (range_start == "closed")


@pytest.mark.parametrize("first_byte", [0x03, 0x50, 0xC3], ids=["control", "letter", "non-ascii"])
def test_native_arrow_incremental_on_raw_cursor(
    oracle_db: OracleSourceDB,
    oracle_table_factory: Callable[..., str],
    first_byte: int,
) -> None:
    guids = [bytes([first_byte + i]) + b"BCDEFGHIJKLMNO" for i in range(5)]
    table = oracle_table_factory(
        "raw_cursor",
        "id NUMBER(10), guid RAW(16)",
        [dict(id=str(i), guid=f"hextoraw('{guid.hex()}')") for i, guid in enumerate(guids)],
    )

    for native in (True, False):
        batches = read_arrow_batches(
            oracle_db,
            table,
            native,
            incremental=dlt.sources.incremental("guid", initial_value=guids[2]),
        )
        assert sorted(id_ for batch in batches for id_ in batch["id"].to_pylist()) == [2, 3, 4]


def test_native_arrow_falls_back_for_unsupported_types(
    oracle_db: OracleSourceDB,
    oracle_table_factory: Callable[..., str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = oracle_table_factory(
        "unsupported_types",
        "id NUMBER(10), span INTERVAL DAY TO SECOND, name VARCHAR2(10)",
        [dict(id="1", span="INTERVAL '3 04:05:06' DAY TO SECOND", name="'a'")],
    )
    queries = spy_on_native_batches(monkeypatch)

    result = read_arrow(oracle_db, table)
    expected = read_arrow(oracle_db, table, native=False)

    # the driver has no Arrow type for an interval, the table is read as rows
    assert queries == []
    assert result.to_pylist() == expected.to_pylist()


def test_native_arrow_chunks_and_limit(
    oracle_db: OracleSourceDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    queries = spy_on_native_batches(monkeypatch)
    resource = sql_table(
        credentials=oracle_db.credentials,
        table="app_user",
        schema=oracle_db.schema,
        backend="pyarrow",
        backend_kwargs={"native_arrow": True},
        chunk_size=20,
    )
    batches = [item for item in resource if isinstance(item, pa.Table)]
    assert [batch.num_rows for batch in batches] == [20, 20, 10]

    limited = sql_table(
        credentials=oracle_db.credentials,
        table="app_user",
        schema=oracle_db.schema,
        backend="pyarrow",
        backend_kwargs={"native_arrow": True},
        chunk_size=20,
    ).add_limit(1)
    assert [item.num_rows for item in limited if isinstance(item, pa.Table)] == [20]
    assert len(queries) == 2
    # the connection was released with the unread rows
    assert oracle_db.query(f"SELECT COUNT(*) AS c FROM {oracle_db.schema}.app_user")[0]["c"] == 50


def _session_engine(oracle_db: OracleSourceDB, session_zone: Optional[str]) -> sa.engine.Engine:
    """A user supplied Engine whose sessions run in `session_zone`, `None` keeps the client one."""
    engine = sa.create_engine(oracle_db.database_url, poolclass=sa.pool.NullPool)
    if session_zone:

        @sa.event.listens_for(engine, "connect")
        def _set_session_zone(dbapi_connection: Any, connection_record: Any) -> None:
            cursor = dbapi_connection.cursor()
            cursor.execute(f"ALTER SESSION SET TIME_ZONE = '{session_zone}'")
            cursor.close()

    return engine


def _assert_decimal_columns(data: Any, backend: str) -> Any:
    """Verify that Oracle NUMBER columns are returned as Python Decimal (not float).

    This checks the raw data from the source before loading to confirm the
    Oracle dialect listener is correctly setting asdecimal=True.
    """
    # Columns that should be Decimal (NUMBER types without BINARY_FLOAT/BINARY_DOUBLE)
    decimal_columns = ["some_number", "some_number_precision", "some_number_precision_scale"]

    if backend == "sqlalchemy":
        # Data is a list of dicts
        for col in decimal_columns:
            value = data.get(col)
            if value is not None:
                assert isinstance(
                    value, Decimal
                ), f"Column {col} should be Decimal but got {type(value).__name__}: {value}"
    else:
        # For pyarrow/pandas backends, check the arrow/pandas types
        import pyarrow as pa

        if isinstance(data, pa.Table):
            for col in decimal_columns:
                if col in data.column_names:
                    col_type = data.schema.field(col).type
                    assert pa.types.is_decimal(
                        col_type
                    ), f"Column {col} should be decimal type but got {col_type}"
        # pandas DataFrame case - check for object dtype (Decimal) or decimal128
        elif hasattr(data, "dtypes"):  # pandas DataFrame
            # panda frames are always double, do not use panda frames for decimal data!
            pass

    return data


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_numeric_types(
    oracle_db: OracleSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
) -> None:
    expected_columns = deepcopy(NUMERIC_COLUMNS)
    if backend == "pyarrow":
        add_default_arrow_decimal_precision(expected_columns)

    source = sql_database(
        credentials=oracle_db.credentials,
        schema=oracle_db.schema,
        reflection_level=reflection_level,
        backend=backend,
        defer_table_reflect=True,
        table_names=["app_user"],
    )

    # Add map to verify decimal types at extraction time
    source.resources["app_user"].add_map(lambda data: _assert_decimal_columns(data, backend))

    pipeline = make_pipeline("duckdb")
    info = pipeline.run(source, loader_file_format="parquet")
    assert_load_info(info)

    schema = pipeline.default_schema
    table = schema.tables["app_user"]
    assert_schema_on_data(
        table,
        load_tables_to_dicts(pipeline, "app_user")["app_user"],
        False,
        True,
    )

    for expected_column in expected_columns:
        assert expected_column["name"] in table["columns"]
        actual_column = table["columns"][expected_column["name"]]
        if reflection_level != "minimal":
            assert actual_column["data_type"] == expected_column["data_type"]
            if "precision" in expected_column:
                assert actual_column["precision"] == expected_column["precision"]
            else:
                assert "precision" not in actual_column
            if "scale" in expected_column:
                assert actual_column["scale"] == expected_column["scale"]
            else:
                assert "scale" not in actual_column


NUMERIC_COLUMNS: List[TColumnSchema] = [
    {
        "name": "some_number",
        "nullable": True,
        "data_type": "decimal",
    },
    {
        "name": "some_number_precision",
        "nullable": True,
        "data_type": "decimal",
        "precision": 10,
        "scale": (
            0
        ),  # even though column is defined as NUMBER(N), it's inferred as NUMBER(N, 0) by SQLAlchemy2
    },
    {
        "name": "some_number_precision_scale",
        "nullable": True,
        "data_type": "decimal",
        "precision": 10,
        "scale": 2,
    },
    {
        "name": "some_float",
        "nullable": True,
        "data_type": "double",
    },
    {
        "name": "some_binary_float",
        "nullable": True,
        "data_type": "double",
    },
    {
        "name": "some_binary_double",
        "nullable": True,
        "data_type": "double",
    },
]
