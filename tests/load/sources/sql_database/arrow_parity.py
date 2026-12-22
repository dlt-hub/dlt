"""Random data in every supported column type and a strict comparison of Arrow tables.

Used to prove that a native Arrow loader returns exactly what the loader that converts rows does.
"""

import math
import random
import struct
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import pytest

from dlt.common.configuration.container import Container
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.libs.pyarrow import pyarrow as pa

UNICODE_ALPHABET = "abcXYZ 0123 ążółć ñ é ü 日本語 \U0001f600\U0001f680 \t.,;'\"%_"
ASCII_ALPHABET = "abcXYZ 0123 .,;'\"%_"
REGIONS = ["Europe/Warsaw", "America/New_York", "Asia/Kolkata", "Pacific/Auckland", "UTC"]


class RandomValues:
    def __init__(self, seed: int) -> None:
        self.rnd = random.Random(seed)

    def make_digits(self, count: int) -> str:
        return "".join(self.rnd.choice("0123456789") for _ in range(count))

    def make_number(self, precision: int, scale: int) -> str:
        integers = self.rnd.randint(0, precision - scale)
        fractions = self.rnd.randint(0, scale)
        text = (self.make_digits(integers) or "0") + (
            "." + self.make_digits(fractions) if fractions else ""
        )
        if self.rnd.random() < 0.15:
            text = "0"
        return ("-" if self.rnd.random() < 0.4 and text != "0" else "") + text

    def make_text(self, length: int, alphabet: str = UNICODE_ALPHABET) -> str:
        return "".join(self.rnd.choice(alphabet) for _ in range(self.rnd.randint(1, length)))

    def make_bytes(self, length: int) -> bytes:
        return bytes(self.rnd.getrandbits(8) for _ in range(length))

    def make_moment(self, year_from: int, year_to: int, fraction: int = 6) -> str:
        r = self.rnd
        value = (
            f"{r.randint(year_from, year_to):04d}-{r.randint(1, 12):02d}-{r.randint(1, 28):02d}"
            f" {r.randint(0, 23):02d}:{r.randint(0, 59):02d}:{r.randint(0, 59):02d}"
        )
        return value + (f".{self.make_digits(fraction)}" if fraction else "")

    def make_offset(self) -> str:
        return (
            f" {self.rnd.choice('+-')}{self.rnd.randint(0, 13):02d}:{self.rnd.choice(['00', '15', '30', '45'])}"
        )

    def maybe(self, value: Any) -> Any:
        return None if self.rnd.random() < 0.1 else value


ORACLE_FUZZ_COLUMNS = """id NUMBER(10) PRIMARY KEY,
 n1 NUMBER(1), n3_1 NUMBER(3,1), n10 NUMBER(10), n10_2 NUMBER(10,2), n15_5 NUMBER(15,5),
 n18 NUMBER(18), n19 NUMBER(19), n30_15 NUMBER(30,15), n38 NUMBER(38), n38_10 NUMBER(38,10),
 n10_10 NUMBER(10,10), n_scale NUMBER(*,5), n_neg NUMBER(5,-2), n_unc NUMBER, int_ INTEGER,
 f FLOAT, f53 FLOAT(53), bf BINARY_FLOAT, bd BINARY_DOUBLE,
 ch CHAR(8 CHAR), nch NCHAR(8), vc VARCHAR2(60 CHAR), nvc NVARCHAR2(200), cl CLOB, ncl NCLOB,
 bl BLOB, rw RAW(32),
 d DATE, ts0 TIMESTAMP(0), ts3 TIMESTAMP(3), ts6 TIMESTAMP(6), ts9 TIMESTAMP(9),
 tstz TIMESTAMP(6) WITH TIME ZONE, tstz9 TIMESTAMP(9) WITH TIME ZONE,
 tstz_named TIMESTAMP(6) WITH TIME ZONE, tsltz TIMESTAMP(6) WITH LOCAL TIME ZONE,
 bool_ BOOLEAN"""


def make_oracle_fuzz_rows(count: int, seed: int) -> List[List[Any]]:
    values = RandomValues(seed)
    rnd, maybe = values.rnd, values.maybe

    def make_float(low: int, high: int) -> float:
        return rnd.choice([1, -1]) * rnd.random() * 10 ** rnd.randint(low, high)

    def make_binary_double() -> float:
        choice = rnd.random()
        if choice < 0.03:
            return float("nan")
        if choice < 0.06:
            return float("inf")
        if choice < 0.09:
            return float("-inf")
        return -0.0 if choice < 0.12 else make_float(-300, 300)

    def make_timestamp(fraction: int, zone: str = "", years: Tuple[int, int] = (1, 9999)) -> str:
        return values.make_moment(*years, fraction=fraction) + zone

    rows = []
    for i in range(1, count + 1):
        rows.append(
            [
                i,
                maybe(values.make_number(1, 0)),
                maybe(values.make_number(3, 1)),
                maybe(values.make_number(10, 0)),
                maybe(values.make_number(10, 2)),
                maybe(values.make_number(15, 5)),
                maybe(values.make_number(18, 0)),
                maybe(values.make_number(19, 0)),
                maybe(values.make_number(30, 15)),
                maybe(values.make_number(38, 0)),
                maybe(values.make_number(38, 10)),
                maybe(values.make_number(10, 10)),
                maybe(values.make_number(20, 5)),
                maybe(str(rnd.randint(-99999, 99999) * 100)),
                maybe(values.make_number(29, 9)),
                maybe(rnd.randint(-(2**63), 2**63 - 1)),
                maybe(make_float(-100, 100)),
                maybe(make_float(-50, 50)),
                maybe(struct.unpack("f", struct.pack("f", rnd.random() * 1e6))[0]),
                maybe(make_binary_double()),
                maybe(values.make_text(8, "abc ")),
                maybe(values.make_text(8, "ążó ")),
                maybe(values.make_text(60)),
                maybe(values.make_text(60)),
                maybe(values.make_text(5000)),
                maybe(values.make_text(3000)),
                maybe(values.make_bytes(rnd.randint(1, 3000))),
                maybe(values.make_bytes(rnd.randint(1, 32))),
                maybe(datetime.fromisoformat(make_timestamp(0))),
                maybe(make_timestamp(0)),
                maybe(make_timestamp(3)),
                maybe(make_timestamp(6)),
                maybe(make_timestamp(9)),
                maybe(make_timestamp(6, values.make_offset(), (1901, 2099))),
                maybe(make_timestamp(9, values.make_offset(), (1901, 2099))),
                maybe(make_timestamp(6, " " + rnd.choice(REGIONS), (1901, 2099))),
                maybe(make_timestamp(6, values.make_offset(), (1901, 2099))),
                maybe(rnd.random() < 0.5),
            ]
        )
    return rows


def insert_oracle_fuzz_rows(oracle_db: Any, table: str, count: int, seed: int) -> None:
    """Fills `table` created with `ORACLE_FUZZ_COLUMNS` with random values."""
    import oracledb

    full_name = f"{oracle_db.schema}.{table}"
    connection = oracle_db.engine.raw_connection()
    try:
        cursor = connection.cursor()
        cursor.execute(
            "SELECT column_name FROM user_tab_columns"
            f" WHERE table_name = '{table.upper()}' ORDER BY column_id"
        )
        names = [row[0] for row in cursor]
        zoned = {"TSTZ", "TSTZ9", "TSLTZ"}
        placeholders = []
        for position, name in enumerate(names, start=1):
            if name in ("TS0", "TS3", "TS6", "TS9"):
                placeholders.append(f"to_timestamp(:{position}, 'YYYY-MM-DD HH24:MI:SS.FF9')")
            elif name in zoned or name == "TSTZ_NAMED":
                zone = "TZR" if name == "TSTZ_NAMED" else "TZH:TZM"
                placeholders.append(
                    f"to_timestamp_tz(:{position}, 'YYYY-MM-DD HH24:MI:SS.FF9 {zone}')"
                )
            else:
                placeholders.append(f":{position}")
        cursor.setinputsizes(
            *[
                (
                    oracledb.DB_TYPE_BINARY_DOUBLE
                    if name == "BD"
                    else oracledb.DB_TYPE_BINARY_FLOAT if name == "BF" else None
                )
                for name in names
            ]
        )
        # numbers as text, no digit is lost on the way in
        batch = [
            [row[0]]
            + [
                str(value) if isinstance(value, int) and not isinstance(value, bool) else value
                for value in row[1:]
            ]
            for row in make_oracle_fuzz_rows(count, seed)
        ]
        cursor.executemany(f"INSERT INTO {full_name} VALUES ({', '.join(placeholders)})", batch)
        connection.commit()
    finally:
        connection.close()


MSSQL_FUZZ_COLUMNS: List[Tuple[str, str, str]] = [
    ("tiny", "tinyint", "?"),
    ("small", "smallint", "?"),
    ("int_", "int", "?"),
    ("big", "bigint", "?"),
    ("real_", "real", "?"),
    ("flt", "float", "?"),
    ("flt24", "float(24)", "?"),
    ("d1", "decimal(1,0)", "?"),
    ("d5_2", "decimal(5,2)", "?"),
    ("d10_2", "decimal(10,2)", "?"),
    ("d18_6", "decimal(18,6)", "?"),
    ("d28_10", "decimal(28,10)", "?"),
    ("d38", "decimal(38,0)", "?"),
    ("d38_20", "decimal(38,20)", "?"),
    ("num", "numeric(12,4)", "?"),
    ("money_", "money", "?"),
    ("smoney", "smallmoney", "?"),
    ("bit_", "bit", "?"),
    ("ch", "char(10)", "?"),
    ("vc", "varchar(60)", "?"),
    ("vcmax", "varchar(max)", "?"),
    ("nch", "nchar(24)", "?"),
    ("nvc", "nvarchar(200)", "?"),
    ("nvcmax", "nvarchar(max)", "?"),
    ("bin", "binary(16)", "?"),
    ("vbin", "varbinary(64)", "?"),
    ("vbinmax", "varbinary(max)", "?"),
    ("dt", "date", "CAST(? AS date)"),
    ("t0", "time(0)", "CAST(? AS time(0))"),
    ("t3", "time(3)", "CAST(? AS time(3))"),
    ("t7", "time(7)", "CAST(? AS time(7))"),
    ("dtm", "datetime", "CAST(? AS datetime)"),
    ("sdt", "smalldatetime", "CAST(? AS smalldatetime)"),
    ("dt2_0", "datetime2(0)", "CAST(? AS datetime2(0))"),
    ("dt2_3", "datetime2(3)", "CAST(? AS datetime2(3))"),
    ("dt2_6", "datetime2(6)", "CAST(? AS datetime2(6))"),
    ("dt2_7", "datetime2(7)", "CAST(? AS datetime2(7))"),
    ("dto0", "datetimeoffset(0)", "CAST(? AS datetimeoffset(0))"),
    ("dto7", "datetimeoffset(7)", "CAST(? AS datetimeoffset(7))"),
    ("uid", "uniqueidentifier", "CAST(? AS uniqueidentifier)"),
    ("xml_", "xml", "CAST(? AS xml)"),
]


def make_mssql_fuzz_rows(count: int, seed: int) -> List[List[Any]]:
    values = RandomValues(seed)
    rnd, maybe = values.rnd, values.maybe

    def make_float(low: int, high: int) -> float:
        return rnd.choice([1, -1]) * rnd.random() * 10 ** rnd.randint(low, high)

    rows = []
    for i in range(1, count + 1):
        guid = "%08X-%04X-%04X-%04X-%012X" % (
            rnd.getrandbits(32),
            rnd.getrandbits(16),
            rnd.getrandbits(16),
            rnd.getrandbits(16),
            rnd.getrandbits(48),
        )
        rows.append(
            [
                i,
                maybe(rnd.randint(0, 255)),
                maybe(rnd.randint(-32768, 32767)),
                maybe(rnd.randint(-(2**31), 2**31 - 1)),
                maybe(str(rnd.randint(-(2**63), 2**63 - 1))),
                maybe(rnd.uniform(-1e6, 1e6)),
                maybe(make_float(-100, 100)),
                maybe(rnd.uniform(-1e6, 1e6)),
                maybe(values.make_number(1, 0)),
                maybe(values.make_number(5, 2)),
                maybe(values.make_number(10, 2)),
                maybe(values.make_number(18, 6)),
                maybe(values.make_number(28, 10)),
                maybe(values.make_number(38, 0)),
                maybe(values.make_number(38, 20)),
                maybe(values.make_number(12, 4)),
                maybe(values.make_number(18, 4)),
                maybe(values.make_number(9, 4)),
                maybe(rnd.random() < 0.5),
                maybe(values.make_text(10, ASCII_ALPHABET)),
                maybe(values.make_text(60, ASCII_ALPHABET)),
                # MAX types over 8000 bytes are fetched as LOBs
                maybe(values.make_text(9000, ASCII_ALPHABET)),
                maybe(values.make_text(10)),
                maybe(values.make_text(60)),
                maybe(values.make_text(5000)),
                maybe(values.make_bytes(16)),
                maybe(values.make_bytes(rnd.randint(1, 64))),
                maybe(values.make_bytes(rnd.randint(1, 3000))),
                maybe(values.make_moment(1, 9999, 0).split(" ")[0]),
                maybe(values.make_moment(1, 9999, 0).split(" ")[1]),
                maybe(values.make_moment(1, 9999, 3).split(" ")[1]),
                maybe(values.make_moment(1, 9999, 7).split(" ")[1]),
                maybe(values.make_moment(1753, 9999, 3)),
                maybe(values.make_moment(1900, 2078, 0)),
                maybe(values.make_moment(1, 9999, 0)),
                maybe(values.make_moment(1, 9999, 3)),
                maybe(values.make_moment(1, 9999, 6)),
                maybe(values.make_moment(1, 9999, 7)),
                maybe(values.make_moment(1901, 2099, 0) + values.make_offset()),
                maybe(values.make_moment(1901, 2099, 7) + values.make_offset()),
                maybe(guid),
                maybe(
                    f'<a id="{i}"><b>{values.make_text(8, ASCII_ALPHABET)}</b></a>'.replace("&", "")
                ),
            ]
        )
    return rows


def create_mssql_fuzz_table(
    mssql_db: Any, table: str, count: int, seed: int, null_rows: int = 0
) -> None:
    """Creates `table` in the schema of `mssql_db` filled with random values.

    The first `null_rows` rows have only NULL values.
    """
    ddl = ", ".join(f"{name} {sql_type}" for name, sql_type, _ in MSSQL_FUZZ_COLUMNS)
    expressions = ", ".join(expression for _, _, expression in MSSQL_FUZZ_COLUMNS)
    full_name = f"{mssql_db.schema}.{table}"
    connection = mssql_db.engine.raw_connection()
    try:
        cursor = connection.cursor()
        cursor.execute(f"CREATE TABLE {full_name} (id int NOT NULL PRIMARY KEY, {ddl})")
        for row in make_mssql_fuzz_rows(count, seed):
            if row[0] <= null_rows:
                row = [row[0]] + [None] * (len(row) - 1)
            cursor.execute(f"INSERT INTO {full_name} VALUES (?, {expressions})", row)
        connection.commit()
    finally:
        connection.close()


def read_arrow_batches(
    source_db: Any,
    table: str,
    native: bool = True,
    engine: Any = None,
    backend_kwargs: Optional[Dict[str, Any]] = None,
    columns: Optional[Dict[str, Any]] = None,
    timestamp_precision: Optional[int] = None,
    **kwargs: Any,
) -> List[Any]:
    """Arrow batches of `table` in `source_db` read from the driver or converted from rows.

    `columns` are user hints, `timestamp_precision` is the precision of the destination.
    """
    from dlt.sources.sql_database import sql_table

    resource = sql_table(
        credentials=engine or source_db.credentials,
        table=table,
        schema=source_db.schema,
        backend="pyarrow",
        backend_kwargs={**(backend_kwargs or {}), "native_arrow": native},
        **kwargs,
    )
    if columns:
        resource.apply_hints(columns=columns)
    caps = DestinationCapabilitiesContext.generic_capabilities()
    if timestamp_precision is not None:
        caps.timestamp_precision = timestamp_precision
    with Container().injectable_context(caps):
        return [item for item in resource if isinstance(item, pa.Table)]


def is_same_value(native: Any, regular: Any, same_type: bool = True) -> bool:
    """Equal including NaN and the sign of zero, and with `same_type` the same Python type."""
    if isinstance(native, float) and isinstance(regular, float):
        if math.isnan(native) or math.isnan(regular):
            return math.isnan(native) and math.isnan(regular)
        return native == regular and math.copysign(1, native) == math.copysign(1, regular)
    return native == regular and (not same_type or type(native) is type(regular))


def assert_same_batches(native: List[Any], regular: List[Any], same_types: bool = True) -> None:
    """Asserts that each native batch equals the regular batch at the same position."""
    assert len(native) == len(regular)
    for native_batch, regular_batch in zip(native, regular):
        assert_same_arrow(native_batch, regular_batch, same_types)


def assert_same_arrow(native: Any, regular: Any, same_types: bool = True) -> None:
    """Asserts that tables have the same columns, nullability and every value.

    Pass `same_types=False` for the `minimal` reflection level: native batches have the types of
    the driver and rows the types of Python values.
    """
    assert native.column_names == regular.column_names
    assert native.num_rows == regular.num_rows
    differences: Dict[str, str] = {}
    for name in regular.column_names:
        native_field, regular_field = native.schema.field(name), regular.schema.field(name)
        if same_types and native_field.type != regular_field.type:
            differences[name] = f"type regular={regular_field.type} native={native_field.type}"
        elif native_field.nullable != regular_field.nullable:
            differences[name] = (
                f"nullable regular={regular_field.nullable} native={native_field.nullable}"
            )
        else:
            for row_id, (native_value, regular_value) in enumerate(
                zip(native[name].to_pylist(), regular[name].to_pylist()), start=1
            ):
                if not is_same_value(native_value, regular_value, same_types):
                    differences[name] = (
                        f"row {row_id} regular={str(regular_value)[:50]!r}"
                        f" native={str(native_value)[:50]!r}"
                    )
                    break
    if differences:
        pytest.fail(
            "native Arrow differs from regular Arrow: "
            + "; ".join(f"{name}: {difference}" for name, difference in differences.items())
        )
