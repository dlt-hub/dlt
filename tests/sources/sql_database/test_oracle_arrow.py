import random
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, List, Optional

import pytest

pytest.importorskip("sqlalchemy")

from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.libs.sql_alchemy import sa
from dlt.sources.sql_database import NativeArrowNotAvailable
from dlt.sources.sql_database.oracle_arrow import OracleArrowReader, convert_number_text


def parse_numbers(numbers: List[Optional[str]]) -> List[Optional[Decimal]]:
    return [None if n is None else Decimal(format(Decimal(n), "f")) for n in numbers]


def make_number_text(rng: random.Random, max_integer_digits: int, max_scale: int) -> str:
    """Number in the `TM9` format: no leading zero, no trailing zeros in the fraction."""
    integer = str(rng.randrange(10 ** rng.randint(0, max_integer_digits)))
    scale = rng.randint(0, max_scale)
    fraction = str(rng.randrange(10**scale)).zfill(scale).rstrip("0") if scale else ""
    if not fraction:
        return rng.choice(["", "-"]) + integer if integer != "0" else "0"
    return rng.choice(["", "-"]) + integer.lstrip("0") + "." + fraction


@pytest.mark.parametrize(
    "max_integer_digits,max_scale",
    [(1, 0), (38, 0), (1, 30), (10, 5), (28, 10), (30, 30), (40, 36)],
    ids=lambda digits: str(digits),
)
def test_convert_number_text_is_exact(max_integer_digits: int, max_scale: int) -> None:
    rng = random.Random(f"{max_integer_digits}-{max_scale}")
    batches: List[List[Optional[str]]] = [
        [
            None if rng.random() < 0.2 else make_number_text(rng, max_integer_digits, max_scale)
            for _ in range(rng.randint(1, 20))
        ]
        + ["0"]
        for _ in range(200)
    ]

    for batch in batches:
        scale = max(len(n.partition(".")[2]) for n in batch if n)
        for text_type in (pa.string(), pa.large_string()):
            # sliced and chunked like the batches of a driver may be
            column = pa.chunked_array([pa.array(["7", *batch[:3]], text_type)[1:], batch[3:]])
            converted = convert_number_text(column)

            assert converted.to_pylist() == parse_numbers(batch)
            assert converted.type.scale == scale
            assert converted.type.precision in (38, 76)


@pytest.mark.parametrize(
    "numbers,arrow_type",
    [
        ([None, None], pa.null()),
        (["0", None], pa.decimal128(38, 0)),
        (["-.5", "100", None], pa.decimal128(38, 1)),
        (["9" * 38, "1.5"], pa.decimal256(76, 1)),
        (["9" * 76], pa.decimal256(76, 0)),
        # arrow has no decimal for these numbers, the text is returned
        (["9" * 77], pa.string()),
        (["9" * 64, "." + "1" * 63], pa.string()),
        (["1.0E+125", "2.5"], pa.string()),
        (["1.0E-130", None, "-12.5"], pa.string()),
    ],
    ids=[
        "null",
        "zero",
        "fraction",
        "over-38-digits-combined",
        "76-digits",
        "77-digits",
        "over-76-digits-combined",
        "large-exponent",
        "small-exponent",
    ],
)
def test_convert_number_text_edge_cases(numbers: List[Optional[str]], arrow_type: Any) -> None:
    converted = convert_number_text(pa.chunked_array([pa.array(numbers, pa.string())]))

    assert converted.type == arrow_type
    values = [None if v is None else Decimal(v) for v in converted.to_pylist()]
    assert values == parse_numbers(numbers)


VALUES_TABLE = sa.Table(
    "values",
    sa.MetaData(),
    sa.Column("raw", sa.LargeBinary),
    sa.Column("ts", sa.DateTime),
    sa.Column("number", sa.Float),
    sa.Column("national", sa.NVARCHAR(10)),
    sa.Column("name", sa.String(10)),
)


def make_oracle_reader() -> OracleArrowReader:
    loader: Any = SimpleNamespace(compile_query=lambda query: "compiled")
    return OracleArrowReader(loader)


@pytest.mark.parametrize("in_list", [False, True], ids=["value", "in-list"])
@pytest.mark.parametrize(
    "column,value,is_exact",
    [
        ("raw", b"PQ", False),
        ("ts", datetime(2024, 1, 1, tzinfo=timezone.utc), False),
        ("ts", datetime(2024, 1, 1), True),
        ("number", float("nan"), False),
        ("number", 0.1, True),
        ("national", "zażółć", False),
        ("national", "abc", True),
        ("name", "zażółć", True),
        ("name", None, True),
    ],
    ids=[
        "bytes",
        "aware-datetime",
        "naive-datetime",
        "nan",
        "float",
        "national-text",
        "ascii-national-text",
        "text",
        "null",
    ],
)
def test_query_without_exact_literals_is_refused(
    column: str, value: Any, is_exact: bool, in_list: bool
) -> None:
    sql_column = VALUES_TABLE.c[column]
    condition = sql_column.in_([value]) if in_list else sql_column == value
    query = VALUES_TABLE.select().where(condition)

    if is_exact:
        assert make_oracle_reader()._compile_query(query) == "compiled"
    else:
        with pytest.raises(NativeArrowNotAvailable):
            make_oracle_reader()._compile_query(query)


def test_query_with_tuples_is_refused() -> None:
    columns = sa.tuple_(VALUES_TABLE.c.name, VALUES_TABLE.c.raw)
    query = VALUES_TABLE.select().where(columns.in_([("a", b"PQ")]))

    with pytest.raises(NativeArrowNotAvailable, match="tuples"):
        make_oracle_reader()._compile_query(query)


def test_old_oracledb_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("dlt.common.utils.pkg_version", lambda _: "3.3.0")

    with pytest.raises(NativeArrowNotAvailable, match="3.4.0"):
        make_oracle_reader()._prepare_query(None, VALUES_TABLE.select())
