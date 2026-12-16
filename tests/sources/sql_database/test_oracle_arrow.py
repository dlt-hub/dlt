import random
from decimal import Decimal
from typing import Any, List, Optional

import pytest

pytest.importorskip("sqlalchemy")

from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.sources.sql_database.oracle_arrow import convert_number_text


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
