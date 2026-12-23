from typing import Optional, Tuple

import pytest
from dlt.common import Decimal
from dlt.common.arithmetics import (
    numeric_default_context,
    numeric_default_quantize,
    resolve_decimal_precision,
    Inexact,
)


@pytest.mark.parametrize(
    "precision,scale,default_precision,expected",
    [
        pytest.param(10, 2, (38, 9), (10, 2), id="precision-and-scale"),
        pytest.param(10, None, (38, 9), (10, 0), id="precision-only-zero-scale"),
        pytest.param(None, 2, (38, 9), (38, 9), id="lone-scale-ignored"),
        pytest.param(None, None, (38, 9), (38, 9), id="default"),
        pytest.param(None, None, None, None, id="no-default"),
        pytest.param(10, None, None, (10, 0), id="precision-without-default"),
    ],
)
def test_resolve_decimal_precision(
    precision: Optional[int],
    scale: Optional[int],
    default_precision: Optional[Tuple[int, int]],
    expected: Optional[Tuple[int, int]],
) -> None:
    assert resolve_decimal_precision(precision, scale, default_precision) == expected


def test_default_numeric_quantize() -> None:
    with numeric_default_context():
        scale_18 = Decimal("0.532701078956217708")
        # 9 digits scale and round up
        assert numeric_default_quantize(scale_18) == Decimal("0.532701079")
        assert str(numeric_default_quantize(scale_18)) == "0.532701079"

        # 9 digits and round up (HALF UP is default)
        scale_18 = Decimal("0.5327010785")
        assert str(numeric_default_quantize(scale_18)) == "0.532701079"

        # 9 digits and round down
        scale_18 = Decimal("0.5327010784")
        assert str(numeric_default_quantize(scale_18)) == "0.532701078"

        # less than 0 digits
        scale_5 = Decimal("0.4")
        assert str(numeric_default_quantize(scale_5)) == "0.400000000"


def test_numeric_context() -> None:
    # we reach (38,9) numeric
    with numeric_default_context():
        v = Decimal(10**29 - 1) + Decimal("0.532701079")
        assert str(v) == "99999999999999999999999999999.532701079"
        assert numeric_default_quantize(v) == v


def test_default_python_context() -> None:
    # the original python precision is 28 and no inexact
    v = Decimal(10**27 - 1) + Decimal("0.5432701079")
    assert str(v) == "999999999999999999999999999.5"


def test_numer_context_inexact() -> None:
    with numeric_default_context(precision=4):
        # this will pass
        Decimal("1.001").normalize()
        with pytest.raises(Inexact):
            Decimal("1.0001").normalize()
