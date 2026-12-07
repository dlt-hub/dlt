import decimal  # noqa: I251
from contextlib import contextmanager
from typing import Iterator, Optional, Tuple
from decimal import (  # noqa: I251
    ROUND_HALF_UP,
    Decimal,
    Inexact,
    DivisionByZero,
    DefaultContext,
    InvalidOperation,
    localcontext,
    Context,
    Subnormal,
    ConversionSyntax,
)


DEFAULT_NUMERIC_PRECISION = 38
DEFAULT_NUMERIC_SCALE = 9
NUMERIC_DEFAULT_QUANTIZER = Decimal("1." + "0" * DEFAULT_NUMERIC_SCALE)


def resolve_decimal_precision(
    precision: Optional[int],
    scale: Optional[int],
    default_precision: Optional[Tuple[int, int]],
) -> Optional[Tuple[int, int]]:
    """Resolve precision and scale of a decimal like SQL does.

    Scale defaults to 0. A scale without precision is ignored and `default_precision` is used.

    Args:
        precision (Optional[int]): Precision hint of the column.
        scale (Optional[int]): Scale hint of the column.
        default_precision (Optional[Tuple[int, int]]): Default precision and scale of the
            destination.

    Returns:
        Optional[Tuple[int, int]]: Precision and scale, `None` when precision is missing and
            there is no default.
    """
    if precision is None:
        return default_precision
    return precision, scale if scale is not None else 0


def default_context(c: Context, precision: int) -> Context:
    c.rounding = ROUND_HALF_UP
    # prevent NaN to be returned
    c.traps[InvalidOperation] = True
    # prevent Inf to be returned
    c.traps[DivisionByZero] = True
    # force exact operations - prevents unknown rounding
    c.traps[Inexact] = True
    c.traps[Subnormal] = True
    # use 128 bit precision which is default in most databases (DEFAULT_NUMERIC_PRECISION)
    c.prec = precision

    return c


@contextmanager
def numeric_default_context(precision: int = DEFAULT_NUMERIC_PRECISION) -> Iterator[Context]:
    with localcontext() as c:
        yield default_context(c, precision)


def numeric_default_quantize(v: Decimal) -> Decimal:
    if v == 0:
        return v
    c = decimal.getcontext().copy()
    c.traps[Inexact] = False
    return v.quantize(NUMERIC_DEFAULT_QUANTIZER, context=c)
