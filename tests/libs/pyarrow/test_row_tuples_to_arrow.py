from datetime import date, datetime, timezone, time, timedelta
from uuid import UUID, uuid4
from typing import List, Tuple, Any
from zoneinfo import ZoneInfo

import pyarrow as pa
import pytest
from numpy.testing import assert_equal

from dlt.common import Decimal
from dlt.common.data_types import TDataType
from dlt.common.data_types.type_helpers import json_to_str
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.libs.pyarrow import (
    PyToArrowConversionException,
    transpose_rows_to_columns,
    convert_array_to_arrow,
    row_tuples_to_arrow,
    serialize_type,
    uuid_to_string,
)

from tests.utils import capture_dlt_logger


def _caps() -> DestinationCapabilitiesContext:
    return DestinationCapabilitiesContext().generic_capabilities()


@pytest.mark.parametrize(
    "all_unknown,leading_nulls", [(True, True), (True, False), (False, True), (False, False)]
)
def test_row_tuples_to_arrow_unknown_types(all_unknown: bool, leading_nulls: bool) -> None:
    """Test inferring data types with pyarrow"""
    rows: List[Tuple[Any, ...]] = [
        (
            1,
            "a",
            1.1,
            True,
            date.today(),
            uuid4(),
            datetime.now(timezone.utc),
            [1, 2, 3],
            Decimal("2.00001"),  # precision (38, ...) is decimal128
            Decimal(
                "2.00000000000000000000000000000000000001"
            ),  # precision (>38, ...) is decimal256
            {"foo": "bar"},
            '{"foo": "baz"}',
        ),
        (
            2,
            "b",
            2.2,
            False,
            date.today(),
            uuid4(),
            datetime.now(timezone.utc),
            [4, 5, 6],
            Decimal("3.00001"),  # precision (38, ...) is decimal128
            Decimal(
                "3.00000000000000000000000000000000000001"
            ),  # precision (>38, ...) is decimal256
            {"foo": "bar"},
            '{"foo": "baz"}',
        ),
        (
            3,
            "c",
            3.3,
            True,
            date.today(),
            uuid4(),
            datetime.now(timezone.utc),
            [7, 8, 9],
            Decimal("4.00001"),  # within default precision (38, ...) is decimal128
            Decimal(
                "4.00000000000000000000000000000000000001"
            ),  # precision (>38, ...) is decimal256
            {"foo": "bar"},
            '{"foo": "baz"}',
        ),
    ]

    # insert two rows full of None; they will be at the top of the column when inferring types
    if leading_nulls is True:
        null_row = tuple(None for _ in rows[0])
        rows.insert(0, null_row)
        rows.insert(0, null_row)

    # Some columns don't specify data type and should be inferred
    columns = {
        "int_col": {"name": "int_col", "data_type": "bigint"},
        "str_col": {"name": "str_col", "data_type": "text"},
        "float_col": {"name": "float_col"},
        "bool_col": {"name": "bool_col", "data_type": "bool"},
        "date_col": {"name": "date_col"},
        "uuid_col": {"name": "uuid_col"},
        "datetime_col": {"name": "datetime_col", "data_type": "timestamp"},
        "array_col": {"name": "array_col"},
        "decimal_col": {"name": "decimal_col"},
        "longer_decimal_col": {"name": "longer_decimal_col"},
        "mapping_col": {"name": "mapping_col", "data_type": "json"},
        "json_col": {"name": "json_col"},
    }

    if all_unknown:
        for col in columns.values():
            col.pop("data_type", None)

    # Call the function
    result = row_tuples_to_arrow(rows, _caps(), columns=columns, tz="UTC")  # type: ignore

    # Result is arrow table containing all columns in original order with correct types
    assert result.num_columns == len(columns)
    result_col_names = [f.name for f in result.schema]
    expected_names = list(columns)
    assert result_col_names == expected_names

    assert pa.types.is_int64(result[0].type)
    assert pa.types.is_string(result[1].type)
    assert pa.types.is_float64(result[2].type)
    assert pa.types.is_boolean(result[3].type)
    assert pa.types.is_date(result[4].type)
    # dlt always coerces UUIDs to canonical hyphenated string regardless of
    # whether pyarrow inferred them as string (<24) or `arrow.uuid` (>=24)
    assert pa.types.is_string(result[5].type)
    assert pa.types.is_timestamp(result[6].type)
    assert pa.types.is_list(result[7].type)
    assert pa.types.is_decimal128(result[8].type)
    assert pa.types.is_decimal256(result[9].type)
    if columns["mapping_col"].get("data_type") == "json":
        assert pa.types.is_string(result[10].type)
    else:
        assert pa.types.is_struct(result[10].type)

    assert pa.types.is_string(result[11].type)


def test_convert_to_arrow_json_is_string():
    """json data_type should be serialized to string by row_tuples_to_arrow and convert_array_to_arrow."""
    column_name = "json_col"
    columns_schema: TTableSchemaColumns = {column_name: {"name": column_name, "data_type": "json"}}
    value1 = {"foo": "bar"}
    value2 = {"foo": "baz"}
    rows = [(value1,), (value2,)]
    expected_column = [value1, value2]
    # note: json_to_str() is not equivalent to `json.dumps()` because it leaves no whitespace
    # between key and value e.g., `{"key":"value"}`
    expected_arrow_array = pa.array([json_to_str(value1), json_to_str(value2)])

    columns = transpose_rows_to_columns(rows, columns_schema)
    column = columns[column_name]
    assert_equal(columns[column_name], (expected_column))

    arrow_array = convert_array_to_arrow(
        column,
        DestinationCapabilitiesContext().generic_capabilities(),
        columns_schema[column_name],
        "UTC",
        True,
    )
    assert arrow_array.equals(expected_arrow_array)

    arrow_table = row_tuples_to_arrow(rows, _caps(), columns_schema, "UTC")
    assert pa.types.is_string(arrow_table[column_name].type)


def test_uuid_to_string_from_fixed_size_binary() -> None:
    """uuid_to_string accepts fixed_size_binary[16] and returns canonical strings."""
    uuids = [uuid4() for _ in range(5)]
    fsb = pa.array([u.bytes for u in uuids], type=pa.binary(16))

    result = uuid_to_string(fsb)

    assert pa.types.is_string(result.type)
    assert result.to_pylist() == [str(u) for u in uuids]


def _pyarrow_infers_uuid() -> bool:
    """True if `pa.array([uuid4()])` infers the `arrow.uuid` extension (pyarrow >=24)."""
    try:
        arr = pa.array([uuid4()])
    except pa.ArrowInvalid:
        return False
    return getattr(arr.type, "extension_name", None) == "arrow.uuid"


@pytest.mark.skipif(
    not _pyarrow_infers_uuid(), reason="pyarrow does not infer arrow.uuid extension at this version"
)
def test_uuid_to_string_from_arrow_uuid_extension() -> None:
    """uuid_to_string accepts the pyarrow >=24 `arrow.uuid` extension array."""
    uuids = [uuid4() for _ in range(5)]
    arr = pa.array(uuids)
    assert getattr(arr.type, "extension_name", None) == "arrow.uuid"

    result = uuid_to_string(arr)

    assert pa.types.is_string(result.type)
    assert result.to_pylist() == [str(u) for u in uuids]


def test_uuids_in_text_column_are_canonical_strings(caplog: pytest.LogCaptureFixture) -> None:
    uuids: List[Any] = [None, uuid4(), uuid4()]

    with capture_dlt_logger(caplog):
        result = convert_array_to_arrow(uuids, _caps(), {"data_type": "text"}, "UTC", True)

    assert pa.types.is_string(result.type)
    assert result.to_pylist() == [None, str(uuids[1]), str(uuids[2])]
    # no fallback is needed
    assert caplog.records == []


def test_uuid_to_string_formats_all_octets() -> None:
    values = [bytes((start + i) % 256 for i in range(16)) for start in range(256)]

    result = uuid_to_string(pa.array(values, type=pa.binary(16)))

    assert result.to_pylist() == [str(UUID(bytes=value)) for value in values]


@pytest.mark.parametrize("values", [[], [None, None]], ids=["empty", "all-null"])
def test_uuid_to_string_without_values(values: List[None]) -> None:
    result = uuid_to_string(pa.array(values, type=pa.binary(16)))

    assert result.type == pa.string()
    assert result.to_pylist() == values


def test_uuid_to_string_preserves_nulls() -> None:
    """Null entries survive."""
    uuids: List[Any] = [uuid4(), None, uuid4(), None, uuid4()]
    fsb = pa.array([u.bytes if u is not None else None for u in uuids], type=pa.binary(16))

    result = uuid_to_string(fsb)

    expected = [str(u) if u is not None else None for u in uuids]
    assert result.to_pylist() == expected


def test_uuid_to_string_handles_sliced_array() -> None:
    """Sliced inputs (`storage.offset != 0`) yield correctly aligned strings."""
    uuids: List[Any] = [uuid4(), None, uuid4(), uuid4(), None, uuid4()]
    fsb = pa.array([u.bytes if u is not None else None for u in uuids], type=pa.binary(16))

    # slice that starts past offset 0 and skips the tail — exercises both the
    # data-buffer offset and the bit-packed validity offset
    sliced = fsb.slice(2, 3)
    assert sliced.offset != 0

    result = uuid_to_string(sliced)

    expected = [str(u) if u is not None else None for u in uuids[2:5]]
    assert result.to_pylist() == expected


def test_convert_uuid_is_string() -> None:
    """convert_array_to_arrow yields a string array for UUID columns regardless of pyarrow version."""
    column_name = "uuid_col"
    columns_schema: TTableSchemaColumns = {column_name: {"name": column_name}}
    uuids = [uuid4(), uuid4(), uuid4()]
    rows = [(u,) for u in uuids]

    columns = transpose_rows_to_columns(rows, columns_schema)
    arrow_array = convert_array_to_arrow(
        columns[column_name],
        DestinationCapabilitiesContext().generic_capabilities(),
        columns_schema[column_name],
        "UTC",
        True,
    )

    assert pa.types.is_string(arrow_array.type)
    assert arrow_array.to_pylist() == [str(u) for u in uuids]

    # round-trip through row_tuples_to_arrow as well
    arrow_table = row_tuples_to_arrow(rows, _caps(), columns_schema, "UTC")
    assert pa.types.is_string(arrow_table[column_name].type)
    assert arrow_table[column_name].to_pylist() == [str(u) for u in uuids]


def test_convert_to_arrow_null_column_is_not_removed():
    column_name = "null_col"
    columns_schema: TTableSchemaColumns = {
        "int_col": {"name": "int_col"},
        column_name: {"name": column_name},
    }
    rows = [(1, None), (2, None)]

    columns = transpose_rows_to_columns(rows, columns_schema)
    arrow_array = convert_array_to_arrow(
        columns[column_name],
        DestinationCapabilitiesContext().generic_capabilities(),
        columns_schema[column_name],
        "UTC",
        True,
    )
    assert pa.types.is_null(arrow_array.type)

    arrow_table = row_tuples_to_arrow(rows, _caps(), columns_schema, "UTC")
    assert len(arrow_table.schema) == 2
    assert column_name in arrow_table.schema.names


def test_convert_to_arrow_null_column_with_data_type_is_not_removed():
    column_name = "null_col"
    columns_schema: TTableSchemaColumns = {
        "int_col": {"name": "int_col"},
        column_name: {"name": column_name, "data_type": "text"},
    }
    rows = [(1, None), (2, None)]

    columns = transpose_rows_to_columns(rows, columns_schema)
    arrow_array = convert_array_to_arrow(
        columns[column_name],
        DestinationCapabilitiesContext().generic_capabilities(),
        columns_schema[column_name],
        "UTC",
        True,
    )
    assert not pa.types.is_null(arrow_array.type)
    assert pa.types.is_string(arrow_array.type)

    arrow_table = row_tuples_to_arrow(rows, _caps(), columns_schema, "UTC")
    assert len(arrow_table.schema) == 2
    assert column_name in arrow_table.schema.names


def test_convert_to_arrow_cast_string_to_decimal():
    column_name = "decimal_col"
    columns_schema: TTableSchemaColumns = {
        column_name: {"name": column_name, "data_type": "decimal"}
    }
    rows = [("2.00001",), (None,), ("3.00001",)]

    columns = transpose_rows_to_columns(rows, columns_schema)
    arrow_array = convert_array_to_arrow(
        columns[column_name],
        DestinationCapabilitiesContext().generic_capabilities(),
        columns_schema[column_name],
        "UTC",
        True,
    )
    assert pa.types.is_decimal128(arrow_array.type)

    arrow_table = row_tuples_to_arrow(rows, _caps(), columns_schema, "UTC")
    assert pa.types.is_decimal128(arrow_table[column_name].type)


def test_convert_to_arrow_cast_float_to_decimal():
    column_name = "decimal_col"
    columns_schema: TTableSchemaColumns = {
        column_name: {"name": column_name, "data_type": "decimal"}
    }
    rows = [(2.00001,), (None,), (3.00001,)]

    columns = transpose_rows_to_columns(rows, columns_schema)
    arrow_array = convert_array_to_arrow(
        columns[column_name],
        DestinationCapabilitiesContext().generic_capabilities(),
        columns_schema[column_name],
        "UTC",
        True,
    )
    assert pa.types.is_decimal128(arrow_array.type)

    arrow_table = row_tuples_to_arrow(rows, _caps(), columns_schema, "UTC")
    assert pa.types.is_decimal128(arrow_table[column_name].type)


def test_row_tuples_to_arrow_error_for_decimals() -> None:
    """Decimals are represented by precision and scale. In pyarrow, decimals are represented as strings.

    precision: the number of significant digits; default=38, which is a 128 bytes decimal
    scale: the number of decimal digitsl; default=9

    Currently, dlt has 3 behaviors when converting data to pyarrow:
    - pyarrow: pyarrow sets the precision, scale, and type (decimal128 vs. decimal256) based on the Python object
    - destination: dlt applies the destination's settings, default is (38, 9)
    - user: dlt applies the user specified decimal settings
    """
    # the test assumes the following default values
    DEFAULT_PRECISION, DEFAULT_SCALE = (
        DestinationCapabilitiesContext().generic_capabilities().decimal_precision
    )
    assert DEFAULT_PRECISION == 38
    assert DEFAULT_SCALE == 9

    col_name = "decimal_col"
    base_column: TTableSchemaColumns = {col_name: {"name": col_name}}
    column_with_data_type: TTableSchemaColumns = {
        col_name: {"name": col_name, "data_type": "decimal"}
    }
    column_with_precision: TTableSchemaColumns = {
        col_name: {"name": col_name, "data_type": "decimal", "precision": 20}
    }
    column_with_scale: TTableSchemaColumns = {
        col_name: {"name": col_name, "data_type": "decimal", "scale": 10}
    }
    column_with_precision_and_scale: TTableSchemaColumns = {
        col_name: {"name": col_name, "data_type": "decimal", "precision": 22, "scale": 11}
    }

    # decimal scale 7, within default (38, 9)
    decimal_scale_7 = Decimal("2.0000001")

    # if data_type is None, pyarrow infers precision and scale
    arrow_table = row_tuples_to_arrow(
        [[None], [decimal_scale_7]], _caps(), columns=base_column, tz="UTC"
    )
    arrow_field_type = arrow_table[col_name].type
    assert pa.types.is_decimal128(arrow_field_type)
    assert arrow_field_type.precision == 8
    assert arrow_field_type.scale == 7

    # data_type="decimal" and destination defaults
    arrow_table = row_tuples_to_arrow(
        [[None], [decimal_scale_7]], _caps(), columns=column_with_data_type, tz="UTC"
    )
    arrow_field_type = arrow_table[col_name].type
    assert pa.types.is_decimal128(arrow_field_type)
    assert arrow_field_type.precision == 38
    assert arrow_field_type.scale == DEFAULT_SCALE

    # data_type="decimal" and precision specified; scale defaults to 0
    with pytest.raises(PyToArrowConversionException):
        row_tuples_to_arrow(
            [[None], [decimal_scale_7]], _caps(), columns=column_with_precision, tz="UTC"
        )

    # data_type="decimal" and scale specified; if precision is None, default to destination capabilities
    arrow_table = row_tuples_to_arrow(
        [[None], [decimal_scale_7]], _caps(), columns=column_with_scale, tz="UTC"
    )
    arrow_field_type = arrow_table[col_name].type
    assert pa.types.is_decimal128(arrow_field_type)
    assert arrow_field_type.precision == DEFAULT_PRECISION
    assert arrow_field_type.scale == DEFAULT_SCALE

    # if data_type="decimal" and precision and scale are set, use specified settings
    arrow_table = row_tuples_to_arrow(
        [[None], [decimal_scale_7]], _caps(), columns=column_with_precision_and_scale, tz="UTC"
    )
    arrow_field_type = arrow_table[col_name].type
    assert pa.types.is_decimal128(arrow_field_type)
    assert arrow_field_type.precision == column_with_precision_and_scale[col_name]["precision"]
    assert arrow_field_type.scale == column_with_precision_and_scale[col_name]["scale"]

    # decimal scale 10, outside default (38, 9)
    decimal_scale_10 = Decimal("2.0000000001")

    # if data_type is None, pyarrow accommodates precision/scale outside destination values
    arrow_table = row_tuples_to_arrow(
        [[None], [decimal_scale_10]], _caps(), columns=base_column, tz="UTC"
    )
    arrow_field_type = arrow_table[col_name].type
    assert pa.types.is_decimal128(arrow_field_type)
    assert arrow_field_type.precision == 11
    assert arrow_field_type.scale == 10

    # if `data_type="decimal"`, but data is outside of destination (38, 9) raise error
    with pytest.raises(PyToArrowConversionException):
        arrow_table = row_tuples_to_arrow(
            [[None], [decimal_scale_10]], _caps(), columns=column_with_data_type, tz="UTC"
        )

    # setting sufficient precision and scale explicitly prevents the error
    arrow_table = row_tuples_to_arrow(
        [[None], [decimal_scale_10]], _caps(), columns=column_with_precision_and_scale, tz="UTC"
    )
    arrow_field_type = arrow_table[col_name].type
    assert pa.types.is_decimal128(arrow_field_type)
    assert arrow_field_type.precision == column_with_precision_and_scale[col_name]["precision"]
    assert arrow_field_type.scale == column_with_precision_and_scale[col_name]["scale"]


@pytest.mark.parametrize(
    "value_kind,aware_input",
    [
        ("string", "naive"),
        ("string", "aware"),
        ("datetime", "naive"),
        ("datetime", "aware"),
    ],
    ids=[
        "string-naive",
        "string-aware",
        "datetime-naive",
        "datetime-aware",
    ],
)
@pytest.mark.parametrize(
    "tz_hint",
    [False, True, None],
    ids=["tz_false", "tz_true", "tz_none"],
)
def test_row_tuples_to_arrow_various_timestamps(
    value_kind: str, aware_input: str, tz_hint: Any
) -> None:
    """verify timestamp parsing from strings and datetime with different timezone hints.

    Args:
        value_kind: whether to use string or datetime values in rows.
        aware_input: whether input values include timezone info.
        tz_hint: column schema timezone flag (False, True, or None).
    """
    # prepare two sample timestamps
    v1: Any
    v2: Any
    if value_kind == "string":
        if aware_input == "aware":
            # include explicit timezone in the string
            v1 = "2024-01-01T12:34:56.123456Z"
            v2 = "2024-12-31T23:59:59.654321+00:00"
        else:
            # naive iso8601 strings without timezone
            v1 = "2024-01-01T12:34:56.123456"
            v2 = "2024-12-31T23:59:59.654321"
    else:
        if aware_input == "aware":
            v1 = datetime(2024, 1, 1, 12, 34, 56, 123456, tzinfo=timezone.utc)
            v2 = datetime(2024, 12, 31, 23, 59, 59, 654321, tzinfo=timezone.utc)
        else:
            v1 = datetime(2024, 1, 1, 12, 34, 56, 123456)
            v2 = datetime(2024, 12, 31, 23, 59, 59, 654321)

    rows = [(v1,), (None,), (v2,)]

    columns: TTableSchemaColumns = {
        "ts": {
            "name": "ts",
            "data_type": "timestamp",
        }
    }
    if tz_hint is not None:
        # explicitly test False, True and None for timezone behavior
        columns["ts"]["timezone"] = tz_hint

    # convert and validate
    tbl = row_tuples_to_arrow(rows, _caps(), columns=columns, tz="UTC")
    assert tbl.num_columns == 1
    assert tbl.num_rows == 3

    col_type = tbl["ts"].type
    assert pa.types.is_timestamp(col_type)
    # default precision is 6 -> microseconds
    assert col_type.unit == "us"
    # timezone hint controls tz metadata
    expected_tz = None if tz_hint is False else "UTC"
    assert col_type.tz == expected_tz


@pytest.mark.parametrize("tz", ["UTC", "Europe/Berlin", "Asia/Kolkata"])
def test_row_tuples_to_arrow_timestamp_tz_argument(tz: str) -> None:
    """An aware input keeps its instant, a naive one is read in `tz`."""
    columns: TTableSchemaColumns = {"ts": {"name": "ts", "data_type": "timestamp"}}
    instant = datetime(2024, 1, 15, 23, 30, tzinfo=timezone.utc)
    aware_values = ["2024-01-15T23:30:00+00:00", instant]
    naive_values = ["2024-01-15T23:30:00", datetime(2024, 1, 15, 23, 30)]

    for value in aware_values:
        tbl = row_tuples_to_arrow([(value,)], _caps(), columns=columns, tz=tz)
        assert tbl["ts"].type == pa.timestamp("us", tz=tz), value
        assert tbl["ts"][0].as_py() == instant, value

    # the wall clock is kept and the instant moves with the zone
    for value in naive_values:
        tbl = row_tuples_to_arrow([(value,)], _caps(), columns=columns, tz=tz)
        assert tbl["ts"].type == pa.timestamp("us", tz=tz), value
        assert tbl["ts"][0].as_py() == datetime(2024, 1, 15, 23, 30, tzinfo=ZoneInfo(tz)), value

    # a `timezone=False` column is naive, holding the wall clock in `tz`
    columns["ts"]["timezone"] = False
    for value in naive_values:
        tbl = row_tuples_to_arrow([(value,)], _caps(), columns=columns, tz=tz)
        assert tbl["ts"].type == pa.timestamp("us")
        assert tbl["ts"][0].as_py() == datetime(2024, 1, 15, 23, 30), value

    # an aware value is converted to `tz` before the zone is dropped
    local_wall_clock = instant.astimezone(ZoneInfo(tz)).replace(tzinfo=None)
    for value in aware_values:
        tbl = row_tuples_to_arrow([(value,)], _caps(), columns=columns, tz=tz)
        assert tbl["ts"].type == pa.timestamp("us")
        assert tbl["ts"][0].as_py() == local_wall_clock, value


def test_row_tuples_to_arrow_pandas_ns_downcasts_to_us() -> None:
    """pandas nanosecond precision timestamps are cast to microseconds (precision=6).

    this ensures that high precision inputs do not exceed the destination default precision.
    """
    pd = pytest.importorskip("pandas")

    # create pandas timestamps with nanosecond precision
    ts1 = pd.Timestamp("2024-01-01T12:34:56.123456789Z")
    ts2 = pd.Timestamp("2024-01-01T12:34:57.987654321Z")

    rows = [(ts1,), (None,), (ts2,)]
    columns: TTableSchemaColumns = {
        "ts": {"name": "ts", "data_type": "timestamp", "timezone": True}
    }

    tbl = row_tuples_to_arrow(rows, _caps(), columns=columns, tz="UTC")
    col_type = tbl["ts"].type

    # verify type respects default precision (6 -> microseconds) and utc tz
    assert pa.types.is_timestamp(col_type)
    assert col_type.unit == "us"
    assert col_type.tz == "UTC"

    # verify values are truncated to microseconds (drop the last 3 ns digits)
    v_py = tbl["ts"][0].as_py()
    assert isinstance(v_py, datetime)
    assert v_py.microsecond == 123456


@pytest.mark.parametrize(
    "value_kind",
    [
        "string-naive",
        "string-aware",
        "time",
        "timedelta",
    ],
    ids=[
        "string-naive",
        "string-aware",
        "time",
        "timedelta",
    ],
)
def test_row_tuples_to_arrow_various_times(value_kind: str) -> None:
    """verify time parsing for time data_type.

    tests python time objects, naive time strings, timezone-suffixed strings, and timedelta.
    timezone is not supported for time columns, and timedelta should not be implicitly cast to time.
    """
    # prepare sample values per kind
    v1: Any
    v2: Any
    if value_kind == "string-naive":
        v1 = "12:34:56.123456"
        v2 = "23:59:59.654321"
    elif value_kind == "string-aware":
        # time strings with timezone/offset are not supported for dlt time columns
        v1 = "12:34:56.123456+02:00"
        v2 = "23:59:59.654321+00:00"
    elif value_kind == "time":
        v1 = time(12, 34, 56, 123456)
        v2 = time(23, 59, 59, 654321)
    elif value_kind == "timedelta":
        v1 = timedelta(hours=12, minutes=34, seconds=56, microseconds=123456)
        v2 = timedelta(seconds=48405, microseconds=654321)
    else:
        raise AssertionError("unexpected value_kind")

    rows = [(v1,), (None,), (v2,)]
    columns: TTableSchemaColumns = {"t": {"name": "t", "data_type": "time"}}

    # valid inputs should convert to time with default precision (microseconds)
    tbl = row_tuples_to_arrow(rows, _caps(), columns=columns, tz="UTC")
    assert tbl.num_columns == 1
    assert tbl.num_rows == 3

    col_type = tbl["t"].type
    assert pa.types.is_time(col_type)
    assert col_type.unit == "us"

    # verify first value is parsed with expected microseconds
    first = tbl["t"][0].as_py()
    assert isinstance(first, time)
    assert first.microsecond == 123456

    assert tbl["t"][1].as_py() is None

    second = tbl["t"][2].as_py()
    assert isinstance(second, time)
    assert second.microsecond == 654321


def test_row_tuples_to_arrow_detects_range_type() -> None:
    pytest.importorskip("sqlalchemy", minversion="2.0")
    from sqlalchemy.dialects.postgresql import Range  # type: ignore[attr-defined]

    # Applies to NUMRANGE, DATERANGE, etc sql types. Sqlalchemy returns a Range dataclass
    IntRange = Range

    rows = [
        (IntRange(1, 10),),
        (IntRange(2, 20),),
        (IntRange(3, 30),),
    ]
    result = row_tuples_to_arrow(
        rows,
        _caps(),
        columns={"range_col": {"name": "range_col", "nullable": False}},
        tz="UTC",
    )
    assert result.num_columns == 1
    assert pa.types.is_struct(result[0].type)

    # Check range has all fields
    range_type = result[0].type
    range_fields = {f.name: f for f in range_type}
    assert pa.types.is_int64(range_fields["lower"].type)
    assert pa.types.is_int64(range_fields["upper"].type)
    assert pa.types.is_boolean(range_fields["empty"].type)
    assert pa.types.is_string(range_fields["bounds"].type)


@pytest.mark.parametrize("data_type", ["json", "text"])
@pytest.mark.parametrize(
    "values",
    [
        [[1, 2, 3], None, {"a": 1}],
        [{"a": 1}, {"b": [{"x": 1}, {"y": 2}]}, None],
    ],
    ids=["list-and-dict", "dicts-with-different-keys"],
)
def test_nested_values_serialized_as_is(
    values: List[Any], data_type: TDataType, caplog: pytest.LogCaptureFixture
) -> None:
    """Nested values of a string column are serialized one by one, without the keys of the other
    values in the batch and without warnings."""
    columns: TTableSchemaColumns = {"doc": {"name": "doc", "data_type": data_type}}

    with capture_dlt_logger(caplog):
        tbl = row_tuples_to_arrow([(v,) for v in values], _caps(), columns=columns, tz="UTC")

    assert pa.types.is_string(tbl["doc"].type)
    assert tbl["doc"].to_pylist() == [None if v is None else json_to_str(v) for v in values]
    assert [r.getMessage() for r in caplog.records] == []


def test_json_with_nested_type_hint_produces_real_nested_type() -> None:
    """json column with x-nested-type hint should materialize as a real nested arrow type when supported.

    sets DestinationCapabilitiesContext.supports_nested_types=True and provides a serialized nested type.
    """
    caps = _caps()
    caps.supports_nested_types = True

    # define desired nested type: struct<a: int64, b: list<string>>
    hinted_type = pa.struct(
        [
            pa.field("a", pa.int64()),
            pa.field("b", pa.list_(pa.string())),
        ]
    )
    hinted_type_serialized = serialize_type(hinted_type)

    columns: TTableSchemaColumns = {
        "obj": {
            "name": "obj",
            "data_type": "json",
            "x-nested-type": hinted_type_serialized,  # type: ignore[typeddict-unknown-key]
        }
    }

    rows = [({"a": 1, "b": ["x", "y"]},), (None,), ({"a": 2, "b": ["z"]},)]

    tbl = row_tuples_to_arrow(rows, caps, columns=columns, tz="UTC")

    col_type = tbl["obj"].type
    assert pa.types.is_struct(col_type)
    # ensure it is exactly the hinted type
    assert col_type == hinted_type


def test_row_tuples_to_arrow_struct_fast_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fully typed schemas use the single-pass struct conversion and produce
    the same table as the per-column path."""
    import dlt.common.libs.pyarrow as pyarrow_libs

    columns: TTableSchemaColumns = {
        "int_col": {"name": "int_col", "data_type": "bigint"},
        "float_col": {"name": "float_col", "data_type": "double"},
        "text_col": {"name": "text_col", "data_type": "text"},
        "bool_col": {"name": "bool_col", "data_type": "bool", "nullable": False},
        "ts_col": {"name": "ts_col", "data_type": "timestamp"},
        "date_col": {"name": "date_col", "data_type": "date"},
        "dec_col": {"name": "dec_col", "data_type": "decimal", "precision": 10, "scale": 2},
    }
    rows = [
        (
            1,
            1.5,
            "a",
            True,
            datetime(2024, 1, 1, tzinfo=timezone.utc),
            date(2024, 1, 1),
            Decimal("1.23"),
        ),
        (None, None, None, True, None, None, None),
    ]

    # reference result from the per-column path
    with monkeypatch.context() as m:
        m.setattr(pyarrow_libs, "_row_tuples_to_arrow_struct", lambda *args: None)
        expected = row_tuples_to_arrow(rows, _caps(), columns, "UTC")

    # fast path must not transpose
    def _no_transpose(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("per-column path used")

    with monkeypatch.context() as m:
        m.setattr(pyarrow_libs, "transpose_rows_to_columns", _no_transpose)
        tbl = row_tuples_to_arrow(rows, _caps(), columns, "UTC")

    assert tbl.schema == expected.schema
    assert tbl.equals(expected)


def test_row_tuples_to_arrow_struct_fallback_to_per_column() -> None:
    """json columns (struct path ineligible) and values failing the fused
    conversion (struct path aborts) use per-column strategies."""
    # json columns skip the struct path
    columns: TTableSchemaColumns = {
        "int_col": {"name": "int_col", "data_type": "bigint"},
        "json_col": {"name": "json_col", "data_type": "json"},
    }
    rows = [(1, {"k": 1}), (2, {"k": 2})]
    tbl = row_tuples_to_arrow(rows, _caps(), columns, "UTC")
    assert tbl["int_col"].to_pylist() == [1, 2]
    assert pa.types.is_string(tbl["json_col"].type)
    assert tbl["json_col"].to_pylist() == [json_to_str({"k": 1}), json_to_str({"k": 2})]

    # numeric strings fail the fused conversion to double, per-column infer+cast converts them
    columns = {"float_col": {"name": "float_col", "data_type": "double"}}
    tbl = row_tuples_to_arrow([("1.5",), ("2.5",)], _caps(), columns, "UTC")
    assert tbl["float_col"].type == pa.float64()
    assert tbl["float_col"].to_pylist() == [1.5, 2.5]


class _DriverRow:
    """Mimics a non-tuple driver row (e.g. sqlalchemy Row): sequence protocol only."""

    def __init__(self, *values: Any) -> None:
        self._values = values

    def __iter__(self) -> Any:
        return iter(self._values)

    def __len__(self) -> int:
        return len(self._values)

    def __getitem__(self, idx: int) -> Any:
        return self._values[idx]


@pytest.mark.parametrize("row_shape", ["list", "driver_row"], ids=["list-rows", "driver-rows"])
def test_row_tuples_to_arrow_non_tuple_rows_use_struct_path(
    row_shape: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Non-tuple row shapes are normalized to tuples and take the single-pass
    struct conversion, producing the same table as plain tuple rows."""
    import dlt.common.libs.pyarrow as pyarrow_libs

    columns: TTableSchemaColumns = {
        "int_col": {"name": "int_col", "data_type": "bigint"},
        "text_col": {"name": "text_col", "data_type": "text"},
    }
    base_rows = [(1, "a"), (2, None)]
    rows: List[Any] = (
        [list(r) for r in base_rows] if row_shape == "list" else [_DriverRow(*r) for r in base_rows]
    )

    expected = row_tuples_to_arrow(base_rows, _caps(), columns, "UTC")

    # normalized rows must take the struct path, not the transpose
    def _no_transpose(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("per-column path used")

    with monkeypatch.context() as m:
        m.setattr(pyarrow_libs, "transpose_rows_to_columns", _no_transpose)
        tbl = row_tuples_to_arrow(rows, _caps(), columns, "UTC")

    assert tbl.schema == expected.schema
    assert tbl.equals(expected)


@pytest.mark.parametrize("typed", [True, False], ids=["typed_schema", "untyped_schema"])
def test_row_tuples_to_arrow_empty_rows(typed: bool) -> None:
    """Empty result sets produce an empty table with all schema columns present."""
    columns: TTableSchemaColumns = {
        "a": {"name": "a", "data_type": "bigint"} if typed else {"name": "a"},
        "b": {"name": "b", "data_type": "text"} if typed else {"name": "b"},
    }

    tbl = row_tuples_to_arrow([], _caps(), columns, "UTC")

    assert tbl.num_rows == 0
    assert tbl.column_names == ["a", "b"]
    if typed:
        assert tbl.schema.field("a").type == pa.int64()
        assert tbl.schema.field("b").type == pa.string()


@pytest.mark.parametrize("with_json", [False, True], ids=["struct", "per-column"])
def test_row_tuples_to_arrow_binary_shorter_than_precision(with_json: bool) -> None:
    columns: TTableSchemaColumns = {"b": {"name": "b", "data_type": "binary", "precision": 8}}
    if with_json:
        columns["doc"] = {"name": "doc", "data_type": "json"}
    values = [b"12345678", b"12", b"", None]

    for batch in ([values[0]], values):
        rows = [(value, {"a": 1})[: len(columns)] for value in batch]
        tbl = row_tuples_to_arrow(rows, _caps(), columns, "UTC")
        # the type does not depend on values of the batch
        assert tbl["b"].type == pa.binary()
        assert tbl["b"].to_pylist() == batch


@pytest.mark.parametrize("as_text", [False, True], ids=["decimal", "text"])
def test_row_tuples_to_arrow_fails_on_too_large_decimal(as_text: bool) -> None:
    """A number with too many digits must not wrap around to another number."""
    columns: TTableSchemaColumns = {
        "n": {"name": "n", "data_type": "decimal", "precision": 38, "scale": 9}
    }

    def convert(digits: str) -> Any:
        value = digits if as_text else Decimal(digits)
        return row_tuples_to_arrow([(value,), (None,)], _caps(), columns, "UTC")

    assert convert("9" * 29)["n"].to_pylist() == [Decimal("9" * 29), None]
    for digits in ("5" * 30, "5" * 32, "5" * 38):
        with pytest.raises(PyToArrowConversionException):
            convert(digits)
