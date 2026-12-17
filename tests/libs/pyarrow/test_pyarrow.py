import base64
import random
from pathlib import Path
import struct
import time
from datetime import timezone, datetime, date, timedelta, time as datetime_time  # noqa: I251
from copy import deepcopy
from decimal import Decimal
from typing import List, Any
from uuid import uuid4

import pytest
import pyarrow as pa
import pyarrow.parquet as pq

from dlt.common import pendulum
from dlt.common.destination.capabilities import adjust_schema_to_capabilities
from dlt.common.exceptions import TerminalException
from dlt.common.libs.pyarrow import (
    columns_to_arrow,
    deserialize_type,
    fill_empty_source_column_values_with_placeholder,
    get_column_type_from_py_arrow,
    get_local_dataset_reader,
    IncompatibleArrowFilesException,
    open_local_arrow_dataset,
    py_arrow_to_table_schema_columns,
    from_arrow_scalar,
    get_py_arrow_timestamp,
    serialize_type,
    to_arrow_scalar,
    get_py_arrow_datatype,
    remove_null_columns,
    remove_columns,
    append_column,
    rename_columns,
    is_arrow_item,
    remove_null_columns_from_schema,
    UnsupportedArrowTypeException,
    cast_arrow_as_columns_schema,
    cast_connectorx_temporal_columns,
    cast_to_decimal,
    cast_with_time_truncation,
    convert_uuids_to_string,
    PyToArrowConversionException,
    truncate_nanoseconds,
)
from dlt.common.data_types import TDataType
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.schema.typing import TColumnSchema, TTableSchemaColumns
from tests.cases import table_update_and_row


def test_py_arrow_to_table_schema_columns():
    dlt_schema, _ = table_update_and_row()

    caps = DestinationCapabilitiesContext.generic_capabilities()
    # The arrow schema will add precision
    dlt_schema["col4"]["precision"] = caps.timestamp_precision
    dlt_schema["col6"]["precision"], dlt_schema["col6"]["scale"] = caps.decimal_precision
    dlt_schema["col11"]["precision"] = caps.timestamp_precision
    dlt_schema["col4_null"]["precision"] = caps.timestamp_precision
    dlt_schema["col6_null"]["precision"], dlt_schema["col6_null"]["scale"] = caps.decimal_precision
    dlt_schema["col11_null"]["precision"] = caps.timestamp_precision
    dlt_schema["col12"]["precision"] = caps.timestamp_precision

    # Ignoring wei as we can't distinguish from decimal
    dlt_schema["col8"]["precision"], dlt_schema["col8"]["scale"] = (76, 0)
    dlt_schema["col8"]["data_type"] = "decimal"
    dlt_schema["col8_null"]["precision"], dlt_schema["col8_null"]["scale"] = (76, 0)
    dlt_schema["col8_null"]["data_type"] = "decimal"
    # No json type
    dlt_schema["col9"]["data_type"] = "text"
    del dlt_schema["col9"]["variant"]
    dlt_schema["col9_null"]["data_type"] = "text"
    del dlt_schema["col9_null"]["variant"]

    # arrow string and binary fields don't have precision
    del dlt_schema["col5_precision"]["precision"]
    del dlt_schema["col7_precision"]["precision"]

    # Convert to arrow schema
    arrow_schema = pa.schema(
        [
            pa.field(
                column["name"],
                get_py_arrow_datatype(column, caps, "UTC"),
                nullable=column["nullable"],
            )
            for column in dlt_schema.values()
        ]
    )

    result = py_arrow_to_table_schema_columns(arrow_schema)

    # Resulting schema should match the original
    assert result == dlt_schema


@pytest.mark.parametrize(
    "column,expected",
    [
        pytest.param(
            {"data_type": "decimal", "precision": 10}, pa.decimal128(10, 0), id="decimal-zero-scale"
        ),
        pytest.param(
            {"data_type": "decimal", "scale": 2}, pa.decimal128(38, 9), id="decimal-lone-scale"
        ),
        pytest.param(
            {"data_type": "wei", "precision": 50, "scale": 2},
            pa.decimal256(50, 2),
            id="wei-precision-and-scale",
        ),
        pytest.param(
            {"data_type": "wei", "precision": 30}, pa.decimal128(30, 0), id="wei-zero-scale"
        ),
        pytest.param({"data_type": "wei", "scale": 2}, pa.decimal256(76, 0), id="wei-lone-scale"),
    ],
)
def test_py_arrow_decimal_precision(column: TColumnSchema, expected: Any) -> None:
    caps = DestinationCapabilitiesContext.generic_capabilities()
    assert get_py_arrow_datatype(column, caps, "UTC") == expected


@pytest.mark.parametrize("supports_nested_types", (True, False))
def test_py_arrow_to_table_schema_columns_nested_types(supports_nested_types: bool):
    """Test py_arrow_to_table_schema_columns with various nested types, including dictionary and deeply nested structures."""
    caps = DestinationCapabilitiesContext.generic_capabilities()
    caps.supports_nested_types = supports_nested_types

    # Simple nested types
    struct_type = pa.struct(
        [pa.field("f1", pa.int32()), pa.field("f2", pa.string()), pa.field("f3", pa.bool_())]
    )

    list_type = pa.list_(pa.int64())
    list_struct_type = pa.list_(struct_type)
    map_type = pa.map_(pa.string(), pa.float64())

    # Deep nesting
    deep_nested_type = pa.list_(
        pa.struct(
            [
                pa.field("nested_list", pa.list_(pa.int32())),
                pa.field(
                    "nested_map",
                    pa.map_(
                        pa.string(),
                        pa.struct([pa.field("x", pa.float64()), pa.field("y", pa.string())]),
                    ),
                ),
                pa.field("nested_dict", pa.dictionary(pa.int16(), pa.list_(pa.string()))),
            ]
        )
    )

    # Create schema with all these types
    schema = pa.schema(
        [
            pa.field("struct_col", struct_type),
            pa.field("list_col", list_type),
            pa.field("list_struct_col", list_struct_type),
            pa.field("map_col", map_type),
            pa.field("deep_nested_col", deep_nested_type),
        ]
    )

    # Convert to table schema columns
    columns = py_arrow_to_table_schema_columns(schema)
    adjust_schema_to_capabilities(columns, caps)

    # Verify all columns are correctly identified as JSON data type
    for _, column in columns.items():
        assert column["data_type"] == "json"
        if supports_nested_types:
            assert "x-nested-type" in column
            assert column["x-nested-type"].startswith("arrow-ipc:")  # type: ignore[typeddict-item]
        else:
            assert "x-nested-type" not in column

    # Convert back to Arrow schema for roundtrip test
    roundtrip_schema = columns_to_arrow(columns, caps, "UTC")

    # Compare original types with roundtrip types
    for field_name in schema.names:
        roundtrip_type = roundtrip_schema.field(field_name).type
        if supports_nested_types:
            original_type = schema.field(field_name).type
            assert str(original_type) == str(
                roundtrip_type
            ), f"Types don't match for {field_name}: {original_type} vs {roundtrip_type}"
        else:
            assert roundtrip_type == pa.string()


def test_nested_type_serialization_deserialization():
    """Test that nested types can be correctly serialized and deserialized."""
    caps = DestinationCapabilitiesContext.generic_capabilities()
    caps.supports_nested_types = True

    # Create a complex nested type
    nested_type = pa.struct(
        [
            pa.field("list_field", pa.list_(pa.int32())),
            pa.field(
                "struct_field",
                pa.struct(
                    [pa.field("nested_int", pa.int64()), pa.field("nested_string", pa.string())]
                ),
            ),
            pa.field("map_field", pa.map_(pa.string(), pa.float64())),
            pa.field("dict_field", pa.dictionary(pa.int8(), pa.string())),
        ]
    )

    # Serialize the type
    serialized = serialize_type(nested_type)

    # Verify the serialized string format
    assert serialized.startswith("arrow-ipc:")

    # Deserialize and compare
    deserialized = deserialize_type(serialized)

    # Compare the string representations to verify equality
    assert str(nested_type) == str(deserialized)

    # Test with table schema conversion
    schema = pa.schema([pa.field("nested_column", nested_type)])
    columns = py_arrow_to_table_schema_columns(schema)

    # Verify the column is marked as JSON and has the serialized type
    assert columns["nested_column"]["data_type"] == "json"
    assert "x-nested-type" in columns["nested_column"]

    # Deserialize the stored type and compare
    stored_type = deserialize_type(columns["nested_column"]["x-nested-type"])  # type: ignore[typeddict-item]
    assert str(nested_type) == str(stored_type)

    # Complete the roundtrip by converting back to Arrow
    roundtrip_schema = columns_to_arrow(columns, caps, "UTC")

    # Verify the roundtrip
    assert str(schema.field("nested_column").type) == str(
        roundtrip_schema.field("nested_column").type
    )


def test_serialize_type_is_deterministic():
    """The serialized nested type must be byte-stable so the schema version hash does not churn."""
    nested_type = pa.struct([pa.field("a", pa.int64()), pa.field("b", pa.string())])
    serialized = serialize_type(nested_type)
    # advance the wall clock past a second boundary: bytes must not change (no timestamp embedded)
    time.sleep(1.1)
    assert serialized == serialize_type(nested_type)
    # the gzip header MTIME must be 0 (no wall clock embedded), regardless of python version
    payload = base64.b64decode(serialized[len("arrow-ipc:") :])
    assert struct.unpack("<I", payload[4:8])[0] == 0


def test_py_arrow_to_table_schema_columns_dict_in_struct():
    """Test dictionary types nested inside struct types."""
    caps = DestinationCapabilitiesContext.generic_capabilities()
    caps.supports_nested_types = True
    # Create schema with dictionary inside struct
    arrow_schema = pa.schema(
        [
            pa.field(
                "struct_with_dict",
                pa.struct(
                    [
                        pa.field("dict_field", pa.dictionary(pa.int32(), pa.string())),
                        pa.field("normal_field", pa.int64()),
                    ]
                ),
            ),
        ]
    )

    # Convert to table schema columns
    columns = py_arrow_to_table_schema_columns(arrow_schema)

    # Struct with dict should be converted to json type with nested-type info
    assert columns["struct_with_dict"]["data_type"] == "json"
    assert "x-nested-type" in columns["struct_with_dict"]

    # Roundtrip the schema
    reconstructed_schema = columns_to_arrow(columns, caps, "UTC")

    # The nested structure should be preserved
    struct_type = reconstructed_schema.field("struct_with_dict").type
    assert pa.types.is_struct(struct_type)

    # Dictionary encoding may not be preserved, but the value type should be
    dict_field_type = struct_type.field("dict_field").type
    assert pa.types.is_string(dict_field_type.value_type)


def test_py_arrow_to_table_schema_columns_nested_dict_types():
    """Test dictionary types with nested value types."""
    caps = DestinationCapabilitiesContext.generic_capabilities()
    caps.supports_nested_types = True

    # Create schema with dictionary of nested types
    nested_list_type = pa.list_(pa.list_(pa.int64()))
    nested_struct_type = pa.struct([pa.field("a", pa.int32()), pa.field("b", pa.string())])

    arrow_schema = pa.schema(
        [
            pa.field("dict_of_lists", pa.dictionary(pa.int32(), nested_list_type)),
            pa.field("dict_of_structs", pa.dictionary(pa.int32(), nested_struct_type)),
            pa.field("list_of_dicts", pa.list_(pa.dictionary(pa.int8(), pa.string()))),
        ]
    )

    # Convert to table schema columns
    columns = py_arrow_to_table_schema_columns(arrow_schema)

    # Dict of lists and dict of structs should be converted to the value types
    assert columns["dict_of_lists"]["data_type"] == "json"
    assert columns["dict_of_structs"]["data_type"] == "json"
    assert columns["list_of_dicts"]["data_type"] == "json"

    # Each should have nested type information
    for col in ["dict_of_lists", "dict_of_structs", "list_of_dicts"]:
        assert "x-nested-type" in columns[col]

    # Roundtrip and verify structure is preserved
    reconstructed_schema = columns_to_arrow(columns, caps, "UTC")

    # The structures should be preserved even if dictionary encoding is not
    for i, field in enumerate(arrow_schema):
        original_type = field.type
        reconstructed_type = reconstructed_schema.field(i).type

        # For dictionary types, compare the value types, when converting
        # they are converted into their value type and then because type is nested
        # it gets converted with arrow ipc
        if pa.types.is_dictionary(original_type):
            original_value_type = original_type.value_type
            reconstructed_value_type = reconstructed_type

            # Compare the representation of value types
            assert str(original_value_type) == str(reconstructed_value_type)
        else:
            # For non-dictionary types, compare the full type
            assert str(original_type) == str(reconstructed_type)


def test_py_arrow_dict_to_column() -> None:
    array_1 = pa.array(["a", "b", "c"], type=pa.dictionary(pa.int8(), pa.string()))
    array_2 = pa.array([1, 2, 3], type=pa.dictionary(pa.int8(), pa.int64()))
    table = pa.table({"strings": array_1, "ints": array_2})
    columns = py_arrow_to_table_schema_columns(table.schema)
    assert columns == {
        "strings": {"name": "strings", "nullable": True, "data_type": "text"},
        "ints": {"name": "ints", "nullable": True, "data_type": "bigint"},
    }
    assert table.to_pydict() == {"strings": ["a", "b", "c"], "ints": [1, 2, 3]}


def test_to_arrow_scalar() -> None:
    naive_dt = get_py_arrow_timestamp(6, tz=None)
    # print(naive_dt)
    # naive datetimes are converted as UTC when time aware python objects are used
    assert to_arrow_scalar(datetime(2021, 1, 1, 5, 2, 32), naive_dt).as_py() == datetime(
        2021, 1, 1, 5, 2, 32
    )
    assert to_arrow_scalar(
        datetime(2021, 1, 1, 5, 2, 32, tzinfo=timezone.utc), naive_dt
    ).as_py() == datetime(2021, 1, 1, 5, 2, 32)
    assert to_arrow_scalar(
        datetime(2021, 1, 1, 5, 2, 32, tzinfo=timezone(timedelta(hours=-8))), naive_dt
    ).as_py() == datetime(2021, 1, 1, 5, 2, 32) + timedelta(hours=8)

    # naive datetimes are treated like UTC
    utc_dt = get_py_arrow_timestamp(6, tz="UTC")
    dt_converted = to_arrow_scalar(
        datetime(2021, 1, 1, 5, 2, 32, tzinfo=timezone(timedelta(hours=-8))), utc_dt
    ).as_py()
    assert dt_converted.utcoffset().seconds == 0
    assert dt_converted == datetime(2021, 1, 1, 13, 2, 32, tzinfo=timezone.utc)

    berlin_dt = get_py_arrow_timestamp(6, tz="Europe/Berlin")
    dt_converted = to_arrow_scalar(
        datetime(2021, 1, 1, 5, 2, 32, tzinfo=timezone(timedelta(hours=-8))), berlin_dt
    ).as_py()
    # no dst
    assert dt_converted.utcoffset().seconds == 60 * 60
    assert dt_converted == datetime(2021, 1, 1, 13, 2, 32, tzinfo=timezone.utc)


def test_arrow_type_coercion() -> None:
    # coerce UTC python dt into naive arrow dt
    naive_dt = get_py_arrow_timestamp(6, tz=None)
    sc_dt = to_arrow_scalar(datetime(2021, 1, 1, 5, 2, 32, tzinfo=timezone.utc), naive_dt)
    # does not convert to pendulum
    py_dt = from_arrow_scalar(sc_dt)
    assert not isinstance(py_dt, pendulum.DateTime)
    assert isinstance(py_dt, datetime)
    assert py_dt.tzname() is None

    # coerce datetime into date
    py_date = pa.date32()
    sc_date = to_arrow_scalar(datetime(2021, 1, 1, 5, 2, 32, tzinfo=timezone.utc), py_date)
    assert from_arrow_scalar(sc_date) == date(2021, 1, 1)

    py_date = pa.date64()
    sc_date = to_arrow_scalar(datetime(2021, 1, 1, 5, 2, 32, tzinfo=timezone.utc), py_date)
    assert from_arrow_scalar(sc_date) == date(2021, 1, 1)


def test_exception_for_unsupported_arrow_type() -> None:
    # arrow type `duration` is currently unsupported by dlt
    obj = pa.duration("s")
    # error on type conversion
    with pytest.raises(UnsupportedArrowTypeException):
        get_column_type_from_py_arrow(obj)


def test_exception_for_schema_with_unsupported_arrow_type() -> None:
    table = pa.table(
        {
            "col1": pa.array([1, 2], type=pa.int32()),
            "col2": pa.array([timedelta(days=1), timedelta(days=2)], type=pa.duration("s")),
        }
    )

    # assert the exception is raised
    with pytest.raises(UnsupportedArrowTypeException) as excinfo:
        py_arrow_to_table_schema_columns(table.schema)

    (msg,) = excinfo.value.args
    assert "duration" in msg
    assert "col2" in msg


def _row_at_index(table: pa.Table, index: int) -> List[Any]:
    return [table.column(column_name)[index].as_py() for column_name in table.column_names]


@pytest.mark.parametrize("pa_type", [pa.Table, pa.RecordBatch])
def test_remove_null_columns(pa_type: Any) -> None:
    table = pa_type.from_pylist(
        [
            {"a": 1, "b": 2, "c": None},
            {"a": 1, "b": None, "c": None},
        ]
    )
    result = remove_null_columns(table)
    assert result.column_names == ["a", "b"]
    assert _row_at_index(result, 0) == [1, 2]
    assert _row_at_index(result, 1) == [1, None]


@pytest.mark.parametrize("pa_type", [pa.Table, pa.RecordBatch])
def test_remove_columns(pa_type: Any) -> None:
    table = pa_type.from_pylist(
        [
            {"a": 1, "b": 2, "c": 5},
            {"a": 1, "b": 3, "c": 4},
        ]
    )
    result = remove_columns(table, ["b"])
    assert result.column_names == ["a", "c"]
    assert _row_at_index(result, 0) == [1, 5]
    assert _row_at_index(result, 1) == [1, 4]


@pytest.mark.parametrize("pa_type", [pa.Table, pa.RecordBatch])
def test_append_column(pa_type: Any) -> None:
    table = pa_type.from_pylist(
        [
            {"a": 1, "b": 2},
            {"a": 1, "b": 3},
        ]
    )
    result = append_column(table, "c", pa.array([5, 6]))
    assert result.column_names == ["a", "b", "c"]
    assert _row_at_index(result, 0) == [1, 2, 5]
    assert _row_at_index(result, 1) == [1, 3, 6]


@pytest.mark.parametrize("pa_type", [pa.Table, pa.RecordBatch])
def test_rename_column(pa_type: Any) -> None:
    table = pa_type.from_pylist(
        [
            {"a": 1, "b": 2, "c": 5},
            {"a": 1, "b": 3, "c": 4},
        ]
    )
    result = rename_columns(table, ["one", "two", "three"])
    assert result.column_names == ["one", "two", "three"]
    assert _row_at_index(result, 0) == [1, 2, 5]
    assert _row_at_index(result, 1) == [1, 3, 4]


@pytest.mark.parametrize("pa_type", [pa.Table, pa.RecordBatch])
def test_is_arrow_item(pa_type: Any) -> None:
    table = pa_type.from_pylist(
        [
            {"a": 1, "b": 2, "c": 5},
            {"a": 1, "b": 3, "c": 4},
        ]
    )
    assert is_arrow_item(table)
    assert not is_arrow_item(table.to_pydict())
    assert not is_arrow_item("hello")


def test_null_arrow_type() -> None:
    obj = pa.null()
    column_type = get_column_type_from_py_arrow(obj)
    assert {} == column_type


def test_remove_null_columns_from_schema() -> None:
    schema = pa.schema(
        [
            pa.field("col1", pa.int32()),
            pa.field("col2", pa.null()),
            pa.field("col3", pa.string()),
            pa.field("col4", pa.null()),
        ]
    )

    new_schema, contains_null = remove_null_columns_from_schema(schema)
    assert contains_null is True
    assert new_schema.names == ["col1", "col3"]
    assert all(not pa.types.is_null(f.type) for f in new_schema)


def test_fill_empty_source_column_values_with_placeholder() -> None:
    data = [
        pa.array(["", "hello", ""]),
        pa.array(["hello", None, ""]),
        pa.array([1, 2, 3]),
        pa.array(["world", "", "arrow"]),
    ]
    table = pa.Table.from_arrays(data, names=["A", "B", "C", "D"])

    source_columns = ["A", "B"]
    placeholder = "placeholder"

    new_table = fill_empty_source_column_values_with_placeholder(table, source_columns, placeholder)

    expected_data = [
        pa.array(["placeholder", "hello", "placeholder"]),
        pa.array(["hello", "placeholder", "placeholder"]),
        pa.array([1, 2, 3]),
        pa.array(["world", "", "arrow"]),
    ]
    expected_table = pa.Table.from_arrays(expected_data, names=["A", "B", "C", "D"])
    assert new_table.equals(expected_table)


def test_cast_date64_columns_to_timestamp_rescales_ms_to_us() -> None:
    # Prepare date64[ms] values and verify ms -> us rescaling.
    ms_values = [0, 1001, 1609459200123, 1609459200456, None]
    date64_arr = pa.array(ms_values, type=pa.date64())
    tbl = pa.table({"ts_like": date64_arr})

    # Rescale date64[ms] -> timestamp[us] (naive)
    out = cast_connectorx_temporal_columns(tbl)

    assert pa.types.is_timestamp(out["ts_like"].type)
    assert out["ts_like"].type == pa.timestamp("us")
    expected_us = pa.array(
        [0, 1001000, 1609459200123000, 1609459200456000, None],
        type=pa.timestamp("us"),
    )
    assert out["ts_like"].equals(pa.chunked_array([expected_us]))
    micros = pa.compute.cast(out["ts_like"], pa.int64()).combine_chunks()
    assert micros[3].as_py() == 1609459200456000


def test_cast_date64_is_noop_when_absent_and_returns_same_object() -> None:
    # Table without date64 columns should be returned unchanged (same object)
    tbl = pa.table({"a": pa.array([1, 2, None]), "b": pa.array(["x", "y", "z"])})
    out = cast_connectorx_temporal_columns(tbl)
    assert out is tbl


def test_cast_date64_chunked_array_support() -> None:
    # Build a chunked date64 column with millisecond values
    vals1 = pa.array([0, 1001, 2002], type=pa.date64())
    vals2 = pa.array([1609459200123, None], type=pa.date64())
    date64_chunked = pa.chunked_array([vals1, vals2])
    tbl = pa.table({"ts_like": date64_chunked})

    out = cast_connectorx_temporal_columns(tbl)

    # Should be timestamp[us] chunked array with ms -> us rescaling
    assert pa.types.is_timestamp(out["ts_like"].type)
    assert out["ts_like"].type == pa.timestamp("us")
    expected = pa.chunked_array(
        [
            pa.array([0, 1001000, 2002000], type=pa.timestamp("us")),
            pa.array([1609459200123000, None], type=pa.timestamp("us")),
        ]
    )
    assert out["ts_like"].equals(expected)


def test_cast_ns_temporal_columns_to_us_truncates_and_keeps_tz() -> None:
    # connectorx arrow_stream returns timestamp[ns]/time64[ns]; we truncate to us. lossless
    # because source DBs (e.g. postgres) only have us precision, so ns == us * 1000.
    us = 1408661138111761  # 2014-08-21 22:45:38.111761
    time_us = 81938111761  # 22:45:38.111761
    tbl = pa.table(
        {
            "ts": pa.array([0, us * 1000, None], type=pa.timestamp("ns")),
            "ts_utc": pa.array([0, us * 1000, None], type=pa.timestamp("ns", "UTC")),
            "t": pa.array([0, time_us * 1000, None], type=pa.time64("ns")),
        }
    )

    out = cast_connectorx_temporal_columns(tbl)

    assert out["ts"].type == pa.timestamp("us")
    # the column's own timezone is preserved
    assert out["ts_utc"].type == pa.timestamp("us", "UTC")
    assert out["t"].type == pa.time64("us")
    # microsecond values are preserved exactly (no precision lost, no spurious sub-us)
    assert pa.compute.cast(out["ts"], pa.int64()).combine_chunks()[1].as_py() == us
    assert pa.compute.cast(out["t"], pa.int64()).combine_chunks()[1].as_py() == time_us


@pytest.mark.parametrize("tz", [None, "UTC", "Europe/Warsaw"], ids=["naive", "utc", "warsaw"])
@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
def test_cast_with_time_truncation_matches_python_values(unit: str, tz: str) -> None:
    values = [
        datetime(1700, 1, 1, 0, 0, 0, 999, tzinfo=timezone.utc),
        datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc),
        # an hour that repeats in Warsaw
        datetime(2024, 10, 27, 1, 30, 0, 1999, tzinfo=timezone.utc),
        None,
    ]
    array = pa.chunked_array([pa.array(values, pa.timestamp("us", tz))])

    result = cast_with_time_truncation(array, pa.timestamp(unit, tz))

    assert result.combine_chunks().equals(pa.array(values, pa.timestamp(unit, tz)))


def test_cast_with_time_truncation_fails_on_decimals() -> None:
    times = pa.array([1_999_999], pa.time64("us"))
    assert cast_with_time_truncation(times, pa.time32("ms")).cast("int32").to_pylist() == [1999]

    with pytest.raises(pa.ArrowInvalid, match="data loss"):
        cast_with_time_truncation(pa.array([Decimal("1.25")]), pa.decimal128(10, 1))
    with pytest.raises(pa.ArrowInvalid, match="data loss"):
        cast_with_time_truncation(pa.array([Decimal("1.25")]), pa.int64())


def test_cast_arrow_as_columns_schema_keeps_types_without_data_type() -> None:
    table = pa.table(
        {
            "hinted": pa.array([Decimal("1.50")], pa.decimal128(18, 2)),
            "no_type": pa.array([Decimal("1.50")], pa.decimal128(18, 2)),
        }
    )

    result = cast_arrow_as_columns_schema(
        table,
        {
            "hinted": {"data_type": "decimal", "precision": 10, "scale": 4, "nullable": False},
            "no_type": {"nullable": False},
        },
        DestinationCapabilitiesContext.generic_capabilities(),
        "UTC",
    )

    assert result.schema == pa.schema(
        [
            pa.field("hinted", pa.decimal128(10, 4), nullable=False),
            pa.field("no_type", pa.decimal128(18, 2), nullable=False),
        ]
    )


@pytest.mark.parametrize("safe", [True, False], ids=["safe", "unsafe"])
@pytest.mark.parametrize("target", ["decimal128", "decimal256"])
@pytest.mark.parametrize("source", ["decimal128", "decimal256", "int64", "string", "large_string"])
def test_cast_to_decimal_is_exact_or_fails(source: str, target: str, safe: bool) -> None:
    rng = random.Random(f"{source}-{target}")
    max_precision = {"decimal128": 38, "int64": 18}.get(source, 76)
    target_max_precision = 76 if target == "decimal256" else 38
    exact = failed = 0
    for _ in range(2000):
        precision = rng.randint(1, max_precision)
        scale = 0 if source == "int64" else rng.randint(0, precision)
        digits = str(rng.randrange(10 ** rng.randint(0, precision)))
        value = Decimal((rng.randint(0, 1), tuple(map(int, digits)), -scale))
        if source.startswith("decimal"):
            array = pa.array([value, None], getattr(pa, source)(precision, scale))
        elif source == "int64":
            array = pa.array([int(value), None], pa.int64())
        else:
            # `str` writes small numbers with an exponent
            text = rng.choice([format(value, "f"), str(value)])
            array = pa.array([text, None], getattr(pa, source)())
        # numbers with the most digits are the ones that overflow
        target_precision = rng.choice([target_max_precision, rng.randint(1, target_max_precision)])
        arrow_type = getattr(pa, target)(target_precision, rng.randint(0, target_precision - 1))

        try:
            number, null = cast_to_decimal(array, arrow_type, safe).to_pylist()
        except pa.ArrowInvalid:
            failed += 1
        else:
            assert null is None
            if safe:
                assert number == value, arrow_type
            else:
                assert abs(number - value) < Decimal(1).scaleb(-arrow_type.scale), arrow_type
            exact += 1
    assert exact > 200 and failed > 100


@pytest.mark.parametrize(
    "text,is_exact",
    [
        ("9" * 38, True),
        ("9" * 39, False),
        ("5" * 76, False),
        ("+001.50", True),
        ("1.5e37", True),
        ("1.5E+38", False),
        ("1E76", False),
        ("12345e-5", True),
        ("0." + "1" * 38, True),
        ("0." + "1" * 77, False),
    ],
    ids=[
        "38-digits",
        "39-digits",
        "76-digits",
        "sign-and-zeros",
        "exponent",
        "large-exponent",
        "largest-exponent",
        "negative-exponent",
        "38-digit-fraction",
        "77-digit-fraction",
    ],
)
def test_cast_number_text_to_decimal256(text: str, is_exact: bool) -> None:
    """A number that fits 76 digits only without the scale must not become another number."""
    array = pa.chunked_array([["1"], [text, None]])
    arrow_type = pa.decimal256(76, 38)

    if is_exact:
        assert cast_to_decimal(array, arrow_type).to_pylist() == [1, Decimal(text), None]
    else:
        with pytest.raises(pa.ArrowInvalid):
            cast_to_decimal(array, arrow_type)


@pytest.mark.parametrize("data_type", ["decimal", "wei"])
@pytest.mark.parametrize(
    "number", ["5" * 32, "0." + "1" * 12], ids=["too-many-digits", "too-large-scale"]
)
def test_decimal_that_does_not_fit_suggests_hints(number: str, data_type: TDataType) -> None:
    columns: TTableSchemaColumns = {"n": {"data_type": data_type, "precision": 38, "scale": 9}}

    with pytest.raises(PyToArrowConversionException) as exc_info:
        cast_arrow_as_columns_schema(
            pa.table({"n": [Decimal(number)]}),
            columns,
            DestinationCapabilitiesContext.generic_capabilities(),
            "UTC",
        )

    message = str(exc_info.value)
    assert "decimal128(38, 9)" in message
    assert "Consider setting `precision` and `scale` hints" in message
    # the precision of an intermediate type
    assert "precision 29" not in message


def test_binary_precision_is_not_a_fixed_width() -> None:
    caps = DestinationCapabilitiesContext.generic_capabilities()
    column: TColumnSchema = {"name": "b", "data_type": "binary", "precision": 8}
    assert get_py_arrow_datatype(column, caps, "UTC") == pa.binary()

    values = [b"", b"12", b"12345678", None]
    for source in (
        pa.array(values, pa.binary()),
        pa.array(values, pa.large_binary()),
        pa.array([b"12345678", None], pa.binary(8)),
    ):
        result = cast_arrow_as_columns_schema(pa.table({"b": source}), {"b": column}, caps, "UTC")
        assert result.schema.field("b").type == pa.binary()
        assert result["b"].to_pylist() == source.to_pylist()


@pytest.mark.skipif(not hasattr(pa, "uuid"), reason="pyarrow has no arrow.uuid extension")
def test_convert_uuids_to_string() -> None:
    uuids: List[Any] = [uuid4(), None, uuid4()]
    storage = pa.array([None if u is None else u.bytes for u in uuids], pa.binary(16))
    chunks = [pa.ExtensionArray.from_storage(pa.uuid(), part) for part in (storage, storage[1:])]
    table = pa.table(
        {"u": pa.chunked_array(chunks), "raw": pa.chunked_array(chunks), "n": range(5)}
    )

    result = convert_uuids_to_string(table, exclude=["raw"])

    texts = [None if u is None else str(u) for u in uuids]
    assert result["u"].to_pylist() == texts + texts[1:]
    assert result.schema.types == [pa.string(), pa.uuid(), pa.int64()]


def test_cast_to_decimal_overflow() -> None:
    array = pa.array([Decimal("5" * 32)], pa.decimal128(38, 0))
    arrow_type = pa.decimal128(38, 9)

    # remove `cast_to_decimal` when arrow detects the overflow
    assert array.cast(arrow_type, safe=True).to_pylist() != array.to_pylist()
    with pytest.raises(pa.ArrowInvalid):
        cast_to_decimal(array, arrow_type)


@pytest.mark.parametrize("data_type", ["bigint", "decimal", "timestamp", "text", "time"])
def test_cast_arrow_as_columns_schema_empty_table(data_type: TDataType) -> None:
    table = pa.table({"n": pa.array([], pa.null())})

    result = cast_arrow_as_columns_schema(
        table,
        {"n": {"data_type": data_type}},
        DestinationCapabilitiesContext.generic_capabilities(),
        "UTC",
    )

    assert result.num_rows == 0
    assert not pa.types.is_null(result.schema.field("n").type)


@pytest.mark.parametrize("text_type", [pa.string(), pa.large_string()], ids=str)
def test_cast_arrow_as_columns_schema_parses_time_text(text_type: pa.DataType) -> None:
    table = pa.table({"t": pa.array(["12:34:56.789", None], text_type)})

    result = cast_arrow_as_columns_schema(
        table,
        {"t": {"data_type": "time"}},
        DestinationCapabilitiesContext.generic_capabilities(),
        "UTC",
    )

    assert result["t"].to_pylist() == [datetime_time(12, 34, 56, 789000), None]


def test_truncate_nanoseconds() -> None:
    table = pa.table(
        {
            "ts": pa.array([-1, 1999, None], pa.int64()).cast(pa.timestamp("ns", "UTC")),
            "t": pa.array([1999, 0, None], pa.int64()).cast(pa.time64("ns")),
            "ms": pa.array([1, 2, None], pa.int64()).cast(pa.timestamp("ms")),
        },
        schema=pa.schema(
            [
                pa.field("ts", pa.timestamp("ns", "UTC"), metadata={"key": "value"}),
                pa.field("t", pa.time64("ns")),
                pa.field("ms", pa.timestamp("ms")),
            ]
        ),
    )

    result = truncate_nanoseconds(table)

    # a timestamp before 1970 is not moved forward
    assert result["ts"].cast(pa.int64()).to_pylist() == [-1, 1, None]
    assert result["t"].cast(pa.int64()).to_pylist() == [1, 0, None]
    assert [f.type for f in result.schema] == [
        pa.timestamp("us", "UTC"),
        pa.time64("us"),
        pa.timestamp("ms"),
    ]
    assert result.schema.field("ts").metadata == {b"key": b"value"}


def test_cast_non_ns_columns_are_noop_and_return_same_object() -> None:
    # only ns is truncated; us/ms/s temporal columns are left as-is (same object returned)
    tbl = pa.table(
        {
            "ts_us": pa.array([1, 2, None], type=pa.timestamp("us")),
            "ts_us_utc": pa.array([1, 2, None], type=pa.timestamp("us", "UTC")),
            "ts_ms": pa.array([1, 2, None], type=pa.timestamp("ms")),
            "ts_s": pa.array([1, 2, None], type=pa.timestamp("s")),
            "t_us": pa.array([1, 2, None], type=pa.time64("us")),
        }
    )
    out = cast_connectorx_temporal_columns(tbl)
    assert out is tbl


@pytest.mark.parametrize("narrow_first", (True, False), ids=("narrow_first", "wide_first"))
def test_open_local_arrow_dataset_columns_of_all_files(tmp_path: Path, narrow_first: bool) -> None:
    narrow, wide = str(tmp_path / "narrow.parquet"), str(tmp_path / "wide.parquet")
    not_null_id = pa.field("id", pa.int64(), nullable=False)
    pq.write_table(pa.table({"id": [2]}, schema=pa.schema([not_null_id])), narrow)
    b = pa.field("b", pa.int64(), nullable=False)
    pq.write_table(pa.table({"id": [3], "b": [5]}, schema=pa.schema([not_null_id, b])), wide)

    with get_local_dataset_reader([narrow, wide] if narrow_first else [wide, narrow]) as reader:
        assert reader.schema.field("id").nullable is False
        # rows from the narrow file have no b
        assert reader.schema.field("b").nullable is True
        rows = sorted(reader.read_all().to_pylist(), key=lambda r: r["id"])
    assert rows == [{"id": 2, "b": None}, {"id": 3, "b": 5}]


def test_open_local_arrow_dataset_types(tmp_path: Path) -> None:
    int32, int64, text = (str(tmp_path / f"{n}.parquet") for n in ("int32", "int64", "text"))
    pq.write_table(pa.table({"x": pa.array([1], type=pa.int32())}), int32)
    pq.write_table(pa.table({"x": pa.array([2**40], type=pa.int64())}), int64)
    pq.write_table(pa.table({"x": pa.array(["1"], type=pa.string())}), text)

    ds = open_local_arrow_dataset([int32, int64])
    assert ds.schema.field("x").type == pa.int64()
    assert ds.to_table().column("x").to_pylist() == [1, 2**40]
    with pytest.raises(IncompatibleArrowFilesException):
        open_local_arrow_dataset([int32, int64], promote_options="default")

    with pytest.raises(IncompatibleArrowFilesException) as ex_info:
        open_local_arrow_dataset([int64, text])
    # load jobs fail instead of being retried
    assert isinstance(ex_info.value, TerminalException)
