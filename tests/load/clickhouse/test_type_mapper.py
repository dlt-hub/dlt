import pytest
from dlt.destinations.impl.clickhouse.factory import ClickHouseTypeMapper
from dlt.common.schema.typing import TColumnSchema


@pytest.mark.parametrize(
    "column,expected_type",
    [
        (TColumnSchema(precision=None), "Int64"),
        (TColumnSchema(precision=8), "Int8"),
        (TColumnSchema(precision=16), "Int16"),
        (TColumnSchema(precision=32), "Int32"),
        (TColumnSchema(precision=64), "Int64"),
        (TColumnSchema(), "Int64"),  # No precision key at all
    ],
)
def test_to_db_integer_type_valid(column, expected_type):
    mapper = ClickHouseTypeMapper(capabilities=None)
    assert mapper.to_db_integer_type(column) == expected_type


def test_to_db_integer_type_invalid():
    mapper = ClickHouseTypeMapper(capabilities=None)
    with pytest.raises(ValueError):
        mapper.to_db_integer_type(TColumnSchema(precision=128))


@pytest.mark.parametrize(
    "db_type,expected_type",
    [
        ("Int8", "bigint"),
        ("Int16", "bigint"),
        ("Int32", "bigint"),
        ("Int64", "bigint"),
        ("UInt8", "bigint"),
        ("UInt16", "bigint"),
        ("UInt32", "bigint"),
        # does not fit into an `Int64`
        ("UInt64", "text"),
    ],
)
def test_from_destination_type_clickhouse_integers(db_type, expected_type):
    mapper = ClickHouseTypeMapper(capabilities=None)
    # Should map ClickHouse integer types to 'bigint'
    assert mapper.from_destination_type(db_type) == {"data_type": expected_type}
    assert mapper.from_destination_type(f"Nullable({db_type})") == {"data_type": expected_type}


def test_from_destination_type_clickhouse_unsigned_precision():
    """A signed type with the same number of bits is too small for an unsigned one"""
    mapper = ClickHouseTypeMapper(capabilities=None)
    assert mapper.from_destination_type("UInt16", 16, 0) == {"data_type": "bigint"}


def test_from_destination_type_clickhouse_float32():
    mapper = ClickHouseTypeMapper(capabilities=None)
    assert mapper.from_destination_type("Float32") == {"data_type": "double"}
    assert mapper.from_destination_type("Nullable(Float32)") == {"data_type": "double"}
