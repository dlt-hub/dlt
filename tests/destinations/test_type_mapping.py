from typing import Optional, Tuple, cast

import pytest

from dlt.common.destination import Destination
from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.schema.typing import TColumnSchema, TColumnType
from dlt.destinations import bigquery, snowflake
from dlt.destinations.impl.bigquery.factory import BigQueryTypeMapper
from dlt.destinations.impl.snowflake.factory import SnowflakeTypeMapper


NAIVE_TIMESTAMP: TColumnType = {"data_type": "timestamp", "timezone": False}


@pytest.mark.parametrize(
    "column,expected",
    [
        ({"data_type": "text", "precision": 50, "scale": 2}, "VARCHAR(50)"),
        ({"data_type": "time", "precision": 3, "scale": 2}, "TIME(3)"),
        ({"data_type": "decimal", "precision": 10, "scale": 3}, "NUMBER(10,3)"),
    ],
    ids=["text_stale_scale", "time_stale_scale", "decimal"],
)
def test_scale_used_only_for_decimal(column: TColumnSchema, expected: str) -> None:
    mapper = SnowflakeTypeMapper(snowflake()._raw_capabilities())
    column = cast(TColumnSchema, {"name": "col", **column})
    table = cast(PreparedTableSchema, {"name": "table", "columns": {"col": column}})
    assert mapper.to_destination_type(column, table) == expected


@pytest.mark.parametrize(
    "precision,scale,expected",
    [
        (None, None, "NUMERIC(38,9)"),
        (29, 0, "NUMERIC(29,0)"),
        (30, 0, "BIGNUMERIC(30,0)"),
        (31, 2, "NUMERIC(31,2)"),
        (32, 2, "BIGNUMERIC(32,2)"),
        (38, 2, "BIGNUMERIC(38,2)"),
        (38, 10, "BIGNUMERIC(38,10)"),
        (76, 38, "BIGNUMERIC(76,38)"),
    ],
)
def test_bigquery_decimal_fits_numeric(
    precision: Optional[int], scale: Optional[int], expected: str
) -> None:
    mapper = BigQueryTypeMapper(bigquery()._raw_capabilities())
    column: TColumnSchema = {"name": "col", "data_type": "decimal"}
    if precision is not None:
        column.update({"precision": precision, "scale": scale})
    assert mapper.to_db_decimal_type(column) == expected


@pytest.mark.parametrize(
    "destination_type,db_type,precision_scale,expected",
    [
        ("duckdb", "FLOAT", (24, 0), {"data_type": "double", "precision": 24, "scale": 0}),
        ("duckdb", "UTINYINT", (None, None), {"data_type": "bigint"}),
        ("duckdb", "USMALLINT", (None, None), {"data_type": "bigint"}),
        ("duckdb", "UINTEGER", (None, None), {"data_type": "bigint"}),
        # does not fit into a `BIGINT`
        ("duckdb", "UBIGINT", (None, None), {"data_type": "text"}),
        ("duckdb", "TIMESTAMP_S", (None, None), {**NAIVE_TIMESTAMP, "precision": 0}),
        ("duckdb", "TIMESTAMP_MS", (None, None), {**NAIVE_TIMESTAMP, "precision": 3}),
        ("duckdb", "TIMESTAMP", (None, None), {**NAIVE_TIMESTAMP, "precision": 6}),
        ("duckdb", "TIMESTAMP_NS", (None, None), {**NAIVE_TIMESTAMP, "precision": 9}),
        ("duckdb", "TIMESTAMP WITH TIME ZONE", (None, None), {"data_type": "timestamp"}),
        ("duckdb", "DECIMAL(10,2)[]", (None, None), {"data_type": "text"}),
        ("duckdb", "STRUCT(a DECIMAL(10,2))[]", (None, None), {"data_type": "text"}),
        ("postgres", "real", (24, None), {"data_type": "double", "precision": 24}),
        ("postgres", "timestamp without time zone", (None, None), NAIVE_TIMESTAMP),
        (
            "postgres",
            "numeric",
            (None, None),
            {"data_type": "decimal", "precision": 76, "scale": 38},
        ),
        ("postgres", "money", (None, None), {"data_type": "decimal", "precision": 19, "scale": 2}),
        ("postgres", "json", (None, None), {"data_type": "json"}),
        ("postgres", "jsonpath", (None, None), {"data_type": "text"}),
        ("redshift", "real", (24, None), {"data_type": "double", "precision": 24}),
        ("databricks", "float", (None, None), {"data_type": "double"}),
        ("databricks", "timestamp_ntz", (None, None), NAIVE_TIMESTAMP),
        (
            "databricks",
            "decimal(10,2)",
            (None, None),
            {"data_type": "decimal", "precision": 10, "scale": 2},
        ),
        ("databricks", "varchar(50)", (None, None), {"data_type": "text"}),
        ("databricks", "time(6)", (None, None), {"data_type": "text"}),
        ("databricks", "struct<a:decimal(10,2)>", (None, None), {"data_type": "text"}),
        (
            "bigquery",
            "NUMERIC(10, 2)",
            (None, None),
            {"data_type": "decimal", "precision": 10, "scale": 2},
        ),
        ("bigquery", "INTEGER", (None, None), {"data_type": "bigint"}),
        ("bigquery", "FLOAT", (None, None), {"data_type": "double"}),
        ("bigquery", "BOOLEAN", (None, None), {"data_type": "bool"}),
        ("mssql", "real", (24, None), {"data_type": "double", "precision": 24}),
        ("mssql", "numeric", (10, 2), {"data_type": "decimal", "precision": 10, "scale": 2}),
        ("mssql", "numeric", (38, 0), {"data_type": "wei"}),
        ("mssql", "money", (19, 4), {"data_type": "decimal", "precision": 19, "scale": 4}),
        ("mssql", "smallmoney", (10, 4), {"data_type": "decimal", "precision": 10, "scale": 4}),
        ("mssql", "datetime", (None, None), {**NAIVE_TIMESTAMP, "precision": 3}),
        ("mssql", "smalldatetime", (None, None), NAIVE_TIMESTAMP),
        ("mssql", "binary", (None, None), {"data_type": "binary"}),
        ("mssql", "image", (None, None), {"data_type": "binary"}),
        ("mssql", "timestamp", (None, None), {"data_type": "binary"}),
        ("synapse", "money", (19, 4), {"data_type": "decimal", "precision": 19, "scale": 4}),
        ("athena", "float", (None, None), {"data_type": "double"}),
        ("athena", "real", (None, None), {"data_type": "double"}),
        ("athena", "char(3)", (None, None), {"data_type": "text"}),
        ("athena", "integer", (None, None), {"data_type": "bigint"}),
        ("athena", "timestamp(3) with time zone", (None, None), {"data_type": "timestamp"}),
        (
            "athena",
            "decimal(10,2)",
            (None, None),
            {"data_type": "decimal", "precision": 10, "scale": 2},
        ),
        ("athena", "interval day to second", (None, None), {"data_type": "text"}),
        ("athena", "array(integer)", (None, None), {"data_type": "text"}),
        ("dremio", "INTEGER", (None, None), {"data_type": "bigint"}),
    ],
    ids=lambda v: v if isinstance(v, str) else "",
)
def test_from_destination_type_not_created_by_dlt(
    destination_type: str,
    db_type: str,
    precision_scale: Tuple[Optional[int], Optional[int]],
    expected: TColumnType,
) -> None:
    caps = Destination.from_reference(destination_type)._raw_capabilities()
    assert caps.type_mapper(caps).from_destination_type(db_type, *precision_scale) == expected
