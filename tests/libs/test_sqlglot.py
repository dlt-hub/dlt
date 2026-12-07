from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, List, Optional, Set, Tuple, cast
import importlib
import pytest
import sqlglot
import sqlglot.expressions as sge
from sqlglot.errors import OptimizeError
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify

from dlt.common.libs.sqlglot import (
    DLT_SUBQUERY_NAME,
    TSqlGlotDialect,
    build_column_literal,
    build_literal_sqlglot_type,
    build_typed_literal,
    filter_select_column_names,
    from_sqlglot_type,
    get_select_column_names,
    migrate_order_and_limit,
    to_sqlglot_type,
    uuid_expr_for_dialect,
    validate_no_star_select,
    build_outer_select_statement,
    reorder_or_adjust_outer_select,
    normalize_query_identifiers,
    has_pure_column_projection,
    get_left_source_qualifier,
    is_ddl_statement,
    where_on_output,
)
from dlt.common.destination import Destination
from dlt.common.normalizers.naming.snake_case import NamingConvention as SnakeCaseNaming
from dlt.common.schema.typing import TColumnSchema, TDataType, TColumnType, TTableSchemaColumns
from dlt.common.schema.exceptions import CannotCoerceNullException
from dlt.common.schema.utils import dlt_load_id_column


@pytest.mark.parametrize(
    "dlt_type, expected_sqlglot_type",
    [
        ("json", sge.DataType.Type.JSON),
        ("text", sge.DataType.Type.TEXT),
        ("double", sge.DataType.Type.DOUBLE),
        ("bool", sge.DataType.Type.BOOLEAN),
        ("date", sge.DataType.Type.DATE),
        ("timestamp", sge.DataType.Type.TIMESTAMP),
        ("bigint", sge.DataType.Type.BIGINT),
        ("binary", sge.DataType.Type.VARBINARY),
        ("time", sge.DataType.Type.TIME),
        ("decimal", sge.DataType.Type.DECIMAL),
    ],
)
@pytest.mark.parametrize("use_named_type", [True, False])
def test_to_sqlglot(
    dlt_type: TDataType,
    expected_sqlglot_type: sge.DataType.Type,
    use_named_type: bool,
) -> None:
    """Test basic dlt type to SQLGlot type enum"""
    sqlglot_type = to_sqlglot_type(dlt_type, use_named_types=use_named_type)
    assert sqlglot_type == sge.DataType.build(expected_sqlglot_type)


def _from_sqlglot_cases() -> list[tuple[sge.DataType.Type, Optional[TDataType]]]:
    """Define explicit SQLGlot enum to dlt type mapping.Other types default to `text`"""
    mapping: dict[sge.DataType.Type, Optional[TDataType]] = {
        sge.DataType.Type.OBJECT: "json",
        sge.DataType.Type.STRUCT: "json",
        sge.DataType.Type.NESTED: "json",
        sge.DataType.Type.ARRAY: "json",
        sge.DataType.Type.LIST: "json",
        sge.DataType.Type.JSON: "json",
        # TEXT
        sge.DataType.Type.CHAR: "text",
        sge.DataType.Type.NCHAR: "text",
        sge.DataType.Type.NVARCHAR: "text",
        sge.DataType.Type.TEXT: "text",
        sge.DataType.Type.VARCHAR: "text",
        sge.DataType.Type.NAME: "text",
        # SIGNED_INTEGER
        sge.DataType.Type.BIGINT: "bigint",
        sge.DataType.Type.INT: "bigint",
        sge.DataType.Type.INT128: "bigint",
        sge.DataType.Type.INT256: "bigint",
        sge.DataType.Type.MEDIUMINT: "bigint",
        sge.DataType.Type.SMALLINT: "bigint",
        sge.DataType.Type.TINYINT: "bigint",
        # UNSIGNED_INTEGER
        sge.DataType.Type.UBIGINT: "bigint",
        sge.DataType.Type.UINT: "bigint",
        sge.DataType.Type.UINT128: "bigint",
        sge.DataType.Type.UINT256: "bigint",
        sge.DataType.Type.UMEDIUMINT: "bigint",
        sge.DataType.Type.USMALLINT: "bigint",
        sge.DataType.Type.UTINYINT: "bigint",
        # other INTEGER
        sge.DataType.Type.BIT: "bigint",
        # FLOAT
        sge.DataType.Type.DOUBLE: "double",
        sge.DataType.Type.FLOAT: "double",
        # DECIMAL
        sge.DataType.Type.BIGDECIMAL: "decimal",
        sge.DataType.Type.DECIMAL: "decimal",
        sge.DataType.Type.MONEY: "decimal",
        sge.DataType.Type.SMALLMONEY: "decimal",
        sge.DataType.Type.UDECIMAL: "decimal",
        # TEMPORAL
        sge.DataType.Type.DATE: "date",
        sge.DataType.Type.DATE32: "date",
        sge.DataType.Type.DATETIME: "date",
        sge.DataType.Type.DATETIME64: "date",
        sge.DataType.Type.TIMESTAMP: "timestamp",
        sge.DataType.Type.TIMESTAMPNTZ: "timestamp",
        sge.DataType.Type.TIMESTAMPLTZ: "timestamp",
        sge.DataType.Type.TIMESTAMPTZ: "timestamp",
        sge.DataType.Type.TIMESTAMP_MS: "timestamp",
        sge.DataType.Type.TIMESTAMP_NS: "timestamp",
        sge.DataType.Type.TIMESTAMP_S: "timestamp",
        sge.DataType.Type.TIME: "time",
        sge.DataType.Type.TIMETZ: "time",
        # binary
        sge.DataType.Type.VARBINARY: "binary",
        # BOOLEAN
        sge.DataType.Type.BOOLEAN: "bool",
        # UNKNOWN
        sge.DataType.Type.UNKNOWN: None,
        sge.DataType.Type.NULL: None,
    }

    try:
        mapping[sge.DataType.Type.UDOUBLE] = "decimal"
    except AttributeError:
        pass

    try:
        mapping[sge.DataType.Type.DATETIME2] = "date"
    except AttributeError:
        pass

    try:
        mapping[sge.DataType.Type.SMALLDATETIME] = "date"
    except AttributeError:
        pass

    try:
        mapping[sge.DataType.Type.UNION] = "json"
    except AttributeError:
        pass

    try:
        mapping[sge.DataType.Type.LIST] = "json"
    except AttributeError:
        pass

    try:
        mapping[sge.DataType.Type.VECTOR] = "json"
    except AttributeError:
        pass

    try:
        mapping[sge.DataType.Type.DECIMAL32] = "decimal"
        mapping[sge.DataType.Type.DECIMAL64] = "decimal"
        mapping[sge.DataType.Type.DECIMAL128] = "decimal"
        mapping[sge.DataType.Type.DECIMAL256] = "decimal"
    except AttributeError:
        pass

    # "text" is the default dlt data_type
    return [(sqlglot_type, mapping.get(sqlglot_type, "text")) for sqlglot_type in sge.DataType.Type]


@pytest.mark.parametrize("sqlglot_type, expected_dlt_type", _from_sqlglot_cases())
def test_from_sqlglot(sqlglot_type: sge.DataType.Type, expected_dlt_type: TDataType) -> None:
    """Test SQLGlot enum to dlt type mapping"""
    dlt_hints = from_sqlglot_type(sqlglot_type)
    assert dlt_hints.get("data_type") == expected_dlt_type


@pytest.mark.parametrize(
    "precision, expected_sqlglot_type",
    [
        (-1, sge.DataType.Type.BIGINT),
        (0, sge.DataType.Type.BIGINT),
        (3, sge.DataType.Type.TINYINT),
        (5, sge.DataType.Type.SMALLINT),
        (8, sge.DataType.Type.MEDIUMINT),
        (10, sge.DataType.Type.INT),
        (19, sge.DataType.Type.BIGINT),
        (39, sge.DataType.Type.INT128),
        (78, sge.DataType.Type.INT256),
    ],
)
def test_to_sqlglot_integer_with_precision(
    precision: int,
    expected_sqlglot_type: sge.DataType.Type,
) -> None:
    """Test dlt `bigint` with precision to a named SQLGlot type"""
    sqlglot_type = to_sqlglot_type(dlt_type="bigint", precision=precision, use_named_types=True)
    assert sqlglot_type == sge.DataType.build(expected_sqlglot_type)


@pytest.mark.parametrize("nullable", [None, True, False])
@pytest.mark.parametrize("use_named_type", [True, False])
def test_to_sqlglot_with_nullable(nullable: Optional[bool], use_named_type: bool) -> None:
    """Test dlt `nullable` hint to SQLGlot data type object."""
    sqlglot_type = to_sqlglot_type("bigint", nullable=nullable, use_named_types=use_named_type)
    if nullable is None:
        assert "nullable" not in sqlglot_type.args
    else:
        assert sqlglot_type.args.get("nullable") == nullable


@pytest.mark.parametrize("nullable", [None, True, False])
def test_from_sqlglot_with_nullable(nullable: Optional[bool]) -> None:
    """Test SQLGlot data type object to dlt hints (nullable)"""
    sqlglot_type = (
        sge.DataType.build("bigint")
        if nullable is None
        else sge.DataType.build("bigint", nullable=nullable)
    )

    dlt_type = from_sqlglot_type(sqlglot_type)
    if nullable is None:
        assert "nullable" not in dlt_type
    else:
        assert dlt_type.get("nullable") == nullable


@pytest.mark.parametrize(
    "timezone, expected_sqlglot_type",
    [
        (None, sge.DataType.Type.TIMESTAMP),
        (True, sge.DataType.Type.TIMESTAMPTZ),
        (False, sge.DataType.Type.TIMESTAMPNTZ),
    ],
)
def test_to_sqlglot_timestamp_with_timezone(timezone, expected_sqlglot_type) -> None:
    """Test dlt `timestamp` with timezone to a named SQLGlot type"""
    sqlglot_type = to_sqlglot_type("timestamp", timezone=timezone, use_named_types=False)
    assert sqlglot_type == sge.DataType.build(expected_sqlglot_type)


@pytest.mark.parametrize(
    "sqlglot_type, expected_timezone",
    [
        (sge.DataType.Type.TIMESTAMP, None),  # default value
        (sge.DataType.Type.TIMESTAMPNTZ, False),
        (sge.DataType.Type.TIMESTAMPLTZ, True),
        (sge.DataType.Type.TIMESTAMPTZ, True),
        (sge.DataType.Type.TIMESTAMP_S, False),
        (sge.DataType.Type.TIMESTAMP_MS, False),
        (sge.DataType.Type.TIMESTAMP_NS, False),
    ],
)
def test_from_sqlglot_timestamp_with_timezone(
    sqlglot_type: sge.DataType.Type, expected_timezone: Optional[bool]
) -> None:
    """Test named SQLGlot type to dlt hints (timezone)"""
    dlt_type = from_sqlglot_type(sqlglot_type)
    if expected_timezone is None:
        assert "timezone" not in dlt_type
    else:
        assert dlt_type.get("timezone") == expected_timezone


@pytest.mark.parametrize(
    "timezone, expected_sqlglot_type",
    [
        (None, sge.DataType.Type.TIME),
        (True, sge.DataType.Type.TIMETZ),
        (False, sge.DataType.Type.TIME),
    ],
)
def test_to_sqlglot_time_with_timezone(timezone, expected_sqlglot_type) -> None:
    """Test dlt `time` with timezone to a named SQLGlot type"""
    sqlglot_type = to_sqlglot_type("time", timezone=timezone, use_named_types=False)
    assert sqlglot_type == sge.DataType.build(expected_sqlglot_type)


@pytest.mark.parametrize(
    "sqlglot_type, expected_timezone",
    [
        (sge.DataType.Type.TIME, False),
        (sge.DataType.Type.TIMETZ, True),
    ],
)
def test_from_sqlglot_time_with_timezone(
    sqlglot_type: sge.DataType.Type, expected_timezone: Optional[bool]
) -> None:
    """Test named SQLGlot type to dlt hints (timezone)"""
    dlt_type = from_sqlglot_type(sqlglot_type)
    if expected_timezone is None:
        assert "timezone" not in dlt_type
    else:
        assert dlt_type.get("timezone") == expected_timezone


@pytest.mark.parametrize(
    "precision, expected_sqlglot_type",
    [
        (None, sge.DataType.Type.TIMESTAMP),  # default value
        (0, sge.DataType.Type.TIMESTAMP_S),
        (3, sge.DataType.Type.TIMESTAMP_MS),
        (9, sge.DataType.Type.TIMESTAMP_NS),
    ],
)
def test_to_sqlglot_timestamp_with_precision(
    precision: Optional[int], expected_sqlglot_type: sge.DataType.Type
) -> None:
    """Test dlt `timestamp` with precision to a named SQLGlot type"""
    sqlglot_type = to_sqlglot_type("timestamp", precision=precision, use_named_types=True)
    assert sqlglot_type == sge.DataType.build(expected_sqlglot_type)


@pytest.mark.parametrize(
    "sqlglot_type, expected_precision",
    [
        (sge.DataType.Type.TIMESTAMP, None),  # default value
        (sge.DataType.Type.TIMESTAMP_S, None),
        (sge.DataType.Type.TIMESTAMP_MS, None),
        (sge.DataType.Type.TIMESTAMP_NS, None),
    ],
)
def test_from_sqlglot_timestamp_with_precision(
    sqlglot_type: sge.DataType.Type, expected_precision: Optional[int]
) -> None:
    dlt_type = from_sqlglot_type(sqlglot_type)
    if expected_precision is None:
        assert "precision" not in dlt_type
    else:
        assert dlt_type.get("precision") == expected_precision


@pytest.mark.parametrize(
    "hints, expected_sqlglot_type",
    [
        ({"data_type": "decimal", "precision": 10, "scale": 2}, sge.DataType.Type.DECIMAL),
        ({"data_type": "bigint", "precision": 17}, sge.DataType.Type.INT),
        ({"data_type": "timestamp", "precision": 0}, sge.DataType.Type.TIMESTAMP),
        (
            {"data_type": "timestamp", "precision": 5, "timezone": True},
            sge.DataType.Type.TIMESTAMPTZ,
        ),
        (
            {"data_type": "timestamp", "precision": 4, "timezone": False},
            sge.DataType.Type.TIMESTAMPNTZ,
        ),
        (
            {"data_type": "timestamp", "precision": 4, "timezone": False},
            sge.DataType.Type.TIMESTAMPNTZ,
        ),
        (
            {"data_type": "time", "precision": 4, "timezone": False},
            sge.DataType.Type.TIME,
        ),
        (
            {"data_type": "time", "precision": 5, "timezone": True},
            sge.DataType.Type.TIMETZ,
        ),
        ({"data_type": "text", "precision": 100}, sge.DataType.Type.TEXT),
        ({"data_type": "binary", "precision": 98}, sge.DataType.Type.VARBINARY),
    ],
)
def test_from_and_to_sqlglot_parameterized_types(
    hints: TColumnType,
    expected_sqlglot_type: sge.DataType.Type,
) -> None:
    """Test dlt hints to SQLGlot and SQLGlot to dlt hints
    using parameterized SQLGlot types.
    """
    dlt_type: TDataType = hints.pop("data_type")

    # create a parameterized SQLGlot DataType
    annotated_sqlglot_type = to_sqlglot_type(
        dlt_type=dlt_type,
        nullable=hints.get("nullable"),
        precision=hints.get("precision"),
        scale=hints.get("scale"),
        timezone=hints.get("timezone"),
        use_named_types=False,
    )
    assert annotated_sqlglot_type.this == expected_sqlglot_type

    # retrieve hints from DataType object; hints are not passed to `from_sqlglot_type()`
    inferred_dlt_type = from_sqlglot_type(annotated_sqlglot_type)
    assert inferred_dlt_type == {"data_type": dlt_type, **hints}


NORMALIZE_DIALECTS = [
    "duckdb",
    "bigquery",
    "clickhouse",
    "redshift",
    "sqlite",
    "athena",
    "snowflake",
    "postgres",
    "tsql",
    "databricks",
    "presto",
    "fabric",
]


def _make_columns(
    names: list[str], data_type: TDataType = "text", nullable: bool = True
) -> TTableSchemaColumns:
    return {n: {"name": n, "data_type": data_type, "nullable": nullable} for n in names}


@pytest.mark.parametrize("dialect", NORMALIZE_DIALECTS)
def test_uuid_expr_for_dialect(dialect: TSqlGlotDialect) -> None:
    """Test that uuid_expr_for_dialect returns a valid expression for each dialect."""
    expr = uuid_expr_for_dialect(dialect, "test_load_id_123")
    assert isinstance(expr, sge.Expression)
    sql = expr.sql(dialect)
    assert len(sql) > 0

    if dialect == "redshift":
        assert "test_load_id_123" in sql
    elif dialect == "clickhouse":
        assert "generateuuidv4" in sql.lower()
    elif dialect == "athena":
        assert "CAST" in sql.upper()


@pytest.mark.parametrize(
    "sql, dialect, expected",
    [
        ("SELECT a, b, c FROM t", "duckdb", ["a", "b", "c"]),
        ("SELECT col1 AS a, col2 AS b FROM t", "duckdb", ["a", "b"]),
        ("SELECT t.a, t.b FROM t", "duckdb", ["a", "b"]),
        ("SELECT a, t.b, col AS c FROM t", "duckdb", ["a", "b", "c"]),
        ("SELECT `t`.`col_a`, `t`.`col_b` FROM t", "bigquery", ["col_a", "col_b"]),
    ],
    ids=["simple", "aliased", "qualified", "mixed", "bigquery_dot"],
)
def test_get_select_column_names(sql: str, dialect: str, expected: List[str]) -> None:
    parsed: sge.Select = sqlglot.parse_one(sql, read=dialect)  # type: ignore[assignment]
    assert get_select_column_names(parsed.selects, dialect) == expected  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "sql",
    ["SELECT * FROM t", "SELECT t.* FROM t"],
    ids=["bare_star", "qualified_star"],
)
def test_get_select_column_names_star_raises(sql: str) -> None:
    parsed: sge.Select = sqlglot.parse_one(sql, read="duckdb")  # type: ignore[assignment]
    with pytest.raises(ValueError, match="Star"):
        get_select_column_names(parsed.selects)


@pytest.mark.parametrize(
    "sql, discard, expected",
    [
        ("SELECT a, b, c, d FROM t", {"b", "d"}, ["a", "c"]),
        ("SELECT a, b, c, d FROM t", {"d", "b"}, ["a", "c"]),
        ("SELECT d, c, b, a FROM t", {"b", "d"}, ["c", "a"]),
        ("SELECT col AS a, t.b, c FROM t", {"b"}, ["a", "c"]),
        ("SELECT a, b, c FROM t", set(), ["a", "b", "c"]),
        ("SELECT a, b, c FROM t", {"x"}, ["a", "b", "c"]),
        ("SELECT a, b, c FROM t", {"a", "b", "c"}, []),
    ],
    ids=[
        "middle_columns",
        "discard_set_order_irrelevant",
        "preserves_select_order",
        "mixed_expr_types",
        "empty_discard",
        "no_match",
        "discard_all",
    ],
)
def test_filter_select_column_names(sql: str, discard: Set[str], expected: List[str]) -> None:
    parsed: sge.Select = sqlglot.parse_one(sql, read="duckdb")  # type: ignore[assignment]
    result = filter_select_column_names(parsed.selects, discard, str.lower)
    assert result == expected


def test_validate_no_star_select() -> None:
    """Test that star selects are rejected and explicit column selects pass."""
    star_select: sge.Select = sqlglot.parse_one("SELECT * FROM t", read="duckdb")  # type: ignore[assignment]
    with pytest.raises(ValueError, match="SELECT \\*"):
        validate_no_star_select(star_select, "duckdb")

    qualified_star: sge.Select = sqlglot.parse_one("SELECT t.* FROM t", read="duckdb")  # type: ignore[assignment]
    with pytest.raises(ValueError, match="SELECT \\*"):
        validate_no_star_select(qualified_star, "duckdb")

    explicit_select: sge.Select = sqlglot.parse_one("SELECT a, b FROM t", read="duckdb")  # type: ignore[assignment]
    validate_no_star_select(explicit_select, "duckdb")


@pytest.mark.parametrize("dialect", NORMALIZE_DIALECTS)
def test_build_outer_select_statement(dialect: TSqlGlotDialect) -> None:
    """Test that build_outer_select_statement wraps query in subquery correctly."""
    casefold = str.lower

    # simple case: columns match select order -> no reordering
    parsed: sge.Select = sqlglot.parse_one("SELECT a, b FROM t", read=dialect)  # type: ignore[assignment]
    columns = _make_columns(["a", "b"])
    outer, needs_reorder = build_outer_select_statement(dialect, parsed, columns, casefold)
    assert isinstance(outer, sge.Select)
    assert not needs_reorder
    sql = outer.sql(dialect)
    assert DLT_SUBQUERY_NAME in sql

    # reorder case: columns in different order -> needs reordering
    columns_reordered = _make_columns(["b", "a"])
    outer2, needs_reorder2 = build_outer_select_statement(
        dialect, parsed, columns_reordered, casefold
    )
    assert needs_reorder2

    # aliased input
    parsed_aliased: sge.Select = sqlglot.parse_one("SELECT col AS a FROM t", read=dialect)  # type: ignore[assignment]
    columns_alias = _make_columns(["a"])
    outer3, needs_reorder3 = build_outer_select_statement(
        dialect, parsed_aliased, columns_alias, casefold
    )
    assert not needs_reorder3
    aliases = [sel.alias for sel in outer3.selects]
    assert "a" in aliases


@pytest.mark.parametrize("dialect", NORMALIZE_DIALECTS)
def test_reorder_or_adjust_outer_select(dialect: TSqlGlotDialect) -> None:
    """Test reordering, NULL insertion for missing nullable, and error for non-nullable."""
    casefold = str.lower

    # reorders to schema order
    parsed: sge.Select = sqlglot.parse_one("SELECT a, b FROM t", read=dialect)  # type: ignore[assignment]
    columns_ab = _make_columns(["a", "b"])
    outer, _ = build_outer_select_statement(dialect, parsed, columns_ab, casefold)
    columns_ba = _make_columns(["b", "a"])
    reorder_or_adjust_outer_select(outer, columns_ba, casefold, "test_schema", "test_table")
    aliases = [sel.alias for sel in outer.selects]
    assert aliases == ["b", "a"]

    # missing nullable column -> NULL alias added
    parsed2: sge.Select = sqlglot.parse_one("SELECT a FROM t", read=dialect)  # type: ignore[assignment]
    columns_with_extra = _make_columns(["a", "c"])
    outer2, _ = build_outer_select_statement(dialect, parsed2, columns_with_extra, casefold)
    reorder_or_adjust_outer_select(
        outer2, columns_with_extra, casefold, "test_schema", "test_table"
    )
    aliases2 = [sel.alias for sel in outer2.selects]
    assert "c" in aliases2
    c_expr = outer2.selects[1]
    assert isinstance(c_expr.this, sge.Null)

    # missing non-nullable column -> CannotCoerceNullException
    parsed3: sge.Select = sqlglot.parse_one("SELECT a FROM t", read=dialect)  # type: ignore[assignment]
    columns_non_nullable: TTableSchemaColumns = {
        "a": {"name": "a", "data_type": "text", "nullable": True},
        "required": {"name": "required", "data_type": "text", "nullable": False},
    }
    outer3, _ = build_outer_select_statement(dialect, parsed3, columns_non_nullable, casefold)
    with pytest.raises(CannotCoerceNullException):
        reorder_or_adjust_outer_select(
            outer3, columns_non_nullable, casefold, "test_schema", "test_table"
        )

    # extra column in select but not in schema -> dropped
    parsed4: sge.Select = sqlglot.parse_one("SELECT a, b, extra FROM t", read=dialect)  # type: ignore[assignment]
    columns_only_ab = _make_columns(["a", "b"])
    outer4, needs_reorder4 = build_outer_select_statement(
        dialect, parsed4, columns_only_ab, casefold
    )
    assert needs_reorder4
    reorder_or_adjust_outer_select(outer4, columns_only_ab, casefold, "test_schema", "test_table")
    aliases4 = [sel.alias for sel in outer4.selects]
    assert aliases4 == ["a", "b"]


@pytest.mark.parametrize(
    "naming_convention",
    [
        "snake_case",
        "tests.common.cases.normalizers.sql_upper",
        "tests.common.cases.normalizers.title_case",
    ],
)
def test_normalize_query_identifiers(naming_convention: str) -> None:
    # import the naming convention module
    if naming_convention == "snake_case":
        naming_module_path = "dlt.common.normalizers.naming.snake_case"
    else:
        naming_module_path = naming_convention
    naming_module = importlib.import_module(naming_module_path)
    naming = naming_module.NamingConvention()

    # test query with mixed case, paths, and aliases (including __ in table/alias names)
    query = cast(
        sge.Query,
        sqlglot.parse_one("""
            SELECT
                MyColumn AS MyAlias,
                nested__column,
                user__comments__id AS User__Comments__Id,
                value__v_double AS value__v__alias,
                t.col1
            FROM my_schema.MyTable
            JOIN my_schema.User__Comments AS User__Table__Alias ON MyTable.id = User__Table__Alias.user_id
            WHERE AnotherColumn > 10
        """),
    )

    normalized = normalize_query_identifiers(query, naming)
    normalized_sql = normalized.sql()

    # verify table name normalized but schema name unchanged
    assert "my_schema" in normalized_sql  # schema name should be unchanged
    expected_table = naming.normalize_table_identifier("MyTable")
    assert expected_table in normalized_sql

    # verify simple column names normalized
    expected_col1 = naming.normalize_identifier("MyColumn")
    expected_col2 = naming.normalize_identifier("AnotherColumn")
    assert expected_col1 in normalized_sql
    assert expected_col2 in normalized_sql

    # verify aliases normalized
    expected_alias = naming.normalize_identifier("MyAlias")
    assert expected_alias in normalized_sql

    # verify paths preserved (using normalize_path, not normalize_identifier)
    expected_nested = naming.normalize_path("nested__column")
    expected_user_path = naming.normalize_path("user__comments__id")
    expected_variant = naming.normalize_path("value__v_double")
    assert expected_nested in normalized_sql
    assert expected_user_path in normalized_sql
    assert expected_variant in normalized_sql

    # verify nested table name preserved
    expected_nested_table = naming.normalize_tables_path("User__Comments")
    assert expected_nested_table in normalized_sql

    # verify aliases with __ preserved (using normalize_path for aliases)
    expected_col_alias_with_path = naming.normalize_path("User__Comments__Id")
    expected_variant_alias = naming.normalize_path("value__v__alias")
    expected_table_alias_with_path = naming.normalize_path("User__Table__Alias")
    assert expected_col_alias_with_path in normalized_sql
    assert expected_variant_alias in normalized_sql
    assert expected_table_alias_with_path in normalized_sql


def test_normalize_query_identifiers_table_qualified_columns() -> None:
    """Table qualifiers in column references must use normalize_tables_path,
    consistent with the FROM clause table name normalization."""

    class _TablePrefixNaming(SnakeCaseNaming):
        """Naming convention where normalize_table_identifier diverges from
        normalize_identifier — table names get a 'tbl_' prefix."""

        def normalize_table_identifier(self, identifier: str) -> str:
            return "tbl_" + super().normalize_table_identifier(identifier)

    naming = _TablePrefixNaming()

    query = cast(
        sge.Query,
        sqlglot.parse_one(
            "SELECT MyTable.my_col, MyTable.other_col FROM MyTable WHERE MyTable.id > 10"
        ),
    )

    normalized = normalize_query_identifiers(query, naming)
    normalized_sql = normalized.sql()

    # table name in FROM and table qualifiers in column references must both
    # go through normalize_tables_path → "tbl_my_table"
    expected_table = naming.normalize_tables_path("MyTable")
    assert expected_table == "tbl_my_table"

    assert f"FROM {expected_table}" in normalized_sql
    assert f"{expected_table}.my_col" in normalized_sql
    assert f"{expected_table}.other_col" in normalized_sql
    assert f"{expected_table}.id" in normalized_sql


@pytest.mark.parametrize(
    "query,expected",
    [
        ("SELECT a, b FROM t", True),
        ("SELECT * FROM t", True),
        ("SELECT a AS x FROM t", False),
        ("SELECT COUNT(a) FROM t", False),
        ("SELECT DISTINCT a FROM t", False),
        ("SELECT a FROM t GROUP BY a", False),
        ("SELECT t.a FROM t JOIN u ON t.id = u.id", False),
    ],
    ids=["plain-columns", "star", "alias", "aggregate", "distinct", "group-by", "join"],
)
def test_has_pure_column_projection(query: str, expected: bool) -> None:
    assert has_pure_column_projection(cast(sge.Query, sqlglot.parse_one(query))) is expected


@pytest.mark.parametrize(
    "dialect,query,expected",
    [
        pytest.param("duckdb", "SELECT * FROM t", "t", id="table"),
        pytest.param("duckdb", "SELECT * FROM t AS x", "x", id="aliased-table"),
        pytest.param("duckdb", "SELECT * FROM (SELECT 1) AS s", "s", id="derived-table"),
        pytest.param("duckdb", "SELECT * FROM (SELECT 1)", None, id="unaliased-derived-table"),
        pytest.param(
            "duckdb", "SELECT * FROM read_parquet('a.parquet') AS x", "x", id="table-function"
        ),
        pytest.param(
            "duckdb", "SELECT * FROM read_parquet('a.parquet')", None, id="unaliased-table-function"
        ),
        pytest.param(
            "duckdb", "SELECT * FROM generate_series(1, 3) AS g(n)", "g", id="aliased-columns"
        ),
        pytest.param("snowflake", "SELECT * FROM TABLE(my_udtf(1)) AS x", "x", id="udtf"),
        pytest.param("snowflake", "SELECT * FROM @my_stage AS s", "s", id="stage"),
        pytest.param("postgres", "SELECT * FROM (VALUES (1)) AS v(a)", "v", id="values"),
        # bigquery binds the alias to the unnested element, not to the source
        pytest.param("bigquery", "SELECT * FROM UNNEST([1, 2]) AS x", None, id="unnest"),
    ],
)
def test_get_left_source_qualifier(dialect: str, query: str, expected: Optional[str]) -> None:
    query_expr = cast(sge.Query, sqlglot.parse_one(query, read=dialect))
    assert get_left_source_qualifier(query_expr) == expected


def _wrap_and_migrate(query: str, *projection: str) -> Tuple[sge.Select, sge.Query]:
    """Wrap `query` as a derived table selecting `projection`, then migrate its ORDER BY/LIMIT."""
    subquery = cast(sge.Query, sqlglot.parse_one(query)).subquery(DLT_SUBQUERY_NAME)
    outer = sge.select(
        *(sge.Column(this=sge.to_identifier(col, quoted=True)) for col in projection)
    ).from_(subquery)
    migrate_order_and_limit(subquery.this, outer, DLT_SUBQUERY_NAME)
    return outer, subquery.this


# dialects that render ORDER BY/LIMIT differently (tsql TOP/FETCH, trino OFFSET..LIMIT, NULLS)
_MIGRATE_DIALECTS: List[TSqlGlotDialect] = [
    "duckdb",
    "postgres",
    "tsql",
    "trino",
    "snowflake",
    "databricks",
]


@pytest.mark.parametrize(
    "query,projection,hoisted",
    [
        pytest.param(
            "SELECT col1 AS c FROM my_table ORDER BY c LIMIT 3 OFFSET 1",
            ("c",),
            True,
            id="alias-key",
        ),
        pytest.param(
            "SELECT col1 + 1 AS c FROM my_table ORDER BY col1 + 1 LIMIT 3",
            ("c",),
            True,
            id="computed-key",
        ),
        pytest.param(
            "SELECT DISTINCT col1 FROM my_table ORDER BY col1 LIMIT 3",
            ("col1",),
            True,
            id="distinct",
        ),
        pytest.param(
            "SELECT col1, COUNT(*) AS cnt FROM my_table GROUP BY col1 ORDER BY cnt LIMIT 3",
            ("col1", "cnt"),
            True,
            id="group-by",
        ),
        pytest.param(
            "SELECT col1 AS c FROM my_table ORDER BY col2 LIMIT 3", ("c",), False, id="dropped-key"
        ),
    ],
)
def test_migrate_order_and_limit_across_dialects(
    query: str, projection: Tuple[str, ...], hoisted: bool
) -> None:
    """ORDER BY/LIMIT move onto the wrap only when the sort key survives the projection."""
    outer, inner = _wrap_and_migrate(query, *projection)
    # sort/limit leave the inner and land on the outer exactly when they can be hoisted
    assert (inner.args.get("order") is None) is hoisted
    assert (inner.args.get("limit") is None) is hoisted
    assert (outer.args.get("order") is not None) is hoisted
    assert (outer.args.get("limit") is not None) is hoisted
    # the sort must render at the level that owns it in every dialect (outer tail vs inner body)
    for dialect in _MIGRATE_DIALECTS:
        before_alias, _, after_alias = outer.sql(dialect=dialect).partition(DLT_SUBQUERY_NAME)
        assert ("ORDER BY" in after_alias) is hoisted
        assert ("ORDER BY" in before_alias) is (not hoisted)


def test_migrate_order_and_limit_rewrites_computed_key_to_output_name() -> None:
    """A computed sort key is rewritten to reference the wrap's exposed output column."""
    outer, inner = _wrap_and_migrate("SELECT col1 + 1 AS c FROM my_table ORDER BY col1 + 1", "c")
    assert inner.args.get("order") is None
    order = outer.args.get("order")
    assert order is not None
    sort_key = order.expressions[0].this
    assert isinstance(sort_key, sge.Column)
    assert sort_key.name == "c" and sort_key.table == DLT_SUBQUERY_NAME


@pytest.mark.parametrize(
    "query,predicate,expected",
    [
        pytest.param(
            "SELECT a, b FROM t", "a = 1", "SELECT a, b FROM t WHERE a = 1", id="plain-columns"
        ),
        pytest.param(
            "SELECT a FROM t", "b = 1", "SELECT a FROM t WHERE b = 1", id="column-not-in-output"
        ),
        pytest.param(
            "SELECT a FROM t LIMIT 5",
            "a > 1",
            "SELECT a FROM t WHERE a > 1 LIMIT 5",
            id="limit-applies-after-filter",
        ),
        pytest.param(
            "SELECT b * 10 AS a FROM t",
            "a = 10",
            "SELECT b * 10 AS a FROM t WHERE (b * 10) = 10",
            id="computed-alias",
        ),
        pytest.param(
            "SELECT a AS src, a * 10 AS a FROM t",
            "a = 10",
            "SELECT t.* FROM (SELECT a AS src, a * 10 AS a FROM t) AS t WHERE a = 10",
            id="alias-shadows-source",
        ),
        pytest.param(
            "SELECT a AS b, b AS a FROM t",
            "a = 1",
            "SELECT t.* FROM (SELECT a AS b, b AS a FROM t) AS t WHERE a = 1",
            id="swapped-renames",
        ),
        pytest.param(
            "SELECT t.a, u.b AS u__b FROM t JOIN u ON t.id = u.id",
            "u__b = 1",
            "SELECT t.a, u.b AS u__b FROM t JOIN u ON t.id = u.id WHERE u.b = 1",
            id="joined-alias",
        ),
        pytest.param(
            "SELECT a * 10 AS a FROM t",
            "t.a = 1",
            "SELECT a * 10 AS a FROM t WHERE t.a = 1",
            id="qualified-column-binds-source",
        ),
        pytest.param(
            "SELECT MAX(a) AS m FROM t",
            "m > 1",
            "SELECT t.* FROM (SELECT MAX(a) AS m FROM t) AS t WHERE m > 1",
            id="aggregate",
        ),
        pytest.param(
            "SELECT b, COUNT(*) AS n FROM t GROUP BY b",
            "a > 1",
            "SELECT b, COUNT(*) AS n FROM t WHERE a > 1 GROUP BY b",
            id="group-by-filters-source-rows",
        ),
        pytest.param(
            "SELECT a, ROW_NUMBER() OVER (ORDER BY a) AS rn FROM t",
            "rn = 1",
            "SELECT t.* FROM (SELECT a, ROW_NUMBER() OVER (ORDER BY a) AS rn FROM t) AS t WHERE"
            " rn = 1",
            id="window",
        ),
        pytest.param(
            "SELECT MY_UDAF(a) AS m FROM t",
            "m > 1",
            "SELECT t.* FROM (SELECT MY_UDAF(a) AS m FROM t) AS t WHERE m > 1",
            id="unknown-function",
        ),
        pytest.param(
            "SELECT b, MAX(a) AS m FROM t GROUP BY b ORDER BY m LIMIT 2",
            "m > 1",
            "SELECT t.* FROM (SELECT b, MAX(a) AS m FROM t GROUP BY b) AS t WHERE m > 1 ORDER BY m"
            " LIMIT 2",
            id="order-and-limit-move-out",
        ),
        pytest.param(
            "SELECT b, MAX(a) AS m FROM t GROUP BY b ORDER BY MIN(c) LIMIT 2",
            "m > 1",
            "SELECT b, MAX(a) AS m FROM t WHERE m > 1 GROUP BY b ORDER BY MIN(c) LIMIT 2",
            id="order-key-not-in-output",
        ),
    ],
)
def test_where_on_output(query: str, predicate: str, expected: str) -> None:
    """Unqualified predicate columns bind to the output of the query, other columns to its sources."""
    source = cast(sge.Query, sqlglot.parse_one(query))
    filtered = where_on_output(source, sge.condition(predicate))
    assert filtered.sql() == expected

    def _qualified(expression: sge.Expression, dialect: str) -> Optional[str]:
        schema = {
            "t": {"a": "INT", "b": "INT", "c": "INT", "id": "INT"},
            "u": {"b": "INT", "id": "INT"},
        }
        try:
            return qualify(expression.copy(), schema=schema, dialect=dialect).sql("duckdb")
        except OptimizeError:
            # clickhouse sees select aliases in the same select: `a AS b, b AS a` is a cycle there
            return None

    # clickhouse binds WHERE names to select aliases first, the filter must mean the same there
    if _qualified(source, "clickhouse") == _qualified(source, "duckdb"):
        assert _qualified(filtered, "clickhouse") == _qualified(filtered, "duckdb")


def test_build_typed_literal_bool_produces_boolean_expression() -> None:
    """A bool value must become sge.Boolean, not a numeric literal -- bool is an int
    subclass, so an isinstance(v, (int, float)) check ahead of the bool check would
    silently misclassify it and break sqlglot's type annotation pass downstream.
    """
    lit = build_typed_literal(True)
    assert isinstance(lit, sge.Boolean)
    assert lit.this is True

    lit = build_typed_literal(False)
    assert isinstance(lit, sge.Boolean)
    assert lit.this is False


def test_build_typed_literal_bool_survives_type_annotation() -> None:
    """A WHERE clause built from a bool literal (as Relation.where()/.filter() do)
    must survive sqlglot's annotate_types pass instead of raising decimal.InvalidOperation.
    """
    condition = sge.EQ(this=sge.column("is_active"), expression=build_typed_literal(True))
    select = sqlglot.select("*").from_("my_table").where(condition)

    annotated = annotate_types(select)

    assert "TRUE" in annotated.sql()


_PLUS_2 = timezone(timedelta(hours=2))


@pytest.mark.parametrize(
    "dlt_type,value,expected_sql",
    [
        pytest.param(
            "timestamp",
            datetime(2024, 1, 1, 12, tzinfo=_PLUS_2),
            "CAST('2024-01-01 12:00:00.000000+02:00' AS TIMESTAMPTZ)",
            id="timestamp-aware-keeps-offset",
        ),
        pytest.param(
            "timestamp",
            datetime(2024, 1, 1, 12),
            "CAST('2024-01-01 12:00:00.000000' AS TIMESTAMP(6))",
            id="timestamp-naive",
        ),
        pytest.param(
            "timestamp",
            date(2024, 1, 1),
            "CAST('2024-01-01 00:00:00.000000+00:00' AS TIMESTAMPTZ)",
            id="timestamp-from-date",
        ),
        pytest.param(
            "timestamp",
            "2024-01-01T12:00:00+02:00",
            "CAST('2024-01-01 10:00:00.000000+00:00' AS TIMESTAMPTZ)",
            id="timestamp-from-iso-string",
        ),
        pytest.param(
            "timestamp",
            [datetime(2024, 1, 1, 12, tzinfo=_PLUS_2), datetime(2024, 1, 2, 12, tzinfo=_PLUS_2)],
            "(CAST('2024-01-01 12:00:00.000000+02:00' AS TIMESTAMPTZ),"
            " CAST('2024-01-02 12:00:00.000000+02:00' AS TIMESTAMPTZ))",
            id="timestamp-iterable",
        ),
        pytest.param(
            "date",
            datetime(2024, 1, 1, 12, tzinfo=_PLUS_2),
            "CAST('2024-01-01' AS DATE)",
            id="date-from-aware-datetime",
        ),
        pytest.param("date", date(2024, 1, 1), "CAST('2024-01-01' AS DATE)", id="date"),
        pytest.param("date", "2024-01-01", "CAST('2024-01-01' AS DATE)", id="date-from-iso-string"),
        pytest.param("bigint", "5", "CAST('5' AS BIGINT)", id="bigint-from-string"),
        pytest.param(
            "text", ["a", "b"], "(CAST('a' AS TEXT), CAST('b' AS TEXT))", id="text-iterable"
        ),
        pytest.param(None, 10, "10", id="untyped"),
    ],
)
def test_build_column_literal(dlt_type: Optional[TDataType], value: Any, expected_sql: str) -> None:
    caps = Destination.from_reference("duckdb").capabilities()
    sqlglot_type = to_sqlglot_type(dlt_type, nullable=True) if dlt_type else None

    literal = build_column_literal(value, sqlglot_type, caps)

    assert literal.sql(dialect="duckdb") == expected_sql


@pytest.mark.parametrize(
    "column,destination,expected_sql",
    [
        pytest.param(dlt_load_id_column(), "postgres", "TEXT", id="text-precision-dropped"),
        pytest.param(
            {"data_type": "bigint", "precision": 32}, "duckdb", "BIGINT", id="bigint-precision"
        ),
        pytest.param(
            {"data_type": "binary", "precision": 16}, "duckdb", "BLOB", id="binary-precision"
        ),
        pytest.param(
            {"data_type": "decimal", "precision": 10, "scale": 2},
            "postgres",
            "DECIMAL(10, 2)",
            id="decimal-scale-kept",
        ),
        pytest.param(
            {"data_type": "decimal"}, "postgres", "DECIMAL(38, 9)", id="decimal-caps-precision"
        ),
        pytest.param(
            {"data_type": "decimal", "precision": 10},
            "postgres",
            "DECIMAL(10, 0)",
            id="decimal-zero-scale",
        ),
        pytest.param(
            {"data_type": "decimal", "scale": 2},
            "postgres",
            "DECIMAL(38, 9)",
            id="decimal-lone-scale-ignored",
        ),
        pytest.param(
            {"data_type": "timestamp"}, "snowflake", "TIMESTAMPTZ", id="timestamp-tz-aware"
        ),
        pytest.param(
            {"data_type": "timestamp", "timezone": False},
            "snowflake",
            "TIMESTAMPNTZ",
            id="timestamp-naive",
        ),
    ],
)
def test_build_literal_sqlglot_type(
    column: TColumnSchema, destination: str, expected_sql: str
) -> None:
    caps = Destination.from_reference(destination).capabilities()
    assert build_literal_sqlglot_type(column, caps).sql(caps.sqlglot_dialect) == expected_sql


def test_build_literal_sqlglot_type_without_data_type() -> None:
    assert build_literal_sqlglot_type({"name": "unknown"}) is None


@pytest.mark.parametrize(
    "value,column,destination,expected_sql",
    [
        pytest.param(
            datetime(2024, 1, 1, 12, tzinfo=_PLUS_2),
            {"data_type": "timestamp"},
            "snowflake",
            "CAST('2024-01-01 12:00:00.000000+02:00' AS TIMESTAMPTZ(6))",
            id="aware-ts-keeps-offset",
        ),
        pytest.param(
            "2024-01-01T12:00:00+02:00",
            {"data_type": "timestamp"},
            "snowflake",
            "CAST('2024-01-01 10:00:00.000000+00:00' AS TIMESTAMPTZ(6))",
            id="iso-ts",
        ),
        pytest.param(
            datetime(2024, 1, 1, 12),
            {"data_type": "timestamp"},
            "snowflake",
            "CAST('2024-01-01 12:00:00.000000+00:00' AS TIMESTAMPTZ(6))",
            id="naive-ts-in-context-timezone",
        ),
        pytest.param(
            datetime(2024, 1, 1, 12, tzinfo=_PLUS_2),
            {"data_type": "timestamp", "timezone": False},
            "snowflake",
            "CAST('2024-01-01 10:00:00.000000' AS TIMESTAMPNTZ(6))",
            id="aware-ts-naive-column",
        ),
        pytest.param(
            [datetime(2024, 1, 1, 12, tzinfo=_PLUS_2), datetime(2024, 1, 3, 10)],
            {"data_type": "timestamp"},
            "postgres",
            "(CAST('2024-01-01 12:00:00.000000+02:00' AS TIMESTAMPTZ(6)),"
            " CAST('2024-01-03 10:00:00.000000+00:00' AS TIMESTAMPTZ(6)))",
            id="mixed-ts-share-cast",
        ),
        pytest.param(
            date(2024, 1, 2),
            {"data_type": "date"},
            "bigquery",
            "CAST('2024-01-02' AS DATE)",
            id="date",
        ),
        pytest.param(
            "2.20",
            {"data_type": "decimal", "precision": 10, "scale": 2},
            "postgres",
            "CAST('2.20' AS DECIMAL(10, 2))",
            id="decimal-from-string",
        ),
        pytest.param(
            Decimal("2.20"),
            {"data_type": "decimal", "precision": 10, "scale": 2},
            "postgres",
            "CAST('2.20' AS DECIMAL(10, 2))",
            id="decimal",
        ),
        pytest.param(
            "O'Brien", {"data_type": "text"}, "duckdb", "CAST('O''Brien' AS TEXT)", id="quoted-text"
        ),
        pytest.param(
            [1, 2],
            {"data_type": "bigint", "precision": 32},
            "duckdb",
            "(CAST(1 AS BIGINT), CAST(2 AS BIGINT))",
            id="bigint-precision",
        ),
        pytest.param(
            "1795474421.3615701",
            dlt_load_id_column(),
            "postgres",
            "CAST('1795474421.3615701' AS TEXT)",
            id="load-id",
        ),
        pytest.param(True, {"data_type": "bool"}, "mssql", "CAST(1 AS BIT)", id="bool-tsql"),
        pytest.param(True, {"data_type": "bool"}, "duckdb", "CAST(TRUE AS BOOLEAN)", id="bool"),
        pytest.param("x", {"name": "unknown"}, "duckdb", "'x'", id="no-data-type"),
    ],
)
def test_build_column_literal_for_column(
    value: Any, column: TColumnSchema, destination: str, expected_sql: str
) -> None:
    caps = Destination.from_reference(destination).capabilities()

    literal = build_column_literal(value, build_literal_sqlglot_type(column, caps), caps)

    assert literal.sql(dialect=caps.sqlglot_dialect) == expected_sql


def test_build_column_literal_rejects_json() -> None:
    caps = Destination.from_reference("duckdb").capabilities()
    with pytest.raises(ValueError):
        build_column_literal(
            {"a": 1}, build_literal_sqlglot_type({"data_type": "json"}, caps), caps
        )


@pytest.mark.parametrize(
    "destination,expected_cast",
    [("databricks", "TIMESTAMP"), ("snowflake", "TIMESTAMPTZ(6)")],
    ids=["fixed-precision", "configurable-precision"],
)
def test_build_column_literal_timestamp_cast_precision(
    destination: str, expected_cast: str
) -> None:
    """A destination without configurable timestamp precision gets a cast without precision."""
    caps = Destination.from_reference(destination).capabilities()
    sqlglot_type = to_sqlglot_type("timestamp", nullable=True)

    literal = build_column_literal(datetime(2024, 1, 1, 12, tzinfo=_PLUS_2), sqlglot_type, caps)

    assert isinstance(literal, sge.Cast)
    # older sqlglot versions drop the precision for databricks when rendering
    assert bool(literal.to.expressions) is caps.supports_timestamp_precision_configuration
    assert literal.sql(dialect=caps.sqlglot_dialect).endswith(f"AS {expected_cast})")


@pytest.mark.parametrize(
    "dialect,statement,expected",
    [
        pytest.param(
            "duckdb",
            'INSERT INTO "ds"."t"("created_at") SELECT "created_at" FROM "ds_staging"."t"',
            False,
            id="ddl_keyword_in_column_name",
        ),
        pytest.param(
            "postgres",
            "UPDATE t SET a = 'CREATE TABLE x' WHERE dropped = 1",
            False,
            id="ddl_keyword_in_literal",
        ),
        pytest.param(
            "postgres",
            "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
            False,
            id="cte_insert",
        ),
        pytest.param("tsql", "TRUNCATE TABLE [ds].[t]", False, id="truncate"),
        pytest.param(
            "duckdb",
            'CREATE TEMPORARY TABLE t_insert AS SELECT "_dlt_id" FROM "ds_staging"."t"',
            False,
            id="temporary_table",
        ),
        pytest.param("postgres", "CREATE TEMP TABLE t_x AS SELECT 1", False, id="temp_table"),
        pytest.param(
            "snowflake",
            "CREATE OR REPLACE TEMPORARY TABLE T_X AS SELECT 1",
            False,
            id="replace_temporary_table",
        ),
        pytest.param(
            "bigquery",
            "CREATE TEMPORARY TABLE t_x AS SELECT `_dlt_id` FROM `p`.`ds_staging`.`t`",
            False,
            id="bigquery_temporary_table",
        ),
        pytest.param(
            "databricks", "CREATE TEMPORARY VIEW t_x AS SELECT 1", False, id="temporary_view"
        ),
        pytest.param(
            "tsql",
            "SELECT * INTO #t_delete FROM (SELECT d.[_dlt_id] FROM [ds].[t] AS d) as t",
            False,
            id="select_into_temp_table",
        ),
        pytest.param(
            "snowflake",
            'CREATE TABLE "DS"."T" CLONE "DS_STAGING"."T"',
            True,
            id="clone_table",
        ),
        pytest.param(
            "bigquery",
            "CREATE OR REPLACE TABLE `p`.`ds`.`t` CLONE `p`.`ds_staging`.`t`",
            True,
            id="bigquery_replace_clone_table",
        ),
        pytest.param(
            "bigquery",
            "CREATE TABLE IF NOT EXISTS `p`.`ds`.`t` LIKE `p`.`ds_staging`.`t`",
            True,
            id="bigquery_table_like",
        ),
        pytest.param("db2", "DROP TABLE t", True, id="unknown_dialect_ddl"),
        pytest.param("db2", "DELETE FROM t WHERE a = 1", False, id="unknown_dialect_dml"),
        pytest.param("duckdb", "CREATE TABLE temp.t (a BIGINT)", True, id="schema_named_temp"),
        pytest.param(
            "postgres", "CREATE TABLE temporary (a BIGINT)", True, id="table_named_temporary"
        ),
        pytest.param(
            "postgres", 'ALTER TABLE "ds"."t" ADD COLUMN "c" BIGINT', True, id="alter_table"
        ),
        pytest.param("postgres", 'ALTER SCHEMA "ds" RENAME TO "ds2"', True, id="alter_schema"),
        pytest.param("snowflake", 'DROP TABLE IF EXISTS "DS"."T"', True, id="drop_table"),
        pytest.param("athena", "DROP TABLE IF EXISTS `ds`.`t_x`", True, id="athena_drop_table"),
        pytest.param("postgres", "COMMENT ON TABLE t IS 'x'", True, id="comment_on"),
        pytest.param("snowflake", "GRANT SELECT ON T TO ROLE R", True, id="grant"),
        pytest.param("postgres", "REVOKE SELECT ON t FROM u", True, id="revoke"),
        pytest.param(
            "postgres", "-- comment\nCREATE TABLE t (a BIGINT)", True, id="leading_comment"
        ),
        pytest.param(
            "duckdb", "CREATE TABLE t (a VARCHAR DEFAULT 'unterminated", True, id="regex_fallback"
        ),
        pytest.param(
            "duckdb",
            "INSERT INTO t VALUES ('CREATE TABLE unterminated",
            False,
            id="regex_fallback_matches_first_keyword",
        ),
    ],
)
def test_is_ddl_statement(dialect: TSqlGlotDialect, statement: str, expected: bool) -> None:
    assert is_ddl_statement(statement, dialect) is expected
