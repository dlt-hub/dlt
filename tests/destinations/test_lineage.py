import pickle
from typing import Any, Dict, List, Union

import sqlglot

import pytest
import sqlglot.expressions as sge
from sqlglot.schema import Schema as SQLGlotSchema, ensure_schema

from dlt import Schema
from dlt.common.libs.sqlglot import TSqlGlotDialect
from dlt.common.schema import TTableSchemaColumns
from dlt.dataset import lineage
from dlt.dataset.exceptions import LineageFailedException


DIALECT: TSqlGlotDialect = "duckdb"


@pytest.fixture
def sqlglot_schema() -> SQLGlotSchema:
    return ensure_schema(
        {
            "db": {
                "table_1": {
                    "col_varchar": sge.DataType.build("VARCHAR", dialect=DIALECT),
                    "col_bool": sge.DataType.build("BOOLEAN", dialect=DIALECT),
                },
                "table_2": {
                    "col_int": sge.DataType.build("BIGINT", dialect=DIALECT),
                    "col_bool": sge.DataType.build("BOOLEAN", dialect=DIALECT),
                },
            }
        }
    )


QUERY_KNOWN_TABLE_STAR_SELECT = "SELECT * FROM table_1"
QUERY_UNKNOWN_TABLE_STAR_SELECT = "SELECT * FROM table_unknown"
QUERY_ANONYMOUS_SELECT = "SELECT LEN(col_varchar) FROM table_1"
QUERY_DROP = "DROP TABLE table_1"
QUERY_UNKNOWN_TABLE_AND_COLUMN_SELECT = "SELECT col_unknown FROM table_unknown"
QUERY_KNOWN_TABLE_AND_UNKNOWN_COLUM_SELECT = "SELECT col_unknown FROM table_1"
QUERY_KNOWN_TABLES_JOIN_STAR_SELECT = """\
    SELECT *
    FROM table_1
    JOIN table_2
    ON table_1.col_bool = table_2.col_bool\
    """
QUERY_KNOWN_AND_UNKNOWN_JOIN_STAR_SELECT = """\
    SELECT *
    FROM table_1
    JOIN table_unknown
    ON table_1.col_bool = table_unknown.col_unknown\
    """
QUERY_KNOWN_AND_UNKNOWN_JOIN_EXPLICIT_COLUMN_SELECT = """\
    SELECT
        table_1.col_varchar,
        table_unknown.col_unknown_1
    FROM table_1
    JOIN table_unknown
    ON table_1.col_bool = table_unknown.col_unknown_2\
    """
QUERY_KNOWN_AND_UNKNOWN_JOIN_STAR_ON_KNOW_TABLE_SELECT = """\
    SELECT
        table_1.*,
        table_unknown.col_unknown_1
    FROM table_1
    JOIN table_unknown
    ON table_1.col_bool = table_unknown.col_unknown_2
    """
# `table_1` qualified with the catalog/db prefix that the sqlglot schema is keyed under
QUERY_DB_QUALIFIED_TABLE_STAR_SELECT = "SELECT * FROM db.table_1"
# the same table qualified with a prefix that is NOT in the sqlglot schema
QUERY_UNKNOWN_DB_QUALIFIED_TABLE_STAR_SELECT = "SELECT * FROM unknown_db.table_1"


@pytest.mark.parametrize(
    "sql_query,expected_dlt_schema",
    [
        (
            QUERY_KNOWN_TABLE_STAR_SELECT,
            {
                "col_varchar": {"name": "col_varchar", "data_type": "text"},
                "col_bool": {"name": "col_bool", "data_type": "bool"},
            },
        ),
        (QUERY_DROP, LineageFailedException()),
        # the qualified query names an anonymous column
        (
            QUERY_ANONYMOUS_SELECT,
            {"_col_0": {"data_type": "bigint", "name": "_col_0"}},
        ),
        # an unqualified column is not attributed to the only unknown table
        (QUERY_UNKNOWN_TABLE_AND_COLUMN_SELECT, LineageFailedException()),
        (QUERY_KNOWN_TABLE_AND_UNKNOWN_COLUM_SELECT, LineageFailedException()),
        # a column qualified with an unknown table resolves without a data type
        (
            QUERY_KNOWN_AND_UNKNOWN_JOIN_EXPLICIT_COLUMN_SELECT,
            {
                "col_unknown_1": {"name": "col_unknown_1"},
                "col_varchar": {"data_type": "text", "name": "col_varchar"},
            },
        ),
        (QUERY_UNKNOWN_TABLE_STAR_SELECT, LineageFailedException()),
        (
            QUERY_KNOWN_TABLES_JOIN_STAR_SELECT,
            {
                "col_varchar": {"name": "col_varchar", "data_type": "text"},
                "col_bool": {"name": "col_bool", "data_type": "bool"},
                "col_int": {"name": "col_int", "data_type": "bigint"},
            },
        ),
        (QUERY_KNOWN_AND_UNKNOWN_JOIN_STAR_SELECT, LineageFailedException()),
        (
            QUERY_KNOWN_AND_UNKNOWN_JOIN_STAR_ON_KNOW_TABLE_SELECT,
            {
                "col_varchar": {"name": "col_varchar", "data_type": "text"},
                "col_bool": {"name": "col_bool", "data_type": "bool"},
                "col_unknown_1": {"name": "col_unknown_1"},
            },
        ),
        # table qualified with the known catalog/db prefix resolves exactly like the unqualified name
        (
            QUERY_DB_QUALIFIED_TABLE_STAR_SELECT,
            {
                "col_varchar": {"name": "col_varchar", "data_type": "text"},
                "col_bool": {"name": "col_bool", "data_type": "bool"},
            },
        ),
        # an unknown prefix does not match `db.table_1`, so the `*` cannot be resolved
        (QUERY_UNKNOWN_DB_QUALIFIED_TABLE_STAR_SELECT, LineageFailedException()),
        # columns without a data type: a column of a table unknown to the schema
        (
            (
                "SELECT u.col_unknown, table_1.col_varchar FROM table_1 JOIN table_unknown AS u"
                " ON table_1.col_bool = u.col_bool"
            ),
            {
                "col_unknown": {"name": "col_unknown"},
                "col_varchar": {"name": "col_varchar", "data_type": "text"},
            },
        ),
        (
            "SELECT q.col_unknown FROM (SELECT * FROM table_unknown) AS q",
            {"col_unknown": {"name": "col_unknown"}},
        ),
        (
            "SELECT u.col_unknown + 1 AS e FROM table_unknown AS u",
            {"e": {"name": "e"}},
        ),
        (
            "SELECT CASE WHEN u.flag THEN u.col_unknown END AS c FROM table_unknown AS u",
            {"c": {"name": "c"}},
        ),
        (
            "SELECT COALESCE(u.col_unknown, NULL) AS c FROM table_unknown AS u",
            {"c": {"name": "c"}},
        ),
        # columns without a data type: an expression whose type sqlglot cannot derive
        ("SELECT NULL AS n FROM table_1", {"n": {"name": "n"}}),
        ("SELECT my_udf(col_varchar) AS f FROM table_1", {"f": {"name": "f"}}),
        ("SELECT json_extract(col_varchar, '$.a') AS j FROM table_1", {"j": {"name": "j"}}),
        # a cast types a column of an unknown table
        (
            "SELECT CAST(u.col_unknown AS BIGINT) AS c FROM table_unknown AS u",
            {"c": {"name": "c", "data_type": "bigint"}},
        ),
    ],
    ids=[
        "known_table_star",
        "drop",
        "anonymous_column",
        "unknown_table_unqualified_column",
        "known_table_unknown_column",
        "unknown_table_qualified_column",
        "unknown_table_star",
        "known_tables_join_star",
        "known_and_unknown_join_star",
        "known_table_star_with_unknown_table_column",
        "known_db_prefix_star",
        "unknown_db_prefix_star",
        "untyped_unknown_table_alias_column",
        "untyped_subquery_over_unknown_table_star",
        "untyped_expression_over_unknown_column",
        "untyped_case_over_unknown_column",
        "untyped_coalesce_unknown_column_and_null",
        "untyped_null_literal",
        "untyped_unknown_function",
        "untyped_dialect_function_without_type",
        "typed_cast_of_unknown_column",
    ],
)
def test_compute_columns_schema(
    sqlglot_schema: SQLGlotSchema,
    sql_query: str,
    expected_dlt_schema: Union[TTableSchemaColumns, Exception],
) -> None:
    expression = sqlglot.parse_one(sql_query)
    if isinstance(expected_dlt_schema, Exception):
        with pytest.raises(LineageFailedException):
            lineage.compute_columns_schema(expression, sqlglot_schema, DIALECT)
    else:
        columns, _ = lineage.compute_columns_schema(expression, sqlglot_schema, DIALECT)
        assert columns == expected_dlt_schema


@pytest.mark.parametrize(
    "sql_query,expected",
    [
        (
            "SELECT t.col_nope FROM table_1 AS t",
            {
                "reason": "unknown_column",
                "column": "col_nope",
                "fragments": [
                    "SQL query. Table `table_1` (alias `t`) has no column `col_nope`.",
                    (
                        "Known columns of table `table_1` (alias `t`), 2 in total: col_varchar,"
                        " col_bool"
                    ),
                ],
            },
        ),
        (
            "SELECT t.col_varcha FROM table_1 AS t",
            {
                "reason": "unknown_column",
                "column": "col_varcha",
                "fragments": ["Did you mean: `col_varchar`?"],
            },
        ),
        (
            "WITH c AS (SELECT col_int FROM table_2) SELECT c.col_nope FROM c",
            {
                "reason": "unknown_column",
                "column": "col_nope",
                "fragments": [
                    "CTE `c` has no column `col_nope`.",
                    "Known columns of CTE `c`, 1 in total: col_int",
                ],
            },
        ),
        (
            "SELECT s.col_nope FROM (SELECT col_int FROM table_2) AS s",
            {
                "reason": "unknown_column",
                "column": "col_nope",
                "fragments": [
                    "Subquery `s` has no column `col_nope`.",
                    "Known columns of subquery `s`, 1 in total: col_int",
                ],
            },
        ),
        (
            "SELECT col_nope FROM (SELECT col_int FROM table_2)",
            {
                "reason": "column_not_found",
                "column": "col_nope",
                "fragments": ["Query sources: unaliased subquery."],
            },
        ),
        (
            QUERY_KNOWN_TABLE_AND_UNKNOWN_COLUM_SELECT,
            {
                "reason": "column_not_found",
                "column": "col_unknown",
                "fragments": [
                    "No source of the query has column `col_unknown`. Query sources: table"
                    " `table_1`"
                ],
            },
        ),
        (
            "SELECT col_bool FROM table_1 JOIN table_2 ON table_1.col_varchar = table_2.col_int",
            {
                "reason": "ambiguous_column",
                "column": "col_bool",
                "fragments": [
                    "is ambiguous: it exists in table `table_1`, table `table_2`.",
                    "Known columns of table `table_2`",
                ],
            },
        ),
        (
            "SELECT tab_1.col_bool FROM table_1",
            {
                "reason": "unknown_qualifier",
                "column": "col_bool",
                "fragments": [
                    "`tab_1.col_bool` refers to `tab_1`. The query has no table, alias or CTE"
                    " `tab_1`. Query sources: table `table_1`. Did you mean: `table_1`?"
                ],
            },
        ),
        (
            QUERY_UNKNOWN_TABLE_AND_COLUMN_SELECT,
            {
                "reason": "unknown_table",
                "column": "col_unknown",
                "fragments": ["dlt does not know the columns of table `table_unknown`"],
            },
        ),
        (
            QUERY_UNKNOWN_TABLE_STAR_SELECT,
            {
                "reason": "unresolved_star",
                "fragments": [
                    "dlt cannot expand `*` because it does not know the columns of table"
                    " `table_unknown`."
                ],
            },
        ),
        (
            QUERY_KNOWN_AND_UNKNOWN_JOIN_STAR_SELECT,
            {
                "reason": "unresolved_star",
                "fragments": ["does not know the columns of table `table_unknown`."],
            },
        ),
        (QUERY_DROP, {"reason": "not_select", "fragments": ["is not a SELECT statement."]}),
        (
            "SELECT u.nope FROM table_1 AS t, UNNEST([1, 2]) AS u(x)",
            {
                "reason": "unknown_column",
                "column": "nope",
                "fragments": ["UNNEST `u` has no column `nope`.", "1 in total: x"],
            },
        ),
        (
            "SELECT v.nope FROM (VALUES (1, 2)) AS v(a, b)",
            {
                "reason": "unknown_column",
                "column": "nope",
                "fragments": ["VALUES `v` has no column `nope`.", "2 in total: a, b"],
            },
        ),
        (
            "SELECT * FROM read_parquet('x.parquet')",
            {
                "reason": "unresolved_star",
                "fragments": [
                    "it does not know the columns of table function `READ_PARQUET('x.parquet')`"
                ],
            },
        ),
        (
            "SELECT nope FROM table_1 AS t, LATERAL (SELECT * FROM read_parquet('x.parquet')) AS l",
            {
                "reason": "unknown_table",
                "column": "nope",
                "fragments": ["dlt does not know the columns of LATERAL `l`"],
            },
        ),
        # a data type hint for `col_nope` does not repair the rest of these queries
        (
            "SELECT col_nope, x.col_bool FROM table_1",
            {
                "reason": "unknown_qualifier",
                "column": "col_bool",
                "fragments": ["The query has no table, alias or CTE `x`."],
            },
        ),
        (
            "SELECT t.col_nope, u.* FROM table_1 AS t, table_unknown AS u",
            {
                "reason": "unresolved_star",
                "fragments": ["the columns of table `table_unknown` (alias `u`)."],
            },
        ),
    ],
    ids=[
        "qualified_unknown_column",
        "qualified_unknown_column_suggestion",
        "cte_unknown_column",
        "subquery_unknown_column",
        "unaliased_subquery",
        "unqualified_not_found",
        "ambiguous_column",
        "unknown_qualifier",
        "unknown_table_unqualified_column",
        "star_unknown_table",
        "star_known_and_unknown_join",
        "not_select",
        "unnest_alias",
        "values_alias",
        "table_function",
        "lateral_alias",
        "unknown_column_and_qualifier",
        "unknown_column_and_star",
    ],
)
def test_lineage_failure_message(
    sqlglot_schema: SQLGlotSchema, sql_query: str, expected: Dict[str, Any]
) -> None:
    with pytest.raises(LineageFailedException) as exc:
        lineage.compute_columns_schema(sqlglot.parse_one(sql_query), sqlglot_schema, DIALECT)
    ex = exc.value
    assert ex.reason == expected["reason"]
    assert ex.column == expected.get("column")
    msg = str(ex)
    assert "dlt cannot compute the lineage of the SQL query" in msg
    # names that sqlglot makes up never reach the message
    assert "_q_" not in msg
    for fragment in expected["fragments"]:
        assert fragment in msg


@pytest.mark.parametrize("allow_partial", [False, True], ids=["strict", "partial"])
def test_lineage_failure_ambiguous_table(allow_partial: bool) -> None:
    schema = ensure_schema(
        {
            "db": {"table_1": {"col": sge.DataType.build("BIGINT", dialect=DIALECT)}},
            "db2": {"table_1": {"col": sge.DataType.build("BIGINT", dialect=DIALECT)}},
        }
    )
    with pytest.raises(LineageFailedException) as exc:
        lineage.compute_columns_schema(
            sqlglot.parse_one("SELECT col FROM table_1"), schema, DIALECT, allow_partial
        )
    assert exc.value.reason == "ambiguous_table"
    assert "Table `table_1` exists in several datasets: `db`, `db2`" in str(exc.value)
    # a qualified table resolves
    columns, _ = lineage.compute_columns_schema(
        sqlglot.parse_one("SELECT col FROM db2.table_1"), schema, DIALECT
    )
    assert columns == {"col": {"name": "col", "data_type": "bigint"}}


def test_lineage_failure_pickles(sqlglot_schema: SQLGlotSchema) -> None:
    with pytest.raises(LineageFailedException) as exc:
        lineage.compute_columns_schema(
            sqlglot.parse_one("SELECT t.col_nope FROM table_1 AS t"), sqlglot_schema, DIALECT
        )
    ex = exc.value
    ex.resource_name = "res"
    ex.table_name = "tab"
    unpickled = pickle.loads(pickle.dumps(ex))
    assert unpickled.reason == "unknown_column"
    assert str(unpickled) == str(ex)
    assert str(ex).startswith("In resource `res` (table `tab`): dlt cannot compute")
    # `attrs()` exposes the structured fields to the exception traces
    assert ex.attrs()["resource_name"] == "res"
    assert ex.attrs()["column"] == "col_nope"


@pytest.mark.parametrize(
    "sql_query,expected_dlt_schema",
    [
        (QUERY_UNKNOWN_TABLE_AND_COLUMN_SELECT, {"col_unknown": {"name": "col_unknown"}}),
        (QUERY_KNOWN_TABLE_AND_UNKNOWN_COLUM_SELECT, {"col_unknown": {"name": "col_unknown"}}),
        ("SELECT t.col_unknown FROM table_1 AS t", {"col_unknown": {"name": "col_unknown"}}),
        (
            "SELECT col_varchar, col_unknown FROM table_1",
            {
                "col_varchar": {"name": "col_varchar", "data_type": "text"},
                "col_unknown": {"name": "col_unknown"},
            },
        ),
        (QUERY_UNKNOWN_TABLE_STAR_SELECT, LineageFailedException()),
        # sqlglot does not expand a `*` when any of the joined tables is unknown
        (QUERY_KNOWN_AND_UNKNOWN_JOIN_STAR_SELECT, LineageFailedException()),
        (
            QUERY_KNOWN_AND_UNKNOWN_JOIN_STAR_ON_KNOW_TABLE_SELECT,
            {
                "col_varchar": {"name": "col_varchar", "data_type": "text"},
                "col_bool": {"name": "col_bool", "data_type": "bool"},
                "col_unknown_1": {"name": "col_unknown_1"},
            },
        ),
        # resolvable queries give the same columns as in strict mode
        (
            QUERY_KNOWN_TABLE_STAR_SELECT,
            {
                "col_varchar": {"name": "col_varchar", "data_type": "text"},
                "col_bool": {"name": "col_bool", "data_type": "bool"},
            },
        ),
        (QUERY_DROP, LineageFailedException()),
        # sqlglot derives the type of `UPPER` also for a column that no table has
        (
            "SELECT col_bool, UPPER(col_unknown) AS u FROM table_1",
            {"col_bool": {"name": "col_bool", "data_type": "bool"}, "u": {"name": "u"}},
        ),
        (
            "SELECT t.col_bool, UPPER(n.name) AS u FROM table_1 AS t, table_unknown AS n",
            {"col_bool": {"name": "col_bool", "data_type": "bool"}, "u": {"name": "u"}},
        ),
        (
            (
                "WITH a AS (SELECT UPPER(col_unknown) AS b FROM table_unknown), c AS (SELECT b AS d"
                " FROM a) SELECT * FROM c"
            ),
            {"d": {"name": "d"}},
        ),
        (
            "SELECT q.b FROM (SELECT t.col_unknown AS b FROM table_1 AS t) AS q",
            {"b": {"name": "b"}},
        ),
        # another table has a column with this name
        (
            "SELECT t.col_int AS a, u.col_int AS b FROM table_1 AS t, table_2 AS u",
            {"a": {"name": "a"}, "b": {"name": "b", "data_type": "bigint"}},
        ),
        (
            (
                "WITH q AS (SELECT UPPER(col_unknown) AS col_int FROM table_unknown)"
                " SELECT (SELECT MAX(q.col_int) FROM q) AS a, t.col_int AS b FROM table_2 AS t"
            ),
            {"a": {"name": "a"}, "b": {"name": "b", "data_type": "bigint"}},
        ),
    ],
    ids=[
        "unknown_table_unqualified_column",
        "known_table_unknown_column",
        "known_table_qualified_unknown_column",
        "known_and_unknown_column",
        "unknown_table_star",
        "known_and_unknown_join_star",
        "known_table_star_with_unknown_table_column",
        "known_table_star",
        "drop",
        "expression",
        "expression_unknown_table",
        "renamed_in_ctes",
        "renamed_in_subquery",
        "same_name_in_known_table",
        "renamed_to_known_name",
    ],
)
def test_compute_columns_schema_partial(
    sqlglot_schema: SQLGlotSchema,
    sql_query: str,
    expected_dlt_schema: Union[TTableSchemaColumns, Exception],
) -> None:
    expression = sqlglot.parse_one(sql_query)
    if isinstance(expected_dlt_schema, Exception):
        with pytest.raises(LineageFailedException):
            lineage.compute_columns_schema(expression, sqlglot_schema, DIALECT, allow_partial=True)
    else:
        columns, _ = lineage.compute_columns_schema(
            expression, sqlglot_schema, DIALECT, allow_partial=True
        )
        assert columns == expected_dlt_schema


@pytest.mark.parametrize(
    "rename_equal_outputs,expected_names",
    [(False, ["col_bool", "col_bool"]), (True, ["col_bool", "col_bool_1"])],
    ids=["keep", "rename"],
)
def test_compute_columns_schema_equal_names(
    sqlglot_schema: SQLGlotSchema, rename_equal_outputs: bool, expected_names: List[str]
) -> None:
    query = "SELECT table_1.col_bool, table_2.col_bool FROM table_1, table_2"
    for sql_query in (query, f"WITH t AS ({query}) SELECT 1 AS one FROM t"):
        expression = sqlglot.parse_one(sql_query)
        columns, qualified_query = lineage.compute_columns_schema(
            expression, sqlglot_schema, DIALECT, rename_equal_outputs=rename_equal_outputs
        )
        assert expression == sqlglot.parse_one(sql_query)
        assert list(columns) == list(dict.fromkeys(qualified_query.named_selects))
        cte = qualified_query.find(sge.CTE)
        assert (cte.this if cte else qualified_query).named_selects == expected_names


@pytest.mark.parametrize(
    "names_ref",
    (
        "tests.common.cases.normalizers.sql_upper",
        "tests.common.cases.normalizers.title_case",
    ),
)
def test_star_select_preserves_case_sensitive_identifiers(names_ref: str) -> None:
    """`SELECT *` expansion must keep the case of already normalized dlt identifiers."""
    schema = Schema("d1")
    schema._normalizers_config["names"] = names_ref
    schema.update_normalizers()
    schema.update_table(
        {
            "name": "products",
            "columns": {
                "id": {"data_type": "bigint", "name": "id"},
                "name": {"data_type": "text", "name": "name"},
                "_dlt_load_id": {"data_type": "text", "name": "_dlt_load_id"},
            },
        }
    )
    normalized_table = schema.naming.normalize_tables_path("products")
    expected = [schema.naming.normalize_identifier(c) for c in ("id", "name", "_dlt_load_id")]

    sqlglot_schema = lineage.create_sqlglot_schema({"d1": [schema]}, DIALECT)
    columns, _ = lineage.compute_columns_schema(
        sqlglot.parse_one(f'SELECT * FROM "{normalized_table}"'), sqlglot_schema, DIALECT
    )
    assert list(columns.keys()) == expected
