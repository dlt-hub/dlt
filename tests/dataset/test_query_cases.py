"""Queries from `cases/queries` are read and loaded as models on DuckDB."""

from __future__ import annotations

import pathlib
from typing import Any, Iterator

import duckdb
import pytest
import sqlglot
from packaging.version import Version
from pytest_mock import MockerFixture
from sqlglot import expressions as sge

import dlt
from dlt.common.utils import uniq_id
from dlt.dataset._join import _qualify_unscoped_tables_with_dataset
from dlt.dataset.exceptions import LineageFailedException
from dlt.dataset.relation import TJoinType
from dlt.pipeline.exceptions import PipelineStepFailed

from tests.dataset.utils import QueryCase, load_query_cases, shop_tables, sort_rows
from tests.pipeline.utils import ModelResource


@pytest.fixture(scope="module")
def shop_pipeline(module_tmp_path: pathlib.Path) -> dlt.Pipeline:
    pipeline = dlt.pipeline(
        "query_cases",
        pipelines_dir=str(module_tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(str(module_tmp_path / "query_cases.db")),
        dataset_name="shop",
    )
    pipeline.run(shop_tables())
    with pipeline.sql_client() as client:
        for statement in (
            (
                "CREATE TABLE shop.notes AS SELECT 1 AS user_id, 'first' AS note"
                " UNION ALL SELECT 2, 'second'"
            ),
            "CREATE TABLE main.regions AS SELECT 'north' AS region",
            (
                "CREATE MACRO shop.find_orders(min_id) AS TABLE"
                " SELECT id FROM shop.orders WHERE id >= min_id"
            ),
        ):
            client.execute_sql(statement)
    return pipeline


@pytest.fixture
def connection(shop_pipeline: dlt.Pipeline) -> Iterator[duckdb.DuckDBPyConnection]:
    """Connection that finds the tables of the dataset only with the dataset name."""
    with shop_pipeline.sql_client() as client:
        connection = client.native_connection.cursor()
        connection.execute("SET search_path = 'main'")
        yield connection
        connection.close()


@pytest.mark.parametrize(
    "case",
    load_query_cases("common", "cte", "joins", "star", "equal_names", "unions", "unknown_tables"),
)
def test_query(
    shop_pipeline: dlt.Pipeline, connection: duckdb.DuckDBPyConnection, case: QueryCase
) -> None:
    dataset = shop_pipeline.dataset()
    relation = dataset(case.sql)
    if case.rows is None:
        with pytest.raises(LineageFailedException):
            relation.fetchall()
    else:
        rows = sort_rows(case.rows)
        assert sort_rows(dataset(case.sql, _execute_raw_query=True).fetchall()) == rows
        assert sort_rows(relation.fetchall()) == rows
        with shop_pipeline.sql_client() as client:
            with client.execute_query(relation.to_sql()) as cursor:
                names = [column[0] for column in cursor.description]
        assert relation.columns == list(dict.fromkeys(names))

    @dlt.resource(name="query_copy", _impl_cls=ModelResource)
    def query_copy() -> Any:
        yield relation

    output_pipeline = dlt.pipeline(
        "query_output_" + uniq_id(),
        destination=shop_pipeline.destination,
        dataset_name="output_" + uniq_id(),
    )
    if case.raises:
        with pytest.raises(PipelineStepFailed) as exc:
            output_pipeline.run(query_copy())
        assert exc.value.step == "extract"
        assert case.raises in str(exc.value.exception)
        assert not output_pipeline.has_pending_data
        return

    model_rows = connection.execute(relation.to_model().to_sql()).fetchall()
    assert sort_rows(model_rows) == sort_rows(case.rows)
    # the second run adds the same rows to the existing table
    for run_count in (1, 2):
        output_pipeline.run(query_copy())
        copied = output_pipeline.dataset().table("query_copy").select(*relation.columns)
        assert sort_rows(copied.fetchall()) == sort_rows(case.rows * run_count)


@pytest.mark.parametrize("partial", [True, False], ids=["partial", "strict"])
def test_only_model_has_dataset_name_of_unknown_table(
    shop_pipeline: dlt.Pipeline, partial: bool
) -> None:
    # `regions` is in `main`, the default schema of the database
    relation = shop_pipeline.dataset()(
        "SELECT u.id, CAST(r.region AS TEXT) AS region FROM users AS u CROSS JOIN regions AS r"
        " WHERE u.id = 1"
    )
    if partial:
        relation = relation.with_partial_lineage()
    assert relation.fetchall() == [(1, "north")]
    # a model runs in another dataset, so it can only name the dataset of the query
    for sql, unknown_table in (
        (relation.to_sql(), '"regions"'),
        (relation.to_model().to_sql(), '"shop"."regions"'),
    ):
        assert f'FROM "shop"."users" AS "u" CROSS JOIN {unknown_table} AS "r"' in sql


@pytest.mark.parametrize("case", load_query_cases("dialects"))
def test_query_tables_get_dataset_name(case: QueryCase, mocker: MockerFixture) -> None:
    expected = sqlglot.parse_one(case.sql, dialect=case.dialect)
    expression = expected.copy()
    for table in list(expression.find_all(sge.Table)):
        if table.db == "shop":
            table.set("db", None)

    schema = mocker.Mock(tables={"users": {}})
    dataset = mocker.Mock(dataset_name="shop", destination_dialect=case.dialect, schemas=[schema])
    _qualify_unscoped_tables_with_dataset(expression, dataset)
    assert expression.sql(case.dialect) == expected.sql(case.dialect)


@pytest.mark.skipif(
    Version(sqlglot.__version__) < Version("30.40.0"), reason="needs sqlglot 30.40.0"
)
@pytest.mark.parametrize(
    "kind, nullable_columns",
    [
        ("inner", []),
        ("left", ["orders__id"]),
        ("right", ["id"]),
        ("full", ["id", "orders__id"]),
    ],
)
def test_outer_join_makes_primary_key_nullable(
    shop_pipeline: dlt.Pipeline, kind: TJoinType, nullable_columns: list[str]
) -> None:
    users = shop_pipeline.dataset().table("users")
    joined = users.join("orders", on="users.id = orders.user_id", kind=kind)
    columns = joined.select("id", "orders__id").columns_schema
    assert [
        name for name, column in columns.items() if column.get("nullable", True)
    ] == nullable_columns
