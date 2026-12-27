"""Columns of the relations that a resource loads as models."""

import os
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

import pytest
import sqlglot

import dlt
from dlt.common.schema.typing import TSchemaEvolutionMode
from dlt.common.schema.utils import is_complete_column
from dlt.common.utils import uniq_id
from dlt.dataset.exceptions import LineageFailedException
from dlt.extract import DltResource
from dlt.extract.exceptions import ModelColumnsWithoutDataType
from dlt.extract.hints import make_hints
from dlt.pipeline.exceptions import PipelineStepFailed

from tests.utils import get_test_storage_root

CUSTOMERS = [{"id": 1, "name": "Zoë", "city_id": 1}, {"id": 2, "name": "Bob", "city_id": 2}]

BIGINT: Any = {"data_type": "bigint"}
TEXT: Any = {"data_type": "text"}


@pytest.fixture
def source_pipeline() -> dlt.Pipeline:
    """Pipeline with a `customers` table and a `cities` table that is not in the dlt schema."""
    db_path = os.path.join(get_test_storage_root(), f"model_columns_{uniq_id()}.duckdb")
    pipeline = dlt.pipeline(
        "model_source_" + uniq_id(),
        destination=dlt.destinations.duckdb(db_path),
        dataset_name="source",
    )
    pipeline.run(CUSTOMERS, table_name="customers")
    with pipeline.sql_client() as client:
        client.execute_sql(
            "CREATE TABLE cities AS SELECT * FROM (VALUES (1, 'Berlin'), (2, 'Paris'))"
            " AS c(city_id, city)"
        )
    return pipeline


@pytest.fixture
def output_pipeline(source_pipeline: dlt.Pipeline) -> dlt.Pipeline:
    """Pipeline that writes to another dataset of the same database."""
    return dlt.pipeline(
        "model_output_" + uniq_id(),
        destination=source_pipeline.destination,
        dataset_name="output",
    )


def _copy_resource(*relations: dlt.Relation, **hints: Any) -> DltResource:
    @dlt.resource(name="customers_copy", **hints)
    def customers_copy() -> Any:
        yield from relations

    return customers_copy()


def _get_typed_columns(relation: dlt.Relation) -> Dict[str, Any]:
    return {k: v for k, v in relation.columns_schema.items() if is_complete_column(v)}


def _read_rows(pipeline: dlt.Pipeline, *columns: str) -> List[Any]:
    table = pipeline.dataset().table("customers_copy")
    return sorted(table.select(*columns).fetchall())


def _extract_and_fail(pipeline: dlt.Pipeline, resource: DltResource) -> BaseException:
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(resource)
    assert pip_ex.value.step == "extract"
    assert not pipeline.has_pending_data
    return pip_ex.value.exception


@pytest.mark.parametrize(
    "query, hinted, expected_columns, expected_note",
    [
        ("SELECT id, strip_accents(name) AS plain FROM customers", True, ["plain"], ""),
        ("SELECT id, NULL AS note FROM customers", True, ["note"], ""),
        ("SELECT id, name FROM customers", False, ["id", "name"], ""),
        (
            "SELECT c.id, n.city FROM customers AS c JOIN cities AS n ON n.city_id = c.city_id",
            True,
            ["city"],
            "Table `cities` is not in the schema of dataset `source`",
        ),
        (
            "SELECT i.sku FROM shop.items AS i",
            True,
            ["sku"],
            "Table `items` refers to dataset `shop`, which is not a dataset of this relation",
        ),
    ],
    ids=["function", "null", "no_hints", "unknown_table", "unknown_dataset"],
)
def test_column_without_data_type_raises(
    source_pipeline: dlt.Pipeline,
    output_pipeline: dlt.Pipeline,
    query: str,
    hinted: bool,
    expected_columns: List[str],
    expected_note: str,
) -> None:
    relation = source_pipeline.dataset()(query)
    columns = _get_typed_columns(relation) if hinted else {}
    ex = _extract_and_fail(output_pipeline, _copy_resource(relation, columns=columns))
    assert isinstance(ex, ModelColumnsWithoutDataType)
    assert ex.columns == expected_columns
    assert ex.resource_name == ex.table_name == "customers_copy"
    assert f"cannot load columns {expected_columns}" in str(ex)
    assert "with the `columns` hint" in str(ex)
    assert expected_note in str(ex)


@pytest.mark.parametrize("hint_location", ["decorator", "apply_hints", "with_hints"])
@pytest.mark.parametrize(
    "query, column, values",
    [
        ("SELECT id, strip_accents(name) AS plain FROM customers", "plain", ["Zoe", "Bob"]),
        ("SELECT id, name, _dlt_load_id, _dlt_id FROM customers", "name", ["Zoë", "Bob"]),
        (
            "SELECT id, n.city FROM customers AS c JOIN cities AS n ON n.city_id = c.city_id",
            "city",
            ["Berlin", "Paris"],
        ),
        (
            (
                "SELECT id, UPPER(city) AS city FROM customers AS c JOIN cities AS n"
                " ON n.city_id = c.city_id"
            ),
            "city",
            ["BERLIN", "PARIS"],
        ),
        (
            (
                'WITH joined AS (SELECT id, UPPER(city) AS "Town" FROM customers AS c JOIN cities'
                " AS n ON n.city_id = c.city_id) SELECT * FROM joined"
            ),
            "Town",
            ["BERLIN", "PARIS"],
        ),
    ],
    ids=[
        "function",
        "dlt_columns",
        "joined_unknown_table",
        "unqualified_in_expression",
        "renamed_in_cte",
    ],
)
def test_columns_hint_sets_missing_data_type(
    source_pipeline: dlt.Pipeline,
    output_pipeline: dlt.Pipeline,
    query: str,
    column: str,
    values: List[str],
    hint_location: Literal["decorator", "apply_hints", "with_hints"],
) -> None:
    # `cities` has no dataset name: the load job must read it from the dataset of the relation
    relation = source_pipeline.dataset()(query)
    expression = relation.sqlglot_expression.sql()
    columns: Any = {"id": BIGINT, column: TEXT}

    if hint_location == "decorator":
        resource = _copy_resource(relation, columns=columns)
    elif hint_location == "apply_hints":
        resource = _copy_resource(relation)
        resource.apply_hints(columns=columns)
    else:
        resource = _copy_resource(
            dlt.mark.with_hints(relation, hints=make_hints(columns=columns))  # type: ignore[arg-type]
        )

    output_pipeline.run(resource)
    normalized_name = output_pipeline.naming.normalize_path(column)
    assert _read_rows(output_pipeline, "id", normalized_name) == list(zip([1, 2], values))
    jobs = output_pipeline.last_trace.last_load_info.load_packages[0].jobs["completed_jobs"]
    formats = {j.job_file_info.file_format for j in jobs if "customers_copy" in j.file_path}
    assert formats == {"model"}

    # the relation of the user does not change
    assert relation.sqlglot_expression.sql() == expression
    if "UPPER(city)" in query:
        with pytest.raises(LineageFailedException):
            relation.columns_schema


@pytest.mark.parametrize(
    "query, hint, message",
    [
        ("SELECT id, nmae FROM customers", None, "Did you mean: `name`"),
        ("SELECT id, UPPER(nmae) AS nmae FROM customers", None, "Did you mean: `name`"),
        ("SELECT city FROM cities", None, "Table `cities` is not in the schema"),
        ("SELECT id, name FROM customers WHERE nmae = 'Bob'", "nmae", "column `nmae`"),
        ("SELECT * FROM cities", "city", "cannot expand `*`"),
        ("SELECT x.id FROM customers AS c", "id", "no table, alias or CTE `x`"),
        (
            "SELECT c.vip, n.* FROM customers AS c JOIN cities AS n ON n.city_id = c.city_id",
            "vip",
            "cannot expand `*`",
        ),
    ],
    ids=[
        "typo",
        "typo_in_expression",
        "unknown_table",
        "filter",
        "star",
        "unknown_alias",
        "star_and_unknown_column",
    ],
)
def test_wrong_query_raises_in_extract(
    source_pipeline: dlt.Pipeline,
    output_pipeline: dlt.Pipeline,
    query: str,
    hint: Optional[str],
    message: str,
) -> None:
    # a hint without a data type does not help
    columns: Any = {"id": BIGINT, "nmae": {"description": "a typo"}}
    if hint:
        columns[hint] = TEXT
    relation = source_pipeline.dataset()(query)
    ex = _extract_and_fail(output_pipeline, _copy_resource(relation, columns=columns))
    assert isinstance(ex, LineageFailedException)
    assert ex.resource_name == "customers_copy"
    assert message.lower() in str(ex).lower()
    # only a missing hint makes dlt ask for one
    assert ("with the `columns` hint" in str(ex)) is (hint is None)


@pytest.mark.parametrize("name", ["Plain Name", "customers__plain"])
def test_data_type_from_existing_table(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline, name: str
) -> None:
    dataset = source_pipeline.dataset()
    normalized_name = output_pipeline.naming.normalize_path(name)
    relation = dataset(f'SELECT id, strip_accents(name) AS "{name}" FROM customers')
    # the hint has no `nullable`
    output_pipeline.run(_copy_resource(relation, columns={"id": BIGINT, name: TEXT}))
    output_pipeline.run(_copy_resource(relation))
    assert _read_rows(output_pipeline, normalized_name) == [("Bob",)] * 2 + [("Zoe",)] * 2

    # the query does not have to select all columns
    output_pipeline.run(_copy_resource(dataset("SELECT id FROM customers WHERE id = 1")))
    table = output_pipeline.dataset().table("customers_copy")
    rows = table.select("id", normalized_name).fetchall()
    assert [row for row in rows if row[1] is None] == [(1, None)]

    # a column that dlt does not find can be a typo, also when the table has it
    typo = dataset(f'SELECT id, n.nmae AS "{name}" FROM customers AS n')
    ex = _extract_and_fail(output_pipeline, _copy_resource(typo))
    assert isinstance(ex, LineageFailedException)


def test_raw_query_keeps_expression_types(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline
) -> None:
    query = (
        "SELECT c.id, UPPER(city) AS city FROM source.customers AS c JOIN source.cities AS n"
        " ON n.city_id = c.city_id"
    )
    relation = source_pipeline.dataset()(query, _execute_raw_query=True)
    output_pipeline.run(_copy_resource(relation, columns=_get_typed_columns(relation)))
    assert _read_rows(output_pipeline, "id", "city") == [(1, "BERLIN"), (2, "PARIS")]


def test_columns_function_and_pydantic_select_columns(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline
) -> None:
    from pydantic import BaseModel

    class Customer(BaseModel):
        id: int  # noqa: A003

    relation = source_pipeline.dataset()("SELECT id, name FROM customers")
    function_hints: Any = {
        "columns": lambda _: {"id": BIGINT},
        "table_name": lambda _: "customers_copy",
    }
    for hints in ({"columns": Customer}, function_hints):
        output_pipeline.run(_copy_resource(relation, **hints), refresh="drop_sources")
        table = output_pipeline.default_schema.get_table_columns("customers_copy")
        assert "id" in table and "name" not in table
        assert _read_rows(output_pipeline, "id") == [(1,), (2,)]


@pytest.mark.parametrize("new_column_first", [True, False], ids=["new_first", "new_last"])
@pytest.mark.parametrize("mode", ["discard_row", "discard_value"])
def test_contract_applies_to_each_relation(
    source_pipeline: dlt.Pipeline,
    output_pipeline: dlt.Pipeline,
    mode: TSchemaEvolutionMode,
    new_column_first: bool,
) -> None:
    dataset = source_pipeline.dataset()
    known = dataset("SELECT id FROM customers WHERE id = 1")
    # `*` and `UPPER(name)` give no column names, and only a hint knows `town`
    new = dataset(
        "SELECT c.*, UPPER(name), UPPER(city) AS town FROM (SELECT id, name FROM customers) AS c"
        " JOIN cities AS n ON n.city_id = c.id WHERE c.id = 2"
    )
    output_pipeline.run(_copy_resource(known, columns={"id": BIGINT}))

    new_columns: Any = {name: {"data_type": "text"} for name in ("name", "_col_2", "town")}
    new_columns["id"] = BIGINT
    relations: List[Any] = [
        dlt.mark.with_hints(known, hints=make_hints(columns={"id": BIGINT})),
        dlt.mark.with_hints(new, hints=make_hints(columns=new_columns)),
    ]
    if new_column_first:
        relations.reverse()
    output_pipeline.extract(_copy_resource(*relations, schema_contract={"columns": mode}))
    extracted = Path(output_pipeline.working_dir, "normalize", "extracted")
    selected = set()
    for file in output_pipeline.list_extracted_resources():
        if file.endswith(".model"):
            query = (extracted / file).read_text(encoding="utf-8").splitlines()[-1]
            selected.update(sqlglot.parse_one(query, dialect="duckdb").named_selects)  # type: ignore[attr-defined]
    # the saved query does not select discarded values
    assert ("town" in selected) is (mode == "discard_row")
    output_pipeline.normalize()
    output_pipeline.load()

    # the contract removes the row or the value of one relation, the other one loads
    expected = [(1,), (1,)] if mode == "discard_row" else [(1,), (1,), (2,)]
    assert _read_rows(output_pipeline, "id") == expected
    assert "name" not in output_pipeline.default_schema.get_table_columns("customers_copy")


def test_second_relation_adds_column(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline
) -> None:
    dataset = source_pipeline.dataset()
    relations = [
        dataset("SELECT id FROM customers WHERE id = 1"),
        dataset("SELECT id, name FROM customers WHERE id = 2"),
    ]
    ex = _extract_and_fail(output_pipeline, _copy_resource(*relations, columns={"id": BIGINT}))
    assert isinstance(ex, ModelColumnsWithoutDataType)
    assert ex.columns == ["name"]

    output_pipeline.run(
        _copy_resource(
            *(
                dlt.mark.with_hints(rel, hints=make_hints(columns=_get_typed_columns(rel)))
                for rel in relations
            )  # type: ignore[arg-type]
        )
    )
    assert _read_rows(output_pipeline, "id", "name") == [(1, None), (2, "Bob")]
