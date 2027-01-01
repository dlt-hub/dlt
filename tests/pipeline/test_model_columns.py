"""Columns of the relations that a resource loads as models."""

import os
from pathlib import Path
from typing import Any, List, Literal, Optional, Type

import pytest
import sqlglot
from pytest_mock import MockerFixture

import dlt
from dlt.common.schema.exceptions import (
    DataValidationError,
    SchemaIdentifierNormalizationCollision,
)
from dlt.common.schema.typing import TSchemaEvolutionMode
from dlt.common.utils import uniq_id
from dlt.dataset import lineage
from dlt.dataset.exceptions import LineageFailedException
from dlt.extract import DltResource
from dlt.extract.exceptions import ModelColumnsWithoutDataType
from dlt.extract.hints import make_hints
from dlt.pipeline.exceptions import PipelineStepFailed

from tests.pipeline.utils import ModelResource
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
        client.execute_sql("CREATE TABLE main.towns AS SELECT * FROM cities")
    return pipeline


@pytest.fixture
def output_pipeline(source_pipeline: dlt.Pipeline) -> dlt.Pipeline:
    """Pipeline that writes to another dataset of the same database."""
    return dlt.pipeline(
        "model_output_" + uniq_id(),
        destination=source_pipeline.destination,
        dataset_name="output",
    )


def _copy_resource(
    *relations: dlt.Relation, impl_cls: Type[DltResource] = ModelResource, **hints: Any
) -> DltResource:
    @dlt.resource(name="customers_copy", _impl_cls=impl_cls, **hints)
    def customers_copy() -> Any:
        yield from relations

    return customers_copy()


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
    "query, expected_columns, expected_note",
    [
        ("SELECT id, strip_accents(name) AS plain FROM customers", ["plain"], ""),
        ("SELECT id, NULL AS note FROM customers", ["note"], ""),
        (
            "SELECT c.id, n.city FROM customers AS c JOIN cities AS n ON n.city_id = c.city_id",
            ["city"],
            "Table `cities` is not in the schema of dataset `source`",
        ),
        (
            "SELECT i.sku FROM shop.items AS i",
            ["sku"],
            "Table `items` refers to dataset `shop`, which is not a dataset of this relation",
        ),
    ],
    ids=["function", "null", "unknown_table", "unknown_dataset"],
)
def test_column_without_data_type_raises(
    source_pipeline: dlt.Pipeline,
    output_pipeline: dlt.Pipeline,
    query: str,
    expected_columns: List[str],
    expected_note: str,
) -> None:
    relation = source_pipeline.dataset()(query)
    ex = _extract_and_fail(output_pipeline, _copy_resource(relation))
    assert isinstance(ex, ModelColumnsWithoutDataType)
    assert ex.columns == expected_columns
    assert ex.resource_name == ex.table_name == "customers_copy"
    assert f"cannot load columns {expected_columns}" in str(ex)
    assert "with the `columns` hint" in str(ex)
    assert expected_note in str(ex)


def test_relation_without_hints_raises(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline
) -> None:
    relation = source_pipeline.dataset()("SELECT id, name FROM customers")
    ex = _extract_and_fail(output_pipeline, _copy_resource(relation, impl_cls=DltResource))
    assert isinstance(ex, ModelColumnsWithoutDataType)
    assert ex.columns == ["id", "name"]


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
            "SELECT id, t.city FROM customers AS c JOIN main.towns AS t ON t.city_id = c.city_id",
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
        "joined_table_in_main",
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
    columns: Any = {column: TEXT}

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
    columns: Any = {"nmae": {"description": "a typo"}}
    if hint:
        columns[hint] = TEXT
    relation = source_pipeline.dataset()(query)
    ex = _extract_and_fail(output_pipeline, _copy_resource(relation, columns=columns))
    assert isinstance(ex, LineageFailedException)
    assert ex.resource_name == "customers_copy"
    assert message.lower() in str(ex).lower()
    # only a missing hint makes dlt ask for one
    assert ("with the `columns` hint" in str(ex)) is (hint is None)


@pytest.mark.parametrize("partial", [True, False], ids=["partial", "strict"])
def test_unresolved_star_raises_in_extract(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline, partial: bool
) -> None:
    # `vip` has a hint, but dlt has no columns for `n.*`
    relation = source_pipeline.dataset()(
        "WITH j AS (SELECT c.id, c.vip FROM customers AS c) SELECT j.*, n.* FROM j, cities AS n"
    )
    if partial:
        relation = relation.with_partial_lineage()
    ex = _extract_and_fail(output_pipeline, _copy_resource(relation, columns={"vip": TEXT}))
    assert isinstance(ex, LineageFailedException)
    assert ex.reason == "unresolved_star"
    assert ex.resource_name == "customers_copy"
    assert ex.dataset_name == "source"
    assert "does not know the columns of table `source.cities` (alias `n`)" in str(ex)


def test_equal_names_load_all_columns(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline
) -> None:
    dataset = source_pipeline.dataset()
    relation = dataset("SELECT c.id, n.id FROM customers AS c JOIN customers AS n ON n.id > c.id")
    output_pipeline.run(_copy_resource(relation))
    assert _read_rows(output_pipeline, "id", "id_1") == [(1, 2)]

    # names that are equal only in the output table
    relation = dataset('SELECT id AS "First-Id", id AS "First Id" FROM customers')
    ex = _extract_and_fail(output_pipeline, _copy_resource(relation))
    assert isinstance(ex, SchemaIdentifierNormalizationCollision)
    assert "`First Id` in table `customers_copy` collides with `First-Id`" in str(ex)


@pytest.mark.parametrize("add_dlt_id", [True, False], ids=["add_id", "no_id"])
@pytest.mark.parametrize("add_dlt_load_id", [True, False], ids=["add_load_id", "no_load_id"])
def test_query_selects_dlt_columns(
    source_pipeline: dlt.Pipeline,
    output_pipeline: dlt.Pipeline,
    add_dlt_load_id: bool,
    add_dlt_id: bool,
) -> None:
    dataset = source_pipeline.dataset()
    os.environ["NORMALIZE__MODEL_NORMALIZER__ADD_DLT_LOAD_ID"] = "false"
    output_pipeline.run(_copy_resource(dataset("SELECT id FROM customers WHERE id = 1")))

    os.environ["NORMALIZE__MODEL_NORMALIZER__ADD_DLT_LOAD_ID"] = str(add_dlt_load_id)
    os.environ["NORMALIZE__MODEL_NORMALIZER__ADD_DLT_ID"] = str(add_dlt_id)
    # the expressions have no data type
    relation = dataset(
        "SELECT id, strip_accents(_dlt_load_id) AS _dlt_load_id, strip_accents(_dlt_id) AS _dlt_id"
        " FROM customers WHERE id = 2"
    )
    load_info = output_pipeline.run(_copy_resource(relation))
    # dlt overwrites only the load id, like in arrow tables
    ((id_, load_id, row_id),) = relation.fetchall()
    if add_dlt_load_id:
        load_id = load_info.loads_ids[0]
    table = output_pipeline.dataset().table("customers_copy")
    rows = table.select("id", "_dlt_load_id", "_dlt_id").order_by("id").fetchall()
    assert rows == [(1, None, None), (id_, load_id, row_id)]


def test_columns_are_computed_once(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline, mocker: MockerFixture
) -> None:
    relation = source_pipeline.dataset()("SELECT id, name FROM customers")
    received: List[Any] = []

    def _get_table_name(item: Any) -> str:
        received.append(item)
        return "customers_copy"

    def _get_columns(item: Any) -> Any:
        received.append(item)
        return {"id": BIGINT, "name": TEXT}

    lineage_spy = mocker.spy(lineage, "compute_columns_schema")
    output_pipeline.extract(
        _copy_resource(relation, table_name=_get_table_name, columns=_get_columns)
    )
    assert lineage_spy.call_count == 1
    # hint functions get the relation of the user
    assert received and all(item is relation for item in received)


def test_columns_function_reads_unknown_columns(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline
) -> None:
    relation = source_pipeline.dataset()(
        "SELECT id, city FROM customers AS c JOIN cities AS n ON n.city_id = c.city_id"
    )

    def _get_columns(item: dlt.Relation) -> Any:
        return {name: {**TEXT, **column} for name, column in item.columns_schema.items()}

    output_pipeline.run(
        _copy_resource(relation, table_name=lambda _: "customers_copy", columns=_get_columns)
    )
    assert _read_rows(output_pipeline, "id", "city") == [(1, "Berlin"), (2, "Paris")]
    assert (
        output_pipeline.default_schema.tables["customers_copy"]["columns"]["id"]["data_type"]
        == "bigint"
    )


@pytest.mark.parametrize("name", ["Plain Name", "customers__plain"])
def test_data_type_from_existing_table(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline, name: str
) -> None:
    dataset = source_pipeline.dataset()
    normalized_name = output_pipeline.naming.normalize_path(name)
    relation = dataset(f'SELECT id, strip_accents(name) AS "{name}" FROM customers')
    # the hint has no `nullable`
    output_pipeline.run(_copy_resource(relation, columns={name: TEXT}))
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


@pytest.mark.parametrize(
    "hints",
    [
        {"columns": {"id": BIGINT}},
        {"columns": lambda _: {"id": BIGINT}, "table_name": lambda _: "customers_copy"},
    ],
    ids=["hint", "function"],
)
def test_raw_query_raises_in_extract(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline, hints: Any
) -> None:
    relation = source_pipeline.dataset()("SELECT id FROM source.customers", _execute_raw_query=True)
    ex = _extract_and_fail(output_pipeline, _copy_resource(relation, **hints))
    assert isinstance(ex, LineageFailedException)
    assert ex.reason == "raw_query"
    assert ex.resource_name == "customers_copy"
    assert "without `_execute_raw_query=True`" in str(ex)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT id FROM customers UNION ALL SELECT city_id FROM customers",
        "(SELECT id FROM customers)",
    ],
    ids=["union", "parentheses"],
)
def test_query_without_single_select_raises_in_extract(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline, query: str
) -> None:
    dataset = source_pipeline.dataset()
    ex = _extract_and_fail(output_pipeline, _copy_resource(dataset(query)))
    assert isinstance(ex, ValueError)
    assert "is not a single `SELECT` statement" in str(ex)

    # the subquery from the error message
    relation = dataset(f"SELECT * FROM ({query}) AS t")
    output_pipeline.run(_copy_resource(relation))
    assert _read_rows(output_pipeline, "id") == sorted(relation.fetchall())


def test_cte_with_name_of_table_loads(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline
) -> None:
    # the load job runs in the output dataset, which has another table `customers`
    output_pipeline.run([{"id": 77}], table_name="customers")
    relation = source_pipeline.dataset()(
        "WITH customers AS (SELECT id FROM customers WHERE id > 1) SELECT id FROM customers"
    )
    output_pipeline.run(_copy_resource(relation))
    assert _read_rows(output_pipeline, "id") == [(2,)]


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
    # `*` and `UPPER(name)` give no column names, and dlt knows no data type for `town`
    new = dataset(
        "SELECT c.*, UPPER(name), UPPER(city) AS town FROM (SELECT id, name FROM customers) AS c"
        " JOIN cities AS n ON n.city_id = c.id WHERE c.id = 2"
    )
    output_pipeline.run(_copy_resource(known))

    relations = [new, known] if new_column_first else [known, new]
    output_pipeline.extract(
        _copy_resource(*relations, columns={"town": TEXT}, schema_contract={"columns": mode})
    )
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


@pytest.mark.parametrize(
    "mode, expected",
    [("discard_value", [(1,), (1,), (2,)]), ("discard_row", [(1,)]), ("freeze", None)],
    ids=["discard_value", "discard_row", "freeze"],
)
def test_contract_applies_to_columns_behind_star(
    source_pipeline: dlt.Pipeline,
    output_pipeline: dlt.Pipeline,
    mode: TSchemaEvolutionMode,
    expected: Any,
) -> None:
    dataset = source_pipeline.dataset()
    known = dataset("SELECT id FROM customers WHERE id = 1")
    output_pipeline.run(_copy_resource(known))

    # `*` has two columns `id`
    new = dataset(
        "SELECT * FROM (SELECT id, name FROM customers) AS c JOIN"
        " (SELECT id, name AS label FROM customers) AS n ON n.id = c.id"
    )
    # a contract does not replace a data type
    contract: Any = {"columns": mode}
    untyped = _copy_resource(new, impl_cls=DltResource, schema_contract=contract)
    ex = _extract_and_fail(output_pipeline, untyped)
    assert isinstance(ex, ModelColumnsWithoutDataType)
    assert ex.columns == ["name", "id_1", "label"]

    typed = _copy_resource(new, schema_contract=contract)
    if expected is None:
        assert isinstance(_extract_and_fail(output_pipeline, typed), DataValidationError)
    else:
        output_pipeline.run(typed)
        assert _read_rows(output_pipeline, "id") == expected

        # the contract discards all columns
        only_new = dataset("SELECT name FROM customers")
        output_pipeline.run(_copy_resource(only_new, schema_contract=contract))
        assert _read_rows(output_pipeline, "id") == expected
    columns = output_pipeline.default_schema.tables["customers_copy"]["columns"]
    assert not {"name", "id_1", "label"} & set(columns)


def test_second_relation_adds_column(
    source_pipeline: dlt.Pipeline, output_pipeline: dlt.Pipeline
) -> None:
    dataset = source_pipeline.dataset()
    relations = [
        dataset("SELECT id FROM customers WHERE id = 1"),
        dataset("SELECT id, name FROM customers WHERE id = 2"),
    ]
    id_only = _copy_resource(*relations, impl_cls=DltResource, columns={"id": BIGINT})
    ex = _extract_and_fail(output_pipeline, id_only)
    assert isinstance(ex, ModelColumnsWithoutDataType)
    assert ex.columns == ["name"]

    output_pipeline.run(_copy_resource(*relations))
    assert _read_rows(output_pipeline, "id", "name") == [(1, None), (2, "Bob")]
