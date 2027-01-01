import os
import pathlib
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import ANY, patch

import pytest
import sqlglot
from sqlglot import expressions as sge

import dlt
from dlt.common.utils import uniq_id
from dlt.common.schema.schema import Schema
from dlt.common.schema.typing import C_DLT_LOAD_ID, LOADS_TABLE_NAME, VERSION_TABLE_NAME
from dlt.common.schema.utils import new_table
from dlt.dataset import lineage
from dlt.dataset.dataset import _get_load_ids, _get_latest_load_id
from dlt.dataset.exceptions import LineageFailedException
from dlt.destinations.impl.duckdb.sql_client import DuckDbSqlClient
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.trace import get_exception_traces
from tests.dataset.utils import TLoadsFixture, crm

# TODO move destination-independent tests from `test_read_interfaces.py` to this module


def _set_name_normalizer_on_schema(schema: dlt.Schema, name_normalizer_ref: str) -> None:
    schema._normalizers_config["names"] = name_normalizer_ref
    schema.update_normalizers()


ITEMS_DATA = [{"item_id": 1, "name": "Widget"}, {"item_id": 2, "name": "Gadget"}]
WAREHOUSES_DATA = [{"warehouse_id": 1, "location": "Berlin"}]


@dlt.source
def inventory():
    @dlt.resource
    def items():
        yield ITEMS_DATA

    @dlt.resource
    def warehouses():
        yield WAREHOUSES_DATA

    return [items, warehouses]


@pytest.fixture(scope="module")
def dataset(module_tmp_path: pathlib.Path) -> dlt.Dataset:
    @dlt.resource(name="purchases")
    def purchases_data():
        yield from (
            {
                "id": i,
                "name": name,
                "city": city,
                "created_at": datetime(2024, 1, i, 10, tzinfo=timezone.utc),
                "day": date(2024, 1, i),
            }
            for i, name, city in (
                (1, "alice", "berlin"),
                (2, "bob", "paris"),
                (3, "charlie", "barcelona"),
            )
        )

    # each xdist worker gets its own database file, a shared one fails on the duckdb file lock
    pipeline = dlt.pipeline(
        "_relation_to_ibis",
        pipelines_dir=str(module_tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(str(module_tmp_path / "relation_to_ibis.duckdb")),
        dev_mode=True,
    )
    pipeline.run([purchases_data])
    return pipeline.dataset()


@pytest.fixture
def purchases(dataset: dlt.Dataset) -> dlt.Relation:
    purchases = dataset.table("purchases")
    assert isinstance(purchases, dlt.Relation)
    return purchases


@pytest.mark.skipif(
    sys.version_info < (3, 10),
    reason=f"Skipping tests for Python `{sys.version_info}`. Ibis only supports Python >= 3.10.",
)
def test_sql_relation_to_ibis(dataset: dlt.Dataset) -> None:
    """Call `.to_ibis()` on a `dlt.Relation` defined by an SQL query"""
    from ibis import ir

    purchases = dataset.query("SELECT * FROM purchases")
    assert isinstance(purchases, dlt.Relation)

    table = purchases.to_ibis()
    assert isinstance(table, ir.Table)
    # executes without error
    table.execute()


@pytest.mark.skipif(
    sys.version_info < (3, 10),
    reason=f"Skipping tests for Python `{sys.version_info}`. Ibis only supports Python >= 3.10.",
)
def test_base_relation_to_ibis(purchases: dlt.Relation) -> None:
    """Call `.to_ibis()` on a `dlt.Relation` defined by an existing table name"""
    from ibis import ir

    table = purchases.to_ibis()
    assert isinstance(table, ir.Table)
    # executes without error
    table.execute()


@pytest.mark.skipif(
    sys.version_info < (3, 10),
    reason=f"Skipping tests for Python `{sys.version_info}`. Ibis only supports Python >= 3.10.",
)
def test_transformed_relation_to_ibis_(purchases: dlt.Relation) -> None:
    """Call `.to_ibis()` on a `dlt.Relation` that was transformed by methods"""
    from ibis import ir

    table = purchases.where("id", "gt", 2).select("name").to_ibis()
    assert isinstance(table, ir.Table)
    out = table.execute()
    assert list(out["name"]) == ["charlie"]


@pytest.mark.parametrize(
    "query,where_args,expected_rows",
    [
        pytest.param(
            "SELECT city, MAX(id) AS max_id FROM purchases GROUP BY city",
            ("max_id > 1",),
            [("barcelona", 3), ("paris", 2)],
            id="aggregate-expr",
        ),
        pytest.param(
            "SELECT id AS src_id, id * 10 AS id FROM purchases",
            ("id", "eq", 10),
            [(1, 10)],
            id="alias-shadows-source-typed",
        ),
        pytest.param(
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) AS rn FROM purchases",
            ("rn", "eq", 1),
            [(3, 1)],
            id="untyped-window-column-typed",
        ),
    ],
)
def test_where_filters_relation_output(
    dataset: dlt.Dataset,
    query: str,
    where_args: Tuple[Any, ...],
    expected_rows: List[Tuple[Any, ...]],
) -> None:
    assert sorted(dataset(query).where(*where_args).fetchall()) == expected_rows


_PLUS_2 = timezone(timedelta(hours=2))


@pytest.mark.parametrize(
    "column,operator,value,expected_ids",
    [
        pytest.param(
            "created_at",
            "eq",
            datetime(2024, 1, 2, 12, tzinfo=_PLUS_2),
            [2],
            id="timestamp-aware-non-utc",
        ),
        pytest.param(
            "created_at",
            "in",
            [datetime(2024, 1, 1, 12, tzinfo=_PLUS_2), datetime(2024, 1, 3, 12, tzinfo=_PLUS_2)],
            [1, 3],
            id="timestamp-aware-in",
        ),
        pytest.param(
            "created_at",
            "not_in",
            [datetime(2024, 1, 2, 12, tzinfo=_PLUS_2)],
            [1, 3],
            id="timestamp-aware-not-in",
        ),
        pytest.param(
            "created_at", "eq", datetime(2024, 1, 2, 10), [2], id="timestamp-naive-utc-wall-clock"
        ),
        pytest.param(
            "created_at", "eq", "2024-01-02T12:00:00+02:00", [2], id="timestamp-iso-string"
        ),
        pytest.param("created_at", "gte", date(2024, 1, 2), [2, 3], id="timestamp-from-date"),
        pytest.param("day", "eq", date(2024, 1, 2), [2], id="date"),
        pytest.param(
            "day",
            "eq",
            datetime(2024, 1, 2, 12, tzinfo=_PLUS_2),
            [2],
            id="date-from-aware-datetime",
        ),
        pytest.param("day", "in", ["2024-01-01", "2024-01-03"], [1, 3], id="date-iso-string-in"),
        pytest.param("id", "lte", "2", [1, 2], id="bigint-from-string"),
    ],
)
def test_where_temporal_literals(
    dataset: dlt.Dataset, column: str, operator: Any, value: Any, expected_ids: List[int]
) -> None:
    """Values compare to a column as instances of its type, tz-aware values keep their offset."""
    rows = dataset.table("purchases").where(column, operator, value).select("id").fetchall()
    assert sorted(row[0] for row in rows) == expected_ids


def test_aggregate_does_not_mutate_relation(dataset: dlt.Dataset) -> None:
    query = sge.select(sge.column("id")).from_("purchases")
    query_sql = query.sql()
    relation = dataset(query)
    ids = relation.select("id")

    assert ids.max().fetchscalar() == 3
    assert ids.min().fetchscalar() == 1
    # the source relations and the caller's expression keep their projection
    assert sorted(row[0] for row in ids.fetchall()) == [1, 2, 3]
    assert sorted(row[0] for row in relation.fetchall()) == [1, 2, 3]
    relation.max()
    assert query.sql() == query_sql
    assert len(relation.fetchall()) == 3


def test_relation_from_loads_rejects_non_table_relations(dataset: dlt.Dataset) -> None:
    with pytest.raises(ValueError, match=r"only works on relations created via \.table\(\)"):
        dataset.query("SELECT * FROM purchases").from_loads(["load_1"])

    with pytest.raises(ValueError, match=r"only works on relations created via \.table\(\)"):
        dataset.table("purchases").where("id", "gt", 1).from_loads(["load_1"])


def test_relation_with_load_id_rejects_non_table_relations(
    dataset_with_loads: TLoadsFixture,
) -> None:
    dataset, _, _ = dataset_with_loads

    with pytest.raises(ValueError, match=r"only works on relations created via \.table\(\)"):
        dataset.query("SELECT * FROM users").with_load_id_col()

    with pytest.raises(ValueError, match=r"only works on relations created via \.table\(\)"):
        dataset.table("users__orders").where("order_id", "gt", 1).with_load_id_col()


@pytest.mark.parametrize(
    "query,expected_columns",
    [
        ("SELECT item_id, name FROM items", ["item_id", "name"]),
        # an unqualified column is not attributed to the only unknown table
        ("SELECT col_unknown FROM table_unknown", None),
        ("SELECT * FROM table_unknown", None),
    ],
    ids=["known_table", "unknown_table_unqualified_column", "unknown_table_star"],
)
def test_relation_columns_match_execution(
    multi_schema_dataset: dlt.Dataset, query: str, expected_columns: Any
) -> None:
    """The columns of a relation are the columns that its execution returns, or both fail."""
    relation = multi_schema_dataset(query)
    if expected_columns is None:
        with pytest.raises(LineageFailedException):
            relation.columns
        with pytest.raises(LineageFailedException):
            relation.arrow()
    else:
        assert relation.columns == expected_columns
        assert relation.arrow().schema.names == expected_columns


@pytest.mark.parametrize(
    "query,expected_columns",
    [
        ("SELECT item_id, name FROM items", ["item_id", "name"]),
        ("SELECT col_unknown FROM table_unknown", ["col_unknown"]),
        # a `*` over an unknown table cannot be expanded
        ("SELECT * FROM table_unknown", None),
    ],
    ids=["known_table", "unknown_table_unqualified_column", "unknown_table_star"],
)
def test_relation_partial_lineage(
    multi_schema_dataset: dlt.Dataset, query: str, expected_columns: Any
) -> None:
    relation = multi_schema_dataset(query, _allow_partial_lineage=True)
    if expected_columns is None:
        with pytest.raises(LineageFailedException, match="cannot expand `\\*`"):
            relation.columns
        return
    assert relation.columns == expected_columns

    # relations derived from the relation keep the mode
    derived = relation.limit(1)
    assert derived._allow_partial_lineage is True
    assert derived.columns == expected_columns


def test_raw_query_has_no_columns(multi_schema_dataset: dlt.Dataset) -> None:
    query = f"SELECT item_id, COUNT(*) FROM {multi_schema_dataset.dataset_name}.items GROUP BY ALL"
    relation = multi_schema_dataset(query, _execute_raw_query=True)
    # derived relations are raw too
    for raw_relation in (relation, relation.limit(1), relation.with_partial_lineage()):
        assert raw_relation.columns == []
        assert raw_relation.columns_schema == {}
        assert raw_relation.schema == {"columns": {}}
        assert "Columns:" not in str(raw_relation)
        assert raw_relation.to_sql() == raw_relation.sqlglot_expression.sql(
            dialect=raw_relation.destination_dialect
        )
        # the names come from the database
        assert raw_relation.arrow().column_names == ["item_id", "count_star()"]
        assert len(raw_relation.df().columns) == 2

    with pytest.raises(KeyError, match="item_id"):
        relation["item_id"]
    with pytest.raises(KeyError, match="item_id"):
        relation.where("item_id", "eq", 1)
    assert relation.select("item_id").order_by("item_id").limit(1).fetchall() == [(1,)]


def test_relation_lineage_computed_once(tmp_path: pathlib.Path, mocker: Any) -> None:
    pipeline = dlt.pipeline(
        "relation_lineage",
        pipelines_dir=str(tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(str(tmp_path / "relation_lineage.db")),
        dev_mode=True,
    )
    pipeline.run([{"id": 1}], table_name="items")
    dataset = pipeline.dataset()
    lineage_spy = mocker.spy(lineage, "compute_columns_schema")
    sqlglot_schema_spy = mocker.spy(lineage, "create_sqlglot_schema")

    relation = dataset("SELECT * FROM items")
    assert "value" not in relation.columns
    relation.fetchall()
    assert lineage_spy.call_count == 1
    # the query binding reuses the sqlglot schema of the lineage
    assert sqlglot_schema_spy.call_count == 1

    # a change of the dataset schema computes the lineage again once its version is stored
    dataset.schema.update_table(
        new_table("items", columns=[{"name": "value", "data_type": "text", "nullable": True}])
    )
    dataset.schema._bump_version()
    assert "value" in relation.columns
    assert lineage_spy.call_count == 2
    assert sqlglot_schema_spy.call_count == 2

    # a raw query has no lineage
    raw_relation = dataset("SELECT id FROM items", _execute_raw_query=True)
    assert raw_relation.columns == []
    assert raw_relation.fetchall() == [(1,)]
    assert lineage_spy.call_count == 2

    # relations of a dataset share its sqlglot schema until a schema changes
    derived = dataset.table("items").where("id", "eq", 1).select("id")
    assert derived.columns == ["id"]
    assert dataset.sqlglot_schema is dataset.sqlglot_schema
    assert sqlglot_schema_spy.call_count == 2


def test_cross_dataset_relation_lineage_follows_foreign_schema(
    tmp_path: pathlib.Path, mocker: Any
) -> None:
    db_path = str(tmp_path / "cross_dataset_lineage.db")
    pipeline_users = dlt.pipeline(
        "lineage_users",
        pipelines_dir=str(tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(db_path),
        dataset_name="users_data",
    )
    pipeline_users.run([{"id": 1, "name": "alice"}], table_name="users")
    pipeline_purchases = dlt.pipeline(
        "lineage_purchases",
        pipelines_dir=str(tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(db_path),
        dataset_name="purchases_data",
    )
    pipeline_purchases.run([{"user_id": 1, "amount": 10}], table_name="purchases")
    ds_users, ds_purchases = pipeline_users.dataset(), pipeline_purchases.dataset()
    lineage_spy = mocker.spy(lineage, "compute_columns_schema")

    joined = ds_users.table("users").join(
        ds_purchases.table("purchases"), on="users.id = purchases.user_id"
    )
    assert "x-annotation-pii" not in joined.columns_schema["purchases__amount"]
    assert joined.fetchall() == [(1, "alice", ANY, ANY, 1, 10, ANY, ANY)]
    assert lineage_spy.call_count == 1

    # a hint added to the schema of the foreign dataset computes the lineage again
    ds_purchases.schema.update_table(
        new_table(
            "purchases",
            columns=[{"name": "amount", "data_type": "bigint", "x-annotation-pii": True}],  # type: ignore[typeddict-unknown-key]
        )
    )
    ds_purchases.schema._bump_version()
    assert joined.columns_schema["purchases__amount"].get("x-annotation-pii") is True
    assert joined.fetchall() == [(1, "alice", ANY, ANY, 1, 10, ANY, ANY)]
    assert lineage_spy.call_count == 2
    # the schema of the primary dataset did not change
    assert "x-annotation-pii" not in ds_users.schema.get_table_columns("users")["id"]


def test_dataset_load_ids(dataset_with_loads: TLoadsFixture):
    dataset, load_ids, _ = dataset_with_loads

    retrieved_load_ids = _get_load_ids(dataset)

    assert tuple(retrieved_load_ids) == load_ids
    assert isinstance(retrieved_load_ids, list)
    assert all(isinstance(load_id, str) for load_id in retrieved_load_ids)
    assert len(retrieved_load_ids) == 2

    assert _get_load_ids(dataset) == dataset.load_ids()


def test_dataset_latest_load_id(dataset_with_loads: TLoadsFixture):
    dataset, load_ids, _ = dataset_with_loads

    load_id = _get_latest_load_id(dataset)

    assert isinstance(load_id, str)
    assert load_id == load_ids[-1]
    assert _get_latest_load_id(dataset) == dataset.latest_load_id()


def test_where_load_id_literal_has_no_length(dataset: dlt.Dataset) -> None:
    """Literals are cast to the column type without length, which postgres rejects for text."""
    relation = dataset.table("purchases")
    assert relation.dataset is dataset
    sql = relation.where(C_DLT_LOAD_ID, "in", ["1", "2"]).sqlglot_expression.sql()
    assert "CAST('1' AS TEXT)" in sql


def test_dataset_context_manager_is_reentrant(dataset: dlt.Dataset) -> None:
    with dataset:
        client = dataset.sql_client
        with dataset:
            assert dataset.sql_client is client
            assert len(dataset.table("purchases").fetchall()) == 3
        # the outer block keeps the connection open
        assert dataset.sql_client is client
        assert client.native_connection is not None
        assert len(dataset.table("purchases").fetchall()) == 3
    assert dataset.sql_client is not client


def test_dataset_binds_local_files(module_tmp_path: pathlib.Path) -> None:
    """A standalone dataset binds its location like a pipeline, `pipeline.dataset()` keeps the
    binding of the pipeline."""
    destination = dlt.destinations.duckdb(naming_convention="sql_cs_v1")
    dataset = dlt.dataset(destination, "standalone")

    assert dataset.destination is destination
    assert destination.caps_params["naming_convention"] == "sql_cs_v1"
    # the name the default location falls back to, so the dataset keeps reading `duckdb.duckdb`
    assert destination.config_params["pipeline_name"] == "duckdb"
    assert os.path.isabs(destination.config_params["local_dir"])

    pipeline = dlt.pipeline(
        "bound_pipeline",
        destination="duckdb",
        pipelines_dir=str(module_tmp_path / "bound_pipelines_dir"),
    )
    assert pipeline.dataset().destination.config_params["pipeline_name"] == "bound_pipeline"


@pytest.mark.parametrize("selected_load_id_idx", [[0], [1], [0, 1]])
def test_dataset_access_equivalent_relation_access(
    dataset_with_loads: TLoadsFixture,
    selected_load_id_idx: list[int],
) -> None:
    dataset, load_ids, _ = dataset_with_loads
    selected_load_ids = [load_ids[idx] for idx in selected_load_id_idx]

    dataset_output = dataset.table("users", load_ids=selected_load_ids)
    relation_output = dataset.table("users").from_loads(selected_load_ids)

    assert dataset_output._sqlglot_expression == relation_output._sqlglot_expression


@pytest.mark.parametrize("table_name", ["products", "users__orders", "users__orders__items"])
@pytest.mark.parametrize(
    "dataset_with_loads",
    [
        pytest.param("with_root_key", id="root_key-True"),
        pytest.param("without_root_key", id="root_key-False"),
    ],
    indirect=True,
)
def test_relation_with_load_id(
    dataset_with_loads: TLoadsFixture,
    table_name: str,
) -> None:
    """Test filtering a root table with a single load_id string."""
    dataset, load_ids, load_stats = dataset_with_loads
    table = dataset.table(table_name)
    expected_columns = (
        table.columns if C_DLT_LOAD_ID in table.columns else table.columns + [C_DLT_LOAD_ID]
    )

    output = dataset.table(table_name).with_load_id_col()

    assert isinstance(output, dlt.Relation)
    assert output.columns == expected_columns

    df = output.df()

    assert len(df) == len(table.df())
    assert list(df.columns) == expected_columns


def test_relation_with_load_id_on_parallel_child_branch(tmp_path) -> None:
    data = [
        {
            "id": 1,
            "orders": [{"order_id": 101, "total_amount": 100.0}],
            "profiles": [{"type": "personal"}],
        },
        {
            "id": 2,
            "orders": [{"order_id": 102, "total_amount": 200.0}],
            "profiles": [{"type": "work"}],
        },
    ]

    @dlt.resource(name="users")
    def users():
        yield data

    pipeline = dlt.pipeline(
        pipeline_name="parallel_child_branch_" + uniq_id(),
        pipelines_dir=str(tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(str(tmp_path / "parallel_child_branch.duckdb")),
        dev_mode=True,
    )
    pipeline.run(users(), dataset_name="test")

    table = pipeline.dataset().table("users__profiles")
    output = table.with_load_id_col()
    expected_columns = table.columns + [C_DLT_LOAD_ID]

    assert output.columns == expected_columns

    df = output.df()

    assert len(df) == len(data)
    assert list(df.columns) == expected_columns
    assert set(df[C_DLT_LOAD_ID]) == {pipeline.last_trace.last_normalize_info.loads_ids[0]}


@pytest.mark.parametrize("selected_load_id_idx", [[0], [1], [0, 1]])
@pytest.mark.parametrize("table_name", ["products", "users__orders", "users__orders__items"])
@pytest.mark.parametrize("add_load_id_column", [True, False])
@pytest.mark.parametrize(
    "dataset_with_loads",
    [
        pytest.param("with_root_key", id="root_key-True"),
        pytest.param("without_root_key", id="root_key-False"),
    ],
    indirect=True,
)
def test_relation_from_loads(
    dataset_with_loads: TLoadsFixture,
    selected_load_id_idx: list[int],
    add_load_id_column: bool,
    table_name: str,
) -> None:
    """Test filtering a root table with a single load_id string."""
    dataset, load_ids, load_stats = dataset_with_loads
    selected_load_ids = [load_ids[idx] for idx in selected_load_id_idx]
    table = dataset.table(table_name)
    original_columns = table.columns
    if C_DLT_LOAD_ID in original_columns:
        expected_columns = original_columns
    else:
        expected_columns = (
            original_columns + [C_DLT_LOAD_ID] if add_load_id_column else original_columns
        )

    output = table.from_loads(selected_load_ids, add_load_id_column=add_load_id_column)

    assert isinstance(output, dlt.Relation)
    assert output.columns == expected_columns

    df = output.df()

    assert len(df) == sum(load_stats[idx][table_name] for idx in selected_load_id_idx)
    assert list(df.columns) == expected_columns
    if C_DLT_LOAD_ID in expected_columns:
        assert set(df[C_DLT_LOAD_ID]) == set(selected_load_ids)


@pytest.mark.parametrize("selected_load_id_idx", [[0], [1], [0, 1]])
@pytest.mark.parametrize("table_name", ["products", "users__orders", "users__orders__items"])
@pytest.mark.parametrize("add_load_id_column", [True, False])
@pytest.mark.parametrize(
    "dataset_with_loads",
    [
        "with_root_key",
        "without_root_key",
    ],
    indirect=True,
)
@pytest.mark.parametrize(
    "name_normalizer_ref",
    (
        "tests.common.cases.normalizers.title_case",
        "tests.common.cases.normalizers.sql_upper",
        "tests.common.cases.normalizers.snake_no_x",
    ),
)
def test_relation_from_loads_query(
    dataset_with_loads: TLoadsFixture,
    selected_load_id_idx: list[int],
    add_load_id_column: bool,
    table_name: str,
    name_normalizer_ref: str,
) -> None:
    """Use different naming normalization to check if the internal queries
    properly used normalized ids instead of constants.

    The relation / query isn't executable because the stored data won't
    match the name normalization that we force. Checks are conducted
    against the query itself
    """
    original_dataset, load_ids, _ = dataset_with_loads
    selected_load_ids = [load_ids[idx] for idx in selected_load_id_idx]
    # change normalization; this query won't be executable
    schema = original_dataset.schema.clone()  # copy to avoid mutating the fixture
    schema._normalizers_config["allow_identifier_change_on_table_with_data"] = True
    schema._normalizers_config["names"] = name_normalizer_ref
    schema.update_normalizers()
    dataset = dlt.dataset(
        dataset_name=original_dataset.dataset_name,
        destination=original_dataset._destination_reference,
        schema=schema,
    )
    normalized_table_name = schema.naming.normalize_tables_path(table_name)
    normalized_load_id = schema.naming.normalize_identifier(C_DLT_LOAD_ID)

    rel = dataset.table(normalized_table_name).from_loads(
        selected_load_ids, add_load_id_column=add_load_id_column
    )
    expr = rel._sqlglot_expression
    sql_query = expr.sql()

    assert normalized_table_name in sql_query
    assert all(load_id in sql_query for load_id in selected_load_ids)

    # root tables return star select() when not modifying the selection
    if table_name == "products" and add_load_id_column:
        assert expr.expressions[0] == sge.Star()
    elif C_DLT_LOAD_ID in original_dataset.table(table_name).columns:
        assert any(col.name == normalized_load_id for col in expr.expressions)
    elif add_load_id_column:
        assert any(col.name == normalized_load_id for col in expr.expressions)
    else:
        assert not any(col.name == normalized_load_id for col in expr.expressions)


@pytest.fixture(scope="module")
def multi_schema_pipeline(module_tmp_path: pathlib.Path) -> dlt.Pipeline:
    pipeline = dlt.pipeline(
        pipeline_name="multi_schema",
        pipelines_dir=str(module_tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(str(module_tmp_path / "multi_schema.db")),
        dev_mode=True,
    )
    pipeline.run(crm(0))
    pipeline.run(inventory())
    return pipeline


@pytest.fixture(scope="module")
def multi_schema_dataset(multi_schema_pipeline: dlt.Pipeline) -> dlt.Dataset:
    return multi_schema_pipeline.dataset()


def test_multi_schema_schemas_property(multi_schema_dataset: dlt.Dataset) -> None:
    schemas = multi_schema_dataset.schemas
    assert len(schemas) == 2
    schema_names = {s.name for s in multi_schema_dataset.schemas}
    assert schema_names == {"crm", "inventory"}


def test_lineage_failure_describes_dataset(multi_schema_dataset: dlt.Dataset) -> None:
    with pytest.raises(LineageFailedException) as exc:
        multi_schema_dataset("SELECT items.nope FROM items").columns
    ex = exc.value
    assert ex.reason == "unknown_column"
    assert ex.column == "nope"
    assert ex.dataset_name == multi_schema_dataset.dataset_name
    assert f"SELECT items.nope FROM {ex.dataset_name}.items" in ex.query
    assert f"for dataset `{ex.dataset_name}`" in str(ex)
    assert "item_id" in str(ex)
    assert ex.resource_name is None

    # a misspelled table gets a hint from the dlt schema
    with pytest.raises(LineageFailedException) as exc:
        multi_schema_dataset("SELECT * FROM itemz").columns
    assert exc.value.reason == "unresolved_star"
    assert "Did you mean: `items`?" in str(exc.value)

    # a table of another dataset
    with pytest.raises(LineageFailedException) as exc:
        multi_schema_dataset("SELECT * FROM other_dataset.items").columns
    assert "refers to dataset `other_dataset`, which is not a dataset of this relation" in str(
        exc.value
    )

    # the column can be in the table that dlt does not know
    with pytest.raises(LineageFailedException) as exc:
        multi_schema_dataset("SELECT note FROM items JOIN raw_notes AS n ON TRUE").columns
    assert exc.value.reason == "unknown_table"
    assert "Add the table name to the column, for example `n.note`" in str(exc.value)
    relation = multi_schema_dataset("SELECT n.note FROM items JOIN raw_notes AS n ON TRUE")
    assert "note unknown" in str(relation)

    # lineage cannot use a table without typed columns
    schema = Schema("pending")
    schema.update_table(new_table("pending", columns=[{"name": "id"}]))
    dataset = dlt.dataset(
        dlt.destinations.duckdb(destination_name="duck_db"), "pipeline_dataset", schema=schema
    )
    with pytest.raises(LineageFailedException) as exc:
        dataset("SELECT * FROM pending").columns
    assert "none of its columns has a data type" in str(exc.value)

    # a schema without data tables has no tables to list
    dataset = dlt.dataset(
        dlt.destinations.duckdb(destination_name="duck_db"),
        "pipeline_dataset",
        schema=Schema("empty"),
    )
    with pytest.raises(LineageFailedException) as exc:
        dataset("SELECT * FROM items").columns
    assert "is not in the schema of dataset `pipeline_dataset`. The schema has no data tables." in (
        str(exc.value)
    )


@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT item_id FROM items", {"items": None}),
        ("SELECT r.note FROM raw_notes AS r", {"raw_notes": None}),
        ("SELECT r.region FROM main.regions AS r", {"regions": "main"}),
        ("SELECT f.a FROM 'data.csv' AS f", {}),
        ("SELECT d.a FROM DUAL AS d", {}),
        (
            "WITH notes AS (SELECT r.note FROM raw_notes AS r) SELECT note FROM notes",
            {"raw_notes": None},
        ),
    ],
    ids=["known_table", "unknown_table", "table_in_main", "file", "dual", "cte"],
)
def test_query_adds_dataset_name_to_tables(
    multi_schema_dataset: dlt.Dataset, query: str, expected: Dict[str, Optional[str]]
) -> None:
    relation = multi_schema_dataset(query)

    def _get_dataset_names(sql: str) -> Dict[str, str]:
        tables = sqlglot.parse_one(sql, dialect="duckdb").find_all(sge.Table)
        return {table.name: table.db for table in tables if table.db}

    dataset_name = multi_schema_dataset.dataset_name
    assert _get_dataset_names(relation.to_sql()) == {
        table_name: name or dataset_name for table_name, name in expected.items()
    }
    # the load job runs the same query
    assert relation.to_model().to_sql() == relation.to_sql()
    # a raw query runs as written
    raw_relation = multi_schema_dataset(query, _execute_raw_query=True)
    assert _get_dataset_names(raw_relation.to_model().to_sql()) == {
        table_name: name for table_name, name in expected.items() if name
    }


@pytest.mark.parametrize(
    "query, tables, rows",
    [
        (
            (
                "WITH items AS (SELECT warehouse_id + 76 AS item_id FROM warehouses)"
                " SELECT item_id FROM items"
            ),
            ["warehouses"],
            [(77,)],
        ),
        (
            "WITH items AS (SELECT item_id FROM items WHERE item_id > 1) SELECT item_id FROM items",
            ["items"],
            [(2,)],
        ),
        (
            (
                "WITH items AS (SELECT item_id FROM items WHERE item_id > 1)"
                " SELECT i.item_id, r.name FROM items AS i JOIN {dataset}.items AS r"
                " ON r.item_id = i.item_id"
            ),
            ["items", "items"],
            [(2, "Gadget")],
        ),
        (
            (
                "SELECT s.item_id, i.item_id FROM (WITH items AS (SELECT 77 AS item_id)"
                " SELECT item_id FROM items) AS s CROSS JOIN items AS i"
            ),
            ["items"],
            [(77, 1), (77, 2)],
        ),
        (
            (
                "WITH big AS (SELECT item_id FROM items WHERE item_id > 1),"
                " items AS (SELECT item_id FROM big) SELECT item_id FROM items"
            ),
            ["items"],
            [(2,)],
        ),
        (
            (
                "WITH items AS (SELECT 77 AS item_id), next AS (SELECT item_id + 1 AS item_id"
                " FROM items) SELECT item_id FROM next"
            ),
            [],
            [(78,)],
        ),
        (
            (
                "WITH RECURSIVE items AS (SELECT 1 AS item_id UNION ALL SELECT item_id + 1"
                " FROM items WHERE item_id < 3) SELECT item_id FROM items"
            ),
            [],
            [(1,), (2,), (3,)],
        ),
    ],
    ids=[
        "other_table",
        "reads_table",
        "joined_with_table",
        "in_subquery",
        "reads_cte_that_reads_table",
        "read_by_cte",
        "recursive",
    ],
)
def test_cte_with_name_of_table(
    multi_schema_dataset: dlt.Dataset, query: str, tables: List[str], rows: List[Tuple[Any, ...]]
) -> None:
    relation = multi_schema_dataset(query.format(dataset=multi_schema_dataset.dataset_name))
    assert sorted(relation.fetchall()) == rows
    # duckdb also finds a table without dataset name, other databases do not
    bound = sqlglot.parse_one(relation.to_sql(), dialect="duckdb")
    assert sorted(table.name for table in bound.find_all(sge.Table) if table.db) == tables


def test_sql_client_with_legacy_path_signature(
    multi_schema_dataset: dlt.Dataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_path = DuckDbSqlClient.make_qualified_table_name_path

    def _make_legacy_path(
        self: DuckDbSqlClient,
        table_name: Optional[str],
        quote: bool = True,
        casefold: bool = True,
    ) -> List[str]:
        return make_path(self, table_name, quote=quote, casefold=casefold)

    monkeypatch.setattr(DuckDbSqlClient, "make_qualified_table_name_path", _make_legacy_path)
    for table in ("items", f"{multi_schema_dataset.dataset_name}.items"):
        relation = multi_schema_dataset(f"SELECT item_id FROM {table}")
        assert sorted(relation.fetchall()) == [(1,), (2,)]


@pytest.mark.parametrize(
    "query, names, rows",
    [
        ("SELECT c.id, p.id FROM c, p", ["id", "id_1"], [(1, 10)]),
        ("SELECT * FROM c, p", ["id", "name", "id_1"], [(1, "Ann", 10)]),
        ("SELECT c.id, c.id FROM c", ["id", "id_1"], [(1, 1)]),
        ("SELECT c.id, p.id, 5 AS id_1 FROM c, p", ["id", "id_2", "id_1"], [(1, 10, 5)]),
        ("SELECT * FROM (SELECT c.id, p.id FROM c, p) AS t", ["id", "id_1"], [(1, 10)]),
        (
            "SELECT t.* FROM (SELECT * FROM (SELECT * FROM c, p) AS s) AS t",
            ["id", "name", "id_1"],
            [(1, "Ann", 10)],
        ),
        (
            "SELECT * FROM (SELECT c.id, p.id FROM c, p UNION ALL SELECT 2, 20) AS t",
            ["id", "id_1"],
            [(1, 10), (2, 20)],
        ),
        (
            (
                "SELECT c.id, n.id FROM c, (SELECT 5 AS id UNION SELECT 4) AS n"
                " GROUP BY c.id, n.id ORDER BY n.id LIMIT 1"
            ),
            ["id", "id_1"],
            [(1, 4)],
        ),
        ("SELECT c.id, p.id FROM c, p UNION ALL SELECT 2, 20", ["id", "id_1"], [(1, 10), (2, 20)]),
        (
            (
                "(SELECT c.id, n.id FROM c, (SELECT 5 AS id UNION SELECT 4) AS n) ORDER BY id_1"
                " LIMIT 1"
            ),
            ["id", "id_1"],
            [(1, 4)],
        ),
        (
            "SELECT * FROM ((SELECT c.id, p.id FROM c, p) UNION ALL (SELECT 2, 20)) AS t",
            ["id", "id_1"],
            [(1, 10), (2, 20)],
        ),
        (
            "SELECT j.*, c.id FROM (SELECT c.id, p.id FROM c, p) AS j JOIN c ON c.id = j.id",
            ["id", "id_1", "id_2"],
            [(1, 10, 1)],
        ),
        (
            "SELECT * FROM (WITH j AS (SELECT c.id, p.id FROM c, p) SELECT * FROM j) AS t",
            ["id", "id_1"],
            [(1, 10)],
        ),
        (
            "SELECT j.*, p.* FROM (SELECT c.id, p.id FROM c, p) AS j, p",
            ["id", "id_1", "id_2"],
            [(1, 10, 10)],
        ),
        ("((SELECT c.id, p.id FROM c, p))", ["id", "id_1"], [(1, 10)]),
        (
            "SELECT * FROM (SELECT c.id, p.id FROM c, p), (SELECT 5 AS x)",
            ["id", "id_1", "x"],
            [(1, 10, 5)],
        ),
        (
            (
                "SELECT count(*) AS n FROM (SELECT DISTINCT * FROM (SELECT c.id, n.id"
                " FROM c, (SELECT 5 AS id UNION SELECT 4) AS n) AS t) AS u"
            ),
            ["n"],
            [(2,)],
        ),
        ("SELECT * FROM (SELECT c.id, p.id FROM c, p) AS t(a, b)", ["a", "b"], [(1, 10)]),
    ],
    ids=[
        "columns",
        "star",
        "same_column",
        "name_is_taken",
        "star_over_subquery",
        "nested_stars",
        "star_over_union",
        "order_by_second",
        "union",
        "parentheses",
        "parentheses_in_subquery",
        "join",
        "star_over_cte",
        "two_stars",
        "double_parentheses",
        "no_alias",
        "only_inner_names_equal",
        "alias_has_names",
    ],
)
def test_equal_output_names_get_suffix(
    multi_schema_dataset: dlt.Dataset, query: str, names: List[str], rows: List[Tuple[Any, ...]]
) -> None:
    query = f"WITH c AS (SELECT 1 AS id, 'Ann' AS name), p AS (SELECT 10 AS id) {query}"
    relation = multi_schema_dataset(query)
    assert relation.columns == names
    assert relation.arrow().column_names == names
    assert sorted(relation.fetchall()) == rows
    # a raw query runs as written
    raw_relation = multi_schema_dataset(query, _execute_raw_query=True)
    assert raw_relation.to_sql() == relation.to_sql(_raw_query=True)


def test_equal_output_names_in_derived_relation(multi_schema_dataset: dlt.Dataset) -> None:
    ctes = "WITH c AS (SELECT 1 AS id), p AS (SELECT 10 AS id)"
    for query in ("SELECT c.id, p.id FROM c, p", "SELECT * FROM c, p"):
        relation = multi_schema_dataset(f"{ctes} {query}")
        assert relation.select("id_1").fetchall() == [(10,)]
        assert relation["id_1"].fetchall() == [(10,)]
        assert relation.order_by("id_1").limit(1).fetchall() == [(1, 10)]
        with pytest.raises(LineageFailedException, match="has column `id_2`"):
            relation.select("id_2").fetchall()

        # a filter goes into the query itself, and its tables do not have the new name
        assert relation.where("p.id = 10").fetchall() == [(1, 10)]
        with pytest.raises(LineageFailedException, match="has column `id_1`"):
            relation.where("id_1", "eq", 10).fetchall()


def test_with_partial_lineage_reads_unknown_columns(multi_schema_dataset: dlt.Dataset) -> None:
    # duckdb adds `rowid` to each table
    relation = multi_schema_dataset("SELECT item_id, rowid, rowid + 1 AS next_id FROM items")
    partial = relation.with_partial_lineage()
    assert {name: col.get("data_type") for name, col in partial.columns_schema.items()} == {
        "item_id": "bigint",
        "rowid": None,
        "next_id": None,
    }
    rows = partial.fetchall()
    assert rows and all(next_id == rowid + 1 for _, rowid, next_id in rows)
    # relations that derive from the copy have partial lineage too
    assert partial.select("rowid").limit(1).arrow().column_names == ["rowid"]
    with pytest.raises(LineageFailedException):
        relation.columns_schema

    known = multi_schema_dataset.table("items")
    assert known.with_partial_lineage().to_sql() == known.to_sql()
    assert known.with_partial_lineage().columns_schema == known.columns_schema


def test_lineage_failure_in_extract_names_resource(
    multi_schema_pipeline: dlt.Pipeline, tmp_path: pathlib.Path
) -> None:
    source_dataset = multi_schema_pipeline.dataset()
    pipeline = dlt.pipeline(
        "lineage_failure",
        pipelines_dir=str(tmp_path / "pipelines"),
        destination=dlt.destinations.duckdb(str(tmp_path / "lineage.duckdb")),
        dev_mode=True,
    )

    @dlt.resource(table_name="items_copy")
    def items_copy() -> Any:
        yield source_dataset("SELECT item_id, nope FROM items")

    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.extract(items_copy())
    ex = pip_ex.value.exception
    assert isinstance(ex, LineageFailedException)
    assert ex.resource_name == "items_copy"
    assert ex.table_name == "items_copy"
    assert str(ex).startswith("In resource `items_copy` (table `items_copy`): dlt cannot compute")
    assert "In resource `items_copy`" in str(pip_ex.value)
    assert get_exception_traces(ex)[0]["resource_name"] == "items_copy"


def test_relation_all_schemas(multi_schema_dataset: dlt.Dataset) -> None:
    # relation over a multi-schema dataset: single (primary) entry keyed by the dataset name
    schema_map = multi_schema_dataset.table("users")._all_schemas()
    assert list(schema_map.keys()) == [multi_schema_dataset.dataset_name]
    schemas = schema_map[multi_schema_dataset.dataset_name]
    # schemas are ordered with the default schema first and match the `schemas` property
    assert schemas[0].name == multi_schema_dataset.schema.name
    assert [s.name for s in schemas] == [s.name for s in multi_schema_dataset.schemas]


def test_relation_foreign_dataset_schemas(cross_dataset_duckdb: Any) -> None:
    ds_crm, ds_inv = cross_dataset_duckdb
    joined = ds_crm.table("users").join(
        ds_inv.table("purchases"), on="users.id = purchases.user_id"
    )
    schema_map = joined._all_schemas()
    # the relation's own dataset is primary (first), the foreign dataset follows
    assert list(schema_map.keys()) == [ds_crm.dataset_name, ds_inv.dataset_name]
    assert schema_map[ds_crm.dataset_name][0].name == ds_crm.schema.name


def test_multi_schema_tables_includes_all_schemas(multi_schema_dataset: dlt.Dataset) -> None:
    tables = multi_schema_dataset.tables
    expected = set(
        [
            "users",
            "products",
            "users__orders",
            "users__orders__items",
            "items",
            "warehouses",
            "_dlt_version",
            "_dlt_loads",
            "_dlt_pipeline_state",
        ]
    )
    assert set(tables) == expected


def test_multi_schema_find_table_schema(multi_schema_dataset: dlt.Dataset) -> None:
    assert multi_schema_dataset.find_table_schema("users__orders").name == "crm"
    assert multi_schema_dataset.find_table_schema("items").name == "inventory"
    # a dlt table is in every schema, the default schema is first
    assert multi_schema_dataset.find_table_schema(LOADS_TABLE_NAME).name == "crm"
    with pytest.raises(ValueError, match="not found in dataset schema"):
        multi_schema_dataset.find_table_schema("unknown")


def test_multi_schema_table_access_secondary(multi_schema_dataset: dlt.Dataset) -> None:
    items = multi_schema_dataset["items"].fetchall()
    assert len(items) == len(ITEMS_DATA)
    assert items[0][0] == 1
    assert items[0][1] == "Widget"
    assert items[1][0] == 2
    assert items[1][1] == "Gadget"


def test_multi_schema_row_counts(multi_schema_dataset: dlt.Dataset) -> None:
    counts = dict(multi_schema_dataset.row_counts().fetchall())
    expected_counts = {
        "users": 2,
        "products": 2,
        "users__orders": 3,
        "users__orders__items": 4,
        "items": 2,
        "warehouses": 1,
    }
    assert counts == expected_counts


@pytest.fixture(scope="module")
def casefolding_dataset(module_tmp_path: pathlib.Path) -> dlt.Dataset:
    """Dataset on a duckdb that folds identifiers to upper case, like snowflake."""
    pipeline = dlt.pipeline(
        pipeline_name="casefolding",
        pipelines_dir=str(module_tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(
            str(module_tmp_path / "casefolding.db"),
            casefold_identifier=str.upper,
            has_case_sensitive_identifiers=True,
        ),
        dev_mode=True,
    )
    pipeline.run(inventory())
    return pipeline.dataset()


def test_casefolding_row_counts_output_names(casefolding_dataset: dlt.Dataset) -> None:
    """`row_counts` names its output columns in the dlt schema namespace, also when the
    destination folds identifiers."""
    counts = casefolding_dataset.row_counts()
    assert counts.columns == ["table_name", "row_count"]
    rows = counts.arrow().to_pylist()
    assert {row["table_name"]: row["row_count"] for row in rows} == {
        "items": len(ITEMS_DATA),
        "warehouses": len(WAREHOUSES_DATA),
    }


def test_casefolding_literal_projection_output_name(casefolding_dataset: dlt.Dataset) -> None:
    relation = casefolding_dataset("SELECT 'Widget' AS kind, item_id FROM items ORDER BY item_id")
    assert relation.arrow().schema.names == ["kind", "item_id"]


def test_multi_schema_cross_schema_sql_query(multi_schema_dataset: dlt.Dataset) -> None:
    result = multi_schema_dataset.query(
        "SELECT u.id, i.item_id FROM users u, items i WHERE u.id = i.item_id"
    ).fetchall()
    assert sorted(result) == [(1, 1), (2, 2)]


def test_multi_schema_load_ids(multi_schema_dataset: dlt.Dataset) -> None:
    # default: returns load ids for the default schema only
    default_ids = multi_schema_dataset.load_ids()
    assert len(default_ids) >= 1
    assert default_ids == sorted(default_ids)
    assert all(isinstance(lid, str) for lid in default_ids)

    # explicit schema_name returns that schema's load ids
    inv_ids = multi_schema_dataset.load_ids(schema_name="inventory")
    assert len(inv_ids) >= 1
    assert all(isinstance(lid, str) for lid in inv_ids)

    # each schema's load ids are disjoint
    assert set(default_ids).isdisjoint(set(inv_ids))


def test_multi_schema_latest_load_id(multi_schema_dataset: dlt.Dataset) -> None:
    # default schema
    latest = multi_schema_dataset.latest_load_id()
    all_ids = multi_schema_dataset.load_ids()
    assert latest == all_ids[-1]

    # explicit schema
    inv_latest = multi_schema_dataset.latest_load_id(schema_name="inventory")
    inv_ids = multi_schema_dataset.load_ids(schema_name="inventory")
    assert inv_latest == inv_ids[-1]


def test_multi_schema_str_shows_all_schema_names(multi_schema_dataset: dlt.Dataset) -> None:
    s = str(multi_schema_dataset)
    assert "crm" in s
    assert "inventory" in s


def test_multi_schema_sqlglot_schema_has_all_tables(multi_schema_dataset: dlt.Dataset) -> None:
    sg_schema = multi_schema_dataset.sqlglot_schema
    assert sg_schema.column_names(sge.Table(this=sge.to_identifier("users")))
    assert sg_schema.column_names(sge.Table(this=sge.to_identifier("items")))


def test_use_single_dataset_false_stays_single_schema(
    module_tmp_path: pathlib.Path,
) -> None:
    pipeline = dlt.pipeline(
        pipeline_name="multi_dataset_mode",
        pipelines_dir=str(module_tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(str(module_tmp_path / "multi_dataset.db")),
        dev_mode=True,
    )
    pipeline.config.use_single_dataset = False
    pipeline.run(crm(0))
    pipeline.run(inventory())
    ds = pipeline.dataset()
    assert len(ds.schemas) == 1
    assert ds.schema.name == "crm"


@pytest.mark.parametrize(
    "schema_arg_fn, expected_names",
    [
        pytest.param(lambda a, b: [a, b], ["crm", "inventory"], id="list-input"),
        pytest.param(lambda a, b: (b, a), ["inventory", "crm"], id="tuple-input-reversed"),
        pytest.param(lambda a, b: [b, a], ["inventory", "crm"], id="caller-ordering"),
        pytest.param(lambda a, b: [a], ["crm"], id="single-in-list"),
        pytest.param(lambda a, b: [b.name, a.name], ["inventory", "crm"], id="names"),
        pytest.param(lambda a, b: [a, b.name], ["crm", "inventory"], id="schema-and-name"),
    ],
)
def test_dataset_with_schema_sequence(
    multi_schema_pipeline: dlt.Pipeline,
    schema_arg_fn: Any,
    expected_names: list[str],
) -> None:
    schema_a = multi_schema_pipeline.schemas["crm"]
    schema_b = multi_schema_pipeline.schemas["inventory"]
    schema_arg = schema_arg_fn(schema_a, schema_b)

    ds = dlt.dataset(
        destination=multi_schema_pipeline._destination,
        dataset_name=multi_schema_pipeline.dataset_name,
        schema=schema_arg,
    )
    assert [s.name for s in ds.schemas] == expected_names
    assert ds.schema.name == expected_names[0]
    # a name reads the schema stored in the destination
    for schema in ds.schemas:
        assert set(schema.tables) == set(multi_schema_pipeline.schemas[schema.name].tables)


def test_dataset_loads_schema_names_over_one_connection(
    multi_schema_pipeline: dlt.Pipeline,
) -> None:
    dataset_module = sys.modules["dlt.dataset.dataset"]
    get_destination_clients = dataset_module.get_destination_clients
    client_schema_names: List[str] = []

    def _get_destination_clients(*args: Any, **kwargs: Any) -> Any:
        client_schema_names.append(kwargs["schema"].name)
        return get_destination_clients(*args, **kwargs)

    with patch.object(dataset_module, "get_destination_clients", _get_destination_clients):
        ds = dlt.dataset(
            destination=multi_schema_pipeline._destination,
            dataset_name=multi_schema_pipeline.dataset_name,
            schema=["crm", "inventory"],
        )
        assert [s.name for s in ds.schemas] == ["crm", "inventory"]
    assert client_schema_names == ["crm"]


def test_dataset_with_unknown_schema_name_in_sequence(
    multi_schema_pipeline: dlt.Pipeline,
) -> None:
    ds = dlt.dataset(
        destination=multi_schema_pipeline._destination,
        dataset_name=multi_schema_pipeline.dataset_name,
        schema=["unknown", "crm"],
    )
    # a name that is not stored becomes an empty schema
    assert [s.name for s in ds.schemas] == ["unknown", "crm"]
    assert ds.schema.name == "unknown"
    assert not ds.schema.data_tables()


@pytest.mark.parametrize(
    "schema_names,kwargs,expected_datasets",
    [
        pytest.param(["sales", "crm"], {}, {"main": ["sales", "crm"]}, id="single-dataset"),
        pytest.param(
            ["sales", "crm", "hr"],
            {"_use_single_dataset": False},
            {"main": ["sales"], "main_crm": ["crm"], "main_hr": ["hr"]},
            id="dataset-per-schema",
        ),
        pytest.param(
            ["sales", "crm", "hr", "web"],
            {"_schema_dataset_names": {"crm": "Shared", "hr": "Shared", "never_loaded": "other"}},
            {"main": ["sales", "web"], "Shared": ["crm", "hr"]},
            id="mapped",
        ),
        pytest.param(
            ["sales", "crm"],
            {"_use_single_dataset": False, "_schema_dataset_names": {}},
            {"main": ["sales", "crm"]},
            id="empty-mapping",
        ),
        pytest.param(
            ["crm", "sales", "hr"],
            {
                "_use_single_dataset": False,
                "_pipeline_name": "pipe",
                "_default_schema_name": "sales",
            },
            {"main_crm": ["crm"], "main": ["sales"], "main_hr": ["hr"]},
            id="default-schema-of-pipeline",
        ),
    ],
)
@pytest.mark.parametrize("as_names", [False, True], ids=["instances", "names"])
def test_dataset_finds_datasets_of_schemas(
    schema_names: List[str],
    kwargs: Dict[str, Any],
    expected_datasets: Dict[str, List[str]],
    as_names: bool,
) -> None:
    """The arguments tell which dataset stores each schema, nothing is read from the destination"""
    schemas = [name if as_names else Schema(name) for name in schema_names]
    with patch.object(sys.modules["dlt.dataset.dataset"], "get_destination_clients") as mock:
        ds = dlt.dataset("duckdb", "main", schemas, **kwargs)
        datasets = {
            d.dataset_name: [s if isinstance(s, str) else s.name for s in d._own_schemas]
            for d in [ds, *ds._pending_foreign_datasets]
        }
        # the first dataset is the one that stores the first schema
        assert list(datasets.items()) == list(expected_datasets.items())
        mock.assert_not_called()


def test_dataset_with_empty_schema_sequence(
    multi_schema_pipeline: dlt.Pipeline,
) -> None:
    ds = dlt.dataset(
        destination=multi_schema_pipeline._destination,
        dataset_name=multi_schema_pipeline.dataset_name,
        schema=[],
    )
    with pytest.raises(ValueError, match="must not be empty"):
        ds.schema


@pytest.mark.parametrize(
    "schema_fn, expected_names",
    [
        pytest.param(lambda a, b: [a, b], ["crm", "inventory"], id="sequence"),
        pytest.param(lambda a, b: a, ["crm"], id="schema-object"),
        pytest.param(lambda a, b: "crm", ["crm"], id="str-name"),
        pytest.param(lambda a, b: None, ["crm", "inventory"], id="none-default"),
    ],
)
def test_pipeline_dataset_with_explicit_schema(
    multi_schema_pipeline: dlt.Pipeline,
    schema_fn: Any,
    expected_names: list[str],
) -> None:
    schema_a = multi_schema_pipeline.schemas["crm"]
    schema_b = multi_schema_pipeline.schemas["inventory"]
    schema_arg = schema_fn(schema_a, schema_b)

    ds = multi_schema_pipeline.dataset(schema=schema_arg)
    assert [s.name for s in ds.schemas] == expected_names
    assert ds.schema.name == expected_names[0]
    assert ds._pipeline_name == multi_schema_pipeline.pipeline_name


def test_pipeline_dataset_with_empty_schema_sequence(
    multi_schema_pipeline: dlt.Pipeline,
) -> None:
    ds = multi_schema_pipeline.dataset(schema=[])
    with pytest.raises(ValueError, match="must not be empty"):
        ds.schema


@dlt.source
def src_a():
    @dlt.resource(name="shared_users")
    def shared_users_a():
        yield [{"id": 1, "name": "Alice"}]

    return [shared_users_a]


@dlt.source
def src_b():
    @dlt.resource(name="shared_users")
    def shared_users_b():
        yield [{"id": 2, "email": "bob@example.com"}]

    return [shared_users_b]


@pytest.fixture(scope="module")
def overlapping_tables_dataset(module_tmp_path: pathlib.Path) -> dlt.Dataset:
    pipeline = dlt.pipeline(
        pipeline_name="overlapping_tables",
        pipelines_dir=str(module_tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(str(module_tmp_path / "overlapping_tables.db")),
        dev_mode=True,
    )
    pipeline.run(src_a())
    pipeline.run(src_b())
    return pipeline.dataset()


def test_shared_table_merge(overlapping_tables_dataset: dlt.Dataset) -> None:
    ds = overlapping_tables_dataset

    sg_columns = ds.sqlglot_schema.column_names(sge.Table(this=sge.to_identifier("shared_users")))
    assert sorted(sg_columns) == sorted(["id", "name", "_dlt_load_id", "_dlt_id", "email"])

    rel_columns = ds["shared_users"].columns
    assert sorted(rel_columns) == sorted(["id", "name", "_dlt_load_id", "_dlt_id", "email"])

    rows = ds.query("SELECT id, name, email FROM shared_users ORDER BY id").fetchall()
    assert rows == [(1, "Alice", None), (2, None, "bob@example.com")]


def test_multi_schema_row_counts_by_load_id(
    multi_schema_pipeline: dlt.Pipeline,
    multi_schema_dataset: dlt.Dataset,
) -> None:
    """Rows of nested tables are counted by the load id of their root rows."""
    ds = multi_schema_dataset
    crm_load_id = ds.load_ids()[0]
    inventory_load_id = ds.load_ids(schema_name="inventory")[0]
    expected_crm_counts = {
        "users": 2,
        "products": 2,
        "users__orders": 3,
        "users__orders__items": 4,
        "items": 0,
        "warehouses": 0,
    }

    crm_counts = dict(ds.row_counts(load_id=crm_load_id).fetchall())
    assert crm_counts == expected_crm_counts
    inventory_counts = dict(ds.row_counts(load_id=inventory_load_id).fetchall())
    assert inventory_counts == {
        "users": 0,
        "products": 0,
        "users__orders": 0,
        "users__orders__items": 0,
        "items": 2,
        "warehouses": 1,
    }

    # nested tables of a schema that is not the default one
    reversed_ds = dlt.dataset(
        destination=multi_schema_pipeline._destination,
        dataset_name=multi_schema_pipeline.dataset_name,
        schema=[multi_schema_pipeline.schemas["inventory"], multi_schema_pipeline.schemas["crm"]],
    )
    assert dict(reversed_ds.row_counts(load_id=crm_load_id).fetchall()) == expected_crm_counts
    assert len(reversed_ds.table("users__orders", load_ids=[crm_load_id]).fetchall()) == 3


def test_unify_schemas_across_naming_conventions(
    module_tmp_path: pathlib.Path,
) -> None:
    pipeline = dlt.pipeline(
        pipeline_name="multi_naming",
        pipelines_dir=str(module_tmp_path / "pipelines_dir"),
        destination=dlt.destinations.duckdb(
            str(module_tmp_path / "multi_naming.db"),
            enable_dataset_name_normalization=False,
        ),
        dataset_name="multi_naming_ds",
    )
    # default snake_case schema
    pipeline.run([{"id": 1, "name": "alice"}, {"id": 2, "name": "bob"}], table_name="users")

    upper_schema = dlt.Schema("events")
    upper_schema._configure_normalizers(
        {"names": "tests.common.cases.normalizers.sql_upper", "json": None}
    )
    pipeline.run(
        [{"id": 7, "value": "hello"}],
        table_name="events📊",
        schema=upper_schema,
    )
    assert "users" in pipeline.schemas["multi_naming"].data_table_names()
    assert "EVENTS📊" in pipeline.schemas["events"].data_table_names()

    dataset = pipeline.dataset()
    users = sorted(row[:2] for row in dataset.users.fetchall())
    assert users == [(1, "alice"), (2, "bob")]
    events = [row[:2] for row in dataset["EVENTS📊"].fetchall()]
    assert events == [(7, "hello")]


@pytest.fixture
def mock_dataset() -> dlt.Dataset:
    s = Schema("my_schema")
    t = new_table(
        "my_table",
        columns=[
            {"name": "col1", "data_type": "text"},
            {"name": "col2", "data_type": "text"},
        ],
    )
    s.update_table(t)
    return dlt.dataset(
        dlt.destinations.duckdb(destination_name="duck_db"),
        "pipeline_dataset",
        schema=s,
    )


def test_dataset_autocompletion(mock_dataset: dlt.Dataset) -> None:
    expected_suggestions = ["my_table", LOADS_TABLE_NAME, VERSION_TABLE_NAME]
    suggestions = mock_dataset._ipython_key_completions_()
    assert set(expected_suggestions) == set(suggestions)


def test_relation_autocompletion(mock_dataset: dlt.Dataset) -> None:
    expected_suggestions = ["col1", "col2"]
    suggestions = mock_dataset["my_table"]._ipython_key_completions_()
    assert set(expected_suggestions) == set(suggestions)


def test_query_builder(mock_dataset: dlt.Dataset) -> None:
    relation = mock_dataset.my_table

    # default query for a table
    assert (
        relation.to_sql().strip()
        == 'SELECT "my_table"."col1" AS "col1", "my_table"."col2" AS "col2" FROM'
        ' "pipeline_dataset"."my_table" AS "my_table"'
    )

    # head query
    assert (
        relation.head().to_sql().strip()
        == 'SELECT "my_table"."col1" AS "col1", "my_table"."col2" AS "col2" FROM'
        ' "pipeline_dataset"."my_table" AS "my_table" LIMIT 5'
    )

    # limit query
    assert (
        relation.limit(24).to_sql().strip()
        == 'SELECT "my_table"."col1" AS "col1", "my_table"."col2" AS "col2" FROM'
        ' "pipeline_dataset"."my_table" AS "my_table" LIMIT 24'
    )

    # select columns
    assert (
        relation.select("col1").to_sql().strip()
        == 'SELECT "my_table"."col1" AS "col1" FROM "pipeline_dataset"."my_table" AS "my_table"'
    )
    # also indexer notation
    assert (
        relation[["col2"]].to_sql().strip()
        == 'SELECT "my_table"."col2" AS "col2" FROM "pipeline_dataset"."my_table" AS "my_table"'
    )

    # limit and select chained
    assert (
        relation.select("col1").limit(24).to_sql().strip()
        == 'SELECT "my_table"."col1" AS "col1" FROM "pipeline_dataset"."my_table" AS "my_table"'
        " LIMIT 24"
    )


def test_select_projection_shapes(mock_dataset: dlt.Dataset) -> None:
    relation = mock_dataset.my_table

    # pure column projections are replaced in place; ORDER BY column may be unprojected
    selected = relation.order_by("col1", "desc").limit(3).select("col2")
    expr = selected.sqlglot_expression
    assert expr.find(sge.Subquery) is None
    assert [sel.output_name for sel in expr.selects] == ["col2"]
    assert expr.args.get("order") is not None
    assert expr.args.get("limit") is not None

    # aggregate applies at the same level
    agg = relation.select("col1").max()
    assert isinstance(agg.sqlglot_expression.selects[0], sge.Max)
    assert agg.sqlglot_expression.find(sge.Subquery) is None

    # a defining projection wraps as a derived table; ORDER BY and LIMIT hoist onto the wrap
    defining = mock_dataset("SELECT col1 AS c FROM my_table ORDER BY c LIMIT 3").select("c")
    expr = defining.sqlglot_expression
    derived = expr.find(sge.Subquery)
    assert derived is not None
    assert derived.this.args.get("order") is None
    assert derived.this.args.get("limit") is None
    assert expr.args.get("order") is not None
    assert expr.args.get("limit") is not None

    # select over the wrap replaces its projection in place, no second wrap
    chained = defining.select("c")
    assert chained.sqlglot_expression.find(sge.Subquery).this.find(sge.Subquery) is None

    # a sort key dropped by the projection keeps ORDER BY and LIMIT inside the wrap
    kept = mock_dataset("SELECT col1 AS c FROM my_table ORDER BY col2 LIMIT 3").select("c")
    derived = kept.sqlglot_expression.find(sge.Subquery)
    assert derived.this.args.get("order") is not None
    assert derived.this.args.get("limit") is not None
    assert kept.sqlglot_expression.args.get("order") is None
    assert kept.sqlglot_expression.args.get("limit") is None


def test_order_by_output_alias_binding(mock_dataset: dlt.Dataset) -> None:
    """ORDER BY an output alias binds to its source, except under DISTINCT/GROUP BY."""
    # plain select: bind resolves the alias to its source column (tsql/snowflake need this)
    plain = mock_dataset("SELECT col1 FROM my_table ORDER BY col1").to_sql()
    assert 'ORDER BY "my_table"."col1"' in plain

    # DISTINCT: sort key must stay the output column (databricks rejects a source column here)
    distinct = mock_dataset("SELECT DISTINCT col1 FROM my_table ORDER BY col1").to_sql()
    assert 'ORDER BY "col1"' in distinct
    assert "my_table" not in distinct.split("ORDER BY")[1]

    grouped = mock_dataset("SELECT col1 FROM my_table GROUP BY col1 ORDER BY col1").to_sql()
    assert "my_table" not in grouped.split("ORDER BY")[1]


def test_copy_and_chaining() -> None:
    dataset = dlt.dataset(
        dlt.destinations.duckdb(destination_name="duck_db"),
        "pipeline_dataset",
    )

    dataset.schema.tables["items"] = new_table(
        "items",
        columns=[{"data_type": "text", "name": "one"}, {"data_type": "json", "name": "two"}],
    )

    # create relation and set some stuff on it
    relation = dataset.items
    relation = relation.limit(34)
    relation = relation[["one", "two"]]

    relation2 = relation.__copy__()
    assert relation != relation2
    assert relation.sqlglot_expression == relation2.sqlglot_expression

    # test copy while chaining limit
    relation3 = relation2.limit(22)
    assert relation2 != relation3
    assert relation2.sqlglot_expression != relation3.sqlglot_expression

    # test last setting prevails chaining
    limit_expr = relation.limit(23).limit(67).limit(11).sqlglot_expression.args["limit"]
    literal_expr = limit_expr.args["expression"]
    assert int(literal_expr.this) == 11


def test_computed_schema_columns() -> None:
    dataset = dlt.dataset(
        dlt.destinations.duckdb(destination_name="duck_db"),
        "pipeline_dataset",
    )

    # missing attribute should raise Attribute error
    with pytest.raises(AttributeError):
        dataset.items

    # missing key should raise KeyError
    with pytest.raises(KeyError):
        dataset["items"]

    with pytest.raises(ValueError):
        dataset.table("items")

    dataset.schema.tables["items"] = new_table(
        "items",
        columns=[{"data_type": "text", "name": "one"}, {"data_type": "json", "name": "two"}],
    )

    # now add columns
    relation = dataset.items

    # computed columns are same as above
    assert relation.columns_schema == {
        "one": {"data_type": "text", "name": "one"},
        "two": {"data_type": "json", "name": "two"},
    }

    # when selecting only one column, computing schema columns will only show that one
    assert relation.select("one").columns_schema == {"one": {"data_type": "text", "name": "one"}}
    assert relation["one"].columns_schema == {"one": {"data_type": "text", "name": "one"}}
    assert relation[["one"]].columns_schema == {"one": {"data_type": "text", "name": "one"}}

    # selecting unknown column fails
    with pytest.raises(KeyError):
        relation[["unknown_columns"]]
    with pytest.raises(KeyError):
        relation["unknown_columns"]


def test_changing_relation_with_query() -> None:
    s = Schema("my_schema")
    t = new_table(
        "something",
        columns=[
            {"name": "this", "data_type": "text"},
            {"name": "that", "data_type": "text"},
        ],
    )

    s.update_table(t)
    dataset = dlt.dataset(
        dlt.destinations.duckdb(destination_name="duck_db"),
        "pipeline_dataset",
        schema=s,
    )

    relation = dataset("SELECT * FROM something")
    query = relation.to_sql()
    assert (
        'SELECT "something"."this" AS "this", "something"."that" AS "that" FROM'
        ' "pipeline_dataset"."something" AS "something"'
        == query
    )

    query = dataset("SELECT this, that FROM something").limit(5).to_sql()
    assert (
        'SELECT "something"."this" AS "this", "something"."that" AS "that" FROM'
        ' "pipeline_dataset"."something" AS "something" LIMIT 5'
        == query
    )

    query = relation.select("this").to_sql()
    assert (
        'SELECT "something"."this" AS "this" FROM "pipeline_dataset"."something" AS "something"'
        == query
    )

    with pytest.raises(LineageFailedException):
        relation.select("hello", "hillo").to_sql()


@pytest.mark.skipif(
    sys.version_info < (3, 10),
    reason=f"Skipping tests for Python `{sys.version_info}`. Ibis only supports Python >= 3.10.",
)
def test_ibis_backend_gets_own_client(
    dataset: dlt.Dataset, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ibis backend owns the client, so each call must get a new client."""
    shared_client = dataset.destination_client

    created: list[Any] = []
    original_create = dlt.Dataset._create_destination_client

    def _counting_create(self: Any) -> Any:
        client = original_create(self)
        created.append(client)
        return client

    monkeypatch.setattr(dlt.Dataset, "_create_destination_client", _counting_create)

    dataset.ibis()
    backend = dataset.ibis()

    # each backend built its own client, and none of them is the shared client of the dataset
    assert len(created) == 2
    assert all(client is not shared_client for client in created)
    assert "purchases" in backend.list_tables(database=dataset.dataset_name)
    # the dataset keeps its own client usable
    assert len(dataset.table("purchases").df()) == 3
