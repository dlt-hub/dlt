from copy import deepcopy
from pathlib import Path
from typing import Any, Iterator, List, Dict

import pytest

import dlt
from dlt.common.schema.typing import LOADS_TABLE_NAME, PIPELINE_STATE_TABLE_NAME, VERSION_TABLE_NAME
from dlt.common.versioned_state import decompress_state
from dlt.pipeline.drop import prepare_drop_resources
from dlt.pipeline.helpers import add_import_tables, pipeline_drop, prepare_refresh_source

from tests.pipeline.utils import airtable_emojis, assert_load_info


@pytest.mark.parametrize("seen_data", [True, False], ids=["seen_data", "no_data"])
def test_drop_helper_utils(seen_data: bool) -> None:
    pipeline = dlt.pipeline("test_drop_helpers_no_table_drop", destination="duckdb")
    # extract first which should produce tables that didn't seen data
    source = airtable_emojis().with_resources(
        "📆 Schedule", "🦚Peacock", "🦚WidePeacock", "💰Budget"
    )
    if seen_data:
        pipeline.run(source)
    else:
        pipeline.extract(source)

    # drop nothing
    drop_info = prepare_drop_resources(pipeline.default_schema.clone(), pipeline.state)
    assert drop_info.modified_tables == []
    assert drop_info.info["tables"] == []

    # drop all resources
    drop_info = prepare_drop_resources(
        pipeline.default_schema.clone(), pipeline.state, drop_all=True
    )
    tables_with_data = (
        {"_schedule", "_peacock", "_wide_peacock", "_peacock__peacock", "_wide_peacock__peacock"}
        if seen_data
        else set()
    )
    tables_to_drop = tables_with_data if seen_data else {"_schedule", "_peacock", "_wide_peacock"}
    # tables without data are dropped in the destination too
    assert {t["name"] for t in drop_info.modified_tables} == tables_to_drop
    # no state mods
    assert drop_info.state["sources"]["airtable_emojis"] == {"resources": {}}
    assert set(drop_info.info["tables"]) == tables_to_drop
    assert set(drop_info.info["tables_with_data"]) == tables_with_data
    # all tables got dropped
    assert drop_info.schema.data_tables(include_incomplete=True) == []
    # dlt tables still there
    assert set(drop_info.schema.dlt_table_names()) == {
        VERSION_TABLE_NAME,
        LOADS_TABLE_NAME,
        PIPELINE_STATE_TABLE_NAME,
    }
    # same but with refresh
    source_clone = source.clone()
    source_clone.schema = pipeline.default_schema.clone()
    with pipeline.managed_state() as state:
        emoji_state = deepcopy(state["sources"]["airtable_emojis"])
        package_state = prepare_refresh_source(pipeline, source_clone, refresh="drop_sources")
        # managed state modified
        assert state["sources"]["airtable_emojis"] == {"resources": {}}
        # restore old state for next tests
        state["sources"]["airtable_emojis"] = emoji_state
    assert {t["name"] for t in package_state["dropped_tables"]} == tables_to_drop
    assert source_clone.schema.data_tables(include_incomplete=True) == []

    # drop only selected resources
    # seen_data means full run so we generate child tables in that case
    left_in_schema = (
        {"_peacock", "_wide_peacock", "_peacock__peacock", "_wide_peacock__peacock"}
        if seen_data
        else {"_peacock", "_wide_peacock"}
    )
    drop_info = prepare_drop_resources(
        pipeline.default_schema.clone(), pipeline.state, resources=["📆 Schedule"]
    )
    assert set(t["name"] for t in drop_info.modified_tables) == {"_schedule"}
    # no changes in state
    assert drop_info.state == pipeline.state
    assert set(drop_info.info["tables"]) == {"_schedule"}
    assert set(drop_info.schema.data_table_names(include_incomplete=True)) == left_in_schema
    source_clone = source_clone.with_resources("📆 Schedule")
    source_clone.schema = pipeline.default_schema.clone()
    with pipeline.managed_state() as state:
        package_state = prepare_refresh_source(pipeline, source_clone, refresh="drop_resources")
        # state not modified
        assert state["sources"]["airtable_emojis"] == {"resources": {"🦚Peacock": {"🦚🦚🦚": "🦚"}}}
    assert {t["name"] for t in package_state["dropped_tables"]} == {"_schedule"}
    assert set(source_clone.schema.data_table_names(include_incomplete=True)) == left_in_schema

    # truncate only
    tables_to_truncate = (
        {"_peacock", "_wide_peacock", "_peacock__peacock", "_wide_peacock__peacock"}
        if seen_data
        else set()
    )
    all_in_schema = (
        {"_schedule", "_peacock", "_wide_peacock", "_peacock__peacock", "_wide_peacock__peacock"}
        if seen_data
        else {"_schedule", "_peacock", "_wide_peacock"}
    )
    drop_info = prepare_drop_resources(
        pipeline.default_schema.clone(),
        pipeline.state,
        resources=["🦚Peacock", "🦚WidePeacock"],
        state_only=True,
    )
    assert set(t["name"] for t in drop_info.modified_tables) == tables_to_truncate
    # state is modified
    assert drop_info.state["sources"]["airtable_emojis"] == {"resources": {}}
    assert drop_info.info["tables"] == []
    # no tables with data will be dropped
    assert drop_info.info["tables_with_data"] == []
    assert set(drop_info.schema.data_table_names(include_incomplete=True)) == all_in_schema
    source_clone = source_clone.with_resources("🦚Peacock", "🦚WidePeacock")
    source_clone.schema = pipeline.default_schema.clone()
    with pipeline.managed_state() as state:
        package_state = prepare_refresh_source(pipeline, source_clone, refresh="drop_data")
        # state modified
        assert state["sources"]["airtable_emojis"] == {"resources": {}}
    if seen_data:
        assert {t["name"] for t in package_state["truncated_tables"]} == tables_to_truncate
    else:
        assert package_state == {"refresh": "drop_data"}
    assert set(source_clone.schema.data_table_names(include_incomplete=True)) == all_in_schema


def test_add_import_tables() -> None:
    """Restores the dropped tables from the import schema, parents before nested tables."""
    pipeline = dlt.pipeline("test_add_import_tables", destination="duckdb")
    pipeline.extract(airtable_emojis().with_resources("📆 Schedule", "🦚Peacock"))
    pipeline.normalize()
    import_schema = pipeline.default_schema.clone()
    import_schema.tables["_schedule"]["description"] = "import only"
    import_schema.update_table({"name": "_import_only", "columns": {}})
    schema = pipeline.default_schema.clone()
    drop_info = prepare_drop_resources(schema, pipeline.state, resources=["🦚Peacock"])
    assert set(drop_info.info["tables"]) == {"_peacock", "_peacock__peacock"}

    add_import_tables(schema, import_schema, drop_info.info["tables"])
    table_names = list(schema.tables)
    assert table_names.index("_peacock") < table_names.index("_peacock__peacock")
    assert schema.tables["_peacock__peacock"] == import_schema.tables["_peacock__peacock"]
    # tables that were not dropped are not touched, even when missing from the schema
    assert "description" not in schema.tables["_schedule"]
    assert "_import_only" not in schema.tables


def test_drop_unknown_resource() -> None:
    pipeline = dlt.pipeline("test_drop_unknown_resource", destination="duckdb")
    # extract first which should produce tables that didn't seen data
    source = airtable_emojis().with_resources(
        "📆 Schedule", "🦚Peacock", "🦚WidePeacock", "💰Budget"
    )
    info = pipeline.run(source)
    assert_load_info(info)
    drop = pipeline_drop(pipeline, resources=["💰Budget"])
    assert drop.is_empty

    source.schema = pipeline.default_schema
    package_state = prepare_refresh_source(
        pipeline, source.with_resources("💰Budget"), refresh="drop_resources"
    )
    # refresh mode is recorded even when there is nothing to drop
    assert package_state == {"refresh": "drop_resources"}

    info = pipeline.run(source.with_resources("💰Budget"), refresh="drop_resources")
    # nothing loaded
    assert_load_info(info, 0)


def test_modified_state_in_package() -> None:
    pipeline = dlt.pipeline("test_modified_state_in_package", destination="duckdb")
    # extract first which should produce tables that didn't seen data
    source = airtable_emojis().with_resources(
        "📆 Schedule", "🦚Peacock", "🦚WidePeacock", "💰Budget"
    )
    pipeline.extract(source)
    # run again to change peacock state again
    info = pipeline.extract(source)
    normalize_storage = pipeline._get_normalize_storage()
    package_state = normalize_storage.extracted_packages.get_load_package_state(info.loads_ids[0])
    pipeline_state = decompress_state(package_state["pipeline_state"]["state"])
    assert pipeline_state["sources"]["airtable_emojis"] == {
        "resources": {"🦚Peacock": {"🦚🦚🦚": "🦚🦚"}}
    }

    # remove state
    info = pipeline.extract(airtable_emojis().with_resources("🦚Peacock"), refresh="drop_resources")
    normalize_storage = pipeline._get_normalize_storage()
    package_state = normalize_storage.extracted_packages.get_load_package_state(info.loads_ids[0])
    # the table never got data but is dropped too, the refresh mode is exposed on the package info
    assert [t["name"] for t in package_state["dropped_tables"]] == ["_peacock"]
    assert package_state["refresh"] == "drop_resources"
    assert info.load_packages[0].refresh == "drop_resources"
    assert info.load_packages[0].dropped_tables == ["_peacock"]
    pipeline_state = decompress_state(package_state["pipeline_state"]["state"])
    # the state was reset to the original
    assert pipeline_state["sources"]["airtable_emojis"] == {
        "resources": {"🦚Peacock": {"🦚🦚🦚": "🦚"}}
    }


def test_drop_tables_force_extract_state() -> None:
    # if any tables will be dropped, state must be extracted even if it is not changed
    pipeline = dlt.pipeline("test_drop_tables_force_extract_state", destination="duckdb")
    source = airtable_emojis().with_resources(
        "📆 Schedule", "🦚Peacock", "🦚WidePeacock", "💰Budget"
    )
    info = pipeline.run(source)
    assert_load_info(info)
    # dropping schedule should not change the state
    info = pipeline.run(airtable_emojis().with_resources("📆 Schedule"), refresh="drop_resources")
    assert_load_info(info)
    storage = pipeline._get_load_storage()
    package_state = storage.get_load_package_state(info.loads_ids[0])
    assert package_state["dropped_tables"][0]["name"] == "_schedule"
    assert "pipeline_state" in package_state

    # here we drop and set state to original, so without forcing state extract state would not be present
    info = pipeline.run(airtable_emojis().with_resources("🦚Peacock"), refresh="drop_resources")
    assert_load_info(info)
    storage = pipeline._get_load_storage()
    package_state = storage.get_load_package_state(info.loads_ids[0])
    # child table also dropped
    assert len(package_state["dropped_tables"]) == 2
    assert "pipeline_state" in package_state


def test_pipeline_drop_preserves_newer_destination_state(tmp_path: Path) -> None:
    """Dropping a resource from a stale local working dir must sync destination state and schema
    first so non-dropped incremental resources keep their newer destination cursors and schema."""
    db_path = str(tmp_path / "dest.duckdb")
    max_id = 2
    include_extra_col = False

    @dlt.source(name="sync_drop_source")
    def src() -> List[Any]:
        @dlt.resource(write_disposition="append")
        def res_a(
            id: dlt.sources.incremental[int] = dlt.sources.incremental("id", initial_value=0),
        ) -> Iterator[Dict[str, Any]]:
            for i in range(1, max_id + 1):
                yield {"id": i}

        @dlt.resource(write_disposition="append")
        def res_b(
            id: dlt.sources.incremental[int] = dlt.sources.incremental("id", initial_value=0),
        ) -> Iterator[Dict[str, Any]]:
            for i in range(1, max_id + 1):
                row: Dict[str, Any] = {"id": i}
                if include_extra_col and i > 2:
                    row["extra"] = f"v{i}"
                yield row

        return [res_a(), res_b()]

    def make_pipeline(dir_name: str) -> dlt.Pipeline:
        return dlt.pipeline(
            pipeline_name="test_drop_sync_dest_state",
            destination=dlt.destinations.duckdb(db_path),
            dataset_name="sync_drop_ds",
            pipelines_dir=str(tmp_path / dir_name),
        )

    # 1. Local working dir loads initial rows 1..2
    info = make_pipeline("local").run(src())
    assert_load_info(info)

    # 2. Another runner advances destination state to 5 and evolves res_b schema
    max_id = 5
    include_extra_col = True
    info = make_pipeline("prod").run(src())
    assert_load_info(info)

    # 3. Stale local working dir drops res_a (using a single-use generator to verify reuse)
    local_pipeline = make_pipeline("local")
    drop = pipeline_drop(local_pipeline, resources=(r for r in ["res_a"]))
    # dry-run preview still works before execution
    assert not drop.is_empty
    assert drop.info["tables"] == ["res_a"]
    assert drop.info["resource_states"] == ["res_a"]

    drop()

    # res_a is dropped from schema and state; res_b preserves newer destination cursor and column
    assert "res_a" not in local_pipeline.default_schema.tables
    assert "extra" in local_pipeline.default_schema.tables["res_b"]["columns"]
    resources_state = local_pipeline.state["sources"]["sync_drop_source"]["resources"]
    assert "res_a" not in resources_state
    assert resources_state["res_b"]["incremental"]["id"]["last_value"] == 5

    # 4. A fresh ephemeral runner restores state from destination and runs with max_id=6
    max_id = 6
    fresh_pipeline = make_pipeline("fresh")
    info = fresh_pipeline.run(src())
    assert_load_info(info)

    with fresh_pipeline.sql_client() as client:
        a_rows = sorted(r[0] for r in client.execute_sql("SELECT id FROM res_a"))
        b_rows = sorted(r[0] for r in client.execute_sql("SELECT id FROM res_b"))

    # res_a reloaded all rows from initial_value; res_b did not reload old rows 3..5
    assert a_rows == [1, 2, 3, 4, 5, 6]
    assert b_rows == [1, 2, 3, 4, 5, 6]


def test_pipeline_drop_updates_state_version_for_persistent_runner(tmp_path: Path) -> None:
    """After a stale local working dir drops a resource, a persistent runner whose state version
    is ahead of the stale dir must see the bumped state version and reload the dropped resource
    from initial_value instead of skipping previously loaded rows."""
    db_path = str(tmp_path / "dest.duckdb")
    max_id = 2

    @dlt.source(name="sync_drop_persistent")
    def src() -> List[Any]:
        @dlt.resource(write_disposition="append")
        def res_a(
            id: dlt.sources.incremental[int] = dlt.sources.incremental("id", initial_value=0),
        ) -> Iterator[Dict[str, Any]]:
            for i in range(1, max_id + 1):
                yield {"id": i}

        @dlt.resource(write_disposition="append")
        def res_b(
            id: dlt.sources.incremental[int] = dlt.sources.incremental("id", initial_value=0),
        ) -> Iterator[Dict[str, Any]]:
            for i in range(1, max_id + 1):
                yield {"id": i}

        return [res_a(), res_b()]

    def make_pipeline(dir_name: str) -> dlt.Pipeline:
        return dlt.pipeline(
            pipeline_name="test_drop_sync_persistent",
            destination=dlt.destinations.duckdb(db_path),
            dataset_name="sync_drop_persistent_ds",
            pipelines_dir=str(tmp_path / dir_name),
        )

    make_pipeline("local").run(src())

    # Run prod twice so its state version is strictly ahead of a stale drop: without syncing
    # first, local bumps v1 -> v2 while prod is at v3, so prod rejects the dropped state and
    # only loads row 6 into res_a (losing rows 1..5).
    max_id = 4
    make_pipeline("prod").run(src())
    max_id = 5
    make_pipeline("prod").run(src())

    # Stale local dir drops res_a
    pipeline_drop(make_pipeline("local"), resources=["res_a"])()

    # Persistent prod runner runs next with max_id=6
    max_id = 6
    prod_pipeline = make_pipeline("prod")
    info = prod_pipeline.run(src())
    assert_load_info(info)

    with prod_pipeline.sql_client() as client:
        a_rows = sorted(r[0] for r in client.execute_sql("SELECT id FROM res_a"))
        b_rows = sorted(r[0] for r in client.execute_sql("SELECT id FROM res_b"))

    assert a_rows == [1, 2, 3, 4, 5, 6]
    assert b_rows == [1, 2, 3, 4, 5, 6]
