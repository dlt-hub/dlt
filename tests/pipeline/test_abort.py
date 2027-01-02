import os
import pathlib
import shutil
from typing import Any, ContextManager, Dict, List, Optional, Set, Tuple
from unittest.mock import patch
import pytest

import dlt
from dlt.common import json
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.common.schema import Schema
from dlt.common.storages import LiveSchemaStorage, LoadStorage, PackageStorage
from dlt.common.storages.exceptions import LoadPackageNotFound
from dlt.common.utils import uniq_id

from dlt.destinations.impl.duckdb.sql_client import DuckDbSqlClient
from dlt.extract import DltSource
from dlt.load import Load
from dlt.load.exceptions import LoadClientJobFailed, LoadClientJobTerminalRetry
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.pipeline import Pipeline

from tests.utils import capture_dlt_logger, get_test_storage_root
from tests.pipeline.utils import (
    assert_load_info,
    assert_loaded_ids,
    create_incremental_source,
    get_cursors,
)


def _get_package_tables(p: Pipeline, load_id: str) -> Set[str]:
    jobs = p.get_load_package_info(load_id).jobs["new_jobs"]
    return {job.job_file_info.table_name for job in jobs}


def _load_until_schema(p: Pipeline, schema_name: str) -> None:
    """Loads pending packages and fails the one that loads `schema_name`"""
    table_name = schema_name.replace("schema", "table")
    original_execute_sql = DuckDbSqlClient.execute_sql

    def mock_execute_sql(self, sql, *args, **kwargs):
        # quoted, `table_c` is also in `table_catalog`
        if f'"{table_name}"' in sql.lower():
            raise DestinationTerminalException("Mocked SQL failure for " + table_name)
        return original_execute_sql(self, sql, *args, **kwargs)

    with patch.object(DuckDbSqlClient, "execute_sql", mock_execute_sql):
        with pytest.raises(PipelineStepFailed):
            p.load()


def _load_and_abort_schema(p: Pipeline, schema_name: str) -> None:
    """Loads pending packages, fails the one that loads `schema_name` and aborts it"""
    _load_until_schema(p, schema_name)
    p.abort_packages()
    assert not p.has_pending_data


def _crash_abort_at(interrupt_at: str) -> ContextManager[Any]:
    """Patch that interrupts an abort at `interrupt_at`."""
    original_complete = LoadStorage.complete_load_package
    original_delete = PackageStorage.delete_package
    original_restore = Pipeline._restore_from_snapshot

    def complete_then_crash(self: LoadStorage, load_id: str, aborted: bool) -> None:
        original_complete(self, load_id, aborted)
        raise RuntimeError("crash after archive")

    def restore_then_crash(self: Pipeline, *args: Any) -> None:
        original_restore(self, *args)
        raise RuntimeError("crash after restore")

    def delete_then_crash(self: PackageStorage, load_id: str) -> None:
        original_delete(self, load_id)
        raise RuntimeError("crash after delete")

    def delete_partially(self: PackageStorage, load_id: str) -> None:
        package_path = pathlib.Path(self.storage.make_full_path(load_id))
        for schemas_path in package_path.glob(".restore*/schemas"):
            shutil.rmtree(schemas_path)
        raise RuntimeError("crash in delete")

    crash = RuntimeError("crash")
    crashes: Dict[str, ContextManager[Any]] = {
        "cleanup": patch("dlt.load.load.prepare_abort_packages", side_effect=crash),
        "restore": patch.object(Pipeline, "_restore_from_snapshot", side_effect=crash),
        # the state is not yet written at this point
        "restore_schemas": patch.object(LiveSchemaStorage, "save_schema", side_effect=crash),
        "after_restore": patch.object(Pipeline, "_restore_from_snapshot", restore_then_crash),
        "delete": patch.object(PackageStorage, "delete_package", delete_partially),
        "after_delete": patch.object(PackageStorage, "delete_package", delete_then_crash),
        "archive": patch.object(Load, "complete_package", side_effect=crash),
        "after_archive": patch.object(LoadStorage, "complete_load_package", complete_then_crash),
    }
    return crashes[interrupt_at]


def test_abort_package() -> None:
    """Test manual abort of a pending package."""
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "false"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["DESTINATION__DUMMY__FAIL_TABLE_NAMES"] = '["numbers"]'
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    s = DltSource(
        Schema("source"),
        "module",
        [
            dlt.resource([1, 2, 3], table_name="numbers", name="numbers"),
            dlt.resource(["a", "b", "c"], table_name="letters", name="letters"),
        ],
    )

    # first run fails with terminal error, package stays pending
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(s)
    assert isinstance(py_ex.value.__context__, LoadClientJobTerminalRetry)
    assert isinstance(py_ex.value.__context__, DestinationTerminalException)

    # package is still pending (normalized state)
    load_id = py_ex.value.step_info.loads_ids[0]
    package_info = p.get_load_package_info(load_id)
    assert package_info.state == "normalized"

    # the first run completed the letters job — its metrics should be persisted
    first_run_metrics: Dict[str, Any] = py_ex.value.step_info.metrics[load_id][0]["job_metrics"]  # type: ignore[typeddict-item]
    completed_job_ids = [jid for jid, m in first_run_metrics.items() if m.state == "completed"]
    assert len(completed_job_ids) > 0, "letters job should have completed before abort"

    # manually abort the package
    p.abort_packages()
    load_info = p.last_trace.last_load_info

    # package is now aborted
    assert load_info is not None
    assert load_info.load_packages[0].load_id == load_id
    assert load_info.load_packages[0].state == "aborted"

    # abort load_info preserves job metrics from the pre-abort run
    abort_metrics = load_info.metrics[load_id][0]["job_metrics"]
    for jid in completed_job_ids:
        assert jid in abort_metrics, f"metrics for completed job {jid} lost during abort"

    # dataset_name is present (None for dummy destination)
    assert "dataset_name" in load_info.metrics[load_id][0]
    # timestamps are stamped by the step info machinery, not by the abort path
    assert load_info.metrics[load_id][0]["started_at"] is not None
    assert load_info.metrics[load_id][0]["finished_at"] is not None

    # next run does nothing (no pending packages)
    load_info = p.run()
    assert load_info is None


def test_abort_package_wipes_other_packages() -> None:
    """Test that aborting a package also deletes other pending packages and re-syncs state."""
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "false"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["DESTINATION__DUMMY__FAIL_TABLE_NAMES"] = '["numbers"]'
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    s1 = DltSource(
        Schema("source"),
        "module",
        [
            dlt.resource([1, 2, 3], table_name="numbers", name="numbers"),
            dlt.resource(["a", "b", "c"], table_name="letters", name="letters"),
        ],
    )

    # first run fails with terminal error, package stays pending
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(s1)
    assert isinstance(py_ex.value.__context__, LoadClientJobTerminalRetry)
    failed_load_id = py_ex.value.step_info.loads_ids[0]

    # extract and normalize another package (this one will also be pending)
    s2 = DltSource(
        Schema("source"),
        "module",
        [dlt.resource(["x", "y", "z"], table_name="letters2", name="letters2")],
    )
    p.extract(s2)
    p.normalize()

    # ensure we have 2 normalized packages
    normalized_packages = p.list_normalized_load_packages()
    assert len(normalized_packages) == 2
    assert failed_load_id in normalized_packages

    second_load_id = [lid for lid in normalized_packages if lid != failed_load_id][0]

    # check the abort plan on a dry run
    dry_run = p.abort_packages(dry_run=True)
    assert dry_run is not None
    package_to_abort = dry_run["package_to_abort"]
    assert package_to_abort is not None and package_to_abort["load_id"] == failed_load_id
    assert second_load_id in dry_run["packages_to_delete"]

    p.abort_packages()
    load_info = p.last_trace.last_load_info

    # package is now aborted
    assert load_info is not None
    assert load_info.load_packages[0].load_id == failed_load_id
    assert load_info.load_packages[0].state == "aborted"

    # second package should have been deleted (no longer exists in normalized)
    normalized_packages_after = p.list_normalized_load_packages()
    assert len(normalized_packages_after) == 0
    assert second_load_id not in normalized_packages_after

    # next run should work normally
    os.environ.pop("DESTINATION__DUMMY__FAIL_TABLE_NAMES", None)
    os.environ["COMPLETED_PROB"] = "1.0"
    load_info = p.run([4, 5, 6], table_name="new_numbers")
    assert load_info is not None
    assert load_info.has_failed_jobs is False


@pytest.mark.parametrize("has_snapshot", [True, False], ids=["from_snapshot", "legacy_fallback"])
def test_abort_package_restores_state(has_snapshot: bool, caplog: Any) -> None:
    """Abort restores local state from the package snapshot without destination access;
    legacy packages without a snapshot abort without restoring the state and warn."""
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "false"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def letters(data):
        yield data

    load_info = p.run(
        [
            numbers([{"id": 1}, {"id": 2}, {"id": 3}]),
            letters([{"id": 4, "val": "a"}, {"id": 5, "val": "b"}, {"id": 6, "val": "c"}]),
        ]
    )
    assert_load_info(load_info)
    assert (
        p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]["id"]["last_value"]
        == 3
    )
    assert (
        p.state["sources"][pipeline_name]["resources"]["letters"]["incremental"]["id"]["last_value"]
        == 6
    )

    baseline_version = p.state["_state_version"]
    baseline_hash = p.state["_version_hash"]

    original_execute_sql = DuckDbSqlClient.execute_sql

    def mock_execute_sql(self, sql, *args, **kwargs):
        if "letters" in sql.lower():
            raise DestinationTerminalException("Mocked SQL failure for letters")
        return original_execute_sql(self, sql, *args, **kwargs)

    with patch.object(DuckDbSqlClient, "execute_sql", mock_execute_sql):
        with pytest.raises(PipelineStepFailed) as exc_info:
            p.run(
                [
                    numbers([{"id": 4}, {"id": 5}, {"id": 6}]),
                    letters([{"id": 7, "val": "a"}, {"id": 8, "val": "b"}, {"id": 9, "val": "c"}]),
                ]
            )
    assert exc_info.value.is_package_partially_loaded is True
    assert isinstance(exc_info.value.exception, LoadClientJobTerminalRetry)

    assert (
        p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]["id"]["last_value"]
        == 6
    )
    assert (
        p.state["sources"][pipeline_name]["resources"]["letters"]["incremental"]["id"]["last_value"]
        == 9
    )

    pending_packages = p.list_normalized_load_packages()
    assert len(pending_packages) == 1
    pending_load_id = pending_packages[0]

    if not has_snapshot:
        # legacy package without a snapshot: the abort works but cannot restore the state
        packages = p._get_load_storage().normalized_packages
        packages.storage.delete_folder(
            os.path.join(pending_load_id, PackageStorage.RESTORE_FOLDER), recursively=True
        )

    # the whole abort is local: no single SQL statement may reach the destination
    def offline_execute_sql(self, sql, *args, **kwargs):
        raise DestinationTerminalException("destination is offline")

    with capture_dlt_logger(caplog) as caplog:
        with patch.object(DuckDbSqlClient, "execute_sql", offline_execute_sql):
            p.abort_packages()
    load_info = p.last_trace.last_load_info
    assert load_info is not None
    assert load_info.load_packages[0].load_id == pending_load_id
    assert load_info.load_packages[0].state == "aborted"

    assert len(p.list_normalized_load_packages()) == 0
    assert len(p.list_extracted_load_packages()) == 0
    # the aborted package record survives locally, failed jobs stay visible
    assert pending_load_id in p.list_completed_load_packages()
    failed_jobs = p.list_failed_jobs_in_package(pending_load_id)
    assert len(failed_jobs) == 1
    assert "letters" in failed_jobs[0].job_file_info.table_name

    resources_state = p.state["sources"][pipeline_name]["resources"]
    numbers_cursor = resources_state["numbers"]["incremental"]["id"]["last_value"]
    letters_cursor = resources_state["letters"]["incremental"]["id"]["last_value"]
    if has_snapshot:
        assert p.state["_state_version"] == baseline_version
        assert p.state["_version_hash"] == baseline_hash
        assert (numbers_cursor, letters_cursor) == (3, 6)
    else:
        # the state stays at the failed run's values, only a warning is logged
        assert "no restore snapshot" in caplog.text
        assert p.state["_version_hash"] != baseline_hash
        assert (numbers_cursor, letters_cursor) == (6, 9)


def test_extract_writes_restore_snapshot() -> None:
    """Every package created by extract carries a restore snapshot that survives normalize. It has
    the state and the schema of the package from before that package."""
    pipeline = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination="dummy")
    s1 = DltSource(Schema("schema_one"), "module", [dlt.resource([1, 2], name="ones")])
    s2 = DltSource(Schema("schema_two"), "module", [dlt.resource(["a"], name="letters")])
    pipeline.extract([s1, s2])
    pipeline.extract([s1, s2])

    snapshots = []
    extracted = pipeline._get_normalize_storage().extracted_packages
    for load_id in pipeline.list_extracted_load_packages():
        state_blob, schema_blobs = extracted.load_pipeline_state(load_id)
        snapshots.append((json.loads(state_blob)["default_schema_name"], list(schema_blobs)))
    assert snapshots == [
        (None, []),
        ("schema_one", []),
        ("schema_one", ["schema_one"]),
        ("schema_one", ["schema_two"]),
    ]

    pipeline.normalize()
    normalized = pipeline._get_load_storage().normalized_packages
    normalized_ids = pipeline.list_normalized_load_packages()
    assert len(normalized_ids) == 4
    for load_id in normalized_ids:
        assert normalized.can_restore_pipeline_state(load_id)


def test_abort_pending_packages_queue() -> None:
    """With several pending packages only the oldest (being loaded) is aborted with a
    record; the others are deleted and state rewinds to the start of the oldest one."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    def cursor() -> int:
        incremental = p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]
        return incremental["id"]["last_value"]

    def loaded_ids() -> List[int]:
        with p.sql_client() as client:
            return [row[0] for row in client.execute_sql("SELECT id FROM numbers ORDER BY id")]

    load_info = p.run(numbers([{"id": 1}, {"id": 2}, {"id": 3}]))
    assert_load_info(load_info)
    baseline_hash = p.state["_version_hash"]
    assert cursor() == 3

    # three pending packages, each advancing the incremental cursor
    for batch in ([{"id": 4}], [{"id": 5}], [{"id": 6}]):
        p.extract(numbers(batch))
        p.normalize()
    pending = p.list_normalized_load_packages()
    assert len(pending) == 3
    head_id = pending[0]
    assert cursor() == 6

    dry_run = p.abort_packages(dry_run=True)
    assert dry_run is not None
    package_to_abort = dry_run["package_to_abort"]
    assert package_to_abort is not None and package_to_abort["load_id"] == head_id
    assert dry_run["packages_to_delete"] == pending[1:]
    p.abort_packages()
    load_info = p.last_trace.last_load_info
    assert load_info.load_packages[0].load_id == head_id
    assert load_info.load_packages[0].state == "aborted"

    # all pending packages removed, only the aborted head keeps a record
    assert p.list_normalized_load_packages() == []
    completed = p.list_completed_load_packages()
    assert head_id in completed
    assert pending[1] not in completed and pending[2] not in completed
    # state rewinds to the start of the aborted head package, no pending data was loaded
    assert p.state["_version_hash"] == baseline_hash
    assert cursor() == 3
    assert loaded_ids() == [1, 2, 3]

    # aborting at a package that is not being loaded deletes it and newer packages
    # without a record, older packages stay intact and loadable
    for batch in ([{"id": 4}], [{"id": 5}], [{"id": 6}]):
        p.extract(numbers(batch))
        p.normalize()
    pending = p.list_normalized_load_packages()
    assert len(pending) == 3
    plan = p.abort_packages(load_id=pending[1])
    assert plan is not None
    assert plan["package_to_abort"] is None
    assert plan["packages_to_delete"] == pending[1:]
    assert p.list_normalized_load_packages() == [pending[0]]
    # state rewinds to the middle package's start, after the oldest package's extract
    assert cursor() == 4
    load_info = p.load()
    assert load_info.loads_ids == [pending[0]]
    assert loaded_ids() == [1, 2, 3, 4]

    # a completed package is not pending: it cannot be aborted and the state stays
    with pytest.raises(LoadPackageNotFound):
        p.abort_packages(load_id=pending[0])
    assert cursor() == 4


def test_abort_packages_restores_first_run() -> None:
    """Abort rewinds `first_run` with the snapshot: a never-loaded pipeline is a first run
    again, a pipeline that loaded stays past its first run."""
    os.environ["COMPLETED_PROB"] = "1.0"
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    p.extract([1, 2, 3], table_name="digits")
    p.normalize()
    assert p.first_run is True
    p.abort_packages()
    # rewound to a fresh state: the pipeline never loaded anything
    assert p.first_run is True
    assert p.state["_local"]["first_run"] is True
    assert p.default_schema_name is None
    assert p.state["_state_version"] == 0

    # a pipeline that loaded keeps first_run unset after abort
    p.run([1, 2, 3], table_name="digits")
    assert p.first_run is False
    state_version = p.state["_state_version"]
    p.extract([{"a": 1}], table_name="letters")
    p.normalize()
    p.abort_packages()
    assert p.first_run is False
    assert p.state["_local"]["first_run"] is False
    assert p.state["_state_version"] == state_version
    assert "digits" in p.default_schema.tables
    assert "letters" not in p.default_schema.tables


@pytest.mark.parametrize(
    "is_being_loaded,interrupt_at",
    [
        (False, None),
        (True, None),
        (True, "after_restore"),
        (True, "delete"),
        (True, "after_delete"),
    ],
    ids=["pending", "being_loaded", "after_restore", "in_delete", "after_delete"],
)
def test_abort_restores_only_schemas_of_removed_packages(
    is_being_loaded: bool, interrupt_at: Optional[str]
) -> None:
    """An abort takes back the changes that the removed packages made to their schemas and removes
    schemas that they created. A schema of a package that stays keeps the inferred columns."""
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    p = dlt.pipeline("pipe_" + uniq_id(), destination="duckdb")

    def create_source(schema_name: str, column_name: str) -> DltSource:
        resource = dlt.resource(
            [{"id": 2, column_name: "x"}],
            name=schema_name.replace("schema", "table"),
            # `schema_a` gets the column in normalize, other schemas also in extract
            columns=None if schema_name == "schema_a" else {column_name: {"data_type": "text"}},
        )
        return DltSource(Schema(schema_name), "module", [resource])

    def get_columns(schema_name: str) -> List[str]:
        table = p.schemas[schema_name].tables[schema_name.replace("schema", "table")]
        return [name for name in table["columns"] if not name.startswith("_dlt")]

    loaded_schemas = ["schema_a", "schema_b", "schema_c", "schema_d"]
    p.run([create_incremental_source(name, [1]) for name in loaded_schemas])
    schema_a_blob = p.schemas.storage.load("schema_a.schema.json")
    p.extract([create_source(name, "col_1") for name in ("schema_a", "schema_b", "schema_c")])
    p.normalize()
    load_ids = p.list_normalized_load_packages()
    # older dlt versions put all pipeline schemas in the snapshot
    p._get_load_storage().normalized_packages.storage.save(
        os.path.join(load_ids[1], PackageStorage.RESTORE_SCHEMAS_FOLDER, "schema_a.schema.json"),
        schema_a_blob,
    )
    # the second package of `schema_c` starts with `col_1`, `schema_new` is created
    p.extract([create_source(name, "col_2") for name in ("schema_c", "schema_new", "schema_d")])
    assert len(p.list_extracted_load_packages()) == 3

    if is_being_loaded:
        _load_until_schema(p, "schema_b")
        if interrupt_at:
            with _crash_abort_at(interrupt_at), pytest.raises(PipelineStepFailed):
                p.abort_packages()
            p = dlt.attach(p.pipeline_name)
            p.load()
        else:
            p.abort_packages()
        assert not p.has_pending_data
    else:
        p.abort_packages(load_ids[1])
        assert p.list_normalized_load_packages() == load_ids[:1]
        assert p.list_extracted_load_packages() == []

    assert sorted(p.schemas.list_schemas()) == loaded_schemas
    assert p.schema_names == loaded_schemas
    assert get_columns("schema_a") == ["id", "col_1"]
    for schema_name in ("schema_b", "schema_c", "schema_d"):
        assert get_columns(schema_name) == ["id"]


@pytest.mark.parametrize("on_fresh_machine", [True, False], ids=["fresh-machine", "same-object"])
@pytest.mark.parametrize(
    "use_single_dataset,known_schemas",
    [
        (True, ["schema_a"]),
        (True, ["schema_b"]),
        (False, ["schema_a"]),
        # `schema_a` loads before the main dataset, a fresh machine finds it if it is named there
        (False, ["schema_b", "schema_a"]),
    ],
    ids=[
        "single-default-first",
        "single-default-second",
        "separate-default-first",
        "separate-default-second",
    ],
)
def test_abort_second_package_keeps_state_of_first(
    use_single_dataset: bool, known_schemas: List[str], on_fresh_machine: bool
) -> None:
    """Two sources with own schemas load in two packages. The second one is aborted: the local state
    and the state in the destination keep the cursor of the loaded source only, so the next run
    loads each row once"""
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["USE_SINGLE_DATASET"] = str(use_single_dataset)
    os.environ["RESTORE_FROM_DESTINATION"] = "true"
    pipeline_name = "pipe_" + uniq_id()
    schema_names = ["schema_a", "schema_b"]

    p = dlt.pipeline(pipeline_name, destination="duckdb")
    p.run([create_incremental_source(name, [1]) for name in known_schemas])
    p.extract([create_incremental_source(name, [1, 2]) for name in schema_names])
    p.normalize()
    load_ids = p.list_normalized_load_packages()
    assert [p.get_load_package_info(load_id).schema_name for load_id in load_ids] == schema_names
    for load_id in load_ids:
        assert "_dlt_pipeline_state" in _get_package_tables(p, load_id)
    _load_and_abort_schema(p, "schema_b")

    # the same state is found on another machine and without a sync on this one
    pipelines_dir = os.path.join(get_test_storage_root(), "fresh_machine")
    fresh_p = dlt.pipeline(pipeline_name, destination="duckdb", pipelines_dir=pipelines_dir)
    fresh_p.sync_destination()
    expected_cursors = {**{name: 1 for name in known_schemas}, "schema_a": 2}
    for pipeline in (p, fresh_p):
        assert pipeline.default_schema_name == known_schemas[0]
        assert get_cursors(pipeline) == expected_cursors
        # normalize infers the type
        first_table = pipeline.schemas["schema_a"].tables["table_a"]
        assert first_table["columns"]["id"]["data_type"] == "bigint"
    assert set(p.schema_names) == set(expected_cursors)

    if on_fresh_machine:
        p = fresh_p
    p.run([create_incremental_source(name, [1, 2, 3]) for name in schema_names])
    assert get_cursors(p) == {"schema_a": 3, "schema_b": 3}
    assert_loaded_ids(p, schema_names, [1, 2, 3])


def test_abort_new_schema_in_separate_dataset() -> None:
    """New schemas load to own datasets, the default schema is not in the run. The main dataset
    names the new schemas first, so a fresh machine finds those that loaded before the abort"""
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["USE_SINGLE_DATASET"] = "false"
    os.environ["RESTORE_FROM_DESTINATION"] = "true"
    pipeline_name = "pipe_" + uniq_id()

    p = dlt.pipeline(pipeline_name, destination="duckdb")
    p.run(create_incremental_source("schema_b", [1]))
    p.extract([create_incremental_source(name, [1, 2]) for name in ("schema_a", "schema_c")])
    p.normalize()
    load_ids = p.list_normalized_load_packages()
    schema_names = [p.get_load_package_info(load_id).schema_name for load_id in load_ids]
    assert schema_names == ["schema_b", "schema_a", "schema_c"]
    assert _get_package_tables(p, load_ids[0]) == {"_dlt_pipeline_state"}
    _load_and_abort_schema(p, "schema_c")

    pipelines_dir = os.path.join(get_test_storage_root(), "fresh_machine")
    p = dlt.pipeline(pipeline_name, destination="duckdb", pipelines_dir=pipelines_dir)
    p.sync_destination()
    assert p.default_schema_name == "schema_b"
    assert get_cursors(p) == {"schema_a": 2, "schema_b": 1}

    # all schemas are known now, so the main dataset does not get an extra package
    p.extract([create_incremental_source(name, [1, 2, 3]) for name in ("schema_a", "schema_c")])
    p.normalize()
    load_ids = p.list_normalized_load_packages()
    schema_names = [p.get_load_package_info(load_id).schema_name for load_id in load_ids]
    assert schema_names == ["schema_a", "schema_c"]
    p.load()
    assert_loaded_ids(p, ["schema_a", "schema_c"], [1, 2, 3])


def test_abort_after_state_only_package() -> None:
    """The main dataset already names a new schema when the package of this schema is aborted. The
    local state stays newer, so a sync with the destination does not bring the name back"""
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["USE_SINGLE_DATASET"] = "false"
    p = dlt.pipeline("pipe_" + uniq_id(), destination="duckdb")
    p.config.restore_from_destination = True
    p.run(create_incremental_source("schema_b", [1]))
    p.extract(create_incremental_source("schema_a", [1]))
    p.normalize()
    assert len(p.list_normalized_load_packages()) == 2
    _load_and_abort_schema(p, "schema_a")

    p.sync_destination()
    assert p.state["schema_names"] == ["schema_b"]


@pytest.mark.parametrize(
    "raise_on_failed_jobs", [True, False], ids=["raise_exception", "no_exception"]
)
def test_auto_abort_cleans_pending_and_restores_state(raise_on_failed_jobs: bool) -> None:
    """Auto abort behaves like abort_packages: the failing package is aborted, newer pending
    packages are deleted and the state rewinds; with raise_on_failed_jobs the job failure is
    re-raised after the cleanup."""
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "true"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = str(raise_on_failed_jobs)
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    @dlt.resource
    def letters(data):
        yield data

    def cursor() -> int:
        incremental = p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]
        return incremental["id"]["last_value"]

    # baseline creates both tables so only the letters insert job fails later
    p.run([numbers([{"id": 1}]), letters([{"v": "a"}])])
    baseline_hash = p.state["_version_hash"]
    assert cursor() == 1

    # the oldest pending package will fail on letters, newer ones advance the cursor
    p.extract(letters([{"v": "b"}]))
    p.normalize()
    p.extract(numbers([{"id": 2}]))
    p.normalize()
    p.extract(numbers([{"id": 3}]))
    pending = p.list_normalized_load_packages()
    assert len(pending) == 2
    assert len(p.list_extracted_load_packages()) == 1
    head_id = pending[0]
    assert cursor() == 3

    original_execute_sql = DuckDbSqlClient.execute_sql

    def mock_execute_sql(self, sql, *args, **kwargs):
        if "letters" in sql.lower():
            raise DestinationTerminalException("boom")
        return original_execute_sql(self, sql, *args, **kwargs)

    with patch.object(DuckDbSqlClient, "execute_sql", mock_execute_sql):
        if raise_on_failed_jobs:
            with pytest.raises(PipelineStepFailed) as py_ex:
                p.load()
            assert isinstance(py_ex.value.__cause__, LoadClientJobFailed)
            assert py_ex.value.load_id == head_id
        else:
            load_info = p.load()
            assert load_info.load_packages[0].load_id == head_id
            assert load_info.load_packages[0].state == "aborted"

    # cleanup ran in both cases: pending packages gone, state rewound to the head package start
    assert p.list_normalized_load_packages() == []
    assert p.list_extracted_load_packages() == []
    assert p.get_load_package_info(head_id).state == "aborted"
    assert p.state["_version_hash"] == baseline_hash
    assert cursor() == 1
    with p.sql_client() as client:
        assert [r[0] for r in client.execute_sql("SELECT id FROM numbers")] == [1]


def test_auto_abort_matches_manual_abort() -> None:
    """Auto abort leaves the working dir in the same state as a manual abort_packages."""

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    @dlt.resource
    def letters(data):
        yield data

    def run_scenario(auto: bool) -> Dict[str, Any]:
        os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = str(auto)
        os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
        pipeline_name = "pipe_" + uniq_id()
        p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
        p.run([numbers([{"id": 1}]), letters([{"v": "a"}])])
        p.extract(letters([{"v": "b"}]))
        p.normalize()
        p.extract(numbers([{"id": 2}]))
        p.normalize()

        original_execute_sql = DuckDbSqlClient.execute_sql

        def mock_execute_sql(self, sql, *args, **kwargs):
            if "letters" in sql.lower():
                raise DestinationTerminalException("boom")
            return original_execute_sql(self, sql, *args, **kwargs)

        with patch.object(DuckDbSqlClient, "execute_sql", mock_execute_sql):
            with pytest.raises(PipelineStepFailed):
                p.load()
        if not auto:
            # the package stays pending with the job queued for retry, abort it manually
            p.abort_packages()
        aborted = [
            lid
            for lid in p.list_completed_load_packages()
            if p.get_load_package_info(lid).state == "aborted"
        ]
        assert len(aborted) == 1
        failed_jobs = p.list_failed_jobs_in_package(aborted[0])
        incremental = p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]
        return {
            "pending": p.list_normalized_load_packages(),
            "extracted": p.list_extracted_load_packages(),
            "failed_jobs": sorted(
                (j.job_file_info.table_name, j.job_file_info.retry_count) for j in failed_jobs
            ),
            "state_version": p.state["_state_version"],
            "cursor": incremental["id"]["last_value"],
            "first_run": p.first_run,
        }

    assert run_scenario(auto=True) == run_scenario(auto=False)


@pytest.mark.parametrize("resume_with", ["load", "run"], ids=["extract_normalize_load", "run"])
@pytest.mark.parametrize(
    "interrupt_at,state_restored,cleaned_up",
    [
        ("cleanup", False, False),
        ("restore", False, False),
        ("after_restore", True, False),
        ("archive", True, True),
        ("after_archive", True, True),
    ],
    ids=["in_cleanup", "in_restore", "after_restore", "in_archive", "after_archive"],
)
def test_interrupted_abort_is_resumed(
    interrupt_at: str, state_restored: bool, cleaned_up: bool, resume_with: str
) -> None:
    """An abort interrupted at any step is finished by the next load and ends it, like any abort.
    Data extracted after the cleanup is loaded by the following load, data extracted before is
    deleted with other pending packages. `run` finishes the pending abort and exits without
    extracting."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    def cursor() -> int:
        incremental = p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]
        return incremental["id"]["last_value"]

    def loaded(table_name: str, column: str) -> List[Any]:
        if table_name not in p.default_schema.tables:
            return []
        with p.sql_client() as client:
            sql = f"SELECT {column} FROM {table_name} ORDER BY {column}"
            return [r[0] for r in client.execute_sql(sql)]

    p.run(numbers([{"id": 1}]))
    for batch in ([{"id": 2}], [{"id": 3}]):
        p.extract(numbers(batch))
        p.normalize()
    head_id, tail_id = p.list_normalized_load_packages()
    assert cursor() == 3

    with _crash_abort_at(interrupt_at), pytest.raises(PipelineStepFailed):
        p.abort_packages()
    assert cursor() == (1 if state_restored else 3)

    # resume in a new pipeline instance, as after a crash
    p = dlt.attach(pipeline_name=pipeline_name)
    if resume_with == "run":
        # a pending abort is finished without raising, run exits without extracting
        load_info = p.run([{"v": "new"}], table_name="events")
        new_data_loaded = interrupt_at == "after_archive"
        if not new_data_loaded:
            packages = [(info.load_id, info.state) for info in load_info.load_packages]
            assert packages == [(head_id, "aborted")]
    else:
        p.extract([{"v": "new"}], table_name="events")
        p.normalize()
        p.load()
        p.load()
        new_data_loaded = cleaned_up

    # the abort is finished: head archived, tail never loaded, cursor rewound
    assert p.get_load_package_info(head_id).state == "aborted"
    assert tail_id not in p.list_completed_load_packages()
    assert p.list_normalized_load_packages() == []
    assert p.list_extracted_load_packages() == []
    assert cursor() == 1
    assert loaded("numbers", "id") == [1]
    assert loaded("events", "v") == (["new"] if new_data_loaded else [])

    # re-extracting the aborted range loads it in full
    p.run(numbers([{"id": 2}, {"id": 3}]))
    assert loaded("numbers", "id") == [1, 2, 3]
    assert cursor() == 3


@pytest.mark.parametrize("resume_with", ["load", "run", "abort_packages"])
@pytest.mark.parametrize("interrupt_at", ["after_restore", "archive"])
def test_interrupted_first_package_abort_is_resumed(interrupt_at: str, resume_with: str) -> None:
    """The abort of a first package rewinds to a pipeline without schemas. The loader still archives
    the package, using the schema the package carries. The first run destination sync in `run` keeps
    the package."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    p.extract([{"id": 1}], table_name="numbers")
    p.normalize()
    (head_id,) = p.list_normalized_load_packages()

    with _crash_abort_at(interrupt_at), pytest.raises(PipelineStepFailed):
        p.abort_packages()
    assert p.schemas.list_schemas() == []
    assert p.default_schema_name is None

    if resume_with == "abort_packages":
        plan = p.abort_packages()
        assert plan is not None
        package_to_abort = plan["package_to_abort"]
        assert package_to_abort is not None and package_to_abort["load_id"] == head_id
    else:
        if resume_with == "run":
            load_info = p.run([{"v": "new"}], table_name="events")
        else:
            load_info = p.load()
        packages = [(info.load_id, info.state) for info in load_info.load_packages]
        assert packages == [(head_id, "aborted")]
    assert p.first_run is True
    assert p.default_schema_name is None
    assert p.get_load_package_info(head_id).state == "aborted"

    # the pipeline is not blocked: the next run extracts and loads
    p.run([{"v": "new"}], table_name="events")
    with p.sql_client() as client:
        assert [r[0] for r in client.execute_sql("SELECT v FROM events")] == ["new"]


@pytest.mark.parametrize("resume_with", ["load", "run", "abort_packages"])
@pytest.mark.parametrize(
    "damage,interrupt_at",
    [
        ("schemas_not_saved", "restore_schemas"),
        ("extracted_without_schema", "cleanup"),
        ("extracted_half_deleted", "delete"),
        ("normalized_half_deleted", "delete"),
    ],
    ids=[
        "schemas_not_saved",
        "extracted_without_schema",
        "extracted_half_deleted",
        "normalized_half_deleted",
    ],
)
def test_abort_resumed_from_damaged_working_dir(
    damage: str, interrupt_at: str, resume_with: str
) -> None:
    """An abort killed while it rewrites schemas or deletes a package leaves the working dir
    damaged. `load`, `run` and `abort_packages` still finish the abort."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    def loaded_ids() -> List[int]:
        with p.sql_client() as client:
            return [row[0] for row in client.execute_sql("SELECT id FROM numbers ORDER BY id")]

    p.run(numbers([{"id": 1}]))
    for batch in ([{"id": 2}], [{"id": 3}]):
        p.extract(numbers(batch))
        p.normalize()
    if damage != "normalized_half_deleted":
        p.extract(numbers([{"id": 4}]))
    head_id, tail_id = p.list_normalized_load_packages()

    with _crash_abort_at(interrupt_at), pytest.raises(PipelineStepFailed):
        p.abort_packages()
    if damage == "extracted_without_schema":
        (extracted_id,) = p.list_extracted_load_packages()
        extracted = p._get_normalize_storage().extracted_packages
        extracted.storage.delete(
            os.path.join(extracted.get_package_path(extracted_id), PackageStorage.SCHEMA_FILE_NAME)
        )
    # the abort is still pending
    assert p.list_normalized_load_packages()[0] == head_id

    p = dlt.attach(pipeline_name=pipeline_name)
    if resume_with == "load":
        p.load()
    elif resume_with == "run":
        # finishes the abort and exits without extracting
        p.run(numbers([{"id": 9}]))
    else:
        p.abort_packages()

    assert p.get_load_package_info(head_id).state == "aborted"
    assert tail_id not in p.list_completed_load_packages()
    assert p.list_normalized_load_packages() == []
    assert p.list_extracted_load_packages() == []
    assert "numbers" in p.default_schema.tables
    assert loaded_ids() == [1]

    # the cursor is rewound: re-extracting the aborted range loads it in full
    p.run(numbers([{"id": 2}, {"id": 3}, {"id": 4}]))
    assert loaded_ids() == [1, 2, 3, 4]


@pytest.mark.parametrize("interrupt_at", ["after_restore", "delete", "after_delete"])
def test_interrupted_abort_of_newer_package(interrupt_at: str) -> None:
    """The abort of a package that is not being loaded is not resumed. If the package was not yet
    deleted, it loads and a new process restores its state, otherwise its rows are extracted again.
    """
    os.environ["RESTORE_FROM_DESTINATION"] = "true"
    p = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination="duckdb")
    p.run(create_incremental_source("numbers", [1]))
    for ids in ([1, 2], [2, 3]):
        p.extract(create_incremental_source("numbers", ids))
        p.normalize()
    _, newer_id = p.list_normalized_load_packages()

    with _crash_abort_at(interrupt_at), pytest.raises(RuntimeError):
        p.abort_packages(newer_id)
    p = dlt.attach(p.pipeline_name)
    assert get_cursors(p) == {"numbers": 2}

    p.load()
    p.run(create_incremental_source("numbers", [2, 3, 4]))
    assert_loaded_ids(p, ["numbers"], [1, 2, 3, 4])


@pytest.mark.parametrize("interrupt_at", ["after_restore", "delete", "after_delete"])
@pytest.mark.parametrize("is_being_loaded", [True, False], ids=["being_loaded", "newer"])
def test_abort_again_after_restore(is_being_loaded: bool, interrupt_at: str) -> None:
    """An abort that restored the state and then failed is repeated. The second restore gives the
    state and schemas from before the aborted packages."""
    p = dlt.pipeline("pipe_" + uniq_id(), destination="duckdb")

    def get_versions() -> Tuple[int, str, Dict[str, str]]:
        schema_hashes = {name: p.schemas[name].version_hash for name in p.schemas.list_schemas()}
        return p.state["_state_version"], p.state["_version_hash"], schema_hashes

    p.run([create_incremental_source(name, [1]) for name in ("schema_a", "schema_b")])
    if not is_being_loaded:
        p.extract(create_incremental_source("schema_a", [1, 2]))
        p.normalize()
    expected_versions = get_versions()
    p.extract([create_incremental_source(name, [1, 2, 3]) for name in ("schema_b", "schema_new")])
    p.normalize()
    load_id, _ = p.list_normalized_load_packages()[-2:]
    assert get_versions() != expected_versions

    with _crash_abort_at(interrupt_at), pytest.raises((PipelineStepFailed, RuntimeError)):
        p.abort_packages(load_id)
    assert load_id in p.list_normalized_load_packages()

    p = dlt.attach(p.pipeline_name)
    p.abort_packages(load_id)
    assert get_versions() == expected_versions
    assert len(p.list_normalized_load_packages()) == (0 if is_being_loaded else 1)


@pytest.mark.parametrize("resume_with", ["load", "abort_packages"])
def test_abort_interrupted_in_older_version_starts_again(resume_with: str) -> None:
    """dlt 1.34.0 recorded in the pipeline state that an abort only has to archive the package. The
    abort starts again and deletes packages extracted since then, no rows are lost."""
    p = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination="duckdb")
    p.run(create_incremental_source("numbers", [1]))
    p.extract(create_incremental_source("numbers", [1, 2]))
    p.normalize()
    (head_id,) = p.list_normalized_load_packages()
    with _crash_abort_at("archive"), pytest.raises(PipelineStepFailed):
        p.abort_packages()
    packages = p._get_load_storage().normalized_packages
    package_state = packages.get_load_package_state(head_id)
    del package_state["abort_cleaned_up"]
    packages.save_load_package_state(head_id, package_state)
    state = p._get_state()
    state["_local"]["_aborted_load_id"] = head_id  # type: ignore[typeddict-unknown-key]
    p._save_state(state)

    p = dlt.attach(p.pipeline_name)
    p.extract(create_incremental_source("numbers", [1, 2, 3]))
    p.normalize()
    getattr(p, resume_with)()
    assert p.get_load_package_info(head_id).state == "aborted"
    assert not p.has_pending_data
    assert get_cursors(p) == {"numbers": 1}

    p.run(create_incremental_source("numbers", [1, 2, 3]))
    assert_loaded_ids(p, ["numbers"], [1, 2, 3])


@pytest.mark.parametrize("abort_at", ["head", "newer"])
def test_abort_packages_with_pending_abort(abort_at: str) -> None:
    """Aborting again after an interrupted abort: aborting the head deletes the packages
    extracted after the cleanup, aborting a newer package keeps the pending abort."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    p.run([{"id": 1}], table_name="numbers")
    p.extract([{"id": 2}], table_name="numbers")
    p.normalize()
    (head_id,) = p.list_normalized_load_packages()
    with _crash_abort_at("archive"), pytest.raises(PipelineStepFailed):
        p.abort_packages()
    # the pending abort counts as pending data
    assert p.has_pending_data is True

    for v in ("a", "b"):
        p.extract([{"v": v}], table_name="events")
        p.normalize()
    _, first_id, second_id = p.list_normalized_load_packages()

    if abort_at == "head":
        plan = p.abort_packages()
        assert plan["packages_to_delete"] == [first_id, second_id]
        assert p.list_normalized_load_packages() == []
        assert "events" not in p.default_schema.tables
    else:
        p.abort_packages(load_id=second_id)
        # the first load finishes the pending abort, the second loads the remaining package
        p.load()
        assert p.list_normalized_load_packages() == [first_id]
        p.load()
        assert p.get_load_package_info(first_id).state == "loaded"
        with p.sql_client() as client:
            assert [r[0] for r in client.execute_sql("SELECT v FROM events")] == ["a"]
    assert p.get_load_package_info(head_id).state == "aborted"
    assert second_id not in p.list_completed_load_packages()
