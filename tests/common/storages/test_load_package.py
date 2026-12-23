import datetime
import os
import pytest
import semver
from pathlib import Path
from os.path import join
from typing import Any, Optional, Sequence, Set, Tuple

import dlt

from dlt.common import json, sleep
from dlt.common.metrics import LoadJobMetrics
from dlt.common.schema import Schema
from dlt.common.storages import PackageStorage, LoadStorage, ParsedLoadJobFileName
from dlt.common.storages.exceptions import (
    LoadPackageAlreadyCompleted,
    LoadPackageInconsistent,
    LoadPackageNotCompleted,
)
from dlt.common.utils import uniq_id
from dlt.common.pendulum import pendulum
from dlt.common.configuration.container import Container
from dlt.common.storages.load_package import (
    TExceptionType,
    LoadPackageStateInjectableContext,
    create_load_id,
    destination_state,
    load_package_state,
    commit_load_package_state,
    clear_destination_state,
)

from tests.common.storages.utils import (
    start_loading_file,
    assert_package_info,
    load_storage,
    start_loading_files,
)
from tests.utils import get_test_storage_root, autouse_test_storage


def test_is_partially_loaded(load_storage: LoadStorage) -> None:
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}, {"content": "b"}], start_job=False, file_count=2
    )
    info = load_storage.get_load_package_info(load_id)
    # all jobs are new
    assert PackageStorage.is_package_partially_loaded(info) is False
    # start one job
    load_storage.normalized_packages.start_job(load_id, file_names[0])
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is False
    # complete job
    load_storage.normalized_packages.complete_job(load_id, file_names[0])
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is True
    # start second job
    load_storage.normalized_packages.start_job(load_id, file_names[1])
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is True
    # finish second job, now not partial anymore
    load_storage.normalized_packages.complete_job(load_id, file_names[1])
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is False

    # must complete package
    load_storage.complete_load_package(load_id, False)
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is False

    # abort package (will never be partially loaded)
    load_id, file_name = start_loading_file(load_storage, [{"content": "a"}, {"content": "b"}])
    load_storage.complete_load_package(load_id, True)
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is False

    # abort partially loaded will stay partially loaded
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}, {"content": "b"}], start_job=False, file_count=2
    )
    load_storage.normalized_packages.start_job(load_id, file_names[0])
    load_storage.normalized_packages.complete_job(load_id, file_names[0])
    load_storage.complete_load_package(load_id, True)
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is True

    # failed jobs will also result in partial loads, if one job is completed
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}, {"content": "b"}], start_job=False, file_count=2
    )
    load_storage.normalized_packages.start_job(load_id, file_names[0])
    load_storage.normalized_packages.complete_job(load_id, file_names[0])
    load_storage.normalized_packages.start_job(load_id, file_names[1])
    load_storage.normalized_packages.fail_job(load_id, file_names[1], "much broken, so bad")
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is True

    # schema migrated at the destination while jobs remain -> partially loaded, even with
    # no completed jobs (the schema DDL already modified the destination)
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}], start_job=False, file_count=1
    )
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is False
    load_storage.commit_schema_update(load_id, {"table": {"name": "table", "columns": {}}})
    info = load_storage.get_load_package_info(load_id)
    assert info.schema_update
    assert PackageStorage.is_package_partially_loaded(info) is True
    # once every job completed the package is fully loaded despite the schema migration
    load_storage.normalized_packages.start_job(load_id, file_names[0])
    load_storage.normalized_packages.complete_job(load_id, file_names[0])
    info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(info) is False


@pytest.mark.parametrize(
    "case,expected_empty",
    [
        # no jobs and no refresh commands
        ("no_jobs_no_commands", True),
        # package carries data jobs
        ("with_jobs", False),
        # package carries refresh commands even though it has no jobs
        ("with_dropped_tables", False),
        ("with_truncated_tables", False),
        # commands and jobs together
        ("with_dropped_and_jobs", False),
        # a package being processed (applied schema update written) is never empty
        ("with_applied_schema_update", False),
    ],
)
def test_is_empty_package(load_storage: LoadStorage, case: str, expected_empty: bool) -> None:
    package_storage = load_storage.new_packages
    load_id = create_load_id()
    package_storage.create_package(load_id, schema=Schema("mock"))

    if case in ("with_jobs", "with_dropped_and_jobs"):
        package_storage.storage.save(
            os.path.join(load_id, PackageStorage.NEW_JOBS_FOLDER, "mock_table.abc.0.jsonl"), "x"
        )

    if case == "with_applied_schema_update":
        package_storage.storage.save(
            os.path.join(load_id, PackageStorage.APPLIED_SCHEMA_UPDATES_FILE_NAME), "{}"
        )

    if case in ("with_dropped_tables", "with_dropped_and_jobs"):
        state = package_storage.get_load_package_state(load_id)
        state["dropped_tables"] = [{"name": "dropped_table"}]
        package_storage.save_load_package_state(load_id, state)

    if case == "with_truncated_tables":
        state = package_storage.get_load_package_state(load_id)
        state["truncated_tables"] = [{"name": "truncated_table"}]
        package_storage.save_load_package_state(load_id, state)

    assert package_storage.is_empty_package(load_id) is expected_empty


def test_save_load_schema(load_storage: LoadStorage) -> None:
    # mock schema version to some random number so we know we load what we save
    schema = Schema("event")
    schema._stored_version = 762171

    load_storage.new_packages.create_package("copy", schema=schema)
    assert load_storage.new_packages.storage.has_file(
        os.path.join("copy", PackageStorage.SCHEMA_FILE_NAME)
    )
    schema_copy = load_storage.new_packages.load_schema("copy")
    assert schema.stored_version == schema_copy.stored_version
    # also check file name
    saved_file_name = load_storage.new_packages.save_schema("copy", schema)
    assert saved_file_name.endswith(
        os.path.join(
            load_storage.new_packages.storage.storage_path, "copy", PackageStorage.SCHEMA_FILE_NAME
        )
    )


def test_create_package(load_storage: LoadStorage) -> None:
    package_storage = load_storage.new_packages
    # create package without initial state
    load_id = create_load_id()
    package_storage.create_package(load_id)
    # get state, created at must be == load_id
    state = package_storage.get_load_package_state(load_id)
    assert state["created_at"] == pendulum.from_timestamp(float(load_id))
    assert type(state["created_at"]) is datetime.datetime
    assert state["created_at"].tzinfo is datetime.timezone.utc
    # assume those few lines execute in less than a second
    assert pendulum.now().diff(state["created_at"]).total_seconds() < 1

    # create package with non timestamp load id
    load_id = uniq_id()
    package_storage.create_package(load_id)
    state = package_storage.get_load_package_state(load_id)
    # still valid created at is there
    # assume those few lines execute in less than a second
    assert pendulum.now().diff(state["created_at"]).total_seconds() < 1

    force_created_at = pendulum.now().subtract(days=1)
    state["destination_state"] = {"destination": "custom"}
    state["created_at"] = force_created_at
    load_id = uniq_id()
    package_storage.create_package(load_id, initial_state=state)
    state_2 = package_storage.get_load_package_state(load_id)
    assert state_2["created_at"] == force_created_at


def test_create_and_update_load_package_state(load_storage: LoadStorage) -> None:
    load_storage.new_packages.create_package("copy")
    state = load_storage.new_packages.get_load_package_state("copy")
    assert state["_state_version"] == 0
    assert state["_version_hash"] is not None
    assert state["created_at"] is not None
    old_state = state.copy()

    state["new_key"] = "new_value"  # type: ignore
    load_storage.new_packages.save_load_package_state("copy", state)

    state = load_storage.new_packages.get_load_package_state("copy")
    assert state["new_key"] == "new_value"  # type: ignore
    assert state["_state_version"] == 1
    assert state["_version_hash"] != old_state["_version_hash"]
    # created timestamp should be conserved
    assert state["created_at"] == old_state["created_at"]

    # check timestamp
    created_at = state["created_at"]
    now = datetime.datetime.now(datetime.timezone.utc)
    assert (now - created_at).total_seconds() < 2


def test_create_load_id() -> None:
    # must increase over time
    load_id_1 = create_load_id()
    sleep(0.1)
    load_id_2 = create_load_id()
    assert load_id_2 > load_id_1


def test_load_package_state_injectable_context(load_storage: LoadStorage) -> None:
    load_storage.new_packages.create_package("copy")

    container = Container()
    with container.injectable_context(
        LoadPackageStateInjectableContext(
            storage=load_storage.new_packages,
            load_id="copy",
        )
    ):
        # test general load package state
        injected_state = load_package_state()
        assert injected_state["state"]["_state_version"] == 0
        injected_state["state"]["new_key"] = "new_value"  # type: ignore

        # not persisted yet
        assert load_storage.new_packages.get_load_package_state("copy").get("new_key") is None
        # commit
        commit_load_package_state()

        # now it should be persisted
        assert (
            load_storage.new_packages.get_load_package_state("copy").get("new_key") == "new_value"
        )
        assert load_storage.new_packages.get_load_package_state("copy").get("_state_version") == 1

        # check that second injection is the same as first
        second_injected_instance = load_package_state()
        assert second_injected_instance == injected_state

        # check scoped destination states
        assert (
            load_storage.new_packages.get_load_package_state("copy").get("destination_state")
            is None
        )
        dstate = destination_state()
        dstate["new_key"] = "new_value"
        commit_load_package_state()
        assert load_storage.new_packages.get_load_package_state("copy").get(
            "destination_state"
        ) == {"new_key": "new_value"}

        # this also shows up on the previously injected state
        assert injected_state["state"]["destination_state"]["new_key"] == "new_value"

        # clear destination state
        clear_destination_state()
        assert (
            load_storage.new_packages.get_load_package_state("copy").get("destination_state")
            is None
        )


def test_job_elapsed_time_seconds(load_storage: LoadStorage) -> None:
    load_id, fn = start_loading_file(load_storage, "test file")  # type: ignore[arg-type]
    fp = load_storage.normalized_packages.storage.make_full_path(
        load_storage.normalized_packages.get_job_file_path(load_id, "started_jobs", fn)
    )
    elapsed = PackageStorage._job_elapsed_time_seconds(fp)
    sleep(0.5)
    # do not touch file
    elapsed_2 = PackageStorage._job_elapsed_time_seconds(fp)
    # Python 3.13 + Windows often shows elapsed values less than 0.5
    # it may be related to https://github.com/python/cpython/issues/65501
    # most probably
    assert elapsed_2 - elapsed >= 0.47
    # rename the file
    fp = load_storage.normalized_packages.retry_job(load_id, fn, "error!", "transient")
    # retry_job increases retry number in file name so the line below does not work
    # fp = storage.storage._make_path(storage._get_job_file_path(load_id, "new_jobs", fn))
    elapsed_2 = PackageStorage._job_elapsed_time_seconds(fp)
    # it should keep its mod original date after rename
    assert elapsed_2 - elapsed >= 0.47


def test_retry_job(load_storage: LoadStorage) -> None:
    load_id, fn = start_loading_file(load_storage, "test file")  # type: ignore[arg-type]
    job_fn_t = ParsedLoadJobFileName.parse(fn)
    assert job_fn_t.table_name == "mock_table"
    assert job_fn_t.retry_count == 0
    # now retry
    new_fp = load_storage.normalized_packages.retry_job(load_id, fn, "error!", "transient")
    assert_package_info(load_storage, load_id, "normalized", "new_jobs")
    assert ParsedLoadJobFileName.parse(new_fp).retry_count == 1
    # try again
    fn = Path(new_fp).name
    load_storage.normalized_packages.start_job(load_id, fn)
    new_fp = load_storage.normalized_packages.retry_job(load_id, fn, "error!", "transient")
    assert ParsedLoadJobFileName.parse(new_fp).retry_count == 2


def test_build_parse_job_path(load_storage: LoadStorage) -> None:
    file_id = ParsedLoadJobFileName.new_file_id()
    f_n_t = ParsedLoadJobFileName("test_table", file_id, 0, "jsonl")
    job_f_n = PackageStorage.build_job_file_name(
        f_n_t.table_name, file_id, 0, loader_file_format="jsonl"
    )
    # test the exact representation but we should probably not test for that
    assert job_f_n == f"test_table.{file_id}.0.jsonl"
    assert ParsedLoadJobFileName.parse(job_f_n) == f_n_t
    # also parses full paths correctly
    assert ParsedLoadJobFileName.parse("load_id/" + job_f_n) == f_n_t

    # parts cannot contain dots
    with pytest.raises(ValueError):
        PackageStorage.build_job_file_name("test.table", file_id, 0, loader_file_format="jsonl")
        PackageStorage.build_job_file_name("test_table", "f.id", 0, loader_file_format="jsonl")

    # parsing requires 4 parts and retry count
    with pytest.raises(ValueError):
        ParsedLoadJobFileName.parse(job_f_n + ".more")

    with pytest.raises(ValueError):
        ParsedLoadJobFileName.parse("tab.id.wrong_retry.jsonl")


def test_load_package_listings(load_storage: LoadStorage) -> None:
    # 100 csv files
    load_id = create_load_package(load_storage.new_packages, 100)
    new_jobs = load_storage.new_packages.list_new_jobs(load_id)
    assert len(new_jobs) == 100
    assert len(load_storage.new_packages.list_job_with_states_for_table(load_id, "items_1")) == 100
    assert len(load_storage.new_packages.list_job_with_states_for_table(load_id, "items_2")) == 0
    assert len(load_storage.new_packages.list_all_jobs_with_states(load_id)) == 100
    assert len(load_storage.new_packages.list_started_jobs(load_id)) == 0
    assert len(load_storage.new_packages.list_failed_jobs(load_id)) == 0
    assert load_storage.new_packages.is_package_completed(load_id) is False
    with pytest.raises(LoadPackageNotCompleted):
        load_storage.new_packages.list_failed_jobs_infos(load_id)
    # add a few more files
    add_new_jobs(load_storage.new_packages, load_id, 7, "items_2")
    assert len(load_storage.new_packages.list_job_with_states_for_table(load_id, "items_1")) == 100
    assert len(load_storage.new_packages.list_job_with_states_for_table(load_id, "items_2")) == 7
    j_w_s = load_storage.new_packages.list_all_jobs_with_states(load_id)
    assert len(j_w_s) == 107
    assert all(job[0] == "new_jobs" for job in j_w_s)
    with pytest.raises(FileNotFoundError):
        load_storage.new_packages.get_job_failed_message(load_id, j_w_s[0][1])
    # get package infos
    package_jobs = load_storage.new_packages.get_load_package_jobs(load_id)
    assert len(package_jobs["new_jobs"]) == 107
    # other folders empty
    assert len(package_jobs["started_jobs"]) == 0
    package_info = load_storage.new_packages.get_load_package_info(load_id)
    assert len(package_info.jobs["new_jobs"]) == 107
    assert len(package_info.jobs["completed_jobs"]) == 0
    assert package_info.load_id == load_id
    # full path
    assert package_info.package_path == load_storage.new_packages.storage.make_full_path(load_id)
    assert package_info.state == "new"
    assert package_info.completed_at is None

    # move some files
    new_jobs = sorted(load_storage.new_packages.list_new_jobs(load_id))
    load_storage.new_packages.start_job(load_id, os.path.basename(new_jobs[0]))
    load_storage.new_packages.start_job(load_id, os.path.basename(new_jobs[1]))
    load_storage.new_packages.start_job(load_id, os.path.basename(new_jobs[-1]))
    load_storage.new_packages.start_job(load_id, os.path.basename(new_jobs[-2]))

    assert len(load_storage.new_packages.list_started_jobs(load_id)) == 4
    assert len(load_storage.new_packages.list_new_jobs(load_id)) == 103
    assert len(load_storage.new_packages.list_job_with_states_for_table(load_id, "items_1")) == 100
    assert len(load_storage.new_packages.list_job_with_states_for_table(load_id, "items_2")) == 7
    package_jobs = load_storage.new_packages.get_load_package_jobs(load_id)
    assert len(package_jobs["new_jobs"]) == 103
    assert len(package_jobs["started_jobs"]) == 4
    package_info = load_storage.new_packages.get_load_package_info(load_id)
    assert len(package_info.jobs["new_jobs"]) == 103
    assert len(package_info.jobs["started_jobs"]) == 4

    # complete and fail some
    load_storage.new_packages.complete_job(load_id, os.path.basename(new_jobs[0]))
    load_storage.new_packages.fail_job(load_id, os.path.basename(new_jobs[1]), None)
    load_storage.new_packages.fail_job(load_id, os.path.basename(new_jobs[-1]), "error!")
    path = load_storage.new_packages.retry_job(
        load_id, os.path.basename(new_jobs[-2]), "error!", "terminal"
    )
    assert ParsedLoadJobFileName.parse(path).retry_count == 1
    assert (
        load_storage.new_packages.get_job_failed_message(
            load_id, ParsedLoadJobFileName.parse(new_jobs[1])
        )
        is None
    )
    assert (
        load_storage.new_packages.get_job_failed_message(
            load_id, ParsedLoadJobFileName.parse(new_jobs[-1])
        )
        == "error!"
    )
    # can't move again
    with pytest.raises(FileNotFoundError):
        load_storage.new_packages.complete_job(load_id, os.path.basename(new_jobs[0]))
    assert len(load_storage.new_packages.list_started_jobs(load_id)) == 0
    # retry back in new
    assert len(load_storage.new_packages.list_new_jobs(load_id)) == 104
    package_jobs = load_storage.new_packages.get_load_package_jobs(load_id)
    assert len(package_jobs["new_jobs"]) == 104
    assert len(package_jobs["started_jobs"]) == 0
    assert len(package_jobs["completed_jobs"]) == 1
    assert len(package_jobs["failed_jobs"]) == 2
    assert len(load_storage.new_packages.list_failed_jobs(load_id)) == 2
    package_info = load_storage.new_packages.get_load_package_info(load_id)
    assert len(package_info.jobs["new_jobs"]) == 104
    assert len(package_info.jobs["started_jobs"]) == 0
    assert len(package_info.jobs["completed_jobs"]) == 1
    assert len(package_info.jobs["failed_jobs"]) == 2

    # complete package
    load_storage.new_packages.complete_loading_package(load_id, "aborted")
    assert load_storage.new_packages.is_package_completed(load_id)
    with pytest.raises(LoadPackageAlreadyCompleted):
        load_storage.new_packages.complete_loading_package(load_id, "aborted")

    for job in package_info.jobs["failed_jobs"] + load_storage.new_packages.list_failed_jobs_infos(  # type: ignore[operator]
        load_id
    ):
        if job.job_file_info.table_name == "items_1":
            assert job.failed_message is None
        elif job.job_file_info.table_name == "items_2":
            assert job.failed_message == "error!"
        else:
            raise AssertionError()
        assert job.created_at is not None
        assert job.elapsed is not None
        assert job.file_size > 0
        assert job.state == "failed_jobs"
        # must be abs path!
        assert os.path.isabs(job.file_path)


def test_load_package_info_external_job_id(load_storage: LoadStorage) -> None:
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}], start_job=False, file_count=3
    )
    completed_name, failed_name, retried_name = file_names
    packages = load_storage.normalized_packages
    for name in file_names:
        packages.start_job(load_id, name)
    packages.complete_job(load_id, completed_name)
    packages.fail_job(load_id, failed_name, "oops")
    packages.retry_job(load_id, retried_name, "oops", "transient")
    # the loader persists metrics of the last finished attempt of each job
    state = packages.get_load_package_state(load_id)
    state["load_metrics"] = {}
    for name in file_names:
        parsed_name = ParsedLoadJobFileName.parse(name)
        state["load_metrics"][parsed_name.job_id()] = LoadJobMetrics(
            parsed_name.job_id(),
            name,
            parsed_name.table_name,
            None,
            None,
            "completed",
            None,
            parsed_name.retry_count,
            external_job_id=f"destination_{name}",
        )._asdict()
    packages.save_load_package_state(load_id, state)

    jobs = packages.get_load_package_info(load_id).jobs
    completed_job = jobs["completed_jobs"][0]
    assert completed_job.external_job_id == f"destination_{completed_name}"
    assert completed_job.asdict()["external_job_id"] == f"destination_{completed_name}"
    assert f"External job id: destination_{completed_name}." in completed_job.asstr()
    assert jobs["failed_jobs"][0].external_job_id == f"destination_{failed_name}"
    # metrics come from an earlier attempt of the retried job
    retried_job = jobs["new_jobs"][0]
    assert retried_job.job_file_info.retry_count == 1
    assert retried_job.external_job_id is None
    assert "External job id" not in retried_job.asstr()

    # failed jobs listed for a completed package carry the external job id too
    packages.complete_loading_package(load_id, "loaded")
    (failed_job,) = packages.list_failed_jobs_infos(load_id)
    assert failed_job.external_job_id == f"destination_{failed_name}"


def test_get_load_package_info_perf(load_storage: LoadStorage) -> None:
    import time

    st_t = time.time()
    for _ in range(10000):
        load_storage.loaded_packages.storage.make_full_path("198291092.121/new/ABD.CX.gx")
        # os.path.basename("198291092.121/new/ABD.CX.gx")
    print(time.time() - st_t)

    st_t = time.time()
    load_id = create_load_package(load_storage.loaded_packages, 10000)
    print(time.time() - st_t)

    st_t = time.time()
    # move half of the files to failed
    for file_name in load_storage.loaded_packages.list_new_jobs(load_id)[:1000]:
        load_storage.loaded_packages.start_job(load_id, os.path.basename(file_name))
        load_storage.loaded_packages.fail_job(
            load_id, os.path.basename(file_name), f"FAILED {file_name}"
        )
    print(time.time() - st_t)

    st_t = time.time()
    load_storage.loaded_packages.get_load_package_info(load_id)
    print(time.time() - st_t)

    st_t = time.time()
    table_stat = {}
    for file in load_storage.loaded_packages.list_new_jobs(load_id):
        parsed = ParsedLoadJobFileName.parse(file)
        table_stat[parsed.table_name] = parsed
    print(time.time() - st_t)


def create_load_package(
    package_storage: PackageStorage, new_jobs: int, table_name="items_1"
) -> str:
    schema = Schema("test")
    load_id = create_load_id()
    package_storage.create_package(load_id, schema=schema)
    add_new_jobs(package_storage, load_id, new_jobs, table_name)
    return load_id


def add_new_jobs(
    package_storage: PackageStorage, load_id: str, new_jobs: int, table_name="items_1"
) -> None:
    for _ in range(new_jobs):
        file_name = PackageStorage.build_job_file_name(
            table_name, ParsedLoadJobFileName.new_file_id(), 0, False, "csv"
        )
        file_path = os.path.join(get_test_storage_root(), file_name)
        with open(file_path, "wt", encoding="utf-8") as f:
            f.write("a|b|c")
        package_storage.import_jobs(load_id, [file_path])


def test_migrate_to_load_package_state() -> None:
    """
    Here we test that an existing load package without a state will not error
    when the user upgrades to a dlt version with the state. we simulate it by
    wiping the state after normalization and see wether anything breaks
    """
    from dlt.destinations import dummy

    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination=dummy(completed_prob=1))

    p.extract([{"id": 1, "name": "dave"}], table_name="person")
    p.normalize()

    # delete load package after normalization
    storage = p._get_load_storage()
    packaged_id = p.list_normalized_load_packages()[0]
    state_path = storage.normalized_packages.get_load_package_state_path(packaged_id)
    storage.storage.delete(join(LoadStorage.NORMALIZED_FOLDER, state_path))

    p.load()


@pytest.mark.parametrize(
    "exception_type",
    ["terminal", "transient"],
)
def test_retry_and_fail_retried_job(
    load_storage: LoadStorage, exception_type: TExceptionType
) -> None:
    load_id = create_load_package(load_storage.new_packages, 1)
    new_job = sorted(load_storage.new_packages.list_new_jobs(load_id))[0]

    # retry twice
    load_storage.new_packages.start_job(load_id, os.path.basename(new_job))
    path = load_storage.new_packages.retry_job(
        load_id, os.path.basename(new_job), "first error!", exception_type
    )
    job = ParsedLoadJobFileName.parse(path)
    assert job.retry_count == 1
    exc_type, exc_msg = load_storage.new_packages.get_last_job_exception(load_id, job)
    assert exc_type == exception_type
    assert exc_msg == "first error!"

    load_storage.new_packages.start_job(load_id, os.path.basename(path))
    retried_path = load_storage.new_packages.retry_job(
        load_id, os.path.basename(path), "second error!", exception_type
    )
    retried_job = ParsedLoadJobFileName.parse(retried_path)
    assert retried_job.retry_count == 2
    exc_type, exc_msg = load_storage.new_packages.get_last_job_exception(load_id, retried_job)
    assert exc_type == exception_type
    assert exc_msg == "second error!"

    # the retried job is returned as pending
    path_in_package, folder = load_storage.new_packages.list_retried_new_jobs(load_id)[0]
    assert folder == "new_jobs"
    assert ParsedLoadJobFileName.parse(os.path.basename(path_in_package)) == retried_job

    # fail the pending job
    load_storage.new_packages.fail_retried_job(load_id, os.path.basename(retried_path))

    # job is now in failed_jobs
    failed_jobs = load_storage.new_packages.list_failed_jobs(load_id)
    assert len(failed_jobs) == 1
    assert os.path.basename(retried_path) in failed_jobs[0]

    # exception is in failed_jobs
    failed_job = ParsedLoadJobFileName.parse(failed_jobs[0])
    failed_message = load_storage.new_packages.get_job_failed_message(load_id, failed_job)
    assert failed_message == "second error!"

    # full per-retry exception history is kept after failing the job
    exceptions_folder = os.path.join(
        load_storage.new_packages.get_package_path(load_id),
        PackageStorage.EXCEPTIONS_FOLDER,
    )
    exc_files = load_storage.new_packages.storage.list_folder_files(
        exceptions_folder, to_root=False
    )
    assert len(exc_files) == 2
    history = load_storage.new_packages.list_job_exceptions(load_id, failed_job)
    assert [(retry, msg) for retry, _, msg in history] == [
        (0, "first error!"),
        (1, "second error!"),
    ]

    # retry the failed job
    retry_again_path = load_storage.new_packages.retry_failed_job(
        load_id, os.path.basename(retried_path)
    )
    retry_again_job = ParsedLoadJobFileName.parse(retry_again_path)
    assert retry_again_job.retry_count == 3

    # job is back in new_jobs
    new_jobs = load_storage.new_packages.list_retried_new_jobs(load_id)
    assert len(new_jobs) == 1
    assert os.path.basename(retry_again_path) in new_jobs[0][0]

    # failed_jobs is now empty
    failed_jobs = load_storage.new_packages.list_failed_jobs(load_id)
    assert len(failed_jobs) == 0

    # exception was moved to exceptions/ folder (marked as terminal)
    exc_type, exc_msg = load_storage.new_packages.get_last_job_exception(load_id, retry_again_job)
    assert exc_type == "terminal"  # always terminal when coming from failed_jobs
    assert exc_msg == "second error!"

    # history grows with the new terminal retry, nothing is discarded
    history = load_storage.new_packages.list_job_exceptions(load_id, retry_again_job)
    assert [(retry, exc_type, msg) for retry, exc_type, msg in history] == [
        (0, exception_type, "first error!"),
        (1, exception_type, "second error!"),
        (2, "terminal", "second error!"),
    ]


def test_list_retried_new_jobs_started_jobs(load_storage: LoadStorage) -> None:
    """Started jobs are listed by their pending transition, without resolving it."""
    load_id = create_load_package(load_storage.new_packages, 1)
    new_job = load_storage.new_packages.list_new_jobs(load_id)[0]
    job_name = os.path.basename(new_job)
    load_storage.new_packages.start_job(load_id, job_name)

    # interrupted job (no marker) is pending a retry
    jobs = load_storage.new_packages.list_retried_new_jobs(load_id)
    assert len(jobs) == 1
    job_file, folder = jobs[0]
    assert folder == "started_jobs"
    assert os.path.basename(job_file) == job_name

    # retry marker keeps the job pending
    load_storage.new_packages.save_pending_transition(load_id, job_name, "retry", "oops")
    assert len(load_storage.new_packages.list_retried_new_jobs(load_id)) == 1
    # completed/failed markers record the outcome - job is no longer pending
    load_storage.new_packages.save_pending_transition(load_id, job_name, "completed")
    assert len(load_storage.new_packages.list_retried_new_jobs(load_id)) == 0
    load_storage.new_packages.save_pending_transition(load_id, job_name, "failed", "fatal")
    assert len(load_storage.new_packages.list_retried_new_jobs(load_id)) == 0
    # nothing was resolved - job is still in started_jobs
    assert len(load_storage.new_packages.list_started_jobs(load_id)) == 1

    # abort of a package with unresolved started jobs is rejected
    with pytest.raises(LoadPackageInconsistent):
        load_storage.new_packages.abort_package(load_id)
    load_storage.new_packages.complete_job(load_id, job_name)
    load_storage.new_packages.abort_package(load_id)


def test_pending_transition_folder_created(load_storage: LoadStorage) -> None:
    """create_package creates .pending_transitions but not .restore (created lazily on snapshot)."""
    load_id, _ = start_loading_file(load_storage, [{"content": "a"}], start_job=False)
    pkg_path = load_storage.normalized_packages.storage.make_full_path(
        load_storage.normalized_packages.get_package_path(load_id)
    )
    assert os.path.isdir(os.path.join(pkg_path, PackageStorage.PENDING_TRANSITIONS_FOLDER))
    assert not os.path.isdir(os.path.join(pkg_path, PackageStorage.RESTORE_FOLDER))


def test_restore_snapshot_roundtrip(load_storage: LoadStorage) -> None:
    """save/load roundtrip; the first snapshot wins; empty snapshot is still a snapshot."""
    packages = load_storage.new_packages
    load_id = create_load_id()
    packages.create_package(load_id, schema=Schema("mock"))
    assert not packages.can_restore_pipeline_state(load_id)
    with pytest.raises(FileNotFoundError):
        packages.load_pipeline_state(load_id)

    schemas = {"event": '{"name": "event"}', "other": '{"name": "other"}'}
    assert packages.save_pipeline_state(load_id, '{"pipeline_name": "p"}', schemas) is True
    assert packages.can_restore_pipeline_state(load_id)
    state_blob, schema_blobs = packages.load_pipeline_state(load_id)
    assert state_blob == '{"pipeline_name": "p"}'
    assert schema_blobs == schemas
    # write once
    assert packages.save_pipeline_state(load_id, "other state", {}) is False
    state_blob, schema_blobs = packages.load_pipeline_state(load_id)
    assert state_blob == '{"pipeline_name": "p"}'
    assert schema_blobs == schemas

    # first run snapshot has no state and no schemas but is complete
    load_id = create_load_id()
    packages.create_package(load_id, schema=Schema("mock"))
    assert packages.save_pipeline_state(load_id, None, {}) is True
    assert packages.can_restore_pipeline_state(load_id)
    assert packages.load_pipeline_state(load_id) == (None, {})


def test_migrate_package_creates_dot_folders(load_storage: LoadStorage) -> None:
    """migration chain backfills .pending_transitions and .exceptions."""
    packages = load_storage.normalized_packages
    load_id = create_load_id()
    packages.create_package(load_id, schema=Schema("mock"))
    for folder in (
        PackageStorage.PENDING_TRANSITIONS_FOLDER,
        PackageStorage.EXCEPTIONS_FOLDER,
    ):
        packages.storage.delete_folder(os.path.join(load_id, folder), recursively=True)
    packages.migrate_package(
        load_id, semver.Version.parse("1.0.0"), semver.Version.parse(LoadStorage.STORAGE_VERSION)
    )
    for folder in (
        PackageStorage.PENDING_TRANSITIONS_FOLDER,
        PackageStorage.EXCEPTIONS_FOLDER,
    ):
        assert packages.storage.has_folder(os.path.join(load_id, folder))


def test_job_import_folders_of_older_package(load_storage: LoadStorage) -> None:
    """A package created by an older dlt version gets the folders for job imports when loading
    starts. An older dlt keeps working on newer storage, so the storage version stays."""
    packages = load_storage.normalized_packages
    load_id = create_load_id()
    packages.create_package(load_id, schema=Schema("mock"))
    folders = (
        os.path.join(load_id, PackageStorage.JOB_IMPORTS_FOLDER),
        packages.get_last_jobs_folder_path(load_id),
    )
    for folder in folders:
        packages.storage.delete_folder(folder)
    assert packages.list_new_jobs(load_id) == []
    packages.complete_job_imports(load_id)
    for folder in folders:
        assert packages.storage.has_folder(folder)


def test_save_load_pending_transition(load_storage: LoadStorage) -> None:
    """save and load round-trip for pending transitions."""
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}], start_job=True, file_count=1
    )
    packages = load_storage.normalized_packages
    fn = file_names[0]

    # no transition yet
    assert packages.load_pending_transition(load_id, fn) is None

    # save completed transition
    packages.save_pending_transition(load_id, fn, "completed")
    result = packages.load_pending_transition(load_id, fn)
    assert result == ("completed", None, None)

    # external job id round trips
    packages.save_pending_transition(load_id, fn, "completed", None, "destination_job_1")
    assert packages.load_pending_transition(load_id, fn) == (
        "completed",
        None,
        "destination_job_1",
    )

    # marker written by older dlt versions has no external job id
    packages.storage.save(
        packages._pending_transition_path(load_id, fn),
        json.dumps({"state": "failed", "failed_message": "oops"}),
    )
    assert packages.load_pending_transition(load_id, fn) == ("failed", "oops", None)


@pytest.mark.parametrize(
    "message",
    [
        "simple error",
        "line one\nline two\nline three",
        "",
        "has\ttabs\tand\nnewlines",
        'contains "quotes" and {braces}',
        None,
    ],
    ids=[
        "single_line",
        "multiline",
        "empty_string",
        "tabs_and_newlines",
        "special_chars",
        "none",
    ],
)
def test_save_load_pending_transition_with_message(load_storage: LoadStorage, message: str) -> None:
    """Failed transitions preserve error messages of any shape."""
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}], start_job=True, file_count=1
    )
    packages = load_storage.normalized_packages
    fn = file_names[0]

    packages.save_pending_transition(load_id, fn, "failed", message)
    state, msg, _ = packages.load_pending_transition(load_id, fn)
    assert state == "failed"
    assert msg == message


def test_clear_pending_transition(load_storage: LoadStorage) -> None:
    """clear_pending_transition removes the marker."""
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}], start_job=True, file_count=1
    )
    packages = load_storage.normalized_packages
    fn = file_names[0]

    packages.save_pending_transition(load_id, fn, "completed")
    assert packages.load_pending_transition(load_id, fn) is not None

    packages.clear_pending_transition(load_id, fn)
    assert packages.load_pending_transition(load_id, fn) is None

    # clearing non-existent is a no-op
    packages.clear_pending_transition(load_id, fn)


def test_list_pending_transitions(load_storage: LoadStorage) -> None:
    """list_pending_transitions returns all marker file names."""
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}, {"content": "b"}], start_job=False, file_count=2
    )
    packages = load_storage.normalized_packages
    for fn in file_names:
        packages.start_job(load_id, fn)

    assert len(packages.list_pending_transitions(load_id)) == 0

    packages.save_pending_transition(load_id, file_names[0], "completed")
    packages.save_pending_transition(load_id, file_names[1], "failed", "err")

    listed = packages.list_pending_transitions(load_id)
    assert set(listed) == set(file_names)


def test_pending_transitions_independent_of_job_folders(
    load_storage: LoadStorage,
) -> None:
    """Pending transitions do not appear in WORKING_FOLDERS job listings."""
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}], start_job=True, file_count=1
    )
    packages = load_storage.normalized_packages
    fn = file_names[0]

    packages.save_pending_transition(load_id, fn, "completed")

    # pending transition must not leak into get_load_package_jobs
    all_jobs = packages.get_load_package_jobs(load_id)
    all_file_names = [j.file_name() for jobs in all_jobs.values() for j in jobs]
    # the actual job file is in started_jobs
    assert fn in all_file_names
    # but .pending_transitions folder is not iterated
    total = sum(len(v) for v in all_jobs.values())
    assert total == 1  # only the one real job


def test_save_pending_transition_overwrites(load_storage: LoadStorage) -> None:
    """A second save replaces the previous pending transition."""
    load_id, file_names = start_loading_files(
        load_storage, [{"content": "a"}], start_job=True, file_count=1
    )
    packages = load_storage.normalized_packages
    fn = file_names[0]

    packages.save_pending_transition(load_id, fn, "completed")
    packages.save_pending_transition(load_id, fn, "failed", "oops")

    state, msg, _ = packages.load_pending_transition(load_id, fn)
    assert state == "failed"
    assert msg == "oops"


def _write_sql_job_file(folder: Path, table_name: str) -> str:
    """Writes a job file to `folder`, outside of the package storage, returns its path"""
    file_name = ParsedLoadJobFileName(table_name, uniq_id(), 0, "sql").file_name()
    job_file_path = str(folder / file_name)
    with open(job_file_path, "w", encoding="utf-8") as f:
        f.write("SELECT 1")
    return job_file_path


def _file_names(job_file_paths: Sequence[str]) -> Set[str]:
    return {os.path.basename(path) for path in job_file_paths}


@pytest.mark.parametrize(
    "atomic_renames", [True, False], ids=["atomic-renames", "no-atomic-renames"]
)
@pytest.mark.parametrize("last_jobs_count", [0, 1], ids=["no-last-jobs", "with-last-job"])
@pytest.mark.parametrize(
    "crash_on,jobs_before_resume,imported",
    [(None, 3, True), (("save", 1), 0, False), (("atomic_rename", 2), 1, True)],
    ids=["no-crash", "crash-on-commit", "crash-after-commit"],
)
def test_import_jobs_all_or_none(
    load_storage: LoadStorage,
    crash_on: Optional[Tuple[str, int]],
    jobs_before_resume: int,
    imported: bool,
    last_jobs_count: int,
    atomic_renames: bool,
    tmp_path: Path,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Many jobs are imported together: after a crash all or none of them are in new_jobs."""
    if not atomic_renames:
        request.getfixturevalue("no_atomic_renames")
    load_id = create_load_id()
    packages = load_storage.normalized_packages
    packages.create_package(load_id, schema=Schema("mock"))
    job_file_paths = [
        _write_sql_job_file(tmp_path, table_name)
        for table_name in ("root", "root__nested", "root__nested__deep")
    ]
    last_job_file_paths = job_file_paths[:last_jobs_count]
    job_file_paths = job_file_paths[last_jobs_count:]

    # crash on the n-th call of a storage method
    with monkeypatch.context() as m:
        if crash_on:
            method_name, crash_on_call = crash_on
            method = getattr(packages.storage, method_name)
            calls = 0

            def _crash(*args: Any, **kwargs: Any) -> Any:
                nonlocal calls
                calls += 1
                if calls == crash_on_call:
                    raise RuntimeError("crash")
                return method(*args, **kwargs)

            m.setattr(packages.storage, method_name, _crash)
            with pytest.raises(RuntimeError):
                packages.import_jobs(load_id, job_file_paths, last_job_file_paths)
        else:
            packages.import_jobs(load_id, job_file_paths, last_job_file_paths)
    assert len(packages.list_new_jobs(load_id)) == jobs_before_resume

    # the resumed package completes or discards the import
    packages.complete_job_imports(load_id)
    new_jobs = packages.list_new_jobs(load_id)
    expected_jobs = job_file_paths + last_job_file_paths if imported else []
    assert _file_names(new_jobs) == _file_names(expected_jobs)
    last_jobs = [job for job in new_jobs if PackageStorage.is_last_job(job)]
    assert _file_names(last_jobs) == _file_names(last_job_file_paths if imported else [])
    imports_folder = join(packages.get_package_path(load_id), PackageStorage.JOB_IMPORTS_FOLDER)
    assert packages.storage.list_folder_dirs(imports_folder) == []


def test_last_jobs(load_storage: LoadStorage, tmp_path: Path) -> None:
    """A job that runs last is a new job listed after the other new jobs."""
    load_id, file_name = start_loading_file(load_storage, [{"content": "a"}], start_job=False)
    packages = load_storage.normalized_packages
    last_job_file_path = _write_sql_job_file(tmp_path, "mock_table")
    last_file_name = os.path.basename(last_job_file_path)
    packages.import_jobs(load_id, [], [last_job_file_path])

    new_jobs = packages.list_new_jobs(load_id)
    assert [os.path.basename(job) for job in new_jobs] == [file_name, last_file_name]
    assert [PackageStorage.is_last_job(job) for job in new_jobs] == [False, True]
    package_info = assert_package_info(load_storage, load_id, "normalized", "new_jobs", 2)
    assert {Path(job.file_path).parent.name for job in package_info.jobs["new_jobs"]} == {
        PackageStorage.NEW_JOBS_FOLDER,
        PackageStorage.LAST_JOBS_FOLDER,
    }

    # a waiting last job makes a package with completed jobs partially loaded
    assert PackageStorage.is_package_partially_loaded(package_info) is False
    packages.start_job(load_id, file_name)
    packages.complete_job(load_id, file_name)
    package_info = load_storage.get_load_package_info(load_id)
    assert PackageStorage.is_package_partially_loaded(package_info) is True

    # starts like any other new job
    packages.start_job(load_id, last_file_name)
    assert packages.list_new_jobs(load_id) == []
    assert_package_info(load_storage, load_id, "normalized", "started_jobs")


def test_progress_write_and_collect(load_storage: LoadStorage) -> None:
    """Tests PackageStorage progress file IPC: write, collect, cleanup."""
    from dlt.common import json

    load_id = uniq_id()
    load_storage.new_packages.create_package(load_id)
    pkg = load_storage.new_packages

    # create progress dir
    pkg.create_progress_dir(load_id)
    progress_dir = pkg.get_progress_dir(load_id)
    assert pkg.storage.has_folder(progress_dir)

    # collect on empty dir returns empty
    assert pkg.collect_progress(load_id) == {}

    # write progress files and verify they are .progress.json with valid JSON
    pkg.write_progress(load_id, {"users": 50, "orders": 30})
    pkg.write_progress(load_id, {"users": 25, "products": 10})
    files = pkg.storage.list_folder_files(progress_dir, to_root=False)
    assert len(files) == 2
    for name in files:
        assert name.endswith(".progress.json")
        data = json.loads(pkg.storage.load(join(progress_dir, name)))
        assert isinstance(data, dict)
        assert all(isinstance(v, int) for v in data.values())

    # collect aggregates across files and consumes them
    result = pkg.collect_progress(load_id)
    assert result == {"users": 75, "orders": 30, "products": 10}

    # after collect, files are consumed
    assert pkg.collect_progress(load_id) == {}
    assert pkg.storage.list_folder_files(progress_dir, to_root=False) == []

    # write_progress with empty dict is a no-op
    pkg.write_progress(load_id, {})
    assert pkg.storage.list_folder_files(progress_dir, to_root=False) == []
    assert pkg.collect_progress(load_id) == {}

    # cleanup removes the directory
    pkg.cleanup_progress(load_id)
    assert not pkg.storage.has_folder(progress_dir)

    # cleanup on non-existent dir is safe
    pkg.cleanup_progress(load_id)
