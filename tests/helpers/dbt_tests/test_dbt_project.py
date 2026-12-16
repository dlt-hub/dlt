import os
import sys
from importlib.metadata import PackageNotFoundError, version as package_version
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple
from unittest.mock import patch

import pytest
from git import Repo

from dlt.common import json
from dlt.common.configuration import resolve_configuration
from dlt.common.exceptions import TransientException
from dlt.common.libs.git import find_dirty_clone
from dlt.common.runners import Venv
from dlt.common.storages import FileStorage
from dlt.destinations.impl.postgres.configuration import PostgresClientConfiguration
from dlt.helpers.dbt import (
    DBTRetryInfo,
    FetchedPackage,
    fetch_package,
    get_installed_dbt_version,
    is_dbt_adapter_installed,
    read_profiles,
    read_retry_info,
)
from dlt.helpers.dbt.configuration import DBT_LOAD_ID_ENV, DBT_TARGET_ENV, DBTRunnerConfiguration
from dlt.helpers.dbt.exceptions import (
    DBTNodeResult,
    DBTProcessingError,
    DBTTerminalError,
    DBTTransientError,
    IncrementalSchemaOutOfSyncError,
    PrerequisitesException,
)
from dlt.helpers.dbt.project import find_flag_value, find_projects, read_project_name
from dlt.helpers.dbt.run_results import FAIL_FAST_SKIP_MESSAGE
from dlt.helpers.dbt.runner import DLT_PROFILES_FOLDER, DBTPackageRunner

from tests.helpers.dbt_tests.utils import create_postgres_config, write_file
from tests.utils import preserve_environ, test_storage

PACKAGE_ORIGIN_URL = "https://example.com/dlt-hub/dbt_shop.git"
"""Url of the bare repo of `package_origin`, git rewrites it to the local path."""
COMMAND_ENV = ("DBT_TARGET_PATH", "DBT_LOG_PATH", "DBT_LOG_FORMAT_FILE")


def _commit_file(work: Repo, file_name: str, content: str) -> str:
    """Commits `file_name` with `content` in `work` and returns the commit sha."""
    write_file(os.path.join(work.working_dir, file_name), content)
    work.index.add([file_name])
    return work.index.commit(f"change {file_name}").hexsha


@pytest.fixture
def package_origin(test_storage: FileStorage) -> Iterator[Repo]:
    """A working repo that pushes to a bare repo cloned from `PACKAGE_ORIGIN_URL`.

    `main` has `docs/index.md` and the `shop` dbt project in `analytics`, tag `v1` points to its
    head.
    """
    origin_path = test_storage.make_full_path("dbt_shop.git")
    with Repo.init(origin_path, bare=True, initial_branch="main") as origin:
        # lets a sparse clone skip blobs, like github does
        origin.git.config("uploadpack.allowFilter", "true")
    os.environ["GIT_CONFIG_COUNT"] = "1"
    os.environ["GIT_CONFIG_KEY_0"] = f"url.{Path(origin_path).as_uri()}.insteadOf"
    os.environ["GIT_CONFIG_VALUE_0"] = PACKAGE_ORIGIN_URL
    with Repo.init(test_storage.make_full_path("dbt_shop_work"), initial_branch="main") as work:
        work.create_remote("origin", origin_path)
        _commit_file(work, os.path.join("docs", "index.md"), "docs")
        _commit_file(work, os.path.join("analytics", "dbt_project.yml"), "name: shop\n")
        work.create_tag("v1")
        work.git.push("origin", "main", "v1")
        yield work


@pytest.mark.parametrize(
    "params,expected",
    [
        (["--target-path", "out"], "out"),
        (["--select", "a", "--target-path=out"], "out"),
        (["--target-path"], None),
        (["--select", "a"], None),
    ],
    ids=["separate-value", "equals-value", "no-value", "missing"],
)
def test_find_flag_value(params: List[str], expected: Optional[str]) -> None:
    assert find_flag_value(params, "--target-path") == expected


def test_find_projects_and_read_project_name(test_storage: FileStorage) -> None:
    root = test_storage.make_full_path("projects")
    for folder, project in [
        ("", 'name: "root_project"'),
        ("shop", 'name: "shop"'),
        # a duplicate name at the depth limit
        (os.path.join("teams", "a", "shop"), 'name: "shop"'),
        (os.path.join("teams", "a", "b", "deep"), 'name: "deep"'),
        (".hidden", 'name: "hidden"'),
        (os.path.join("shop", "dbt_packages", "dbt_utils"), 'name: "dbt_utils"'),
        (os.path.join("venv", "lib"), 'name: "venv_lib"'),
        ("rendered", "name: \"{{ env_var('NAME') }}\""),
        ("unnamed", "version: 2"),
    ]:
        write_file(os.path.join(root, folder, "dbt_project.yml"), project + "\n")

    assert read_project_name(os.path.join(root, "shop")) == "shop"
    # only dbt renders jinja
    assert read_project_name(os.path.join(root, "rendered")) is None
    assert read_project_name(os.path.join(root, "unnamed")) is None
    assert read_project_name(os.path.join(root, "teams")) is None

    assert find_projects(root) == {
        "root_project": [root],
        "shop": [os.path.join(root, "shop"), os.path.join(root, "teams", "a", "shop")],
    }
    assert find_projects(root, max_depth=4)["deep"] == [
        os.path.join(root, "teams", "a", "b", "deep")
    ]
    assert find_projects(root, max_depth=0) == {"root_project": [root]}
    assert find_projects(test_storage.make_full_path("missing")) == {}


def test_fetch_package_local_folder(test_storage: FileStorage) -> None:
    package_path = test_storage.make_full_path("package")
    repos_dir = test_storage.make_full_path("repos")
    assert fetch_package(package_path, repos_dir) == FetchedPackage(package_path, None)
    assert fetch_package(package_path, repos_dir, subdir="analytics") == FetchedPackage(
        os.path.join(package_path, "analytics"), None
    )
    assert not os.path.exists(repos_dir)


def test_fetch_package_from_git(test_storage: FileStorage, package_origin: Repo) -> None:
    repos_dir = test_storage.make_full_path("repos")
    clone_path = os.path.join(repos_dir, "dbt_shop")
    v1_sha = package_origin.head.commit.hexsha
    package_origin.git.checkout("-b", "feat")
    feat_sha = _commit_file(
        package_origin, os.path.join("analytics", "dbt_project.yml"), "name: shop_feat\n"
    )
    package_origin.git.push("origin", "feat")

    fetched = fetch_package(PACKAGE_ORIGIN_URL, repos_dir, branch="v1", subdir="analytics")
    assert fetched == FetchedPackage(os.path.join(clone_path, "analytics"), v1_sha)
    assert read_project_name(fetched.package_path) == "shop"
    # only the folder of the project is checked out
    assert not os.path.exists(os.path.join(clone_path, "docs"))

    # a second fetch of the tag reuses the clone
    reuse_marker = os.path.join(clone_path, ".git", "dlt_reuse_marker")
    write_file(reuse_marker, "")
    assert fetch_package(PACKAGE_ORIGIN_URL, repos_dir, branch="v1", subdir="analytics") == fetched
    assert os.path.isfile(reuse_marker)

    # `dbt deps` changed a tracked file: `keep_dirty_clone` uses the clone as it is
    project_file = os.path.join(fetched.package_path, "dbt_project.yml")
    write_file(project_file, "name: changed_by_dbt\n")
    kept = fetch_package(
        PACKAGE_ORIGIN_URL, repos_dir, branch="v1", subdir="analytics", keep_dirty_clone=True
    )
    assert kept == fetched
    assert read_project_name(fetched.package_path) == "changed_by_dbt"
    assert os.path.isfile(reuse_marker)
    # without `keep_dirty_clone` dlt clones anew
    assert fetch_package(PACKAGE_ORIGIN_URL, repos_dir, branch="v1", subdir="analytics") == fetched
    assert read_project_name(fetched.package_path) == "shop"
    assert not os.path.isfile(reuse_marker)

    # another revision is cloned anew also with `keep_dirty_clone`
    write_file(project_file, "name: changed_by_dbt\n")
    fetched = fetch_package(
        PACKAGE_ORIGIN_URL, repos_dir, branch="feat", subdir="analytics", keep_dirty_clone=True
    )
    assert fetched.commit == feat_sha
    assert read_project_name(fetched.package_path) == "shop_feat"

    # a clone of another repository with the same name is not kept
    write_file(project_file, "name: changed_by_dbt\n")
    assert find_dirty_clone(PACKAGE_ORIGIN_URL, repos_dir, "feat") == clone_path
    assert find_dirty_clone("https://example.com/other/dbt_shop.git", repos_dir, "feat") is None

    # the default branch in the full clone
    assert fetch_package(PACKAGE_ORIGIN_URL, repos_dir) == FetchedPackage(clone_path, v1_sha)
    assert os.path.isfile(os.path.join(clone_path, "docs", "index.md"))


def test_runner_fetches_git_package(test_storage: FileStorage, package_origin: Repo) -> None:
    working_dir = test_storage.make_full_path("repos")
    config = resolve_configuration(
        DBTRunnerConfiguration(),
        explicit_value={
            "package_location": PACKAGE_ORIGIN_URL,
            "package_repository_branch": "v1",
            "package_subdir": "analytics",
        },
    )
    runner = DBTPackageRunner(Venv.restore_current(), None, working_dir, "raw", config)
    assert runner.package_path == os.path.join(working_dir, "dbt_shop", "analytics")
    assert runner.package_commit is None
    runner.ensure_newest_package()
    assert runner.package_commit == package_origin.head.commit.hexsha
    assert read_project_name(runner.package_path) == "shop"


def test_installed_dbt_version() -> None:
    try:
        expected: Optional[str] = package_version("dbt-core")
    except PackageNotFoundError:
        expected = None
    assert get_installed_dbt_version() == expected
    # asks the environment of a venv in a process of its own
    assert get_installed_dbt_version(Venv.restore(sys.prefix)) == expected
    assert is_dbt_adapter_installed("no_such_destination") is False


def _create_runner(
    package_path: str,
    credentials: Optional[PostgresClientConfiguration],
    explicit: Dict[str, Any],
) -> DBTPackageRunner:
    config = resolve_configuration(
        DBTRunnerConfiguration(), explicit_value={"package_location": package_path, **explicit}
    )
    return DBTPackageRunner(Venv.restore_current(), credentials, package_path, "raw", config)


def _fake_dbt_process(calls: List[Dict[str, Any]]) -> Any:
    def _iter_stdout_with_result(
        venv: Venv, command: str, *args: Any, env: Optional[Dict[str, str]] = None
    ) -> Iterator[str]:
        script = args[-1]
        environ = dict(os.environ if env is None else env)
        calls.append({"script": script, "target": environ.get(DBT_TARGET_ENV), "environ": environ})
        return []  # type: ignore[return-value]
        yield

    return _iter_stdout_with_result


def test_runner_profile_settings(test_storage: FileStorage) -> None:
    package_path = test_storage.make_full_path("package")
    os.makedirs(package_path)
    credentials = create_postgres_config()

    # dlt's bundled profile of the destination, written with its authentication to the working dir
    runner = _create_runner(package_path, credentials, {})
    assert runner.config.package_profiles_dir == os.path.join(package_path, DLT_PROFILES_FOLDER)
    assert runner.config.package_profile_name == "postgres"
    written = read_profiles(runner.config.package_profiles_dir)["postgres"]
    assert written["outputs"][written["target"]]["host"].startswith("{{ env_var(")

    # a profile of the user is kept
    runner = _create_runner(package_path, credentials, {"package_profile_name": "analytics"})
    assert runner.config.package_profile_name == "analytics"

    # without the bundled profile, dbt finds the folder and the profile name
    runner = _create_runner(package_path, credentials, {"create_package_profile": False})
    assert runner.config.package_profiles_dir is None
    assert runner.config.package_profile_name is None

    # without credentials there is no profile of a destination
    runner = _create_runner(package_path, None, {})
    assert runner.config.package_profile_name is None
    assert runner._get_package_vars() == {"source_dataset_name": "raw"}
    runner.source_dataset_name = ""
    # the package keeps its own default of an empty dataset
    assert runner._get_package_vars() == {}

    # dbt runs in the package folder, so the paths of a local package are absolute
    relative_path = os.path.relpath(package_path)
    runner = DBTPackageRunner(
        Venv.restore_current(),
        credentials,
        relative_path,
        "raw",
        resolve_configuration(
            DBTRunnerConfiguration(),
            explicit_value={"package_location": relative_path, "package_subdir": "shop"},
        ),
    )
    assert runner.working_dir == package_path
    assert runner.package_path == os.path.join(package_path, "shop")
    assert runner.config.package_profiles_dir == os.path.join(package_path, DLT_PROFILES_FOLDER)


def test_runner_passes_target_and_profiles_dir(test_storage: FileStorage) -> None:
    package_path = test_storage.make_full_path("package")
    write_file(os.path.join(package_path, "profiles.yml"), "{}")
    calls: List[Dict[str, Any]] = []
    runner = _create_runner(
        package_path, None, {"create_package_profile": False, "package_target": "prod"}
    )
    with patch("dlt.helpers.dbt.runner.iter_stdout_with_result", _fake_dbt_process(calls)):
        runner.run([])
        # a user target does not leak out of the command
        assert DBT_TARGET_ENV not in os.environ
        runner.config.package_target = None
        os.environ[DBT_TARGET_ENV] = "from_env"
        runner.run([])
    assert calls[0]["target"] == "prod"
    # dbt reads `DBT_TARGET` when the runner has no target
    assert calls[1]["target"] == "from_env"
    # profiles of the package, as dbt finds them, and no profile name
    for call in calls:
        assert repr(os.path.abspath(package_path)) in call["script"]
        assert "'run', " + repr(os.path.abspath(package_path)) + ", None" in call["script"]


def test_runner_command_env(test_storage: FileStorage) -> None:
    package_path = test_storage.make_full_path("package")
    write_file(os.path.join(package_path, "dbt_project.yml"), "name: shop\ntarget-path: built\n")
    runner = _create_runner(
        package_path,
        None,
        {
            "package_target_path": "run_target",
            "package_log_path": "run_logs",
            "package_log_format_file": "json",
        },
    )
    target_dir = os.path.join(package_path, "run_target")
    assert runner.target_dir == target_dir
    calls: List[Dict[str, Any]] = []
    with patch("dlt.helpers.dbt.runner.iter_stdout_with_result", _fake_dbt_process(calls)):
        runner.run_all(load_id="1712.1")
        # the environment of the process stays intact
        for key in COMMAND_ENV + (DBT_LOAD_ID_ENV,):
            assert key not in os.environ
        # the configured target path replaces the variable of the environment
        os.environ["DBT_TARGET_PATH"] = "env_target"
        runner.run_all()

    # deps, seed and run in each `run_all`
    assert len(calls) == 6
    assert "'seed', " in calls[1]["script"]
    for call in calls[:3]:
        assert {key: call["environ"].get(key) for key in COMMAND_ENV} == {
            "DBT_TARGET_PATH": target_dir,
            "DBT_LOG_PATH": "run_logs",
            "DBT_LOG_FORMAT_FILE": "json",
        }
    # the load id goes to seed and run in the environment, not in a variable
    assert [call["environ"].get(DBT_LOAD_ID_ENV) for call in calls[:3]] == [
        None,
        "1712.1",
        "1712.1",
    ]
    assert all("load_id" not in call["script"] for call in calls)
    for call in calls[3:]:
        assert call["environ"]["DBT_TARGET_PATH"] == target_dir
        assert DBT_LOAD_ID_ENV not in call["environ"]

    # without a target path, dbt picks the folder itself
    calls.clear()
    runner.config.package_target_path = None
    with patch("dlt.helpers.dbt.runner.iter_stdout_with_result", _fake_dbt_process(calls)):
        runner.run([])
    assert calls[0]["environ"]["DBT_TARGET_PATH"] == "env_target"


def test_runner_target_dir(test_storage: FileStorage) -> None:
    package_path = test_storage.make_full_path("package")
    runner = _create_runner(package_path, None, {})
    # dbt's default without `dbt_project.yml`
    assert runner.target_dir == os.path.join(package_path, "target")
    write_file(os.path.join(package_path, "dbt_project.yml"), "name: shop\ntarget-path: built\n")
    assert runner.target_dir == os.path.join(package_path, "built")
    # the environment comes before the project file, as in dbt
    os.environ["DBT_TARGET_PATH"] = "env_target"
    assert runner.target_dir == os.path.join(package_path, "env_target")
    absolute = test_storage.make_full_path("absolute_target")
    runner = _create_runner(package_path, None, {"package_target_path": absolute})
    assert runner.target_dir == absolute
    # only dbt renders jinja, so the default folder is used
    del os.environ["DBT_TARGET_PATH"]
    write_file(
        os.path.join(package_path, "dbt_project.yml"),
        "name: shop\ntarget-path: \"{{ env_var('MY_TARGET') }}\"\n",
    )
    runner = _create_runner(package_path, None, {})
    assert runner.target_dir == os.path.join(package_path, "target")


def test_run_all_commands(test_storage: FileStorage) -> None:
    package_path = test_storage.make_full_path("package")
    os.makedirs(package_path)
    runner = _create_runner(package_path, create_postgres_config(), {})
    executed: List[Tuple[str, Optional[str]]] = []

    def _run_dbt_command(
        command: str,
        command_args: Sequence[str] = None,
        package_vars: Any = None,
        load_id: Optional[str] = None,
    ) -> List[Any]:
        executed.append((command, load_id))
        if command == "test":
            raise DBTTerminalError(command, [_node("fail", "Got 3 results")], None)
        return []

    with patch.object(runner, "_run_dbt_command", _run_dbt_command):
        runner.run_all(load_id="1712.1")
        # all commands but `dbt deps` get the load id
        assert executed == [("deps", None), ("seed", "1712.1"), ("run", "1712.1")]
        # failing tests of the sources mean that their data is not loaded yet
        with pytest.raises(PrerequisitesException) as py_exc:
            runner.run_all(source_tests_selector="source:*")
        assert isinstance(py_exc.value, TransientException)
        assert isinstance(py_exc.value.args[0], DBTTerminalError)


def test_seed_command(test_storage: FileStorage) -> None:
    package_path = test_storage.make_full_path("package")
    os.makedirs(package_path)
    runner = _create_runner(package_path, create_postgres_config(), {})
    calls: List[Dict[str, Any]] = []
    with patch("dlt.helpers.dbt.runner.iter_stdout_with_result", _fake_dbt_process(calls)):
        runner.seed(["--full-refresh"], destination_dataset_name="shop", load_id="1712.1")
    assert len(calls) == 1
    script = calls[0]["script"]
    assert "'seed', " in script
    assert "['--full-refresh']" in script
    assert "'destination_dataset_name': 'shop'" in script
    # the load id goes in an environment variable: a variable that changes in every run would
    # make dbt parse the whole project again
    assert "load_id" not in script
    assert calls[0]["environ"][DBT_LOAD_ID_ENV] == "1712.1"
    assert DBT_LOAD_ID_ENV not in os.environ


def test_retry_keeps_the_failed_command(test_storage: FileStorage) -> None:
    package_path = test_storage.make_full_path("package")
    os.makedirs(package_path)
    runner = _create_runner(package_path, create_postgres_config(), {})
    run_results_path = os.path.join(runner.target_dir, "run_results.json")
    _write_run_results(
        run_results_path, "run", [("model.shop.orders", "error")], dbt_vars={"x": "marts"}
    )
    state_path = os.path.join(package_path, "state", "run_results.json")
    _write_run_results(
        state_path, "run", [("model.shop.orders", "error")], {"DLT_LOAD_ID": "1711.1"}
    )
    calls: List[Dict[str, Any]] = []
    with patch("dlt.helpers.dbt.runner.iter_stdout_with_result", _fake_dbt_process(calls)):
        # dbt retries with the variables of the failed command, the load id is in its results
        runner.retry()
        # passed variables replace them
        runner.retry(destination_dataset_name="other", load_id="1713.1")
        runner.retry(["--state", "state"])
        assert os.path.isfile(run_results_path)
        # results of an earlier command are not read when dbt stops before it writes new ones
        runner.run([])
        assert not os.path.isfile(run_results_path)

    assert "(), {'x': 'marts'})" in calls[0]["script"]
    assert calls[0]["environ"][DBT_LOAD_ID_ENV] == "1712.1"
    assert "'destination_dataset_name': 'other'" in calls[1]["script"]
    assert calls[1]["environ"][DBT_LOAD_ID_ENV] == "1713.1"
    assert calls[2]["environ"][DBT_LOAD_ID_ENV] == "1711.1"


@pytest.mark.parametrize("command", ["run", "build"], ids=["run", "build"])
@pytest.mark.parametrize("auto_full_refresh", [True, False], ids=["refresh", "no-refresh"])
def test_out_of_sync_runs_command_again_with_full_refresh(
    test_storage: FileStorage, command: str, auto_full_refresh: bool
) -> None:
    package_path = test_storage.make_full_path("package")
    os.makedirs(package_path)
    runner = _create_runner(
        package_path,
        create_postgres_config(),
        {"auto_full_refresh_when_out_of_sync": auto_full_refresh},
    )
    executed: List[Tuple[str, List[str]]] = []

    def _run_dbt_command(
        command: str,
        command_args: Sequence[str] = None,
        package_vars: Any = None,
        load_id: Optional[str] = None,
    ) -> List[Any]:
        command_args = list(command_args or ())
        executed.append((command, command_args))
        if command in ("run", "build") and "--full-refresh" not in command_args:
            raise IncrementalSchemaOutOfSyncError(DBTTerminalError(command, [], None))
        return []

    with patch.object(runner, "_run_dbt_command", _run_dbt_command):
        if auto_full_refresh:
            getattr(runner, command)(["--fail-fast"])
        else:
            with pytest.raises(IncrementalSchemaOutOfSyncError):
                getattr(runner, command)(["--fail-fast"])
        expected = [(command, ["--fail-fast"])]
        if auto_full_refresh:
            # the whole command runs again
            expected.append((command, ["--fail-fast", "--full-refresh"]))
        assert executed == expected

        if command == "build":
            return
        # `run_all` gets the rerun from the bare command
        executed.clear()
        if auto_full_refresh:
            runner.run_all(run_params=["--fail-fast"])
            assert executed[-2:] == expected
        else:
            with pytest.raises(IncrementalSchemaOutOfSyncError):
                runner.run_all(run_params=["--fail-fast"])
            assert executed[-1:] == expected


def _node(status: str, message: Optional[str], name: Optional[str] = None) -> DBTNodeResult:
    return DBTNodeResult(name or "model_" + status.replace(" ", "_"), message, 0.1, status)


@pytest.mark.parametrize(
    "nodes,exception_type,is_transient",
    [
        (
            [
                _node("error", "Compilation Error in model orders (models/orders.sql)"),
                _node("runtime error", "Runtime Error in model customers"),
            ],
            None,
            False,
        ),
        ([_node("runtime error", "Runtime Error in model x"), _node("skipped", None)], None, True),
        ([_node("error", "Database Error in model x"), _node("fail", "Got 3 results")], None, True),
        ([_node("partial success", "batches failed")], None, True),
        ([_node("fail", "Got 3 results"), _node("pass", "PASS")], None, False),
        # `--fail-fast` skips the nodes that run, then writes the errors of their cancelled queries
        (
            [
                _node("fail", "Got 3 results"),
                _node("skipped", FAIL_FAST_SKIP_MESSAGE, "orders"),
                _node("error", "Database Error in model orders: canceling statement", "orders"),
            ],
            None,
            False,
        ),
        (
            [
                _node("error", "Database Error in model customers"),
                _node("skipped", FAIL_FAST_SKIP_MESSAGE, "not_null_id"),
                _node("error", "Database Error in test not_null_id: canceled", "not_null_id"),
            ],
            None,
            True,
        ),
        ([], "FailedToConnectError", True),
        ([], "DbtProjectError", False),
        # a dbt process with an older dlt does not send the exception
        ([], None, False),
    ],
    ids=[
        "compilation-error",
        "runtime-error",
        "error-and-fail",
        "partial-success",
        "failing-test",
        "fail-fast-failing-test",
        "fail-fast-error",
        "no-connection",
        "project-error",
        "unknown",
    ],
)
def test_failed_command_is_transient_or_terminal(
    test_storage: FileStorage,
    nodes: List[DBTNodeResult],
    exception_type: Optional[str],
    is_transient: bool,
) -> None:
    package_path = test_storage.make_full_path("package")
    os.makedirs(package_path)
    runner = _create_runner(package_path, create_postgres_config(), {})

    def _iter_stdout_with_result(venv: Venv, command: str, *args: Any, env: Any) -> Iterator[str]:
        raise DBTProcessingError("run", nodes, "dbt_results", exception_type, "dbt said no")
        yield

    with patch("dlt.helpers.dbt.runner.iter_stdout_with_result", _iter_stdout_with_result):
        with pytest.raises(DBTProcessingError) as py_exc:
            runner.run(load_id="1712.1")
    error = py_exc.value
    assert isinstance(error, DBTTransientError if is_transient else DBTTerminalError)
    assert error.command == "run"
    assert error.dbt_results == "dbt_results"
    assert error.exception_type == exception_type
    assert [res._replace(load_id=None) for res in error.run_results] == nodes
    # the runner sets the load id on node results
    assert all(res.load_id == "1712.1" for res in error.run_results)


def _write_run_results(
    path: str,
    which: str,
    results: Sequence[Tuple[str, ...]],
    metadata_env: Optional[Dict[str, str]] = None,
    dbt_vars: Optional[Dict[str, str]] = None,
    dlt_metadata: Optional[Dict[str, Any]] = None,
) -> None:
    """Writes `run_results.json` with `results` of `(unique id, status)` or
    `(unique id, status, message)`."""
    run_results = {
        **(dlt_metadata or {}),
        "metadata": {
            "invocation_id": "a6d5",
            "env": {"DLT_LOAD_ID": "1712.1"} if metadata_env is None else metadata_env,
        },
        "args": {"which": which, "vars": dbt_vars or {}},
        "results": [
            {
                "unique_id": unique_id,
                "status": status,
                "message": (
                    message[0]
                    if message
                    else "Runtime Error in model" if status == "error" else None
                ),
            }
            for unique_id, status, *message in results
        ],
    }
    write_file(path, json.dumps(run_results))


def test_read_retry_info(test_storage: FileStorage) -> None:
    os.makedirs(test_storage.make_full_path("target"))
    path = test_storage.make_full_path(os.path.join("target", "run_results.json"))
    # no dbt command wrote results
    assert read_retry_info(path) is None

    # `--fail-fast` writes all remaining nodes as skipped, hooks are not retried by `dbt run`
    _write_run_results(
        path,
        "run",
        [
            ("model.shop.customers", "success"),
            ("model.shop.orders", "error"),
            ("model.shop.payments", "skipped"),
            ("operation.shop.shop-on-run-end-0", "skipped"),
        ],
    )
    assert read_retry_info(path) == DBTRetryInfo(
        command="run",
        invocation_id="a6d5",
        load_id="1712.1",
        node_ids=["model.shop.orders", "model.shop.payments"],
        is_transient=True,
        dlt_metadata={},
    )

    # a failing test is terminal
    _write_run_results(
        path,
        "test",
        [("test.shop.not_null_orders_id", "fail"), ("test.shop.unique_orders_id", "pass")],
    )
    info = read_retry_info(path)
    assert info.command == "test"
    assert info.node_ids == ["test.shop.not_null_orders_id"]
    assert info.is_transient is False

    # `--fail-fast` skips a test that runs, then writes its failure when it cancels its connection
    _write_run_results(
        path,
        "test",
        [
            ("test.shop.not_null_orders_id", "fail"),
            ("test.shop.unique_orders_id", "skipped", FAIL_FAST_SKIP_MESSAGE),
            ("test.shop.unique_orders_id", "error"),
        ],
    )
    info = read_retry_info(path)
    assert info.node_ids == ["test.shop.not_null_orders_id", "test.shop.unique_orders_id"]
    # the failing test decides, not the test that was cancelled
    assert info.is_transient is False

    # `dbt run-operation` retries its hook
    _write_run_results(path, "run-operation", [("operation.shop.grant", "error")])
    assert read_retry_info(path).node_ids == ["operation.shop.grant"]

    # earlier versions of dlt passed the load id in a variable, plain dbt passes none
    failed_model = [("model.shop.orders", "error")]
    _write_run_results(path, "run", failed_model, {}, {"load_id": "1711.1"})
    assert read_retry_info(path).load_id == "1711.1"
    _write_run_results(path, "run", failed_model, {})
    assert read_retry_info(path).load_id is None

    # all nodes passed or `dbt retry` had nothing to run
    _write_run_results(path, "run", [("model.shop.customers", "success")])
    assert read_retry_info(path).node_ids == []
    _write_run_results(path, "run", [])
    assert read_retry_info(path).node_ids == []

    # `dbt retry` runs the nodes that warned when `DBT_WARN_ERROR` is set
    warned = [("test.shop.unique_orders_id", "warn")]
    _write_run_results(path, "test", warned)
    assert read_retry_info(path).node_ids == []
    os.environ["DBT_WARN_ERROR"] = "true"
    assert read_retry_info(path).node_ids == ["test.shop.unique_orders_id"]
    del os.environ["DBT_WARN_ERROR"]

    # the keys that dlt adds to a copy of the run results come back as they are
    dlt_metadata = {"dlt_reported": False, "dlt_first_invocation": {"command": "run"}}
    _write_run_results(path, "run", failed_model, dlt_metadata=dlt_metadata)
    assert read_retry_info(path).dlt_metadata == dlt_metadata
