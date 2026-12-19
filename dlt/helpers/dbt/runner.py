import sys
import os
import tempfile
from subprocess import CalledProcessError
import giturlparse
from datetime import timedelta, timezone
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    Literal,
    NamedTuple,
    Optional,
    Sequence,
    Type,
    cast,
)

import dlt
from dlt.common import logger
from dlt.common.configuration import with_config, known_sections
from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.destination.client import DestinationClientDwhConfiguration, JobClientBase
from dlt.common.json import json
from dlt.common.libs.git import (
    find_dirty_clone,
    get_fresh_repo_files,
    get_head_commit,
    git_custom_key_command,
    is_git_url,
    redact_url,
)
from dlt.common.runners import Venv
from dlt.common.runners.stdout import iter_stdout_with_result
from dlt.common.time import ensure_datetime_in_tz
from dlt.common.typing import StrAny, TSecretStrValue
from dlt.common.logger import is_json_logging
from dlt.common.storages import FileStorage
from dlt.destinations.sql_client import WithSqlClient
from dlt.extract.incremental.context import TAnyTimeInterval

from dlt.helpers.dbt.configuration import (
    DBT_LOAD_ID_ENV,
    DBT_LOG_FORMAT_FILE_ENV,
    DBT_LOG_PATH_ENV,
    DBT_SEND_ANONYMOUS_USAGE_STATS_ENV,
    DBT_TARGET_ENV,
    DUCKLAKE_ATTACH_STATEMENTS_ENV,
    DBTRunnerConfiguration,
)
from dlt.helpers.dbt.profiles import (
    create_profile_env,
    get_dbt_source_dataset_name,
    get_dlt_profile_name,
    has_dlt_profile,
    read_profiles,
    verify_dbt_destination,
    write_dlt_profile,
)
from dlt.helpers.dbt.project import (
    DBT_TARGET_PATH_ENV,
    DEFAULT_TARGET_PATH,
    STATE_FLAG,
    TARGET_PATH_FLAG,
    TARGET_PATH_SETTING,
    find_flag_value,
    read_project_setting,
    resolve_profiles_dir,
)
from dlt.helpers.dbt.exceptions import (
    IncrementalSchemaOutOfSyncError,
    PrerequisitesException,
    DBTNodeResult,
    DBTProcessingError,
    DBTTerminalError,
    DBTTransientError,
)
from dlt.helpers.dbt.run_results import (
    RUN_RESULTS_FILE,
    is_transient_dbt_failure,
    read_retry_info,
    read_run_results,
)

from dlt.common.runtime.telemetry import with_telemetry

if TYPE_CHECKING:
    from dlt.destinations.impl.ducklake.sql_client import DuckLakeSqlClient

DBT_EVENT_TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"
DLT_PROFILES_FOLDER = "dbt_profiles"
"""folder in the working dir of the runner where it writes the dbt profile of the destination"""
RUN_RESULTS_COMMANDS = ("run", "test", "seed", "build")
"""dbt commands of the runner that write `run_results.json` anew. `retry` reads the file"""
TRunCommand = Literal["run", "build"]


def _event_time_args(interval: TAnyTimeInterval) -> List[str]:
    """Converts `[start, end)` interval into dbt `--event-time-start/end` microbatch args in UTC."""
    start, end = (
        ensure_datetime_in_tz(bound).astimezone(timezone.utc).replace(tzinfo=None)
        for bound in interval
    )
    # dbt parses whole seconds only, so the range is widened to keep all rows in it
    start = start.replace(microsecond=0)
    if end.microsecond:
        end = end.replace(microsecond=0) + timedelta(seconds=1)
    return [
        "--event-time-start",
        start.strftime(DBT_EVENT_TIME_FORMAT),
        "--event-time-end",
        end.strftime(DBT_EVENT_TIME_FORMAT),
    ]


def _set_load_id(results: Any, load_id: Optional[str]) -> Any:
    """Sets the load id passed to the package on parsed node results."""
    if not load_id or not isinstance(results, Sequence):
        return results
    return [
        res._replace(load_id=load_id) if isinstance(res, DBTNodeResult) else res for res in results
    ]


def _classify_error(err: DBTProcessingError) -> DBTProcessingError:
    """Turns a failed dbt command into `DBTTransientError` or `DBTTerminalError`"""
    # a dbt process with an older dlt pickles errors without `exception_type`
    exception_type = getattr(err, "exception_type", None)
    exception_message = getattr(err, "exception_message", None)
    nodes = [
        (res.model_name, res.status, res.message)
        for res in err.run_results or ()
        if isinstance(res, DBTNodeResult)
    ]
    if is_transient_dbt_failure(nodes, exception_type):
        error_class: Type[DBTProcessingError] = DBTTransientError
    else:
        error_class = DBTTerminalError
    return error_class(
        err.command, err.run_results, err.dbt_results, exception_type, exception_message
    )


class FetchedPackage(NamedTuple):
    package_path: str
    """Folder with `dbt_project.yml`"""
    commit: Optional[str]
    """Sha of the checked out commit, None for a local folder"""


def fetch_package(
    location: str,
    repos_dir: str,
    branch: Optional[str] = None,
    ssh_key: Optional[str] = None,
    subdir: Optional[str] = None,
    keep_dirty_clone: bool = False,
) -> FetchedPackage:
    """Clones the dbt package from a git repository or brings its clone up to date.

    The repository is cloned into `repos_dir` under its name and a clone that is up to date is
    reused. A clone with changes to its tracked files is cloned anew. A `location` that is not a
    git url is a local folder that stays intact.

    Args:
        location: A git repository url or a local folder of the dbt package.
        repos_dir: Folder with the clones of the repositories.
        branch: A branch, tag or commit to check out. Defaults to the default branch.
        ssh_key: A private SSH key that clones a private repository.
        subdir: Folder of `dbt_project.yml` in the repository or in the local folder. Only this
            folder of the repository is checked out.
        keep_dirty_clone: Uses a clone that has `branch` checked out and changes to its tracked
            files as it is, ie. after `dbt deps` updated `package-lock.yml`, instead of cloning
            it anew. It is not brought up to date.

    Returns:
        FetchedPackage: The folder of the dbt package and the sha of the checked out commit.

    Raises:
        ValueError: `branch` is not a valid name of a git branch, tag or commit.
        GitCommandError: git could not clone the repository or check out `branch`.
    """
    if not is_git_url(location):
        return FetchedPackage(os.path.join(location, subdir) if subdir else location, None)
    if ssh_key and not ssh_key.endswith("\n"):
        # ssh does not read a private key without the trailing new line
        ssh_key += "\n"
    if keep_dirty_clone:
        dirty_clone_path = find_dirty_clone(location, repos_dir, branch)
        if dirty_clone_path is not None:
            commit = get_head_commit(dirty_clone_path)
            logger.info(
                f"dlt keeps the clone of {redact_url(location)} at"
                f" {branch or 'the default branch'} (commit {commit}) in {dirty_clone_path} as it"
                " is: it has local changes"
            )
            return FetchedPackage(
                os.path.join(dirty_clone_path, subdir) if subdir else dirty_clone_path, commit
            )
    logger.info(
        f"dlt fetches {redact_url(location)} at {branch or 'the default branch'} into {repos_dir}"
    )
    with git_custom_key_command(ssh_key) as ssh_command:
        # dbt writes untracked files into the project, ie. `dbt_packages`
        storage = get_fresh_repo_files(
            location,
            repos_dir,
            branch=branch,
            with_git_command=ssh_command,
            path=subdir,
            untracked_files=False,
        )
    clone_path = storage.storage_path
    commit = get_head_commit(clone_path)
    logger.info(
        f"dlt fetched {redact_url(location)} at {branch or 'the default branch'} (commit"
        f" {commit}) into {clone_path}"
    )
    return FetchedPackage(os.path.join(clone_path, subdir) if subdir else clone_path, commit)


class DBTPackageRunner:
    """A Python wrapper over a dbt package

    The created wrapper minimizes the required effort to run `dbt` packages on datasets created with `dlt`. It clones the package repo and keeps it up to data,
    shares the `dlt` destination credentials with `dbt` and allows the isolated execution with `venv` parameter.
    The wrapper creates a `dbt` profile from a passed `dlt` credentials and executes the transformations in `source_dataset_name` schema. Additional configuration is
    passed via DBTRunnerConfiguration instance
    """

    def __init__(
        self,
        venv: Venv,
        credentials: DestinationClientDwhConfiguration,
        working_dir: str,
        source_dataset_name: str,
        config: DBTRunnerConfiguration,
        destination_client: Optional[JobClientBase] = None,
    ) -> None:
        self.venv = venv
        self.credentials = credentials
        # dbt runs in the folder of the package, so relative paths are resolved before
        self.working_dir = os.path.abspath(working_dir) if working_dir else working_dir
        self.source_dataset_name = source_dataset_name
        self.config = config
        self.destination_client: JobClientBase = destination_client

        self.package_path: str = None
        # set if package is in repo
        self.repo_storage: FileStorage = None
        self.cloned_package_name: str = None
        # sha of the commit of a git package, set by `ensure_newest_package`
        self.package_commit: Optional[str] = None
        self._profiles_temp_dir: Optional[tempfile.TemporaryDirectory[str]] = None

        if config.package_profiles_dir:
            config.package_profiles_dir = os.path.abspath(config.package_profiles_dir)
        elif config.create_package_profile and credentials:
            self._write_dlt_profile()
        self._setup_location()

    def _write_dlt_profile(self) -> None:
        """Writes the profile of the destination in dlt's bundled profiles for dbt to read."""
        config = self.config
        if not config.package_profile_name:
            config.package_profile_name = get_dlt_profile_name(self.credentials)
        # a profile that dlt does not bundle is one that dbt finds, ie. in the package
        if not has_dlt_profile(config.package_profile_name):
            return
        verify_dbt_destination(self.credentials)
        if self.working_dir:
            profiles_root = self.working_dir
        else:
            # a package in a local folder runs without a working dir
            self._profiles_temp_dir = tempfile.TemporaryDirectory(prefix="dlt_dbt_")
            profiles_root = self._profiles_temp_dir.name
        # the profile refers to the credentials with `env_var`, so it holds no secrets
        config.package_profiles_dir = write_dlt_profile(
            os.path.join(profiles_root, DLT_PROFILES_FOLDER), config.package_profile_name
        )

    def _setup_location(self) -> None:
        # set the package location
        location = self.config.package_location
        if not is_git_url(location):
            self.package_path = os.path.abspath(location)
        else:
            # location is a repository
            self.repo_storage = FileStorage(self.working_dir, makedirs=True)
            self.cloned_package_name = giturlparse.parse(location, check_domain=False).name
            self.package_path = os.path.join(self.working_dir, self.cloned_package_name)
        if self.config.package_subdir:
            self.package_path = os.path.join(self.package_path, self.config.package_subdir)

    @property
    def target_dir(self) -> str:
        """Folder that the dbt commands of the runner write their artifacts to, as dbt picks it:
        `package_target_path`, then `DBT_TARGET_PATH`, then `target-path` of `dbt_project.yml`."""
        target_path = (
            self.config.package_target_path
            or os.environ.get(DBT_TARGET_PATH_ENV)
            or read_project_setting(self.package_path, TARGET_PATH_SETTING)
            or DEFAULT_TARGET_PATH
        )
        return os.path.join(self.package_path, target_path)

    def _get_command_target_dir(self, command_args: Sequence[str]) -> str:
        """Returns the folder that a dbt command with `command_args` writes its artifacts to."""
        target_path = find_flag_value(command_args, TARGET_PATH_FLAG)
        return os.path.join(self.package_path, target_path) if target_path else self.target_dir

    def _get_package_vars(
        self, additional_vars: StrAny = None, destination_dataset_name: str = None
    ) -> StrAny:
        if self.config.package_additional_vars:
            package_vars = dict(self.config.package_additional_vars)
        else:
            package_vars = {}
        # without a dataset, the package keeps its own default of the variable
        if self.source_dataset_name:
            package_vars["source_dataset_name"] = self.source_dataset_name
        if destination_dataset_name:
            package_vars["destination_dataset_name"] = destination_dataset_name
        if additional_vars:
            package_vars.update(additional_vars)
        return package_vars

    def _get_ducklake_attach_statements(self) -> Optional[List[str]]:
        """Returns statements of the destination sql client that attach the lake under its name,
        `None` without a destination client."""
        client = self.destination_client
        if not isinstance(client, WithSqlClient):
            return None
        sql_client = cast("DuckLakeSqlClient", client.sql_client)
        statements = sql_client.attach_statements(alias=sql_client.credentials.ducklake_name)
        return [statement["sql"] for statement in statements]

    def _log_dbt_run_results(self, results: Sequence[DBTNodeResult]) -> None:
        if not results:
            return

        for res in results:
            if res.status == "error":
                logger.error(f"Model {res.model_name} error! Error: {res.message}")
            else:
                logger.info(
                    f"Model {res.model_name} {res.status} in {res.time} seconds with {res.message}"
                )

    def ensure_newest_package(self) -> None:
        """Clones or brings the dbt package at `package_location` up to date."""
        fetched = fetch_package(
            self.config.package_location,
            self.working_dir,
            self.config.package_repository_branch,
            self.config.package_repository_ssh_key,
            self.config.package_subdir,
        )
        self.package_commit = fetched.commit

    def _run_dbt_command(
        self,
        command: str,
        command_args: Sequence[str] = None,
        package_vars: StrAny = None,
        load_id: Optional[str] = None,
    ) -> Sequence[DBTNodeResult]:
        profiles_dir = self.config.package_profiles_dir or resolve_profiles_dir(
            self.package_path, command_args or ()
        )
        logger.info(
            f"Exec dbt command: {command} {command_args} {package_vars} on profile"
            f" {self.config.package_profile_name} target {self.config.package_target} in"
            f" {profiles_dir}"
        )
        if command in RUN_RESULTS_COMMANDS:
            # results of an earlier command must not be read when dbt stops before writing new ones
            run_results_path = os.path.join(
                self._get_command_target_dir(command_args or ()), RUN_RESULTS_FILE
            )
            if os.path.isfile(run_results_path):
                os.remove(run_results_path)
        args = [
            self.config.runtime.log_level,
            is_json_logging(self.config.runtime.log_format),
            self.package_path,
            command,
            profiles_dir,
            self.config.package_profile_name,
            command_args,
            package_vars,
        ]
        return self._exec_dbt_function(  # type: ignore[no-any-return]
            "init_logging_and_run_dbt_command",
            args,
            load_id,
            self._create_dbt_environ(profiles_dir, load_id),
        )

    def _create_dbt_environ(self, profiles_dir: str, load_id: Optional[str]) -> Dict[str, str]:
        """Returns the environment of a dbt command: `os.environ` with the credentials, the target,
        the folders and the load id."""
        environ = dict(os.environ)
        if self.credentials:
            environ.update(create_profile_env(self.credentials, self._read_profile(profiles_dir)))
            if self.credentials.destination_type == "ducklake":
                statements = self._get_ducklake_attach_statements()
                # executed by `ducklake_plugin` in dbt-duckdb
                if statements is not None:
                    environ[DUCKLAKE_ATTACH_STATEMENTS_ENV] = json.dumps(statements)
        # passed via env, not as an arg, so restored venvs with older dlt keep working
        environ[DBT_SEND_ANONYMOUS_USAGE_STATS_ENV] = str(
            self.config.send_anonymous_usage_stats
        ).lower()
        if self.config.package_target:
            environ[DBT_TARGET_ENV] = self.config.package_target
        if self.config.package_target_path:
            # dbt reads it in all commands, also in those without args ie. `dbt seed`
            environ[DBT_TARGET_PATH_ENV] = self.target_dir
        if load_id:
            # unlike a variable, a new load id in every run does not make dbt parse the project
            environ[DBT_LOAD_ID_ENV] = load_id
        for env_key, env_value in (
            (DBT_LOG_PATH_ENV, self.config.package_log_path),
            (DBT_LOG_FORMAT_FILE_ENV, self.config.package_log_format_file),
        ):
            if env_value:
                environ[env_key] = env_value
        return environ

    def _read_profile(self, profiles_dir: str) -> Optional[Dict[str, Any]]:
        """Returns the profile that dbt runs with, None when the runner does not know it."""
        if not self.config.package_profile_name:
            return None
        try:
            profile: Optional[Dict[str, Any]] = read_profiles(profiles_dir).get(
                self.config.package_profile_name
            )
            return profile
        except ConfigurationValueError:
            # dbt reports a broken `profiles.yml` itself
            return None

    def _exec_dbt_function(
        self,
        function_name: str,
        args: Sequence[Any],
        load_id: Optional[str],
        environ: Optional[Dict[str, str]] = None,
    ) -> Any:
        """Calls `function_name` of `dbt_utils` with `args` in a process of the venv, where dbt is
        installed, and returns its result. The process gets `environ`, `os.environ` when it is
        None. Results of nodes get `load_id`."""
        script = f"""
from functools import partial

from dlt.common.runners.stdout import exec_to_stdout
from dlt.helpers.dbt.dbt_utils import {function_name}

f = partial({function_name}, {", ".join(map(lambda arg: repr(arg), args))})
with exec_to_stdout(f):
    pass
"""
        try:
            i = iter_stdout_with_result(self.venv, "python", "-c", script, env=environ)
            while True:
                sys.stdout.write(next(i).strip())
                sys.stdout.write("\n")
        except StopIteration as si:
            # return result from generator
            return _set_load_id(si.value, load_id)
        except DBTProcessingError as err:
            err.run_results = _set_load_id(err.run_results, load_id)
            dbt_error = err
        except IncrementalSchemaOutOfSyncError as out_of_sync:
            # it wraps the error that holds the node results
            inner_error = out_of_sync.args[0]
            if isinstance(inner_error, DBTProcessingError):
                inner_error.run_results = _set_load_id(inner_error.run_results, load_id)
            raise
        except CalledProcessError as cpe:
            sys.stderr.write(cpe.stderr)
            sys.stdout.write("\n")
            raise
        # raised outside of the handler: the exception chain does not repeat the replaced error
        raise _classify_error(dbt_error) from dbt_error.__cause__

    def run(
        self,
        cmd_params: Sequence[str] = ("--fail-fast",),
        additional_vars: StrAny = None,
        destination_dataset_name: str = None,
        interval: Optional[TAnyTimeInterval] = None,
        load_id: Optional[str] = None,
    ) -> Sequence[DBTNodeResult]:
        """Runs `dbt` package

        Executes `dbt run` on previously cloned package.

        Args:
            cmd_params (Sequence[str], optional): Additional parameters to `run` command ie. `--full-refresh`. Defaults to ("--fail-fast", ).
            additional_vars (StrAny, optional): Additional jinja variables to be passed to the package. Defaults to None.
            destination_dataset_name (str, optional): Overwrites the dbt schema where transformed models will be created. Useful for testing or creating several copies of transformed data . Defaults to None.
            interval (TAnyTimeInterval, optional): A `[start, end)` time interval ie. `dlt.current.interval()` passed to microbatch models as `--event-time-start` and `--event-time-end`. Defaults to None.
            load_id (str, optional): Load id of the data produced by the package, passed in the `DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID` environment variable. Models write it to `_dlt_load_id` column to keep their tables compatible with `dlt`. This is not the load id of the processed data. Defaults to None.

        Returns:
            Sequence[DBTNodeResult]: A list of processed models with names, statuses, execution messages, execution times, affected rows and the load id

        When an incremental model is out of sync with its table, the runner runs the command again
        with `--full-refresh` if `auto_full_refresh_when_out_of_sync` is set.

        Exceptions:
            DBTTransientError: `run` command failed, ie. on a lost connection. `dbt retry` may pass. Contains a list of models with their execution statuses and error messages
            DBTTerminalError: `run` command failed, ie. on a compilation error. Contains a list of models with their execution statuses and error messages
            IncrementalSchemaOutOfSyncError: an incremental model is out of sync and `auto_full_refresh_when_out_of_sync` is not set
        """
        cmd_params = list(cmd_params or [])
        if interval is not None:
            cmd_params += _event_time_args(interval)
        return self._run_with_full_refresh(
            "run",
            cmd_params,
            self._get_package_vars(additional_vars, destination_dataset_name),
            load_id,
        )

    def seed(
        self,
        cmd_params: Sequence[str] = (),
        additional_vars: StrAny = None,
        destination_dataset_name: str = None,
        load_id: Optional[str] = None,
    ) -> Sequence[DBTNodeResult]:
        """Loads the seeds of the `dbt` package with `dbt seed`.

        Args:
            cmd_params (Sequence[str], optional): Additional parameters to `seed` command ie. `--full-refresh`. Defaults to ().
            additional_vars (StrAny, optional): Additional jinja variables to be passed to the package. Defaults to None.
            destination_dataset_name (str, optional): Overwrites the dbt schema where the seeds are loaded. Defaults to None.
            load_id (str, optional): Load id of the data produced by the package, passed in the `DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID` environment variable. Defaults to None.

        Returns:
            Sequence[DBTNodeResult]: A list of loaded seeds with names, statuses, execution messages, execution times, loaded rows and the load id

        Exceptions:
            DBTTransientError: `seed` command failed, ie. on a lost connection or any database error of a seed
            DBTTerminalError: `seed` command failed, ie. the seed does not compile
        """
        return self._run_dbt_command(
            "seed",
            cmd_params,
            self._get_package_vars(additional_vars, destination_dataset_name),
            load_id,
        )

    def test(
        self,
        cmd_params: Sequence[str] = None,
        additional_vars: StrAny = None,
        destination_dataset_name: str = None,
        load_id: Optional[str] = None,
    ) -> Sequence[DBTNodeResult]:
        """Tests `dbt` package

        Executes `dbt test` on previously cloned package.

        Args:
            cmd_params (Sequence[str], optional): Additional parameters to `test` command ie. test selectors.
            additional_vars (StrAny, optional): Additional jinja variables to be passed to the package. Defaults to None.
            destination_dataset_name (str, optional): Overwrites the dbt schema where transformed models will be created. Useful for testing or creating several copies of transformed data . Defaults to None.
            load_id (str, optional): Load id of the data produced by the package, passed in the `DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID` environment variable. Defaults to None.

        Returns:
            Sequence[DBTNodeResult]: A list of executed tests with names, statuses, execution messages, execution times, failing rows and the load id

        Exceptions:
            DBTProcessingError: `test` command failed. Contains a list of models with their execution statuses and error messages
        """
        return self._run_dbt_command(
            "test",
            cmd_params,
            self._get_package_vars(additional_vars, destination_dataset_name),
            load_id,
        )

    def build(
        self,
        cmd_params: Sequence[str] = ("--fail-fast",),
        additional_vars: StrAny = None,
        destination_dataset_name: str = None,
        interval: Optional[TAnyTimeInterval] = None,
        load_id: Optional[str] = None,
    ) -> Sequence[DBTNodeResult]:
        """Builds `dbt` package

        Executes `dbt build` on previously cloned package: seeds, models, snapshots and tests in
        the order of the DAG.

        Args:
            cmd_params (Sequence[str], optional): Additional parameters to `build` command ie. `--full-refresh`. Defaults to ("--fail-fast", ).
            additional_vars (StrAny, optional): Additional jinja variables to be passed to the package. Defaults to None.
            destination_dataset_name (str, optional): Overwrites the dbt schema where transformed models will be created. Defaults to None.
            interval (TAnyTimeInterval, optional): A `[start, end)` time interval passed to microbatch models as `--event-time-start` and `--event-time-end`. Defaults to None.
            load_id (str, optional): Load id of the data produced by the package, passed in the `DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID` environment variable. Defaults to None.

        Returns:
            Sequence[DBTNodeResult]: A list of executed nodes with names, statuses, execution messages, execution times, affected rows and the load id

        When an incremental model is out of sync with its table, the runner runs the command again
        with `--full-refresh` if `auto_full_refresh_when_out_of_sync` is set.

        Exceptions:
            DBTTransientError: `build` command failed, ie. on a lost connection. `dbt retry` may pass. Contains a list of nodes with their execution statuses and error messages
            DBTTerminalError: `build` command failed, ie. a test failed. Contains a list of nodes with their execution statuses and error messages
            IncrementalSchemaOutOfSyncError: an incremental model is out of sync and `auto_full_refresh_when_out_of_sync` is not set
        """
        cmd_params = list(cmd_params or [])
        if interval is not None:
            cmd_params += _event_time_args(interval)
        return self._run_with_full_refresh(
            "build",
            cmd_params,
            self._get_package_vars(additional_vars, destination_dataset_name),
            load_id,
        )

    def _run_with_full_refresh(
        self,
        command: TRunCommand,
        cmd_params: List[str],
        package_vars: StrAny,
        load_id: Optional[str],
    ) -> Sequence[DBTNodeResult]:
        """Runs `command`, again with `--full-refresh` when an incremental model is out of sync and
        `auto_full_refresh_when_out_of_sync` is set."""
        try:
            return self._run_dbt_command(command, cmd_params, package_vars, load_id)
        except IncrementalSchemaOutOfSyncError:
            if not self.config.auto_full_refresh_when_out_of_sync:
                raise
            logger.warning("Attempting full refresh due to incremental model out of sync")
            return self._run_dbt_command(
                command, cmd_params + ["--full-refresh"], package_vars, load_id
            )

    def install_deps(self) -> None:
        """Installs the packages of the dbt package with `dbt deps`."""
        self._run_dbt_command("deps")

    def parse(
        self,
        cmd_params: Sequence[str] = (),
        additional_vars: StrAny = None,
        destination_dataset_name: str = None,
        load_id: Optional[str] = None,
    ) -> None:
        """Parses the dbt package with `dbt parse`, which writes `manifest.json` to the target path.

        A command that follows with the same variables, profile and target path reuses the parse.

        Args:
            cmd_params (Sequence[str], optional): Additional parameters to `parse` command ie. `--target-path`. Defaults to ().
            additional_vars (StrAny, optional): Additional jinja variables to be passed to the package. Defaults to None.
            destination_dataset_name (str, optional): Overwrites the dbt schema where transformed models will be created. Defaults to None.
            load_id (str, optional): Load id of the data produced by the package, passed in the `DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID` environment variable. Defaults to None.

        Exceptions:
            DBTProcessingError: `parse` command failed, ie. the package does not compile
        """
        self._run_dbt_command(
            "parse",
            cmd_params,
            self._get_package_vars(additional_vars, destination_dataset_name),
            load_id,
        )

    def retry(
        self,
        cmd_params: Sequence[str] = (),
        additional_vars: StrAny = None,
        destination_dataset_name: str = None,
        load_id: Optional[str] = None,
    ) -> Sequence[DBTNodeResult]:
        """Runs the nodes of the previous dbt command that failed or were skipped.

        Executes `dbt retry`, which reads `run_results.json` from `--state` or the target path and
        runs the same command with the same flags and variables, ie. `run` or `test`. Variables
        passed now replace those of the previous command. `read_retry_info` tells what a retry
        runs.

        Args:
            cmd_params (Sequence[str], optional): Additional parameters to `retry` command ie. `--state`. Defaults to ().
            additional_vars (StrAny, optional): Additional jinja variables to be passed to the package. Defaults to None.
            destination_dataset_name (str, optional): Overwrites the dbt schema where transformed models will be created. Defaults to None.
            load_id (Optional[str]): Load id of the data produced by the package, passed in the `DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID` environment variable. Defaults to the load id of the previous command.

        Returns:
            Sequence[DBTNodeResult]: A list of executed nodes with names, statuses, execution messages, execution times, affected rows and the load id

        Exceptions:
            DBTTransientError: `retry` command failed, ie. a model failed again on a lost connection
            DBTTerminalError: `retry` command failed, ie. a test failed again
        """
        cmd_params = cmd_params or ()
        state_path = find_flag_value(cmd_params, STATE_FLAG)
        results_dir = (
            os.path.join(self.package_path, state_path)
            if state_path
            else self._get_command_target_dir(cmd_params)
        )
        if additional_vars is None and destination_dataset_name is None:
            # dbt renders the profile with the variables passed to `dbt retry`, before it reads
            # those of the failed command
            run_results = read_run_results(results_dir) or {}
            package_vars = (run_results.get("args") or {}).get("vars")
        else:
            package_vars = self._get_package_vars(additional_vars, destination_dataset_name)
        if load_id is None:
            retry_info = read_retry_info(os.path.join(results_dir, RUN_RESULTS_FILE))
            load_id = retry_info.load_id if retry_info else None
        return self._run_dbt_command("retry", cmd_params, package_vars, load_id)

    def _run_db_steps(
        self,
        run_params: Sequence[str],
        package_vars: StrAny,
        source_tests_selector: str,
        interval: Optional[TAnyTimeInterval],
        load_id: Optional[str],
    ) -> Sequence[DBTNodeResult]:
        if self.repo_storage:
            # make sure we use package from the remote head
            self.ensure_newest_package()
        self.install_deps()
        # run the tests on sources if specified, this prevents to execute package for which ie. the source schema does not yet exist
        try:
            if source_tests_selector:
                self.test(["-s", source_tests_selector], package_vars, load_id=load_id)
        except DBTProcessingError as err:
            raise PrerequisitesException(err) from err

        self._run_dbt_command("seed", package_vars=package_vars, load_id=load_id)

        # run package
        if run_params is None:
            run_params = []
        if not isinstance(run_params, list):
            # we always expect lists
            run_params = list(run_params)
        # `run` runs again with `--full-refresh` when an incremental model is out of sync
        return self.run(run_params, package_vars, interval=interval, load_id=load_id)

    def run_all(
        self,
        run_params: Sequence[str] = ("--fail-fast",),
        additional_vars: StrAny = None,
        source_tests_selector: str = None,
        destination_dataset_name: str = None,
        interval: Optional[TAnyTimeInterval] = None,
        load_id: Optional[str] = None,
    ) -> Sequence[DBTNodeResult]:
        """Prepares and runs a dbt package.

        This method executes typical `dbt` workflow with following steps:
        1. First it clones the package or brings it up to date with the origin. If package location is a local path, it stays intact
        2. It installs the dependencies (`dbt deps`)
        3. It runs optional tests on the sources
        4. It runs seed (`dbt seed`)
        5. It runs the package (`dbt run`)
        6. If the `dbt` fails with "incremental model out of sync", it will retry with full-refresh on (only when `auto_full_refresh_when_out_of_sync` is set).
           See https://docs.getdbt.com/docs/build/incremental-models#what-if-the-columns-of-my-incremental-model-change

        Args:
            run_params (Sequence[str], optional): Additional parameters to `run` command ie. `--full-refresh`. Defaults to ("--fail-fast", ).
            additional_vars (StrAny, optional): Additional jinja variables to be passed to the package. Defaults to None.
            source_tests_selector (str, optional): A source tests selector ie. will execute all tests from `sources` model. Defaults to None.
            destination_dataset_name (str, optional): Overwrites the dbt schema where transformed models will be created. Useful for testing or creating several copies of transformed data . Defaults to None.
            interval (Optional[TAnyTimeInterval]): A `[start, end)` time interval ie. `dlt.current.interval()` passed to microbatch models as `--event-time-start` and `--event-time-end`. Defaults to None.
            load_id (Optional[str]): Load id of the data produced by the package, passed in the `DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID` environment variable in all steps. Models write it to `_dlt_load_id` column to keep their tables compatible with `dlt`. This is not the load id of the processed data. Defaults to None.

        Returns:
            Sequence[DBTNodeResult]: A list of processed models with names, statuses, execution messages, execution times, affected rows and the load id

        Exceptions:
            DBTProcessingError: any of the dbt commands failed. Contains a list of models with their execution statuses and error messages
            PrerequisitesException: the source tests failed, ie. the data is not loaded yet. Transient
            IncrementalSchemaOutOfSyncError: `run` failed due to schema being out of sync. the DBTProcessingError with failed model is in `args[0]`
        """
        try:
            results = self._run_db_steps(
                run_params,
                self._get_package_vars(additional_vars, destination_dataset_name),
                source_tests_selector,
                interval,
                load_id,
            )
            self._log_dbt_run_results(results)
            return results
        except PrerequisitesException:
            logger.warning("Raw schema test failed, it may yet not be created")
            # run failed and loads possibly still pending
            raise
        except DBTProcessingError as runerr:
            self._log_dbt_run_results(runerr.run_results)
            # pass exception to the runner
            raise


@with_telemetry("helper", "dbt_create_runner", False, "package_profile_name")
@with_config(spec=DBTRunnerConfiguration, sections=(known_sections.DBT_PACKAGE_RUNNER,))
def create_runner(
    venv: Venv,
    credentials: DestinationClientDwhConfiguration,
    working_dir: str,
    package_location: str = dlt.config.value,
    package_repository_branch: Optional[str] = None,
    package_repository_ssh_key: Optional[TSecretStrValue] = "",
    package_profiles_dir: Optional[str] = None,
    package_profile_name: Optional[str] = None,
    auto_full_refresh_when_out_of_sync: bool = True,
    config: DBTRunnerConfiguration = None,
    destination_client: Optional[JobClientBase] = None,
    package_target: Optional[str] = None,
) -> DBTPackageRunner:
    """Creates a Python wrapper over `dbt` package present at specified location, that allows to control it (ie. run and test) from Python code.

    The created wrapper minimizes the required effort to run `dbt` packages. It clones the package repo and keeps it up to data,
    optionally shares the `dlt` destination credentials with `dbt` and allows the isolated execution with `venv` parameter.

    Note that you can pass config and secrets in DBTRunnerConfiguration as configuration in section "dbt_package_runner"

    Args:
        venv (Venv): A virtual environment with required dbt dependencies. Pass None to use current environment.
        credentials (DestinationClientDwhConfiguration): Any configuration deriving from DestinationClientDwhConfiguration ie. ConnectionStringCredentials
        working_dir (str): A working dir to which the package will be cloned
        package_location (str): A git repository url to be cloned or a local path where dbt package is present
        package_repository_branch (Optional[str]): A branch name, tag name or commit-id to check out. Defaults to None.
        package_repository_ssh_key (Optional[TSecretStrValue]): SSH key to be used to clone private repositories. Defaults to "".
        package_profiles_dir (Optional[str]): Path to the folder where "profiles.yml" resides. Defaults to the profile of the destination that the runner writes to `working_dir`, or with `create_package_profile` disabled, to the folder that dbt finds.
        package_profile_name (Optional[str]): Name of the profile in "profiles.yml". Defaults to the profile of the destination in dlt's bundled profiles when `credentials` are passed.
        auto_full_refresh_when_out_of_sync (bool, optional): If set to True (default), the wrapper will automatically fall back to full-refresh mode when schema is out of sync
                                                             See: https://docs.getdbt.com/docs/build/incremental-models#what-if-the-columns-of-my-incremental-model-change_description_. Defaults to None.
        config (DBTRunnerConfiguration, optional): Explicit additional configuration for the runner.
        destination_client (Optional[JobClientBase]): The job client of the destination that `credentials` configure. The bundled `ducklake` profile attaches the lake with its sql client. Defaults to None.
        package_target (Optional[str]): Target of the profile. Defaults to `DBT_TARGET`, then to the `target` of the profile.

    Returns:
        DBTPackageRunner: A Python `dbt` wrapper
    """
    dataset_name = get_dbt_source_dataset_name(credentials) if credentials else ""
    if venv is None:
        venv = Venv.restore_current()
    return DBTPackageRunner(
        venv, credentials, working_dir, dataset_name, config, destination_client=destination_client
    )
