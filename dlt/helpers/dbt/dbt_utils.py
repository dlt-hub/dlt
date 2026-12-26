import os
import logging
from typing import Any, Sequence, Optional, Union
import warnings

from dlt.common import logger
from dlt.common.json import json
from dlt.common.exceptions import MissingDependencyException
from dlt.common.typing import StrAny, TypeAlias, AnyType

from dlt.helpers.dbt.configuration import DBT_SEND_ANONYMOUS_USAGE_STATS_ENV
from dlt.helpers.dbt.exceptions import (
    DBTProcessingError,
    DBTNodeResult,
    IncrementalSchemaOutOfSyncError,
)


try:
    from dbt.contracts import results as dbt_results
    from dbt.cli.main import dbtRunner
except ImportError:
    raise MissingDependencyException("DBT Core", ["dbt-core"])


def coerce_row_count(value: Any) -> Optional[int]:
    """Returns a row count that dbt reports, ie. `3651.0` or `"12"`, as int. None when the value
    is not a count, ie. `-1` that drivers report for statements that do not count rows.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, str):
        try:
            value = int(value)
        except ValueError:
            try:
                value = float(value)
            except ValueError:
                return None
    if isinstance(value, float):
        value = int(value) if value.is_integer() else None
    if not isinstance(value, int) or value < 0:
        return None
    return value


def initialize_dbt_logging(level: str, is_json_logging: bool) -> Sequence[str]:
    int_level = logging._nameToLevel[level]

    globs = []
    if int_level <= logging.DEBUG:
        globs = ["--debug"]
    if int_level >= logging.WARNING:
        globs = ["--quiet", "--no-print"]

    # return global parameters to be passed to setup logging

    if is_json_logging:
        return ["--log-format", "json"] + globs
    else:
        return globs


def is_incremental_schema_out_of_sync_error(error: Any) -> bool:
    def _check_single_item(error_: dbt_results.RunResult) -> bool:
        return (
            error_.status == dbt_results.RunStatus.Error
            and "The source and target schemas on this incremental model are out of sync"
            in error_.message
        )

    if isinstance(error, dbt_results.RunResult):
        return _check_single_item(error)
    elif isinstance(error, dbt_results.RunExecutionResult):
        return any(_check_single_item(r) for r in error.results)

    return False


def parse_dbt_execution_results(results: Any) -> Sequence[DBTNodeResult]:
    # run may return RunResult of something different depending on error
    if isinstance(results, dbt_results.ExecutionResult):
        pass
    elif isinstance(results, dbt_results.BaseResult):
        # a single result
        results = [results]
    else:
        logger.warning(f"{type(results)} is unknown and cannot be logged")
        return None

    return [_to_node_result(res) for res in results if isinstance(res, dbt_results.NodeResult)]


def _to_node_result(res: dbt_results.NodeResult) -> DBTNodeResult:
    adapter_response = res.adapter_response or None
    # DB-API drivers report -1 when the statement does not count rows ie. DDL or views, some
    # adapters report a string ie. dbt-databricks
    rows_affected = coerce_row_count((adapter_response or {}).get("rows_affected"))
    return DBTNodeResult(
        res.node.name,
        res.message,
        res.execution_time,
        str(res.status),
        rows_affected=rows_affected,
        failures=res.failures,
        adapter_response=adapter_response,
    )


def _invoke_dbt(
    package_path: str,
    command: str,
    profiles_dir: str,
    profile_name: Optional[str],
    global_args: Optional[Sequence[str]],
    command_args: Optional[Sequence[str]],
    package_vars: Optional[StrAny],
    send_anonymous_usage_stats: Optional[bool] = None,
) -> Any:
    """Invokes dbt `command` in this process and returns dbt's result."""
    global_args = list(global_args or [])
    if send_anonymous_usage_stats is None:
        # the dbt runner passes the option via env so the venv call works with older dlt versions
        send_anonymous_usage_stats = os.environ.get(
            DBT_SEND_ANONYMOUS_USAGE_STATS_ENV, ""
        ).lower() in ("1", "true")
    if not send_anonymous_usage_stats:
        # also prevents dbt from writing `.user.yml` cookie into the profiles dir
        global_args.append("--no-send-anonymous-usage-stats")
    args = ["--profiles-dir", profiles_dir]
    # add profile name if provided
    if profile_name:
        args += ["--profile", profile_name]
    # serialize dbt variables to pass to package
    if package_vars:
        args += ["--vars", json.dumps(package_vars)]
    if command_args:
        args += command_args

    # cwd to package dir
    working_dir = os.getcwd()
    os.chdir(package_path)
    try:
        results: dbt_results.ExecutionResult = None
        success: bool = None
        # dbt uses logbook which does not run on python 10. below is a hack that allows that
        warnings.filterwarnings("ignore", category=DeprecationWarning, module="logbook")
        # a command may name a subcommand, ie. `docs generate`
        runner_args = global_args + command.split() + args

        runner = dbtRunner()
        run_result = runner.invoke(runner_args)
        success = run_result.success
        results = run_result.result

        assert type(success) is bool
        if not success:
            # dbt stopped before it ran any node, ie. the project does not parse. Names, not the
            # exception: the process that reads the error may not have dbt installed
            exception = run_result.exception
            dbt_exc = DBTProcessingError(
                command,
                parse_dbt_execution_results(results),
                results,
                exception_type=type(exception).__name__ if exception else None,
                exception_message=str(exception) if exception else None,
            )
            # detect incremental model out of sync
            if is_incremental_schema_out_of_sync_error(results):
                raise IncrementalSchemaOutOfSyncError(dbt_exc)
            raise dbt_exc
        return results
    except SystemExit as sys_ex:
        # dbtRunner which handles BaseExceptions internally,
        # so SystemExit should not reach here, but we handle it defensively

        raise DBTProcessingError(command, None, sys_ex)
    finally:
        # go back to working dir
        os.chdir(working_dir)


def run_dbt_command(
    package_path: str,
    command: str,
    profiles_dir: str,
    profile_name: Optional[str] = None,
    global_args: Sequence[str] = None,
    command_args: Sequence[str] = None,
    package_vars: StrAny = None,
    send_anonymous_usage_stats: Optional[bool] = None,
) -> Union[Sequence[DBTNodeResult], dbt_results.ExecutionResult]:
    results = _invoke_dbt(
        package_path,
        command,
        profiles_dir,
        profile_name,
        global_args,
        command_args,
        package_vars,
        send_anonymous_usage_stats,
    )
    if command == "parse":
        # the manifest of the project, which dbt also writes to the target path
        return None
    return parse_dbt_execution_results(results) or results


def init_logging_and_run_dbt_command(
    log_level: str,
    is_json_logging: bool,
    package_path: str,
    command: str,
    profiles_dir: str,
    profile_name: Optional[str] = None,
    command_args: Sequence[str] = None,
    package_vars: StrAny = None,
) -> Union[Sequence[DBTNodeResult], dbt_results.ExecutionResult]:
    # initialize dbt logging, returns global parameters to dbt command
    dbt_global_args = initialize_dbt_logging(log_level, is_json_logging)
    return run_dbt_command(
        package_path,
        command,
        profiles_dir,
        profile_name,
        dbt_global_args,
        command_args,
        package_vars,
    )
