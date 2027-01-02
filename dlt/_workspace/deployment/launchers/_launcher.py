import argparse
import codecs
import importlib.util
import os
import subprocess
import sys
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple, Type

from requests.exceptions import SSLError

from dlt.common import json
from dlt.common.configuration import resolve_configuration
from dlt.common.configuration.providers import EnvironProvider
from dlt.common.configuration.specs import known_sections
from dlt.common.configuration.utils import add_config_dict_to_env
from dlt.common.exceptions import TerminalException
from dlt.common.time import set_context_timezone
from dlt.sources.helpers.requests.retry import DEFAULT_RETRY_EXCEPTIONS

from dlt._workspace import known_sections as ws_known_sections
from dlt.common import known_env
from dlt._workspace.deployment._job_ref import parse_job_ref
from dlt._workspace.deployment.configuration import JobConfiguration
from dlt._workspace.deployment.exceptions import JobExitException
from dlt._workspace.deployment.launchers import EXIT_TERMINAL_ERROR, EXIT_TRANSIENT_ERROR
from dlt._workspace.deployment.typing import TRuntimeEntryPoint, resolve_incremental_mode
from dlt._workspace.profile import activate_profile as _activate_profile


_RETRYABLE_EXCEPTION_TYPES: Tuple[Type[BaseException], ...] = (
    TimeoutError,
    ConnectionError,
    *DEFAULT_RETRY_EXCEPTIONS,
)


def _exception_chain(exc: BaseException) -> Iterator[BaseException]:
    """Yields `exc` and the cause or context chain a traceback reports.

    An explicit cause is followed. Otherwise the unsuppressed context is followed.
    Each exception is yielded once, so a cyclic chain stops.
    """
    seen: Set[int] = set()
    current: Optional[BaseException] = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        yield current
        cause = current.__cause__
        if isinstance(cause, BaseException):
            current = cause
            continue
        context = current.__context__
        if not current.__suppress_context__ and isinstance(context, BaseException):
            current = context
            continue
        current = None


def failure_exit_code(exc: BaseException) -> int:
    """Gets the exit code of a failed run from its exception chain.

    The outermost `JobExitException` sets the code. Without one, a connection or
    timeout failure returns `EXIT_TRANSIENT_ERROR`, unless the chain also has a
    `TerminalException` or an SSL error. Every other failure returns
    `EXIT_TERMINAL_ERROR`.

    Args:
        exc (BaseException): Failure raised by the run.

    Returns:
        int: Exit code for the failed run.
    """
    chain = tuple(_exception_chain(exc))
    for item in chain:
        if isinstance(item, JobExitException):
            return item.exit_code
    # SSLError subclasses ConnectionError; TransientException also wraps coding errors
    saw_retryable = False
    for item in chain:
        if isinstance(item, (TerminalException, SSLError)):
            return EXIT_TERMINAL_ERROR
        if isinstance(item, _RETRYABLE_EXCEPTION_TYPES):
            saw_retryable = True
    if saw_retryable:
        return EXIT_TRANSIENT_ERROR
    return EXIT_TERMINAL_ERROR


def use_utf8_output() -> None:
    """Writes stdout and stderr as UTF-8."""
    # on Windows a pipe gets the system code page, which cannot encode emojis or box drawing
    for stream in (sys.stdout, sys.stderr):
        encoding = getattr(stream, "encoding", None)
        if encoding and codecs.lookup(encoding).name != "utf-8" and hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")


def exec_process(argv: List[str]) -> None:
    """Replace the current process with `argv` on POSIX; spawn + wait on Windows."""
    if os.name == "posix":
        os.execvp(argv[0], argv)
    # Windows: os.execvp spawns a detached child and returns 0 to the parent
    # shell, breaking exit-code propagation. Spawn + wait + propagate instead.
    result = subprocess.run(argv)
    raise SystemExit(result.returncode)


def parse_launcher_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse the standard launcher command line.

    All launchers share the same CLI interface:
        python -m dlt._workspace.deployment.launchers.<name> \\
            --run-id <uuid> \\
            --trigger <trigger_string> \\
            --entry-point <json_TRuntimeEntryPoint>
    """
    parser = argparse.ArgumentParser(
        description="dlt job launcher",
    )
    parser.add_argument("--run-id", required=True, help="unique run identifier")
    parser.add_argument("--trigger", required=True, help="trigger string that fired")
    parser.add_argument(
        "--entry-point",
        required=True,
        help="JSON-serialized TRuntimeEntryPoint dict",
    )
    args = parser.parse_args(argv)
    args.entry_point = json.loads(args.entry_point)
    return args


def get_run_args_port(entry_point: TRuntimeEntryPoint) -> int:
    """Extract port from run_args. Raises if not provided."""
    run_args = entry_point.get("run_args", {})
    port = run_args.get("port")
    if port is None:
        raise ValueError(
            "runtime must supply port via run_args. Entry point is missing run_args.port"
        )
    return port


def get_run_args_base_path(entry_point: TRuntimeEntryPoint) -> str:
    """Extract base_path from run_args. Returns empty string if not set."""
    return entry_point.get("run_args", {}).get("base_path", "")


def resolve_module_path(module_name: str) -> str:
    """Resolve a Python module name to its file path without importing it."""
    spec = importlib.util.find_spec(module_name)
    if spec is None:
        raise ValueError(f"module {module_name!r} could not be resolved")

    file_path: Optional[str] = spec.origin
    if file_path is None:
        raise ValueError(f"module {module_name!r} has no origin")
    return file_path


def set_config_env_vars(sections: Tuple[str, ...], config: Dict[str, Any]) -> None:
    """Set config params as env vars using EnvironProvider naming convention."""
    if config:
        add_config_dict_to_env(config, sections, overwrite_keys=True)


def activate_profile(entry_point: TRuntimeEntryPoint) -> None:
    """Activates the profile of `entry_point` in this process and in the processes it starts."""
    if profile := entry_point.get("profile"):
        _activate_profile(profile)


def get_config_sections(entry_point: TRuntimeEntryPoint) -> Tuple[str, ...]:
    """Config sections of the job, `jobs.<section>.<name>`, or `jobs.<name>` for a module."""
    return (ws_known_sections.JOBS,) + tuple(p for p in parse_job_ref(entry_point["job_ref"]) if p)


def apply_job_configuration(entry_point: TRuntimeEntryPoint) -> None:
    """Updates job behavior settings in `entry_point` from configuration.

    Explicit entry point values take precedence over config providers. A setting in `config` of the
    entry point takes precedence over both.
    """
    run_config = entry_point.get("config", {})
    explicit = {
        key: entry_point.get(key)
        for key in ("incremental_mode", "auto_refresh_pipeline_mode")
        if entry_point.get(key) and key not in run_config
    }
    config = resolve_configuration(
        JobConfiguration(),
        sections=get_config_sections(entry_point),
        explicit_value=explicit or None,
    )
    if config.incremental_mode:
        entry_point["incremental_mode"] = config.incremental_mode
    if config.auto_refresh_pipeline_mode:
        entry_point["auto_refresh_pipeline_mode"] = config.auto_refresh_pipeline_mode


def set_pipelines_refresh(entry_point: TRuntimeEntryPoint) -> None:
    """Sets the refresh mode of pipelines for this run. Without one, the mode set by the user stays."""
    env_key = EnvironProvider.get_key_name("refresh", known_sections.PIPELINES)
    # a job that starts another job passes its environment on, but its refresh is not for that job
    user_refresh = os.environ.pop(
        known_env.DLT_USER_PIPELINES_REFRESH, os.environ.get(env_key) or "none"
    )
    refresh = entry_point.get("refresh") and entry_point.get("auto_refresh_pipeline_mode")
    if refresh:
        os.environ[known_env.DLT_USER_PIPELINES_REFRESH] = user_refresh
        os.environ[env_key] = refresh
    elif user_refresh == "none":
        os.environ.pop(env_key, None)
    else:
        os.environ[env_key] = user_refresh


def prepare_run_env(entry_point: TRuntimeEntryPoint) -> None:
    """Set interval and pipeline refresh env vars, before user code runs."""
    iv_start = entry_point.get("interval_start")
    iv_end = entry_point.get("interval_end")
    if iv_start and iv_end:
        os.environ[known_env.DLT_INTERVAL_START] = iv_start
        os.environ[known_env.DLT_INTERVAL_END] = iv_end

    # subprocess launchers exec the user module, so the join decision only reaches incrementals
    # through the environment
    if "incremental_mode" in entry_point:
        os.environ[known_env.DLT_ALLOW_EXTERNAL_SCHEDULERS] = str(
            resolve_incremental_mode(entry_point) == "interval"
        )
    else:
        os.environ.pop(known_env.DLT_ALLOW_EXTERNAL_SCHEDULERS, None)

    # `require.timezone` holds for the whole run, so a manually or on-success triggered job gets
    # it without any interval
    os.environ[known_env.DLT_INTERVAL_TIMEZONE] = entry_point.get("interval_timezone", "UTC")
    # this interpreter read the env at import, so re-read what was just set
    set_context_timezone(None)

    set_pipelines_refresh(entry_point)


def configure_run(entry_point: TRuntimeEntryPoint) -> None:
    """Activates the profile of `entry_point`, and sets the configuration and the env vars of its
    run. Updates the job behavior settings in `entry_point`.

    Every launcher calls it before it imports or starts user code.
    """
    # configuration is read with the profile of the run
    activate_profile(entry_point)
    set_config_env_vars(get_config_sections(entry_point), entry_point.get("config", {}))
    apply_job_configuration(entry_point)
    prepare_run_env(entry_point)
