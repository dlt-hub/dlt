"""Runs a job of the workspace on this machine, as `dlthub local run` does. A plugin can use
`add_run_args` and `execute_run` in a command of its own."""

import argparse
import sys
import webbrowser
from typing import Any, Dict, List, Optional

from dlt.common import json
from dlt.common.time import ensure_datetime_in_tz, to_tzinfo

from dlt._workspace._workspace_context import active
from dlt._workspace.cli import echo as fmt
from dlt._workspace.cli.utils import display_run_context_info
from dlt._workspace.deployment._run_typing import TRunBannerInfo, TRunJobInfo

SELECTOR_HELP = "Job ref, trigger selector (tag:..., schedule:*), or a .py file to run as a script."


def add_run_args(
    parser: argparse.ArgumentParser,
    *,
    include_interval_and_refresh: bool,
    selector_help: str = SELECTOR_HELP,
) -> None:
    """Adds the arguments of `dlthub local run` to `parser`, for a command that runs a job with
    `execute_run`.

    Args:
        parser (argparse.ArgumentParser): Parser of the command.
        include_interval_and_refresh (bool): Also adds `--start`, `--end`, `--refresh`,
            `--first-run` and `--retry-attempt`, which only a batch job takes.
        selector_help (str): Help of the positional argument, `selector_or_job_ref`. Set it when
            your command finds the job by something else.
    """
    parser.add_argument(
        "selector_or_job_ref",
        nargs="?",
        default=None,
        help=selector_help,
    )
    parser.add_argument(
        "--deployment",
        default=None,
        metavar="FILE",
        help=(
            "Path to a .py deployment module. Defaults to the deployment module of the"
            " environment, else __deployment__.py."
        ),
    )
    parser.add_argument(
        "--job-ref",
        default=None,
        metavar="REF",
        help="Pick this job when the selector matches multiple jobs.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Resolve the job and print the entry point without launching",
    )
    parser.add_argument(
        "-c",
        "--config",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Config key=value pairs passed to the job (repeatable)",
    )
    if include_interval_and_refresh:
        parser.add_argument(
            "--start",
            default=None,
            metavar="ISO",
            help=(
                "Override interval start (ISO 8601). Naive values use the job's timezone. A"
                " schedule: job snaps it back to the latest cron tick."
            ),
        )
        parser.add_argument(
            "--end",
            default=None,
            metavar="ISO",
            help=(
                "Override interval end (ISO 8601). Defaults to the end of the last elapsed tick or"
                " period if --start is set, never past the declared interval end."
            ),
        )
        parser.add_argument(
            "--refresh",
            action="store_true",
            help="Request a refresh run.",
        )
        add_attempt_args(parser)


def _parse_retry_attempt(value: str) -> int:
    try:
        attempt = int(value)
    except ValueError:
        attempt = 0
    if attempt < 1:
        raise argparse.ArgumentTypeError(f"{value!r} is not an attempt number, the first one is 1")
    return attempt


def add_attempt_args(parser: argparse.ArgumentParser) -> None:
    """Adds the options of a local batch run that set `first_run` and `retry` of the run context."""
    parser.add_argument(
        "--first-run",
        action="store_true",
        help=(
            "Run the job as if it never completed a run. Its interval starts at the declared"
            " interval start, unless --start is set."
        ),
    )
    parser.add_argument(
        "--retry-attempt",
        type=_parse_retry_attempt,
        default=1,
        metavar="N",
        help=(
            "Run the job as its attempt N. Defaults to 1, the first attempt. An attempt above 1 is"
            " a retry of a failed run: pass --start, --end, --refresh and --first-run of that run"
            " again."
        ),
    )


def _parse_config_args(pairs: List[str]) -> Dict[str, Any]:
    """`KEY=VALUE` pairs into a config dict. A dotted key nests, as config sections do."""
    config: Dict[str, Any] = {}
    for pair in pairs:
        if "=" not in pair:
            raise ValueError(f"config must be KEY=VALUE, got: {pair!r}")
        key, value = pair.split("=", 1)
        *sections, name = key.split(".")
        target = config
        for section in sections:
            target = target.setdefault(section, {})
        target[name] = value
    return config


def execute_run(args: argparse.Namespace, job_ref: Optional[str] = None) -> None:
    """Runs a batch job on this machine, as `dlthub local run` does.

    Args:
        args (argparse.Namespace): Arguments of the command. `add_run_args` defines them.
        job_ref (Optional[str]): Ref of the job to run. Defaults to the job that `args` select.

    Raises:
        NoMatchingJobs: No batch job matches.
        AmbiguousJobSelector: Several jobs match and dlt cannot ask which one to run.
        JobRefNotInCandidates: `--job-ref` is not one of the matching jobs.
        ManifestImportError: The deployment module cannot be imported.
    """
    _execute_one(
        args, forbidden_job_type="interactive", available_selectors=["batch"], job_ref=job_ref
    )


# interactive launchers (streamlit, marimo, mcp, dashboard) bind this address
_SERVE_BIND_HOST = "0.0.0.0"
_WILDCARD_BIND_HOSTS = ("0.0.0.0", "::", "")


def open_serve_browser(port: int, host: str = _SERVE_BIND_HOST) -> None:
    """Open the local serve URL when the CLI session is interactive.

    Args:
        port (int): Listen port the server binds.
        host (str): Bind host. `0.0.0.0`, `::`, and an empty host open on localhost.
    """
    if not fmt.is_interactive():
        return
    browse_host = "localhost" if host in _WILDCARD_BIND_HOSTS else host
    url = "http://%s:%d" % (browse_host, port)
    fmt.echo("Opening %s" % url)
    try:
        webbrowser.open(url)
    except Exception:
        # headless environments have no browser; the banner already printed the url
        pass


def execute_serve(args: argparse.Namespace) -> None:
    """Serve an interactive job locally — batch job-types are forbidden."""
    _execute_one(args, forbidden_job_type="batch", available_selectors=["interactive"])


def execute_pipeline_run(args: argparse.Namespace) -> None:
    """Run a job by pipeline name (`dlthub local pipeline run <name>`)."""
    selectors = [f"pipeline_name:{args.pipeline_name}"]
    _execute_one(
        args,
        forbidden_job_type="interactive",
        selectors=selectors,
        available_selectors=["pipeline_name:*"],
    )


def _make_run_banner(info: TRunJobInfo) -> TRunBannerInfo:
    entry_point = info["entry_point"]
    banner: TRunBannerInfo = {
        "display_label": info["display_label"],
        "job_ref": info["job_ref"],
        "trigger": info["trigger"],
        "trigger_humanized": info["trigger_humanized"],
        "profile": entry_point["profile"],
        "location": "local",
        "run_id": info["run_id"],
        "refresh": entry_point["refresh"],
        "first_run": entry_point["first_run"],
        "attempt": entry_point["retry"]["attempt"],
    }
    # a job without a schedule runs at a point in time
    if entry_point["interval_start"] != entry_point["interval_end"]:
        job_tz = to_tzinfo(entry_point["interval_timezone"])
        banner["interval"] = (
            ensure_datetime_in_tz(entry_point["interval_start"], job_tz),
            ensure_datetime_in_tz(entry_point["interval_end"], job_tz),
        )
    if ws_name := active().name:
        banner["workspace_name"] = ws_name
    if entry_point.get("job_type") == "interactive":
        if port := entry_point.get("run_args", {}).get("port"):
            banner["port"] = int(port)
    return banner


def _execute_one(
    args: argparse.Namespace,
    *,
    forbidden_job_type: Optional[str],
    selectors: Optional[List[str]] = None,
    available_selectors: Optional[List[str]] = None,
    job_ref: Optional[str] = None,
) -> None:
    """Shared local controller for run/serve/pipeline-run."""
    # lazy import prevents optional deps to be imported at the top

    from dlt._workspace.deployment._run_helpers import fetch_run_info
    from dlt._workspace.deployment._run_views import (
        print_run_banner,
        print_run_plan,
        print_run_warnings,
    )
    from dlt._workspace.deployment.launchers._launcher import exec_process
    from dlt._workspace.deployment.local_run import pick_one_job

    display_run_context_info()
    selector = job_ref or getattr(args, "selector_or_job_ref", None)
    cli_config = _parse_config_args(getattr(args, "config", None) or [])
    if verbosity := getattr(args, "verbosity", 0):
        # the launcher runs in its own process and reads the level from the entry point config
        cli_config.setdefault("agent", {}).setdefault("verbosity", verbosity + 1)
    info = fetch_run_info(
        selector=selector,
        selectors=selectors,
        deployment=getattr(args, "deployment", None),
        user_profile=getattr(args, "profile", None),
        user_start=getattr(args, "start", None),
        user_end=getattr(args, "end", None),
        user_refresh=getattr(args, "refresh", False),
        first_run=getattr(args, "first_run", False),
        retry_attempt=getattr(args, "retry_attempt", 1),
        cli_config=cli_config,
        job_ref=job_ref or getattr(args, "job_ref", None),
        forbidden_job_type=forbidden_job_type,
        available_selectors=available_selectors,
        pick=pick_one_job,
    )
    if info is None:
        fmt.echo("No jobs found in manifest.")
        return

    print_run_warnings(
        info["manifest_warnings"],
        refresh_warning=info.get("refresh_warning"),
        profile_warning=info.get("profile_warning"),
    )

    if getattr(args, "verbosity", 0) or args.dry_run:
        print_run_plan(info)
    if args.dry_run:
        fmt.echo("--dry-run: not launching")
        return

    banner = _make_run_banner(info)
    print_run_banner(banner)
    # exec_process replaces this process, so the browser has to open first
    if port := banner.get("port"):
        open_serve_browser(port, _SERVE_BIND_HOST)

    exec_process(
        [
            sys.executable,
            "-u",
            "-m",
            info["launcher"],
            "--run-id",
            info["run_id"],
            "--trigger",
            info["trigger"],
            "--entry-point",
            json.typed_dumps(info["entry_point"]),
        ]
    )
