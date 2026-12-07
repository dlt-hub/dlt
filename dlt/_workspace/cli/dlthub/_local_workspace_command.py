import argparse
import contextlib
import sys
import webbrowser
from pathlib import Path
from typing import Any, Dict, List, Optional

from dlt.common import json
from dlt.common.configuration.specs.pluggable_run_context import RunContextBase

from dlt._workspace._workspace_context import WorkspaceRunContext, active
from dlt._workspace.cli import echo as fmt, utils
from dlt._workspace.cli._pipeline_command import list_pipelines
from dlt._workspace.cli.dlthub.typing import (
    TCurrentProfileInfo,
    TDeploymentManifestInfo,
)
from dlt._workspace.cli.dlthub.utils import (
    check_delete_local_data,
    delete_local_data,
    fetch_deployment_info,
    fetch_workspace_info,
    generate_deployment_manifest,
    get_deployment_target,
)
from dlt._workspace.deployment.requirements import export_workspace_requirements_with_warnings
from dlt._workspace.settings_files import dump_yaml
from dlt._workspace.typing import TLocationInfo, TProviderInfo
from dlt._workspace.access import format_data_access


def _format_location_tag(loc: TLocationInfo) -> str:
    """Build a human-readable tag for a location (e.g. '(global, profile: dev)')."""
    parts = []
    if loc["scope"] == "global":
        parts.append("global")
    if profile_name := loc.get("profile_name"):
        parts.append("profile: %s" % profile_name)
    if not loc["present"]:
        parts.append("not found")
    if parts:
        return " (%s)" % ", ".join(parts)
    return ""


def format_remote_workspace(workspace_name: str, workspace_id: Optional[str]) -> str:
    """The workspace deployment of an environment as name and id, or as name and `not
    connected` while the local workspace is not connected in the environment."""
    if workspace_id:
        return "%s, id %s" % (fmt.bold(workspace_name), workspace_id)
    return "%s, not connected" % fmt.bold(workspace_name)


def print_profile_section(
    profile: TCurrentProfileInfo, configured_profiles: Optional[List[str]] = None
) -> None:
    """Renders the section of the active profile: name, location, data access, environment, paths,
    the recorded and default markers, and the profiles with settings files."""
    fmt.echo("Settings for profile %s:" % fmt.bold(profile["name"]))
    fmt.echo(
        "  %s profile with %s"
        % (
            profile["location"].capitalize(),
            fmt.bold(format_data_access(profile["data_access"])),
        )
    )
    if env := profile.get("env"):
        fmt.echo("  Environment %s" % fmt.bold(env))
        if workspace_name := profile.get("workspace_name"):
            fmt.echo(
                "  Workspace deployment %s"
                % format_remote_workspace(workspace_name, profile.get("workspace_id"))
            )
        if deployment_module := profile.get("deployment_module"):
            fmt.echo("  Deployment module %s" % fmt.bold(deployment_module))
    if profile["also_in_env"]:
        fmt.echo(
            "  Other profiles of the environment: %s" % fmt.bold(", ".join(profile["also_in_env"]))
        )
    fmt.echo("  Pipelines and other working data: %s" % fmt.bold(profile["data_dir"]))
    fmt.echo("  Locally loaded data: %s" % fmt.bold(profile["local_dir"]))
    flags = (
        ("recorded in .dlt/profile-name", profile["is_pinned"]),
        ("default", profile.get("default")),
    )
    markers = [m for m, on in flags if on]
    if markers:
        fmt.echo("  Profile is %s" % fmt.bold(" and ".join(markers)))
    if configured_profiles:
        fmt.echo("Profiles with settings files: %s" % fmt.bold(", ".join(configured_profiles)))


def print_providers(providers: List[TProviderInfo], verbosity: int) -> None:
    """Renders configuration provider locations; verbosity > 0 also lists not-found locations."""
    fmt.echo("found configuration in following locations:")
    total_not_found_count = 0
    for prov in providers:
        fmt.echo("* %s" % fmt.bold(prov["name"]))
        for loc in prov["locations"]:
            if loc["present"]:
                tag = _format_location_tag(loc)
                fmt.echo("    %s%s" % (loc["path"], tag))
            else:
                if verbosity > 0:
                    tag = _format_location_tag(loc)
                    fmt.echo("    %s" % fmt.style("%s%s" % (loc["path"], tag), fg="yellow"))
                else:
                    total_not_found_count += 1
        if prov["is_empty"]:
            fmt.echo("    provider is empty")
    if verbosity == 0 and total_not_found_count > 0:
        fmt.echo(
            "%s location(s) were probed but not found. Use %s to see details."
            % (fmt.bold(str(total_not_found_count)), fmt.bold("-v"))
        )


@utils.track_command("local", track_before=False, operation="info")
def print_workspace_info(
    run_context: WorkspaceRunContext,
    verbosity: int = 0,
    show_manifest: bool = False,
    show_requirements: bool = False,
) -> None:
    # the manifests print alone, so their output can be piped
    if show_manifest or show_requirements:
        _print_deployment_manifests(run_context, show_manifest, show_requirements)
        return
    info = fetch_workspace_info()

    if info["name"]:
        fmt.echo("Workspace %s:" % fmt.bold(info["name"]))
    fmt.echo("Workspace dir: %s" % fmt.bold(info["run_dir"]))
    fmt.echo("Settings dir: %s" % fmt.bold(info["settings_dir"]))

    profile = info["profile"]
    if profile:
        fmt.echo()
        print_profile_section(profile, info["configured_profiles"])

    fmt.echo()
    print_providers(info["providers"], verbosity)
    # installed toolkits
    if info["installed_toolkits"]:
        fmt.echo()
        fmt.echo(
            "Installed toolkits: %s"
            % ", ".join(fmt.bold(n) for n in sorted(info["installed_toolkits"]))
        )
    if info["verified_sources"]:
        fmt.echo()
        fmt.echo("Installed verified sources:")
        for source in info["verified_sources"]:
            fmt.echo(
                "* %s %s" % (fmt.bold(source["name"]), utils.format_verified_source_version(source))
            )

    # list pipelines in the workspace
    fmt.echo()
    list_pipelines(run_context.get_data_entity("pipelines"), verbosity)

    # deployment manifest summary
    fmt.echo()
    _print_deployment_info(fetch_deployment_info(), verbosity)


def _print_deployment_manifests(
    run_context: WorkspaceRunContext, show_manifest: bool, show_requirements: bool
) -> None:
    """Prints the deployment manifest as YAML and the requirements manifest as JSON."""
    if show_manifest:
        # the deployment module may print while it is imported
        with contextlib.redirect_stdout(sys.stderr):
            manifest, warnings = generate_deployment_manifest(*get_deployment_target())
        fmt.echo(dump_yaml(dict(manifest)))
        _print_warnings(warnings)
    if show_requirements:
        requirements, warnings = export_workspace_requirements_with_warnings(
            Path(run_context.run_dir)
        )
        fmt.echo(json.dumps(requirements, pretty=True))
        _print_warnings(warnings)


def _print_warnings(warnings: List[str]) -> None:
    # stdout holds the manifest alone
    for warning in warnings:
        fmt.echo(fmt.warning_style("WARNING: " + warning), err=True)


def _print_deployment_info(info: TDeploymentManifestInfo, verbosity: int) -> None:
    status = info["status"]
    module = info.get("deployment_module")
    from_module = " from %s" % fmt.bold(module) if module else ""
    if status == "not_found":
        fmt.echo("Deployment: no deployment module found (create %s)" % fmt.bold(module or "one"))
        return
    if status == "generation_failed":
        fmt.warning("Deployment: dlt failed to generate the manifest%s" % from_module)
        if verbosity > 0 and info.get("error"):
            fmt.echo(info["error"])
        return

    counts = info["counts_by_category"]
    total = info["total_jobs"]
    # sort by descending count, then by category name for stability
    parts = [
        "%d %s(s)" % (n, cat) for cat, n in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    ]
    breakdown = ", ".join(parts)
    for_env = (
        " to environment %s" % fmt.bold(info["environment"]) if info.get("environment") else ""
    )
    fmt.echo(
        "Deployment%s%s: %s job(s): %s" % (for_env, from_module, fmt.bold(str(total)), breakdown)
    )

    if verbosity == 0:
        return

    max_name = max((len(j["display_label"]) for j in info["jobs"]), default=8)
    for job in info["jobs"]:
        triggers: List[str] = []
        if "default_trigger" in job:
            triggers.append("%s" % job["default_trigger"])
        triggers.extend(job["triggers"])
        if not triggers:
            if job["category"] in ("interactive", "mcp", "dashboard", "notebook"):
                triggers = ["(interactive)"]
            else:
                triggers = ["(manual only)"]
        profile = "  profile %s" % job["profile"] if job.get("profile") else ""
        fmt.echo(
            "  %s  %s%s" % (job["display_label"].ljust(max_name), ", ".join(triggers), profile)
        )


@utils.track_command("local", track_before=False, operation="clean")
def clean_workspace(run_context: RunContextBase, args: argparse.Namespace) -> None:
    fmt.echo("Local pipelines data will be removed. Remote destinations are not affected.")
    deleted_dirs = check_delete_local_data(run_context, args.skip_local_data_dir)
    if deleted_dirs:
        delete_local_data(run_context, deleted_dirs)


@utils.track_command("local", True, operation="show")
def show_workspace(run_context: WorkspaceRunContext, edit: bool) -> None:
    from dlt._workspace.helpers.dashboard.runner import run_dashboard

    run_dashboard(edit=edit)


def _add_pipeline_name(parser: argparse.ArgumentParser, _op: str) -> None:
    parser.add_argument("pipeline_name", nargs="?", help="Pipeline name")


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


def execute_run(args: argparse.Namespace) -> None:
    """Run a batch job locally — interactive job-types are forbidden."""
    _execute_one(args, forbidden_job_type="interactive", available_selectors=["batch"])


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


def _execute_one(
    args: argparse.Namespace,
    *,
    forbidden_job_type: Optional[str],
    selectors: Optional[List[str]] = None,
    available_selectors: Optional[List[str]] = None,
) -> None:
    """Shared local controller for run/serve/pipeline-run."""
    # lazy import prevents optional deps to be imported at the top

    from dlt._workspace.deployment._run_helpers import fetch_run_info
    from dlt._workspace.deployment._run_typing import TRunBannerInfo
    from dlt._workspace.deployment._run_views import (
        pick_one_job,
        print_run_banner,
        print_run_plan,
        print_run_warnings,
    )
    from dlt._workspace.deployment.launchers._launcher import exec_process

    cli_config = _parse_config_args(getattr(args, "config", None) or [])
    if verbosity := getattr(args, "verbosity", 0):
        # the launcher runs in its own process and reads the level from the entry point config
        cli_config.setdefault("agent", {}).setdefault("verbosity", verbosity + 1)
    info = fetch_run_info(
        selector=getattr(args, "selector_or_job_ref", None),
        selectors=selectors,
        deployment=getattr(args, "deployment", None),
        user_profile=getattr(args, "profile", None),
        user_start=getattr(args, "start", None),
        user_end=getattr(args, "end", None),
        user_refresh=getattr(args, "refresh", False),
        cli_config=cli_config,
        job_ref=getattr(args, "job_ref", None),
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

    banner: TRunBannerInfo = {
        "display_label": info["display_label"],
        "job_ref": info["job_ref"],
        "trigger": info["trigger"],
        "trigger_humanized": info["trigger_humanized"],
        "profile": info["entry_point"]["profile"],
        "location": "local",
        "run_id": info["run_id"],
    }
    if ws_name := active().name:
        banner["workspace_name"] = ws_name
    if info["entry_point"].get("job_type") == "interactive":
        if port := info["entry_point"].get("run_args", {}).get("port"):
            banner["port"] = int(port)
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
