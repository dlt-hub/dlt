"""CLI views for `run` / `serve` orchestration: banner, warnings, plan."""

from typing import Any, Dict, List, Optional

from dlt.common import json

from dlt._workspace.cli import echo as fmt
from dlt._workspace.deployment._run_typing import TRunBannerInfo, TRunJobInfo
from dlt._workspace.deployment.agent.transcript import mark, status_mark
from dlt._workspace.deployment.job_result import is_agent_result
from dlt._workspace.deployment.typing import TJobResult

# released plugins import it from here
from dlt._workspace.deployment.local_run import pick_one_job


def print_run_warnings(
    warnings: List[str],
    *,
    refresh_warning: Optional[str] = None,
    profile_warning: Optional[str] = None,
) -> None:
    """Emit each manifest/refresh/profile warning via `fmt.warning`."""
    for w in warnings:
        fmt.warning(w)
    if refresh_warning:
        fmt.warning(refresh_warning)
    if profile_warning:
        fmt.warning(profile_warning)


def print_run_plan(info: TRunJobInfo) -> None:
    """Render the resolved run plan (used for `-v` / `--dry-run`)."""
    fmt.echo("job_ref: %s" % info["job_ref"])
    fmt.echo("trigger: %s" % info["trigger"])
    fmt.echo("launcher: %s" % info["launcher"])
    fmt.echo("run_id:  %s" % info["run_id"])
    fmt.echo("entry_point:")
    fmt.echo(json.typed_dumps(info["entry_point"], pretty=True))


def print_job_result(result: TJobResult, emojis: bool = True) -> None:
    """Render the structured result a job returned, after its run finished."""
    fields: Dict[str, Any] = dict(result)
    fmt.echo("")
    fmt.echo("%sResult  [%s]" % (mark("result", emojis), result["type"]))
    # agent results carry a status and a summary
    if is_agent_result(result["type"]):
        status = fields.get("status", "")
        fmt.echo("  status:     %s%s" % (status_mark(status, emojis), status))
        if summary := fields.get("summary"):
            fmt.echo("  summary:    %s" % summary)
    for entity in fields.get("object") or []:
        fmt.echo("  %s: %s" % (entity["type"], entity["id"]))
    if trace := fields.get("trace"):
        fmt.echo(
            "  loop:       %s on %s, %s turns, %s tokens"
            % (
                trace.get("loop_type", "?"),
                trace.get("model", "?"),
                trace.get("turn_count", 0),
                trace.get("total_tokens", 0),
            )
        )
        if (tools := trace.get("local_tools")) is not None:
            wired = ", ".join(f"{name} ({verb})" for name, verb in tools.items())
            fmt.echo("  local tools: %s" % (wired or "none"))
    payload = fields.get("result")
    if payload is not None:
        fmt.echo(json.typed_dumps(payload, pretty=True))


def print_run_banner(info: TRunBannerInfo) -> None:
    """Print the unified `Starting <job> [local|remote]` banner."""
    color = "green" if info["location"] == "local" else "cyan"
    chip = fmt.style(info["location"], fg=color)
    fmt.echo("Starting %s  [%s]" % (fmt.bold(info["display_label"]), chip))
    fmt.echo("  job_ref:    %s" % info["job_ref"])
    fmt.echo("  trigger:    %s" % info["trigger_humanized"])
    if "interval" in info:
        fmt.echo("  interval:   %s to %s" % info["interval"])
    if info.get("refresh"):
        fmt.echo("  refresh:    yes")
    if info.get("first_run"):
        fmt.echo("  first run:  yes")
    if info.get("attempt", 1) > 1:
        fmt.echo("  attempt:    %d" % info["attempt"])
    fmt.echo("  profile:    %s" % info["profile"])
    if "run_id" in info:
        fmt.echo("  run_id:     %s" % info["run_id"])
    if "workspace_name" in info:
        fmt.echo("  workspace:  %s" % info["workspace_name"])
    if "port" in info:
        fmt.echo("Listening on http://localhost:%d" % info["port"])
