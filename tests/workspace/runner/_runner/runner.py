"""Local workspace runner — simulates the runtime scheduler for development."""

import random
import signal
import sys
import time
import zlib
from datetime import datetime, timedelta, timezone  # noqa: I251
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Set, Tuple
from uuid import uuid4

from dlt.common import json
from dlt._workspace.deployment._job_ref import resolve_job_ref, short_name as job_short_name
from dlt._workspace.deployment._retry_helpers import compute_retry_delay
from dlt._workspace.deployment._run_helpers import build_runtime_entry_point
from dlt._workspace.deployment.freshness import (
    get_refresh_cascade_targets,
    parse_freshness_constraint,
)
from dlt._workspace.deployment.launchers import LAUNCHER_JOB, LAUNCHER_MODULE
from dlt._workspace.deployment.manifest import expand_triggers, manifest_from_module
from dlt._workspace.deployment.requirements import DLT_PKG_NAME, get_pkg_install_spec
from dlt.common.typing import TTimeInterval
from dlt._workspace.deployment.typing import (
    TJobDefinition,
    TJobRef,
    TRetryContext,
    TRuntimeEntryPoint,
    TTrigger,
    resolve_refresh_propagation,
)
from dlt._workspace.deployment.interval import (
    TRunIntervalResolution,
    check_all_upstream_run_fresh,
    compute_run_interval,
    get_retry_abort_reason,
    resolve_declared_interval,
    resolve_interval_spec,
    resolve_job_run_interval,
)
from dlt._workspace.deployment._interval_store_freshness import (
    check_all_upstream_interval_fresh,
    next_eligible_interval,
    resolve_interval_freshness_checks,
    resolve_run_freshness_refs,
)
from tests.workspace.runner._runner.freshness_store import (
    DuckDBJobFreshnessStore,
    TJobFreshnessStore,
)
from tests.workspace.runner._runner.interval_store import DuckDBIntervalStore, TIntervalStore
from tests.workspace.runner._runner.process import JobProcess
from tests.workspace.runner._runner.run_store import (
    DuckDBJobRunsStore,
    TJobRun,
    TJobRunsStore,
    TJobRunStatus,
)
from tests.workspace.runner._runner.scheduler import TriggerScheduler
from dlt._workspace.deployment.exceptions import InvalidJobRef, InvalidTrigger
from dlt._workspace.deployment import trigger as _triggers
from dlt._workspace.deployment._trigger_helpers import (
    is_selector,
    match_triggers_with_selectors,
    maybe_parse_schedule,
    parse_trigger,
    pick_trigger,
)

INTERACTIVE_PORT_START = 5000

# stable color palette for job name prefixes
_JOB_COLORS = [
    "\033[36m",  # cyan
    "\033[33m",  # yellow
    "\033[35m",  # magenta
    "\033[32m",  # green
    "\033[34m",  # blue
    "\033[91m",  # bright red
    "\033[96m",  # bright cyan
    "\033[93m",  # bright yellow
    "\033[95m",  # bright magenta
    "\033[92m",  # bright green
]
_RESET = "\033[0m"
_BOLD = "\033[1m"
_use_color = sys.stderr.isatty()


def _job_color(name: str) -> str:
    """Stable color for a job name, deterministic across runs."""
    if not _use_color:
        return ""
    return _JOB_COLORS[zlib.crc32(name.encode()) % len(_JOB_COLORS)]


class TPendingRetry(NamedTuple):
    """A failed run that starts again with the same interval at `retry_at`."""

    run: TJobRun
    attempt: int
    retry_at: datetime


# module-level state for signal handler
_processes: Dict[str, JobProcess] = {}
_shutting_down = False
_interval_store: Optional[TIntervalStore] = None
_runs_store: Optional[TJobRunsStore] = None
_freshness_store: Optional[TJobFreshnessStore] = None
_running_run_ids: Dict[str, str] = {}
_pending_retries: Dict[str, TPendingRetry] = {}
_retry_attempts: Dict[str, int] = {}
"""Retry attempt of the active run of each job that runs a retry."""
_refreshed_first_runs: Set[str] = set()
"""Jobs that a refresh cleared before their first run: that run is a first run and a refresh."""
_first_run_ids: Set[str] = set()
"""Ids of the first runs of jobs. Their retries are first runs too."""
_retry_contexts: Dict[str, TRetryContext] = {}
"""Retry context of each started run, by run id."""
_run_numbers: Dict[str, int] = {}
"""Number of the last run of each job. The attempts of a run share it."""
_all_jobs_map: Dict[str, TJobDefinition] = {}
_config: Dict[str, Any] = {}
_display_names: Dict[str, str] = {}
_max_name_len: int = 8


def _build_display_names(jobs: List[TJobDefinition]) -> Dict[str, str]:
    """Build display name map: pipeline_name(short) for pipeline jobs, short otherwise."""
    names: Dict[str, str] = {}
    for j in jobs:
        ref = j["job_ref"]
        short = job_short_name(ref)
        pipeline_name = j.get("deliver", {}).get("pipeline_name")
        names[ref] = f"{pipeline_name}({short})" if pipeline_name else short
    return names


def _short(job_ref: str) -> str:
    """Display name for a job_ref, using pipeline prefix when available."""
    return _display_names.get(job_ref, job_short_name(job_ref))


def _close_stores() -> None:
    """Close all per-runner stores. Safe to call repeatedly."""
    if _interval_store is not None:
        _interval_store.close()
    if _runs_store is not None:
        _runs_store.close()
    if _freshness_store is not None:
        _freshness_store.close()


def _on_non_interval_success(
    job_ref: str,
    run_record: Optional[TJobRun],
) -> None:
    """Advance `prev_completed_run` after a successful non-interval run.

    The new watermark is the `interval_end` of the run, else its `started_at`, as in the runtime.
    The `interval_start` of a run is the old watermark and does not advance it.

    A completion clears no other job. A start clears the refresh cascade, in `_try_start_job` for
    an `always` job and in `_eager_refresh_cascade` for `--refresh`. The freshness store's
    monotonic guard handles out-of-order completions. A run created before a clear does not set
    the cleared watermark.
    """
    if run_record is None:
        return
    new_prev = run_record.get("interval_end") or run_record.get("started_at")
    if new_prev is None:
        return
    clear_count = run_record.get("clear_count")
    if (
        clear_count is not None
        and clear_count != _freshness_store.get_clear_count(job_ref)
        and _freshness_store.get_prev_completed_run(job_ref) is None
    ):
        _log_job(_short(job_ref), 2, "watermark not set: the job was cleared during the run")
        return
    data_start = run_record.get("interval_start") or run_record.get("started_at")
    _freshness_store.set_prev_completed_run(job_ref, new_prev, data_start=data_start)


def _on_run_completed(
    job_def: TJobDefinition, run_record: Optional[TJobRun], port_counter: List[int], now: datetime
) -> None:
    """Advance the watermark of the job. After a retry, start a run for the skipped ticks."""
    _on_non_interval_success(job_def["job_ref"], run_record)
    if _retry_attempts.pop(job_def["job_ref"], None) is not None:
        _wake_job(job_def, port_counter, now)


def _clear_refresh_cascade(job_ref: str, cleared: Set[str]) -> None:
    """Clear the watermark of `job_ref` and of its refresh cascade targets.

    A cleared job keeps its pending retry, which aborts when it is due.
    """
    # the first run check comes before the clear, as in the runtime
    if _is_first_run(job_ref):
        _refreshed_first_runs.add(job_ref)
    for ref in [job_ref, *get_refresh_cascade_targets(job_ref, _all_jobs_map)]:
        if ref not in cleared:
            _freshness_store.clear_prev_completed_run(ref)
            cleared.add(ref)


def _schedule_retry(job_def: TJobDefinition, run: TJobRun, now: datetime) -> None:
    """Schedule a retry of the failed `run` after the `execute.retry` delay, if retries are left."""
    job_ref = job_def["job_ref"]
    used = _retry_attempts.pop(job_ref, 0)
    spec = (job_def.get("execute") or {}).get("retry")
    if not spec or _is_interval_job(job_def):
        return
    short = _short(job_ref)
    if used >= spec["max_retries"]:
        _log_job(short, 2, f"no retries left: {used} of {spec['max_retries']} used")
        return
    retry_at = now + timedelta(seconds=compute_retry_delay(spec, used + 1))
    _pending_retries[job_ref] = TPendingRetry(run, used + 1, retry_at)
    _log_job(short, 2, f"retry {used + 1} of {spec['max_retries']} scheduled at {retry_at}")


def _get_retry_abort_reason(job_def: TJobDefinition, run: TJobRun) -> Optional[str]:
    """Return why the retry of the failed `run` aborts, `None` when the retry can start."""
    job_ref = job_def["job_ref"]
    if run.get("clear_count", 0) != _freshness_store.get_clear_count(job_ref):
        return "the job was cleared"
    refs, _ = resolve_run_freshness_refs(job_def.get("freshness", []), _all_jobs_map)
    return get_retry_abort_reason(
        job_def,
        _all_jobs_map,
        TTimeInterval(run["interval_start"], run["interval_end"]),
        run.get("was_first_run", False),
        _freshness_store.get_prev_completed_run(job_ref),
        _get_upstream_watermarks(refs)[0],
        _get_upstream_data_starts(refs),
        explicit_start=run.get("explicit_start"),
    )


def _start_retry(
    job_def: TJobDefinition, pending: TPendingRetry, port_counter: List[int], now: datetime
) -> bool:
    """Start the pending retry of `job_def`, or abort it when its interval changed.

    Returns `False` when the retry aborts.
    """
    job_ref = job_def["job_ref"]
    del _pending_retries[job_ref]
    short = _short(job_ref)
    reason = _get_retry_abort_reason(job_def, pending.run)
    if reason:
        _log_job(short, 2, f"retry aborted: {reason}")
        return False
    interval = TTimeInterval(pending.run["interval_start"], pending.run["interval_end"])
    _log_job(short, 2, f"retry {pending.attempt} starts with [{interval[0]}, {interval[1]})")
    failed = _retry_contexts[pending.run["run_id"]]
    retry: TRetryContext = {
        "attempt": failed["attempt"] + 1,
        "max_retries": failed["max_retries"],
        "previous_attempts": [pending.run["run_id"], *failed["previous_attempts"]],
        "run_number": failed["run_number"],
    }
    _start_job(
        job_def,
        TTrigger(pending.run["trigger"]),
        port_counter,
        interval=interval,
        refresh_signal=_has_refresh_signal(job_ref),
        now=now,
        attempt=pending.attempt,
        explicit_start=pending.run.get("explicit_start"),
        first_run=pending.run["run_id"] in _first_run_ids,
        retry=retry,
    )
    return True


def _start_due_retries(port_counter: List[int], now: Optional[datetime] = None) -> None:
    """Start the retries that are due.

    A job whose retry aborts starts a run for its skipped ticks.
    """
    now = now or datetime.now(timezone.utc)
    for job_ref, pending in list(_pending_retries.items()):
        if pending.retry_at > now or _is_job_running(job_ref):
            continue
        job_def = _all_jobs_map[job_ref]
        if not _start_retry(job_def, pending, port_counter, now):
            _wake_job(job_def, port_counter, now)


def _wake_job(job_def: TJobDefinition, port_counter: List[int], now: datetime) -> None:
    """Start a timed job for the periods that elapsed while it waited for a retry."""
    trigger = job_def.get("default_trigger")
    if trigger and parse_trigger(trigger).type in ("schedule", "every"):
        _try_start_job(job_def, trigger, port_counter, skip_if_covered=True, now=now)


def _eager_refresh_cascade(
    targets: List[Tuple[TJobDefinition, TTrigger]],
    warn: Callable[[str], None],
    now: Optional[datetime] = None,
    skip_freshness: bool = False,
    explicit_start: Optional[datetime] = None,
) -> List[Tuple[TJobDefinition, TTrigger]]:
    """Clear the watermarks for `--refresh` of `targets` and return the targets to dispatch.

    A target clears its watermark and its refresh cascade, which stops at `block` jobs. `skip`
    jobs are cleared too, but their runs get no refresh signal. An interval job and a `block`
    target clear nothing, and the function returns them. A target that is running, not fresh, or
    cannot start a run after the clear clears nothing. The function does not return such a target.
    """
    now = now or datetime.now(timezone.utc)
    cleared: Set[str] = set()
    dispatched: List[Tuple[TJobDefinition, TTrigger]] = []
    for job_def, trigger in targets:
        job_ref = job_def["job_ref"]
        short = _short(job_ref)
        policy = resolve_refresh_propagation(job_def)
        if _is_interval_job(job_def) or policy == "block":
            if policy == "block":
                warn(f"{short}: --refresh ignored (refresh_propagation=block)")
            dispatched.append((job_def, trigger))
            continue
        ok, reasons = _can_dispatch_now(job_def, now, skip_freshness)
        if ok:
            resolution = _resolve_run_interval(
                job_def, now, cleared=True, explicit_start=explicit_start
            )
            ok, reasons = resolution.interval is not None, resolution.reasons
        if not ok:
            reason_text = "; ".join(reasons) if reasons else "constraints not met"
            warn(f"{short}: --refresh skipped ({reason_text})")
            continue
        _clear_refresh_cascade(job_ref, cleared)
        dispatched.append((job_def, trigger))
    return dispatched


def _timestamp() -> str:
    # microseconds truncated to milliseconds
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def _log(msg: str) -> None:
    """Log a generic runner message to stderr."""
    print(f"{_timestamp()} {msg}", file=sys.stderr, flush=True)  # noqa: T201


def _log_job(short: str, stream_no: int, line: str) -> None:
    """Log a job-prefixed line.

    stream_no=1: subprocess stdout → stdout
    stream_no=2: subprocess stderr or runner status → stderr
    """
    target = sys.stdout if stream_no == 1 else sys.stderr
    ts = _timestamp() + " " if stream_no == 2 else ""
    if _use_color:
        color = _job_color(short)
        prefix = f"{ts}{color}{_BOLD}{short:<{_max_name_len}}{_RESET} | "
    else:
        prefix = f"{ts}{short:<{_max_name_len}} | "
    print(f"{prefix}{line}", file=target, flush=True)  # noqa: T201


def _handle_signal(signum: int, frame: object) -> None:
    """Handle SIGINT/SIGTERM for graceful shutdown."""
    global _shutting_down
    if _shutting_down:
        _log("force kill...")
        for proc in _processes.values():
            if proc.is_alive():
                proc.terminate(grace_period=0)
        sys.exit(1)
    _shutting_down = True
    _log("shutting down (CTRL-C again to force)...")
    for proc in _processes.values():
        if proc.is_alive():
            proc.terminate(grace_period=proc.grace_period)


def _is_interval_job(job_def: TJobDefinition) -> bool:
    interval = job_def.get("interval")
    return interval is not None and interval.get("mode") == "parallel"


def _try_start_interval_job(
    job_def: TJobDefinition,
    trigger: TTrigger,
    port_counter: List[int],
) -> bool:
    """For interval jobs: find next eligible, check freshness, start if ready."""
    job_ref = job_def["job_ref"]
    short = _short(job_ref)

    if job_ref in _processes and _processes[job_ref].is_alive():
        return False

    cron = maybe_parse_schedule(job_def)
    if cron is None:
        _log_job(short, 2, "no schedule trigger — cannot compute intervals")
        return False

    tz = job_def.get("require", {}).get("timezone", "UTC")
    overall = resolve_interval_spec(job_def["interval"], cron, tz=tz)
    completed = _interval_store.get_completed_intervals(job_ref, overall)
    iv = next_eligible_interval(cron, overall, completed, tz=tz)
    if iv is None:
        return False

    freshness = job_def.get("freshness", [])
    if freshness:
        checks, reasons = resolve_interval_freshness_checks(iv, overall, freshness, _all_jobs_map)
        if not reasons:
            completions = {
                (c.upstream_ref, c.effective_interval): _interval_store.is_interval_completed(
                    c.upstream_ref, c.effective_interval
                )
                for c in checks
            }
            _, reasons = check_all_upstream_interval_fresh(checks, completions)
        if reasons:
            for reason in reasons:
                _log_job(short, 2, f"skipped: {reason}")
            return False

    _log_job(short, 2, f"interval [{iv[0]}, {iv[1]}) selected")
    _start_job(job_def, trigger, port_counter, interval=iv)
    return True


def _get_upstream_watermarks(
    refs: List[str],
) -> Tuple[Dict[str, Optional[datetime]], Dict[str, TJobRunStatus]]:
    """Return the watermarks and the latest run statuses of the upstream jobs `refs`.

    Sources `prev_completed_run` from `_freshness_store` for non-interval upstreams and falls
    back to `_runs_store.get_last_run()` for interval upstreams.
    """
    prev_runs: Dict[str, Optional[datetime]] = {}
    statuses: Dict[str, TJobRunStatus] = {}
    for ref in refs:
        upstream = _all_jobs_map.get(ref)
        run = _runs_store.get_last_run(ref)
        if run:
            statuses[ref] = run["status"]
        if upstream is not None and _is_interval_job(upstream):
            # interval upstreams have no prev_completed_run — derive from runs_store
            prev_runs[ref] = run["scheduled_at"] if run and run["status"] == "completed" else None
        else:
            prev_runs[ref] = _freshness_store.get_prev_completed_run(ref)
    return prev_runs, statuses


def _get_upstream_data_starts(refs: List[str]) -> Dict[str, Optional[datetime]]:
    """Return the data start of each upstream job in `refs`.

    An interval upstream with a completed run starts its data at the declared `interval.start`.
    """
    data_starts: Dict[str, Optional[datetime]] = {}
    for ref in refs:
        upstream = _all_jobs_map.get(ref)
        if upstream is not None and _is_interval_job(upstream):
            run = _runs_store.get_last_run(ref)
            completed = run is not None and run["status"] == "completed"
            data_starts[ref] = resolve_declared_interval(upstream)[0] if completed else None
        else:
            data_starts[ref] = _freshness_store.get_data_start(ref)
    return data_starts


def _resolve_run_interval(
    job_def: TJobDefinition,
    now: datetime,
    skip_if_covered: bool = False,
    cleared: bool = False,
    explicit_start: Optional[datetime] = None,
) -> TRunIntervalResolution:
    """Resolve the interval of the run that `job_def` starts at `now`.

    `cleared` ignores the watermark of the job, as after a clear.
    """
    job_ref = job_def["job_ref"]
    refs, _ = resolve_run_freshness_refs(job_def.get("freshness", []), _all_jobs_map)
    return resolve_job_run_interval(
        job_def,
        _all_jobs_map,
        now,
        None if cleared else _freshness_store.get_prev_completed_run(job_ref),
        _get_upstream_watermarks(refs)[0],
        _get_upstream_data_starts(refs),
        explicit_start=explicit_start,
        skip_if_covered=skip_if_covered,
    )


def _check_run_freshness_for(job_def: TJobDefinition, now: Optional[datetime] = None) -> List[str]:
    """Evaluate the run-based freshness constraints for `job_def` (no side effects).

    Returns the list of failure reasons (empty if fresh / no constraints).
    """
    now = now or datetime.now(timezone.utc)
    freshness = [
        constraint
        for constraint in job_def.get("freshness", [])
        if not _is_always_fresh(parse_freshness_constraint(constraint).expr, now)
    ]
    if not freshness:
        return []
    refs, reasons = resolve_run_freshness_refs(freshness, _all_jobs_map)
    if reasons:
        return reasons
    prev_runs, statuses = _get_upstream_watermarks(refs)
    _, reasons = check_all_upstream_run_fresh(
        freshness,
        _all_jobs_map,
        prev_runs,
        now_utc=now,
        freshness_options=job_def.get("freshness_options"),
        latest_run_statuses=statuses,
    )
    return reasons


def _is_always_fresh(job_ref: str, now: datetime) -> bool:
    """Return `True` for a timed job with a watermark and a declared `interval.end` in the past.

    The runtime has the same `is_always_fresh` check.
    """
    job_def = _all_jobs_map.get(job_ref)
    if job_def is None or _is_interval_job(job_def) or not _is_timed_job(job_def):
        return False
    declared_end = resolve_declared_interval(job_def)[1]
    return (
        declared_end is not None
        and declared_end < now
        and _freshness_store.get_prev_completed_run(job_ref) is not None
    )


def _is_timed_job(job_def: TJobDefinition) -> bool:
    trigger = job_def.get("default_trigger")
    return trigger is not None and parse_trigger(trigger).type in ("schedule", "every")


def _is_job_running(job_ref: str) -> bool:
    return job_ref in _processes and _processes[job_ref].is_alive()


def _compute_job_interval(
    job_def: TJobDefinition, trigger: TTrigger, now: datetime
) -> Tuple[TTimeInterval, bool]:
    """Return the interval of a run of `job_def` that starts at `now`, and its refresh signal."""
    # use default_trigger when present so an event-dispatched job (job.success,
    # manual, etc.) still computes its interval against its scheduling cron rather
    # than against the event trigger.
    tz = job_def.get("require", {}).get("timezone", "UTC")
    prev = _freshness_store.get_prev_completed_run(job_def["job_ref"])
    interval_trigger = job_def.get("default_trigger") or trigger
    return (
        compute_run_interval(interval_trigger, now, prev, tz=tz),
        _has_refresh_signal(job_def["job_ref"]),
    )


def _can_dispatch_now(
    job_def: TJobDefinition, now: Optional[datetime] = None, skip_freshness: bool = False
) -> Tuple[bool, List[str]]:
    """Check that the job is not running and that its freshness checks pass, without side effects.

    Returns `(ok, reasons)`, `reasons` is not empty when `ok` is `False`. `--refresh` calls it
    before it clears a watermark.
    """
    if _is_job_running(job_def["job_ref"]):
        return False, ["already running"]
    reasons = [] if skip_freshness else _check_run_freshness_for(job_def, now)
    return (len(reasons) == 0, reasons)


def _try_start_job(
    job_def: TJobDefinition,
    trigger: TTrigger,
    port_counter: List[int],
    skip_if_covered: bool = False,
    now: Optional[datetime] = None,
    skip_freshness: bool = False,
    explicit_start: Optional[datetime] = None,
) -> bool:
    """Check freshness, then start a non-interval job over its resolved interval.

    A manual run gets the same interval as a scheduled run. `skip_if_covered` marks a tick or a
    wake-up, which skips while a retry is pending or the last run covers the period. An `always`
    job clears itself and its refresh cascade only when its run starts.
    """
    job_ref = job_def["job_ref"]
    short = _short(job_ref)
    if _is_job_running(job_ref):
        return False
    if skip_if_covered and job_ref in _pending_retries:
        _log_job(short, 2, "skipped: retry pending")
        return False
    now = now or datetime.now(timezone.utc)
    if not skip_freshness:
        reasons = _check_run_freshness_for(job_def, now)
        if reasons:
            for reason in reasons:
                _log_job(short, 2, f"skipped: {reason}")
            return False
    if skip_if_covered and not _is_timed_job(job_def):
        last = _runs_store.get_last_run(job_ref)
        if last and last["status"] == "completed":
            return False
    always = resolve_refresh_propagation(job_def) == "always"
    resolution = _resolve_run_interval(
        job_def,
        now,
        skip_if_covered=skip_if_covered,
        cleared=always,
        explicit_start=explicit_start,
    )
    if resolution.interval is None:
        if resolution.skip == "not_ready":
            for reason in resolution.reasons:
                _log_job(short, 2, f"skipped: {reason}")
        return False
    if always:
        _clear_refresh_cascade(job_ref, set())
    _start_job(
        job_def,
        trigger,
        port_counter,
        interval=resolution.interval,
        refresh_signal=_has_refresh_signal(job_ref),
        now=now,
        explicit_start=explicit_start,
    )
    return True


def _is_first_run(job_ref: str) -> bool:
    """The job has no watermark and was never cleared."""
    return (
        _freshness_store.get_prev_completed_run(job_ref) is None
        and _freshness_store.get_clear_count(job_ref) == 0
    )


def _has_refresh_signal(job_ref: str) -> bool:
    """A run of a job without a watermark is a refresh only after a clear: a first run is not.
    A `skip` job never gets the refresh signal."""
    return (
        resolve_refresh_propagation(_all_jobs_map[job_ref]) != "skip"
        and _freshness_store.get_prev_completed_run(job_ref) is None
        and _freshness_store.get_clear_count(job_ref) > 0
    )


def _dispatch_job(
    job_def: TJobDefinition,
    trigger: TTrigger,
    port_counter: List[int],
) -> None:
    """Start a job — routes through interval logic if applicable."""
    # for manual triggers, use default_trigger so interval jobs get their schedule trigger
    skip_if_covered = False
    try:
        parsed = parse_trigger(trigger)
        if parsed.type == "manual" and "default_trigger" in job_def:
            trigger = job_def["default_trigger"]
        # a tick, a wake-up of a timed job, or a follow-up trigger of a job with freshness checks
        skip_if_covered = parsed.type in ("schedule", "every") or (
            parsed.type == "job.success" and bool(job_def.get("freshness"))
        )
    except InvalidTrigger:
        pass

    if _is_interval_job(job_def):
        _try_start_interval_job(job_def, trigger, port_counter)
    else:
        _try_start_job(job_def, trigger, port_counter, skip_if_covered=skip_if_covered)


def _start_job(
    job_def: TJobDefinition,
    trigger: TTrigger,
    port_counter: List[int],
    interval: Optional[TTimeInterval] = None,
    refresh_signal: bool = False,
    now: Optional[datetime] = None,
    attempt: int = 0,
    explicit_start: Optional[datetime] = None,
    first_run: Optional[bool] = None,
    retry: Optional[TRetryContext] = None,
) -> None:
    """Start a job subprocess. Without `interval`, the runner computes it for a non-interval job.

    `attempt` numbers a retry and `retry` is its context. A new run cancels the pending retry of
    the job and starts the first attempt of the next run number. `first_run` of a retry comes from
    the failed run.
    """
    job_ref = job_def["job_ref"]
    if _is_job_running(job_ref):
        return
    if retry is None:
        _run_numbers[job_ref] = _run_numbers.get(job_ref, 0) + 1
        spec = (job_def.get("execute") or {}).get("retry")
        retry = {
            "attempt": 1,
            # `_schedule_retry` never retries an interval job
            "max_retries": spec["max_retries"] if spec and not _is_interval_job(job_def) else 0,
            "previous_attempts": [],
            "run_number": _run_numbers[job_ref],
        }
    if first_run is None:
        first_run = _is_first_run(job_ref) or job_ref in _refreshed_first_runs
    _refreshed_first_runs.discard(job_ref)
    if _pending_retries.pop(job_ref, None) is not None:
        _log_job(_short(job_ref), 2, "retry cancelled: a new run starts")
    if attempt:
        _retry_attempts[job_ref] = attempt
    else:
        _retry_attempts.pop(job_ref, None)

    now = now or datetime.now(timezone.utc)
    eff_interval: Optional[TTimeInterval] = interval

    if interval is None and not _is_interval_job(job_def):
        eff_interval, refresh_signal = _compute_job_interval(job_def, trigger, now)

    require = job_def.get("require", {})
    if eff_interval is not None:
        entry_point = build_runtime_entry_point(
            job_def,
            dict(_config) if _config else {},
            require.get("profile"),
            refresh_signal,
            eff_interval[0],
            eff_interval[1],
            get_pkg_install_spec(DLT_PKG_NAME),
            require.get("timezone", "UTC"),
            first_run=first_run,
            retry=retry,
        )
    else:
        # interval-store job dispatched without a computed interval
        entry_point = dict(job_def["entry_point"])  # type: ignore[assignment]
        entry_point["job_ref"] = job_def["job_ref"]
        if _config:
            entry_point["config"] = dict(_config)
        if "profile" in require:
            entry_point["profile"] = require["profile"]
        execute_spec = job_def.get("execute") or {}
        if "intercept_signals" in execute_spec:
            entry_point["intercept_signals"] = execute_spec["intercept_signals"]
        entry_point["retry"] = retry

    if entry_point["job_type"] == "interactive":
        entry_point["run_args"] = {"port": port_counter[0]}
        port_counter[0] += 1

    # select launcher
    launcher = entry_point.get("launcher")
    if launcher is None:
        launcher = LAUNCHER_JOB if entry_point.get("function") else LAUNCHER_MODULE

    run_id = str(uuid4())[:8]
    if first_run:
        _first_run_ids.add(run_id)
    _retry_contexts[run_id] = retry
    cmd = [
        "uv",
        "run",
        "python",
        "-m",
        launcher,
        "--run-id",
        run_id,
        "--trigger",
        trigger,
        "--entry-point",
        json.dumps(entry_point),
    ]

    short = _short(job_ref)
    _log_job(short, 2, f"starting (trigger: {trigger})")

    if entry_point["job_type"] == "interactive":
        port = entry_point["run_args"]["port"]
        _log_job(short, 2, f"listening on http://localhost:{port}")

    # extract grace period from job definition timeout spec
    grace_period = JobProcess.DEFAULT_GRACE_PERIOD
    timeout_spec = job_def.get("execute", {}).get("timeout")
    if isinstance(timeout_spec, dict):
        grace_period = timeout_spec.get("grace_period", grace_period)

    proc = JobProcess(job_ref, cmd, grace_period=grace_period)
    proc.start()
    _processes[job_ref] = proc

    # record run in storage
    run: TJobRun = {
        "run_id": run_id,
        "job_ref": job_ref,
        "trigger": trigger,
        "scheduled_at": now,
        "started_at": now,
        "status": "running",
        "was_first_run": _freshness_store.get_prev_completed_run(job_ref) is None,
        "clear_count": _freshness_store.get_clear_count(job_ref),
    }
    if eff_interval is not None:
        run["interval_start"] = eff_interval[0]
        run["interval_end"] = eff_interval[1]
    if explicit_start is not None:
        run["explicit_start"] = explicit_start
    _runs_store.create_run(run)
    _running_run_ids[job_ref] = run_id


def _drain_all_output() -> None:
    """Drain and print output from all running processes."""
    for proc in list(_processes.values()):
        for stream_no, line in proc.drain_output():
            short = _short(proc.job_ref)
            _log_job(short, stream_no, line)


def _collect_completions(
    scheduler: TriggerScheduler,
    failed_refs: List[str],
    port_counter: List[int],
) -> None:
    """Check completed processes, fire events, start triggered jobs."""
    for job_ref, proc in list(_processes.items()):
        if not proc.is_alive():
            exit_code = proc.poll()
            short = _short(job_ref)

            job_def = _all_jobs_map.get(job_ref)
            is_interval = job_def is not None and _is_interval_job(job_def)

            # retrieve run record (contains interval if any)
            run_id = _running_run_ids.pop(job_ref, None)
            iv: Optional[TTimeInterval] = None
            run_record: Optional[TJobRun] = None
            if run_id:
                run_record = _runs_store.get_run(run_id)
                if run_record and "interval_start" in run_record:
                    iv = TTimeInterval(run_record["interval_start"], run_record["interval_end"])

            finished_at = datetime.now(timezone.utc)
            run_status: TJobRunStatus = "completed" if exit_code == 0 else "failed"
            if run_id:
                _runs_store.update_run(run_id, run_status, finished_at=finished_at)

            if exit_code == 0:
                if is_interval and iv is not None:
                    _interval_store.mark_interval_completed(job_ref, iv)
                    _log_job(short, 2, f"interval [{iv[0]}, {iv[1]}) completed")
                else:
                    _log_job(short, 2, "completed successfully")
                if not is_interval and job_def is not None:
                    _on_run_completed(job_def, run_record, port_counter, finished_at)
                event = f"job.success:{job_ref}"
            else:
                if is_interval and iv is not None:
                    _log_job(short, 2, f"interval [{iv[0]}, {iv[1]}) failed")
                else:
                    _log_job(short, 2, f"failed (exit code {exit_code})")
                if job_def is not None and run_record is not None:
                    _schedule_retry(job_def, run_record, finished_at)
                event = f"job.fail:{job_ref}"
                failed_refs.append(job_ref)

            del _processes[job_ref]

            triggered = scheduler.fire_event(event)
            for jd, trig in triggered:
                if not _shutting_down:
                    if is_interval and iv is not None:
                        ds_short = _short(jd["job_ref"])
                        _log_job(
                            ds_short,
                            2,
                            f"triggered by {short} completing [{iv[0]}, {iv[1]})",
                        )
                    _dispatch_job(jd, trig, port_counter)

            if exit_code == 0 and is_interval and iv is not None:
                if job_def is not None and not _shutting_down:
                    cron = maybe_parse_schedule(job_def)
                    if cron:
                        _try_start_interval_job(
                            job_def,
                            TTrigger(f"schedule:{cron}"),
                            port_counter,
                        )


def _describe_trigger(trigger: TTrigger) -> str:
    """Human-readable description of a trigger."""
    try:
        parsed = parse_trigger(trigger)
    except InvalidTrigger:
        return str(trigger)
    tt = parsed.type
    expr = parsed.expr
    if tt == "http":
        return "interactive service"
    if tt == "deployment":
        return "after deployment"
    if tt == "tag":
        return f"tag:{expr}"
    if tt == "manual":
        return f"manual ({job_short_name(str(expr))})" if expr else "manual"
    if tt == "every":
        return f"every {expr}s" if isinstance(expr, float) else f"every {expr}"
    if tt == "schedule":
        return f"schedule: {expr}"
    if tt == "once":
        return f"once at {expr}"
    if tt == "job.success":
        return f"after {job_short_name(str(expr))} succeeds"
    if tt == "job.fail":
        return f"after {job_short_name(str(expr))} fails"
    if tt == "webhook":
        return f"webhook {expr}" if expr else "webhook"
    if tt == "pipeline_name":
        return f"pipeline {expr}"
    return str(trigger)


def _resolve_selectors(selectors: List[str], job_refs: List[TJobRef]) -> List[str]:
    """Resolve selectors: job refs become manual: selectors, others pass through."""
    resolved: List[str] = []
    for sel in selectors:
        if is_selector(sel):
            resolved.append(sel)
            continue
        # try resolving as job ref
        try:
            ref = resolve_job_ref(sel, job_refs)
            resolved.append(f"manual:{ref}")
        except (InvalidJobRef, KeyError):
            # might be a glob pattern for manual refs (e.g. "batch_jobs.*")
            resolved.append(f"manual:jobs.{sel}")
    return resolved


TSelectedJob = Tuple[TJobDefinition, List[TTrigger]]
"""A job paired with its matched triggers for scheduler registration."""


def select_jobs(
    all_jobs: List[TJobDefinition],
    selectors: List[str],
    collect_followup: bool = True,
) -> Tuple[List[TSelectedJob], List[TSelectedJob]]:
    """Select jobs by matching selectors against triggers.

    Selectors match triggers, not jobs. A job is included when at least one
    of its triggers matches. Only matched triggers are registered with the
    scheduler. Event-triggered downstream jobs are collected transitively.

    Args:
        all_jobs: All jobs from the manifest.
        selectors: Trigger selectors (OR-ed). Each matches triggers via fnmatch.

    Returns:
        Tuple of (selected, followup). Each entry is (job_def, matched_triggers).
        Followup jobs have their event triggers as matched triggers.
    """
    if not selectors:
        return [], []

    selected: List[TSelectedJob] = []
    for j in all_jobs:
        matched = match_triggers_with_selectors(
            j["entry_point"]["job_type"],
            j.get("triggers", []),
            selectors,
        )
        if matched:
            selected.append((j, matched))

    if not selected:
        return [], []

    if not collect_followup:
        return selected, []

    # collect event-triggered downstream jobs transitively
    active_refs: Set[str] = {j["job_ref"] for j, _ in selected}
    followup: List[TSelectedJob] = []

    changed = True
    while changed:
        changed = False
        for j in all_jobs:
            if j["job_ref"] in active_refs:
                continue
            event_triggers: List[TTrigger] = []
            for trigger in j.get("triggers", []):
                try:
                    parsed = parse_trigger(trigger)
                except InvalidTrigger:
                    continue
                if parsed.type in ("job.success", "job.fail") and str(parsed.expr) in active_refs:
                    event_triggers.append(trigger)
            if event_triggers:
                followup.append((j, event_triggers))
                active_refs.add(j["job_ref"])
                changed = True

    return selected, followup


_DEFAULT_TRIGGER_MARK = "🎯 "


def _display_manifest(
    jobs: List[TJobDefinition],
    expanded_map: Dict[str, List[TTrigger]],
) -> None:
    """Display manifest job summary to stderr.

    Uses post-expansion triggers so synthetic `tag:`, `manual:`, and
    `pipeline_name:` triggers from `expose`/`deliver` are visible. The job's
    `default_trigger` is shown first with a 🎯 marker.
    """
    for j in jobs:
        ref = j["job_ref"]
        short = _short(ref)
        expanded = expanded_map.get(ref, list(j.get("triggers", [])))
        default = j.get("default_trigger")

        # default first (marked), then everything else excluding manual:
        ordered: List[str] = []
        if default and default in expanded:
            ordered.append(f"{_DEFAULT_TRIGGER_MARK}{default}")
        for t in expanded:
            if t == default:
                continue
            if t.startswith("manual:"):
                continue
            ordered.append(t)

        if not ordered:
            ordered = ["(manual only)"]
        if _use_color:
            color = _job_color(short)
            name = f"{color}{_BOLD}{short:<{_max_name_len}}{_RESET}"
        else:
            name = f"{short:<{_max_name_len}}"
        _log(f"  {name}  {', '.join(ordered)}")


def _is_interactive_job(job_def: TJobDefinition) -> bool:
    """True if job is interactive (mcp, streamlit, marimo, etc.)."""
    return job_def["entry_point"]["job_type"] == "interactive"


def _is_idle_job(job_def: TJobDefinition, selected_refs: Set[str]) -> bool:
    """True if job won't fire: interactive or manual-only, and not selected."""
    if job_def["job_ref"] in selected_refs:
        return False
    if _is_interactive_job(job_def):
        return True
    for trigger in job_def.get("triggers", []):
        try:
            parsed = parse_trigger(trigger)
        except InvalidTrigger:
            continue
        if parsed.type != "manual":
            return False
    return True


def run(
    jobs: List[TJobDefinition],
    trigger_selectors: Optional[List[str]] = None,
    no_future: bool = False,
    once: bool = False,
    dry_run: bool = False,
    verbose: bool = False,
    config: Optional[Dict[str, Any]] = None,
    refresh: bool = False,
) -> int:
    """Simulate the runtime scheduler for a deployment manifest.

    All manifest jobs are registered. Timed triggers (schedule, every, once)
    fire automatically. Event triggers and freshness connect all jobs.
    ``--select`` fires specific jobs immediately on top of automatic scheduling.

    Args:
        jobs: Job definitions from the manifest.
        trigger_selectors: ``--select`` patterns — fire matching jobs immediately.
        no_future: Suppress timed trigger scheduling.
        once: Fire timed triggers once (don't repeat).
        dry_run: Display plan without launching jobs.
        verbose: Show full manifest JSON before running.
        config: Config key=value pairs passed to all jobs.
        refresh: When `True`, clear `prev_completed_run` for each immediate
            non-interval target and its freshness-downstream cascade before
            dispatch. The cascade stops at `block` nodes and excludes
            interval-store-eligible jobs. Targets whose pre-flight check
            fails are skipped with a warning. Targets whose own policy is
            `block` are also skipped with a warning (block wins over
            `--refresh`).

    Returns:
        Exit code (0 = all jobs succeeded, 1 = any job failed).
    """
    global _processes, _shutting_down, _interval_store, _runs_store, _freshness_store
    global _running_run_ids
    global _all_jobs_map, _config, _display_names, _max_name_len

    _processes = {}
    _shutting_down = False
    _config = dict(config) if config else {}
    _running_run_ids = {}
    _interval_store = DuckDBIntervalStore()
    _runs_store = DuckDBJobRunsStore()
    _freshness_store = DuckDBJobFreshnessStore()
    _all_jobs_map = {j["job_ref"]: j for j in jobs}
    _display_names = _build_display_names(jobs)

    # expand triggers (manual/tag from expose) without mutating job defs
    expanded_map: Dict[str, List[TTrigger]] = {}
    for j in jobs:
        expanded_map[j["job_ref"]] = expand_triggers(j)

    if verbose:
        # show post-expansion form so synthetic triggers from expose/deliver are visible
        expanded_jobs: List[Dict[str, Any]] = []
        for j in jobs:
            j_copy = dict(j)
            j_copy["triggers"] = expanded_map[j["job_ref"]]
            expanded_jobs.append(j_copy)
        _log(json.dumps(expanded_jobs, pretty=True))
        _log("")

    _max_name_len = max((len(_short(j["job_ref"])) for j in jobs), default=8)

    # always show manifest
    _log(f"manifest: {len(jobs)} job(s)")
    _display_manifest(jobs, expanded_map)
    _log("")

    # resolve --select to one trigger per matched job
    selected_refs: Set[str] = set()
    selected_immediate: List[Tuple[TJobDefinition, TTrigger]] = []
    if trigger_selectors:
        selectors = _resolve_selectors(list(trigger_selectors), [j["job_ref"] for j in jobs])
        for job_def in jobs:
            ref = job_def["job_ref"]
            matched = match_triggers_with_selectors(
                job_def["entry_point"]["job_type"],
                expanded_map[ref],
                selectors,
            )
            trigger = pick_trigger(matched, job_def.get("default_trigger"))
            if trigger is not None:
                selected_refs.add(ref)
                selected_immediate.append((job_def, trigger))

    # register ALL expanded triggers for ALL jobs
    scheduler = TriggerScheduler(
        with_future=not no_future,
        with_future_once=once,
    )
    failed_refs: List[str] = []
    port_counter = [INTERACTIVE_PORT_START]

    # register all triggers with scheduler (timed triggers scheduled, events registered)
    for job_def in jobs:
        scheduler.register_triggers(job_def, expanded_map[job_def["job_ref"]])

    # --select triggers fire immediately (interactive jobs only via --select)
    immediate: List[Tuple[TJobDefinition, TTrigger]] = []
    for jd, trigger in selected_immediate:
        if _is_interactive_job(jd) and jd["job_ref"] not in selected_refs:
            continue
        immediate.append((jd, trigger))

    # freshness listeners for ALL jobs with freshness constraints
    for job_def in jobs:
        if job_def.get("freshness"):
            scheduler.register_freshness_listeners(job_def)

    # display execution plan
    idle_count = 0
    active_count = 0
    for job_def in jobs:
        short = _short(job_def["job_ref"])
        if _is_idle_job(job_def, selected_refs):
            idle_count += 1
            _log_job(short, 2, "idle (use --select to start)")
            continue
        active_count += 1
        job_immediate = [t for jd, t in immediate if jd["job_ref"] == job_def["job_ref"]]
        if job_immediate:
            descs = ", ".join(_describe_trigger(t) for t in job_immediate)
            _log_job(short, 2, f"run now: {descs}")
        # show scheduled triggers
        for trigger in job_def.get("triggers", []):
            try:
                parsed = parse_trigger(trigger)
            except InvalidTrigger:
                continue
            tt = parsed.type
            if tt == "schedule" and not no_future:
                _log_job(short, 2, f"scheduled: {parsed.expr}")
            elif tt == "once" and not no_future:
                _log_job(short, 2, f"scheduled once: {parsed.expr}")
        # show event-triggered jobs as waiting
        event_descs: List[str] = []
        for trigger in job_def.get("triggers", []):
            try:
                parsed = parse_trigger(trigger)
            except InvalidTrigger:
                continue
            if parsed.type in ("job.success", "job.fail"):
                event_descs.append(_describe_trigger(trigger))
        if event_descs and not job_immediate:
            _log_job(short, 2, f"waiting: {', '.join(event_descs)}")
    _log("")

    if not immediate and scheduler.is_empty() and not scheduler.has_only_event_triggers():
        _log("nothing to run")
        _close_stores()
        return 0

    if dry_run:
        _log("dry run — no jobs launched")
        _close_stores()
        return 0

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    if refresh and immediate:
        immediate = _eager_refresh_cascade(immediate, warn=lambda m: _log(f"warning: {m}"))

    # start immediate jobs with random stagger
    for job_def, trigger in immediate:
        stagger = random.uniform(0, min(2.0, 0.5 * len(immediate)))
        time.sleep(stagger)
        if not _shutting_down:
            _dispatch_job(job_def, trigger, port_counter)

    # event loop
    while not _shutting_down:
        _drain_all_output()
        _collect_completions(scheduler, failed_refs, port_counter)
        _start_due_retries(port_counter)

        # check timed triggers
        due = scheduler.pop_due_jobs()
        for job_def, trigger in due:
            if not _shutting_down:
                _dispatch_job(job_def, trigger, port_counter)

        # display scheduler warnings (e.g. one-shot exhaustion)
        for warning in scheduler.pop_warnings():
            _log(f"warning: {warning}")

        # exit condition: no running processes and no timed items
        if not _processes and not _pending_retries and scheduler.is_empty():
            if scheduler.has_only_event_triggers():
                for pending_ref in scheduler.pending_event_jobs():
                    short = _short(pending_ref)
                    _log_job(short, 2, "will not execute — upstream job not running")
            break

        next_time = scheduler.get_next_fire_time()
        sleep_time = min(next_time, 0.5) if next_time is not None else 0.5
        time.sleep(sleep_time)

    _drain_all_output()

    _close_stores()

    if failed_refs:
        _log(f"{len(failed_refs)} job(s) failed: {', '.join(failed_refs)}")
        return 1
    return 0


def run_from_module(
    module_name: str,
    trigger_selectors: Optional[List[str]] = None,
    use_all: bool = True,
    no_future: bool = False,
    once: bool = False,
    dry_run: bool = False,
    verbose: bool = False,
    config: Optional[Dict[str, Any]] = None,
    refresh: bool = False,
    warn: Callable[[str], None] = lambda msg: print(  # noqa: T201,T202
        f"warning: {msg}", file=sys.stderr
    ),
) -> int:
    """Import a deployment module, generate manifest, and run matched jobs.

    Args:
        module_name: File path or module name for job discovery.
        trigger_selectors: ``--select`` patterns — fire matching jobs immediately.
        use_all: Use ``__all__`` for discovery.
        no_future: Suppress timed trigger scheduling.
        once: Fire timed triggers once (don't repeat).
        dry_run: Display plan without launching jobs.
        verbose: Show full manifest JSON before running.
        config: Config key=value pairs passed to all jobs.
        refresh: When `True`, clear `prev_completed_run` for each immediate
            non-interval target and its transitive freshness-downstream before
            dispatch (see `run`).
        warn: Output function for warnings.

    Returns:
        Exit code (0 = success, 1 = failure).
    """
    manifest, warnings = manifest_from_module(module_name, None, use_all=use_all)
    for w in warnings:
        warn(w)

    jobs = manifest.get("jobs", [])
    if not jobs:
        _log("no jobs found in manifest")
        return 0

    return run(
        jobs=jobs,
        trigger_selectors=trigger_selectors,
        no_future=no_future,
        once=once,
        dry_run=dry_run,
        verbose=verbose,
        config=config,
        refresh=refresh,
    )
