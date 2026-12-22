"""Interval computation and run-based upstream freshness checks."""

from datetime import datetime, timedelta, timezone  # noqa: I251
from typing import Dict, List, Literal, Mapping, NamedTuple, Optional, Tuple, get_args
from zoneinfo import ZoneInfo

from croniter import croniter

from dlt.common.interval import lag_cron
from dlt.common.time import ensure_datetime_in_tz
from dlt.common.typing import TAnyDateTime, TTimeInterval

from dlt._workspace.deployment._trigger_helpers import (
    maybe_parse_schedule,
    parse_trigger,
)
from dlt._workspace.deployment.freshness import parse_freshness_constraint
from dlt._workspace.deployment.exceptions import InvalidTrigger
from dlt._workspace.deployment.typing import (
    TFreshnessConstraint,
    TFreshnessOptions,
    TIntervalSpec,
    TJobDefinition,
    TTerminalRunStatus,
    TTrigger,
    resolve_freshness_options,
    resolve_refresh_propagation,
)


# disable interval based freshness checks
INTERVAL_FRESHNESS_ENABLED: bool = False


class TRunIntervalResolution(NamedTuple):
    """The interval of the run that a job starts, or the reasons why no run starts."""

    interval: Optional[TTimeInterval]
    """Half-open `[start, end)` in UTC, `None` when no run starts."""
    skip: Optional[Literal["covered", "not_ready"]]
    """`covered`: nothing is left to process, `not_ready`: the upstreams did not load the data."""
    reasons: List[str]
    """Why no run starts, or which upstreams limit the interval."""


def next_scheduled_run(
    trigger: TTrigger,
    now_reference: datetime,
    tz: str = "UTC",
    prev_scheduled_run: Optional[datetime] = None,
) -> datetime:
    """Compute the next scheduled run for a timed trigger.

    Returns the UTC datetime when the job should next run.

    Args:
        trigger: A ``schedule:``, ``every:``, or ``once:`` trigger.
        now_reference: UTC reference time.
        tz: IANA timezone for cron evaluation.
        prev_scheduled_run: When the previous run was scheduled (for ``every:``).

    Raises:
        InvalidTrigger: If trigger is not a timed type.
    """
    parsed = parse_trigger(trigger)
    tt = parsed.type
    now_ref = ensure_datetime_in_tz(now_reference, timezone.utc)

    if tt == "schedule":
        cron_expr = str(parsed.expr)
        target_tz = ZoneInfo(tz)
        # iterate cron in naive local time then attach target_tz — stdlib croniter
        # with aware ZoneInfo datetimes mishandles DST fall-back (naive math would
        # yield wall-clock 09:00 instead of 08:00). Naive iteration sidesteps that.
        now_local_naive = now_ref.astimezone(target_tz).replace(tzinfo=None)
        c = croniter(cron_expr, now_local_naive)
        next_naive: datetime = c.get_next(datetime)
        next_dt = next_naive.replace(tzinfo=target_tz)
        return next_dt.astimezone(timezone.utc)

    if tt == "every":
        period = float(parsed.expr)  # type: ignore[arg-type]
        if prev_scheduled_run is not None:
            prev_p = ensure_datetime_in_tz(prev_scheduled_run, timezone.utc)
            next_dt = prev_p + timedelta(seconds=period)
            if next_dt < now_ref:
                next_dt = now_ref + timedelta(seconds=period)
        else:
            # nothing scheduled before: wait one period (like Modal)
            next_dt = now_ref + timedelta(seconds=period)
        return next_dt

    if tt == "once":
        once_dt = ensure_datetime_in_tz(parsed.expr, timezone.utc)  # type: ignore[arg-type]
        return max(once_dt, now_ref)

    raise InvalidTrigger(str(trigger), f"not a timed trigger (type={tt!r})")


def compute_run_interval(
    trigger: TTrigger,
    now: datetime,
    prev_interval_end: Optional[datetime],
    tz: str = "UTC",
) -> TTimeInterval:
    """Half-open `[start, end)` interval for a non-interval job run.

    `schedule:` and `every:` triggers carry continuity: `prev_interval_end`
    extends `start` backward to fill gaps (missed ticks, refresh cascade).
    All other trigger types return a point-in-time interval regardless of
    `prev_interval_end` — they model one-shot / event dispatches whose
    work-window has no meaningful "since last run" semantic.

    - `schedule:<cron>` → most recently ELAPSED cron interval:
      `[cron_prev(cron_floor(now)), cron_floor(now))`. `prev_interval_end`
      (if set) overrides `start`. In steady state those match.
    - `every:<period>` → `[prev_interval_end, now)` if set, else `[now - period, now)`.
    - `once:<datetime>` → always `[once, once)`.
    - `manual:` / `http:` / `webhook:` / `tag:` / `deployment:` /
      `job.success:` / `job.fail:` / `pipeline_name:` → always `[now, now)`.

    Args:
        trigger: Any normalized trigger string.
        now: Reference upper bound (typically the dispatch / `started_at` time).
        prev_interval_end: Last successful work-window end, or `None`.
            Only applies to `schedule:` and `every:` triggers.
        tz: IANA timezone for cron evaluation. Used only for `schedule:`.

    Returns:
        TTimeInterval: Half-open `[start, end)` tuple, both UTC stdlib `datetime`.

    Raises:
        InvalidTrigger: If `trigger` cannot be parsed.
    """
    now_p = ensure_datetime_in_tz(now, timezone.utc)
    parsed = parse_trigger(trigger)
    tt = parsed.type

    if tt == "schedule":
        cron_expr = str(parsed.expr)
        now_local = now_p.astimezone(ZoneInfo(tz))
        end_utc = lag_cron(cron_expr, now_local, 0).astimezone(timezone.utc)
        # prev_interval_end overrides cron-derived start for gap-filling
        start_utc = (
            ensure_datetime_in_tz(prev_interval_end, timezone.utc)
            if prev_interval_end is not None
            else lag_cron(cron_expr, now_local, 1).astimezone(timezone.utc)
        )
        return TTimeInterval(start_utc, end_utc)

    if tt == "every":
        period = float(parsed.expr)  # type: ignore[arg-type]
        # continuity: prev_interval_end extends start backward; else [now-period, now)
        if prev_interval_end is not None:
            return TTimeInterval(ensure_datetime_in_tz(prev_interval_end, timezone.utc), now_p)
        return TTimeInterval(now_p - timedelta(seconds=period), now_p)

    if tt == "once":
        # point-in-time: prev_interval_end ignored by design
        once_dt = ensure_datetime_in_tz(parsed.expr, timezone.utc)  # type: ignore[arg-type]
        return TTimeInterval(once_dt, once_dt)

    # all remaining trigger types: point-in-time at now (prev_interval_end ignored)
    return TTimeInterval(now_p, now_p)


def resolve_interval_spec(spec: TIntervalSpec, cron_expr: str, tz: str = "UTC") -> TTimeInterval:
    """Resolve a TIntervalSpec into a concrete TTimeInterval in UTC.

    `start` is required and snapped backward to the latest cron tick <= start.
    `end` defaults to now, also snapped backward. Cron ticks are evaluated in
    `tz` so DST-sensitive expressions work correctly; the returned datetimes
    are always UTC.
    """
    target_tz = ZoneInfo(tz)
    raw_start = ensure_datetime_in_tz(spec["start"], target_tz)
    start = cron_floor(cron_expr, raw_start)

    end_str = spec.get("end")
    raw_end = ensure_datetime_in_tz(end_str, target_tz) if end_str else datetime.now(target_tz)
    end = cron_floor(cron_expr, raw_end)

    return TTimeInterval(start.astimezone(timezone.utc), end.astimezone(timezone.utc))


def cron_floor(cron_expr: str, dt: datetime) -> datetime:
    """Latest cron tick <= dt, preserving dt's timezone."""
    return lag_cron(cron_expr, dt, 0)


def _check_schedule_run_freshness(
    upstream_ref: str,
    cron_expr: str,
    input_end: datetime,
    prev_interval_end: datetime,
    tz: str = "UTC",
    max_stale_intervals: int = 0,
    declared_end: Optional[datetime] = None,
) -> Tuple[bool, str]:
    """Checks that `upstream_ref` processed its last tick at or before `input_end` and
    `declared_end`, less `max_stale_intervals` ticks."""
    prev = ensure_datetime_in_tz(prev_interval_end, timezone.utc)
    if declared_end is not None:
        input_end = min(input_end, declared_end)
    # stop at the first tick `prev` covers, an upstream that is up to date costs one step
    expected = lag_cron(
        cron_expr, input_end.astimezone(ZoneInfo(tz)), max_stale_intervals, until=prev
    ).astimezone(timezone.utc)
    if prev < expected:
        return False, f"upstream {upstream_ref} missing run for {expected}"
    return True, ""


def _check_every_freshness(
    upstream_ref: str,
    period_seconds: float,
    input_end: datetime,
    prev_interval_end: datetime,
    max_stale_intervals: int = 0,
    declared_end: Optional[datetime] = None,
) -> Tuple[bool, str]:
    """Checks that the watermark of `upstream_ref` is less than `max_stale_intervals + 1`
    periods before `input_end`, or at most `max_stale_intervals` periods before `declared_end`."""
    prev = ensure_datetime_in_tz(prev_interval_end, timezone.utc)
    period = timedelta(seconds=period_seconds)
    if declared_end is not None:
        expected_end = declared_end - period * max_stale_intervals
        if prev >= expected_end:
            return True, ""
        if input_end - period >= declared_end:
            return False, f"upstream {upstream_ref} missing run for {expected_end}"
    expected = input_end - period * (max_stale_intervals + 1)
    # `interval_end` is exclusive: a watermark a whole period back leaves that period unprocessed
    if prev <= expected:
        return (
            False,
            (
                f"upstream {upstream_ref} has a missing run: it processed data up to {prev},"
                f" expected after {expected}"
            ),
        )
    return True, ""


def _resolve_upstream(
    constraint: TFreshnessConstraint,
    all_jobs: Dict[str, TJobDefinition],
) -> Tuple[str, str, TJobDefinition, Optional[str]]:
    """Parse constraint and resolve upstream job.

    Returns (freshness_type, upstream_ref, upstream_job, trigger_type).
    trigger_type is None when default_trigger is absent.
    """
    parsed_constraint = parse_freshness_constraint(constraint)
    upstream_ref = parsed_constraint.expr
    freshness_type = parsed_constraint.type
    upstream_job = all_jobs[upstream_ref]

    default_trigger = upstream_job.get("default_trigger")
    trigger_type = None
    if default_trigger:
        parsed = parse_trigger(default_trigger)
        trigger_type = parsed.type

    return freshness_type, upstream_ref, upstream_job, trigger_type


def check_all_upstream_run_fresh(
    freshness_constraints: List[TFreshnessConstraint],
    all_jobs: Dict[str, TJobDefinition],
    prev_interval_ends: Dict[str, Optional[datetime]],
    now_utc: Optional[datetime] = None,
    freshness_options: Optional[Mapping[str, TFreshnessOptions]] = None,
    latest_run_statuses: Optional[Mapping[str, Optional[str]]] = None,
) -> Tuple[bool, List[str]]:
    """Checks the run-based freshness constraints of a job against the watermarks of its upstreams.

    An upstream is fresh when its watermark covers the interval that it is expected to have
    processed (see `get_expected_interval_end`):
    - `schedule:` upstream: the watermark is at or after the expected interval end
    - `every:` upstream: the watermark is after the expected interval end, or at the declared
      `interval.end`
    - event or manual upstream: any watermark

    Args:
        freshness_constraints (List[TFreshnessConstraint]): Constraints of the job.
        all_jobs (Dict[str, TJobDefinition]): Definitions of the jobs, the ancestors of the
            upstreams included. A missing ancestor does not hold the job back.
        prev_interval_ends (Dict[str, Optional[datetime]]): `prev_completed_run` of each upstream,
            `None` when it never completed or was cleared.
        now_utc (Optional[datetime]): Time of the check, defaults to now.
        freshness_options (Optional[Mapping[str, TFreshnessOptions]]): The job's
            `freshness_options` of each upstream.
        latest_run_statuses (Optional[Mapping[str, Optional[str]]]): Status of the latest run of
            each upstream.

    Returns:
        Tuple[bool, List[str]]: Whether all upstreams are fresh, and a reason for each stale one.
    """
    if now_utc is None:
        now_utc = datetime.now(timezone.utc)
    statuses = latest_run_statuses or {}
    reasons: List[str] = []
    input_ends: Dict[str, datetime] = {}

    for constraint in freshness_constraints:
        freshness_type, upstream_ref, upstream_job, trigger_type = _resolve_upstream(
            constraint, all_jobs
        )

        if upstream_job["entry_point"]["job_type"] == "interactive":
            reasons.append(f"upstream {upstream_ref} is an interactive job (cannot be fresh)")
            continue

        if freshness_type == "job.is_matching_interval_fresh":
            reasons.append(
                f"upstream {upstream_ref} —"
                " job.is_matching_interval_fresh requires interval-based downstream"
            )
            continue

        options = resolve_freshness_options((freshness_options or {}).get(upstream_ref))
        max_stale_intervals = options["max_stale_intervals"]
        status = statuses.get(upstream_ref)
        is_running = status is not None and status not in get_args(TTerminalRunStatus)
        if is_running and options["stale_when_running"]:
            reasons.append(f"upstream {upstream_ref} has a run in progress")
            continue

        prev_interval_end = prev_interval_ends.get(upstream_ref)
        if prev_interval_end is None:
            reasons.append(
                f"upstream {upstream_ref} didn't process any intervals yet (refresh pending)"
            )
            continue

        # a cancelled run may have stopped at its time limit with part of the data loaded
        if status in ("failed", "cancelled") and options["stale_on_failed"]:
            outcome = "failed" if status == "failed" else "was cancelled"
            reasons.append(f"upstream {upstream_ref} latest run {outcome}")
            continue

        if trigger_type not in ("schedule", "every"):
            # event / manual — any completed `interval_end` is sufficient
            continue
        # an upstream fed by upstreams with later ticks is expected to be behind its schedule
        input_end = _get_expected_input_end(upstream_ref, all_jobs, now_utc, input_ends)
        declared_end = resolve_declared_interval(upstream_job)[1]
        if trigger_type == "schedule":
            us_cron = maybe_parse_schedule(upstream_job)
            us_tz = upstream_job.get("require", {}).get("timezone", "UTC")
            fresh, reason = _check_schedule_run_freshness(
                upstream_ref,
                us_cron,
                input_end,
                prev_interval_end,
                tz=us_tz,
                max_stale_intervals=max_stale_intervals,
                declared_end=declared_end,
            )
        else:
            parsed = parse_trigger(upstream_job["default_trigger"])
            period = float(parsed.expr)  # type: ignore[arg-type]
            fresh, reason = _check_every_freshness(
                upstream_ref,
                period,
                input_end,
                prev_interval_end,
                max_stale_intervals=max_stale_intervals,
                declared_end=declared_end,
            )

        if not fresh:
            reasons.append(reason)

    return len(reasons) == 0, reasons


def get_expected_interval_end(
    job_ref: str, all_jobs: Dict[str, TJobDefinition], now_utc: datetime
) -> Optional[datetime]:
    """End of the last interval that `job_ref` is expected to have processed at `now_utc` when all
    jobs run on time. `None` for a job without a `schedule:` or `every:` trigger."""
    job_def = all_jobs[job_ref]
    if not _has_interval_trigger(job_def):
        return None
    return _get_interval_end_at(job_def, _get_expected_input_end(job_ref, all_jobs, now_utc, {}))


def _get_expected_input_end(
    job_ref: str,
    all_jobs: Dict[str, TJobDefinition],
    now_utc: datetime,
    input_ends: Dict[str, datetime],
) -> datetime:
    """End of the input data of `job_ref` when all jobs run on time, before its own declared
    `interval.end` applies."""
    if job_ref in input_ends:
        return input_ends[job_ref]
    input_end = ensure_datetime_in_tz(now_utc, timezone.utc)
    # cache before the recursion so that an unsupported freshness cycle does not recurse forever
    input_ends[job_ref] = input_end
    job_def = all_jobs[job_ref]
    options = job_def.get("freshness_options") or {}
    # each upstream that limits the interval in `compute_ready_interval` ends the input earlier
    for constraint in job_def.get("freshness", []):
        parsed = parse_freshness_constraint(constraint)
        upstream_def = all_jobs.get(parsed.expr)
        if (
            parsed.type != "job.is_fresh"
            or upstream_def is None
            or not _has_interval_trigger(upstream_def)
            or not resolve_freshness_options(options.get(parsed.expr))["incremental"]
        ):
            continue
        upstream_expected_end = _get_interval_end_at(
            upstream_def, _get_expected_input_end(parsed.expr, all_jobs, now_utc, input_ends)
        )
        upstream_declared_end = resolve_declared_interval(upstream_def)[1]
        # an upstream expected to have processed its declared `interval.end` does not limit
        if upstream_declared_end is not None and upstream_expected_end >= upstream_declared_end:
            continue
        input_end = min(input_end, upstream_expected_end)
    input_ends[job_ref] = input_end
    return input_end


def _has_interval_trigger(job_def: TJobDefinition) -> bool:
    trigger = job_def.get("default_trigger")
    return (
        trigger is not None
        and job_def["entry_point"]["job_type"] != "interactive"
        and parse_trigger(trigger).type in ("schedule", "every")
    )


def _get_interval_end_at(job_def: TJobDefinition, at: datetime) -> datetime:
    """End of the last interval of `job_def` that `at` closes, never after its declared
    `interval.end`."""
    parsed = parse_trigger(job_def["default_trigger"])
    if parsed.type == "schedule":
        tz = job_def.get("require", {}).get("timezone", "UTC")
        end = cron_floor(str(parsed.expr), at.astimezone(ZoneInfo(tz))).astimezone(timezone.utc)
    else:
        end = at - timedelta(seconds=float(parsed.expr))  # type: ignore[arg-type]
    declared_end = resolve_declared_interval(job_def)[1]
    return end if declared_end is None else min(end, declared_end)


def compute_ready_interval(
    interval: TTimeInterval,
    interval_trigger: TTrigger,
    freshness_constraints: List[TFreshnessConstraint],
    all_jobs: Dict[str, TJobDefinition],
    upstream_watermarks: Dict[str, Optional[datetime]],
    freshness_options: Optional[Mapping[str, TFreshnessOptions]] = None,
    tz: str = "UTC",
) -> Tuple[TTimeInterval, List[str]]:
    """Limits `interval` to the data that the incremental upstreams of a job processed.

    Args:
        interval (TTimeInterval): Interval of the job from `compute_run_interval`.
        interval_trigger (TTrigger): Trigger of the job. Only a `schedule:` or `every:` job gets
            a limited interval.
        freshness_constraints (List[TFreshnessConstraint]): Constraints of the job.
        all_jobs (Dict[str, TJobDefinition]): Definitions of the jobs, the upstreams included.
        upstream_watermarks (Dict[str, Optional[datetime]]): `prev_completed_run` of each
            upstream.
        freshness_options (Optional[Mapping[str, TFreshnessOptions]]): The job's
            `freshness_options` of each upstream.
        tz (str): Timezone of the job's cron ticks.

    Returns:
        Tuple[TTimeInterval, List[str]]: The interval, empty when no tick or period of the job has
            data yet, and a reason for each upstream that limits it.
    """
    parsed = parse_trigger(interval_trigger)
    if parsed.type not in ("schedule", "every"):
        return interval, []
    start, end = interval
    # a watermark off the cron grid gives a reversed interval, which the caller skips as covered
    if start >= end:
        return interval, []
    ready_end: Optional[datetime] = None
    reasons: List[str] = []

    for constraint in freshness_constraints:
        freshness_type, upstream_ref, upstream_job, trigger_type = _resolve_upstream(
            constraint, all_jobs
        )
        prev_interval_end = upstream_watermarks.get(upstream_ref)
        options = resolve_freshness_options((freshness_options or {}).get(upstream_ref))
        if (
            freshness_type != "job.is_fresh"
            or trigger_type not in ("schedule", "every")
            or upstream_job["entry_point"]["job_type"] == "interactive"
            # a missing watermark makes the job wait, see `check_all_upstream_run_fresh`
            or prev_interval_end is None
            # the job reads this upstream in full and catches up with its next load
            or not options["incremental"]
        ):
            continue
        prev = ensure_datetime_in_tz(prev_interval_end, timezone.utc)
        declared_end = resolve_declared_interval(upstream_job)[1]
        # an upstream that processed its declared `interval.end` has no more data to wait for
        if prev >= end or (declared_end is not None and prev >= declared_end):
            continue
        reasons.append(f"upstream {upstream_ref} processed data up to {prev}")
        ready_end = prev if ready_end is None else min(ready_end, prev)

    if ready_end is None:
        return interval, reasons
    # the job processes whole ticks or periods only
    if parsed.type == "schedule":
        cut = lag_cron(str(parsed.expr), ready_end.astimezone(ZoneInfo(tz)), 0)
        cut = cut.astimezone(timezone.utc)
    else:
        # timedelta division is exact, float division can drop a period of a fractional `every`
        period = timedelta(seconds=float(parsed.expr))  # type: ignore[arg-type]
        cut = start + max(0, (ready_end - start) // period) * period
    return TTimeInterval(start, max(start, cut)), reasons


def resolve_declared_interval(
    job_def: TJobDefinition,
) -> Tuple[Optional[datetime], Optional[datetime]]:
    """Start and end of the interval that `job_def` declares, in UTC, `None` when not declared.

    `snap_interval_bound` snaps both bounds.
    """
    declared = job_def.get("interval")
    if not declared:
        return None, None
    end = declared.get("end")
    return (
        snap_interval_bound(declared["start"], job_def),
        snap_interval_bound(end, job_def) if end else None,
    )


def snap_interval_bound(value: TAnyDateTime, job_def: TJobDefinition) -> datetime:
    """`value` in UTC. A `schedule:` job snaps it back to its latest cron tick at or before it.

    A `schedule:` job reads a naive value in its `require.timezone`, other jobs read it as UTC.
    """
    cron = maybe_parse_schedule(job_def)
    if not cron:
        return ensure_datetime_in_tz(value, timezone.utc)
    tz = ZoneInfo(job_def.get("require", {}).get("timezone", "UTC"))
    return cron_floor(cron, ensure_datetime_in_tz(value, tz)).astimezone(timezone.utc)


def resolve_job_run_interval(
    job_def: TJobDefinition,
    all_jobs: Dict[str, TJobDefinition],
    now_utc: datetime,
    watermark: Optional[datetime],
    upstream_watermarks: Mapping[str, Optional[datetime]],
    upstream_data_starts: Mapping[str, Optional[datetime]],
    explicit_start: Optional[TAnyDateTime] = None,
    skip_if_covered: bool = False,
) -> TRunIntervalResolution:
    """Resolves the interval of the run that `job_def` starts at `now_utc`.

    Args:
        job_def (TJobDefinition): The job that starts.
        all_jobs (Dict[str, TJobDefinition]): Definitions of the jobs, its upstreams included.
        now_utc (datetime): Time of the start.
        watermark (Optional[datetime]): `prev_completed_run` of the job.
        upstream_watermarks (Mapping[str, Optional[datetime]]): Stored `prev_completed_run` of
            each direct upstream, also while its latest run is running or failed.
        upstream_data_starts (Mapping[str, Optional[datetime]]): Where the data of each direct
            upstream starts: the `interval_start` of the run that set its watermark.
        explicit_start (Optional[TAnyDateTime]): `--start` of a refresh, used by a job without a
            watermark and ignored by a `block` job.
        skip_if_covered (bool): Whether a scheduler tick, or a start after an upstream run
            completes, skips when the last run of the job covers the period.

    Returns:
        TRunIntervalResolution: The interval of the run, or `None` with the skip and its reasons.
    """
    now_utc = ensure_datetime_in_tz(now_utc, timezone.utc)
    trigger = job_def.get("default_trigger")
    if not trigger:
        return TRunIntervalResolution(TTimeInterval(now_utc, now_utc), None, [])
    tz = job_def.get("require", {}).get("timezone", "UTC")
    if not _has_interval_trigger(job_def):
        return TRunIntervalResolution(compute_run_interval(trigger, now_utc, None, tz), None, [])

    # the last elapsed tick, or the period that ends at `now_utc` for `every:`
    natural_start, natural_end = compute_run_interval(trigger, now_utc, None, tz=tz)
    if watermark is not None:
        watermark = ensure_datetime_in_tz(watermark, timezone.utc)
        if skip_if_covered and _is_period_covered(trigger, now_utc, natural_end, watermark):
            return TRunIntervalResolution(
                None,
                "covered",
                [f"the job processed data up to {watermark}, which covers the period"],
            )

    upstream_refs = _get_incremental_upstream_refs(job_def, all_jobs)
    data_starts = {
        ref: ensure_datetime_in_tz(upstream_data_starts[ref], timezone.utc)
        for ref in upstream_refs
        if upstream_data_starts.get(ref) is not None
    }
    declared_start, declared_end = resolve_declared_interval(job_def)
    # a run without a watermark starts at the explicit, declared or upstream data start, in this order
    if watermark is not None:
        start = watermark
    elif len(data_starts) < len(upstream_refs):
        return TRunIntervalResolution(
            None,
            "not_ready",
            [f"upstream {ref} has no data yet" for ref in upstream_refs if ref not in data_starts],
        )
    elif explicit_start is not None and resolve_refresh_propagation(job_def) != "block":
        start = snap_interval_bound(explicit_start, job_def)
    elif declared_start is not None:
        start = declared_start
    elif data_starts:
        start = snap_interval_bound(min(data_starts.values()), job_def)
    else:
        start = natural_start

    end = natural_end if declared_end is None else min(natural_end, declared_end)
    if end <= start:
        return TRunIntervalResolution(
            None, "covered", [f"the job has no complete interval after {start}"]
        )
    # a refresh that skips the freshness check also waits for the upstream watermarks
    missing = [ref for ref in upstream_refs if upstream_watermarks.get(ref) is None]
    if missing:
        return TRunIntervalResolution(
            None, "not_ready", [f"upstream {ref} has no watermark" for ref in missing]
        )
    (_, ready_end), reasons = compute_ready_interval(
        TTimeInterval(start, end),
        trigger,
        job_def.get("freshness", []),
        all_jobs,
        dict(upstream_watermarks),
        freshness_options=job_def.get("freshness_options"),
        tz=tz,
    )
    # an upstream rebuilt from a later start no longer has the data before that start
    guard_reasons: List[str] = []
    for ref, data_start in data_starts.items():
        if watermark is not None and start < data_start:
            guard_reasons.append(
                f"upstream {ref} data now starts at {data_start}, after the watermark {start}"
                " of the job"
            )
        # a job that ends before the upstream data starts never gets data from it
        elif ready_end < data_start and (declared_end is None or data_start < declared_end):
            guard_reasons.append(
                f"upstream {ref} data starts at {data_start}, after the interval end {ready_end}"
            )
    if guard_reasons:
        return TRunIntervalResolution(None, "not_ready", guard_reasons)
    if ready_end <= start:
        return TRunIntervalResolution(None, "not_ready", reasons)
    return TRunIntervalResolution(TTimeInterval(start, ready_end), None, reasons)


def get_retry_abort_reason(
    job_def: TJobDefinition,
    all_jobs: Dict[str, TJobDefinition],
    interval: TTimeInterval,
    run_watermark: Optional[datetime],
    watermark: Optional[datetime],
    upstream_watermarks: Mapping[str, Optional[datetime]],
    upstream_data_starts: Mapping[str, Optional[datetime]],
    explicit_start: Optional[TAnyDateTime] = None,
) -> Optional[str]:
    """Returns why the retry of a failed run of `job_def` is aborted, `None` to retry it.

    A retry keeps the interval of the failed run, so it is aborted when that interval changed:
    - the watermark of the job moved
    - an incremental upstream has no watermark or did not process the interval
    - the interval no longer fits where the data of an incremental upstream starts

    Args:
        job_def (TJobDefinition): The job of the failed run.
        all_jobs (Dict[str, TJobDefinition]): Definitions of the jobs, its upstreams included.
        interval (TTimeInterval): The interval of the failed run.
        run_watermark (Optional[datetime]): `prev_completed_run` of the job when the failed run was
            created, `None` when the run started without a watermark.
        watermark (Optional[datetime]): `prev_completed_run` of the job.
        upstream_watermarks (Mapping[str, Optional[datetime]]): Stored `prev_completed_run` of
            each direct upstream.
        upstream_data_starts (Mapping[str, Optional[datetime]]): Where the data of each direct
            upstream starts.
        explicit_start (Optional[TAnyDateTime]): The explicit start of the failed run.

    Returns:
        Optional[str]: The reason to abort the retry, `None` to retry.
    """
    # a job without intervals has nothing that can change
    if not _has_interval_trigger(job_def):
        return None
    start, end = (ensure_datetime_in_tz(bound, timezone.utc) for bound in interval)
    if run_watermark is not None:
        run_watermark = ensure_datetime_in_tz(run_watermark, timezone.utc)
    if watermark is not None:
        watermark = ensure_datetime_in_tz(watermark, timezone.utc)
    if watermark != run_watermark:
        if run_watermark is None:
            return f"the job got the watermark {watermark}"
        if watermark is None:
            return "the job has no watermark"
        return f"the watermark moved to {watermark}"
    declared_start, declared_end = resolve_declared_interval(job_def)
    # a declared or an explicit start does not move with the data of the upstreams
    pinned = declared_start is not None or (
        explicit_start is not None and resolve_refresh_propagation(job_def) != "block"
    )
    for ref in _get_incremental_upstream_refs(job_def, all_jobs):
        upstream_watermark = upstream_watermarks.get(ref)
        if upstream_watermark is None:
            return f"upstream {ref} has no watermark"
        data_start = upstream_data_starts.get(ref)
        if data_start is None:
            return f"upstream {ref} has no data start"
        data_start = ensure_datetime_in_tz(data_start, timezone.utc)
        # a run without a watermark that started at the upstream data start now starts earlier
        if run_watermark is None and not pinned and data_start < start:
            return f"upstream {ref} data now starts at {data_start}, before the interval"
        if run_watermark is not None and start < data_start:
            return f"upstream {ref} data now starts at {data_start}, after the watermark of the job"
        if end < data_start and (declared_end is None or data_start < declared_end):
            return f"upstream {ref} data starts at {data_start}, after the interval"
        upstream_watermark = ensure_datetime_in_tz(upstream_watermark, timezone.utc)
        upstream_end = resolve_declared_interval(all_jobs[ref])[1]
        if upstream_watermark < end and (upstream_end is None or upstream_watermark < upstream_end):
            return f"upstream {ref} processed data up to {upstream_watermark}"
    return None


def _get_incremental_upstream_refs(
    job_def: TJobDefinition, all_jobs: Dict[str, TJobDefinition]
) -> List[str]:
    """Refs of the upstreams that limit the interval of `job_def` in `compute_ready_interval`."""
    options = job_def.get("freshness_options") or {}
    refs: List[str] = []
    for constraint in job_def.get("freshness", []):
        parsed = parse_freshness_constraint(constraint)
        upstream_def = all_jobs.get(parsed.expr)
        if (
            parsed.type == "job.is_fresh"
            and upstream_def is not None
            and _has_interval_trigger(upstream_def)
            and resolve_freshness_options(options.get(parsed.expr))["incremental"]
            and parsed.expr not in refs
        ):
            refs.append(parsed.expr)
    return refs


def _is_period_covered(
    trigger: TTrigger, now_utc: datetime, natural_end: datetime, watermark: datetime
) -> bool:
    """Whether the watermark of the job covers the period of `trigger` at `now_utc`."""
    parsed = parse_trigger(trigger)
    if parsed.type == "schedule":
        return natural_end <= watermark
    return now_utc - watermark < timedelta(seconds=float(parsed.expr))  # type: ignore[arg-type]
