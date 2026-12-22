"""Tests for run-based upstream freshness checks and for the intervals that upstream jobs limit:
`compute_ready_interval`, `resolve_job_run_interval` and `get_retry_abort_reason`."""

from datetime import datetime, timedelta, timezone  # noqa: I251
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pytest

from dlt.common.interval import lag_cron
from dlt.common.typing import TTimeInterval

from dlt._workspace.deployment._trigger_helpers import maybe_parse_schedule
from dlt._workspace.deployment.interval import (
    check_all_upstream_run_fresh,
    compute_ready_interval,
    compute_run_interval,
    get_expected_interval_end,
    get_retry_abort_reason,
    resolve_job_run_interval,
)
from dlt._workspace.deployment.typing import (
    TFreshnessConstraint,
    TFreshnessOptions,
    TIntervalSpec,
    TJobDefinition,
    TJobType,
    TTrigger,
)

from tests.workspace.manifest_utils import make_job


def _job(
    ref: str,
    triggers: Optional[List[str]] = None,
    interval: Optional[TIntervalSpec] = None,
    default_trigger: Optional[str] = None,
    job_type: TJobType = "batch",
    freshness: Optional[List[str]] = None,
    **fields: Any,
) -> TJobDefinition:
    optional = {
        "interval": interval,
        "default_trigger": default_trigger,
        "freshness": freshness,
        **fields,
    }
    return make_job(
        ref,
        job_type=job_type,
        triggers=triggers,
        module="m",
        function="f",
        concurrency=None,
        **{k: v for k, v in optional.items() if v is not None},
    )


def _check_run_freshness(
    upstream_job: TJobDefinition,
    prev_interval_end: Optional[datetime],
    now_utc: Optional[datetime] = None,
    constraint: str = "job.is_fresh",
    freshness_options: Optional[TFreshnessOptions] = None,
    latest_run_status: Optional[str] = None,
) -> Tuple[bool, List[str]]:
    """Run check_all_upstream_run_fresh with a single upstream."""
    ref = upstream_job["job_ref"]
    all_jobs: Dict[str, TJobDefinition] = {ref: upstream_job}
    freshness = [TFreshnessConstraint(f"{constraint}:{ref}")]
    return check_all_upstream_run_fresh(
        freshness,
        all_jobs,
        {ref: prev_interval_end},
        now_utc=now_utc,
        freshness_options={ref: freshness_options} if freshness_options else None,
        latest_run_statuses={ref: latest_run_status} if latest_run_status else None,
    )


# fixed reference sitting exactly on an hour boundary so schedule boundary cases are deterministic
_BOUNDARY = datetime(2026, 4, 22, 12, 0, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    "trigger,now_utc,prev_interval_end,expected_fresh,reason_frag",
    [
        # schedule:0 * * * * — hourly ticks at the top of the hour
        # mid-interval: prev_interval_end covers the current tick → fresh
        ("schedule:0 * * * *", _BOUNDARY + timedelta(minutes=30), _BOUNDARY, True, None),
        # utc_now exactly at interval_end (the tick itself) and prev_interval_end == tick → fresh
        ("schedule:0 * * * *", _BOUNDARY, _BOUNDARY, True, None),
        # utc_now exactly on the tick, prev_interval_end at the previous tick
        # (one full interval behind) → stale (interval_end belongs to the next interval —
        # analog of the every elapsed==period case)
        (
            "schedule:0 * * * *",
            _BOUNDARY,
            _BOUNDARY - timedelta(hours=1),
            False,
            "missing run",
        ),
        # 5s before the next tick: expected tick is the previous hour;
        # prev_interval_end at that tick → fresh
        (
            "schedule:0 * * * *",
            _BOUNDARY - timedelta(seconds=5),
            _BOUNDARY - timedelta(hours=1),
            True,
            None,
        ),
        # 5s before the next tick but prev_interval_end is two ticks back → stale
        (
            "schedule:0 * * * *",
            _BOUNDARY - timedelta(seconds=5),
            _BOUNDARY - timedelta(hours=2),
            False,
            "missing run",
        ),
        # 5s after a tick: expected tick is the just-elapsed one;
        # prev_interval_end at that tick → fresh
        ("schedule:0 * * * *", _BOUNDARY + timedelta(seconds=5), _BOUNDARY, True, None),
        # 5s after a tick and prev_interval_end is the previous hour → stale (missed the new tick)
        (
            "schedule:0 * * * *",
            _BOUNDARY + timedelta(seconds=5),
            _BOUNDARY - timedelta(hours=1),
            False,
            "missing run",
        ),
        # mid-interval, prev_interval_end two ticks behind → stale
        (
            "schedule:0 * * * *",
            _BOUNDARY + timedelta(minutes=30),
            _BOUNDARY - timedelta(hours=2),
            False,
            "missing run",
        ),
        # no prev_interval_end → not in usable state
        (
            "schedule:0 * * * *",
            _BOUNDARY + timedelta(minutes=30),
            None,
            False,
            "didn't process any intervals",
        ),
        # every:5m — prev_interval_end 2m ago → fresh (within period)
        ("every:5m", _BOUNDARY, _BOUNDARY - timedelta(minutes=2), True, None),
        # every:5m — elapsed one second below period → fresh
        (
            "every:5m",
            _BOUNDARY,
            _BOUNDARY - timedelta(minutes=4, seconds=59),
            True,
            None,
        ),
        # every:5m — elapsed exactly period_seconds → stale (interval_end belongs to next period)
        ("every:5m", _BOUNDARY, _BOUNDARY - timedelta(minutes=5), False, "missing run"),
        # every:5m — one extra second past the period → stale
        (
            "every:5m",
            _BOUNDARY,
            _BOUNDARY - timedelta(minutes=5, seconds=1),
            False,
            "missing run",
        ),
        # every:5m — prev_interval_end 12m ago → stale
        ("every:5m", _BOUNDARY, _BOUNDARY - timedelta(minutes=12), False, "missing run"),
        # every:5m — no prev_interval_end → not in usable state
        ("every:5m", _BOUNDARY, None, False, "didn't process any intervals"),
        # event — prev_interval_end set → fresh
        (
            "job.success:jobs.other",
            _BOUNDARY,
            _BOUNDARY - timedelta(minutes=2),
            True,
            None,
        ),
        # event — no prev_interval_end → not in usable state
        ("job.success:jobs.other", _BOUNDARY, None, False, "didn't process any intervals"),
    ],
    ids=[
        "schedule-mid-interval-fresh",
        "schedule-now-exactly-at-interval-end-fresh",
        "schedule-now-exactly-at-interval-end-prev-one-tick-behind-stale",
        "schedule-now-5s-below-boundary-fresh",
        "schedule-now-5s-below-boundary-stale",
        "schedule-now-5s-above-boundary-fresh",
        "schedule-now-5s-above-boundary-stale",
        "schedule-two-ticks-behind",
        "schedule-no-prev",
        "every-recent-fresh",
        "every-elapsed-just-below-period-fresh",
        "every-elapsed-exactly-period-stale",
        "every-elapsed-just-above-period-stale",
        "every-two-periods-old",
        "every-no-prev",
        "event-prev-set",
        "event-no-prev",
    ],
)
def test_run_based_freshness(
    trigger: str,
    now_utc: datetime,
    prev_interval_end: Optional[datetime],
    expected_fresh: bool,
    reason_frag: Optional[str],
) -> None:
    """Parametrized test for run-based freshness: schedule-no-interval, every, event."""
    up = _job("jobs.up", [trigger], default_trigger=trigger)
    fresh, reasons = _check_run_freshness(up, prev_interval_end, now_utc=now_utc)

    assert fresh == expected_fresh
    if reason_frag:
        assert any(reason_frag in r for r in reasons), f"expected '{reason_frag}' in {reasons}"


@pytest.mark.parametrize(
    "trigger,now_utc,prev_interval_end,max_stale_intervals,expected_fresh",
    [
        # hourly schedule, mid-interval: the expected tick moves N ticks back
        ("schedule:0 * * * *", _BOUNDARY + timedelta(minutes=30), _BOUNDARY, 2, True),
        (
            "schedule:0 * * * *",
            _BOUNDARY + timedelta(minutes=30),
            _BOUNDARY - timedelta(hours=2),
            2,
            True,
        ),
        (
            "schedule:0 * * * *",
            _BOUNDARY + timedelta(minutes=30),
            _BOUNDARY - timedelta(hours=3),
            2,
            False,
        ),
        # now exactly on the tick
        ("schedule:0 * * * *", _BOUNDARY, _BOUNDARY - timedelta(hours=1), 1, True),
        ("schedule:0 * * * *", _BOUNDARY, _BOUNDARY - timedelta(hours=2), 1, False),
        # every: N + 1 periods may elapse, exclusive
        ("every:5m", _BOUNDARY, _BOUNDARY - timedelta(minutes=14, seconds=59), 2, True),
        ("every:5m", _BOUNDARY, _BOUNDARY - timedelta(minutes=15), 2, False),
        # 60.2 * 3 is more than 180.6 in floats
        ("every:60.2", _BOUNDARY, _BOUNDARY - timedelta(seconds=180.6), 2, False),
        # event upstream: any completion is enough, N does not apply
        ("job.success:jobs.other", _BOUNDARY, _BOUNDARY - timedelta(days=30), 3, True),
    ],
    ids=[
        "schedule-current-tick",
        "schedule-exactly-n-ticks-behind",
        "schedule-n-plus-one-ticks-behind",
        "schedule-on-tick-one-behind",
        "schedule-on-tick-two-behind",
        "every-just-below-n-plus-one-periods",
        "every-exactly-n-plus-one-periods",
        "every-fractional-period-exactly-n-plus-one",
        "event-ignores-n",
    ],
)
def test_run_freshness_max_stale_intervals(
    trigger: str,
    now_utc: datetime,
    prev_interval_end: datetime,
    max_stale_intervals: int,
    expected_fresh: bool,
) -> None:
    up = _job("jobs.up", [trigger], default_trigger=trigger)
    fresh, reasons = _check_run_freshness(
        up,
        prev_interval_end,
        now_utc=now_utc,
        freshness_options={"max_stale_intervals": max_stale_intervals},
    )
    assert fresh == expected_fresh, reasons
    if not expected_fresh:
        assert "missing run" in reasons[0]


def test_run_freshness_max_stale_intervals_across_dst() -> None:
    """Ticks are stepped back on the upstream's wall clock, not in fixed 24h steps."""
    up = _job(
        "jobs.up",
        ["schedule:0 3 * * *"],
        default_trigger="schedule:0 3 * * *",
        require={"timezone": "Europe/Berlin"},
    )
    # Berlin switches to CEST on 2026-03-29: the last tick is 01:00 UTC, one tick back is 02:00 UTC
    now_utc = datetime(2026, 3, 29, 10, 0, tzinfo=timezone.utc)
    options: TFreshnessOptions = {"max_stale_intervals": 1}
    fresh, _ = _check_run_freshness(
        up, datetime(2026, 3, 28, 2, 0, tzinfo=timezone.utc), now_utc, freshness_options=options
    )
    assert fresh
    fresh, _ = _check_run_freshness(
        up, datetime(2026, 3, 28, 1, 30, tzinfo=timezone.utc), now_utc, freshness_options=options
    )
    assert not fresh


@pytest.mark.parametrize(
    "cron_expr,tz",
    [
        ("0 9 * * 1-5", "UTC"),
        ("0 9,17 * * *", "UTC"),
        ("*/7 * * * *", "UTC"),
        ("0 0 1 * *", "UTC"),
        ("0 3 * * *", "Europe/Berlin"),
        ("30 2 * * *", "Europe/Berlin"),
    ],
    ids=["weekdays", "twice-a-day", "every-7-minutes", "monthly", "daily-dst", "daily-in-dst-gap"],
)
def test_run_freshness_max_stale_intervals_on_irregular_crons(cron_expr: str, tz: str) -> None:
    """The expected tick is the one `lag_cron` reaches by stepping back N ticks."""
    up = _job(
        "jobs.up",
        [f"schedule:{cron_expr}"],
        default_trigger=f"schedule:{cron_expr}",
        require={"timezone": tz},
    )
    # a monday right after Berlin switched to CEST
    now_utc = datetime(2026, 3, 30, 10, 0, tzinfo=timezone.utc)
    for n in (0, 1, 3):
        tick = lag_cron(cron_expr, now_utc.astimezone(ZoneInfo(tz)), n).astimezone(timezone.utc)
        options: TFreshnessOptions = {"max_stale_intervals": n}
        fresh, _ = _check_run_freshness(up, tick, now_utc, freshness_options=options)
        assert fresh, (n, tick)
        fresh, reasons = _check_run_freshness(
            up, tick - timedelta(seconds=1), now_utc, freshness_options=options
        )
        assert reasons == [f"upstream jobs.up missing run for {tick}"]


_TOLERANT: TFreshnessOptions = {"max_stale_intervals": 2, "stale_on_failed": False}


@pytest.mark.parametrize(
    "trigger,latest_run_status,freshness_options,prev_interval_end,reason_frag",
    [
        # a status that is not terminal is a run in progress and blocks by default
        ("schedule:0 * * * *", "running", None, _BOUNDARY, "run in progress"),
        ("schedule:0 * * * *", "running", _TOLERANT, _BOUNDARY, "run in progress"),
        ("schedule:0 * * * *", "pending", _TOLERANT, _BOUNDARY, "run in progress"),
        ("schedule:0 * * * *", "cancelling", _TOLERANT, _BOUNDARY, "run in progress"),
        ("job.success:jobs.other", "running", _TOLERANT, _BOUNDARY, "run in progress"),
        # with stale_when_running=False the watermark decides
        ("schedule:0 * * * *", "running", {"stale_when_running": False}, _BOUNDARY, None),
        (
            "schedule:0 * * * *",
            "pending",
            {"stale_when_running": False},
            _BOUNDARY - timedelta(hours=1),
            "missing run",
        ),
        # a failed run blocks by default even if the watermark is fresh
        ("schedule:0 * * * *", "failed", None, _BOUNDARY, "latest run failed"),
        ("job.success:jobs.other", "failed", None, _BOUNDARY, "latest run failed"),
        # with stale_on_failed=False the watermark decides
        ("schedule:0 * * * *", "failed", _TOLERANT, _BOUNDARY - timedelta(hours=1), None),
        ("schedule:0 * * * *", "failed", _TOLERANT, _BOUNDARY - timedelta(hours=3), "missing run"),
        ("schedule:0 * * * *", "failed", {"stale_on_failed": False}, _BOUNDARY, None),
        ("job.success:jobs.other", "failed", {"stale_on_failed": False}, _BOUNDARY, None),
        # a failed or running run leaves its interval missing: it needs max_stale_intervals
        (
            "schedule:0 * * * *",
            "failed",
            {"stale_on_failed": False},
            _BOUNDARY - timedelta(hours=1),
            "missing run",
        ),
        (
            "schedule:0 * * * *",
            "failed",
            {"stale_on_failed": False, "max_stale_intervals": 1},
            _BOUNDARY - timedelta(hours=1),
            None,
        ),
        (
            "schedule:0 * * * *",
            "running",
            {"stale_when_running": False},
            _BOUNDARY - timedelta(hours=1),
            "missing run",
        ),
        (
            "schedule:0 * * * *",
            "running",
            {"stale_when_running": False, "max_stale_intervals": 1},
            _BOUNDARY - timedelta(hours=1),
            None,
        ),
        # a cancelled run blocks like a failed one, a skipped run does not count
        ("schedule:0 * * * *", "cancelled", None, _BOUNDARY, "latest run was cancelled"),
        ("schedule:0 * * * *", "cancelled", {"stale_on_failed": False}, _BOUNDARY, None),
        (
            "schedule:0 * * * *",
            "cancelled",
            {"stale_on_failed": False},
            _BOUNDARY - timedelta(hours=1),
            "missing run",
        ),
        ("schedule:0 * * * *", "skipped", None, _BOUNDARY, None),
        ("schedule:0 * * * *", "completed", None, _BOUNDARY, None),
        # no status known: the watermark decides, as before
        ("schedule:0 * * * *", None, None, _BOUNDARY, None),
        # no watermark is never fresh
        ("schedule:0 * * * *", "failed", _TOLERANT, None, "didn't process any intervals"),
    ],
    ids=[
        "running-blocks",
        "running-blocks-tolerant",
        "pending-blocks-tolerant",
        "cancelling-blocks-tolerant",
        "running-blocks-event-upstream",
        "running-tolerated-fresh-watermark",
        "pending-tolerated-stale-watermark",
        "failed-blocks",
        "failed-blocks-event-upstream",
        "failed-tolerated-within-n",
        "failed-tolerated-beyond-n",
        "failed-tolerated-fresh-watermark",
        "failed-tolerated-event-upstream",
        "failed-tolerated-interval-missing",
        "failed-tolerated-interval-missing-within-n",
        "running-tolerated-interval-missing",
        "running-tolerated-interval-missing-within-n",
        "cancelled-blocks",
        "cancelled-tolerated-fresh-watermark",
        "cancelled-tolerated-stale-watermark",
        "skipped",
        "completed",
        "no-status",
        "failed-tolerated-no-watermark",
    ],
)
def test_run_freshness_latest_run_status(
    trigger: str,
    latest_run_status: Optional[str],
    freshness_options: Optional[TFreshnessOptions],
    prev_interval_end: Optional[datetime],
    reason_frag: Optional[str],
) -> None:
    up = _job("jobs.up", [trigger], default_trigger=trigger)
    fresh, reasons = _check_run_freshness(
        up,
        prev_interval_end,
        now_utc=_BOUNDARY + timedelta(minutes=30),
        freshness_options=freshness_options,
        latest_run_status=latest_run_status,
    )
    if reason_frag is None:
        assert fresh, reasons
    else:
        assert not fresh
        assert reason_frag in reasons[0]


class _RuntimeRunStatus(str, Enum):
    RUNNING = "running"
    FAILED = "failed"
    CANCELLED = "cancelled"


@pytest.mark.parametrize(
    "status,reason_frag",
    [
        (_RuntimeRunStatus.RUNNING, "has a run in progress"),
        (_RuntimeRunStatus.FAILED, "latest run failed"),
        (_RuntimeRunStatus.CANCELLED, "latest run was cancelled"),
        (None, None),
    ],
    ids=["running", "failed", "cancelled", "no-runs"],
)
def test_run_freshness_accepts_str_enum_statuses(
    status: Optional[_RuntimeRunStatus], reason_frag: Optional[str]
) -> None:
    """Run statuses of the runtime are a `str` enum and are passed without conversion."""
    up = _job("jobs.up", ["schedule:0 * * * *"], default_trigger="schedule:0 * * * *")
    statuses: Dict[str, Optional[_RuntimeRunStatus]] = {"jobs.up": status}
    fresh, reasons = check_all_upstream_run_fresh(
        [TFreshnessConstraint("job.is_fresh:jobs.up")],
        {"jobs.up": up},
        {"jobs.up": _BOUNDARY},
        now_utc=_BOUNDARY + timedelta(minutes=30),
        latest_run_statuses=statuses,
    )
    if reason_frag is None:
        assert fresh, reasons
    else:
        assert reasons == [f"upstream jobs.up {reason_frag}"]


def test_run_freshness_options_per_upstream() -> None:
    """A tolerant non-essential upstream does not relax a strict essential one."""
    core = _job("jobs.core", ["schedule:0 * * * *"], default_trigger="schedule:0 * * * *")
    marketing = _job("jobs.marketing", ["schedule:0 * * * *"], default_trigger="schedule:0 * * * *")
    all_jobs: Dict[str, TJobDefinition] = {"jobs.core": core, "jobs.marketing": marketing}
    freshness = [
        TFreshnessConstraint("job.is_fresh:jobs.core"),
        TFreshnessConstraint("job.is_fresh:jobs.marketing"),
    ]
    options: Dict[str, TFreshnessOptions] = {
        "jobs.marketing": {"max_stale_intervals": 3, "stale_on_failed": False}
    }
    now_utc = _BOUNDARY + timedelta(minutes=30)
    two_hours_ago = _BOUNDARY - timedelta(hours=2)

    # marketing failed and is two intervals behind, core is current: runs
    fresh, reasons = check_all_upstream_run_fresh(
        freshness,
        all_jobs,
        {"jobs.core": _BOUNDARY, "jobs.marketing": two_hours_ago},
        now_utc=now_utc,
        freshness_options=options,
        latest_run_statuses={"jobs.core": "completed", "jobs.marketing": "failed"},
    )
    assert fresh, reasons

    # the same state on core blocks
    fresh, reasons = check_all_upstream_run_fresh(
        freshness,
        all_jobs,
        {"jobs.core": two_hours_ago, "jobs.marketing": _BOUNDARY},
        now_utc=now_utc,
        freshness_options=options,
        latest_run_statuses={"jobs.core": "failed", "jobs.marketing": "completed"},
    )
    assert not fresh
    assert reasons == ["upstream jobs.core latest run failed"]


def test_freshness_interactive_upstream_always_not_fresh() -> None:
    """Interactive upstream cannot be fresh."""
    up = _job("jobs.up", ["http:"], default_trigger="http:", job_type="interactive")
    fresh, reasons = _check_run_freshness(up, None)
    assert not fresh
    assert "interactive" in reasons[0]


@pytest.mark.parametrize(
    "trigger,default_trigger",
    [
        ("every:5m", "every:5m"),
        ("schedule:0 * * * *", "schedule:0 * * * *"),
    ],
    ids=["every-no-interval", "schedule-no-interval"],
)
def test_matching_interval_fresh_on_non_interval_upstream_fails(
    trigger: str, default_trigger: str
) -> None:
    """is_matching_interval_fresh requires upstream to have schedule + interval."""
    up = _job("jobs.up", [trigger], default_trigger=default_trigger)
    fresh, reasons = _check_run_freshness(up, None, constraint="job.is_matching_interval_fresh")
    assert not fresh
    assert "job.is_matching_interval_fresh requires" in reasons[0]


@pytest.mark.parametrize(
    "trigger,default_trigger,job_type_,constraint,has_prev_interval_end,reason_frag",
    [
        # is_matching_interval_fresh rejected in run mode
        (
            "every:5m",
            "every:5m",
            "batch",
            "job.is_matching_interval_fresh",
            True,
            "requires interval",
        ),
        # interactive upstream rejected
        ("http:", "http:", "interactive", "job.is_fresh", False, "interactive"),
        # no default_trigger, no prev_interval_end → event path, stale
        ("manual:jobs.up", None, "batch", "job.is_fresh", False, "didn't process any intervals"),
        # no default_trigger, prev_interval_end set → event path, fresh
        ("manual:jobs.up", None, "batch", "job.is_fresh", True, None),
    ],
    ids=[
        "rejects-is-matching-interval-fresh",
        "rejects-interactive",
        "no-trigger-no-prev-interval-end",
        "no-trigger-with-prev-interval-end",
    ],
)
def test_run_fresh_edge_cases(
    trigger: str,
    default_trigger: Optional[str],
    job_type_: str,
    constraint: str,
    has_prev_interval_end: bool,
    reason_frag: Optional[str],
) -> None:
    """Parametrized edge cases for check_all_upstream_run_fresh."""
    prev_interval_end: Optional[datetime] = _BOUNDARY if has_prev_interval_end else None
    up = _job("jobs.up", [trigger], default_trigger=default_trigger, job_type=job_type_)  # type: ignore[arg-type]
    fresh, reasons = _check_run_freshness(
        up, prev_interval_end, now_utc=_BOUNDARY, constraint=constraint
    )
    if reason_frag is None:
        assert fresh, f"should be fresh: {reasons}"
    else:
        assert not fresh
        assert reason_frag in reasons[0]


def test_run_fresh_mixed_upstreams() -> None:
    """Multiple constraints: one passes, one fails."""
    up_a = _job("jobs.a", ["every:5m"], default_trigger="every:5m")
    up_b = _job("jobs.b", ["every:5m"], default_trigger="every:5m")
    all_jobs: Dict[str, TJobDefinition] = {"jobs.a": up_a, "jobs.b": up_b}
    freshness = [
        TFreshnessConstraint("job.is_fresh:jobs.a"),
        TFreshnessConstraint("job.is_fresh:jobs.b"),
    ]
    prev_interval_ends: Dict[str, Optional[datetime]] = {
        "jobs.a": _BOUNDARY,
        "jobs.b": None,
    }
    fresh, reasons = check_all_upstream_run_fresh(
        freshness, all_jobs, prev_interval_ends, now_utc=_BOUNDARY
    )
    assert not fresh
    assert len(reasons) == 1
    assert "jobs.b" in reasons[0]


def _parse_time(value: str) -> datetime:
    """UTC time from `HH:MM[:SS]` on 2026-04-22 or from a full ISO timestamp."""
    if "T" not in value:
        value = f"2026-04-22T{value}"
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


_HOURLY = "schedule:0 * * * *"
_EVERY_UP = _job("jobs.up", ["every:1h"], default_trigger="every:1h")
_HOURLY_UP = _job("jobs.up", [_HOURLY], default_trigger=_HOURLY)
_DAILY_UP = _job("jobs.up", ["schedule:0 0 * * *"], default_trigger="schedule:0 0 * * *")


def _make_bounded_upstream(trigger: str, end: str) -> TJobDefinition:
    return _job(
        "jobs.up",
        [trigger],
        default_trigger=trigger,
        interval={"start": "2026-01-01T00:00:00Z", "end": end},
    )


@pytest.mark.parametrize(
    "upstream,prev,interval_trigger,interval,expected_end,extra",
    [
        # the interval ends at the last tick that the upstream data covers
        (_EVERY_UP, "12:20", _HOURLY, ("12:00", "13:00"), "12:00", {}),
        (_EVERY_UP, "13:00", _HOURLY, ("12:00", "13:00"), "13:00", {}),
        # a job watermark after its last tick, for example after a cron change, keeps its interval
        (_EVERY_UP, "12:20", _HOURLY, ("13:25", "13:00"), "13:00", {}),
        (_EVERY_UP, "12:20", _HOURLY, ("09:00", "13:00"), "12:00", {}),
        # an offset or daily upstream ends the interval at the last job tick that it covers
        (
            _job("jobs.up", ["schedule:30 * * * *"], default_trigger="schedule:30 * * * *"),
            "12:30",
            _HOURLY,
            ("11:00", "13:00"),
            "12:00",
            {},
        ),
        (_DAILY_UP, "00:00", _HOURLY, ("2026-04-21T13:00", "13:00"), "00:00", {}),
        # the job ticks in its timezone: Berlin midnight is 22:00 UTC
        (
            _HOURLY_UP,
            "2026-04-21T21:00",
            "schedule:0 0 * * *",
            ("2026-04-20T22:00", "2026-04-21T22:00"),
            "2026-04-20T22:00",
            {"tz": "Europe/Berlin"},
        ),
        # an every job keeps whole periods from its start
        (_EVERY_UP, "13:20", "every:1h", ("12:00", "13:25"), "13:00", {}),
        (_EVERY_UP, "12:20", "every:1h", ("12:00", "13:25"), "12:00", {}),
        # 180.6 // 60.2 is 2.0 in floats
        (_EVERY_UP, "12:03:00.600000", "every:60.2", ("12:00", "12:05"), "12:03:00.600000", {}),
        # incremental upstreams limit the interval, also when tolerated or bounded
        (
            _EVERY_UP,
            "12:20",
            _HOURLY,
            ("12:00", "13:00"),
            "12:00",
            {
                "freshness_options": {
                    "max_stale_intervals": 0,
                    "stale_on_failed": False,
                    "stale_when_running": False,
                }
            },
        ),
        (
            _EVERY_UP,
            "12:20",
            _HOURLY,
            ("12:00", "13:00"),
            "12:00",
            {"freshness_options": {"max_stale_intervals": 1, "incremental": True}},
        ),
        (
            _make_bounded_upstream("every:1h", "2026-05-01T00:00:00Z"),
            "12:20",
            _HOURLY,
            ("12:00", "13:00"),
            "12:00",
            {},
        ),
        # upstreams that do not limit the interval
        (
            _EVERY_UP,
            "12:20",
            _HOURLY,
            ("12:00", "13:00"),
            "13:00",
            {"freshness_options": {"max_stale_intervals": 1}},
        ),
        (
            _EVERY_UP,
            "12:20",
            _HOURLY,
            ("12:00", "13:00"),
            "13:00",
            {"freshness_options": {"incremental": False}},
        ),
        (
            _DAILY_UP,
            "00:00",
            _HOURLY,
            ("12:00", "13:00"),
            "13:00",
            {"freshness_options": {"incremental": False}},
        ),
        (
            _make_bounded_upstream("every:1h", "2026-03-01T00:00:00Z"),
            "2026-03-01T00:00",
            _HOURLY,
            ("12:00", "13:00"),
            "13:00",
            {},
        ),
        # the end of a cron upstream snaps back to its last tick
        (
            _make_bounded_upstream(_HOURLY, "2026-03-01T00:30:00Z"),
            "2026-03-01T00:00",
            _HOURLY,
            ("12:00", "13:00"),
            "13:00",
            {},
        ),
        # manual upstreams and manual jobs do not limit the interval
        (
            _job("jobs.up", ["manual:jobs.up"], default_trigger="manual:jobs.up"),
            "12:20",
            _HOURLY,
            ("12:00", "13:00"),
            "13:00",
            {},
        ),
        (_EVERY_UP, "12:20", "manual:jobs.down", ("12:00", "13:00"), "13:00", {}),
        # left to the freshness check
        (_EVERY_UP, None, _HOURLY, ("12:00", "13:00"), "13:00", {}),
        (
            _job("jobs.up", ["every:1h"], default_trigger="every:1h", job_type="interactive"),
            "12:20",
            _HOURLY,
            ("12:00", "13:00"),
            "13:00",
            {},
        ),
        (
            _EVERY_UP,
            "12:20",
            _HOURLY,
            ("12:00", "13:00"),
            "13:00",
            {"constraint": "job.is_matching_interval_fresh"},
        ),
    ],
    ids=[
        "every-upstream-behind",
        "every-upstream-at-end",
        "reversed-interval",
        "catch-up-to-covered-tick",
        "slow-offset-upstream",
        "daily-upstream-feeds-hourly",
        "daily-job-in-berlin",
        "every-job-whole-period",
        "every-job-no-whole-period",
        "every-job-fractional-period",
        "max-stale-zero-stays-strict",
        "tolerated-incremental-upstream",
        "bounded-upstream-not-finished",
        "tolerated-upstream",
        "upstream-read-whole",
        "daily-upstream-read-whole-feeds-hourly",
        "bounded-upstream-finished",
        "bounded-cron-upstream-ends-between-ticks",
        "event-upstream",
        "event-job",
        "no-watermark",
        "interactive-upstream",
        "matching-interval-constraint",
    ],
)
def test_compute_ready_interval(
    upstream: TJobDefinition,
    prev: Optional[str],
    interval_trigger: str,
    interval: Tuple[str, str],
    expected_end: str,
    extra: Dict[str, Any],
) -> None:
    """The interval ends at the last tick or whole period that the incremental upstreams
    covered."""
    ref = upstream["job_ref"]
    options = extra.get("freshness_options")
    ready_interval, reasons = compute_ready_interval(
        TTimeInterval(_parse_time(interval[0]), _parse_time(interval[1])),
        TTrigger(interval_trigger),
        [TFreshnessConstraint(f"{extra.get('constraint', 'job.is_fresh')}:{ref}")],
        {ref: upstream},
        {ref: _parse_time(prev) if prev else None},
        freshness_options={ref: options} if options else None,
        tz=extra.get("tz", "UTC"),
    )
    assert ready_interval == (_parse_time(interval[0]), _parse_time(expected_end))
    # a reason comes back only when an upstream moved the end of the interval
    assert bool(reasons) == (ready_interval[1] != _parse_time(interval[1]))


def test_compute_ready_interval_limits_what_freshness_accepts() -> None:
    """At 13:00 an `every` upstream that ran at 12:20 is fresh but has no data after 12:20."""
    fresh, _ = _check_run_freshness(_EVERY_UP, _parse_time("12:20"), now_utc=_parse_time("13:00"))
    assert fresh
    ready_interval, reasons = compute_ready_interval(
        TTimeInterval(_parse_time("12:00"), _parse_time("13:00")),
        TTrigger(_HOURLY),
        [TFreshnessConstraint("job.is_fresh:jobs.up")],
        {"jobs.up": _EVERY_UP},
        {"jobs.up": _parse_time("12:20")},
    )
    assert ready_interval == (_parse_time("12:00"), _parse_time("12:00"))
    assert reasons == [f"upstream jobs.up processed data up to {_parse_time('12:20')}"]


def test_compute_ready_interval_earliest_upstream_limits() -> None:
    up_a = _job("jobs.a", ["every:1h"], default_trigger="every:1h")
    up_b = _job("jobs.b", ["schedule:0 0 * * *"], default_trigger="schedule:0 0 * * *")
    up_c = _job("jobs.c", ["every:1h"], default_trigger="every:1h")
    ready_interval, reasons = compute_ready_interval(
        TTimeInterval(_parse_time("2026-04-21T13:00"), _parse_time("13:00")),
        TTrigger(_HOURLY),
        [
            TFreshnessConstraint("job.is_fresh:jobs.a"),
            TFreshnessConstraint("job.is_fresh:jobs.b"),
            TFreshnessConstraint("job.is_fresh:jobs.c"),
        ],
        {"jobs.a": up_a, "jobs.b": up_b, "jobs.c": up_c},
        {
            "jobs.a": _parse_time("12:20"),
            "jobs.b": _parse_time("00:00"),
            "jobs.c": _parse_time("13:20"),
        },
    )
    assert ready_interval == (_parse_time("2026-04-21T13:00"), _parse_time("00:00"))
    assert [reason.split()[1] for reason in reasons] == ["jobs.a", "jobs.b"]


_INGEST = _job("jobs.ingest", ["schedule:0 2 * * *"], default_trigger="schedule:0 2 * * *")
_BOUNDED_EVERY_INGEST = _job(
    "jobs.ingest",
    ["every:1h"],
    default_trigger="every:1h",
    interval={"start": "2026-01-01T00:00:00Z", "end": "2026-04-01T12:30:00Z"},
)


def _make_marts(trigger: str = "schedule:0 3 * * *", **fields: Any) -> TJobDefinition:
    return _job(
        "jobs.marts",
        [trigger],
        default_trigger=trigger,
        freshness=["job.is_fresh:jobs.ingest"],
        **fields,
    )


@pytest.mark.parametrize(
    "marts,ingest,marts_prev,expected_fresh",
    [
        # the 02:00 ingest has today's data up to 02:00, so marts is expected at yesterday 03:00
        (_make_marts(), _INGEST, "2026-04-21T03:00", True),
        (_make_marts(), _INGEST, "2026-04-20T03:00", False),
        # without the definition of `jobs.ingest`, marts is expected at its own last tick
        (_make_marts(), None, "2026-04-21T03:00", False),
        # an upstream job that marts tolerates or reads whole does not hold marts back
        (
            _make_marts(freshness_options={"jobs.ingest": {"max_stale_intervals": 1}}),
            _INGEST,
            "2026-04-21T03:00",
            False,
        ),
        (
            _make_marts(freshness_options={"jobs.ingest": {"incremental": False}}),
            _INGEST,
            "2026-04-21T03:00",
            False,
        ),
        # a bounded upstream job that finished its range does not hold marts back
        (
            _make_marts(),
            _job(
                "jobs.ingest",
                ["schedule:0 2 * * *"],
                default_trigger="schedule:0 2 * * *",
                interval={"start": "2026-01-01T02:00:00Z", "end": "2026-04-01T02:00:00Z"},
            ),
            "2026-04-21T03:00",
            False,
        ),
        # an `every` upstream job past its `interval.end` does not hold marts back either
        (_make_marts(), _BOUNDED_EVERY_INGEST, "2026-04-02T03:00", False),
        (_make_marts(), _BOUNDED_EVERY_INGEST, "2026-04-22T03:00", True),
        # marts on `every:1h` is expected one period before the expected end of `jobs.ingest`
        (_make_marts("every:1h"), _INGEST, "2026-04-22T01:30", True),
        (_make_marts("every:1h"), _INGEST, "2026-04-22T00:30", False),
        (
            _make_marts(interval={"start": "2026-01-01T03:00:00Z", "end": "2026-04-20T03:00:00Z"}),
            _INGEST,
            "2026-04-20T03:00",
            True,
        ),
        (
            _job("jobs.marts", ["schedule:0 3 * * *"], default_trigger="schedule:0 3 * * *"),
            _INGEST,
            "2026-04-21T03:00",
            False,
        ),
    ],
    ids=[
        "behind-by-its-upstream",
        "behind-its-expectation",
        "upstream-definition-not-passed",
        "tolerated-upstream",
        "upstream-read-whole",
        "finished-bounded-upstream",
        "finished-bounded-every-upstream-stale",
        "finished-bounded-every-upstream-fresh",
        "every-upstream-fresh",
        "every-upstream-stale",
        "upstream-past-its-interval-end",
        "source-upstream-judged-by-schedule",
    ],
)
def test_run_freshness_expects_upstream_behind_its_upstreams(
    marts: TJobDefinition,
    ingest: Optional[TJobDefinition],
    marts_prev: str,
    expected_fresh: bool,
) -> None:
    """The expected interval end of an upstream comes from the definitions of its own upstream
    jobs, not from their watermarks."""
    all_jobs = {"jobs.marts": marts}
    if ingest:
        all_jobs["jobs.ingest"] = ingest
    fresh, reasons = check_all_upstream_run_fresh(
        [TFreshnessConstraint("job.is_fresh:jobs.marts")],
        all_jobs,
        {"jobs.marts": _parse_time(marts_prev)},
        now_utc=_parse_time("04:00"),
    )
    assert fresh is expected_fresh
    assert bool(reasons) is not expected_fresh


@pytest.mark.parametrize(
    "trigger,end,now,prev,max_stale_intervals,expected_fresh",
    [
        # the last partial period runs on the first tick after the end, at 13:00
        ("every:1h", "12:30", "12:59", "12:00", 0, True),
        ("every:1h", "12:30", "13:30", "12:00", 0, False),
        ("every:1h", "12:30", "2026-05-02T12:00", "12:00", 0, False),
        ("every:1h", "12:30", "2026-05-02T12:00", "12:30", 0, True),
        ("every:1h", "12:30", "2026-05-02T12:00", "11:30", 1, True),
        ("every:1h", "12:30", "2026-05-02T12:00", "11:29", 1, False),
        ("every:1h", "12:30", "13:45", "11:50", 1, True),
        (_HOURLY, "12:00", "2026-05-02T12:00", "11:00", 0, False),
        (_HOURLY, "12:00", "2026-05-02T12:00", "12:00", 0, True),
        (_HOURLY, "12:00", "2026-05-02T12:00", "11:00", 1, True),
        (_HOURLY, "12:00", "2026-05-02T12:00", "10:00", 1, False),
    ],
    ids=[
        "every-before-last-tick",
        "every-last-period-missing",
        "every-last-period-missing-for-days",
        "every-finished",
        "every-tolerated-period",
        "every-more-than-tolerated-period",
        "every-tolerated-just-after-end",
        "schedule-last-tick-missing",
        "schedule-finished",
        "schedule-tolerated-tick",
        "schedule-more-than-tolerated-tick",
    ],
)
def test_run_freshness_past_declared_end(
    trigger: str, end: str, now: str, prev: str, max_stale_intervals: int, expected_fresh: bool
) -> None:
    """A job past its `interval.end` is fresh only when it processed its data up to that end."""
    up = _job(
        "jobs.up",
        [trigger],
        default_trigger=trigger,
        interval={"start": "2026-04-01T00:00:00Z", "end": f"2026-04-22T{end}:00Z"},
    )
    fresh, reasons = _check_run_freshness(
        up,
        _parse_time(prev),
        now_utc=_parse_time(now),
        freshness_options={"max_stale_intervals": max_stale_intervals},
    )
    assert fresh is expected_fresh, reasons
    if not expected_fresh:
        assert "missing run" in reasons[0]


def test_get_expected_interval_end() -> None:
    ingest = _job("jobs.ingest", ["schedule:0 2 * * *"], default_trigger="schedule:0 2 * * *")
    marts = _make_marts()
    report = _job(
        "jobs.report",
        ["schedule:0 4 * * *"],
        default_trigger="schedule:0 4 * * *",
        freshness=["job.is_fresh:jobs.marts"],
    )
    hourly = _job(
        "jobs.hourly", [_HOURLY], default_trigger=_HOURLY, freshness=["job.is_fresh:jobs.ingest"]
    )
    upload = _job("jobs.upload", ["manual:jobs.upload"], default_trigger="manual:jobs.upload")
    stream = _job("jobs.stream", ["every:1h"], default_trigger="every:1h")
    hourly_on_stream = _job(
        "jobs.hourly_on_stream",
        [_HOURLY],
        default_trigger=_HOURLY,
        freshness=["job.is_fresh:jobs.stream"],
    )
    all_jobs = {
        "jobs.ingest": ingest,
        "jobs.marts": marts,
        "jobs.report": report,
        "jobs.hourly": hourly,
        "jobs.upload": upload,
        "jobs.stream": stream,
        "jobs.hourly_on_stream": hourly_on_stream,
    }
    now = _parse_time("2026-04-22T05:30")
    assert get_expected_interval_end("jobs.ingest", all_jobs, now) == _parse_time(
        "2026-04-22T02:00"
    )
    assert get_expected_interval_end("jobs.marts", all_jobs, now) == _parse_time("2026-04-21T03:00")
    assert get_expected_interval_end("jobs.report", all_jobs, now) == _parse_time(
        "2026-04-20T04:00"
    )
    # an hourly job downstream of a daily job is expected at the daily tick
    assert get_expected_interval_end("jobs.hourly", all_jobs, now) == _parse_time(
        "2026-04-22T02:00"
    )
    assert get_expected_interval_end("jobs.upload", all_jobs, now) is None
    # an `every` upstream is expected one period back
    # and the hourly job downstream of it at the tick before that
    assert get_expected_interval_end("jobs.stream", all_jobs, now) == _parse_time(
        "2026-04-22T04:30"
    )
    assert get_expected_interval_end("jobs.hourly_on_stream", all_jobs, now) == _parse_time(
        "2026-04-22T04:00"
    )


def _get_cron_ticks(cron_expr: str, tz: str, start: datetime, end: datetime) -> List[datetime]:
    ticks: List[datetime] = []
    tick = lag_cron(cron_expr, end.astimezone(ZoneInfo(tz)), 0)
    while tick > start:
        ticks.append(tick.astimezone(timezone.utc))
        tick = lag_cron(cron_expr, tick, 1)
    return ticks


def _run_jobs_on_time(
    all_jobs: Dict[str, TJobDefinition], start: datetime, now: datetime
) -> Dict[str, Optional[datetime]]:
    """Watermarks of the jobs at `now` when all jobs, listed upstream first, run on time."""
    events = sorted(
        {
            tick
            for job_def in all_jobs.values()
            for tick in _get_cron_ticks(
                str(maybe_parse_schedule(job_def)),
                job_def.get("require", {}).get("timezone", "UTC"),
                start,
                now,
            )
        }
    )
    watermarks: Dict[str, Optional[datetime]] = {ref: start for ref in all_jobs}
    for event in events:
        for ref, job_def in all_jobs.items():
            tz = job_def.get("require", {}).get("timezone", "UTC")
            interval = compute_run_interval(
                job_def["default_trigger"], event, watermarks[ref], tz=tz
            )
            ready_interval, _ = compute_ready_interval(
                interval,
                job_def["default_trigger"],
                job_def.get("freshness", []),
                all_jobs,
                watermarks,
                tz=tz,
            )
            if ready_interval[0] < ready_interval[1]:
                watermarks[ref] = ready_interval[1]
    return watermarks


def _make_scheduled_job(
    ref: str, cron_expr: str, upstreams: Tuple[str, ...] = (), tz: str = "UTC"
) -> TJobDefinition:
    trigger = f"schedule:{cron_expr}"
    return _job(
        ref,
        [trigger],
        default_trigger=trigger,
        freshness=[f"job.is_fresh:{upstream}" for upstream in upstreams],
        require={"timezone": tz},
    )


@pytest.mark.parametrize(
    "jobs",
    [
        [
            _make_scheduled_job("jobs.ingest", "0 * * * *"),
            _make_scheduled_job("jobs.marts", "0 0 * * *", ("jobs.ingest",)),
        ],
        [
            _make_scheduled_job("jobs.ingest", "0 2 * * *"),
            _make_scheduled_job("jobs.marts", "0 3 * * *", ("jobs.ingest",)),
            _make_scheduled_job("jobs.report", "0 4 * * *", ("jobs.marts",)),
        ],
        [
            _make_scheduled_job("jobs.ingest", "0 2 * * *"),
            _make_scheduled_job("jobs.marts", "0 * * * *", ("jobs.ingest",)),
            _make_scheduled_job("jobs.report", "*/7 * * * *", ("jobs.marts",)),
        ],
        [
            _make_scheduled_job("jobs.ingest", "*/7 * * * *"),
            _make_scheduled_job("jobs.marts", "0 2 * * *", ("jobs.ingest",)),
            _make_scheduled_job("jobs.report", "0 * * * *", ("jobs.marts",)),
        ],
        [
            _make_scheduled_job("jobs.orders", "0 2 * * *"),
            _make_scheduled_job("jobs.events", "30 * * * *"),
            _make_scheduled_job("jobs.marts", "0 3 * * *", ("jobs.orders", "jobs.events")),
            _make_scheduled_job("jobs.report", "0 4 * * *", ("jobs.marts", "jobs.events")),
        ],
        [
            _make_scheduled_job("jobs.ingest", "0 0 * * *", tz="Europe/Berlin"),
            _make_scheduled_job("jobs.marts", "0 * * * *", ("jobs.ingest",)),
        ],
    ],
    ids=[
        "aligned-chain",
        "daily-chain-on-later-ticks",
        "daily-feeds-hourly-feeds-seventh",
        "seventh-feeds-daily-feeds-hourly",
        "diamond",
        "berlin-midnight-feeds-hourly",
    ],
)
@pytest.mark.parametrize(
    "now", ["2026-04-22T04:30", "2026-04-22T02:59", "2026-03-29T03:10"], ids=str
)
def test_jobs_on_time_are_fresh_and_a_tick_behind_are_stale(
    jobs: List[TJobDefinition], now: str
) -> None:
    all_jobs: Dict[str, TJobDefinition] = {job_def["job_ref"]: job_def for job_def in jobs}
    now_utc = _parse_time(now)
    watermarks = _run_jobs_on_time(all_jobs, now_utc - timedelta(days=10), now_utc)
    for ref, job_def in all_jobs.items():
        expected_end = get_expected_interval_end(ref, all_jobs, now_utc)
        # an on-time job holds exactly the data that it is expected to hold
        assert watermarks[ref] == expected_end
        constraint = [TFreshnessConstraint(f"job.is_fresh:{ref}")]
        fresh, reasons = check_all_upstream_run_fresh(
            constraint, all_jobs, watermarks, now_utc=now_utc
        )
        assert fresh, reasons
        tz = job_def.get("require", {}).get("timezone", "UTC")
        behind = lag_cron(
            str(maybe_parse_schedule(job_def)), expected_end.astimezone(ZoneInfo(tz)), 1
        )
        fresh, reasons = check_all_upstream_run_fresh(
            constraint, all_jobs, {**watermarks, ref: behind}, now_utc=now_utc
        )
        assert not fresh
        assert reasons == [f"upstream {ref} missing run for {expected_end}"]


def test_run_freshness_in_cycle_is_stale() -> None:
    """Freshness cycles are not supported: two jobs that read each other limit each other's
    interval to nothing, never advance and are stale."""
    all_jobs = {
        "jobs.a": _job(
            "jobs.a", [_HOURLY], default_trigger=_HOURLY, freshness=["job.is_fresh:jobs.b"]
        ),
        "jobs.b": _job(
            "jobs.b", [_HOURLY], default_trigger=_HOURLY, freshness=["job.is_fresh:jobs.a"]
        ),
    }
    watermark = _parse_time("2026-04-19T00:00")
    prev_interval_ends: Dict[str, Optional[datetime]] = {"jobs.a": watermark, "jobs.b": watermark}
    for ref, other in (("jobs.a", "jobs.b"), ("jobs.b", "jobs.a")):
        ready_interval, _ = compute_ready_interval(
            TTimeInterval(watermark, _parse_time("10:00")),
            TTrigger(_HOURLY),
            [TFreshnessConstraint(f"job.is_fresh:{other}")],
            all_jobs,
            prev_interval_ends,
        )
        assert ready_interval == (watermark, watermark)
        fresh, _ = check_all_upstream_run_fresh(
            [TFreshnessConstraint(f"job.is_fresh:{ref}")],
            all_jobs,
            prev_interval_ends,
            now_utc=_parse_time("10:00"),
        )
        assert not fresh


_UP_2 = _job("jobs.up2", ["every:1h"], default_trigger="every:1h")
_MANUAL_UP_2 = _job("jobs.up2", ["manual:jobs.up2"], default_trigger="manual:jobs.up2")


def _make_downstream(
    trigger: str = _HOURLY, upstreams: Tuple[str, ...] = ("jobs.up",), **fields: Any
) -> TJobDefinition:
    return _job(
        "jobs.dn",
        [trigger],
        default_trigger=trigger,
        freshness=[f"job.is_fresh:{up}" for up in upstreams] or None,
        **fields,
    )


def _make_upstreams(
    watermark: Optional[str] = "13:00", data_start: Optional[str] = "09:20"
) -> Dict[str, Tuple[TJobDefinition, Optional[str], Optional[str]]]:
    """`jobs.up` on `every:1h` with its watermark and data start."""
    return {"jobs.up": (_EVERY_UP, watermark, data_start)}


def _get_upstream_times(
    upstreams: Dict[str, Tuple[TJobDefinition, Optional[str], Optional[str]]], data_start: bool
) -> Dict[str, Optional[datetime]]:
    """The watermarks, or the data starts, of `upstreams`."""
    times = {ref: up[2] if data_start else up[1] for ref, up in upstreams.items()}
    return {ref: _parse_time(time) if time else None for ref, time in times.items()}


@pytest.mark.parametrize(
    "downstream,upstreams,watermark,explicit_start,skip_if_covered,expected",
    [
        (_make_downstream(), _make_upstreams(), "11:00", None, False, ("11:00", "13:00")),
        (
            _make_downstream(),
            _make_upstreams(),
            None,
            "2026-04-22T10:30:00Z",
            False,
            ("10:00", "13:00"),
        ),
        (
            _make_downstream(interval={"start": "2026-04-22T07:00:00Z"}),
            _make_upstreams(),
            None,
            "2026-04-22T10:30:00Z",
            False,
            ("10:00", "13:00"),
        ),
        (
            _make_downstream(refresh_propagation="block"),
            _make_upstreams(),
            None,
            "2026-04-22T10:30:00Z",
            False,
            ("09:00", "13:00"),
        ),
        (
            _make_downstream(interval={"start": "2026-04-22T07:30:00Z"}),
            _make_upstreams(),
            None,
            None,
            False,
            ("07:00", "13:00"),
        ),
        (_make_downstream(), _make_upstreams(), None, None, False, ("09:00", "13:00")),
        (
            _make_downstream(upstreams=("jobs.up", "jobs.up2")),
            {"jobs.up": (_EVERY_UP, "13:00", "10:20"), "jobs.up2": (_UP_2, "13:00", "08:40")},
            None,
            None,
            False,
            ("08:00", "13:00"),
        ),
        (_make_downstream(upstreams=()), {}, None, None, False, ("12:00", "13:00")),
        (
            _make_downstream(freshness_options={"jobs.up": {"incremental": False}}),
            _make_upstreams(None, None),
            None,
            None,
            False,
            ("12:00", "13:00"),
        ),
        (_make_downstream(), _make_upstreams(None, None), None, None, False, "not_ready"),
        (
            _make_downstream(),
            _make_upstreams(None, None),
            None,
            "2026-04-22T10:30:00Z",
            False,
            "not_ready",
        ),
        (
            _make_downstream(
                interval={"start": "2026-04-22T07:00:00Z", "end": "2026-04-22T11:30:00Z"}
            ),
            _make_upstreams(),
            None,
            None,
            False,
            ("07:00", "11:00"),
        ),
        (
            _make_downstream(
                interval={"start": "2026-04-22T07:00:00Z", "end": "2026-04-22T11:00:00Z"}
            ),
            _make_upstreams(),
            "11:00",
            None,
            False,
            "covered",
        ),
        (_make_downstream(), _make_upstreams(None, None), "13:00", None, True, "covered"),
        (_make_downstream("every:1h"), _make_upstreams(), "13:00", None, True, "covered"),
        (
            _make_downstream("every:1h"),
            _make_upstreams("13:20"),
            "13:00",
            None,
            False,
            ("13:00", "13:20"),
        ),
        (_make_downstream(), _make_upstreams("12:20"), "11:00", None, False, ("11:00", "12:00")),
        (_make_downstream(), _make_upstreams("12:20"), "12:00", None, False, "not_ready"),
        (_make_downstream(), _make_upstreams(None, None), "11:00", None, False, "not_ready"),
        (_make_downstream(), _make_upstreams("13:00", "12:00"), "11:00", None, False, "not_ready"),
        (
            _make_downstream("schedule:0 0 * * *", interval={"start": "2026-04-20T00:00:00Z"}),
            _make_upstreams(),
            None,
            None,
            False,
            "not_ready",
        ),
        (
            _make_downstream(
                interval={"start": "2026-04-22T05:00:00Z", "end": "2026-04-22T08:00:00Z"}
            ),
            _make_upstreams(),
            None,
            None,
            False,
            ("05:00", "08:00"),
        ),
        (
            _make_downstream(),
            {
                "jobs.up": (
                    _make_bounded_upstream("every:1h", "2026-04-22T12:20:00Z"),
                    "12:20",
                    "09:20",
                )
            },
            "11:00",
            None,
            False,
            ("11:00", "13:00"),
        ),
        (
            _make_downstream("manual:jobs.dn"),
            _make_upstreams(None, None),
            None,
            None,
            False,
            ("13:20", "13:20"),
        ),
        # only incremental upstreams on `schedule` or `every` set the first start or hold the job
        (
            _make_downstream(
                upstreams=("jobs.up", "jobs.up2"),
                freshness_options={"jobs.up2": {"incremental": False}},
            ),
            {"jobs.up": (_EVERY_UP, "13:00", "10:20"), "jobs.up2": (_UP_2, "13:00", "08:40")},
            None,
            None,
            False,
            ("10:00", "13:00"),
        ),
        (
            _make_downstream(
                upstreams=("jobs.up", "jobs.up2"),
                freshness_options={"jobs.up2": {"incremental": False}},
            ),
            {"jobs.up": (_EVERY_UP, "13:00", "09:20"), "jobs.up2": (_UP_2, "13:00", "12:00")},
            "11:00",
            None,
            False,
            ("11:00", "13:00"),
        ),
        (
            _make_downstream(freshness_options={"jobs.up": {"max_stale_intervals": 1}}),
            _make_upstreams(None, None),
            None,
            None,
            False,
            ("12:00", "13:00"),
        ),
        (
            _make_downstream(upstreams=("jobs.up2",)),
            {"jobs.up2": (_MANUAL_UP_2, None, None)},
            None,
            None,
            False,
            ("12:00", "13:00"),
        ),
        (
            _make_downstream(upstreams=("jobs.up", "jobs.up2")),
            {"jobs.up": (_EVERY_UP, "13:00", "10:20"), "jobs.up2": (_UP_2, None, None)},
            None,
            None,
            False,
            "not_ready",
        ),
        # a job run can start or end at the data start of an upstream
        (
            _make_downstream(),
            _make_upstreams("13:00", "11:00"),
            "11:00",
            None,
            False,
            ("11:00", "13:00"),
        ),
        (
            _make_downstream(interval={"start": "2026-04-22T07:00:00Z"}),
            _make_upstreams("12:20", "12:00"),
            None,
            None,
            False,
            ("07:00", "12:00"),
        ),
        # the explicit start applies only to a job without a watermark
        (
            _make_downstream(),
            _make_upstreams(),
            "11:00",
            "2026-04-22T08:00:00Z",
            False,
            ("11:00", "13:00"),
        ),
        (_make_downstream(), _make_upstreams(), None, "2026-04-22T13:10:00Z", False, "covered"),
        (_make_downstream(), _make_upstreams(None, None), "13:00", None, True, "covered"),
        # a job runs when its last job run does not cover its last tick or period
        (_make_downstream(), _make_upstreams(), "12:00", None, True, ("12:00", "13:00")),
        (_make_downstream(), _make_upstreams(), None, None, True, ("09:00", "13:00")),
        (
            _make_downstream("every:1h"),
            _make_upstreams("13:20"),
            "12:20",
            None,
            True,
            ("12:20", "13:20"),
        ),
        (_make_downstream("every:1h", upstreams=()), {}, None, None, False, ("12:20", "13:20")),
    ],
    ids=[
        "continues-at-watermark",
        "explicit-start-snapped",
        "explicit-start-wins-over-declared",
        "block-job-ignores-explicit-start",
        "declared-start-snapped",
        "upstream-data-start-snapped",
        "earliest-upstream-data-start",
        "natural-window-without-upstreams",
        "upstream-read-whole-natural-window",
        "waits-for-upstream-data",
        "explicit-start-waits-for-upstream-data",
        "clamped-to-declared-end",
        "past-declared-end",
        "tick-covered",
        "every-tick-covered",
        "every-manual-run-under-a-period",
        "limited-to-upstream-data",
        "limit-leaves-nothing",
        "upstream-without-watermark",
        "upstream-rebuilt-after-watermark",
        "run-ends-before-upstream-data",
        "declared-end-before-upstream-data-runs",
        "past-end-upstream-does-not-limit",
        "event-job-point-interval",
        "upstream-read-whole-data-start-ignored",
        "rebuilt-upstream-read-whole-ignored",
        "tolerated-upstream-natural-window",
        "event-upstream-does-not-hold",
        "waits-for-one-of-two-upstreams",
        "watermark-at-upstream-data-start",
        "run-ends-at-upstream-data-start",
        "watermark-wins-over-explicit-start",
        "explicit-start-after-last-tick",
        "watermark-at-last-tick-covered",
        "tick-not-covered",
        "first-tick-never-covered",
        "every-tick-one-period-after-watermark",
        "every-first-run-natural-window",
    ],
)
def test_resolve_job_run_interval(
    downstream: TJobDefinition,
    upstreams: Dict[str, Tuple[TJobDefinition, Optional[str], Optional[str]]],
    watermark: Optional[str],
    explicit_start: Optional[str],
    skip_if_covered: bool,
    expected: Any,
) -> None:
    """At 13:20 a job resolves the interval of its job run, or the skip and its reasons."""
    all_jobs = {"jobs.dn": downstream, **{ref: up[0] for ref, up in upstreams.items()}}
    resolution = resolve_job_run_interval(
        downstream,
        all_jobs,
        _parse_time("13:20"),
        _parse_time(watermark) if watermark else None,
        _get_upstream_times(upstreams, data_start=False),
        _get_upstream_times(upstreams, data_start=True),
        explicit_start=explicit_start,
        skip_if_covered=skip_if_covered,
    )
    if isinstance(expected, tuple):
        assert resolution.interval == (_parse_time(expected[0]), _parse_time(expected[1]))
        assert resolution.skip is None
    else:
        assert resolution.interval is None
        assert resolution.skip == expected
        assert resolution.reasons


@pytest.mark.parametrize(
    "downstream,upstreams,interval,started_without_watermark,watermark,explicit_start,reason",
    [
        (_make_downstream(), _make_upstreams(), ("11:00", "12:00"), False, "11:00", None, None),
        (
            _make_downstream(),
            _make_upstreams(),
            ("11:00", "12:00"),
            False,
            "12:00",
            None,
            "the watermark moved",
        ),
        (
            _make_downstream(),
            _make_upstreams(),
            ("11:00", "12:00"),
            False,
            None,
            None,
            "the job has no watermark",
        ),
        (
            _make_downstream(),
            _make_upstreams(),
            ("11:00", "12:00"),
            True,
            "12:00",
            None,
            "got the watermark",
        ),
        (
            _make_downstream(),
            _make_upstreams(None, None),
            ("11:00", "12:00"),
            False,
            "11:00",
            None,
            "upstream jobs.up has no watermark",
        ),
        (
            _make_downstream(),
            _make_upstreams("11:30"),
            ("11:00", "12:00"),
            False,
            "11:00",
            None,
            "upstream jobs.up processed data up to",
        ),
        (
            _make_downstream(),
            {
                "jobs.up": (
                    _make_bounded_upstream("every:1h", "2026-04-22T11:30:00Z"),
                    "11:30",
                    "09:20",
                )
            },
            ("11:00", "12:00"),
            False,
            "11:00",
            None,
            None,
        ),
        (
            _make_downstream(freshness_options={"jobs.up": {"incremental": False}}),
            _make_upstreams(None, None),
            ("11:00", "12:00"),
            False,
            "11:00",
            None,
            None,
        ),
        (
            _make_downstream(),
            _make_upstreams("13:00", "11:30"),
            ("11:00", "12:00"),
            False,
            "11:00",
            None,
            "after the watermark",
        ),
        (
            _make_downstream(),
            _make_upstreams("13:00", "10:30"),
            ("09:00", "10:00"),
            True,
            None,
            None,
            "after the interval",
        ),
        (
            _make_downstream(
                interval={"start": "2026-04-22T09:00:00Z", "end": "2026-04-22T10:00:00Z"}
            ),
            _make_upstreams("13:00", "10:30"),
            ("09:00", "10:00"),
            True,
            None,
            None,
            None,
        ),
        (
            _make_downstream(),
            _make_upstreams("13:00", "08:20"),
            ("09:00", "12:00"),
            True,
            None,
            None,
            "before the interval",
        ),
        (
            _make_downstream(interval={"start": "2026-04-22T09:00:00Z"}),
            _make_upstreams("13:00", "08:20"),
            ("09:00", "12:00"),
            True,
            None,
            None,
            None,
        ),
        (
            _make_downstream(),
            _make_upstreams("13:00", "08:20"),
            ("09:00", "12:00"),
            True,
            None,
            "2026-04-22T09:00:00Z",
            None,
        ),
        (
            _make_downstream("manual:jobs.dn"),
            _make_upstreams(None, None),
            ("11:00", "11:00"),
            False,
            None,
            None,
            None,
        ),
        (
            _make_downstream(freshness_options={"jobs.up": {"max_stale_intervals": 1}}),
            _make_upstreams(None, None),
            ("11:00", "12:00"),
            False,
            "11:00",
            None,
            None,
        ),
        # strict checks: an upstream watermark or data start at a bound keeps the retry
        (
            _make_downstream(),
            _make_upstreams("12:00"),
            ("11:00", "12:00"),
            False,
            "11:00",
            None,
            None,
        ),
        (
            _make_downstream(),
            _make_upstreams("13:00", "11:00"),
            ("11:00", "12:00"),
            False,
            "11:00",
            None,
            None,
        ),
        (
            _make_downstream(interval={"start": "2026-04-22T09:00:00Z"}),
            _make_upstreams("13:00", "10:00"),
            ("09:00", "10:00"),
            True,
            None,
            None,
            None,
        ),
        # a `block` job ignores the explicit start: an earlier upstream data start aborts its retry
        (
            _make_downstream(refresh_propagation="block"),
            _make_upstreams("13:00", "08:20"),
            ("09:00", "12:00"),
            True,
            None,
            "2026-04-22T09:00:00Z",
            "before the interval",
        ),
    ],
    ids=[
        "retries",
        "watermark-moved",
        "watermark-cleared",
        "job-got-watermark-after-run-without-one",
        "upstream-without-watermark",
        "upstream-behind",
        "past-end-upstream-retries",
        "upstream-read-whole-retries",
        "upstream-rebuilt-after-watermark",
        "run-without-watermark-ends-before-upstream-data",
        "declared-end-before-upstream-data-retries",
        "run-without-watermark-upstream-rebuilt-earlier",
        "run-without-watermark-declared-start-retries",
        "run-without-watermark-explicit-start-retries",
        "event-job-retries",
        "tolerated-upstream-retries",
        "upstream-at-interval-end-retries",
        "upstream-data-start-at-watermark-retries",
        "run-without-watermark-ends-at-upstream-data-start-retries",
        "block-run-without-watermark-explicit-start-not-kept",
    ],
)
def test_get_retry_abort_reason(
    downstream: TJobDefinition,
    upstreams: Dict[str, Tuple[TJobDefinition, Optional[str], Optional[str]]],
    interval: Tuple[str, str],
    started_without_watermark: bool,
    watermark: Optional[str],
    explicit_start: Optional[str],
    reason: Optional[str],
) -> None:
    """A retry repeats the failed interval while that interval is still next for the job and the
    upstream jobs still have its data. A run with a watermark started at it."""
    all_jobs = {"jobs.dn": downstream, **{ref: up[0] for ref, up in upstreams.items()}}
    abort_reason = get_retry_abort_reason(
        downstream,
        all_jobs,
        TTimeInterval(_parse_time(interval[0]), _parse_time(interval[1])),
        None if started_without_watermark else _parse_time(interval[0]),
        _parse_time(watermark) if watermark else None,
        _get_upstream_times(upstreams, data_start=False),
        _get_upstream_times(upstreams, data_start=True),
        explicit_start=explicit_start,
    )
    if reason is None:
        assert abort_reason is None
    else:
        assert abort_reason is not None and reason in abort_reason
