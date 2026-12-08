"""Tests for run-based upstream freshness checks (`check_all_upstream_run_fresh`)."""

from datetime import datetime, timedelta, timezone  # noqa: I251
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pytest

from dlt.common.interval import lag_cron

from dlt._workspace.deployment.interval import check_all_upstream_run_fresh
from dlt._workspace.deployment.typing import (
    TFreshnessConstraint,
    TFreshnessOptions,
    TIntervalSpec,
    TJobDefinition,
    TJobType,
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
