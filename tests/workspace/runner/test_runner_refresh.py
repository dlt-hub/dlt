"""Tests for runner refresh-signal wiring (`_on_non_interval_success` and friends)."""

import json
from datetime import datetime, timedelta
from functools import partial
from typing import Any, Callable, Dict, Iterator, List, Optional, Set, Tuple

import pytest

from dlt.common.interval import lag_cron
from dlt.common.time import ensure_datetime_in_tz
from dlt._workspace.deployment._retry_helpers import normalize_retry
from dlt._workspace.deployment.typing import (
    TFreshnessConstraint,
    TFreshnessOptions,
    TJobDefinition,
    TRefreshPolicy,
    TRetryContext,
    TTrigger,
)

from tests.workspace.manifest_utils import make_job
from tests.workspace.runner._runner import runner as runner_mod
from tests.workspace.runner._runner.freshness_store import DuckDBJobFreshnessStore
from tests.workspace.runner._runner.run_store import TJobRun, TJobRunStatus


def _parse_time(s: str) -> datetime:
    return ensure_datetime_in_tz(s)


def _make_manual_job(
    ref: str,
    freshness: Optional[List[str]] = None,
    refresh_propagation: Optional[TRefreshPolicy] = None,
) -> TJobDefinition:
    optional: Dict[str, Any] = {
        "freshness": freshness,
        "refresh_propagation": refresh_propagation,
    }
    return make_job(
        ref,
        module="m",
        function="f",
        triggers=[f"manual:{ref}"],
        concurrency=None,
        **{k: v for k, v in optional.items() if v is not None},
    )


def _make_run_record(
    job_ref: str,
    started_at: datetime,
    interval_start: Optional[datetime] = None,
    interval_end: Optional[datetime] = None,
) -> TJobRun:
    rec: TJobRun = {
        "run_id": "rid",
        "job_ref": job_ref,
        "trigger": f"manual:{job_ref}",
        "scheduled_at": started_at,
        "started_at": started_at,
        "status": "completed",
    }
    if interval_start is not None:
        rec["interval_start"] = interval_start
    if interval_end is not None:
        rec["interval_end"] = interval_end
    return rec


@pytest.fixture
def runner_state() -> Iterator[Dict[str, TJobDefinition]]:
    """Set up module-level runner state for unit tests; restore on teardown."""
    from tests.workspace.runner._runner.run_store import DuckDBJobRunsStore

    saved_freshness = runner_mod._freshness_store
    saved_runs = runner_mod._runs_store
    saved_jobs = runner_mod._all_jobs_map
    saved_processes = runner_mod._processes
    saved_run_ids = runner_mod._running_run_ids
    saved_retries = runner_mod._pending_retries
    saved_attempts = runner_mod._retry_attempts
    saved_refreshed_first_runs = runner_mod._refreshed_first_runs
    saved_retry_contexts = runner_mod._retry_contexts
    saved_run_numbers = runner_mod._run_numbers
    runner_mod._freshness_store = DuckDBJobFreshnessStore()
    runner_mod._runs_store = DuckDBJobRunsStore()
    runner_mod._all_jobs_map = {}
    runner_mod._processes = {}
    runner_mod._running_run_ids = {}
    runner_mod._pending_retries = {}
    runner_mod._retry_attempts = {}
    runner_mod._refreshed_first_runs = set()
    runner_mod._retry_contexts = {}
    runner_mod._run_numbers = {}
    try:
        yield runner_mod._all_jobs_map
    finally:
        runner_mod._freshness_store.close()
        runner_mod._runs_store.close()
        runner_mod._freshness_store = saved_freshness
        runner_mod._runs_store = saved_runs
        runner_mod._all_jobs_map = saved_jobs
        runner_mod._processes = saved_processes
        runner_mod._running_run_ids = saved_run_ids
        runner_mod._pending_retries = saved_retries
        runner_mod._retry_attempts = saved_attempts
        runner_mod._refreshed_first_runs = saved_refreshed_first_runs
        runner_mod._retry_contexts = saved_retry_contexts
        runner_mod._run_numbers = saved_run_numbers


@pytest.mark.parametrize(
    "interval_end,expected",
    [("2024-06-15T12:25:00Z", "2024-06-15T12:25:00Z"), (None, "2024-06-15T12:30:00Z")],
    ids=["interval-end", "started-at-without-interval-end"],
)
def test_prev_completed_run_set_from_interval_end(
    runner_state: Dict[str, TJobDefinition], interval_end: Optional[str], expected: str
) -> None:
    """`interval_end`, else `started_at`, becomes the new `prev_completed_run`, as in the
    runtime, regardless of `interval_start`.

    Using `interval_start` would freeze `prev_completed_run` at the first cron tick
    forever (since the next run's interval_start is computed from prev itself, so
    interval_start == prev).
    """
    runner_state["jobs.a"] = _make_manual_job("jobs.a")
    record = _make_run_record(
        "jobs.a",
        _parse_time("2024-06-15T12:30:00Z"),
        interval_start=_parse_time("2024-06-15T12:00:00Z"),
        interval_end=_parse_time(interval_end) if interval_end else None,
    )
    runner_mod._on_non_interval_success("jobs.a", record)
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.a") == _parse_time(expected)


def test_prev_completed_run_advances_across_consecutive_runs(
    runner_state: Dict[str, TJobDefinition],
) -> None:
    """Regression: with a `schedule:*/2 * * * *` job, prev advances on each run.

    The original bug used `interval_start` for the new prev — and since
    `compute_run_interval(prev_set, now)` returns `(prev, now)`, every subsequent
    run's interval_start equaled the previous prev, freezing the watermark at the
    first cron tick. This made downstream freshness checks fail because the
    upstream's `prev_completed_run` never moved past the first run's tick.
    """
    runner_state["jobs.a"] = _make_manual_job("jobs.a")

    # simulate run 1: started_at in the 23:38 minute, interval_start at the cron tick
    run1_started = _parse_time("2026-04-08T23:38:30Z")
    rec1 = _make_run_record(
        "jobs.a",
        run1_started,
        interval_start=_parse_time("2026-04-08T23:38:00Z"),
    )
    runner_mod._on_non_interval_success("jobs.a", rec1)
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.a") == run1_started

    # simulate run 2: dispatched at 23:40:30. Its interval_start would be the
    # previous prev (23:38:30), but prev should now advance to run 2's started_at.
    run2_started = _parse_time("2026-04-08T23:40:30Z")
    rec2 = _make_run_record(
        "jobs.a",
        run2_started,
        interval_start=run1_started,  # this is what compute_run_interval would produce
    )
    runner_mod._on_non_interval_success("jobs.a", rec2)
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.a") == run2_started

    # simulate run 3 — same pattern
    run3_started = _parse_time("2026-04-08T23:42:30Z")
    rec3 = _make_run_record(
        "jobs.a",
        run3_started,
        interval_start=run2_started,
    )
    runner_mod._on_non_interval_success("jobs.a", rec3)
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.a") == run3_started


def test_no_run_record_is_noop(runner_state: Dict[str, TJobDefinition]) -> None:
    """Missing run record leaves the freshness store untouched."""
    runner_state["jobs.a"] = _make_manual_job("jobs.a")
    runner_mod._on_non_interval_success("jobs.a", None)
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.a") is None


def test_set_prev_completed_run_is_monotonic(
    runner_state: Dict[str, TJobDefinition],
) -> None:
    """Out-of-order completions cannot move the watermark backward.

    Two concurrent runs of the same script can complete out of order
    (e.g. an older interactive instance finishing after a newer one).
    Only the strictly-greater value should win.
    """
    runner_state["jobs.a"] = _make_manual_job("jobs.a")
    later = _parse_time("2026-04-08T23:42:00Z")
    earlier = _parse_time("2026-04-08T23:38:00Z")

    # the later watermark wins even though it's set first
    runner_mod._freshness_store.set_prev_completed_run("jobs.a", later)
    runner_mod._freshness_store.set_prev_completed_run("jobs.a", earlier)
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.a") == later

    # explicit clears bypass the monotonic guard
    runner_mod._freshness_store.clear_prev_completed_run("jobs.a")
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.a") is None
    runner_mod._freshness_store.set_prev_completed_run("jobs.a", earlier)
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.a") == earlier


def _make_interval_job(ref: str) -> TJobDefinition:
    """An interval-store-eligible job (parallel interval mode)."""
    job = _make_manual_job(ref)
    job["interval"] = {"start": "2024-01-01T00:00:00Z", "mode": "parallel"}
    job["incremental_mode"] = "interval"
    job["triggers"] = [TTrigger("schedule:0 * * * *")]
    return job


def test_cascade_clears_target_and_transitive_downstream(
    runner_state: Dict[str, TJobDefinition],
) -> None:
    """--refresh on the seed job clears prev_completed_run for the seed and all transitive downstream."""
    runner_state["jobs.a"] = _make_manual_job("jobs.a")
    runner_state["jobs.b"] = _make_manual_job("jobs.b", freshness=["job.is_fresh:jobs.a"])
    runner_state["jobs.c"] = _make_manual_job("jobs.c", freshness=["job.is_fresh:jobs.b"])
    runner_state["jobs.d"] = _make_manual_job("jobs.d", freshness=["job.is_fresh:jobs.c"])
    seed_ts = _parse_time("2024-06-01T00:00:00Z")
    for ref in ("jobs.a", "jobs.b", "jobs.c", "jobs.d"):
        runner_mod._freshness_store.set_prev_completed_run(ref, seed_ts)

    warnings: List[str] = []
    runner_mod._eager_refresh_cascade(
        [(runner_state["jobs.a"], TTrigger("manual:jobs.a"))],
        warn=warnings.append,
    )

    assert warnings == []
    for ref in ("jobs.a", "jobs.b", "jobs.c", "jobs.d"):
        assert runner_mod._freshness_store.get_prev_completed_run(ref) is None, ref


def test_cascade_walks_through_interval_store_jobs_in_downstream(
    runner_state: Dict[str, TJobDefinition],
) -> None:
    """The cascade walks through interval-store jobs in the downstream.

    Severing at interval-store jobs is not implemented on the runtime.
    """
    runner_state["jobs.a"] = _make_manual_job("jobs.a")
    # b is an interval-store job (parallel interval mode)
    runner_state["jobs.b"] = _make_interval_job("jobs.b")
    runner_state["jobs.b"]["freshness"] = [TFreshnessConstraint("job.is_fresh:jobs.a")]
    runner_state["jobs.c"] = _make_manual_job("jobs.c", freshness=["job.is_fresh:jobs.b"])
    seed_ts = _parse_time("2024-06-01T00:00:00Z")
    runner_mod._freshness_store.set_prev_completed_run("jobs.a", seed_ts)
    runner_mod._freshness_store.set_prev_completed_run("jobs.b", seed_ts)
    runner_mod._freshness_store.set_prev_completed_run("jobs.c", seed_ts)

    runner_mod._eager_refresh_cascade(
        [(runner_state["jobs.a"], TTrigger("manual:jobs.a"))],
        warn=lambda _m: None,
    )

    # the whole downstream is cleared, including the interval-store job
    for ref in ("jobs.a", "jobs.b", "jobs.c"):
        assert runner_mod._freshness_store.get_prev_completed_run(ref) is None, ref


def test_cascade_skips_interval_store_seed(
    runner_state: Dict[str, TJobDefinition],
) -> None:
    """Interval-store jobs as the seed are silently skipped (no cascade, no warning)."""
    runner_state["jobs.a"] = _make_interval_job("jobs.a")
    runner_state["jobs.b"] = _make_manual_job("jobs.b", freshness=["job.is_fresh:jobs.a"])
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.b", _parse_time("2024-06-01T00:00:00Z")
    )

    warnings: List[str] = []
    runner_mod._eager_refresh_cascade(
        [(runner_state["jobs.a"], TTrigger("schedule:0 * * * *"))],
        warn=warnings.append,
    )

    assert warnings == []
    # b should be untouched because the seed (interval-store) is silently skipped
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.b") == _parse_time(
        "2024-06-01T00:00:00Z"
    )


@pytest.mark.parametrize(
    "jd_patch,expected_mode",
    [
        ({}, None),  # not set in manifest → entry_point gets no mode key
        ({"incremental_mode": "interval"}, "interval"),
        ({"incremental_mode": "pipeline"}, "pipeline"),
        ({"auto_refresh_pipeline_mode": "drop_sources"}, None),
    ],
    ids=["unset", "mode-interval", "mode-pipeline", "auto-refresh-mode"],
)
def test_incremental_mode_propagates_to_entry_point(
    runner_state: Dict[str, TJobDefinition],
    jd_patch: Dict[str, Any],
    expected_mode: Any,
) -> None:
    """`_start_job` propagates incremental mode into the entry_point."""
    job_def = _make_manual_job("jobs.a")
    job_def.update(jd_patch)  # type: ignore[typeddict-item]
    runner_state["jobs.a"] = job_def

    # call _start_job's entry_point construction logic by stubbing JobProcess so
    # we don't actually fork. We capture the entry_point JSON via the cmd argument.
    captured_cmds: List[List[str]] = []

    class _FakeProc:
        DEFAULT_GRACE_PERIOD = 30.0
        is_alive_value = True

        def __init__(self, job_ref: str, cmd: List[str], grace_period: float = 30.0) -> None:
            self.job_ref = job_ref
            self.cmd = cmd
            captured_cmds.append(cmd)

        def start(self) -> None:
            pass

        def is_alive(self) -> bool:
            return False

    import tests.workspace.runner._runner.runner as runner_mod_inner

    saved_cls = runner_mod_inner.JobProcess
    runner_mod_inner.JobProcess = _FakeProc  # type: ignore[misc,assignment]
    try:
        runner_mod._start_job(job_def, TTrigger("manual:jobs.a"), port_counter=[8000])
    finally:
        runner_mod_inner.JobProcess = saved_cls  # type: ignore[misc]

    assert captured_cmds, "expected _start_job to spawn a (fake) process"
    # entry_point JSON is the value following "--entry-point" in the cmd
    cmd = captured_cmds[0]
    ep_idx = cmd.index("--entry-point") + 1
    import json as _json

    ep = _json.loads(cmd[ep_idx])
    assert ep.get("incremental_mode") == expected_mode
    # the runner launches on the installed dlt, which reads the mode and not the old flag
    assert "allow_external_schedulers" not in ep
    # auto_refresh_pipeline_mode passes through verbatim when present
    assert ep.get("auto_refresh_pipeline_mode") == jd_patch.get("auto_refresh_pipeline_mode")
    # interval should be set since this is a non-interval job dispatched manually
    assert "interval_start" in ep
    assert "interval_end" in ep


@pytest.mark.parametrize(
    "freshness_options,last_status,reason_frag",
    [
        (None, "completed", None),
        (None, "failed", "latest run failed"),
        ({"stale_on_failed": False}, "failed", None),
        ({"stale_on_failed": False}, "running", "run in progress"),
        ({"stale_when_running": False}, "running", None),
    ],
    ids=[
        "completed",
        "failed-blocks",
        "failed-tolerated",
        "running-blocks-when-failed-tolerated",
        "running-tolerated",
    ],
)
def test_run_freshness_uses_latest_run_status_and_options(
    runner_state: Dict[str, TJobDefinition],
    freshness_options: Optional[TFreshnessOptions],
    last_status: TJobRunStatus,
    reason_frag: Optional[str],
) -> None:
    runner_state["jobs.up"] = _make_manual_job("jobs.up")
    down = _make_manual_job("jobs.down", freshness=["job.is_fresh:jobs.up"])
    if freshness_options is not None:
        down["freshness_options"] = {"jobs.up": freshness_options}
    runner_state["jobs.down"] = down
    # an earlier success set the watermark, the latest run has `last_status`
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.up", _parse_time("2024-06-15T12:00:00Z")
    )
    latest = _make_run_record("jobs.up", _parse_time("2024-06-15T13:00:00Z"))
    latest["status"] = last_status
    runner_mod._runs_store.create_run(latest)

    reasons = runner_mod._check_run_freshness_for(down)
    if reason_frag is None:
        assert reasons == []
    else:
        assert len(reasons) == 1
        assert reason_frag in reasons[0]


def test_cascade_skipped_when_seed_blocked_by_freshness(
    runner_state: Dict[str, TJobDefinition],
) -> None:
    """Seed whose own freshness check would fail is skipped with a warning, no clearing."""
    # b has freshness on a, but a has prev_completed_run = None → b's freshness fails
    runner_state["jobs.a"] = _make_manual_job("jobs.a")
    runner_state["jobs.b"] = _make_manual_job("jobs.b", freshness=["job.is_fresh:jobs.a"])
    runner_state["jobs.c"] = _make_manual_job("jobs.c", freshness=["job.is_fresh:jobs.b"])
    # a has no prev_completed_run → b's pre-flight check fails
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.b", _parse_time("2024-06-01T00:00:00Z")
    )
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.c", _parse_time("2024-06-01T00:00:00Z")
    )

    warnings: List[str] = []
    runner_mod._eager_refresh_cascade(
        [(runner_state["jobs.b"], TTrigger("manual:jobs.b"))],
        warn=warnings.append,
    )

    assert len(warnings) == 1
    assert "skipped" in warnings[0]
    # b and c are NOT cleared because the seed pre-flight failed
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.b") == _parse_time(
        "2024-06-01T00:00:00Z"
    )
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.c") == _parse_time(
        "2024-06-01T00:00:00Z"
    )


@pytest.fixture
def stubbed_job_process() -> Iterator[List[List[str]]]:
    """Replace `JobProcess` with a fake that captures cmd args without forking."""
    captured_cmds: List[List[str]] = []

    class _FakeProc:
        DEFAULT_GRACE_PERIOD = 30.0

        def __init__(self, job_ref: str, cmd: List[str], grace_period: float = 30.0) -> None:
            self.job_ref = job_ref
            self.cmd = cmd
            captured_cmds.append(cmd)

        def start(self) -> None:
            pass

        def is_alive(self) -> bool:
            return False

    saved_cls = runner_mod.JobProcess
    runner_mod.JobProcess = _FakeProc  # type: ignore[misc,assignment]
    try:
        yield captured_cmds
    finally:
        runner_mod.JobProcess = saved_cls  # type: ignore[misc]


def _make_policy_root_graph(policy: TRefreshPolicy) -> Dict[str, TJobDefinition]:
    return {
        "jobs.a": _make_manual_job("jobs.a", refresh_propagation=policy),
        "jobs.b": _make_manual_job("jobs.b", freshness=["job.is_fresh:jobs.a"]),
    }


def _make_policy_in_chain_graph(policy: TRefreshPolicy) -> Dict[str, TJobDefinition]:
    return {
        "jobs.a": _make_manual_job("jobs.a"),
        "jobs.b": _make_manual_job("jobs.b", freshness=["job.is_fresh:jobs.a"]),
        "jobs.c": _make_manual_job(
            "jobs.c", freshness=["job.is_fresh:jobs.b"], refresh_propagation=policy
        ),
        "jobs.d": _make_manual_job("jobs.d", freshness=["job.is_fresh:jobs.c"]),
    }


def _make_block_in_diamond_graph() -> Dict[str, TJobDefinition]:
    return {
        "jobs.a": _make_manual_job("jobs.a"),
        "jobs.b": _make_manual_job("jobs.b", freshness=["job.is_fresh:jobs.a"]),
        "jobs.c": _make_manual_job(
            "jobs.c", freshness=["job.is_fresh:jobs.a"], refresh_propagation="block"
        ),
        "jobs.d": _make_manual_job(
            "jobs.d", freshness=["job.is_fresh:jobs.b", "job.is_fresh:jobs.c"]
        ),
    }


@pytest.mark.parametrize(
    "graph_factory,seed_root,expected_cleared,expected_warn_substr",
    [
        # block on root: warning, no clears (block wins)
        (partial(_make_policy_root_graph, "block"), "jobs.a", set(), "block"),
        # skip on root: cleared like auto, together with its downstream
        (partial(_make_policy_root_graph, "skip"), "jobs.a", {"jobs.a", "jobs.b"}, None),
        # block in chain: a and b cleared, c (block) and d (unreachable) untouched
        (partial(_make_policy_in_chain_graph, "block"), "jobs.a", {"jobs.a", "jobs.b"}, None),
        # skip in chain: c is cleared like auto, the cascade goes on to d
        (
            partial(_make_policy_in_chain_graph, "skip"),
            "jobs.a",
            {"jobs.a", "jobs.b", "jobs.c", "jobs.d"},
            None,
        ),
        # block in diamond: d still reached via the auto branch
        (_make_block_in_diamond_graph, "jobs.a", {"jobs.a", "jobs.b", "jobs.d"}, None),
    ],
    ids=["block-on-root", "skip-on-root", "block-in-chain", "skip-in-chain", "block-in-diamond"],
)
def test_eager_cascade_block_and_skip_semantics(
    runner_state: Dict[str, TJobDefinition],
    graph_factory: Callable[[], Dict[str, TJobDefinition]],
    seed_root: str,
    expected_cleared: Set[str],
    expected_warn_substr: Optional[str],
) -> None:
    """`_eager_refresh_cascade` honors `block` and `skip` policies on roots and mid-walk."""
    graph = graph_factory()
    runner_state.update(graph)
    seed_ts = _parse_time("2024-06-01T00:00:00Z")
    for ref in graph:
        runner_mod._freshness_store.set_prev_completed_run(ref, seed_ts)

    warnings: List[str] = []
    runner_mod._eager_refresh_cascade(
        [(graph[seed_root], TTrigger(f"manual:{seed_root}"))],
        warn=warnings.append,
    )

    if expected_warn_substr is None:
        assert warnings == []
    else:
        assert len(warnings) == 1
        assert expected_warn_substr in warnings[0]
    for ref in graph:
        actual = runner_mod._freshness_store.get_prev_completed_run(ref)
        if ref in expected_cleared:
            assert actual is None, f"{ref} should have been cleared"
        else:
            assert actual == seed_ts, f"{ref} should have been left alone"


def _make_always_chain_graph() -> Dict[str, TJobDefinition]:
    return {
        "jobs.a": _make_manual_job("jobs.a", refresh_propagation="always"),
        "jobs.b": _make_manual_job("jobs.b", freshness=["job.is_fresh:jobs.a"]),
        "jobs.c": _make_manual_job("jobs.c", freshness=["job.is_fresh:jobs.b"]),
    }


def _make_always_then_block_graph() -> Dict[str, TJobDefinition]:
    return {
        "jobs.a": _make_manual_job("jobs.a", refresh_propagation="always"),
        "jobs.b": _make_manual_job(
            "jobs.b", freshness=["job.is_fresh:jobs.a"], refresh_propagation="block"
        ),
    }


def _make_auto_chain_graph() -> Dict[str, TJobDefinition]:
    return {
        "jobs.a": _make_manual_job("jobs.a"),
        "jobs.b": _make_manual_job("jobs.b", freshness=["job.is_fresh:jobs.a"]),
    }


@pytest.mark.parametrize(
    "graph_factory,start_ref,expected_cleared",
    [
        # always upstream clears itself and its transitive downstream at start
        (_make_always_chain_graph, "jobs.a", {"jobs.a", "jobs.b", "jobs.c"}),
        # always upstream + block downstream: block wins, b untouched
        (_make_always_then_block_graph, "jobs.a", {"jobs.a"}),
        # auto upstream is transparent — no cascade fires at start
        (_make_auto_chain_graph, "jobs.a", set()),
    ],
    ids=["always-chain", "always-then-block", "auto-no-cascade"],
)
def test_start_job_policy_cascade(
    runner_state: Dict[str, TJobDefinition],
    stubbed_job_process: List[List[str]],
    graph_factory: Callable[[], Dict[str, TJobDefinition]],
    start_ref: str,
    expected_cleared: Set[str],
) -> None:
    """A start of an `always` job clears the job and its refresh cascade, as the runtime does."""
    graph = graph_factory()
    runner_state.update(graph)
    seed_ts = _parse_time("2024-06-01T00:00:00Z")
    for ref in graph:
        runner_mod._freshness_store.set_prev_completed_run(ref, seed_ts)

    assert runner_mod._try_start_job(
        graph[start_ref],
        TTrigger(f"manual:{start_ref}"),
        port_counter=[8000],
    )

    for ref in graph:
        actual = runner_mod._freshness_store.get_prev_completed_run(ref)
        if ref in expected_cleared:
            assert actual is None, f"{ref} should have been cleared by cascade"
        else:
            assert actual == seed_ts, f"{ref} should have been left alone"


def test_pokemon_chain_settles_after_one_cascade(
    runner_state: Dict[str, TJobDefinition],
    stubbed_job_process: List[List[str]],
) -> None:
    """Regression: `always → auto → auto` chain must not re-fire on each completion.

    Reproduces the `pokemon_pipeline.py` bug where the OLD completion-time
    `auto + was_refresh` propagation kept clearing the downstream
    `prev_completed_run` on every completion of the `always` root, leaving
    the leaf permanently in `refresh=True` state. Under the new
    eager-only design, `_on_non_interval_success` only advances the
    completing job's watermark and never touches downstream — so the
    chain settles after each cascade fires.
    """
    runner_state["jobs.backfill"] = _make_manual_job("jobs.backfill", refresh_propagation="always")
    runner_state["jobs.daily"] = _make_manual_job(
        "jobs.daily", freshness=["job.is_fresh:jobs.backfill"]
    )
    runner_state["jobs.transform"] = _make_manual_job(
        "jobs.transform", freshness=["job.is_fresh:jobs.daily"]
    )

    # cycle 1: backfill starts → cascade clears daily and transform
    runner_mod._try_start_job(
        runner_state["jobs.backfill"],
        TTrigger("manual:jobs.backfill"),
        port_counter=[8000],
    )
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.daily") is None
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.transform") is None

    # backfill completes → only its own watermark advances
    runner_mod._on_non_interval_success(
        "jobs.backfill", _make_run_record("jobs.backfill", _parse_time("2024-06-15T12:00:00Z"))
    )
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.backfill") == _parse_time(
        "2024-06-15T12:00:00Z"
    )
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.daily") is None
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.transform") is None

    # daily runs and completes — its policy is auto, no cascade fires
    runner_mod._start_job(
        runner_state["jobs.daily"],
        TTrigger("manual:jobs.daily"),
        port_counter=[8000],
    )
    runner_mod._on_non_interval_success(
        "jobs.daily", _make_run_record("jobs.daily", _parse_time("2024-06-15T12:05:00Z"))
    )
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.daily") == _parse_time(
        "2024-06-15T12:05:00Z"
    )
    # transform was cleared by the cascade in step 1; daily's auto policy
    # does NOT re-clear it on completion
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.transform") is None

    # transform runs and completes
    runner_mod._start_job(
        runner_state["jobs.transform"],
        TTrigger("manual:jobs.transform"),
        port_counter=[8000],
    )
    runner_mod._on_non_interval_success(
        "jobs.transform",
        _make_run_record("jobs.transform", _parse_time("2024-06-15T12:10:00Z")),
    )
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.transform") == _parse_time(
        "2024-06-15T12:10:00Z"
    )

    # cycle 2: backfill restarts → cascade re-clears daily and transform
    # (this IS expected — every start of an always job re-cascades)
    runner_mod._try_start_job(
        runner_state["jobs.backfill"],
        TTrigger("manual:jobs.backfill"),
        port_counter=[8000],
    )
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.daily") is None
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.transform") is None

    # the regression: under the OLD design, daily completing as a refresh run
    # would re-clear transform via the auto+was_refresh propagation, looping
    # forever. Under the new design, daily's completion only advances daily.
    # Pre-set transform to a known watermark and verify daily's completion
    # leaves it untouched.
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.transform", _parse_time("2024-06-15T13:08:00Z")
    )
    runner_mod._on_non_interval_success(
        "jobs.daily", _make_run_record("jobs.daily", _parse_time("2024-06-15T13:05:00Z"))
    )
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.transform") == _parse_time(
        "2024-06-15T13:08:00Z"
    )


def _make_timed_job(
    ref: str, trigger: str, freshness: Optional[List[str]] = None
) -> TJobDefinition:
    job_def = _make_manual_job(ref, freshness=freshness)
    job_def["triggers"] = [TTrigger(trigger)]
    job_def["default_trigger"] = TTrigger(trigger)
    return job_def


def _start_at(job_def: TJobDefinition, trigger: str, now: str) -> Optional[TJobRun]:
    """Starts `job_def` at `now` and returns its run, `None` when the start skips.

    A tick and a `job.success:` wake-up skip a covered period, a `manual:` run does not.
    """
    started = runner_mod._try_start_job(
        job_def,
        TTrigger(trigger),
        port_counter=[8000],
        skip_if_covered=not trigger.startswith("manual:"),
        now=_parse_time(now),
    )
    return runner_mod._runs_store.get_last_run(job_def["job_ref"]) if started else None


def _complete(run: Optional[TJobRun], now: Optional[str] = None) -> None:
    """Completes `run` at `now`, the time it started by default, as `_collect_completions` does."""
    assert run is not None
    finished_at = _parse_time(now) if now else run["started_at"]
    runner_mod._runs_store.update_run(run["run_id"], "completed", finished_at=finished_at)
    job_def = runner_mod._all_jobs_map[run["job_ref"]]
    runner_mod._on_run_completed(job_def, run, [8000], finished_at)


def _fail(run: Optional[TJobRun], now: str) -> None:
    assert run is not None
    runner_mod._runs_store.update_run(run["run_id"], "failed", finished_at=_parse_time(now))
    runner_mod._schedule_retry(runner_mod._all_jobs_map[run["job_ref"]], run, _parse_time(now))


def _get_interval(run: Optional[TJobRun]) -> Tuple[str, str]:
    assert run is not None
    return run["interval_start"].strftime("%H:%M"), run["interval_end"].strftime("%H:%M")


def _get_refresh_flag(cmds: List[List[str]], flag: str = "refresh") -> bool:
    """Returns the `refresh` flag, or another `flag`, in the entry point of the last started job."""
    cmd = cmds[-1]
    return json.loads(cmd[cmd.index("--entry-point") + 1])[flag]


def test_cron_job_waits_until_upstream_reaches_its_interval(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """An hourly job fed by an `every:` upstream at :20 runs after the ingest run at 13:20."""
    ingest = runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", "every:1h")
    transform = runner_state["jobs.transform"] = _make_timed_job(
        "jobs.transform", "schedule:0 * * * *", freshness=["job.is_fresh:jobs.ingest"]
    )
    prev = _parse_time("2026-04-22T12:00:00Z")
    runner_mod._freshness_store.set_prev_completed_run("jobs.transform", prev)
    # the ingest data starts at 11:20
    _complete(_start_at(ingest, "every:1h", "2026-04-22T12:20:00Z"))

    # the 13:00 tick finds the ingest fresh, but its data reaches only 12:20
    assert _start_at(transform, "schedule:0 * * * *", "2026-04-22T13:00:00Z") is None
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.transform") == prev

    # the 13:20 ingest reaches 13:00 and its completion starts the transform
    _complete(_start_at(ingest, "every:1h", "2026-04-22T13:20:00Z"))
    run = _start_at(transform, "job.success:jobs.ingest", "2026-04-22T13:25:00Z")
    assert _get_interval(run) == ("12:00", "13:00")
    assert _get_refresh_flag(stubbed_job_process) is False
    _complete(run)
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.transform") == _parse_time(
        "2026-04-22T13:00:00Z"
    )


def test_first_run_starts_at_upstream_data_start_and_later_data_start_holds_job(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """A downstream job without a watermark starts at the data start of its upstream. After the
    upstream is rebuilt from a later start, the job that kept its watermark waits."""
    ingest = runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", "every:1h")
    transform = runner_state["jobs.transform"] = _make_timed_job(
        "jobs.transform", "schedule:0 * * * *", freshness=["job.is_fresh:jobs.ingest"]
    )
    # waits while the ingest has no data
    assert _start_at(transform, "schedule:0 * * * *", "2026-04-22T12:00:00Z") is None

    # the ingest data starts at 10:20: the first transform run starts at 10:00, not at 12:00
    _complete(_start_at(ingest, "every:1h", "2026-04-22T11:20:00Z"))
    _complete(_start_at(ingest, "every:1h", "2026-04-22T12:20:00Z"))
    run = _start_at(transform, "schedule:0 * * * *", "2026-04-22T13:00:00Z")
    assert _get_interval(run) == ("10:00", "12:00")
    # a first run is not a refresh
    assert _get_refresh_flag(stubbed_job_process) is False
    _complete(run)

    # the ingest is rebuilt from 13:20, after the transform watermark 12:00
    runner_mod._freshness_store.clear_prev_completed_run("jobs.ingest")
    _complete(_start_at(ingest, "every:1h", "2026-04-22T14:20:00Z"))
    _complete(_start_at(ingest, "every:1h", "2026-04-22T15:20:00Z"))
    assert runner_mod._freshness_store.get_data_start("jobs.ingest") == _parse_time(
        "2026-04-22T13:20:00Z"
    )
    assert _start_at(transform, "schedule:0 * * * *", "2026-04-22T16:00:00Z") is None
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.transform") == _parse_time(
        "2026-04-22T12:00:00Z"
    )


def test_refresh_that_cannot_run_clears_nothing(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """A refresh that cannot start a run after the clear, here for an upstream without data, keeps
    every watermark. Once the upstream has data, the refresh clears the watermarks and runs."""
    runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", "every:1h")
    transform = runner_state["jobs.transform"] = _make_timed_job(
        "jobs.transform", "schedule:0 * * * *", freshness=["job.is_fresh:jobs.ingest"]
    )
    runner_state["jobs.report"] = _make_timed_job(
        "jobs.report", "schedule:0 * * * *", freshness=["job.is_fresh:jobs.transform"]
    )
    for ref in ("jobs.transform", "jobs.report"):
        runner_mod._freshness_store.set_prev_completed_run(ref, _parse_time("2026-04-22T12:00:00Z"))
    target = [(transform, TTrigger("manual:jobs.transform"))]
    warnings: List[str] = []

    # with the freshness check skipped, the run still waits for the ingest data
    dispatched = runner_mod._eager_refresh_cascade(
        target, warnings.append, now=_parse_time("2026-04-22T13:00:00Z"), skip_freshness=True
    )
    assert dispatched == []
    assert warnings == ["transform: --refresh skipped (upstream jobs.ingest has no data yet)"]
    for ref in ("jobs.transform", "jobs.report"):
        assert runner_mod._freshness_store.get_prev_completed_run(ref) is not None

    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.ingest",
        _parse_time("2026-04-22T13:00:00Z"),
        data_start=_parse_time("2026-04-22T09:00:00Z"),
    )
    dispatched = runner_mod._eager_refresh_cascade(
        target, warnings.append, now=_parse_time("2026-04-22T13:00:00Z")
    )
    assert dispatched == target
    for ref in ("jobs.transform", "jobs.report"):
        assert runner_mod._freshness_store.get_prev_completed_run(ref) is None
    run = _start_at(transform, "manual:jobs.transform", "2026-04-22T13:00:00Z")
    assert _get_interval(run) == ("09:00", "13:00")


def test_daily_chain_on_later_ticks_keeps_running(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """In a chain of ingest at 02:00, marts at 03:00 and report at 04:00, each job processes the
    days that its upstream has. Marts is a day behind ingest, report is two days behind, and both
    run every day."""
    ingest = runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", "schedule:0 2 * * *")
    marts = runner_state["jobs.marts"] = _make_timed_job(
        "jobs.marts", "schedule:0 3 * * *", freshness=["job.is_fresh:jobs.ingest"]
    )
    report = runner_state["jobs.report"] = _make_timed_job(
        "jobs.report", "schedule:0 4 * * *", freshness=["job.is_fresh:jobs.marts"]
    )
    for ref, prev in (
        ("jobs.ingest", "2026-04-20T02:00:00Z"),
        ("jobs.marts", "2026-04-19T03:00:00Z"),
        ("jobs.report", "2026-04-18T04:00:00Z"),
    ):
        runner_mod._freshness_store.set_prev_completed_run(
            ref, _parse_time(prev), data_start=_parse_time("2026-04-01T00:00:00Z")
        )

    for day in (21, 22, 23):
        _complete(_start_at(ingest, "schedule:0 2 * * *", f"2026-04-{day}T02:00:00Z"))
        run = _start_at(marts, "schedule:0 3 * * *", f"2026-04-{day}T03:00:00Z")
        assert run is not None
        assert (run["interval_start"], run["interval_end"]) == (
            _parse_time(f"2026-04-{day - 2}T03:00:00Z"),
            _parse_time(f"2026-04-{day - 1}T03:00:00Z"),
        )
        _complete(run)
        # marts is a day behind its own tick, but it is fresh: it processed all data of ingest
        run = _start_at(report, "schedule:0 4 * * *", f"2026-04-{day}T04:00:00Z")
        assert run is not None
        assert (run["interval_start"], run["interval_end"]) == (
            _parse_time(f"2026-04-{day - 3}T04:00:00Z"),
            _parse_time(f"2026-04-{day - 2}T04:00:00Z"),
        )
        _complete(run)

    # like a scheduled run, a manual run gets only the ticks that the marts data covers
    _complete(_start_at(ingest, "schedule:0 2 * * *", "2026-04-24T02:00:00Z"))
    _complete(_start_at(marts, "schedule:0 3 * * *", "2026-04-24T03:00:00Z"))
    run = _start_at(report, "manual:jobs.report", "2026-04-24T03:30:00Z")
    assert run is not None
    assert (run["interval_start"], run["interval_end"]) == (
        _parse_time("2026-04-21T04:00:00Z"),
        _parse_time("2026-04-22T04:00:00Z"),
    )
    _complete(run)

    # ingest stops for a day: marts stays behind its expected interval end and report waits
    assert _start_at(marts, "schedule:0 3 * * *", "2026-04-25T03:00:00Z") is None
    assert _start_at(report, "schedule:0 4 * * *", "2026-04-25T04:00:00Z") is None
    assert runner_mod._check_run_freshness_for(report, _parse_time("2026-04-25T04:00:00Z")) == [
        "upstream jobs.marts missing run for 2026-04-24 03:00:00+00:00"
    ]

    # ingest resumes and each job catches up in one run
    _complete(_start_at(ingest, "schedule:0 2 * * *", "2026-04-26T02:00:00Z"))
    run = _start_at(marts, "schedule:0 3 * * *", "2026-04-26T03:00:00Z")
    assert run is not None
    assert run["interval_start"] == _parse_time("2026-04-23T03:00:00Z")
    _complete(run)
    run = _start_at(report, "schedule:0 4 * * *", "2026-04-26T04:00:00Z")
    assert run is not None
    assert (run["interval_start"], run["interval_end"]) == (
        _parse_time("2026-04-22T04:00:00Z"),
        _parse_time("2026-04-24T04:00:00Z"),
    )


def test_every_trigger_job_gets_whole_periods_that_upstream_covered(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """An `every:` job processes only whole periods that its upstream has data for."""
    ingest = runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", "every:1h")
    report = runner_state["jobs.report"] = _make_timed_job(
        "jobs.report", "every:1h", freshness=["job.is_fresh:jobs.ingest"]
    )
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.report", _parse_time("2026-04-22T12:00:00Z")
    )
    _complete(_start_at(ingest, "every:1h", "2026-04-22T12:20:00Z"))

    # its own tick at 13:00 needs data up to 13:00, but the ingest data ends at 12:20
    assert _start_at(report, "every:1h", "2026-04-22T13:00:00Z") is None
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.report") == _parse_time(
        "2026-04-22T12:00:00Z"
    )

    # woken at 13:25 by the 13:20 ingest: one whole period, not [12:00, 13:25)
    _complete(_start_at(ingest, "every:1h", "2026-04-22T13:20:00Z"))
    run = _start_at(report, "job.success:jobs.ingest", "2026-04-22T13:25:00Z")
    assert _get_interval(run) == ("12:00", "13:00")
    _complete(run)
    assert runner_mod._freshness_store.get_prev_completed_run("jobs.report") == _parse_time(
        "2026-04-22T13:00:00Z"
    )

    # woken again at 13:40: less than a period passed since the watermark 13:00
    assert _start_at(report, "job.success:jobs.ingest", "2026-04-22T13:40:00Z") is None

    # the next wake-up keeps the grid of whole periods
    _complete(_start_at(ingest, "every:1h", "2026-04-22T14:20:00Z"))
    run = _start_at(report, "job.success:jobs.ingest", "2026-04-22T14:25:00Z")
    assert _get_interval(run) == ("13:00", "14:00")
    _complete(run)

    # a missed wake-up: the next one catches up with two whole periods
    _complete(_start_at(ingest, "every:1h", "2026-04-22T15:20:00Z"))
    _complete(_start_at(ingest, "every:1h", "2026-04-22T16:20:00Z"))
    run = _start_at(report, "job.success:jobs.ingest", "2026-04-22T16:30:00Z")
    assert _get_interval(run) == ("14:00", "16:00")


def test_job_does_not_wait_for_manual_upstream_or_upstream_read_whole(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """A job whose upstream has no `schedule` or `every` trigger and a job that reads its
    upstream whole do not wait for the upstream data."""
    ingest = runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", "every:1h")
    _complete(_start_at(ingest, "every:1h", "2026-04-22T13:20:00Z"))

    upload = runner_state["jobs.upload"] = _make_manual_job("jobs.upload")
    upload["default_trigger"] = TTrigger("manual:jobs.upload")
    summary = runner_state["jobs.summary"] = _make_timed_job(
        "jobs.summary", "every:1h", freshness=["job.is_fresh:jobs.upload"]
    )
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.summary", _parse_time("2026-04-22T12:00:00Z")
    )
    _complete(_start_at(upload, "manual:jobs.upload", "2026-04-22T12:20:00Z"))
    # an upstream started by hand has no intervals to wait for
    run = _start_at(summary, "every:1h", "2026-04-22T13:00:00Z")
    assert _get_interval(run) == ("12:00", "13:00")

    digest = runner_state["jobs.digest"] = _make_timed_job(
        "jobs.digest", "every:1h", freshness=["job.is_fresh:jobs.ingest"]
    )
    digest["freshness_options"] = {"jobs.ingest": {"max_stale_intervals": 1}}
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.digest", _parse_time("2026-04-22T13:00:00Z")
    )
    # the ingest data ends at 13:20, a job that reads it whole runs on its own tick
    run = _start_at(digest, "every:1h", "2026-04-22T14:00:00Z")
    assert _get_interval(run) == ("13:00", "14:00")


def test_job_waits_for_upstream_that_did_not_reach_its_interval_end(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """A job that reads a bounded upstream in full waits until the upstream processed its data up
    to its `interval.end`, also long after that end."""
    ingest = runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", "every:1h")
    ingest["interval"] = {"start": "2026-04-22T00:00:00Z", "end": "2026-04-22T12:30:00Z"}
    report = runner_state["jobs.report"] = _make_timed_job(
        "jobs.report", "schedule:0 * * * *", freshness=["job.is_fresh:jobs.ingest"]
    )
    report["freshness_options"] = {"jobs.ingest": {"incremental": False}}
    _complete(_start_at(ingest, "every:1h", "2026-04-22T12:00:00Z"))
    assert _start_at(report, "schedule:0 * * * *", "2026-04-22T15:00:00Z") is None

    run = _start_at(ingest, "every:1h", "2026-04-22T15:20:00Z")
    assert _get_interval(run) == ("12:00", "12:30")
    _complete(run)
    assert _start_at(report, "job.success:jobs.ingest", "2026-04-22T15:20:00Z") is not None


@pytest.mark.parametrize(
    "upstream_cron,run_minutes,job_cron",
    [
        # upstream at :30 ends at :10 of the next hour, after the job tick: the job runs on
        # the wake-up at :10, an hour behind
        ("30 * * * *", 40, "0 * * * *"),
        # hourly upstream feeds a job that ticks every 7 minutes: the job skips its ticks and
        # processes the hour on the wake-up at :10
        ("0 * * * *", 10, "*/7 * * * *"),
        # minute grids meet only at :00: each wake-up runs the job up to its last tick that the
        # upstream data covers
        ("*/13 * * * *", 5, "*/11 * * * *"),
        # daily upstream runs 65 minutes: the job skips its hourly ticks and processes the
        # whole day on the wake-up at 01:05
        ("0 0 * * *", 65, "0 * * * *"),
    ],
    ids=[
        "slow-offset-upstream",
        "upstream-ends-after-next-job-tick",
        "unaligned-minutes",
        "slow-daily-upstream",
    ],
)
def test_cron_job_keeps_up_with_slow_or_unaligned_upstream(
    runner_state: Dict[str, TJobDefinition],
    stubbed_job_process: List[List[str]],
    upstream_cron: str,
    run_minutes: int,
    job_cron: str,
) -> None:
    """Replays a day of upstream runs, job ticks and wake-ups. After each upstream run, the job
    processed every tick that the upstream data covers and no data past it."""
    ingest = runner_state["jobs.ingest"] = _make_timed_job(
        "jobs.ingest", f"schedule:{upstream_cron}"
    )
    report = runner_state["jobs.report"] = _make_timed_job(
        "jobs.report", f"schedule:{job_cron}", freshness=["job.is_fresh:jobs.ingest"]
    )
    t0 = _parse_time("2026-04-22T00:00:00Z")
    runner_mod._freshness_store.set_prev_completed_run("jobs.ingest", t0)
    runner_mod._freshness_store.set_prev_completed_run("jobs.report", t0)

    # (time, order, kind, upstream tick): completions go before ticks, ticks before starts
    events: List[Tuple[datetime, int, str, datetime]] = []
    for cron, is_upstream in ((upstream_cron, True), (job_cron, False)):
        tick = t0
        while (tick := lag_cron(cron, tick, -1)) <= t0 + timedelta(days=1):
            if is_upstream:
                events.append((tick, 2, "start", tick))
                events.append((tick + timedelta(minutes=run_minutes), 0, "complete", tick))
            else:
                events.append((tick, 1, "tick", tick))

    running: Dict[datetime, Optional[TJobRun]] = {}
    report_runs: List[TJobRun] = []
    for at, _, kind, upstream_tick in sorted(events):
        now = at.isoformat()
        if kind == "start":
            running[upstream_tick] = _start_at(ingest, f"schedule:{upstream_cron}", now)
            continue
        if kind == "complete":
            _complete(running.pop(upstream_tick))
            run = _start_at(report, "job.success:jobs.ingest", now)
        else:
            run = _start_at(report, f"schedule:{job_cron}", now)
        ingest_watermark = runner_mod._freshness_store.get_prev_completed_run("jobs.ingest")
        if run is not None:
            assert run["interval_end"] <= ingest_watermark
            report_runs.append(run)
            _complete(run)
        if kind == "complete":
            # after each upstream run the job processed every tick that the data covers
            assert runner_mod._freshness_store.get_prev_completed_run("jobs.report") == lag_cron(
                job_cron, ingest_watermark, 0
            )

    assert report_runs
    # the runs follow each other without gaps
    assert report_runs[0]["interval_start"] == t0
    for previous, run in zip(report_runs, report_runs[1:]):
        assert run["interval_start"] == previous["interval_end"]


_HOURLY_TRIGGER = "schedule:0 * * * *"


def _make_retried_job(
    ref: str, freshness: Optional[List[str]] = None, max_retries: int = 2
) -> TJobDefinition:
    """An hourly job whose first retry is due 65 minutes after a failure, after the next tick."""
    job_def = _make_timed_job(ref, _HOURLY_TRIGGER, freshness=freshness)
    job_def["execute"] = {
        **job_def["execute"],
        "retry": normalize_retry(
            {
                "max_retries": max_retries,
                "initial_delay": 3900,
                "backoff": 2,
                "max_delay": 86400,
                "jitter": False,
            }
        ),
    }
    return job_def


def _get_last_run(job_ref: str) -> TJobRun:
    run = runner_mod._runs_store.get_last_run(job_ref)
    assert run is not None
    return run


def test_retry_reruns_its_interval_and_the_tick_is_skipped(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """A failed run starts again with its interval. The job skips its tick during the retry
    delay and starts the period of that tick after the retry."""
    load = runner_state["jobs.load"] = _make_retried_job("jobs.load")
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.load", _parse_time("2026-04-22T01:00:00Z")
    )
    _fail(_start_at(load, _HOURLY_TRIGGER, "2026-04-22T02:00:00Z"), "2026-04-22T02:05:00Z")
    assert runner_mod._pending_retries["jobs.load"].retry_at == _parse_time("2026-04-22T03:10:00Z")
    assert _start_at(load, _HOURLY_TRIGGER, "2026-04-22T03:00:00Z") is None

    runner_mod._start_due_retries([8000], now=_parse_time("2026-04-22T03:05:00Z"))
    assert "jobs.load" in runner_mod._pending_retries
    runner_mod._start_due_retries([8000], now=_parse_time("2026-04-22T03:10:00Z"))
    retry = _get_last_run("jobs.load")
    assert _get_interval(retry) == ("01:00", "02:00")
    assert _get_refresh_flag(stubbed_job_process) is False

    _complete(retry, "2026-04-22T03:15:00Z")
    woken = _get_last_run("jobs.load")
    assert woken["run_id"] != retry["run_id"]
    assert _get_interval(woken) == ("02:00", "03:00")


@pytest.mark.parametrize(
    "ingest_watermark,load_watermark,reason",
    [
        ("2026-04-22T03:00:00Z", "2026-04-22T02:00:00Z", "the watermark moved"),
        (None, None, "upstream jobs.ingest has no watermark"),
        ("2026-04-22T01:30:00Z", None, "upstream jobs.ingest processed data up to"),
    ],
    ids=["watermark-moved", "upstream-cleared", "upstream-behind"],
)
def test_retry_aborted_when_its_interval_changes(
    runner_state: Dict[str, TJobDefinition],
    stubbed_job_process: List[List[str]],
    capsys: pytest.CaptureFixture[str],
    ingest_watermark: Optional[str],
    load_watermark: Optional[str],
    reason: str,
) -> None:
    runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", _HOURLY_TRIGGER)
    load = runner_state["jobs.load"] = _make_retried_job(
        "jobs.load", freshness=["job.is_fresh:jobs.ingest"]
    )
    ingest_data_start = _parse_time("2026-04-22T00:00:00Z")
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.ingest", _parse_time("2026-04-22T02:00:00Z"), data_start=ingest_data_start
    )
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.load", _parse_time("2026-04-22T01:00:00Z")
    )
    failed = _start_at(load, _HOURLY_TRIGGER, "2026-04-22T02:00:00Z")
    _fail(failed, "2026-04-22T02:05:00Z")

    # the upstream was rebuilt, or another run moved the job's watermark
    runner_mod._freshness_store.clear_prev_completed_run("jobs.ingest")
    if ingest_watermark:
        runner_mod._freshness_store.set_prev_completed_run(
            "jobs.ingest", _parse_time(ingest_watermark), data_start=ingest_data_start
        )
    if load_watermark:
        runner_mod._freshness_store.set_prev_completed_run("jobs.load", _parse_time(load_watermark))

    runner_mod._start_due_retries([8000], now=_parse_time("2026-04-22T03:10:00Z"))
    assert "jobs.load" not in runner_mod._pending_retries
    assert f"retry aborted: {reason}" in capsys.readouterr().err
    if load_watermark:
        # after the aborted retry, the job starts its skipped tick from the moved watermark
        assert _get_interval(_get_last_run("jobs.load")) == ("02:00", "03:00")
    else:
        # the job waits for its upstream
        assert _get_last_run("jobs.load")["run_id"] == failed["run_id"]


def test_refresh_from_explicit_start_and_its_retry_keep_the_start(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """A refresh with `--start` runs from the last tick at or before the start. Its retry keeps
    the interval after the upstream is rebuilt from earlier data: unlike the upstream data start,
    the explicit start does not move."""
    runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", _HOURLY_TRIGGER)
    transform = runner_state["jobs.transform"] = _make_retried_job(
        "jobs.transform", freshness=["job.is_fresh:jobs.ingest"]
    )
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.ingest",
        _parse_time("2026-04-22T13:00:00Z"),
        data_start=_parse_time("2026-04-22T09:00:00Z"),
    )
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.transform", _parse_time("2026-04-22T12:00:00Z")
    )
    now, start = _parse_time("2026-04-22T13:00:00Z"), _parse_time("2026-04-22T07:30:00Z")
    target = [(transform, TTrigger("manual:jobs.transform"))]
    warnings: List[str] = []
    assert runner_mod._eager_refresh_cascade(target, warnings.append, now=now, explicit_start=start)
    assert warnings == []
    assert runner_mod._try_start_job(
        transform, TTrigger("manual:jobs.transform"), [8000], now=now, explicit_start=start
    )
    failed = _get_last_run("jobs.transform")
    assert _get_interval(failed) == ("07:00", "13:00")
    assert failed["explicit_start"] == start
    _fail(failed, "2026-04-22T13:05:00Z")

    runner_mod._freshness_store.clear_prev_completed_run("jobs.ingest")
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.ingest",
        _parse_time("2026-04-22T13:00:00Z"),
        data_start=_parse_time("2026-04-22T06:00:00Z"),
    )
    runner_mod._start_due_retries([8000], now=_parse_time("2026-04-22T14:10:00Z"))
    retry = _get_last_run("jobs.transform")
    assert retry["run_id"] != failed["run_id"]
    assert _get_interval(retry) == ("07:00", "13:00")
    assert retry["explicit_start"] == start


def test_manual_run_cancels_the_retry_and_after_a_clear_it_aborts_when_due(
    runner_state: Dict[str, TJobDefinition],
    stubbed_job_process: List[List[str]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A manual run cancels the pending retry. After a clear, the retry stays pending and the job
    skips its ticks. The retry aborts when it is due."""
    load = runner_state["jobs.load"] = _make_retried_job("jobs.load")
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.load", _parse_time("2026-04-22T01:00:00Z")
    )
    _fail(_start_at(load, _HOURLY_TRIGGER, "2026-04-22T02:00:00Z"), "2026-04-22T02:05:00Z")
    runner_mod._dispatch_job(load, TTrigger("manual:jobs.load"), [8000])
    assert "jobs.load" not in runner_mod._pending_retries
    assert _get_last_run("jobs.load")["trigger"] == _HOURLY_TRIGGER

    _fail(_get_last_run("jobs.load"), "2026-04-22T02:10:00Z")
    assert "jobs.load" in runner_mod._pending_retries
    runner_mod._clear_refresh_cascade("jobs.load", set())
    assert _start_at(load, _HOURLY_TRIGGER, "2026-04-22T03:00:00Z") is None
    started = len(stubbed_job_process)
    runner_mod._start_due_retries([8000], now=_parse_time("2026-04-22T03:20:00Z"))
    assert "jobs.load" not in runner_mod._pending_retries
    assert "retry aborted: the job was cleared" in capsys.readouterr().err
    # after the aborted retry, the job starts its skipped tick without a watermark
    assert len(stubbed_job_process) == started + 1


def test_tick_runs_after_the_last_retry_fails(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    load = runner_state["jobs.load"] = _make_retried_job("jobs.load", max_retries=1)
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.load", _parse_time("2026-04-22T01:00:00Z")
    )
    _fail(_start_at(load, _HOURLY_TRIGGER, "2026-04-22T02:00:00Z"), "2026-04-22T02:05:00Z")
    runner_mod._start_due_retries([8000], now=_parse_time("2026-04-22T03:10:00Z"))
    _fail(_get_last_run("jobs.load"), "2026-04-22T03:15:00Z")
    assert "jobs.load" not in runner_mod._pending_retries

    run = _start_at(load, _HOURLY_TRIGGER, "2026-04-22T04:00:00Z")
    assert _get_interval(run) == ("01:00", "04:00")


def _get_retry_context(cmds: List[List[str]]) -> TRetryContext:
    """Returns the retry context in the entry point of the last started job."""
    cmd = cmds[-1]
    return json.loads(cmd[cmd.index("--entry-point") + 1])["retry"]


def test_retry_context_counts_the_attempts_of_a_run(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """The attempts of a run share its run number and list the earlier attempts, newest first.
    The run that starts after the retries is attempt 1 of the next run number."""
    load = runner_state["jobs.load"] = _make_retried_job("jobs.load")
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.load", _parse_time("2026-04-22T01:00:00Z")
    )
    first = _start_at(load, _HOURLY_TRIGGER, "2026-04-22T02:00:00Z")
    assert first is not None
    assert _get_retry_context(stubbed_job_process) == {
        "attempt": 1,
        "max_retries": 2,
        "previous_attempts": [],
        "run_number": 1,
    }

    _fail(first, "2026-04-22T02:05:00Z")
    runner_mod._start_due_retries([8000], now=runner_mod._pending_retries["jobs.load"].retry_at)
    second = _get_last_run("jobs.load")
    assert _get_retry_context(stubbed_job_process) == {
        "attempt": 2,
        "max_retries": 2,
        "previous_attempts": [first["run_id"]],
        "run_number": 1,
    }

    _fail(second, "2026-04-22T03:15:00Z")
    runner_mod._start_due_retries([8000], now=runner_mod._pending_retries["jobs.load"].retry_at)
    third = _get_last_run("jobs.load")
    assert _get_retry_context(stubbed_job_process) == {
        "attempt": 3,
        "max_retries": 2,
        "previous_attempts": [second["run_id"], first["run_id"]],
        "run_number": 1,
    }

    # the run for the ticks skipped during the retries is a new run
    _complete(third)
    assert _get_last_run("jobs.load")["run_id"] != third["run_id"]
    assert _get_retry_context(stubbed_job_process) == {
        "attempt": 1,
        "max_retries": 2,
        "previous_attempts": [],
        "run_number": 2,
    }

    # a job without retries numbers its own runs
    report = runner_state["jobs.report"] = _make_timed_job("jobs.report", _HOURLY_TRIGGER)
    _start_at(report, "manual:jobs.report", "2026-04-22T06:00:00Z")
    assert _get_retry_context(stubbed_job_process) == {
        "attempt": 1,
        "max_retries": 0,
        "previous_attempts": [],
        "run_number": 1,
    }


def test_skip_job_is_cleared_without_the_refresh_signal(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """A refresh of the job above a `skip` job clears it like `auto`. Its next run processes its
    intervals again from its `interval.start` without the refresh signal, and the refresh goes on
    to the job below it."""
    ingest = runner_state["jobs.ingest"] = _make_timed_job("jobs.ingest", _HOURLY_TRIGGER)
    ingest["interval"] = {"start": "2026-04-22T00:00:00Z"}
    migrated = runner_state["jobs.migrated"] = _make_timed_job(
        "jobs.migrated", _HOURLY_TRIGGER, freshness=["job.is_fresh:jobs.ingest"]
    )
    migrated["interval"] = {"start": "2026-04-22T09:00:00Z"}
    migrated["refresh_propagation"] = "skip"
    report = runner_state["jobs.report"] = _make_timed_job(
        "jobs.report", _HOURLY_TRIGGER, freshness=["job.is_fresh:jobs.migrated"]
    )
    runner_mod._freshness_store.set_prev_completed_run(
        "jobs.ingest",
        _parse_time("2026-04-22T13:00:00Z"),
        data_start=_parse_time("2026-04-22T00:00:00Z"),
    )
    for ref in ("jobs.migrated", "jobs.report"):
        runner_mod._freshness_store.set_prev_completed_run(
            ref, _parse_time("2026-04-22T12:00:00Z"), data_start=_parse_time("2026-04-22T09:00:00Z")
        )

    now = "2026-04-22T13:00:00Z"
    warnings: List[str] = []
    runner_mod._eager_refresh_cascade(
        [(ingest, TTrigger("manual:jobs.ingest"))], warnings.append, now=_parse_time(now)
    )
    assert warnings == []
    for ref in ("jobs.ingest", "jobs.migrated", "jobs.report"):
        assert runner_mod._freshness_store.get_prev_completed_run(ref) is None

    for job_def, interval, refresh in (
        (ingest, ("00:00", "13:00"), True),
        (migrated, ("09:00", "13:00"), False),
        (report, ("09:00", "13:00"), True),
    ):
        run = _start_at(job_def, f"manual:{job_def['job_ref']}", now)
        assert _get_interval(run) == interval
        assert _get_refresh_flag(stubbed_job_process) is refresh
        _complete(run)


def test_first_run_flag_follows_the_runtime(
    runner_state: Dict[str, TJobDefinition], stubbed_job_process: List[List[str]]
) -> None:
    """A run is a first run when its job has no watermark and was never cleared. A first run
    started with `--refresh` is a refresh too, and a retry keeps the flag of the failed run."""

    def get_first_run_and_refresh() -> Tuple[bool, bool]:
        return (
            _get_refresh_flag(stubbed_job_process, "first_run"),
            _get_refresh_flag(stubbed_job_process),
        )

    def refresh(job_def: TJobDefinition, now: str) -> None:
        warnings: List[str] = []
        runner_mod._eager_refresh_cascade(
            [(job_def, TTrigger(f"manual:{job_def['job_ref']}"))],
            warnings.append,
            now=_parse_time(now),
        )
        assert warnings == []

    # a new job, its next run and a run after a refresh
    load = runner_state["jobs.load"] = _make_timed_job("jobs.load", _HOURLY_TRIGGER)
    _complete(_start_at(load, "manual:jobs.load", "2026-04-22T13:00:00Z"))
    assert get_first_run_and_refresh() == (True, False)
    _complete(_start_at(load, _HOURLY_TRIGGER, "2026-04-22T14:00:00Z"))
    assert get_first_run_and_refresh() == (False, False)
    refresh(load, "2026-04-22T15:00:00Z")
    _complete(_start_at(load, "manual:jobs.load", "2026-04-22T15:00:00Z"))
    assert get_first_run_and_refresh() == (False, True)

    # a new job started with `--refresh`
    fresh = runner_state["jobs.fresh"] = _make_timed_job("jobs.fresh", _HOURLY_TRIGGER)
    refresh(fresh, "2026-04-22T13:00:00Z")
    assert _start_at(fresh, "manual:jobs.fresh", "2026-04-22T13:00:00Z") is not None
    assert get_first_run_and_refresh() == (True, True)

    # a retry of a failed first run
    retried = runner_state["jobs.retried"] = _make_retried_job("jobs.retried")
    failed = _start_at(retried, _HOURLY_TRIGGER, "2026-04-22T16:00:00Z")
    _fail(failed, "2026-04-22T16:05:00Z")
    runner_mod._start_due_retries([8000], now=_parse_time("2026-04-22T17:10:00Z"))
    assert _get_last_run("jobs.retried")["run_id"] != failed["run_id"]
    assert get_first_run_and_refresh() == (True, False)

    # a retry of a failed refresh run starts without a watermark too, so it is not aborted
    rebuilt = runner_state["jobs.rebuilt"] = _make_retried_job("jobs.rebuilt")
    _complete(_start_at(rebuilt, _HOURLY_TRIGGER, "2026-04-22T13:00:00Z"))
    refresh(rebuilt, "2026-04-22T14:05:00Z")
    failed = _start_at(rebuilt, "manual:jobs.rebuilt", "2026-04-22T14:05:00Z")
    assert get_first_run_and_refresh() == (False, True)
    _fail(failed, "2026-04-22T14:10:00Z")
    runner_mod._start_due_retries([8000], now=_parse_time("2026-04-22T15:15:00Z"))
    retry = _get_last_run("jobs.rebuilt")
    assert retry["run_id"] != failed["run_id"]
    assert _get_interval(retry) == _get_interval(failed)
    assert get_first_run_and_refresh() == (False, True)
