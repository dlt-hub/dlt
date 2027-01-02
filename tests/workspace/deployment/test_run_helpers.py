"""Unit tests for `dlt._workspace.deployment._run_helpers` — pure manifest transforms."""

import os
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from typing import Any, Dict, List, Optional

import pytest
from packaging.version import InvalidVersion

from dlt._workspace.deployment import _run_helpers as run_helpers, local_run
from dlt._workspace.deployment._run_helpers import (
    build_runtime_entry_point,
    narrow_candidates,
    pick_launcher,
    promote_deployment_arg,
    resolve_interval,
    resolve_refresh,
    resolve_selector,
    select_candidates,
    select_single_job,
)
from dlt._workspace.deployment.exceptions import (
    AmbiguousJobSelector,
    DeploymentException,
    InvalidRunInterval,
    JobRefNotInCandidates,
    ManifestImportError,
    NoMatchingJobs,
)
from dlt._workspace.deployment.launchers import LAUNCHER_JOB, LAUNCHER_MODULE
from dlt._workspace.deployment.local_run import load_manifest_with_warnings, resolve_profile
from dlt._workspace.deployment.typing import (
    TInstallSpec,
    TJobDefinition,
    TJobsDeploymentManifest,
    TRefreshPolicy,
    TRequireSpec,
    TRetryContext,
    TTrigger,
)
from dlt._workspace.environment import create_environment_definition
from dlt._workspace.workspace_definition import DEFAULT_PROFILE
from dlt.version import __version__

from tests.workspace.manifest_utils import make_job, make_manifest


NOW = datetime(2026, 4, 19, 12, 0, tzinfo=timezone.utc)
_DLT_SPEC: TInstallSpec = {"name": "dlt", "extras": [], "version": __version__, "mode": "pypi"}
# a launcher from before `incremental_mode`, as an engine-1 deployment resolves to
_OLD_DLT_SPEC: TInstallSpec = {"name": "dlt", "extras": [], "version": "1.28.0", "mode": "pypi"}


def _job(
    ref: str,
    *,
    triggers: Optional[List[str]] = None,
    job_type: str = "batch",
    function: Optional[str] = "main",
    launcher: Optional[str] = None,
    **fields: Any,
) -> TJobDefinition:
    return make_job(
        ref,
        job_type=job_type,  # type: ignore[arg-type]
        triggers=[f"manual:{ref}"] if triggers is None else triggers,
        module="my_mod",
        function=function,
        launcher=launcher or LAUNCHER_JOB,
        concurrency=None,
        **{k: v for k, v in fields.items() if v is not None},
    )


def _manifest(jobs: List[TJobDefinition]) -> TJobsDeploymentManifest:
    return make_manifest(jobs)


@pytest.mark.parametrize(
    "positional,deployment,expected",
    [
        ("batch.run", None, ("batch.run", None)),
        (None, "mod.py", (None, "mod.py")),
        (None, None, (None, None)),
    ],
    ids=["non-py-positional", "deployment-only", "both-none"],
)
def test_promote_deployment_arg_passthrough(
    positional: Optional[str], deployment: Optional[str], expected: Any
) -> None:
    assert promote_deployment_arg(positional, deployment) == expected


def test_promote_deployment_arg_promotes_py(tmp_path: Path) -> None:
    py = tmp_path / "jobs.py"
    py.write_text("")
    assert promote_deployment_arg(str(py), None) == (None, str(py))


def test_promote_deployment_arg_conflict_raises(tmp_path: Path) -> None:
    py = tmp_path / "a.py"
    py.write_text("")
    with pytest.raises(ValueError, match="both"):
        promote_deployment_arg(str(py), "b.py")


def test_promote_deployment_arg_missing_file_raises() -> None:
    with pytest.raises(FileNotFoundError, match="not found"):
        promote_deployment_arg("does_not_exist.py", None)


def test_resolve_selector_none_returns_default() -> None:
    manifest = _manifest([_job("jobs.a")])
    assert resolve_selector(None, manifest) == ["manual:"]
    assert resolve_selector(None, manifest, default_selector="batch") == ["batch"]


def test_resolve_selector_bare_ref_becomes_manual() -> None:
    manifest = _manifest([_job("jobs.a"), _job("jobs.section.b")])
    # full ref
    assert resolve_selector("jobs.a", manifest) == ["manual:jobs.a"]
    # qualified bare name
    assert resolve_selector("section.b", manifest) == ["manual:jobs.section.b"]


def test_resolve_selector_glob_passes_through() -> None:
    manifest = _manifest([_job("jobs.a")])
    assert resolve_selector("tag:daily", manifest) == ["tag:daily"]
    assert resolve_selector("schedule:*", manifest) == ["schedule:*"]


@pytest.mark.parametrize(
    "selectors,expected_refs",
    [
        (["manual:"], ["jobs.a", "jobs.b"]),
        (["manual:jobs.a"], ["jobs.a"]),
        (["tag:daily"], ["jobs.b"]),
    ],
    ids=["manual-glob-matches-both", "specific-manual-matches-one", "tag-matches-tagged-only"],
)
def test_select_candidates_filters_by_selector(
    selectors: List[str], expected_refs: List[str]
) -> None:
    manifest = _manifest(
        [
            _job("jobs.a"),
            _job("jobs.b", triggers=["tag:daily", "manual:jobs.b"]),
        ]
    )
    candidates = select_candidates(manifest, selectors)
    assert [jd["job_ref"] for jd, _ in candidates] == expected_refs


def test_select_candidates_substitutes_manual_with_default_trigger() -> None:
    manifest = _manifest(
        [
            _job(
                "jobs.a",
                triggers=["schedule:0 * * * *", "manual:jobs.a"],
                default_trigger="schedule:0 * * * *",
            )
        ]
    )
    candidates = select_candidates(manifest, ["manual:jobs.a"])
    # manual: hit was substituted with the job's natural schedule trigger
    assert candidates[0][1] == "schedule:0 * * * *"


def test_select_candidates_forbidden_job_type_raises_when_only_forbidden_match() -> None:
    manifest = _manifest([_job("jobs.dash", job_type="interactive")])
    with pytest.raises(DeploymentException, match="interactive"):
        select_candidates(manifest, ["manual:"], forbidden_job_type="interactive")


def test_select_candidates_forbidden_job_type_filters_when_mixed() -> None:
    manifest = _manifest(
        [
            _job("jobs.batch"),
            _job("jobs.dash", job_type="interactive"),
        ]
    )
    candidates = select_candidates(manifest, ["manual:"], forbidden_job_type="interactive")
    assert [jd["job_ref"] for jd, _ in candidates] == ["jobs.batch"]


def test_narrow_candidates_single_match_returns_it() -> None:
    cands = [(_job("jobs.a"), TTrigger("manual:jobs.a"))]
    jd, t = narrow_candidates(cands, None)
    assert jd["job_ref"] == "jobs.a"
    assert t == "manual:jobs.a"


def test_narrow_candidates_multi_match_without_job_ref_raises_ambiguous() -> None:
    cands = [
        (_job("jobs.a"), TTrigger("manual:")),
        (_job("jobs.b"), TTrigger("manual:")),
    ]
    with pytest.raises(AmbiguousJobSelector) as exc:
        narrow_candidates(cands, None)
    assert "--job-ref" in str(exc.value)
    assert exc.value.matches == cands


def test_narrow_candidates_multi_match_with_job_ref_picks_one() -> None:
    cands = [
        (_job("jobs.a"), TTrigger("manual:")),
        (_job("jobs.b"), TTrigger("manual:")),
    ]
    jd, _ = narrow_candidates(cands, "jobs.b")
    assert jd["job_ref"] == "jobs.b"


def test_narrow_candidates_job_ref_not_in_set_raises() -> None:
    cands = [
        (_job("jobs.a"), TTrigger("manual:")),
        (_job("jobs.b"), TTrigger("manual:")),
    ]
    with pytest.raises(JobRefNotInCandidates) as exc:
        narrow_candidates(cands, "jobs.c")
    assert exc.value.job_ref == "jobs.c"
    assert "jobs.a" in str(exc.value) and "jobs.b" in str(exc.value)


def test_narrow_candidates_single_match_with_mismatching_job_ref_raises() -> None:
    cands = [(_job("jobs.a"), TTrigger("manual:jobs.a"))]
    with pytest.raises(JobRefNotInCandidates):
        narrow_candidates(cands, "jobs.b")


def test_narrow_candidates_single_match_with_matching_job_ref() -> None:
    cands = [(_job("jobs.a"), TTrigger("manual:jobs.a"))]
    jd, _ = narrow_candidates(cands, "jobs.a")
    assert jd["job_ref"] == "jobs.a"


def test_select_single_job_no_match_raises_no_matching_jobs() -> None:
    """Default behavior (no `available_selectors`): every manifest job is listed."""
    manifest = _manifest([_job("jobs.a"), _job("jobs.b")])
    with pytest.raises(NoMatchingJobs, match="No jobs matched") as ei:
        select_single_job(manifest, ["tag:nope"])
    refs = {jd["job_ref"] for jd, _ in ei.value.available}
    assert refs == {"jobs.a", "jobs.b"}
    # back-compat: NoMatchingJobs is also a LookupError
    assert isinstance(ei.value, LookupError)


def test_no_matching_jobs_lists_only_batch_when_scoped() -> None:
    manifest = _manifest(
        [
            _job("jobs.b.one", job_type="batch"),
            _job("jobs.i.app", job_type="interactive"),
        ]
    )
    with pytest.raises(NoMatchingJobs) as ei:
        select_single_job(manifest, ["tag:nope"], available_selectors=["batch"])
    refs = {jd["job_ref"] for jd, _ in ei.value.available}
    assert refs == {"jobs.b.one"}
    assert "jobs.b.one" in str(ei.value)
    assert "jobs.i.app" not in str(ei.value)


def test_no_matching_jobs_lists_only_interactive_when_scoped() -> None:
    manifest = _manifest(
        [
            _job("jobs.b.one", job_type="batch"),
            _job("jobs.i.app", job_type="interactive"),
        ]
    )
    with pytest.raises(NoMatchingJobs) as ei:
        select_single_job(manifest, ["tag:nope"], available_selectors=["interactive"])
    refs = {jd["job_ref"] for jd, _ in ei.value.available}
    assert refs == {"jobs.i.app"}


def test_no_matching_jobs_pipeline_scope_uses_synthetic_trigger() -> None:
    """`pipeline_name:*` matches jobs declaring `deliver.pipeline_name`."""
    pipe = _job("jobs.p", job_type="batch")
    pipe["deliver"] = {"pipeline_name": "my_pipe"}
    plain = _job("jobs.b", job_type="batch")
    manifest = _manifest([pipe, plain])
    with pytest.raises(NoMatchingJobs) as ei:
        select_single_job(
            manifest, ["pipeline_name:other"], available_selectors=["pipeline_name:*"]
        )
    refs = {jd["job_ref"] for jd, _ in ei.value.available}
    assert refs == {"jobs.p"}


def test_no_matching_jobs_with_no_jobs_in_scope_renders_friendly_message() -> None:
    manifest = _manifest([_job("jobs.b", job_type="batch")])
    with pytest.raises(NoMatchingJobs) as ei:
        select_single_job(manifest, ["tag:nope"], available_selectors=["interactive"])
    assert ei.value.available == []
    assert "No matching jobs declared in the manifest." in str(ei.value)


@pytest.mark.parametrize(
    "policy,user_flag,expected_refresh,expect_warning",
    [
        ("auto", False, False, False),
        ("auto", True, True, False),
        ("always", False, True, False),
        ("always", True, True, False),
        ("block", False, False, False),
        ("block", True, False, True),
        ("skip", False, False, False),
        ("skip", True, False, True),
        (None, True, True, False),
    ],
    ids=[
        "auto-off",
        "auto-on",
        "always-off-forces-refresh",
        "always-on-forces-refresh",
        "block-off",
        "block-on-ignored",
        "skip-off",
        "skip-on-without-refresh-signal",
        "default-is-auto",
    ],
)
def test_resolve_refresh(
    policy: Optional[TRefreshPolicy],
    user_flag: bool,
    expected_refresh: bool,
    expect_warning: bool,
) -> None:
    jd = _job("jobs.a", refresh_propagation=policy)
    effective, warning = resolve_refresh(user_flag, jd)
    assert effective is expected_refresh
    if expect_warning:
        assert warning and f"refresh_propagation={policy}" in warning
    else:
        assert warning is None


@pytest.mark.parametrize(
    "user,declared,active_profile,expected_current,expect_warning",
    [
        ("access", None, "dev", "access", False),
        (None, None, "tests", "tests", False),
        (None, None, DEFAULT_PROFILE, DEFAULT_PROFILE, False),
        (None, "prod", "prod", "prod", False),
        (None, "prod", "dev", "dev", True),
        ("dev", "prod", "prod", "dev", True),
    ],
    ids=[
        "cli-override-wins",
        "active-when-no-override",
        "default-profile",
        "no-warning-when-declared-matches",
        "warns-on-declared-vs-active-mismatch",
        "cli-override-triggers-declared-mismatch",
    ],
)
def test_resolve_profile(
    user: Optional[str],
    declared: Optional[str],
    active_profile: str,
    expected_current: str,
    expect_warning: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    require: Optional[TRequireSpec] = {"profile": declared} if declared else None
    jd = _job("jobs.a", require=require)

    class _MockCtx:
        profile = active_profile

    monkeypatch.setattr(local_run, "active", lambda: _MockCtx())

    current, warning = resolve_profile(user, jd)
    assert current == expected_current
    if expect_warning:
        assert warning and f"'{declared}'" in warning and f"'{expected_current}'" in warning
    else:
        assert warning is None


_SCHED_HOURLY = {
    "triggers": ["schedule:0 * * * *"],
    "default_trigger": "schedule:0 * * * *",
}
_SCHED_HOURLY_BACKFILL = {
    **_SCHED_HOURLY,
    "interval": {"start": "2026-04-19T00:00:00Z", "end": "2026-04-19T06:00:00Z"},
}
_SCHED_HOURLY_WIDE_BACKFILL = {
    **_SCHED_HOURLY,
    "interval": {"start": "2026-04-19T00:00:00Z"},
}
_EVERY_5M = {
    "triggers": ["every:5m"],
    "default_trigger": "every:5m",
}
_EVERY_BACKFILL = {
    **_EVERY_5M,
    "interval": {"start": "2026-04-19T10:00:00Z"},
}


@pytest.mark.parametrize(
    "user_start,user_end,job_kwargs,refresh,expected_start,expected_end,expected_tz",
    [
        (
            "2026-04-19T00:00:00Z",
            "2026-04-19T06:00:00Z",
            _SCHED_HOURLY_BACKFILL,
            False,
            datetime(2026, 4, 19, 0, tzinfo=timezone.utc),
            datetime(2026, 4, 19, 6, tzinfo=timezone.utc),
            "UTC",
        ),
        (
            "2026-04-19T00:00:00Z",
            None,
            {},
            False,
            datetime(2026, 4, 19, 0, tzinfo=timezone.utc),
            NOW,
            "UTC",
        ),
        (
            "2026-04-19T12:00:00",
            "2026-04-19T13:00:00",
            {"require": {"timezone": "Europe/Warsaw"}},
            False,
            datetime(2026, 4, 19, 10, tzinfo=timezone.utc),
            datetime(2026, 4, 19, 11, tzinfo=timezone.utc),
            "Europe/Warsaw",
        ),
        (
            None,
            None,
            _SCHED_HOURLY_BACKFILL,
            True,
            datetime(2026, 4, 19, 0, tzinfo=timezone.utc),
            datetime(2026, 4, 19, 6, tzinfo=timezone.utc),
            "UTC",
        ),
        (
            None,
            None,
            _SCHED_HOURLY_WIDE_BACKFILL,
            True,
            datetime(2026, 4, 19, 0, tzinfo=timezone.utc),
            datetime(2026, 4, 19, 12, tzinfo=timezone.utc),
            "UTC",
        ),
        (
            None,
            None,
            _EVERY_BACKFILL,
            True,
            datetime(2026, 4, 19, 10, tzinfo=timezone.utc),
            NOW,
            "UTC",
        ),
        (
            None,
            None,
            _SCHED_HOURLY,
            True,
            datetime(2026, 4, 19, 11, tzinfo=timezone.utc),
            NOW,
            "UTC",
        ),
        (
            None,
            None,
            _SCHED_HOURLY,
            False,
            datetime(2026, 4, 19, 11, tzinfo=timezone.utc),
            NOW,
            "UTC",
        ),
        (
            None,
            None,
            _SCHED_HOURLY_WIDE_BACKFILL,
            False,
            datetime(2026, 4, 19, 11, tzinfo=timezone.utc),
            NOW,
            "UTC",
        ),
        (None, None, {}, False, NOW, NOW, "UTC"),
        (
            "2026-04-19T09:30:00Z",
            None,
            _SCHED_HOURLY,
            False,
            datetime(2026, 4, 19, 9, tzinfo=timezone.utc),
            NOW,
            "UTC",
        ),
        (
            "2026-04-19T09:30:00Z",
            "2026-04-19T11:45:00Z",
            _SCHED_HOURLY,
            False,
            datetime(2026, 4, 19, 9, tzinfo=timezone.utc),
            datetime(2026, 4, 19, 11, tzinfo=timezone.utc),
            "UTC",
        ),
        (
            "2026-04-19T01:30:00Z",
            None,
            _SCHED_HOURLY_BACKFILL,
            True,
            datetime(2026, 4, 19, 1, tzinfo=timezone.utc),
            datetime(2026, 4, 19, 6, tzinfo=timezone.utc),
            "UTC",
        ),
        (
            "2026-04-19T11:30:00",
            None,
            {
                "triggers": ["schedule:0 * * * *"],
                "default_trigger": "schedule:0 * * * *",
                "require": {"timezone": "Asia/Kolkata"},
            },
            False,
            datetime(2026, 4, 19, 5, 30, tzinfo=timezone.utc),
            datetime(2026, 4, 19, 11, 30, tzinfo=timezone.utc),
            "Asia/Kolkata",
        ),
    ],
    ids=[
        "user-override-wins-over-declared",
        "user-start-only-end-defaults-to-now",
        "naive-values-use-job-tz-Warsaw-CEST",
        "refresh-true-backfill-schedule-clamped-to-declared-end",
        "refresh-true-backfill-schedule-open-ended",
        "refresh-true-backfill-every",
        "refresh-true-no-declared-falls-through",
        "refresh-false-compute-run-interval-schedule",
        "refresh-false-open-ended-declared-not-passed-without-refresh",
        "refresh-false-manual-collapses-to-point",
        "user-start-snapped-end-at-last-tick",
        "user-start-and-end-snapped",
        "user-window-clamped-to-declared-end",
        "naive-user-start-snapped-in-job-tz",
    ],
)
def test_resolve_interval(
    user_start: Optional[str],
    user_end: Optional[str],
    job_kwargs: Dict[str, Any],
    refresh: bool,
    expected_start: datetime,
    expected_end: datetime,
    expected_tz: str,
) -> None:
    jd = _job("jobs.a", **job_kwargs)
    start, end, tz = resolve_interval(
        user_start, user_end, jd, TTrigger("manual:jobs.a"), NOW, refresh=refresh
    )
    assert start == expected_start
    assert end == expected_end
    assert tz == expected_tz


@pytest.mark.parametrize(
    "user_start,user_end,job_kwargs",
    [
        ("2026-04-19T11:30:00Z", "2026-04-19T11:45:00Z", _SCHED_HOURLY),
        ("2026-04-19T07:00:00Z", None, _SCHED_HOURLY_BACKFILL),
        ("2026-04-19T12:30:00Z", None, _EVERY_5M),
        (None, None, _SCHED_HOURLY_BACKFILL),
    ],
    ids=[
        "snapped-to-one-tick",
        "after-declared-end",
        "start-in-the-future",
        "no-start-after-declared-end",
    ],
)
def test_resolve_interval_rejects_empty_interval(
    user_start: Optional[str], user_end: Optional[str], job_kwargs: Dict[str, Any]
) -> None:
    jd = _job("jobs.a", **job_kwargs)
    with pytest.raises(InvalidRunInterval):
        resolve_interval(user_start, user_end, jd, TTrigger("manual:jobs.a"), NOW, refresh=False)


def test_build_runtime_entry_point_batch_sets_interval_and_profile() -> None:
    jd = _job("jobs.a")
    start = datetime(2026, 4, 19, 10, tzinfo=timezone.utc)
    end = datetime(2026, 4, 19, 11, tzinfo=timezone.utc)
    ep = build_runtime_entry_point(
        jd,
        {},
        profile="prod",
        refresh=True,
        interval_start=start,
        interval_end=end,
        tz="UTC",
        dlt_version=_DLT_SPEC,
        first_run=True,
        retry={"attempt": 2, "max_retries": 3, "previous_attempts": ["run-1"], "run_number": 7},
    )
    assert ep["job_ref"] == "jobs.a"
    assert ep["interval_start"] == "2026-04-19T10:00:00+00:00"
    assert ep["interval_end"] == "2026-04-19T11:00:00+00:00"
    assert ep["interval_timezone"] == "UTC"
    assert ep["profile"] == "prod"
    assert ep["refresh"] is True
    assert ep["first_run"] is True
    assert ep["retry"] == {
        "attempt": 2,
        "max_retries": 3,
        "previous_attempts": ["run-1"],
        "run_number": 7,
    }
    # unset incremental mode emits neither key so launcher config may apply
    assert "allow_external_schedulers" not in ep
    assert "incremental_mode" not in ep
    assert "run_args" not in ep


def test_build_runtime_entry_point_interactive_sets_port() -> None:
    jd = _job("jobs.dash", job_type="interactive")
    ep = build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW, _DLT_SPEC, "UTC")
    assert ep["run_args"] == {"port": 5000}


def test_build_runtime_entry_point_config_merges() -> None:
    jd = _job("jobs.a")
    jd["entry_point"]["config"] = {"A": "1", "B": "2"}  # type: ignore[typeddict-unknown-key]
    ep = build_runtime_entry_point(
        jd, {"B": "override", "C": "3"}, "dev", False, NOW, NOW, _DLT_SPEC, "UTC"
    )
    assert ep["config"] == {"A": "1", "B": "override", "C": "3"}


def test_build_runtime_entry_point_shapes_modes_for_the_target_dlt() -> None:
    """Each target dlt version gets the mode keys its launcher reads (new ones from 1.30.1)."""
    jd = _job("jobs.a", incremental_mode="interval")
    jd["auto_refresh_pipeline_mode"] = "drop_sources"
    ep = build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW, _DLT_SPEC, "UTC")
    assert ep["incremental_mode"] == "interval"
    assert ep["auto_refresh_pipeline_mode"] == "drop_sources"
    assert "allow_external_schedulers" not in ep

    ep = build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW, _OLD_DLT_SPEC, "UTC")
    assert ep["allow_external_schedulers"] is True
    assert "incremental_mode" not in ep
    assert "auto_refresh_pipeline_mode" not in ep
    jd = _job("jobs.a", incremental_mode="pipeline")
    ep = build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW, _OLD_DLT_SPEC, "UTC")
    assert ep["allow_external_schedulers"] is False

    # the keys came in with a devel pre-release, so it and everything after count as new
    for version in ("1.30.1a0", "1.30.1", "1.31.0.dev2", "1.30.1+local"):
        spec: TInstallSpec = {**_DLT_SPEC, "version": version}
        ep = build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW, spec, "UTC")
        assert ep["incremental_mode"] == "pipeline", version
    for version in ("1.30.0", "1.29.9rc1"):
        spec = {**_DLT_SPEC, "version": version}
        ep = build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW, spec, "UTC")
        assert "incremental_mode" not in ep, version
    # anything but a package version is refused: a guess would shape the point for the wrong launcher
    for version in ("", "latest"):
        spec = {**_DLT_SPEC, "version": version}
        with pytest.raises(InvalidVersion):
            build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW, spec, "UTC")

    # unset modes emit nothing, whatever the target
    for spec in (_DLT_SPEC, _OLD_DLT_SPEC):
        ep = build_runtime_entry_point(_job("jobs.a"), {}, "dev", True, NOW, NOW, spec, "UTC")
        assert "incremental_mode" not in ep and "allow_external_schedulers" not in ep
        assert "auto_refresh_pipeline_mode" not in ep


@pytest.mark.parametrize(
    "version,refresh,first_run,expected_refresh",
    [
        ("1.33.0", False, True, True),
        ("1.33.0", True, False, True),
        ("1.33.0", False, False, False),
        ("1.34.0", False, True, False),
        ("1.34.0", True, True, True),
        ("1.34.0", False, False, False),
    ],
    ids=[
        "old-first-run-is-refresh",
        "old-refresh",
        "old-later-run",
        "new-first-run",
        "new-first-run-with-refresh",
        "new-later-run",
    ],
)
def test_build_runtime_entry_point_shapes_first_run_and_retry_for_the_target_dlt(
    version: str, refresh: bool, first_run: bool, expected_refresh: bool
) -> None:
    spec: TInstallSpec = {**_DLT_SPEC, "version": version}
    retry: TRetryContext = {"attempt": 2, "max_retries": 3, "previous_attempts": ["run-1"]}

    jd = _job("jobs.a")
    ep = build_runtime_entry_point(
        jd, {}, "dev", refresh, NOW, NOW, spec, "UTC", first_run=first_run, retry=retry
    )
    assert ep["refresh"] is expected_refresh
    if version == "1.33.0":
        assert "first_run" not in ep and "retry" not in ep
    else:
        assert ep["first_run"] is first_run
        assert ep["retry"] == retry

    # `block` is applied before the run starts, `skip` keeps the signal from every run
    policies: List[TRefreshPolicy] = ["auto", "always", "block", "skip"]
    for policy in policies:
        jd["refresh_propagation"] = policy
        ep = build_runtime_entry_point(
            jd, {}, "dev", refresh, NOW, NOW, spec, "UTC", first_run=first_run
        )
        assert ep["refresh"] is (expected_refresh and policy != "skip"), policy


def test_build_runtime_entry_point_requires_dlt_version() -> None:
    """dlt_version is a required keyword arg and never leaks into the entry point."""
    jd = _job("jobs.a")
    with pytest.raises(TypeError):
        build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW)  # type: ignore[call-arg]
    ep = build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW, _DLT_SPEC, "UTC")
    assert "dlt_version" not in ep


def test_build_runtime_entry_point_optional_interval_and_utc() -> None:
    """No interval bounds emit no interval keys; non-UTC bounds serialize as UTC."""
    jd = _job("jobs.a")
    ep = build_runtime_entry_point(jd, {}, "dev", False, None, None, dlt_version=_DLT_SPEC)
    assert "interval_start" not in ep
    assert "interval_end" not in ep
    assert "interval_timezone" not in ep

    # non-UTC inputs are converted to UTC in transit, tz derives from require.timezone
    jd = _job("jobs.a", require={"timezone": "Europe/Berlin"})
    berlin = ZoneInfo("Europe/Berlin")
    ep = build_runtime_entry_point(
        jd,
        {},
        "dev",
        False,
        datetime(2024, 1, 15, 1, 0, tzinfo=berlin),
        datetime(2024, 1, 16, 1, 0, tzinfo=berlin),
        dlt_version=_DLT_SPEC,
    )
    assert ep["interval_start"] == "2024-01-15T00:00:00+00:00"
    assert ep["interval_end"] == "2024-01-16T00:00:00+00:00"
    assert ep["interval_timezone"] == "Europe/Berlin"


def test_build_runtime_entry_point_timezone_without_interval() -> None:
    """`require.timezone` is the context timezone for the whole run, so a trigger that
    generates no interval must still carry it."""
    jd = _job("jobs.a", require={"timezone": "Europe/Berlin"})
    ep = build_runtime_entry_point(jd, {}, "dev", False, None, None, dlt_version=_DLT_SPEC)
    assert ep["interval_timezone"] == "Europe/Berlin"
    assert "interval_start" not in ep
    assert "interval_end" not in ep

    # an explicit `tz` overrides the job's own zone
    ep = build_runtime_entry_point(
        jd, {}, "dev", False, None, None, dlt_version=_DLT_SPEC, tz="Asia/Kolkata"
    )
    assert ep["interval_timezone"] == "Asia/Kolkata"


def test_build_runtime_entry_point_keeps_preset_run_args() -> None:
    """Interactive run_args provided by the caller are not overwritten."""
    jd = _job("jobs.dash", job_type="interactive")
    jd["entry_point"]["run_args"] = {"port": 8080}  # type: ignore[typeddict-unknown-key]
    ep = build_runtime_entry_point(jd, {}, "dev", False, NOW, NOW, _DLT_SPEC, "UTC")
    assert ep["run_args"] == {"port": 8080}


def test_build_runtime_entry_point_does_not_mutate_job_def() -> None:
    jd = _job("jobs.a")
    original_entry = dict(jd["entry_point"])
    build_runtime_entry_point(jd, {"X": "1"}, "prod", True, NOW, NOW, _DLT_SPEC, "UTC")
    assert dict(jd["entry_point"]) == original_entry


@pytest.mark.parametrize(
    "launcher,function,expected",
    [
        ("custom.launcher", "main", "custom.launcher"),
        (None, "main", LAUNCHER_JOB),
        (None, None, LAUNCHER_MODULE),
    ],
    ids=["explicit-override", "function-based", "module-level"],
)
def test_pick_launcher(launcher: Optional[str], function: Optional[str], expected: str) -> None:
    ep = {"launcher": launcher, "function": function, "job_type": "batch"}
    assert pick_launcher(ep) == expected  # type: ignore[arg-type]


def test_load_manifest_plain_python_module_becomes_module_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    script = tmp_path / "my_pipeline.py"
    script.write_text("x = 1\n")
    monkeypatch.chdir(tmp_path)
    manifest, _, _ = load_manifest_with_warnings("my_pipeline.py", None, use_all=False)
    jobs = manifest["jobs"]
    assert len(jobs) == 1
    assert jobs[0]["entry_point"]["launcher"] == LAUNCHER_MODULE
    assert jobs[0]["entry_point"]["function"] is None


def test_load_manifest_missing_default_module_raises_typed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ManifestImportError) as exc:
        load_manifest_with_warnings(None, None, use_all=True)
    assert exc.value.kind == "default_missing"
    # without an environment there is no setting to point at
    assert (
        str(exc.value)
        == "dlt found no deployment module __deployment__.py in the workspace. Create it and"
        " import your job declarations and notebook modules into it."
    )
    # the module that the configuration of the environment names
    environment = {**create_environment_definition("ci"), "deployment_module": "jobs/ci.py"}
    with pytest.raises(ManifestImportError) as exc:
        load_manifest_with_warnings(None, environment)  # type: ignore[arg-type]
    assert (exc.value.kind, exc.value.environment) == ("default_missing", "ci")
    assert "dlt found no deployment module jobs/ci.py in the workspace" in str(exc.value)
    assert "`[workspace.environment.ci]`" in str(exc.value)
    # a module the caller names is not the default one
    with pytest.raises(ManifestImportError) as exc:
        load_manifest_with_warnings("__deployment__", None)
    assert exc.value.kind == "module_missing"


def test_load_manifest_missing_file_raises_typed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ManifestImportError, match="Could not import") as exc:
        load_manifest_with_warnings("does_not_exist_abc123", None, use_all=True)
    assert exc.value.kind == "module_missing"


@pytest.mark.parametrize(
    "module_file,name_or_path",
    [("bad.py", "bad.py"), ("bad/__init__.py", "bad"), ("jobs/bad.py", "jobs.bad")],
    ids=["file", "package", "dotted-module"],
)
def test_load_manifest_import_error_inside_module_surfaces_real_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, module_file: str, name_or_path: str
) -> None:
    """A module that exists and fails to import reports its own error, also a package or a module
    in a package, named by the caller or by the environment."""
    path = tmp_path / module_file
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("import definitely_not_installed_xyz123\n")
    monkeypatch.chdir(tmp_path)
    with pytest.raises(ManifestImportError, match="definitely_not_installed_xyz123") as exc:
        load_manifest_with_warnings(name_or_path, None, use_all=False)
    assert exc.value.kind == "import_failed"
    environment = {**create_environment_definition("ci"), "deployment_module": name_or_path}
    with pytest.raises(ManifestImportError, match="definitely_not_installed_xyz123") as exc:
        load_manifest_with_warnings(None, environment)  # type: ignore[arg-type]
    assert exc.value.kind == "import_failed"
