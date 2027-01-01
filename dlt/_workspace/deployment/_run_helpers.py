"""Shared `run`/`serve` orchestration helpers — pure manifest transforms, no CLI I/O."""

import copy
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple, cast
from uuid import uuid4

from packaging.version import Version

from dlt.common.time import UTC_NAME, ensure_datetime_in_tz, to_tzinfo

from dlt._workspace._workspace_context import active
from dlt._workspace.environment import get_deployment_environment, get_deployment_module_for_env
from dlt._workspace.typing import TEnvironmentDefinition
from dlt._workspace.deployment._job_ref import format_job_label, resolve_job_ref, short_name
from dlt._workspace.deployment._run_typing import TRunJobInfo
from dlt._workspace.deployment._trigger_helpers import (
    humanize_trigger,
    is_selector,
    match_triggers_with_selectors,
    maybe_parse_schedule,
    parse_trigger,
    pick_trigger,
)
from dlt._workspace.deployment.exceptions import (
    AmbiguousJobRef,
    AmbiguousJobSelector,
    DeploymentException,
    InvalidJobRef,
    InvalidRunInterval,
    InvalidTrigger,
    JobRefNotFound,
    JobRefNotInCandidates,
    ManifestImportError,
    NoMatchingJobs,
)
from dlt._workspace.deployment.interval import (
    compute_run_interval,
    resolve_declared_interval,
    snap_interval_bound,
)
from dlt._workspace.deployment.launchers import LAUNCHER_JOB, LAUNCHER_MODULE
from dlt._workspace.deployment.manifest import (
    compute_default_trigger,
    expand_triggers,
    generate_manifest_hash,
    get_deployment_module_file,
    is_module_missing,
    manifest_from_module,
)
from dlt._workspace.deployment.requirements import get_pkg_install_spec
from dlt._workspace.deployment.trigger import manual
from dlt._workspace.deployment.typing import (
    TInstallSpec,
    TJobDefinition,
    TJobsDeploymentManifest,
    TRetryContext,
    TRuntimeEntryPoint,
    TTrigger,
    resolve_refresh_propagation,
)
from dlt.version import DLT_PKG_NAME

INCREMENTAL_MODE_DLT_VERSION = Version("1.30.1a0")
"""First dlt whose launcher reads `incremental_mode` and `auto_refresh_pipeline_mode`."""

FIRST_RUN_DLT_VERSION = Version("1.34.0")
"""First dlt whose launcher reads `first_run` and `retry`."""


TCandidate = Tuple[TJobDefinition, TTrigger]
TPickFn = Callable[[List[Tuple[TJobDefinition, str]]], Tuple[TJobDefinition, str]]


def promote_deployment_arg(
    selector_or_job_ref: Optional[str], deployment: Optional[str]
) -> Tuple[Optional[str], Optional[str]]:
    """Promote a positional `.py` argument to the `--deployment` slot."""
    # job refs cannot end in `.py` because names/sections must be Python
    # identifiers, so the detection is unambiguous
    if selector_or_job_ref is None or not selector_or_job_ref.lower().endswith(".py"):
        return selector_or_job_ref, deployment
    if deployment is not None:
        raise ValueError(
            f"Pass either positional {selector_or_job_ref!r} or --deployment, not both."
        )
    if not Path(selector_or_job_ref).is_file():
        raise FileNotFoundError(f"File not found: {selector_or_job_ref!r}")
    return None, selector_or_job_ref


def load_manifest_with_warnings(
    name_or_path: Optional[str],
    environment: Optional[TEnvironmentDefinition],
    *,
    use_all: bool = True,
) -> Tuple[TJobsDeploymentManifest, str, List[str]]:
    """Loads a manifest for `environment` and returns `(manifest, manifest_hash, warnings)`.
    An `environment` of `None` is a local run. A `name_or_path` of `None` is the deployment
    module of `environment`, see `manifest_from_module`."""
    explicit = name_or_path is not None
    module_environment = None
    if name_or_path is None:
        module_environment = get_deployment_environment(environment)
        name_or_path = get_deployment_module_for_env(module_environment)
    try:
        manifest, warnings = manifest_from_module(name_or_path, environment, use_all=use_all)
    except ImportError as exc:
        file_path = get_deployment_module_file(name_or_path)
        if not is_module_missing(exc, name_or_path):
            raise ManifestImportError(name_or_path, file_path, exc, kind="import_failed") from exc
        if not explicit:
            raise ManifestImportError(
                name_or_path,
                file_path,
                exc,
                kind="default_missing",
                environment=module_environment["name"] if module_environment else None,
            ) from exc
        raise ManifestImportError(name_or_path, file_path, exc, kind="module_missing") from exc

    return manifest, generate_manifest_hash(manifest), warnings


def resolve_selector(
    selector_or_job_ref: Optional[str],
    manifest: TJobsDeploymentManifest,
    *,
    default_selector: str = "manual:",
) -> List[str]:
    """Convert a CLI positional into a selector list. Bare refs become `manual:<ref>`."""
    if selector_or_job_ref is None:
        return [default_selector]

    try:
        resolved = resolve_job_ref(selector_or_job_ref, [j["job_ref"] for j in manifest["jobs"]])
        return [manual(resolved)]
    except (InvalidJobRef, JobRefNotFound, AmbiguousJobRef):
        # not a unique recognizable ref — treat as a selector pattern
        return [selector_or_job_ref]


def select_candidates(
    manifest: TJobsDeploymentManifest,
    selectors: List[str],
    *,
    forbidden_job_type: Optional[str] = None,
) -> List[TCandidate]:
    """Match jobs against `selectors`, substituting `manual:` hits with the job's default trigger."""
    matched: List[TCandidate] = []

    for job_def in manifest["jobs"]:
        job_type = job_def["entry_point"]["job_type"]
        expanded = expand_triggers(job_def)
        hits = match_triggers_with_selectors(
            job_type, expanded, selectors, job_ref=job_def["job_ref"]
        )
        trigger = pick_trigger(hits, job_def.get("default_trigger"))
        if trigger is None:
            continue
        if str(trigger).startswith("manual:"):
            default = compute_default_trigger(job_def)
            if default is not None:
                trigger = default
        matched.append((job_def, TTrigger(str(trigger))))

    if forbidden_job_type is None:
        return matched

    forbidden = [
        (jd, t) for jd, t in matched if jd["entry_point"]["job_type"] == forbidden_job_type
    ]
    allowed = [(jd, t) for jd, t in matched if jd["entry_point"]["job_type"] != forbidden_job_type]
    if forbidden and not allowed:
        # all hits are of the forbidden type — point users to the sibling command
        sibling = "serve" if forbidden_job_type == "interactive" else "run"
        refs = ", ".join(jd["job_ref"] for jd, _ in forbidden)
        raise DeploymentException(
            f"Matched jobs are {forbidden_job_type} (not allowed here): {refs}."
            f" Use the `{sibling}` command instead."
        )
    return allowed


def narrow_candidates(candidates: List[TCandidate], job_ref: Optional[str]) -> TCandidate:
    """Pick one candidate; `job_ref` must match a candidate's ref exactly (no manifest-wide fallback)."""
    if not candidates:
        raise LookupError("No candidates to narrow.")

    if job_ref is None:
        if len(candidates) == 1:
            return candidates[0]
        raise AmbiguousJobSelector(candidates)

    candidate_refs = [jd["job_ref"] for jd, _ in candidates]
    try:
        resolved = str(resolve_job_ref(job_ref, candidate_refs))
    except (InvalidJobRef, JobRefNotFound):
        raise JobRefNotInCandidates(job_ref, candidates)

    for cand in candidates:
        if cand[0]["job_ref"] == resolved:
            return cand
    # resolve_job_ref returned a ref outside the candidate list — should not
    # happen because we passed only candidate_refs, but treat as not-in-set
    raise JobRefNotInCandidates(job_ref, candidates)


def select_single_job(
    manifest: TJobsDeploymentManifest,
    selectors: List[str],
    *,
    forbidden_job_type: Optional[str] = None,
    job_ref: Optional[str] = None,
    available_selectors: Optional[List[str]] = None,
) -> TCandidate:
    """Resolve `selectors` (+ optional `job_ref`) to exactly one matched job."""

    candidates = select_candidates(manifest, selectors, forbidden_job_type=forbidden_job_type)
    if not candidates:
        if available_selectors is not None:
            try:
                available = select_candidates(
                    manifest, available_selectors, forbidden_job_type=forbidden_job_type
                )
            except DeploymentException:
                # forbidden_job_type combined with mismatched available_selectors
                # can raise; degrade gracefully to "no matching jobs declared".
                available = []
        else:
            available = [(j, TTrigger("")) for j in manifest["jobs"]]
        raise NoMatchingJobs(selectors=selectors, available=available)
    return narrow_candidates(candidates, job_ref)


def resolve_refresh(user_refresh: bool, job_def: TJobDefinition) -> Tuple[bool, Optional[str]]:
    """Apply a job's `TRefreshPolicy` to `user_refresh`. Returns `(effective, warning_or_None)`."""
    policy = resolve_refresh_propagation(job_def)
    if policy == "always":
        return True, None
    if policy in ("block", "skip"):
        warning: Optional[str] = None
        if user_refresh:
            job_name = short_name(job_def["job_ref"])
            if policy == "block":
                warning = f"--refresh ignored: job {job_name!r} declares refresh_propagation=block"
            else:
                warning = (
                    f"job {job_name!r} declares refresh_propagation=skip: it processes its"
                    " intervals again without the refresh signal"
                )
        return False, warning
    return user_refresh, None


def resolve_profile(
    user_profile: Optional[str], job_def: TJobDefinition
) -> Tuple[str, Optional[str]]:
    """Current profile (`--profile` wins over active); warns on declared-vs-active mismatch."""
    current = user_profile if user_profile is not None else active().profile
    declared = job_def.get("require", {}).get("profile")
    warning: Optional[str] = None
    if declared is not None and declared != current:
        warning = f"Job declares profile {declared!r} but running on current profile {current!r}"
    return current, warning


def resolve_interval(
    user_start: Optional[str],
    user_end: Optional[str],
    job_def: TJobDefinition,
    picked_trigger: TTrigger,
    now_utc: datetime,
    refresh: bool,
) -> Tuple[datetime, datetime, str]:
    """Resolve `(start, end, tz)` of a run, with the end no later than the declared `interval.end`.

    `user_start` wins over the declared `interval.start`. A `schedule:` job snaps `user_start` and
    `user_end` with `snap_interval_bound`, other jobs read naive values in `tz`. Without `user_end`
    the run ends where its last elapsed tick or period ends.

    Raises:
        InvalidRunInterval: The interval of a `schedule:` or `every:` job is empty, for example
            after its declared `interval.end`.
    """
    tz = job_def.get("require", {}).get("timezone", "UTC")
    trigger = job_def.get("default_trigger") or picked_trigger
    declared_start_dt, declared_end_dt = resolve_declared_interval(job_def)
    natural_start, natural_end = compute_run_interval(
        trigger, now_utc, prev_interval_end=None, tz=tz
    )

    if user_start:
        if maybe_parse_schedule(job_def):
            start = snap_interval_bound(user_start, job_def)
            end = snap_interval_bound(user_end, job_def) if user_end else natural_end
        else:
            target_tz = to_tzinfo(tz)
            start = ensure_datetime_in_tz(user_start, target_tz)
            end = ensure_datetime_in_tz(user_end, target_tz) if user_end else natural_end
    elif refresh and declared_start_dt is not None:
        # backfill from the declared start to the most recent tick
        start, end = declared_start_dt, natural_end
    else:
        start, end = max(natural_start, declared_start_dt or natural_start), natural_end

    if declared_end_dt is not None:
        end = min(end, declared_end_dt)
    if end <= start and parse_trigger(trigger).type in ("schedule", "every"):
        hint = "" if user_start else ", pass `--start` to run an earlier interval"
        raise InvalidRunInterval(
            job_def["job_ref"], f"the interval [{start}, {end}) is empty{hint}"
        )
    return start, end, tz


def build_runtime_entry_point(
    job_def: TJobDefinition,
    cli_config: Dict[str, Any],
    profile: Optional[str],
    refresh: bool,
    interval_start: Optional[datetime],
    interval_end: Optional[datetime],
    dlt_version: TInstallSpec,
    tz: Optional[str] = None,
    first_run: bool = False,
    retry: Optional[TRetryContext] = None,
) -> TRuntimeEntryPoint:
    """Assemble a `TRuntimeEntryPoint` from a job def and resolved context, without mutating `job_def`.

    Args:
        job_def: Job definition to build the entry point from; never mutated.
        cli_config: `KEY=VALUE` overrides merged over the entry point's `config`.
        profile: Active workspace profile; written to the entry point when truthy.
        refresh: Whether this run carries the refresh (reload) signal. A job with
            `refresh_propagation="skip"` never gets it.
        interval_start: UTC-serialized start of the interval, or `None` for point-in-time runs.
        interval_end: UTC-serialized end of the interval, or `None`.
        dlt_version: Target dlt install (version + source) the deployment runs on. The entry
            point is emitted in the shape that dlt version's launcher understands; callers
            pass the value from the requirements manifest, where engine-1 deployments resolve
            to 1.28.0 via `migrate_requirements`.
        tz: IANA timezone carried alongside the interval for the launcher to re-apply;
            defaults to the job's `require.timezone` (or UTC).
        first_run: Whether the job never completed a run and was never refreshed. A dlt before
            1.34.0 gets the refresh signal instead.
        retry: Attempt metadata of the run; defaults to the first attempt without retries. Left
            out for a dlt before 1.34.0.

    Returns:
        TRuntimeEntryPoint: The entry point enriched with runtime launch context.

    Raises:
        InvalidVersion: `dlt_version` names no valid package version.
    """
    entry_point: TRuntimeEntryPoint = copy.copy(job_def["entry_point"])  # type: ignore[assignment]
    entry_point["job_ref"] = job_def["job_ref"]

    if cli_config:
        merged = dict(entry_point.get("config", {}))
        merged.update(cli_config)
        entry_point["config"] = merged

    if entry_point.get("job_type") == "interactive":
        entry_point.setdefault("run_args", {"port": 5000})

    if tz is None:
        tz = job_def.get("require", {}).get("timezone", "UTC")
    if interval_start is not None:
        entry_point["interval_start"] = ensure_datetime_in_tz(
            interval_start, timezone.utc
        ).isoformat()
    if interval_end is not None:
        entry_point["interval_end"] = ensure_datetime_in_tz(interval_end, timezone.utc).isoformat()
    if interval_start is not None or interval_end is not None or tz != UTC_NAME:
        entry_point["interval_timezone"] = tz
    # unset jobs get neither key so launcher-side `jobs` configuration may apply
    mode = job_def.get("incremental_mode")
    target_version = Version(dlt_version["version"])
    if target_version >= INCREMENTAL_MODE_DLT_VERSION:
        if mode is not None:
            entry_point["incremental_mode"] = mode
        if job_def.get("auto_refresh_pipeline_mode"):
            entry_point["auto_refresh_pipeline_mode"] = job_def["auto_refresh_pipeline_mode"]
    elif mode is not None:
        entry_point["allow_external_schedulers"] = mode == "interval"
    if profile:
        entry_point["profile"] = profile
    if target_version >= FIRST_RUN_DLT_VERSION:
        entry_point["first_run"] = first_run
        if retry is None:
            retry = {"attempt": 1, "max_retries": 0, "previous_attempts": []}
        entry_point["retry"] = retry
    else:
        # older launchers know a first run only as a refresh
        refresh = refresh or first_run
    entry_point["refresh"] = refresh and resolve_refresh_propagation(job_def) != "skip"
    execute_spec = job_def.get("execute") or {}
    if "intercept_signals" in execute_spec:
        entry_point["intercept_signals"] = execute_spec["intercept_signals"]
    return entry_point


def pick_launcher(entry_point: TRuntimeEntryPoint) -> str:
    """Launcher module path: explicit override > function-based > module-level."""
    explicit = entry_point.get("launcher")
    if explicit:
        return explicit
    return LAUNCHER_JOB if entry_point.get("function") else LAUNCHER_MODULE


def fetch_run_info(
    *,
    selector: Optional[str] = None,
    selectors: Optional[List[str]] = None,
    deployment: Optional[str] = None,
    user_profile: Optional[str] = None,
    user_start: Optional[str] = None,
    user_end: Optional[str] = None,
    user_refresh: bool = False,
    cli_config: Optional[Dict[str, Any]] = None,
    job_ref: Optional[str] = None,
    forbidden_job_type: Optional[str] = None,
    available_selectors: Optional[List[str]] = None,
    pick: Optional[TPickFn] = None,
    now_utc: Optional[datetime] = None,
) -> Optional[TRunJobInfo]:
    """Resolve a run/serve request to a launchable `TRunJobInfo`.

    Args:
        selector: User-supplied positional — a selector or a job ref.
        selectors: Pre-built selectors (e.g. `["pipeline_name:<name>"]`). When set,
            `selector` is ignored.
        deployment: Path or module name of the deployment to load. Defaults to the
            workspace's default deployment module.
        user_profile: Profile override; wins over the active profile.
        user_start: ISO interval start override.
        user_end: ISO interval end override.
        user_refresh: Whether the user requested `--refresh`.
        cli_config: `KEY=VALUE` config overrides to merge into the entry point.
        job_ref: Narrow the matched candidates to this exact ref.
        forbidden_job_type: Skip jobs of this `job_type` (e.g. `"interactive"`).
        available_selectors: Selectors used to scope `NoMatchingJobs.available`
            on no-match (e.g. `["batch"]`, `["interactive"]`).
        pick: Callback invoked when more than one candidate matches and no
            `job_ref` was given.
        now_utc: Clock override for tests.

    Returns:
        A `TRunJobInfo` ready to launch, or `None` when the manifest has no jobs.

    Raises:
        NoMatchingJobs: No job matched the selectors.
        AmbiguousJobSelector: Multiple jobs matched and `pick` is not provided.
        JobRefNotInCandidates: `job_ref` is not among matched candidates.
    """
    if selectors is not None:
        # caller-supplied selectors path (e.g. local pipeline run)
        explicit_deployment = deployment
    else:
        selector, explicit_deployment = promote_deployment_arg(selector, deployment)

    use_all = explicit_deployment is None

    # a local run uses the active profile for every job
    manifest, _, manifest_warnings = load_manifest_with_warnings(
        explicit_deployment or None, None, use_all=use_all
    )
    jobs: List[TJobDefinition] = manifest.get("jobs", [])
    if not jobs:
        return None

    effective_selectors = (
        selectors if selectors is not None else resolve_selector(selector, manifest)
    )

    job_def, picked_trigger = _select_with_picker(
        manifest,
        effective_selectors,
        forbidden_job_type,
        job_ref,
        pick,
        available_selectors=available_selectors,
    )

    # manual: selectors are how the user asked; the actual run uses the job's
    # default_trigger so interval math reflects the real schedule
    effective_trigger = picked_trigger
    try:
        if parse_trigger(picked_trigger).type == "manual":
            default = job_def.get("default_trigger")
            if default:
                effective_trigger = default
    except InvalidTrigger:
        pass

    effective_refresh, refresh_warning = resolve_refresh(user_refresh, job_def)
    profile, profile_warning = resolve_profile(user_profile, job_def)

    now = now_utc if now_utc is not None else datetime.now(timezone.utc)
    # a `skip` job processes its intervals again from its start, without the refresh signal
    reprocess = effective_refresh or (
        user_refresh and resolve_refresh_propagation(job_def) == "skip"
    )
    interval_start, interval_end, tz = resolve_interval(
        user_start, user_end, job_def, effective_trigger, now, refresh=reprocess
    )

    entry_point = build_runtime_entry_point(
        job_def=job_def,
        cli_config=cli_config or {},
        profile=profile,
        refresh=effective_refresh,
        interval_start=interval_start,
        interval_end=interval_end,
        tz=tz,
        dlt_version=get_pkg_install_spec(DLT_PKG_NAME),
    )

    info: TRunJobInfo = {
        "job_ref": job_def["job_ref"],
        "display_label": format_job_label(
            job_def["job_ref"], job_def.get("expose"), job_def.get("deliver")
        ),
        "trigger": effective_trigger,
        "trigger_humanized": humanize_trigger(effective_trigger),
        "launcher": pick_launcher(entry_point),
        "run_id": str(uuid4()),
        "entry_point": dict(entry_point),
        "manifest_warnings": list(manifest_warnings),
    }
    if refresh_warning:
        info["refresh_warning"] = refresh_warning
    if profile_warning:
        info["profile_warning"] = profile_warning
    return info


def _select_with_picker(
    manifest: TJobsDeploymentManifest,
    selectors: List[str],
    forbidden_job_type: Optional[str],
    job_ref: Optional[str],
    pick: Optional[TPickFn],
    available_selectors: Optional[List[str]] = None,
) -> Tuple[TJobDefinition, TTrigger]:
    """Run `select_single_job`; on `AmbiguousJobSelector`, fall back to `pick` if provided."""
    try:
        return select_single_job(
            manifest,
            selectors,
            forbidden_job_type=forbidden_job_type,
            job_ref=job_ref,
            available_selectors=available_selectors,
        )
    except AmbiguousJobSelector as exc:
        if pick is None:
            raise
        jd, t = pick(exc.matches)
        return jd, cast(TTrigger, t)
