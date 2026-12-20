import base64
import contextlib
import hashlib
import io
import os
import subprocess
import sys
from datetime import datetime, timezone
from contextlib import contextmanager
from copy import copy
from importlib import import_module
from typing import (
    Any,
    BinaryIO,
    Dict,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
    Type,
    cast,
)
from types import ModuleType

from dlt.common import json
from dlt.common.configuration import plugins
from dlt.common.exceptions import DictValidationException
from dlt.common.time import InvalidTimezoneName, ensure_datetime_in_tz, to_tzinfo
from dlt.common.typing import DictStrAny
from dlt.common import validation
from dlt.common.warnings import apply_deprecations
from dlt.reflection.script_inspector import no_pipeline_execution

from dlt._workspace.access import (
    DATA_ACCESS_LEVELS,
    format_data_access,
    get_data_access_level,
    get_data_access_verbs,
    normalize_access,
)
from dlt._workspace.deployment.decorators import AgentJobFactory, JobFactory
from dlt._workspace.deployment.detectors import (
    detect_local_module,
    detect_module_job,
    is_local_module,
)
from dlt._workspace.deployment.exceptions import (
    DeploymentValidationError,
    InvalidFreshnessConstraint,
    InvalidFreshnessOptions,
    InvalidJobDefinition,
    InvalidJobRef,
    InvalidManifest,
    InvalidTrigger,
    ManifestEngineNoUpgradePath,
    JobValidationResult,
    JobProfileAccessMismatch,
    JobProfileNotInEnvironment,
    ManifestValidationResult,
    ProfileDataAccessNotAvailable,
)
from dlt._workspace.deployment._job_ref import parse_job_ref
from dlt._workspace.deployment._retry_helpers import validate_retry_spec
from dlt._workspace.environment import get_deployment_module_for_env, get_profiles_for_env
from dlt._workspace.typing import (
    DEFAULT_DEPLOYMENT_MODULE,
    TEnvironmentDefinition,
    TProfileDataAccess,
    TWorkspaceAccess,
)
from dlt._workspace.workspace_definition import (
    create_built_in_workspace_definition,
    find_default_profile_for_access,
    get_default_profile_for_env,
    get_profile_data_access,
    is_profile_usable,
    set_configured_profiles,
)
from dlt._workspace.deployment import interval as _interval
from dlt._workspace.deployment import trigger as _triggers
from dlt._workspace.deployment._trigger_helpers import (
    is_selector,
    match_triggers_with_selectors,
    maybe_parse_schedule,
    parse_trigger,
)
from dlt._workspace.deployment.freshness import (
    normalize_freshness_options,
    parse_freshness_constraint,
)
from dlt._workspace.deployment.launchers import LAUNCHER_DASHBOARD
from dlt._workspace.deployment.typing import (
    BACKGROUND_AGENT_CATEGORY,
    DASHBOARD_JOB_REF,
    MANIFEST_ENGINE_VERSION,
    TEntryPoint,
    TExecuteSpec,
    TExposeSpec,
    TJobsDeploymentManifest,
    TFreshnessConstraint,
    TIntervalSpec,
    TJobDefinition,
    TJobDefinitionDeprecated,
    TJobRef,
    TTrigger,
    WORKSPACE_DEPRECATED_SINCE,
)

DEPLOYMENT_ENGINE_VERSION = 1
"""Engine version of package files manifests (`TFilesManifest`), independent of job definitions."""

_JOB_EVENT_TRIGGERS = ("job.success", "job.fail")

_HASH_EXCLUDE_KEYS = ("version", "version_hash", "previous_hashes", "created_at")
_MAX_PREVIOUS_HASHES = 10
MAX_LISTED_JOB_REFS = 5
"""The number of job refs that a warning lists before it ends the list with `...`."""


def generate_manifest_hash(manifest: TJobsDeploymentManifest) -> str:
    """SHA3-256 content hash of manifest, excluding version metadata."""
    manifest_copy = copy(manifest)
    for key in _HASH_EXCLUDE_KEYS:
        manifest_copy.pop(key, None)  # type: ignore[misc]
    content = json.dumpb(manifest_copy, sort_keys=True)
    h = hashlib.sha3_256(content)
    return base64.b64encode(h.digest()).decode("ascii")


def hash_job_definition(job_def: TJobDefinition) -> str:
    """SHA3-256 content hash of a single job definition (canonical, sorted).

    Uses the same serialization and algorithm as generate_manifest_hash so a
    caller can derive per-job hashes for change detection without recomputing
    the whole manifest hash.
    """
    content = json.dumpb(job_def, sort_keys=True)
    return base64.b64encode(hashlib.sha3_256(content).digest()).decode("ascii")


def bump_manifest_version(
    manifest: TJobsDeploymentManifest,
) -> Tuple[int, str, str]:
    """Bump version and hash if content modified.

    Returns:
        Tuple of (new_version, new_hash, old_hash).
    """
    new_hash = generate_manifest_hash(manifest)
    old_hash = manifest.get("version_hash", "")
    version = manifest.get("version", 0)

    if not old_hash:
        pass
    elif new_hash != old_hash:
        version += 1
        previous = list(manifest.get("previous_hashes", []))
        previous.insert(0, old_hash)
        manifest["previous_hashes"] = previous[:_MAX_PREVIOUS_HASHES]

    manifest["version"] = version
    manifest["version_hash"] = new_hash
    return version, new_hash, old_hash


def migrate_job_definition(
    job_dict: DictStrAny, from_engine: int, to_engine: int
) -> TJobDefinition:
    """Migrate a single job definition dict between engine versions, in place.

    WARNING: if you add new migration you MUST make sure that build_runtime_entry_point has downgrade
    path for previous dlt versions.
    """
    if from_engine == 1 and to_engine > 1:
        # engine 2: allow_external_schedulers -> incremental_mode, refresh -> refresh_propagation
        apply_deprecations(
            TJobDefinitionDeprecated,
            job_dict,
            path="jobs",
            since=WORKSPACE_DEPRECATED_SINCE,
            warn=False,
        )
        from_engine = 2

    if from_engine != to_engine:
        raise ManifestEngineNoUpgradePath("job definition", from_engine, to_engine)
    job_dict["engine_version"] = to_engine
    return job_dict  # type: ignore[return-value]


def migrate_manifest(
    manifest_dict: DictStrAny, from_engine: int, to_engine: int
) -> TJobsDeploymentManifest:
    """Migrate a manifest dict between engine versions.

    WARNING: if you add new migration you MUST make sure that build_runtime_entry_point has downgrade
    path for previous dlt versions.
    """
    if from_engine == to_engine:
        return manifest_dict  # type: ignore[return-value]
    # checked before the job loop so an unreachable path is reported against the manifest
    # rather than against whichever job happened to be migrated first
    if not 1 <= from_engine < to_engine:
        raise ManifestEngineNoUpgradePath("manifest", from_engine, to_engine)
    for job in manifest_dict.get("jobs", []):
        migrate_job_definition(job, from_engine, to_engine)
    # manifest-level migrations per engine version
    if from_engine == 1 and to_engine > 1:
        # engine 2: no manifest-level changes
        from_engine = 2

    if from_engine != to_engine:
        raise ManifestEngineNoUpgradePath("manifest", from_engine, to_engine)
    manifest_dict["engine_version"] = to_engine
    return manifest_dict  # type: ignore[return-value]


def save_manifest(manifest: TJobsDeploymentManifest, f: BinaryIO) -> str:
    """Bump version, serialize manifest, and write to binary IO.

    Returns:
        The new version hash.
    """
    _, new_hash, _ = bump_manifest_version(manifest)
    data = json.dumpb(manifest)
    f.write(data)
    return new_hash


def load_manifest(f: BinaryIO) -> TJobsDeploymentManifest:
    """Read, migrate, and validate a manifest from binary IO."""
    data = f.read()
    manifest_dict: DictStrAny = json.loadb(data)
    engine_version = manifest_dict.get("engine_version", 1)
    manifest = migrate_manifest(manifest_dict, engine_version, MANIFEST_ENGINE_VERSION)
    validate_manifest(manifest, raise_on_error=True)
    return manifest


def _newtype_validator(path: str, pk: str, pv: Any, t: Any) -> bool:
    """Custom validator for NewType fields (TTrigger, TJobRef, TFreshnessConstraint)."""
    from dlt._workspace.deployment.exceptions import (
        DeploymentException,
    )

    if t is TFreshnessConstraint:
        try:
            parse_freshness_constraint(pv)
        except (DeploymentException, TypeError) as e:
            raise DictValidationException(str(e), path, t, pk, pv)
        return True
    if t is TTrigger:
        try:
            parse_trigger(pv)
        except (DeploymentException, TypeError) as e:
            raise DictValidationException(str(e), path, t, pk, pv)
        return True
    if t is TJobRef:
        try:
            parse_job_ref(pv)
        except (DeploymentException, TypeError) as e:
            raise DictValidationException(str(e), path, t, pk, pv)
        return True
    return False


def selects_job(job_def: TJobDefinition, selector: str) -> bool:
    """Whether a selector picks this job: by its type, one of its triggers, or its ref."""
    return bool(
        match_triggers_with_selectors(
            job_def["entry_point"].get("job_type", "batch"),
            expand_triggers(job_def),
            [selector],
            job_ref=job_def["job_ref"],
        )
    )


def expand_trigger_selectors(jobs: List[TJobDefinition]) -> List[str]:
    """Replaces selector `job.success:` / `job.fail:` triggers with one trigger per matching job.

    The runtime matches job event triggers by exact string, so selectors must be expanded.

    Returns:
        List[str]: Warnings for selectors that matched no job.
    """
    warnings: List[str] = []
    # interactive jobs never complete, so they emit no job events
    candidates = [
        job_def for job_def in jobs if job_def["entry_point"].get("job_type") != "interactive"
    ]

    for job_def in jobs:
        own_ref = job_def["job_ref"]
        expanded: List[TTrigger] = []
        changed = False
        for trigger in job_def.get("triggers", []):
            trigger_type, _, expr = trigger.partition(":")
            if trigger_type not in _JOB_EVENT_TRIGGERS or not is_selector(expr):
                if trigger not in expanded:
                    expanded.append(trigger)
                continue
            changed = True
            # a selector never expands onto the job that declares it
            matched = [
                candidate["job_ref"]
                for candidate in candidates
                if candidate["job_ref"] != own_ref and selects_job(candidate, expr)
            ]
            if not matched:
                warnings.append(f"job {own_ref!r}: trigger {trigger!r} matched no job")
            for ref in matched:
                concrete = TTrigger(f"{trigger_type}:{ref}")
                if concrete not in expanded:
                    expanded.append(concrete)
        if changed:
            job_def["triggers"] = expanded
    return warnings


def expand_triggers(job_def: TJobDefinition) -> List[TTrigger]:
    """Expand triggers with synthetic triggers from expose and deliver specs.

    Adds ``manual:``, ``tag:``, and ``pipeline_name:`` triggers.
    Returns a new list — does not modify job_def.
    """
    triggers = list(job_def.get("triggers", []))
    expose = job_def.get("expose", {})
    for t in expose.get("tags", []):
        tag_trigger = _triggers.tag(t)
        if tag_trigger not in triggers:
            triggers.append(tag_trigger)
    if expose.get("manual", True):
        manual_trigger = _triggers.manual(job_def["job_ref"])
        if manual_trigger not in triggers:
            triggers.append(manual_trigger)
    pipeline = job_def.get("deliver", {}).get("pipeline_name")
    if pipeline:
        pn_trigger = _triggers.pipeline_name(pipeline)
        if pn_trigger not in triggers:
            triggers.append(pn_trigger)
    return triggers


NO_DEFAULT_TRIGGER_TYPES = ("manual", "deployment", "job.success", "job.fail")
"""Trigger types never picked as a job's default; job events need a real upstream run."""


class TJobProfile(NamedTuple):
    """The profile that a job runs with and the data access that it declares."""

    profile: str
    data_access: TProfileDataAccess
    """`none`, `read` or `write`. The profile can give more in an environment that is not
    strict."""
    warning: Optional[str]
    """Set when the profile gives another data access than the job declares, or has no settings
    files."""


def get_job_access(job_def: TJobDefinition) -> TWorkspaceAccess:
    """Access that a job declares it needs to run. A job that declares none gets its data access
    from its type: read for interactive jobs, none for agent jobs, write for the other batch and
    stream jobs."""
    if (access := job_def.get("access")) is not None:
        return access
    if job_def["entry_point"].get("job_type") == "interactive":
        return {"data": get_data_access_verbs("read")}
    if (job_def.get("expose") or {}).get("category") == BACKGROUND_AGENT_CATEGORY:
        return {}
    return {"data": get_data_access_verbs("write")}


def get_declared_data_access(job_def: TJobDefinition) -> TProfileDataAccess:
    """Data access that a job declares: `none`, `read` or `write`."""
    return get_data_access_level(get_job_access(job_def))


def resolve_job_profile(
    job_def: TJobDefinition, environment: TEnvironmentDefinition
) -> TJobProfile:
    """The profile of `environment` that a job runs with, and the data access the job declares.

    A job that declares no profile gets the default profile of the environment for the data
    access that it declares. A profile without settings files does not count. In an environment
    that is not strict, the job then gets the closest default profile with more data access. A
    strict environment takes only a profile that gives exactly the declared data access. A job
    that declares a profile and no `data` access needs the data access of that profile.

    Raises:
        JobProfileNotInEnvironment: The job declares a profile outside the environment.
        JobProfileAccessMismatch: The environment is strict, and the profile that the job
            declares gives another data access or has no settings files.
        ProfileDataAccessNotAvailable: The environment has no profile for the job.
    """
    env = environment["name"]
    definitions = environment["profiles"]
    strict = bool(environment.get("strict_access"))
    ref = job_def["job_ref"]
    needed = get_declared_data_access(job_def)

    if declared := (job_def.get("require") or {}).get("profile"):
        if declared not in definitions:
            raise JobProfileNotInEnvironment(
                ref, declared, needed, env, get_profiles_for_env(environment)
            )
        given = get_profile_data_access(definitions[declared])
        if "data" not in (job_def.get("access") or {}):
            needed = given
        configured = is_profile_usable(definitions[declared])
        if strict and (given != needed or not configured):
            raise JobProfileAccessMismatch(ref, declared, given, needed, env, configured)
        warning: Optional[str] = None
        if not configured:
            warning = (
                f"job `{ref}` declares profile `{declared}` ({format_data_access(given)}), which"
                " has no settings files"
            )
        elif DATA_ACCESS_LEVELS.index(given) < DATA_ACCESS_LEVELS.index(needed):
            warning = (
                f"job `{ref}` declares profile `{declared}` ({format_data_access(given)}) and"
                f" needs {format_data_access(needed)}"
            )
        return TJobProfile(declared, needed, warning)

    if found := find_default_profile_for_access(environment, needed):
        name, level = found
        if level == needed:
            return TJobProfile(name, needed, None)
        default = get_default_profile_for_env(environment, needed)
        reason = (
            f"profile `{default}` has no settings files"
            if default
            else f"environment `{env}` has no such profile"
        )
        return TJobProfile(
            name,
            needed,
            f"job `{ref}` declares {format_data_access(needed)} and {reason}: the job gets"
            f" `{name}` ({format_data_access(level)})",
        )
    raise ProfileDataAccessNotAvailable(
        ref,
        env,
        needed,
        {
            name: get_profile_data_access(definitions[name])
            for name in get_profiles_for_env(environment)
        },
        get_default_profile_for_env(environment, needed),
    )


def get_legacy_job_profile(
    job_def: TJobDefinition, configured_profiles: Optional[Sequence[str]] = None
) -> TJobProfile:
    """The profile and the data access of a job definition that carries no profile or no `access`,
    as an older dlt wrote it. Such a job belongs to the built-in `prod` environment, which is
    not strict.

    Args:
        job_def (TJobDefinition): The job definition.
        configured_profiles (Optional[Sequence[str]]): The profiles with settings files. `None`
            counts every profile as one with settings files.

    Returns:
        TJobProfile: The profile, the data access and a warning, see `resolve_job_profile`.
    """
    environment = create_built_in_workspace_definition()["environments"]["prod"]
    # an older dlt had no profile without data access, so its jobs run with `access` or `prod`
    for name, profile in list(environment["profiles"].items()):
        if get_profile_data_access(profile) == "none":
            del environment["profiles"][name]
    declared = (job_def.get("require") or {}).get("profile")
    if declared and declared not in environment["profiles"]:
        # before profiles were declared, a profile of any other name had write data access
        environment["profiles"][declared] = {
            "location": "remote",
            "data_access": "write",
            "env": environment["name"],
        }
    if configured_profiles is not None:
        set_configured_profiles(environment["profiles"], configured_profiles)
    return resolve_job_profile(job_def, environment)


def attach_job_access(jobs: List[TJobDefinition]) -> None:
    """Sets the access of every job that declares none, see `get_job_access`. Changes `jobs` in
    place."""
    for job_def in jobs:
        if job_def.get("access") is None:
            job_def["access"] = get_job_access(job_def)


def attach_job_profiles(
    jobs: List[TJobDefinition], environment: TEnvironmentDefinition
) -> List[str]:
    """Gives every job its profile of `environment`, see `resolve_job_profile`. A job that
    declares a profile and no `data` access gets the data access of that profile. Changes `jobs`
    in place.

    Returns:
        List[str]: A warning for each job whose declared profile gives another data access or
            has no settings files. One more warning for each profile that jobs without a
            declared profile, other than the workspace dashboard, get in place of their default
            profile.
    """
    warnings: List[str] = []
    fallbacks: Dict[Tuple[TProfileDataAccess, str], List[str]] = {}
    for job_def in jobs:
        declared = (job_def.get("require") or {}).get("profile")
        resolved = resolve_job_profile(job_def, environment)
        if resolved.warning and declared:
            warnings.append(resolved.warning)
        # the dashboard runs with the write profile when the read profile has no settings files
        elif resolved.warning and job_def["job_ref"] != DASHBOARD_JOB_REF:
            key = (resolved.data_access, resolved.profile)
            fallbacks.setdefault(key, []).append(job_def["job_ref"])
        access = job_def.get("access") or {}
        if declared and "data" not in access:
            job_def["access"] = {**access, "data": get_data_access_verbs(resolved.data_access)}
        require: Dict[str, Any] = dict(job_def.get("require") or {})
        require["profile"] = resolved.profile
        job_def["require"] = require  # type: ignore[typeddict-item]
    for (data_access, profile), job_refs in fallbacks.items():
        warnings.append(
            _format_profile_fallback_warning(environment, data_access, profile, job_refs)
        )
    return warnings


def _format_profile_fallback_warning(
    environment: TEnvironmentDefinition,
    data_access: TProfileDataAccess,
    profile: str,
    job_refs: List[str],
) -> str:
    env = environment["name"]
    needed = format_data_access(data_access)
    given = format_data_access(get_profile_data_access(environment["profiles"][profile]))
    listed = ", ".join(f"`{job_ref}`" for job_ref in job_refs[:MAX_LISTED_JOB_REFS])
    if len(job_refs) > MAX_LISTED_JOB_REFS:
        listed += ", ..."
    if len(job_refs) == 1:
        falls_back = f"1 job ({listed}) that declares {needed} runs with `{profile}` ({given})"
    else:
        falls_back = (
            f"{len(job_refs)} jobs ({listed}) that declare {needed} run with `{profile}` ({given})"
        )
    if default := get_default_profile_for_env(environment, data_access):
        return (
            f"profile `{default}` has no settings files: {falls_back}. Create the settings files"
            f" with `dlthub profile add {default}` to give them {needed}."
        )
    missing = "without data access" if data_access == "none" else f"with {needed}"
    return (
        f"environment `{env}` has no profile {missing}: {falls_back}. Add one with"
        f" `dlthub profile add {env}-{data_access} --access {data_access} --environment {env}`."
    )


def compute_default_trigger(job_def: TJobDefinition) -> Optional[TTrigger]:
    """Pick the default trigger for a job: prefer schedule/every, else first eligible trigger."""
    default: Optional[TTrigger] = None
    for t in job_def.get("triggers", []):
        parsed = parse_trigger(t)
        if parsed.type in ("schedule", "every"):
            return t
        if default is None and parsed.type not in NO_DEFAULT_TRIGGER_TYPES:
            default = t
    return default


def _snap_declared_interval(job_def: TJobDefinition) -> Tuple[Optional[TIntervalSpec], List[str]]:
    """Declared interval of a `schedule:` job with its bounds on cron ticks in UTC, `None` when
    nothing changes. Also returns a warning for each bound that is not a cron tick."""
    declared = job_def.get("interval")
    cron_expr = maybe_parse_schedule(job_def)
    if not declared or not cron_expr:
        return None, []
    try:
        tzinfo = to_tzinfo(job_def.get("require", {}).get("timezone", "UTC"))
    except InvalidTimezoneName:
        # reported by `validate_job_definition`
        return None, []
    raw_bounds: Dict[str, Any] = dict(declared)
    snapped: Dict[str, Any] = dict(declared)
    warnings: List[str] = []
    for key, bound in zip(("start", "end"), _interval.resolve_declared_interval(job_def)):
        if bound is None:
            continue
        raw = raw_bounds[key]
        if ensure_datetime_in_tz(raw, tzinfo) != bound:
            warnings.append(
                f"job {job_def['job_ref']!r} interval {key} ({raw}) is not a cron tick for"
                f" {cron_expr!r}, snapped backward to {bound.isoformat()}"
            )
        # the runtime reads a naive value as UTC
        if ensure_datetime_in_tz(raw, timezone.utc) != bound:
            snapped[key] = bound.isoformat()
    if snapped == raw_bounds:
        return None, warnings
    return cast(TIntervalSpec, snapped), warnings


def _get_empty_interval_error(job_def: TJobDefinition) -> Optional[str]:
    """An error when the declared interval of `job_def` ends at or before its start, after
    `schedule:` snaps both bounds back to cron ticks."""
    try:
        to_tzinfo(job_def.get("require", {}).get("timezone", "UTC"))
    except InvalidTimezoneName:
        # reported by `validate_job_definition`
        return None
    start, end = _interval.resolve_declared_interval(job_def)
    if end is None or start < end:
        return None
    return (
        f"job {job_def['job_ref']!r} interval is empty: its end {end.isoformat()} is not after"
        f" its start {start.isoformat()}"
    )


def _runs_concurrently_on_watermark(job_def: TJobDefinition) -> bool:
    """Whether runs of a `schedule:` or `every:` job can start at the same watermark: its
    concurrency is not 1 and its `interval.mode` is not `parallel`."""
    if not any(t.startswith(("schedule:", "every:")) for t in job_def.get("triggers", [])):
        return False
    interval = job_def.get("interval")
    if interval is not None and interval.get("mode") == "parallel":
        return False
    return (job_def.get("execute") or {}).get("concurrency") != 1


def validate_job_definition(
    job_def: TJobDefinition,
    raise_on_error: bool = False,
    validate_dict: bool = False,
) -> JobValidationResult:
    """Validate a single job definition (self-contained checks only).

    Parses triggers and freshness constraints for format errors, checks
    type/trigger consistency, interval alignment, and dashboard constraints.

    Args:
        job_def: The job definition to validate.
        raise_on_error: If True, raise InvalidJobDefinition when errors found.
        validate_dict: If True, first check `job_def` against `TJobDefinition`, stop on error.

    Raises:
        InvalidJobDefinition: When raise_on_error is True and validation fails.
    """
    if validate_dict:
        try:
            validation.validate_dict(TJobDefinition, job_def, ".", validator_f=_newtype_validator)
        except DictValidationException as e:
            result = JobValidationResult(errors=[str(e)], warnings=[])
            if raise_on_error:
                raise InvalidJobDefinition(job_def.get("job_ref", ""), result) from e
            return result

    errors: List[str] = []
    warnings: List[str] = []
    ref = job_def["job_ref"]

    # validate job_ref format
    try:
        section, name_part = parse_job_ref(ref)
    except InvalidJobRef as e:
        errors.append(str(e))
    else:
        # 'py' is reserved to avoid clashes with .py file extensions in
        # filesystem-mapped paths and module imports
        if section == "py":
            errors.append(f"job {ref!r}: section 'py' is reserved")
        if name_part == "py":
            errors.append(f"job {ref!r}: name 'py' is reserved")

    # parse triggers — collect format errors and trigger types
    trigger_types: Set[str] = set()
    for t in job_def.get("triggers", []):
        try:
            parsed = parse_trigger(t)
            trigger_types.add(parsed.type)
            if parsed.type in _JOB_EVENT_TRIGGERS and parsed.expr == ref:
                errors.append(
                    f"job {ref!r}: trigger {t!r} makes the job trigger itself, which never"
                    " terminates"
                )
        except InvalidTrigger as e:
            errors.append(f"job {ref!r}: {e}")

    # parse freshness constraints
    is_fresh_upstreams: Set[str] = set()
    for constraint in job_def.get("freshness", []):
        try:
            fc = parse_freshness_constraint(constraint)
        except InvalidFreshnessConstraint as e:
            errors.append(f"job {ref!r}: {e}")
            continue
        if fc.type == "job.is_fresh":
            is_fresh_upstreams.add(fc.expr)
    freshness_options = job_def.get("freshness_options") or {}
    if not isinstance(freshness_options, Mapping):
        errors.append(f"job {ref!r}: freshness_options must map upstream job refs to options")
        freshness_options = {}
    for us_ref, options in freshness_options.items():
        if us_ref not in is_fresh_upstreams:
            errors.append(
                f"job {ref!r}: freshness_options set for {us_ref!r} which has no job.is_fresh"
                " constraint"
            )
        try:
            normalize_freshness_options(options)
        except InvalidFreshnessOptions as e:
            errors.append(f"job {ref!r}: {e}")

    if (access := job_def.get("access")) is not None:
        try:
            normalize_access(access)
        except ValueError as e:
            errors.append(f"job {ref!r}: {e}")

    execute = job_def.get("execute")
    retry = execute.get("retry") if isinstance(execute, Mapping) else None
    if retry is not None:
        try:
            validate_retry_spec(retry)
        except ValueError as e:
            errors.append(f"job {ref!r}: {e}")

    # job type vs trigger consistency
    job_type = job_def["entry_point"]["job_type"]
    if job_type == "batch" and "http" in trigger_types:
        errors.append(f"batch job {ref!r} has http trigger — use interactive job type")
    if job_type == "interactive" and "http" not in trigger_types:
        warnings.append(f"interactive job {ref!r} has no http trigger")

    # interval validation
    has_interval = "interval" in job_def
    interval_trigger_count = sum(
        1
        for t in job_def.get("triggers", [])
        if t.startswith("schedule:") or t.startswith("every:")
    )
    if interval_trigger_count > 1:
        errors.append(
            f"job {ref!r} has multiple interval-generating triggers"
            " (only one schedule: or every: allowed)"
        )
    if has_interval and "schedule" not in trigger_types and "every" not in trigger_types:
        errors.append(f"job {ref!r} has interval but no schedule or every trigger")
    if has_interval and "schedule" in trigger_types:
        warnings.extend(_snap_declared_interval(job_def)[1])
    if has_interval and interval_trigger_count == 1 and trigger_types & {"schedule", "every"}:
        empty_interval_error = _get_empty_interval_error(job_def)
        if empty_interval_error:
            errors.append(empty_interval_error)

    if job_def.get("incremental_mode") == "interval" and not has_interval:
        warnings.append(f"job {ref!r} has incremental_mode 'interval' but no interval")

    refresh_propagation = job_def.get("refresh_propagation")
    if job_def.get("auto_refresh_pipeline_mode") and refresh_propagation in ("block", "skip"):
        warnings.append(
            f"job {ref!r} has auto_refresh_pipeline_mode but refresh_propagation"
            f" {refresh_propagation!r} prevents refresh runs"
        )
    if refresh_propagation == "skip" and not has_interval:
        warnings.append(
            f"job {ref!r} has refresh_propagation 'skip' but no interval. A refresh makes it"
            " process its data again from its upstream data start or its last tick. Declare"
            " interval.start where the data that it keeps ends."
        )

    require = job_def.get("require") or {}
    if "timezone" in require:
        try:
            to_tzinfo(require["timezone"])
        except InvalidTimezoneName as e:
            errors.append(f"job {ref!r}: {e}")
    instance = require.get("instance")
    if instance is not None and not isinstance(instance, dict):
        errors.append(f"job {ref!r}: require.instance must be an object")

    # dashboard job constraints
    if ref == DASHBOARD_JOB_REF:
        ep = job_def["entry_point"]
        expose = job_def.get("expose", {})
        if ep["job_type"] != "interactive":
            errors.append(f"dashboard job {DASHBOARD_JOB_REF!r} must be interactive")
        if expose.get("interface") != "gui":
            errors.append(f"dashboard job {DASHBOARD_JOB_REF!r} must have gui interface")
        if expose.get("category") != "dashboard":
            errors.append(f"dashboard job {DASHBOARD_JOB_REF!r} must have dashboard category")

    result = JobValidationResult(errors=errors, warnings=warnings)
    if raise_on_error and result.errors:
        raise InvalidJobDefinition(ref, result)
    return result


def validate_manifest(
    manifest: TJobsDeploymentManifest, raise_on_error: bool = False
) -> ManifestValidationResult:
    """Validate a deployment manifest structurally and for consistency.

    Args:
        manifest: The manifest to validate.
        raise_on_error: If True, raise InvalidManifest when errors found.

    Raises:
        InvalidManifest: When raise_on_error is True and validation fails.
    """
    errors: List[str] = []
    warnings: List[str] = []
    unresolved: Dict[str, List[str]] = {}

    try:
        validation.validate_dict(
            TJobsDeploymentManifest, manifest, ".", validator_f=_newtype_validator
        )
    except DictValidationException as e:
        errors.append(str(e))
        result = ManifestValidationResult(
            is_valid=False, errors=errors, warnings=warnings, unresolved_triggers=unresolved
        )
        if raise_on_error:
            raise InvalidManifest(result) from e
        return result

    jobs = manifest.get("jobs", [])

    # per-job validation
    for job_def in jobs:
        job_result = validate_job_definition(job_def)
        errors.extend(job_result.errors)
        warnings.extend(job_result.warnings)
        if job_def["engine_version"] != manifest["engine_version"]:
            errors.append(
                f"job {job_def['job_ref']!r} is written for engine {job_def['engine_version']},"
                f" the manifest for engine {manifest['engine_version']}"
            )

    # duplicate job refs
    seen_refs: Set[str] = set()
    for job_def in jobs:
        ref = job_def["job_ref"]
        if ref in seen_refs:
            errors.append(f"duplicate job_ref: {ref!r}")
        seen_refs.add(ref)

    # duplicate entry points
    seen_entry_points: Dict[str, str] = {}
    for job_def in jobs:
        ep = job_def["entry_point"]
        key = f"{ep['module']}:{ep.get('function')}"
        if key in seen_entry_points:
            warnings.append(
                f"jobs {seen_entry_points[key]!r} and {job_def['job_ref']!r}"
                f" share the same entry point {key!r}"
            )
        seen_entry_points[key] = job_def["job_ref"]

    # unresolved job event triggers — manifest must be self-contained
    for job_def in jobs:
        for trigger in job_def.get("triggers", []):
            parsed = parse_trigger(trigger)
            if parsed.type in ("job.success", "job.fail") and parsed.expr not in seen_refs:
                unresolved.setdefault(job_def["job_ref"], []).append(str(parsed.expr))

    if unresolved:
        for job_ref, refs in unresolved.items():
            errors.append(
                f"job {job_ref!r} has triggers referencing unknown jobs: {refs}. Did you add"
                " jobs to __all__?"
            )

    # freshness upstream resolution (requires cross-job lookup)
    jobs_by_ref = {j["job_ref"]: j for j in jobs}
    concurrent_upstreams: Set[str] = set()
    for job_def in jobs:
        ref = job_def["job_ref"]
        for constraint in job_def.get("freshness", []):
            try:
                fc = parse_freshness_constraint(constraint)
            except InvalidFreshnessConstraint:
                continue  # already reported by validate_job_definition
            us_ref = fc.expr
            us_job = jobs_by_ref.get(TJobRef(us_ref))
            if us_job is None:
                errors.append(f"job {ref!r} has freshness constraint on unknown job {us_ref!r}")
                continue

            if fc.type == "job.is_matching_interval_fresh":
                if not _interval.INTERVAL_FRESHNESS_ENABLED:
                    raise NotImplementedError(
                        f"job {ref!r} declares {fc.type!r} on {us_ref!r}: not yet implemented"
                    )
                if "interval" not in us_job:
                    errors.append(
                        f"job {ref!r} has {fc.type} constraint on {us_ref!r}"
                        " but upstream has no interval"
                    )
                    continue
                if not maybe_parse_schedule(us_job):
                    errors.append(
                        f"job {ref!r} has {fc.type} constraint on {us_ref!r}"
                        " but upstream has no schedule trigger"
                    )
            elif fc.type == "job.is_fresh":
                if us_job["entry_point"]["job_type"] == "interactive":
                    errors.append(
                        f"job {ref!r} has {fc.type} constraint on {us_ref!r}"
                        " but upstream is an interactive job"
                    )
                elif us_ref not in concurrent_upstreams and _runs_concurrently_on_watermark(us_job):
                    concurrent_upstreams.add(us_ref)
                    concurrency = (us_job.get("execute") or {}).get("concurrency")
                    limit = (
                        "no concurrency limit"
                        if concurrency is None
                        else (f"concurrency {concurrency}")
                    )
                    warnings.append(
                        f"job {ref!r} reads job {us_ref!r} with {fc.type}. The upstream has"
                        f" {limit}, so its runs can start at the same watermark and process the"
                        " same interval"
                    )

    result = ManifestValidationResult(
        is_valid=len(errors) == 0,
        errors=errors,
        warnings=warnings,
        unresolved_triggers=unresolved,
    )
    if raise_on_error and not result.is_valid:
        raise InvalidManifest(result)
    return result


@contextmanager
def _suppress_framework_noise() -> Iterator[None]:
    """Suppress noisy output from frameworks during module import."""

    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        yield


def import_deployment_module(module_name: str) -> ModuleType:
    """Import a deployment module with pipeline execution and framework noise suppressed."""
    with no_pipeline_execution(), _suppress_framework_noise():
        return import_module(module_name)


def default_dashboard_job() -> TJobDefinition:
    """Default workspace dashboard job definition."""
    return {
        "engine_version": MANIFEST_ENGINE_VERSION,
        "job_ref": DASHBOARD_JOB_REF,
        "entry_point": TEntryPoint(
            module="dlt._workspace.helpers.dashboard.dlt_dashboard",
            function=None,
            job_type="interactive",
            launcher=LAUNCHER_DASHBOARD,
        ),
        "expose": TExposeSpec(
            interface="gui",
            category="dashboard",
            manual=True,
        ),
        "triggers": [TTrigger("http:")],
        "execute": TExecuteSpec(concurrency=1),
        "require": {"dependency_groups": [DASHBOARD_JOB_REF]},
        "description": "Workspace dashboard",
    }


def should_deploy_dashboard(
    module_name: str, environment: Optional[TEnvironmentDefinition]
) -> bool:
    """True when the manifest of module `module_name` for `environment` gets the workspace
    dashboard. A local run always gets it."""
    if environment is None:
        return True
    deploy = environment.get("deploy_dashboard")
    if deploy is None:
        # a strict environment may have no profile with read data access for the dashboard
        deploy = bool(environment.get("default")) and not environment.get("strict_access", False)
    deployment_module = environment.get("deployment_module", DEFAULT_DEPLOYMENT_MODULE)
    return deploy and module_name == _resolve_module_name(deployment_module)


def default_dashboard_manifest(
    environment: Optional[TEnvironmentDefinition],
) -> TJobsDeploymentManifest:
    """A manifest with only the workspace dashboard job for `environment`. It has no jobs when the
    environment deploys no dashboard, see `should_deploy_dashboard`."""
    module = ModuleType(_resolve_module_name(get_deployment_module_for_env(environment)))
    module.__all__ = []  # type: ignore[attr-defined]
    manifest, _ = generate_manifest(module, environment)
    return manifest


def generate_manifest(
    deployment_module: ModuleType,
    environment: Optional[TEnvironmentDefinition],
    use_all: bool = True,
) -> Tuple[TJobsDeploymentManifest, List[str]]:
    """Generate a deployment manifest from a deployment module.

    Discovers jobs by inspecting module-level objects: `JobFactory` instances
    and framework modules (marimo, FastMCP, streamlit).

    With `environment`, the manifest is for a deployment to that environment. Every job that
    declares no `require.profile` gets the default profile of the environment for the data access
    that it declares (`attach_job_profiles`). The manifest records the environment. The caller
    imports `deployment_module` with the default write profile of the environment active, see
    `activate_environment`. Without an environment, the jobs keep their declared profiles: a
    local run uses the active profile for every job. `should_deploy_dashboard` decides if the
    manifest gets the workspace dashboard.

    Args:
        deployment_module (ModuleType): The imported deployment module.
        environment (Optional[TEnvironmentDefinition]): The environment that the deployment is
            made to, with its profiles. `None` is a local run.
        use_all (bool): If `True`, only names in `__all__` are discovered.
            If `False`, scans `__dir__()` directly (for ad-hoc deployments).

    Returns:
        Tuple of (manifest, warnings). Warnings include non-discoverable names.

    Raises:
        JobProfileNotInEnvironment: A job declares a profile outside the environment.
        JobProfileAccessMismatch: The environment is strict about access, and the profile that
            a job declares gives another data access or has no settings files.
        ProfileDataAccessNotAvailable: The environment has no profile for a job.
    """
    warnings: List[str] = []
    jobs: List[TJobDefinition] = []

    # first: check if the deployment module itself is a framework app
    self_job = detect_module_job(deployment_module)
    if self_job is not None:
        jobs.append(self_job)
    else:
        # scan module contents for JobFactory instances and sub-modules
        has_all = hasattr(deployment_module, "__all__")
        iterate_all = has_all and use_all
        if iterate_all:
            names = list(deployment_module.__all__)
        else:
            if not has_all and use_all:
                warnings.append(
                    f"module {deployment_module.__name__!r} has no __all__, scanning full"
                    " dictionary instead. Consider adding all jobs and modules you want to deploy"
                    " to __all__ this prevents accidental deployments and avoids costly detection"
                    " for all elements of the module."
                )
            names = dir(deployment_module)

        for name in names:
            obj = getattr(deployment_module, name, None)
            if obj is None and iterate_all:
                warnings.append(f"name {name!r} listed in __all__ but not found in module")
                continue

            if isinstance(obj, JobFactory):
                # an agent job without a function has no module for its entry point and section
                if isinstance(obj, AgentJobFactory) and not obj.has_function:
                    obj.bind_module_attr(deployment_module.__name__, name)
                jobs.append(obj.to_job_definition())
            elif isinstance(obj, ModuleType):
                # __all__: trust the user; __dir__ scan: filter to local modules
                if not iterate_all and not is_local_module(obj, deployment_module):
                    continue
                framework_job = detect_module_job(obj)
                if framework_job is not None:
                    jobs.append(framework_job)
                else:
                    local_job = detect_local_module(obj, deployment_module)
                    if local_job is not None:
                        jobs.append(local_job)
            else:
                if iterate_all and not name.startswith("_"):
                    warnings.append(f"name {name!r} is not a recognized job or framework module")

        # Ad-hoc fallback: if scanning produced no user jobs and the deployment
        # module is itself a plain local Python file, promote it as a batch job.
        if not jobs and not use_all:
            self_local = detect_local_module(deployment_module, deployment_module)
            if self_local is not None:
                jobs.append(self_local)

    # an ad-hoc deployment runs only the jobs that it names
    if (
        use_all
        and should_deploy_dashboard(deployment_module.__name__, environment)
        and not any(j["job_ref"] == DASHBOARD_JOB_REF for j in jobs)
    ):
        jobs.append(default_dashboard_job())

    if environment is not None:
        warnings.extend(attach_job_profiles(jobs, environment))
    attach_job_access(jobs)

    # a stored manifest holds only concrete triggers: expand before default_trigger and validation
    warnings.extend(expand_trigger_selectors(jobs))

    # set expose.manual default and compute default_trigger
    for job_def in jobs:
        expose = job_def.setdefault("expose", {})
        expose.setdefault("manual", True)

        default = compute_default_trigger(job_def)
        if default is not None:
            job_def["default_trigger"] = default

        snapped_interval, interval_warnings = _snap_declared_interval(job_def)
        if snapped_interval is not None:
            job_def["interval"] = snapped_interval
        warnings.extend(interval_warnings)

    manifest: TJobsDeploymentManifest = {
        "engine_version": MANIFEST_ENGINE_VERSION,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "deployment_module": deployment_module.__name__,
        "jobs": jobs,
    }
    if environment is not None:
        manifest["environment"] = environment["name"]

    # use only the first non-empty line of the module docstring as the workspace description
    raw_doc = getattr(deployment_module, "__doc__", None) or ""
    first_line = raw_doc.strip().split("\n", 1)[0].strip()
    if first_line:
        manifest["description"] = first_line

    tags = getattr(deployment_module, "__tags__", None)
    if tags:
        manifest["tags"] = list(tags)

    for plugin_warnings in plugins.manager().hook.plug_deployment_manifest_processor(
        manifest=manifest, environment=environment
    ):
        warnings.extend(plugin_warnings or [])
    return manifest, warnings


def _resolve_module_name(name_or_path: str) -> str:
    """Convert a file path to a module name, or return as-is if already a module name."""
    if name_or_path.endswith(".py"):
        name_or_path = name_or_path[:-3]
    if os.sep in name_or_path or "/" in name_or_path:
        name_or_path = name_or_path.replace(os.sep, ".").replace("/", ".")
    return name_or_path.lstrip(".")


def get_deployment_module_file(name_or_path: str) -> str:
    """The file of the deployment module `name_or_path` as messages show it, like `pkg/mod.py`."""
    return _resolve_module_name(name_or_path).replace(".", "/") + ".py"


def is_module_missing(ex: ImportError, name_or_path: str) -> bool:
    """True when `ex` says that module `name_or_path` or one of its packages does not exist, False
    when an import inside the module failed."""
    module_name = _resolve_module_name(name_or_path)
    return (
        isinstance(ex, ModuleNotFoundError)
        and ex.name is not None
        and (module_name == ex.name or module_name.startswith(ex.name + "."))
    )


def manifest_from_module(
    name_or_path: Optional[str],
    environment: Optional[TEnvironmentDefinition],
    use_all: bool = True,
    isolated: bool = False,
) -> Tuple[TJobsDeploymentManifest, List[str]]:
    """Imports a module, generates a manifest for `environment` (see `generate_manifest`) and
    validates it.

    dlt imports the deployment module with the active profile. The module can declare jobs per
    profile or per environment. The caller activates the default write profile of `environment`
    first, see `activate_environment`. An imported module stays in `sys.modules`, so manifests
    for several environments in one process need `isolated`.

    Args:
        name_or_path: Python module name or file path. `None` is the deployment module of
            `environment`, see `get_deployment_module_for_env`.
        environment: The environment that the deployment is made to, `None` for a local run.
        use_all: Use `__all__` for job discovery.
        isolated: Run in a subprocess to avoid polluting the current interpreter. The subprocess
            imports with the default write profile of `environment`. Without an environment, it
            imports with the profile that `WORKSPACE__PROFILE` or `.dlt/profile-name` names.

    Returns:
        Tuple of (manifest, warnings).

    Raises:
        InvalidManifest: If the generated manifest fails validation.
        JobProfileNotInEnvironment: A job declares a profile outside the environment.
        JobProfileAccessMismatch: The environment is strict about access, and the profile that
            a job declares gives another data access or has no settings files.
        ProfileDataAccessNotAvailable: The environment has no profile for a job.
    """
    if name_or_path is None:
        name_or_path = get_deployment_module_for_env(environment)
    if isolated:
        return _manifest_from_module_isolated(name_or_path, environment, use_all)
    return _manifest_from_module_inprocess(name_or_path, environment, use_all)


def _manifest_from_module_isolated(
    name_or_path: str, environment: Optional[TEnvironmentDefinition], use_all: bool
) -> Tuple[TJobsDeploymentManifest, List[str]]:
    worker = "dlt._workspace.deployment._manifest_worker"
    cmd = [sys.executable, "-m", worker, name_or_path]
    if not use_all:
        cmd.append("--no-use-all")
    if environment is not None:
        cmd += ["--environment", json.dumps(environment)]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    return _parse_worker_result(proc.stdout, proc.stderr, proc.returncode)


_WORKER_ERROR_TYPES: Dict[str, Type[Exception]] = {
    "ModuleNotFoundError": ModuleNotFoundError,
    "ImportError": ImportError,
    "SyntaxError": SyntaxError,
}
"""Import failures the worker reports, rebuilt from the message and the module name."""


def _validation_error_types() -> Dict[str, Type[DeploymentValidationError]]:
    """Every `DeploymentValidationError` subclass loaded so far, by name."""
    found: Dict[str, Type[DeploymentValidationError]] = {}
    pending = [DeploymentValidationError]
    while pending:
        cls = pending.pop()
        for sub in cls.__subclasses__():
            if sub.__name__ not in found:
                found[sub.__name__] = sub
                pending.append(sub)
    return found


def _raise_from_worker_payload(payload: Dict[str, Any]) -> None:
    msg = payload.get("error", "unknown error")
    error_type = payload.get("error_type", "")
    if validation_cls := _validation_error_types().get(error_type):
        raise validation_cls.from_message(msg)
    if exc_cls := _WORKER_ERROR_TYPES.get(error_type):
        if issubclass(exc_cls, ImportError):
            # `is_module_missing` tells a missing module from a failed import by the name
            raise exc_cls(msg, name=payload.get("name"))
        raise exc_cls(msg)
    raise InvalidManifest.from_message(msg)


def _parse_worker_result(
    stdout: str, stderr: str, returncode: int
) -> Tuple[TJobsDeploymentManifest, List[str]]:
    if returncode != 0:
        # only a decode failure means the worker died without a payload
        try:
            payload = json.typed_loads(stdout.strip())
        except ValueError:
            payload = None
        if isinstance(payload, dict) and "error" in payload:
            _raise_from_worker_payload(payload)
        raise InvalidManifest.from_message(
            stderr.strip() or stdout.strip() or f"worker exited with code {returncode}"
        )

    payload = json.typed_loads(stdout)
    if "error" in payload:
        _raise_from_worker_payload(payload)
    return payload["manifest"], payload["warnings"]


def _manifest_from_module_inprocess(
    name_or_path: str, environment: Optional[TEnvironmentDefinition], use_all: bool
) -> Tuple[TJobsDeploymentManifest, List[str]]:
    module_name = _resolve_module_name(name_or_path)

    # try importing as-is first (works for proper packages with relative imports),
    # fall back to adding cwd to sys.path for standalone modules
    try:
        mod = import_deployment_module(module_name)
    except ModuleNotFoundError:
        cwd = os.getcwd()
        if cwd not in sys.path:
            sys.path.insert(0, cwd)
        mod = import_deployment_module(module_name)
    manifest, gen_warnings = generate_manifest(mod, environment, use_all=use_all)
    result = validate_manifest(manifest, raise_on_error=True)
    return manifest, gen_warnings + result.warnings
