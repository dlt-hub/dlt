"""Tests for manifest validation, hashing, versioning, and IO."""

import json as stdlib_json
import os
from datetime import datetime, timezone  # noqa: I251
from copy import deepcopy
from io import BytesIO
from types import ModuleType
from typing import Any, Dict, List, Optional, Tuple, Type, Union

import pytest

from dlt.common.utils import clone_dict_nested

from dlt._workspace.deployment import interval as interval_mod
from dlt._workspace.deployment.decorators import job
from dlt._workspace.deployment.agent.exceptions import AgentComponentNotFound, InvalidAgentSpec
from dlt._workspace.deployment.exceptions import (
    DeploymentValidationError,
    InvalidFreshnessConstraint,
    InvalidJobDefinition,
    InvalidJobName,
    InvalidJobRef,
    InvalidJobSchema,
    InvalidJobSection,
    InvalidManifest,
    InvalidTrigger,
    JobProfileAccessMismatch,
    JobProfileNotInEnvironment,
    JobValidationResult,
    ManifestEngineNoUpgradePath,
    ManifestValidationResult,
    ProfileDataAccessNotAvailable,
)
from dlt._workspace.deployment.manifest import (
    DASHBOARD_JOB_REF,
    InvalidManifest,
    attach_job_access,
    attach_job_profiles,
    bump_manifest_version,
    compute_default_trigger,
    generate_manifest_hash,
    get_job_access,
    get_legacy_job_profile,
    hash_job_definition,
    load_manifest,
    generate_manifest,
    migrate_job_definition,
    migrate_manifest,
    resolve_job_profile,
    save_manifest,
    validate_job_definition,
    validate_manifest,
)
from dlt._workspace.deployment.typing import (
    BACKGROUND_AGENT_CATEGORY,
    MANIFEST_ENGINE_VERSION,
    TEntryPoint,
    TExecuteSpec,
    TJobDefinition,
    TJobRef,
    TJobsDeploymentManifest,
    TJobType,
    TTrigger,
)

from dlt._workspace.typing import TWorkspaceAccess
from dlt._workspace.workspace_definition import create_built_in_workspace_definition

from tests.workspace.manifest_utils import make_job, make_manifest, manifest_case_path
from tests.workspace.utils import full_environment


@pytest.fixture
def enable_interval_freshness(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(interval_mod, "INTERVAL_FRESHNESS_ENABLED", True)


def _make_job(
    job_ref: str,
    job_type: TJobType = "batch",
    triggers: Optional[List[str]] = None,
    **kwargs: Any,
) -> TJobDefinition:
    return make_job(job_ref, job_type=job_type, triggers=triggers, **kwargs)


_make_manifest = make_manifest


def test_valid_manifest() -> None:
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.batch1", triggers=["schedule:0 8 * * *"]),
            _make_job(
                "jobs.mod.api",
                job_type="interactive",
                triggers=["http:"],
                expose={"interface": "rest_api"},
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    assert result.errors == []


@pytest.mark.parametrize(
    "timeout_spec",
    [
        {"timeout": 7200, "grace_period": 30},
        {"timeout": 7200.0, "grace_period": 30.0},
        {"timeout": 7200},
        {"grace_period": 10},
    ],
    ids=["int-both", "float-both", "int-timeout-only", "int-grace-only"],
)
def test_valid_manifest_timeout_accepts_int_and_float(timeout_spec: Dict[str, Any]) -> None:
    """TTimeoutSpec fields accept both int and float."""
    manifest = _make_manifest([_make_job("jobs.mod.j", execute={"timeout": timeout_spec})])
    result = validate_manifest(manifest)
    assert result.is_valid, result.errors


def _stored_retry(**overrides: Any) -> Dict[str, Any]:
    policy: Dict[str, Any] = {
        "max_retries": 1,
        "initial_delay": 30,
        "backoff": 2.0,
        "max_delay": 3600,
        "jitter": True,
    }
    policy.update(overrides)
    return policy


@pytest.mark.parametrize(
    "retry",
    [
        {
            "max_retries": 3,
            "initial_delay": 30,
            "backoff": 2.0,
            "max_delay": 3600,
            "jitter": True,
        },
        {"max_retries": 0, "initial_delay": 1.5, "backoff": 2, "max_delay": 90.0, "jitter": False},
        {"max_retries": 3, "initial_delay": 0.5, "backoff": 2.0, "max_delay": 3600, "jitter": True},
        {"max_retries": 1, "initial_delay": 30, "backoff": 1, "max_delay": 3600, "jitter": True},
        {"max_retries": 1, "initial_delay": 30, "backoff": 1.0, "max_delay": 3600, "jitter": True},
        {"max_retries": 1, "initial_delay": 30, "backoff": 100, "max_delay": 3600, "jitter": True},
        {"max_retries": 2, "initial_delay": 30, "backoff": 2.0, "max_delay": 10, "jitter": True},
        {"max_retries": 2, "initial_delay": 120, "backoff": 2.0, "max_delay": 60, "jitter": True},
    ],
    ids=[
        "full",
        "mixed-numbers",
        "initial-delay-half",
        "backoff-1",
        "backoff-1-float",
        "backoff-100",
        "max-delay-below-initial",
        "max-delay-below-larger-initial",
    ],
)
def test_manifest_accepts_execute_retry(retry: Dict[str, Any]) -> None:
    """A normalized `execute.retry` is valid on the manifest."""
    job = _make_job("jobs.mod.j", execute={"concurrency": 1, "retry": retry})
    result = validate_manifest(_make_manifest([job]))
    assert result.is_valid, result.errors
    assert validate_job_definition(job).errors == []


@pytest.mark.parametrize(
    "retry,manifest_fragment,job_message",
    [
        pytest.param("3", "invalid type", "mapping with max_retries", id="string"),
        pytest.param({"max_retries": 3}, "initial_delay", "initial_delay", id="partial"),
        pytest.param(
            {**_stored_retry(), "extra": 1},
            "unexpected",
            "unexpected fields",
            id="unexpected-field",
        ),
        pytest.param(
            _stored_retry(max_retries=3.0),
            "invalid type",
            "max_retries must be an integer from 0 to 10.",
            id="float-max-retries",
        ),
        pytest.param(
            _stored_retry(max_retries="3"),
            "invalid type",
            "max_retries must be an integer from 0 to 10.",
            id="digit-string",
        ),
        pytest.param(
            _stored_retry(initial_delay="30s"),
            "invalid type",
            "initial_delay must be a finite number.",
            id="period-string",
        ),
        pytest.param(
            _stored_retry(initial_delay="30"),
            "invalid type",
            "initial_delay must be a finite number.",
            id="bare-delay-string",
        ),
        pytest.param(
            _stored_retry(backoff="1.5"),
            "invalid type",
            "backoff '1.5' must be a number.",
            id="backoff-string",
        ),
        pytest.param(
            _stored_retry(jitter="false"),
            "invalid type",
            "jitter must be a boolean.",
            id="jitter-string",
        ),
        pytest.param(
            _stored_retry(jitter=1),
            "invalid type",
            "jitter must be a boolean.",
            id="jitter-int",
        ),
    ],
)
def test_manifest_rejects_execute_retry(
    retry: Any, manifest_fragment: str, job_message: str
) -> None:
    """A retry policy that is not the stored shape fails manifest validation."""
    job = _make_job("jobs.mod.j", execute={"concurrency": 1, "retry": retry})
    result = validate_manifest(_make_manifest([job]))
    assert result.is_valid is False
    assert manifest_fragment in result.errors[0]
    assert job_message in validate_job_definition(job).errors[0]


@pytest.mark.parametrize(
    "retry,message",
    [
        pytest.param(
            _stored_retry(max_retries=True),
            "max_retries must be an integer from 0 to 10.",
            id="max-retries-bool",
        ),
        pytest.param(
            _stored_retry(backoff=0.5),
            "backoff must be at least 1.",
            id="backoff-half",
        ),
        pytest.param(
            _stored_retry(backoff=100.01),
            "backoff must be at most 100.",
            id="backoff-above-100",
        ),
        pytest.param(
            _stored_retry(initial_delay=0),
            "initial_delay must be greater than zero.",
            id="initial-delay-zero",
        ),
        pytest.param(
            _stored_retry(initial_delay=float("nan")),
            "initial_delay must be a finite number.",
            id="initial-delay-nan",
        ),
        pytest.param(
            _stored_retry(max_delay=float("inf")),
            "max_delay must be a finite number.",
            id="max-delay-inf",
        ),
    ],
)
def test_manifest_rejects_retry_values(retry: Dict[str, Any], message: str) -> None:
    """Out-of-range `execute.retry` values fail the job and the manifest."""
    job = _make_job("jobs.mod.j", execute={"concurrency": 1, "retry": retry})
    result = validate_manifest(_make_manifest([job]))
    assert result.is_valid is False
    assert message in result.errors[0]
    assert message in validate_job_definition(job).errors[0]


def test_empty_manifest() -> None:
    result = validate_manifest(_make_manifest([]))
    assert result.is_valid
    assert result.errors == []


@pytest.mark.parametrize(
    "jobs_fn,expect_valid,error_frag,warning_frag",
    [
        # duplicate job ref
        (
            lambda: [_make_job("jobs.mod.same"), _make_job("jobs.mod.same")],
            False,
            "duplicate",
            None,
        ),
        # batch + http trigger = error
        (
            lambda: [_make_job("jobs.mod.bad", job_type="batch", triggers=["http:"])],
            False,
            "batch job",
            None,
        ),
        # interactive without http = warning
        (
            lambda: [
                _make_job(
                    "jobs.mod.odd",
                    job_type="interactive",
                    triggers=["schedule:0 8 * * *"],
                    expose={"interface": "gui"},
                )
            ],
            True,
            None,
            "no http trigger",
        ),
        # invalid trigger format
        (
            lambda: [_make_job("jobs.mod.bad", triggers=["not_a_trigger"])],
            False,
            None,
            None,
        ),
        # 'py' as section is reserved
        (
            lambda: [_make_job("jobs.py.foo")],
            False,
            "section 'py' is reserved",
            None,
        ),
        # 'py' as sectioned name is reserved
        (
            lambda: [_make_job("jobs.mod.py")],
            False,
            "name 'py' is reserved",
            None,
        ),
        # 'py' as module-level name is reserved
        (
            lambda: [_make_job("jobs.py")],
            False,
            "name 'py' is reserved",
            None,
        ),
    ],
    ids=[
        "duplicate-ref",
        "batch-http",
        "interactive-no-http",
        "invalid-trigger",
        "py-section-reserved",
        "py-sectioned-name-reserved",
        "py-module-name-reserved",
    ],
)
def test_validation_errors_and_warnings(jobs_fn, expect_valid, error_frag, warning_frag) -> None:
    result = validate_manifest(_make_manifest(jobs_fn()))
    assert result.is_valid == expect_valid
    if error_frag:
        assert any(error_frag in e for e in result.errors)
    if warning_frag:
        assert any(warning_frag in w for w in result.warnings)


def test_duplicate_entry_points_warning() -> None:
    manifest = _make_manifest([_make_job("jobs.mod.job_a"), _make_job("jobs.mod.job_b")])
    manifest["jobs"][0]["entry_point"]["function"] = "job_a"
    manifest["jobs"][1]["entry_point"]["function"] = "job_a"
    result = validate_manifest(manifest)
    assert result.is_valid
    assert any("same entry point" in w for w in result.warnings)


def test_unresolved_job_triggers() -> None:
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.a"),
            _make_job(
                "jobs.mod.b",
                triggers=["job.success:jobs.mod.a", "job.success:jobs.mod.missing"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert "jobs.mod.b" in result.unresolved_triggers
    assert "jobs.mod.missing" in result.unresolved_triggers["jobs.mod.b"]
    assert any("unknown jobs" in e and "Did you add jobs to __all__?" in e for e in result.errors)


def test_resolved_job_triggers() -> None:
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.upstream"),
            _make_job("jobs.mod.downstream", triggers=["job.success:jobs.mod.upstream"]),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    assert result.unresolved_triggers == {}


def test_interval_without_schedule_or_every_trigger() -> None:
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a", triggers=["manual:jobs.mod.a"], interval={"start": "2024-01-01"}
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert any("no schedule or every" in e for e in result.errors)


def test_interval_with_every_trigger_valid() -> None:
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.a", triggers=["every:5m"], interval={"start": "2024-01-01"}),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid, f"errors: {result.errors}"


def test_freshness_constraint_on_non_interval_upstream(enable_interval_freshness: None) -> None:
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.up", triggers=["schedule:0 0 * * *"]),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01"},
                freshness=["job.is_matching_interval_fresh:jobs.mod.up"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert any("upstream has no interval" in e for e in result.errors)


def test_is_matching_interval_fresh_disabled_raises() -> None:
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.up",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01"},
            ),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01"},
                freshness=["job.is_matching_interval_fresh:jobs.mod.up"],
            ),
        ]
    )
    with pytest.raises(NotImplementedError, match="not yet implemented"):
        validate_manifest(manifest)


def test_incremental_mode_interval_without_interval_warns() -> None:
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.a", triggers=["schedule:0 0 * * *"], incremental_mode="interval"),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    assert any("incremental_mode" in w and "no interval" in w for w in result.warnings)


@pytest.mark.parametrize("policy", ["block", "skip"])
def test_auto_refresh_pipeline_mode_without_refresh_warns(policy: str) -> None:
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["manual:jobs.mod.a"],
                auto_refresh_pipeline_mode="drop_sources",
                refresh_propagation=policy,
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    assert any(
        "auto_refresh_pipeline_mode" in w and policy in w and "prevents refresh runs" in w
        for w in result.warnings
    )


@pytest.mark.parametrize(
    "interval,expected_warning",
    [(None, True), ({"start": "2024-01-01T00:00:00Z"}, False)],
    ids=["no-interval", "declared-start"],
)
def test_skip_job_without_interval_start_warns(
    interval: Optional[Dict[str, str]], expected_warning: bool
) -> None:
    fields: Dict[str, Any] = {"interval": interval} if interval else {}
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["schedule:0 0 * * *"],
                refresh_propagation="skip",
                **fields,
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    assert any("'skip' but no interval" in w for w in result.warnings) is expected_warning


@pytest.mark.parametrize(
    "profile_name,fields,access",
    [
        ("prod", {}, {"data": ["read", "write"]}),
        ("access", {}, {"data": ["read"]}),
        ("access", {"access": {"local": ["read"]}}, {"local": ["read"], "data": ["read"]}),
    ],
    ids=["write-profile", "read-profile", "other-axis-declared"],
)
def test_attach_takes_data_access_of_declared_profile(
    profile_name: str, fields: Dict[str, Any], access: TWorkspaceAccess
) -> None:
    """A batch job that declares a profile and no data access keeps the profile and needs its
    data access."""
    job = make_job(
        "jobs.mod.synced",
        triggers=["schedule:0 0 * * *"],
        require={"profile": profile_name},
        **fields,
    )
    environment = create_built_in_workspace_definition()["environments"]["prod"]
    assert attach_job_profiles([job], environment) == []
    assert job["require"]["profile"] == profile_name
    assert job["access"] == access


TProfileResult = Tuple[Union[str, Type[Exception]], Optional[str]]
"""The profile with its warning, or the exception that the job fails with and a part of its
message."""

NO_PROFILE_FOR_NONE = "Add one with `dlthub profile add stg-none --access none --environment stg`."
NOT_IN_ENVIRONMENT = (
    "Job `jobs.mod.job` declares profile `prod`, which is not a profile of environment `stg`"
    " (stg-write, stg-read, stg-none, stg-pii). A deployment uses only the profiles of its"
    " environment, never a local profile. If `prod` does not exist, add it with `dlthub"
    " profile add prod --access write --environment stg`. The job needs write data access. If"
    " the profile belongs to another environment, deploy to that environment with"
    " `--environment`. Or move its declaration to environment `stg` in `.dlt/.workspace`."
)


@pytest.mark.parametrize("strict", [True, False], ids=["strict", "not-strict"])
@pytest.mark.parametrize(
    "job_type,access,profile,missing,no_settings,data_access,when_strict,when_not_strict",
    [
        pytest.param(
            "batch",
            None,
            None,
            [],
            [],
            "write",
            ("stg-write", None),
            ("stg-write", None),
            id="batch",
        ),
        pytest.param(
            "interactive",
            None,
            None,
            [],
            [],
            "read",
            ("stg-read", None),
            ("stg-read", None),
            id="interactive",
        ),
        pytest.param(
            "batch",
            {"data": ["read"]},
            None,
            [],
            [],
            "read",
            ("stg-read", None),
            ("stg-read", None),
            id="batch-declares-read",
        ),
        pytest.param(
            "batch",
            {"local": ["read"]},
            None,
            [],
            [],
            "none",
            ("stg-none", None),
            ("stg-none", None),
            id="no-data-declared",
        ),
        # declared is not enough: the default profile must have settings files
        pytest.param(
            "interactive",
            None,
            None,
            [],
            ["stg-read"],
            "read",
            (
                ProfileDataAccessNotAvailable,
                (
                    "Job `jobs.mod.job` declares read data access. Environment `stg` is strict"
                    " about access and `stg-read`, its default profile for this data access, has no"
                    " settings files. Create the settings files with `dlthub profile add"
                    " stg-read`. Or declare the access"
                    " that the job needs with `access=` on the job. Or set `strict_access: false`"
                    " on environment `stg`. Then the job gets the closest default profile with more"
                    " data access."
                ),
            ),
            (
                "stg-write",
                (
                    "job `jobs.mod.job` declares read data access and profile `stg-read` has no"
                    " settings files: the job gets `stg-write` (write data access)"
                ),
            ),
            id="default-without-settings",
        ),
        pytest.param(
            "interactive",
            None,
            None,
            ["stg-read", "stg-pii"],
            [],
            "read",
            (
                ProfileDataAccessNotAvailable,
                (
                    "Environment `stg` is strict about access and has no profile with this data"
                    " access. Its profiles are stg-write (write data access), stg-none (no data"
                    " access). Add one with `dlthub profile add stg-read --access read"
                    " --environment stg`."
                ),
            ),
            (
                "stg-write",
                (
                    "job `jobs.mod.job` declares read data access and environment `stg` has no"
                    " such profile: the job gets `stg-write` (write data access)"
                ),
            ),
            id="default-not-declared",
        ),
        # a profile without data access holds no credentials and needs no settings files
        pytest.param(
            "batch",
            {"local": ["read"]},
            None,
            [],
            ["stg-none"],
            "none",
            ("stg-none", None),
            ("stg-none", None),
            id="none-without-settings",
        ),
        pytest.param(
            "batch",
            {"local": ["read"]},
            None,
            ["stg-none"],
            [],
            "none",
            (ProfileDataAccessNotAvailable, NO_PROFILE_FOR_NONE),
            (
                "stg-read",
                (
                    "job `jobs.mod.job` declares no data access and environment `stg` has no"
                    " such profile: the job gets `stg-read` (read data access)"
                ),
            ),
            id="closest-higher",
        ),
        pytest.param(
            "batch",
            {"local": ["read"]},
            None,
            ["stg-none"],
            ["stg-read"],
            "none",
            (ProfileDataAccessNotAvailable, NO_PROFILE_FOR_NONE),
            (
                "stg-write",
                (
                    "job `jobs.mod.job` declares no data access and environment `stg` has no"
                    " such profile: the job gets `stg-write` (write data access)"
                ),
            ),
            id="write-last",
        ),
        # intended: no data access is more than write, so the job gets the default write
        # profile without settings files and without a warning
        pytest.param(
            "batch",
            None,
            None,
            [],
            ["stg-write"],
            "write",
            (
                ProfileDataAccessNotAvailable,
                "`stg-write`, its default profile for this data access, has no settings files.",
            ),
            ("stg-write", None),
            id="write-without-settings",
        ),
        pytest.param(
            "interactive",
            None,
            "stg-pii",
            [],
            [],
            "read",
            ("stg-pii", None),
            ("stg-pii", None),
            id="declared-exact",
        ),
        # a job that declares a profile and no data access needs the data access of the profile
        pytest.param(
            "interactive",
            None,
            "stg-write",
            [],
            [],
            "write",
            ("stg-write", None),
            ("stg-write", None),
            id="declared-sets-access",
        ),
        pytest.param(
            "interactive",
            {"data": ["read"]},
            "stg-write",
            [],
            [],
            "read",
            (
                JobProfileAccessMismatch,
                (
                    "Job `jobs.mod.job` declares profile `stg-write` with write data access and"
                    " needs read data access. Environment `stg` is strict about access: the profile"
                    " of a job gives exactly the access that the job declares. Declare the access"
                    " that the job needs with `access=` on the job. Or declare a profile with read"
                    " data access on the job. Or set `strict_access: false` on environment `stg`."
                ),
            ),
            ("stg-write", None),
            id="declared-gives-more",
        ),
        pytest.param(
            "batch",
            {"data": ["read", "write"]},
            "stg-read",
            [],
            [],
            "write",
            (
                JobProfileAccessMismatch,
                "declares profile `stg-read` with read data access and needs write data access.",
            ),
            (
                "stg-read",
                (
                    "job `jobs.mod.job` declares profile `stg-read` (read data access) and needs"
                    " write data access"
                ),
            ),
            id="declared-gives-less",
        ),
        pytest.param(
            "interactive",
            None,
            "stg-read",
            [],
            ["stg-read"],
            "read",
            (
                JobProfileAccessMismatch,
                (
                    "Job `jobs.mod.job` declares profile `stg-read`, which has no settings files."
                    " Environment `stg` is strict about access: the profile of a job gives exactly"
                    " the access that the job declares. Create the settings files with `dlthub"
                    " profile add stg-read`."
                ),
            ),
            (
                "stg-read",
                (
                    "job `jobs.mod.job` declares profile `stg-read` (read data access), which has"
                    " no settings files"
                ),
            ),
            id="declared-without-settings",
        ),
        pytest.param(
            "batch",
            {"data": ["read", "write"]},
            "stg-read",
            [],
            ["stg-read"],
            "write",
            (
                JobProfileAccessMismatch,
                (
                    "and needs write data access. `stg-read` also has no settings files."
                    " Environment `stg` is strict about access"
                ),
            ),
            (
                "stg-read",
                (
                    "job `jobs.mod.job` declares profile `stg-read` (read data access), which has"
                    " no settings files"
                ),
            ),
            id="declared-gives-less-without-settings",
        ),
        pytest.param(
            "batch",
            None,
            "prod",
            [],
            [],
            "write",
            (JobProfileNotInEnvironment, NOT_IN_ENVIRONMENT),
            (JobProfileNotInEnvironment, NOT_IN_ENVIRONMENT),
            id="declared-of-other-environment",
        ),
    ],
)
def test_resolve_job_profile(
    strict: bool,
    job_type: TJobType,
    access: Optional[TWorkspaceAccess],
    profile: Optional[str],
    missing: List[str],
    no_settings: List[str],
    data_access: str,
    when_strict: TProfileResult,
    when_not_strict: TProfileResult,
) -> None:
    """A job gets the default profile of the data access that it declares. A strict environment
    takes only a profile that gives exactly that. An environment that is not strict takes a
    profile that gives more."""
    environment = full_environment("stg")
    # a second profile with read data access, not the default
    environment["profiles"]["stg-pii"] = {"location": "remote", "data_access": "read", "env": "stg"}
    environment["strict_access"] = strict
    for name in missing:
        del environment["profiles"][name]
    for name in no_settings:
        environment["profiles"][name]["configured"] = False

    fields: Dict[str, Any] = {}
    if access is not None:
        fields["access"] = access
    if profile:
        fields["require"] = {"profile": profile}
    job = make_job("jobs.mod.job", job_type=job_type, **fields)
    declared = clone_dict_nested(job)  # type: ignore[type-var]

    outcome, text = when_strict if strict else when_not_strict
    if not isinstance(outcome, str):
        with pytest.raises(outcome) as exc:
            resolve_job_profile(job, environment)
        assert text and text in str(exc.value)
        return

    # the data access is what the job declares, also when the profile gives more
    assert resolve_job_profile(job, environment) == (outcome, data_access, text)
    assert job == declared


def test_attach_job_profiles_warns_once_per_profile() -> None:
    """Jobs that declare no profile can get a profile other than their default one. They share
    one warning per default profile that is missing or has no settings files, except the
    workspace dashboard. A job that declares a profile keeps its own warning."""
    environment = full_environment("stg")
    environment["strict_access"] = False
    environment["profiles"]["stg-read"]["configured"] = False
    del environment["profiles"]["stg-none"]
    jobs = [
        make_job("jobs.mod.notebook", job_type="interactive"),
        make_job("jobs.mod.dashboard", job_type="interactive"),
        make_job("jobs.mod.agent", access={"local": ["read"]}),
        make_job("jobs.mod.load"),
        make_job("jobs.mod.pinned", job_type="interactive", require={"profile": "stg-read"}),
        make_job(DASHBOARD_JOB_REF, job_type="interactive"),
    ]
    assert attach_job_profiles(jobs, environment) == [
        (
            "job `jobs.mod.pinned` declares profile `stg-read` (read data access), which has no"
            " settings files"
        ),
        (
            "profile `stg-read` has no settings files: 2 jobs (`jobs.mod.notebook`,"
            " `jobs.mod.dashboard`) that declare read data access run with `stg-write` (write data"
            " access). Create the settings files with `dlthub profile add stg-read` to give them"
            " read data access."
        ),
        (
            "environment `stg` has no profile without data access: 1 job (`jobs.mod.agent`) that"
            " declares no data access runs with `stg-write` (write data access). Add one with"
            " `dlthub profile add stg-none --access none --environment stg`."
        ),
    ]
    # the workspace dashboard falls back too, without a warning
    assert [job["require"]["profile"] for job in jobs] == ["stg-write"] * 4 + [
        "stg-read",
        "stg-write",
    ]

    # many jobs: the warning names the first ones and counts them all
    notebooks = [make_job(f"jobs.mod.notebook_{i}", job_type="interactive") for i in range(7)]
    listed = ", ".join(f"`jobs.mod.notebook_{i}`" for i in range(5))
    assert attach_job_profiles(notebooks, environment) == [
        f"profile `stg-read` has no settings files: 7 jobs ({listed}, ...) that declare read data"
        " access run with `stg-write` (write data access). Create the settings files with `dlthub"
        " profile add stg-read` to give them read data access."
    ]


@pytest.mark.parametrize(
    "job_type,fields,configured,profile,data_access,warned",
    [
        pytest.param("interactive", {}, None, "access", "read", False, id="interactive"),
        # the notebook of a workspace with credentials in `prod` alone
        pytest.param("interactive", {}, ["prod"], "prod", "read", True, id="access-not-configured"),
        # an older dlt had no profile without data access
        pytest.param(
            "batch",
            {"expose": {"category": BACKGROUND_AGENT_CATEGORY}},
            None,
            "access",
            "none",
            True,
            id="agent",
        ),
        # an older dlt took a profile of any other name as one with write data access
        pytest.param(
            "batch",
            {"require": {"profile": "analytics"}},
            ["prod", "analytics"],
            "analytics",
            "write",
            False,
            id="declared-custom-profile",
        ),
        # a notebook that declares the default write profile needs write data access
        pytest.param(
            "interactive",
            {"require": {"profile": "prod"}},
            None,
            "prod",
            "write",
            False,
            id="interactive-declared-prod",
        ),
    ],
)
def test_legacy_job_profile(
    job_type: TJobType,
    fields: Dict[str, Any],
    configured: Optional[List[str]],
    profile: str,
    data_access: str,
    warned: bool,
) -> None:
    """A job definition without a profile or `access` resolves in the built-in `prod`
    environment, which is not strict."""
    job = make_job("jobs.mod.job", job_type=job_type, **fields)
    resolved = get_legacy_job_profile(job, configured)
    assert (resolved.profile, resolved.data_access) == (profile, data_access)
    assert ("`jobs.mod.job`" in (resolved.warning or "")) is warned


@pytest.mark.parametrize(
    "job_type,fields,access",
    [
        ("batch", {}, {"data": ["read", "write"]}),
        ("stream", {}, {"data": ["read", "write"]}),
        ("interactive", {}, {"data": ["read"]}),
        ("batch", {"expose": {"category": BACKGROUND_AGENT_CATEGORY}}, {}),
        ("batch", {"access": {"local": ["read"]}}, {"local": ["read"]}),
        ("interactive", {"access": {}}, {}),
    ],
    ids=["batch", "stream", "interactive", "agent", "declared", "declared-empty"],
)
def test_attach_job_access(
    job_type: TJobType, fields: Dict[str, Any], access: TWorkspaceAccess
) -> None:
    """A job without `access` gets the data access of its job type, a declared one is kept."""
    job = make_job("jobs.mod.job", job_type=job_type, **fields)
    assert get_job_access(job) == access
    attach_job_access([job])
    assert job["access"] == access


@pytest.mark.parametrize(
    "access,error",
    [
        ({"data": ["read"], "local": ["read"]}, None),
        ({"context": ["write"]}, "no runtime serves"),
    ],
    ids=["valid", "verb-not-served"],
)
def test_validate_job_access(access: Any, error: Optional[str]) -> None:
    """A verb that the job definition type takes and no runtime serves fails the validation."""
    job = make_job("jobs.mod.job", access=access)
    result = validate_job_definition(job, validate_dict=True)
    if error:
        assert any(error in e and "jobs.mod.job" in e for e in result.errors), result.errors
    else:
        assert result.errors == []


@pytest.mark.parametrize(
    "instance",
    ["medium", ["size", "medium"], 42],
    ids=["str", "list", "int"],
)
def test_validate_rejects_non_object_require_instance(instance: Any) -> None:
    """require.instance must be a JSON object (dict), not a scalar or list."""
    job = _make_job(
        "jobs.mod.bad_instance",
        triggers=["schedule:0 0 * * *"],
        require={"instance": instance},
    )
    result = validate_job_definition(job)
    assert any("require.instance must be an object" in e for e in result.errors), result.errors


def test_validate_accepts_require_instance_object() -> None:
    job = _make_job(
        "jobs.mod.ok_instance",
        triggers=["schedule:0 0 * * *"],
        require={"instance": {"size": "medium"}},
    )
    result = validate_job_definition(job)
    assert not any("require.instance" in e for e in result.errors), result.errors


def test_misaligned_interval_start_warns() -> None:
    """Start not on a cron tick produces a warning."""
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01T06:30:00Z"},
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    assert any("start" in w and "snapped backward" in w for w in result.warnings)


def test_misaligned_interval_end_warns() -> None:
    """End not on a cron tick produces a warning."""
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01T00:00:00Z", "end": "2024-01-05T06:30:00Z"},
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    assert any("end" in w and "snapped backward" in w for w in result.warnings)


@pytest.mark.parametrize(
    "start,expected_warning",
    [("2024-01-01T00:00:00Z", True), ("2023-12-31T23:00:00Z", False)],
    ids=["utc-midnight", "berlin-midnight"],
)
def test_interval_ticks_in_job_timezone(start: str, expected_warning: bool) -> None:
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["schedule:0 0 * * *"],
                interval={"start": start},
                require={"timezone": "Europe/Berlin"},
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert any("snapped backward" in w for w in result.warnings) is expected_warning


def test_aligned_interval_no_warning() -> None:
    """Aligned start and end produce no snap warnings."""
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01T00:00:00Z", "end": "2024-01-05T00:00:00Z"},
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    assert not any("snapped" in w for w in result.warnings)


@pytest.mark.parametrize(
    "trigger,interval,expected_error",
    [
        (
            "schedule:0 0 * * *",
            {"start": "2024-01-05T00:00:00Z", "end": "2024-01-01T00:00:00Z"},
            True,
        ),
        # both bounds snap back to the Monday tick of 2024-01-01
        (
            "schedule:0 0 * * 1",
            {"start": "2024-01-02T00:00:00Z", "end": "2024-01-05T00:00:00Z"},
            True,
        ),
        ("every:1h", {"start": "2024-01-01T00:00:00Z", "end": "2024-01-01T00:00:00Z"}, True),
        (
            "schedule:0 0 * * 1",
            {"start": "2024-01-01T00:00:00Z", "end": "2024-01-08T00:00:00Z"},
            False,
        ),
    ],
    ids=["end-before-start", "snaps-to-one-tick", "every-end-at-start", "one-tick"],
)
def test_empty_interval_rejected(
    trigger: str, interval: Dict[str, str], expected_error: bool
) -> None:
    manifest = _make_manifest([_make_job("jobs.mod.a", triggers=[trigger], interval=interval)])
    result = validate_manifest(manifest)
    assert any("interval is empty" in e for e in result.errors) is expected_error


def test_invalid_timezone_rejected() -> None:
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01T06:30:00Z"},
                require={"timezone": "Mars/Olympus"},
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert any("Mars/Olympus" in e for e in result.errors)


def test_valid_interval_job_with_freshness(enable_interval_freshness: None) -> None:
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.up",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01"},
            ),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01"},
                freshness=["job.is_matching_interval_fresh:jobs.mod.up"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    assert not any("interval" in e for e in result.errors)


def test_manifest_hash_stable() -> None:
    m1 = _make_manifest([_make_job("jobs.mod.a")])
    m2 = _make_manifest([_make_job("jobs.mod.a")])
    assert generate_manifest_hash(m1) == generate_manifest_hash(m2)


def test_manifest_hash_excludes_metadata() -> None:
    m1 = _make_manifest([_make_job("jobs.mod.a")])
    m2 = _make_manifest([_make_job("jobs.mod.a")])
    m2["created_at"] = "2099-01-01T00:00:00Z"
    m2["version"] = 99
    m2["version_hash"] = "old_hash"
    m2["previous_hashes"] = ["h1", "h2"]
    assert generate_manifest_hash(m1) == generate_manifest_hash(m2)


def test_manifest_hash_changes_on_content() -> None:
    m1 = _make_manifest([_make_job("jobs.mod.a")])
    m2 = _make_manifest([_make_job("jobs.mod.b")])
    assert generate_manifest_hash(m1) != generate_manifest_hash(m2)
    # the environment a manifest is generated for is part of its hash
    m3 = _make_manifest([_make_job("jobs.mod.a")])
    m3["environment"] = "prod"
    assert generate_manifest_hash(m1) != generate_manifest_hash(m3)
    m3["environment"] = "staging"
    assert generate_manifest_hash(m1) != generate_manifest_hash(m3)


def test_job_hash_stable() -> None:
    j1 = _make_job("jobs.mod.a", triggers=["schedule:0 8 * * *"])
    j2 = _make_job("jobs.mod.a", triggers=["schedule:0 8 * * *"])
    assert hash_job_definition(j1) == hash_job_definition(j2)


def test_job_hash_canonical_key_order() -> None:
    """Dict key order inside nested sub-structures must not affect the hash."""
    j1 = _make_job("jobs.mod.a")
    j2 = _make_job("jobs.mod.a")
    # Rebuild entry_point with reversed key order — sort_keys must normalize it.
    ep = j2["entry_point"]
    j2["entry_point"] = {  # type: ignore[typeddict-item]
        k: ep[k] for k in reversed(list(ep.keys()))  # type: ignore[literal-required]
    }
    assert hash_job_definition(j1) == hash_job_definition(j2)


def test_job_hash_changes_on_description() -> None:
    j1 = _make_job("jobs.mod.a")
    j2 = _make_job("jobs.mod.a", description="a different description")
    assert hash_job_definition(j1) != hash_job_definition(j2)


def test_job_hash_changes_on_triggers() -> None:
    j1 = _make_job("jobs.mod.a", triggers=["schedule:0 8 * * *"])
    j2 = _make_job("jobs.mod.a", triggers=["schedule:0 9 * * *"])
    assert hash_job_definition(j1) != hash_job_definition(j2)


def test_job_hash_changes_on_entry_point() -> None:
    j1 = _make_job("jobs.mod.a")
    j2 = _make_job("jobs.mod.a")
    j2["entry_point"] = {**j2["entry_point"], "module": "other_module"}
    assert hash_job_definition(j1) != hash_job_definition(j2)


def test_job_hash_independent_per_job() -> None:
    """Changing one job must not change another job's hash — the core invariant
    that prevents the 'single-change invalidates everything' bug in reconciliation."""
    j_a = _make_job("jobs.mod.a")
    j_b_v1 = _make_job("jobs.mod.b")
    j_b_v2 = _make_job("jobs.mod.b", triggers=["schedule:0 8 * * *"])
    assert hash_job_definition(j_a) == hash_job_definition(_make_job("jobs.mod.a"))
    assert hash_job_definition(j_b_v1) != hash_job_definition(j_b_v2)


def test_bump_version_initial() -> None:
    manifest = _make_manifest([_make_job("jobs.mod.a")])
    version, new_hash, old_hash = bump_manifest_version(manifest)
    assert version == 0
    assert new_hash != ""
    assert old_hash == ""
    assert manifest["version"] == 0
    assert manifest["version_hash"] == new_hash


def test_bump_version_increments_on_change() -> None:
    manifest = _make_manifest([_make_job("jobs.mod.a")])
    bump_manifest_version(manifest)
    first_hash = manifest["version_hash"]

    manifest["jobs"].append(_make_job("jobs.mod.b"))
    version, new_hash, old_hash = bump_manifest_version(manifest)
    assert version == 1
    assert new_hash != first_hash
    assert old_hash == first_hash
    assert manifest["previous_hashes"] == [first_hash]


def test_bump_version_no_change() -> None:
    manifest = _make_manifest([_make_job("jobs.mod.a")])
    bump_manifest_version(manifest)
    first_hash = manifest["version_hash"]

    version, new_hash, _ = bump_manifest_version(manifest)
    assert version == 0
    assert new_hash == first_hash


def test_manifest_roundtrip_io() -> None:
    manifest = _make_manifest([_make_job("jobs.mod.a", triggers=["schedule:0 8 * * *"])])
    buf = BytesIO()
    save_manifest(manifest, buf)

    buf.seek(0)
    loaded = load_manifest(buf)

    assert loaded["deployment_module"] == manifest["deployment_module"]
    assert loaded["jobs"][0]["job_ref"] == "jobs.mod.a"
    assert "version_hash" in loaded


@pytest.mark.parametrize(
    "raw_start,raw_end,expected_start,expected_end",
    [
        # datetime aware → ISO with the offset rendered, as `isoformat()` does
        (
            datetime(2024, 1, 1, tzinfo=timezone.utc),
            datetime(2024, 12, 31, 23, 59, 59, tzinfo=timezone.utc),
            "2024-01-01T00:00:00+00:00",
            "2024-12-31T23:59:59+00:00",
        ),
        # datetime naive → ISO without offset (passes through .isoformat())
        (
            datetime(2024, 1, 1),
            datetime(2024, 12, 31, 23, 59, 59),
            "2024-01-01T00:00:00",
            "2024-12-31T23:59:59",
        ),
        # plain strings → round-trip unchanged
        (
            "2024-01-01T00:00:00Z",
            "2024-12-31T23:59:59Z",
            "2024-01-01T00:00:00Z",
            "2024-12-31T23:59:59Z",
        ),
    ],
    ids=["datetime-aware", "datetime-naive", "string"],
)
def test_manifest_interval_spec_accepts_datetime(
    raw_start: Any, raw_end: Any, expected_start: str, expected_end: str
) -> None:
    """TIntervalSpec accepts datetime at build time; round-trips as ISO string."""
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["schedule:0 * * * *"],
                interval={"start": raw_start, "end": raw_end},
                incremental_mode="interval",
            )
        ]
    )
    buf = BytesIO()
    save_manifest(manifest, buf)
    buf.seek(0)
    loaded = load_manifest(buf)
    iv = loaded["jobs"][0]["interval"]
    assert iv["start"] == expected_start
    assert iv["end"] == expected_end
    assert isinstance(iv["start"], str)
    assert isinstance(iv["end"], str)


@pytest.mark.parametrize(
    "migrate,make_doc",
    [
        (migrate_manifest, lambda: dict(_make_manifest([]))),
        (migrate_job_definition, lambda: dict(_make_job("jobs.mod.a"))),
    ],
    ids=["manifest", "job-definition"],
)
def test_migrate_same_version_returns_input(migrate: Any, make_doc: Any) -> None:
    doc = make_doc()
    assert migrate(doc, MANIFEST_ENGINE_VERSION, MANIFEST_ENGINE_VERSION) is doc


@pytest.mark.parametrize(
    "migrate,make_doc",
    [
        (migrate_manifest, lambda: {"engine_version": 99}),
        (migrate_job_definition, lambda: dict(_make_job("jobs.mod.a"))),
    ],
    ids=["manifest", "job-definition"],
)
def test_migrate_unsupported_path_raises(migrate: Any, make_doc: Any) -> None:
    with pytest.raises(ManifestEngineNoUpgradePath, match="migration path from engine 99 to 1"):
        migrate(make_doc(), 99, 1)


def test_load_manifest_migrates_stored_v1() -> None:
    """`load_manifest` migrates a stored engine-1 manifest; field mapping is covered by
    `test_migrate_job_definition_field_mapping`."""
    with open(manifest_case_path("ev1/interval_jobs"), "rb") as f:
        loaded = load_manifest(f)
    assert loaded["engine_version"] == MANIFEST_ENGINE_VERSION
    jobs: Dict[str, Any] = {j["job_ref"]: j for j in loaded["jobs"]}
    assert {j["engine_version"] for j in jobs.values()} == {MANIFEST_ENGINE_VERSION}
    assert jobs["jobs.events.hourly_events"]["incremental_mode"] == "interval"
    assert jobs["jobs.events.daily_report"]["refresh_propagation"] == "block"
    assert "refresh" not in jobs["jobs.events.daily_report"]
    assert jobs["jobs.events.cleanup"]["refresh_propagation"] == "always"
    # nested require migrates through the manifest loop, not just the per-job call
    assert jobs["jobs.events.cleanup"]["require"] == {"instance": {"size": "gpu-a100"}}

    with open(manifest_case_path("ev1/no_interval_flag"), "rb") as f:
        loaded = load_manifest(f)
    assert loaded["jobs"][0]["incremental_mode"] == "interval"


def test_load_manifest_raises_invalid_manifest() -> None:
    """load_manifest raises InvalidManifest with validation field on bad manifest."""
    manifest = _make_manifest([_make_job("jobs.mod.a"), _make_job("jobs.mod.a")])  # duplicate ref
    buf = BytesIO()
    save_manifest(manifest, buf)
    buf.seek(0)
    with pytest.raises(InvalidManifest) as exc_info:
        load_manifest(buf)
    assert not exc_info.value.validation.is_valid
    assert any("duplicate" in e for e in exc_info.value.validation.errors)


def test_freshness_on_upstream_without_schedule_trigger(
    enable_interval_freshness: None,
) -> None:
    """Freshness constraint on upstream that has interval but no schedule or every trigger."""
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.up",
                triggers=["manual:jobs.mod.up"],
                interval={"start": "2024-01-01"},
            ),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01"},
                freshness=["job.is_matching_interval_fresh:jobs.mod.up"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert any("no schedule or every" in e for e in result.errors)


def test_multiple_interval_triggers_rejected() -> None:
    """Job with both schedule and every triggers is invalid."""
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["schedule:0 0 * * *", "every:5m"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert any("multiple interval" in e for e in result.errors)


def test_two_schedule_triggers_rejected() -> None:
    """Job with two schedule triggers is invalid."""
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.a",
                triggers=["schedule:0 0 * * *", "schedule:0 8 * * *"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert any("multiple interval" in e for e in result.errors)


def test_is_fresh_on_every_upstream_valid() -> None:
    """job.is_fresh constraint on every:-triggered upstream is valid."""
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.up", triggers=["every:5m"]),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                freshness=["job.is_fresh:jobs.mod.up"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid, f"errors: {result.errors}"


def test_is_fresh_on_schedule_no_interval_upstream_valid() -> None:
    """job.is_fresh constraint on schedule: upstream without interval is valid."""
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.up", triggers=["schedule:0 0 * * *"]),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                freshness=["job.is_fresh:jobs.mod.up"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid, f"errors: {result.errors}"


@pytest.mark.parametrize(
    "freshness_options,error_frag",
    [
        (
            {
                "jobs.mod.up": {
                    "max_stale_intervals": 2,
                    "stale_on_failed": False,
                    "stale_when_running": False,
                }
            },
            None,
        ),
        ({"jobs.mod.up": {"max_stale_intervals": -1}}, "must be an int from 0 to 1000"),
        ({"jobs.mod.up": {"max_stale_intervals": True}}, "must be an int from 0 to 1000"),
        ({"jobs.mod.up": {"max_stale_intervals": 10**9}}, "must be an int from 0 to 1000"),
        ({"jobs.mod.up": {"stale_on_failed": "no"}}, "must be a bool"),
        ({"jobs.mod.up": {"stale_when_running": 1}}, "must be a bool"),
        ({"jobs.mod.up": {"grace": 1}}, "unknown option"),
        ({"jobs.mod.up": 2}, "must be a mapping"),
        ({"jobs.mod.other": {"max_stale_intervals": 2}}, "has no job.is_fresh constraint"),
        ({"jobs.mod.interval_up": {"max_stale_intervals": 2}}, "has no job.is_fresh constraint"),
        ({"max_stale_intervals": 2}, "has no job.is_fresh constraint"),
        ([{"max_stale_intervals": 2}], "must map upstream job refs"),
    ],
    ids=[
        "valid",
        "negative",
        "bool-as-int",
        "over-limit",
        "str-as-bool",
        "int-as-bool",
        "unknown-key",
        "options-not-mapping",
        "unknown-upstream",
        "matching-interval-upstream",
        "flat-options",
        "not-mapping",
    ],
)
def test_freshness_options_validation(freshness_options: Any, error_frag: Optional[str]) -> None:
    job_def = _make_job(
        "jobs.mod.down",
        triggers=["schedule:0 0 * * *"],
        freshness=[
            "job.is_fresh:jobs.mod.up",
            "job.is_matching_interval_fresh:jobs.mod.interval_up",
        ],
        freshness_options=freshness_options,
    )
    result = validate_job_definition(job_def)
    if error_frag is None:
        assert not result.errors
    else:
        assert any(error_frag in e for e in result.errors), result.errors


def test_is_matching_interval_fresh_on_every_upstream_invalid(
    enable_interval_freshness: None,
) -> None:
    """job.is_matching_interval_fresh on every: upstream without interval is invalid."""
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.up", triggers=["every:5m"]),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                freshness=["job.is_matching_interval_fresh:jobs.mod.up"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert any("no interval" in e for e in result.errors)


def test_is_matching_interval_fresh_on_schedule_no_interval_invalid(
    enable_interval_freshness: None,
) -> None:
    """job.is_matching_interval_fresh on schedule: upstream without interval is invalid."""
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.up", triggers=["schedule:0 0 * * *"]),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                freshness=["job.is_matching_interval_fresh:jobs.mod.up"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert any("no interval" in e for e in result.errors)


def test_is_fresh_on_interactive_upstream_invalid() -> None:
    """job.is_fresh on interactive upstream is invalid."""
    manifest = _make_manifest(
        [
            _make_job(
                "jobs.mod.up",
                job_type="interactive",
                triggers=["http:"],
                expose={"interface": "gui"},
            ),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                freshness=["job.is_fresh:jobs.mod.up"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert not result.is_valid
    assert any("interactive" in e for e in result.errors)


def test_is_fresh_on_event_upstream_valid() -> None:
    """job.is_fresh on event-triggered upstream is valid."""
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.other"),
            _make_job("jobs.mod.up", triggers=["job.success:jobs.mod.other"]),
            _make_job(
                "jobs.mod.down",
                triggers=["schedule:0 0 * * *"],
                freshness=["job.is_fresh:jobs.mod.up"],
            ),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid, f"errors: {result.errors}"


@pytest.mark.parametrize(
    "triggers,concurrency,interval,read_with_is_fresh,expected_warning",
    [
        (["schedule:0 * * * *"], 1, None, True, False),
        (["schedule:0 * * * *"], None, None, True, True),
        (["every:1h"], 3, None, True, True),
        (["schedule:0 * * * *"], 3, {"start": "2024-01-01", "mode": "parallel"}, True, False),
        (["manual:jobs.mod.up"], None, None, True, False),
        (["schedule:0 * * * *"], None, None, False, False),
    ],
    ids=[
        "one-run",
        "no-limit",
        "every-many-runs",
        "parallel-intervals",
        "manual-upstream",
        "not-read-with-is-fresh",
    ],
)
def test_concurrent_upstream_read_with_is_fresh_warns(
    triggers: List[str],
    concurrency: Optional[int],
    interval: Optional[Dict[str, str]],
    read_with_is_fresh: bool,
    expected_warning: bool,
) -> None:
    fields: Dict[str, Any] = {"interval": interval} if interval else {}
    freshness = ["job.is_fresh:jobs.mod.up"] if read_with_is_fresh else []
    manifest = _make_manifest(
        [
            _make_job("jobs.mod.up", triggers=triggers, concurrency=concurrency, **fields),
            _make_job("jobs.mod.down", triggers=["manual:jobs.mod.down"], freshness=freshness),
            _make_job("jobs.mod.report", triggers=["manual:jobs.mod.report"], freshness=freshness),
        ]
    )
    result = validate_manifest(manifest)
    assert result.is_valid
    # one warning for the upstream, whatever number of jobs read it
    warnings = [w for w in result.warnings if "process the same interval" in w]
    assert len(warnings) == int(expected_warning)


@pytest.mark.parametrize(
    "job_def,error_frag,warning_frag",
    [
        # valid batch job — no errors
        (
            _make_job("jobs.mod.ok", triggers=["schedule:0 8 * * *"]),
            None,
            None,
        ),
        # invalid trigger format
        (
            _make_job("jobs.mod.bad", triggers=["not_a_trigger"]),
            "Invalid trigger",
            None,
        ),
        # invalid freshness constraint format
        (
            _make_job("jobs.mod.bad", triggers=["schedule:0 0 * * *"], freshness=["bogus"]),
            "Invalid freshness",
            None,
        ),
        # batch + http trigger
        (
            _make_job("jobs.mod.bad", job_type="batch", triggers=["http:"]),
            "http trigger",
            None,
        ),
        # interactive without http
        (
            _make_job(
                "jobs.mod.odd",
                job_type="interactive",
                triggers=["schedule:0 8 * * *"],
                expose={"interface": "gui"},
            ),
            None,
            "no http trigger",
        ),
        # multiple interval-generating triggers
        (
            _make_job("jobs.mod.bad", triggers=["schedule:0 * * * *", "every:5m"]),
            "multiple interval-generating",
            None,
        ),
        # interval without schedule or every
        (
            _make_job(
                "jobs.mod.bad",
                triggers=["manual:jobs.mod.bad"],
                interval={"start": "2024-01-01"},
            ),
            "no schedule or every",
            None,
        ),
        # interval with every trigger — valid
        (
            _make_job(
                "jobs.mod.ok",
                triggers=["every:5m"],
                interval={"start": "2024-01-01"},
            ),
            None,
            None,
        ),
        # incremental_mode interval without interval
        (
            _make_job(
                "jobs.mod.warn",
                triggers=["schedule:0 0 * * *"],
                incremental_mode="interval",
            ),
            None,
            "incremental_mode",
        ),
        # misaligned interval start
        (
            _make_job(
                "jobs.mod.warn",
                triggers=["schedule:0 0 * * *"],
                interval={"start": "2024-01-01T06:30:00Z"},
            ),
            None,
            "snapped backward",
        ),
        # dashboard: wrong job type
        (
            {
                **_make_job(DASHBOARD_JOB_REF, job_type="batch", triggers=["http:"]),
                "expose": {"interface": "gui", "category": "dashboard"},
            },
            "must be interactive",
            None,
        ),
        # dashboard: wrong interface
        (
            {
                **_make_job(DASHBOARD_JOB_REF, job_type="interactive", triggers=["http:"]),
                "expose": {"interface": "mcp", "category": "dashboard"},
            },
            "must have gui interface",
            None,
        ),
        # dashboard: wrong category
        (
            {
                **_make_job(DASHBOARD_JOB_REF, job_type="interactive", triggers=["http:"]),
                "expose": {"interface": "gui", "category": "notebook"},
            },
            "must have dashboard category",
            None,
        ),
    ],
    ids=[
        "valid-batch",
        "invalid-trigger",
        "invalid-freshness",
        "batch-http",
        "interactive-no-http",
        "multiple-interval-triggers",
        "interval-no-schedule",
        "interval-with-every-valid",
        "external-schedulers-no-interval",
        "misaligned-interval-start",
        "dashboard-wrong-type",
        "dashboard-wrong-interface",
        "dashboard-wrong-category",
    ],
)
def test_validate_job_definition(
    job_def: TJobDefinition, error_frag: Optional[str], warning_frag: Optional[str]
) -> None:
    result = validate_job_definition(job_def)
    if error_frag:
        assert any(error_frag in e for e in result.errors), f"expected {error_frag!r} in {result}"
    else:
        assert result.errors == [], f"unexpected errors: {result.errors}"
    if warning_frag:
        assert any(
            warning_frag in w for w in result.warnings
        ), f"expected {warning_frag!r} in {result}"


def test_validate_job_definition_raises() -> None:
    """raise_on_error=True raises InvalidJobDefinition with job_ref and warnings."""
    job = _make_job("jobs.mod.bad", job_type="batch", triggers=["http:"])
    with pytest.raises(InvalidJobDefinition) as exc_info:
        validate_job_definition(job, raise_on_error=True)
    assert exc_info.value.job_ref == "jobs.mod.bad"
    assert "batch job" in str(exc_info.value)
    assert exc_info.value.validation.errors


def test_validate_job_definition_no_raise_on_valid() -> None:
    """raise_on_error=True does not raise for valid job."""
    job = _make_job("jobs.mod.ok", triggers=["schedule:0 8 * * *"])
    result = validate_job_definition(job, raise_on_error=True)
    assert result.errors == []


def test_validate_job_definition_checks_the_structure_first() -> None:
    """With `validate_dict` a malformed definition reports its shape and nothing else."""
    job = _make_job("jobs.mod.ok", triggers=["schedule:0 8 * * *"])
    assert validate_job_definition(job, validate_dict=True).errors == []

    # a missing required key would break every later check
    missing: Any = dict(job)
    del missing["entry_point"]
    result = validate_job_definition(missing, validate_dict=True)
    assert len(result.errors) == 1
    assert "entry_point" in result.errors[0]
    with pytest.raises(InvalidJobDefinition) as exc_info:
        validate_job_definition(missing, validate_dict=True, raise_on_error=True)
    assert exc_info.value.job_ref == "jobs.mod.ok"
    assert "entry_point" in str(exc_info.value)

    # a wrong type is a structural error, not a trigger error
    mistyped: Any = dict(job)
    mistyped["triggers"] = "schedule:0 8 * * *"
    result = validate_job_definition(mistyped, validate_dict=True)
    assert len(result.errors) == 1
    assert "triggers" in result.errors[0]


@pytest.mark.parametrize(
    "framework,error",
    [
        ({"name": "dbt"}, None),
        (
            {
                "name": "dbt",
                "settings": {
                    "project_name": "jaffle_shop",
                    "select": ["staging", "marts"],
                    "exclude": [],
                    "threads": 4,
                    "ratio": 0.5,
                    "full_refresh": True,
                },
            },
            None,
        ),
        ({"name": "dbt", "settings": {"vars": {"start": "2026-01-01"}}}, "vars"),
        ({"name": "dbt", "settings": {"select": [["staging"]]}}, "select"),
        ({"name": "dbt", "settings": {"select": [1]}}, "select"),
        ({"name": "dbt", "settings": {"target": None}}, "target"),
        ({"name": "dbt", "version": "1.9.0"}, "version"),
        ({"settings": {"select": ["staging"]}}, "name"),
    ],
    ids=[
        "name-only",
        "flat-settings",
        "nested-setting",
        "nested-list",
        "list-of-numbers",
        "null-setting",
        "unknown-key",
        "no-name",
    ],
)
def test_validate_expose_framework(framework: Dict[str, Any], error: Optional[str]) -> None:
    """`expose.framework` is a name and flat settings, anything else fails the structure check."""
    job = make_job("jobs.mod.job", expose={"category": "pipeline", "framework": framework})
    result = validate_job_definition(job, validate_dict=True)
    if error:
        assert len(result.errors) == 1, result.errors
        assert error in result.errors[0]
    else:
        assert result.errors == []
        assert validate_manifest(make_manifest([job])).is_valid


def test_validate_manifest_raises_on_request() -> None:
    """`raise_on_error` turns an invalid result into `InvalidManifest`, a valid one comes back."""
    ok = make_job("jobs.mod.a", triggers=["schedule:0 8 * * *"])
    result = validate_manifest(make_manifest([ok]), raise_on_error=True)
    assert result.is_valid

    duplicated = make_manifest([ok, make_job("jobs.mod.a")])
    assert not validate_manifest(duplicated).is_valid
    with pytest.raises(InvalidManifest) as exc_info:
        validate_manifest(duplicated, raise_on_error=True)
    assert any("duplicate" in e for e in exc_info.value.validation.errors)
    assert exc_info.value.errors == exc_info.value.validation.errors

    # a structural failure raises too, and the dict error is its cause
    broken: Any = make_manifest([ok])
    del broken["jobs"]
    with pytest.raises(InvalidManifest, match="jobs") as exc_info:
        validate_manifest(broken, raise_on_error=True)
    assert exc_info.value.__cause__ is not None


@pytest.mark.parametrize(
    "exc,subject",
    [
        pytest.param(
            InvalidManifest(
                ManifestValidationResult(
                    is_valid=False, errors=["duplicate a"], warnings=["w"], unresolved_triggers={}
                )
            ),
            None,
            id="InvalidManifest",
        ),
        pytest.param(
            InvalidJobDefinition("jobs.mod.a", JobValidationResult(["bad trigger"], ["w"])),
            "jobs.mod.a",
            id="InvalidJobDefinition",
        ),
        pytest.param(InvalidJobSchema("mod.f", "no signature"), "mod.f", id="InvalidJobSchema"),
        pytest.param(InvalidJobRef("x", "must start with 'jobs.'"), "x", id="InvalidJobRef"),
        pytest.param(InvalidJobName("1bad"), "1bad", id="InvalidJobName"),
        pytest.param(InvalidJobSection("1bad"), "1bad", id="InvalidJobSection"),
        pytest.param(
            InvalidTrigger("every:5x", "period must be like '5m'"), "every:5x", id="InvalidTrigger"
        ),
        pytest.param(
            InvalidFreshnessConstraint("odd", "not a constraint"),
            "odd",
            id="InvalidFreshnessConstraint",
        ),
        pytest.param(
            ManifestEngineNoUpgradePath("manifest", 99, 2),
            "manifest",
            id="ManifestEngineNoUpgradePath",
        ),
        pytest.param(
            InvalidAgentSpec("AGENT.md", "body is empty"), "AGENT.md", id="InvalidAgentSpec"
        ),
        pytest.param(
            AgentComponentNotFound(
                "tk:skill", "skill", ["a/SKILL.md"], toolkit="tk", installed=True
            ),
            "tk:skill",
            id="AgentComponentNotFound",
        ),
    ],
)
def test_validation_errors_share_one_contract(
    exc: DeploymentValidationError, subject: Optional[str]
) -> None:
    """Every validation error reports through `errors`, `warnings` and `subject`."""
    assert isinstance(exc, DeploymentValidationError)
    assert isinstance(exc, ValueError)
    assert exc.errors and all(isinstance(e, str) for e in exc.errors)
    assert isinstance(exc.warnings, list)
    assert exc.subject == subject
    # the message carries every error, so `str()` alone still tells what was wrong
    assert all(e in str(exc) for e in exc.errors)

    # only the message crosses the worker boundary
    rebuilt = type(exc).from_message(str(exc))
    assert type(rebuilt) is type(exc)
    assert str(rebuilt) == str(exc)
    assert rebuilt.errors == [str(exc)] and rebuilt.warnings == [] and rebuilt.subject is None
    if isinstance(rebuilt, InvalidManifest):
        assert rebuilt.validation.errors == [str(exc)]


@pytest.mark.parametrize(
    "triggers,expected",
    [
        # schedule preferred over others
        (
            ["manual:jobs.mod.a", "schedule:0 8 * * *", "tag:daily"],
            "schedule:0 8 * * *",
        ),
        # every preferred over non-timed
        (
            ["manual:jobs.mod.a", "every:1h"],
            "every:1h",
        ),
        # schedule wins over every (first match)
        (
            ["schedule:0 0 * * *", "every:1h"],
            "schedule:0 0 * * *",
        ),
        # no schedule/every — first eligible trigger wins
        (
            ["http:8000", "manual:jobs.mod.a"],
            "http:8000",
        ),
        # manual/deployment skipped, next eligible wins
        (
            ["manual:jobs.mod.a", "deployment:prod", "tag:daily"],
            "tag:daily",
        ),
        # a job event names the run that fired it, so it never stands in for a manual run
        (
            ["job.success:jobs.mod.up", "job.fail:jobs.mod.up", "manual:jobs.mod.a"],
            None,
        ),
        # ... but a schedule alongside it still wins
        (
            ["job.fail:jobs.mod.up", "schedule:0 0 * * *"],
            "schedule:0 0 * * *",
        ),
        # no triggers — None
        ([], None),
        # only manual — None (manual cannot be default)
        (["manual:jobs.mod.a"], None),
        # only deployment — None (deployment cannot be default)
        (["deployment:prod"], None),
        # only manual + deployment — None
        (["manual:jobs.mod.a", "deployment:prod"], None),
    ],
    ids=[
        "schedule-preferred",
        "every-preferred",
        "schedule-over-every",
        "first-eligible-fallback",
        "skip-manual-and-deployment",
        "job-events-only",
        "job-event-with-schedule",
        "empty-triggers",
        "manual-only",
        "deployment-only",
        "manual-and-deployment-only",
    ],
)
def test_compute_default_trigger(triggers: List[str], expected: Optional[str]) -> None:
    job = _make_job("jobs.mod.a", triggers=triggers)
    result = compute_default_trigger(job)
    if expected is None:
        assert result is None
    else:
        assert result == TTrigger(expected)


def test_expand_triggers_adds_pipeline_name() -> None:
    """expand_triggers adds pipeline_name: trigger from deliver spec."""
    from dlt._workspace.deployment.manifest import expand_triggers

    job = _make_job("jobs.mod.a", triggers=["schedule:0 8 * * *"])
    job["deliver"] = {"pipeline_name": "analytics"}
    expanded = expand_triggers(job)
    assert TTrigger("pipeline_name:analytics") in expanded
    assert TTrigger("manual:jobs.mod.a") in expanded  # manual also added


def test_expand_triggers_no_pipeline_name() -> None:
    """expand_triggers skips pipeline_name when deliver has no pipeline_name."""
    from dlt._workspace.deployment.manifest import expand_triggers

    job = _make_job("jobs.mod.a", triggers=["schedule:0 8 * * *"])
    expanded = expand_triggers(job)
    assert not any(str(t).startswith("pipeline_name:") for t in expanded)


def test_generated_manifest_needs_no_migration() -> None:
    """A manifest this dlt writes is already engine 2, so migrating it changes nothing.

    If the engine-1 migration still finds something to rename, the emitter is writing
    engine-1 field names under an engine-2 stamp.
    """
    module = ModuleType("__deployment__")

    @job(
        incremental_mode="interval",
        refresh_propagation="block",
        require={"instance": {"size": "medium"}},
        interval={"start": "2024-01-01T00:00:00Z"},
        trigger="schedule:0 * * * *",
    )
    def hourly() -> None: ...

    hourly._f.__module__ = "events"
    module.hourly = hourly  # type: ignore[attr-defined]
    module.__all__ = ["hourly"]  # type: ignore[attr-defined]

    manifest, _ = generate_manifest(module, None)
    assert manifest["engine_version"] == MANIFEST_ENGINE_VERSION
    for job_def in manifest["jobs"]:
        assert (
            migrate_job_definition(deepcopy(dict(job_def)), 1, MANIFEST_ENGINE_VERSION) == job_def
        ), job_def["job_ref"]


@pytest.mark.parametrize(
    "legacy,expected",
    [
        ({"allow_external_schedulers": True}, {"incremental_mode": "interval"}),
        ({"allow_external_schedulers": False}, {"incremental_mode": "pipeline"}),
        ({"refresh": "block"}, {"refresh_propagation": "block"}),
        ({"require": {"machine": "gpu-a100"}}, {"require": {"instance": {"size": "gpu-a100"}}}),
        # the replacement wins and the legacy key is still dropped
        (
            {"allow_external_schedulers": True, "incremental_mode": "pipeline"},
            {"incremental_mode": "pipeline"},
        ),
        ({"refresh": "block", "refresh_propagation": "always"}, {"refresh_propagation": "always"}),
    ],
    ids=[
        "flag-true",
        "flag-false",
        "refresh",
        "require-machine",
        "prefer-new-mode",
        "prefer-new-refresh",
    ],
)
def test_migrate_job_definition_field_mapping(
    legacy: Dict[str, Any], expected: Dict[str, Any]
) -> None:
    migrated = migrate_job_definition(
        dict(_make_job("jobs.mod.a", **legacy)), 1, MANIFEST_ENGINE_VERSION
    )
    for key, value in expected.items():
        assert migrated[key] == value  # type: ignore[literal-required]
    assert "allow_external_schedulers" not in migrated
    assert "refresh" not in migrated
    # the definition says which engine wrote it, for a copy kept away from the manifest
    assert migrated["engine_version"] == MANIFEST_ENGINE_VERSION


def test_validate_manifest_rejects_a_job_from_another_engine() -> None:
    job = _make_job("jobs.mod.a")
    job["engine_version"] = MANIFEST_ENGINE_VERSION - 1
    result = validate_manifest(_make_manifest([job]))
    assert not result.is_valid
    assert "written for engine" in result.errors[0]
    # migrating the job alone stamps the manifest's engine on it
    migrated = migrate_job_definition(dict(job), MANIFEST_ENGINE_VERSION, MANIFEST_ENGINE_VERSION)
    assert validate_manifest(_make_manifest([migrated])).is_valid


def test_validate_manifest_rejects_unmigrated_engine_1() -> None:
    """Engine-2 types no longer declare the legacy fields, so an unmigrated document is rejected."""
    legacy = _make_job("jobs.mod.old", allow_external_schedulers=True, refresh="block")
    result = validate_manifest(_make_manifest([legacy]))
    assert not result.is_valid
    assert "received unexpected fields" in result.errors[0]
    assert "allow_external_schedulers" in result.errors[0]

    nested = _make_job("jobs.mod.gpu", require={"machine": "gpu-a100"})
    result = validate_manifest(_make_manifest([nested]))
    assert not result.is_valid
    assert "machine" in result.errors[0]

    # migrating first makes both valid
    for job_def in (legacy, nested):
        migrated = migrate_job_definition(dict(job_def), 1, MANIFEST_ENGINE_VERSION)
        assert validate_manifest(_make_manifest([migrated])).is_valid


@pytest.mark.parametrize("engine", [0, MANIFEST_ENGINE_VERSION + 1])
def test_load_manifest_unsupported_engine(engine: int) -> None:
    """A manifest from a newer dlt fails as a manifest error, not a stray ValueError."""
    manifest = dict(_make_manifest([_make_job("jobs.mod.a")]))
    manifest["engine_version"] = engine
    with pytest.raises(ManifestEngineNoUpgradePath, match="No manifest migration path"):
        load_manifest(BytesIO(stdlib_json.dumps(manifest).encode()))


def test_load_manifest_defaults_missing_engine_to_1() -> None:
    manifest = dict(_make_manifest([_make_job("jobs.mod.a", allow_external_schedulers=True)]))
    del manifest["engine_version"]
    loaded = load_manifest(BytesIO(stdlib_json.dumps(manifest).encode()))
    assert loaded["engine_version"] == MANIFEST_ENGINE_VERSION
    assert loaded["jobs"][0]["incremental_mode"] == "interval"


def test_migrated_manifest_round_trips_and_bumps_version() -> None:
    """Migration rewrites content, so the stored hash is stale and the next save bumps."""
    with open(manifest_case_path("ev1/interval_jobs"), "rb") as f:
        stored_hash = stdlib_json.loads(f.read())["version_hash"]
    with open(manifest_case_path("ev1/interval_jobs"), "rb") as f:
        migrated = load_manifest(f)

    assert generate_manifest_hash(migrated) != stored_hash
    buf = BytesIO()
    save_manifest(migrated, buf)
    buf.seek(0)
    reloaded = load_manifest(buf)
    assert reloaded["version"] == 2
    assert stored_hash in reloaded["previous_hashes"]
    # a migrated manifest is stable from then on
    assert generate_manifest_hash(reloaded) == generate_manifest_hash(migrated)


def _event_job(job_ref: str, triggers: List[str]) -> TJobDefinition:
    return {
        "engine_version": MANIFEST_ENGINE_VERSION,
        "job_ref": TJobRef(job_ref),
        "entry_point": TEntryPoint(
            module="m",
            function=job_ref.rsplit(".", 1)[-1],
            job_type="batch",
            launcher="l",
        ),
        "triggers": [TTrigger(t) for t in triggers],
        "execute": TExecuteSpec(),
    }


def _manifest(jobs: List[TJobDefinition]) -> TJobsDeploymentManifest:
    return {
        "engine_version": MANIFEST_ENGINE_VERSION,
        "created_at": "2026-01-01T00:00:00+00:00",
        "deployment_module": "m",
        "jobs": jobs,
    }


@pytest.mark.parametrize("event", ["job.success", "job.fail"], ids=["success", "fail"])
def test_job_cannot_trigger_itself(event: str) -> None:
    result = validate_manifest(_manifest([_event_job("jobs.ops.a", [f"{event}:jobs.ops.a"])]))
    assert not result.is_valid
    assert len(result.errors) == 1
    assert "trigger itself" in result.errors[0]


@pytest.mark.parametrize(
    "jobs",
    [
        [
            ("jobs.o.ingest", ["schedule:0 8 * * *"]),
            ("jobs.o.transform", ["job.success:jobs.o.ingest"]),
            ("jobs.o.report", ["job.success:jobs.o.transform"]),
        ],
        [
            ("jobs.o.a", []),
            ("jobs.o.b", ["job.success:jobs.o.a"]),
            ("jobs.o.c", ["job.success:jobs.o.a"]),
            ("jobs.o.d", ["job.success:jobs.o.b", "job.success:jobs.o.c"]),
        ],
    ],
    ids=["chain", "diamond"],
)
def test_job_event_chains_stay_valid(jobs: List[Any]) -> None:
    """Chains and diamonds of job events are normal, and are never inspected for cycles."""
    result = validate_manifest(_manifest([_event_job(ref, t) for ref, t in jobs]))
    assert result.is_valid, result.errors


def test_cycles_between_jobs_are_allowed() -> None:
    """Only self-triggering is rejected; jobs may trigger each other in a cycle."""
    jobs = [
        _event_job("jobs.o.b", ["job.fail:jobs.o.c"]),
        _event_job("jobs.o.c", ["job.fail:jobs.o.b"]),
    ]
    result = validate_manifest(_manifest(jobs))
    assert result.is_valid, result.errors
