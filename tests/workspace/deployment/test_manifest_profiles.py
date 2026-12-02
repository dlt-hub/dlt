"""Manifests generated for an environment. Every job gets the default profile of the environment
for the data access that it declares. `__deployment__.py` is imported with the default write
profile. The isolated worker gets the environment from the caller and reports its failures."""

from contextlib import contextmanager
import importlib
import os
from typing import Callable, Dict, Iterator, List, Optional, Tuple

import pytest

from dlt._workspace._workspace_context import WorkspaceRunContext, active
from dlt._workspace.deployment.exceptions import (
    JobProfileAccessMismatch,
    JobProfileNotInEnvironment,
    ProfileDataAccessNotAvailable,
)
from dlt._workspace.deployment.manifest import manifest_from_module
from dlt._workspace.deployment.typing import DASHBOARD_JOB_REF, TJobsDeploymentManifest
from dlt._workspace.environment import (
    activate_environment,
    add_environments,
    create_environment_definition,
)
from dlt._workspace.profile import add_profiles
from dlt._workspace.settings_files import create_profile_settings
from dlt._workspace.typing import TWorkspaceAccess
from dlt._workspace.workspace_definition import get_default_profile_for_env
from dlt._workspace.workspace_file import load_workspace_definition

from tests.workspace.manifest_utils import job_profiles, shipped_settings
from tests.workspace.utils import (
    append_settings,
    empty_workspace_file,
    importable_workspace,
    save_definition,
    touch_settings,
)

WORKSPACE = "job_profiles"
MODULES = ("__deployment__", "jobs")
"""Modules of the case workspace, unloaded after each copy so the next profile imports afresh."""

TJobProfiles = Dict[str, Tuple[Optional[str], TWorkspaceAccess]]
"""The profile and the access of each job of a manifest, by job ref."""

READ: TWorkspaceAccess = {"data": ["read"]}
READ_WRITE: TWorkspaceAccess = {"data": ["read", "write"]}
JOBS: Dict[str, TJobProfiles] = {
    "prod": {
        "jobs.jobs.nightly": ("prod", READ_WRITE),
        "jobs.jobs.api": ("access", READ),
        "jobs.jobs.freshness": ("access", READ),
        "jobs.jobs.editor": ("prod", READ_WRITE),
        # the `prod` environment of this workspace has no profile without data access
        "jobs.jobs.triage": ("access", {}),
        "jobs.jobs.writer": ("prod", {"data": ["write"]}),
        "jobs.jobs.declared": ("prod", READ_WRITE),
        "jobs.jobs.reporting": ("analytics", READ_WRITE),
        # a job that declares a profile and no data access needs the data access of the profile
        "jobs.jobs.admin": ("prod", READ_WRITE),
        "jobs.jobs.reader": ("access", READ),
        # the workspace dashboard goes to the default environment only
        DASHBOARD_JOB_REF: ("access", READ),
    },
    "ci": {
        "jobs.jobs.nightly": ("ci-write", READ_WRITE),
        "jobs.jobs.api": ("ci-read", READ),
        "jobs.jobs.freshness": ("ci-read", READ),
        "jobs.jobs.editor": ("ci-write", READ_WRITE),
        "jobs.jobs.triage": ("ci-none", {}),
        "jobs.jobs.writer": ("ci-write", {"data": ["write"]}),
        "jobs.jobs.ci_only": ("ci-write", READ_WRITE),
    },
}
"""What `__deployment__.py` of the case workspace deploys to each of its environments."""


def _get_profiles_and_access(manifest: TJobsDeploymentManifest) -> TJobProfiles:
    profiles = job_profiles(manifest)
    return {j["job_ref"]: (profiles[j["job_ref"]], j["access"]) for j in manifest["jobs"]}


@pytest.mark.parametrize("isolated", [False, True], ids=["inprocess", "isolated"])
@pytest.mark.parametrize(
    "env,expected_warnings",
    [
        (
            "prod",
            [
                "environment `prod` has no profile without data access: 1 job"
                " (`jobs.jobs.triage`) that declares no data access runs with `access` (read data"
                " access). Add one with `dlthub profile add prod-none --access none"
                " --environment prod`."
            ],
        ),
        ("ci", []),
    ],
    ids=["not-strict-environment", "strict-environment"],
)
def test_manifest_for_environment(env: str, expected_warnings: List[str], isolated: bool) -> None:
    """`prod` is not strict: a job that declares no data access gets `access`, with a warning.
    `ci` has a profile for every data access and deploys `ci_only` too. The caller activates
    the environment, so `__deployment__.py` is imported with the default write profile."""
    with importable_workspace(WORKSPACE, *MODULES):
        environment = activate_environment(env)
        manifest, warnings = manifest_from_module("__deployment__", environment, isolated=isolated)
    assert manifest["environment"] == env
    assert _get_profiles_and_access(manifest) == JOBS[env]
    assert warnings == expected_warnings


def test_manifest_without_environment() -> None:
    """For a local run, dlt generates the manifest without an environment. The jobs keep the
    profiles that they declare and the access of their job type. The manifest records no
    environment."""
    with importable_workspace(WORKSPACE, *MODULES, profile="prod"):
        manifest, warnings = manifest_from_module("__deployment__", None)
    assert "environment" not in manifest
    assert warnings == []
    declared = {
        "jobs.jobs.declared": "prod",
        "jobs.jobs.reporting": "analytics",
        "jobs.jobs.admin": "prod",
        "jobs.jobs.reader": "access",
    }
    # without the environment, the data access of a declared profile is not known
    type_access: Dict[str, TWorkspaceAccess] = {"jobs.jobs.admin": READ, "jobs.jobs.reader": {}}
    assert _get_profiles_and_access(manifest) == {
        job_ref: (declared.get(job_ref), type_access.get(job_ref, access))
        for job_ref, (_, access) in JOBS["prod"].items()
    }


@pytest.mark.parametrize("isolated", [False, True], ids=["inprocess", "isolated"])
def test_manifest_strict_environment_without_profiles(isolated: bool) -> None:
    with importable_workspace(WORKSPACE, *MODULES) as ctx:
        # a strict environment takes only profiles with settings files
        create_profile_settings(ctx, ["solo-write"])
        add_environments(ctx, {"solo": create_environment_definition("solo")})
        environment = activate_environment("solo")
        with pytest.raises(ProfileDataAccessNotAvailable) as exc:
            manifest_from_module("__deployment__", environment, isolated=isolated)
        # the message names the job and the fixes
        message = str(exc.value)
        assert "Job `jobs.jobs.api` declares read data access." in message
        assert "dlthub profile add solo-read --access read --environment solo" in message
        assert "strict_access: false" in message


def test_new_environment_deploys_batch_jobs() -> None:
    """A new environment is strict and has only its default write profile. It is not the default
    environment and gets no workspace dashboard, so a deployment of batch jobs needs no other
    profile."""
    with importable_workspace("deployment_mixed", "__deployment__", "plain") as ctx:
        # `add-environment` creates the files of `ci-write`, and `access` gets settings files too
        create_profile_settings(ctx, ["ci-write", "access"])
        add_environments(ctx, {"ci": create_environment_definition("ci")})
        manifest, warnings = manifest_from_module("__deployment__", activate_environment("ci"))
        assert warnings == []
        assert job_profiles(manifest) == {
            "jobs.__deployment__.batch_one": "ci-write",
            "jobs.__deployment__.load_fruitshop": "ci-write",
            "jobs.plain": "ci-write",
        }
        # the default environment gets the dashboard, with the profile that has read data access
        manifest, _ = manifest_from_module("__deployment__", activate_environment("prod"))
        assert job_profiles(manifest)[DASHBOARD_JOB_REF] == "access"


@pytest.mark.parametrize("isolated", [False, True], ids=["inprocess", "isolated"])
def test_job_profile_not_in_environment(isolated: bool) -> None:
    """A job that declares a profile of `prod` cannot be deployed to `ci`."""
    with importable_workspace(WORKSPACE, *MODULES):
        environment = activate_environment("ci")
        with pytest.raises(JobProfileNotInEnvironment) as exc:
            manifest_from_module("jobs", environment, isolated=isolated, use_all=False)
        message = str(exc.value)
        assert "not a profile of environment `ci`" in message
        assert "ci-write, ci-read, ci-none" in message and "--environment" in message


DEPLOYMENT_BEFORE_PROFILES = '''"""Deployment of a workspace created before profiles were declared."""

from dlt.hub.run import job

__all__ = ["load", "report"]


@job
def load() -> int:
    return 1


@job(require={"profile": "%s"}, access={"data": ["write"]})
def report() -> int:
    return 2
'''
LOAD_REF = "jobs.__deployment__.load"
REPORT_REF = "jobs.__deployment__.report"


@contextmanager
def _create_workspace_before_profiles(
    job_profile: str, configured: List[str], with_workspace_id: bool = False
) -> Iterator[WorkspaceRunContext]:
    """A workspace created before profiles were declared: `.dlt/.workspace` is empty, the
    `configured` profiles have settings files and the `report` job of `__deployment__.py` declares
    `job_profile`. `with_workspace_id`, the settings files name a workspace id."""
    with importable_workspace("empty", "__deployment__") as ctx:
        touch_settings(ctx, *(f"{name}.config.toml" for name in configured))
        if with_workspace_id:
            for name in configured:
                append_settings(
                    ctx, f"{name}.config.toml", f'[runtime]\nworkspace_id = "{name}-ws-id"\n'
                )
        with open(os.path.join(ctx.run_dir, "__deployment__.py"), "w", encoding="utf-8") as f:
            f.write(DEPLOYMENT_BEFORE_PROFILES % job_profile)
        importlib.invalidate_caches()
        # the copy migrated `.workspace` when it loaded. After `empty_workspace_file`, it
        # migrates again with the settings files above
        empty_workspace_file(ctx)
        yield ctx


@pytest.mark.parametrize("isolated", [False, True], ids=["inprocess", "isolated"])
def test_job_profile_access_mismatch(isolated: bool) -> None:
    """A strict environment refuses a batch job that declares a profile with read data access."""
    with _create_workspace_before_profiles("access", ["prod", "access"]) as ctx:
        doc = load_workspace_definition(ctx)
        doc["environments"]["prod"]["strict_access"] = True
        save_definition(ctx, doc)
        environment = activate_environment("prod")
        with pytest.raises(JobProfileAccessMismatch) as exc:
            manifest_from_module("__deployment__", environment, isolated=isolated)
        message = str(exc.value)
        assert f"Job `{REPORT_REF}` declares profile `access` with read data access" in message
        assert "Environment `prod` is strict about access" in message


def _add_to_prod(ctx: WorkspaceRunContext, profile: str) -> str:
    """Adds `profile` like `dlthub profile add <profile> --access write --environment prod`, with
    its settings files."""
    create_profile_settings(ctx, [profile])
    add_profiles(ctx, {profile: {"data_access": "write"}}, "prod")
    return "prod"


def _move_to_prod(ctx: WorkspaceRunContext, profile: str) -> str:
    """Edits `.dlt/.workspace`: the declaration of `profile` moves from the environment of its
    own to the profiles of `prod`."""
    doc = load_workspace_definition(ctx)
    moved = doc["environments"].pop(profile)["profiles"][profile]
    moved["env"] = "prod"
    # `prod` stays the default profile with write data access
    del moved["default"]
    doc["environments"]["prod"]["profiles"][profile] = moved
    save_definition(ctx, doc)
    return "prod"


def _get_own_environment(ctx: WorkspaceRunContext, profile: str) -> str:
    """Changes nothing: the deployment goes to the environment of `profile`."""
    return ctx.get_profile_definition(profile)["env"]


@pytest.mark.parametrize(
    "job_profile,configured,with_workspace_id,fails_in_prod,fixes",
    [
        ("reports", [], False, True, [_add_to_prod]),
        ("analytics", ["analytics"], False, False, [_get_own_environment]),
        # the first fix changes nothing, so the second one starts from the same workspace
        ("stg", ["stg"], True, True, [_get_own_environment, _move_to_prod]),
    ],
    ids=["undeclared-profile", "migrated-profile", "migrated-workspace-profile"],
)
def test_job_profile_after_migration(
    job_profile: str,
    configured: List[str],
    with_workspace_id: bool,
    fails_in_prod: bool,
    fixes: List[Callable[[WorkspaceRunContext, str], str]],
) -> None:
    """A job of a workspace from before profiles declares a profile. A migrated profile with
    settings files deploys to `prod`. An undeclared one, or one that names a workspace id, fails
    in `prod` and deploys after a fix that the message names."""
    with _create_workspace_before_profiles(job_profile, configured, with_workspace_id) as ctx:
        assert ctx.profile == "dev"
        own_environments = configured if with_workspace_id else []
        assert list(ctx.environment_definitions) == ["prod", *own_environments]
        if fails_in_prod:
            with pytest.raises(JobProfileNotInEnvironment) as exc:
                manifest_from_module("__deployment__", activate_environment("prod"))
            message = str(exc.value)
            assert f"Job `{REPORT_REF}` declares profile `{job_profile}`" in message
            assert "not a profile of environment `prod` (prod, access, no-access)" in message
        else:
            assert _get_own_environment(ctx, job_profile) == "prod"

        for fix in fixes:
            environment = activate_environment(fix(active(), job_profile))
            manifest, warnings = manifest_from_module("__deployment__", environment)
            assert manifest["environment"] == environment["name"]
            profiles = job_profiles(manifest)
            # `access` has no settings files: the dashboard of `prod` gets `prod`, with a warning
            in_prod = environment["name"] == "prod"
            assert profiles.pop(DASHBOARD_JOB_REF, None) == ("prod" if in_prod else None)
            assert warnings == (
                [
                    f"profile `access` has no settings files: 1 job (`{DASHBOARD_JOB_REF}`) that"
                    " declares read data access runs with `prod` (write data access). Create the"
                    " settings files with `dlthub profile add access` to give them read data"
                    " access."
                ]
                if in_prod
                else []
            )
            # a job that declares no profile gets the default write profile
            assert profiles == {
                LOAD_REF: get_default_profile_for_env(environment, "write"),
                REPORT_REF: job_profile,
            }
            # the settings files of the profile go with the deployment of its environment
            if job_profile in configured:
                assert f"{job_profile}.config.toml" in shipped_settings(active(), environment)
