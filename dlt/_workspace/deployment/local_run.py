"""Finds the job that a local run starts. A plugin can use these functions in a command of its own,
together with `dlt._workspace.cli.local_run`."""

import sys
from typing import Any, List, Optional, Sequence, Tuple

from dlt.common.reflection.ref import object_from_ref

from dlt._workspace._workspace_context import active
from dlt._workspace.cli import echo as fmt
from dlt._workspace.environment import get_deployment_environment, get_deployment_module_for_env
from dlt._workspace.typing import TEnvironmentDefinition
from dlt._workspace.deployment._job_ref import format_job_label
from dlt._workspace.deployment.decorators import JobFactory
from dlt._workspace.deployment.exceptions import (
    AmbiguousJobSelector,
    JobResolutionError,
    ManifestImportError,
)
from dlt._workspace.deployment.manifest import (
    generate_manifest_hash,
    get_deployment_module_file,
    is_module_missing,
    manifest_from_module,
)
from dlt._workspace.deployment.typing import (
    TEntryPoint,
    TJobDefinition,
    TJobsDeploymentManifest,
)


def load_manifest_with_warnings(
    name_or_path: Optional[str],
    environment: Optional[TEnvironmentDefinition],
    *,
    use_all: bool = True,
) -> Tuple[TJobsDeploymentManifest, str, List[str]]:
    """Creates the manifest with the jobs of a deployment module.

    Args:
        name_or_path (Optional[str]): Name of the module or path to its `.py` file. Defaults to
            the deployment module of `environment`.
        environment (Optional[TEnvironmentDefinition]): Environment that the jobs deploy to.
            `None` for a local run.
        use_all (bool): Reads only the jobs in `__all__` of the module. Set it to `False` for a
            file that is not a deployment module.

    Returns:
        Tuple[TJobsDeploymentManifest, str, List[str]]: The manifest, its hash and the warnings
            to show to the user.

    Raises:
        ManifestImportError: The module does not exist or cannot be imported.
    """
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


def pick_one_job(candidates: Sequence[Tuple[TJobDefinition, str]]) -> Tuple[TJobDefinition, str]:
    """Asks the user which job to run. Does not ask when there is only one.

    Args:
        candidates (Sequence[Tuple[TJobDefinition, str]]): Definitions of the jobs, each with the
            trigger that it runs with.

    Returns:
        Tuple[TJobDefinition, str]: The job and its trigger.

    Raises:
        AmbiguousJobSelector: There are several jobs and dlt cannot ask, ie. outside of a terminal.
    """
    if not candidates:
        raise ValueError("pick_one_job called with empty candidate list")
    if len(candidates) == 1:
        return candidates[0]
    if not (sys.stdin.isatty() and sys.stdout.isatty()) or not fmt.is_interactive():
        raise AmbiguousJobSelector(candidates)

    fmt.echo("%d jobs match:" % len(candidates))
    for i, (jd, t) in enumerate(candidates, 1):
        label = format_job_label(jd["job_ref"], jd.get("expose"), jd.get("deliver"))
        fmt.echo("  %d. %s  (trigger: %s)" % (i, label, t))
    choice = fmt.prompt(
        "Pick a job",
        choices=[str(i) for i in range(1, len(candidates) + 1)],
        default="1",
    )
    return candidates[int(choice) - 1]


def resolve_profile(
    user_profile: Optional[str], job_def: TJobDefinition
) -> Tuple[str, Optional[str]]:
    """Gets the profile that a local run of a job uses.

    Args:
        user_profile (Optional[str]): Profile that the user passed. Defaults to the active one.
        job_def (TJobDefinition): Definition of the job in the manifest.

    Returns:
        Tuple[str, Optional[str]]: The profile, and a warning when the job declares another one.
    """
    current = user_profile if user_profile is not None else active().profile
    declared = job_def.get("require", {}).get("profile")
    warning: Optional[str] = None
    if declared is not None and declared != current:
        warning = f"Job declares profile {declared!r} but running on current profile {current!r}"
    return current, warning


def resolve_job(entry_point: TEntryPoint) -> JobFactory[Any, Any]:
    """Imports the module of a job and gets the job from it.

    Args:
        entry_point (TEntryPoint): Entry point of the job, `entry_point` in its definition.

    Returns:
        JobFactory[Any, Any]: The job.

    Raises:
        JobResolutionError: The entry point names no job.
    """
    function = entry_point.get("function")
    if not function:
        raise JobResolutionError(
            entry_point["module"],
            "entry_point.function must be set; use a module launcher for module-level jobs",
        )
    ref = f"{entry_point['module']}.{function}"

    def _typechecker(obj: Any) -> JobFactory[Any, Any]:
        if isinstance(obj, JobFactory):
            return obj
        raise JobResolutionError(ref, f"expected JobFactory, got {type(obj).__name__}")

    result, trace = object_from_ref(ref, _typechecker, raise_exec_errors=True)
    if result is None:
        raise JobResolutionError(ref, f"{trace.reason}" + (f" ({trace.exc})" if trace.exc else ""))
    # a job without a function has no module of its own for its section
    result.bind_module_attr(entry_point["module"], function)
    return result  # type: ignore[no-any-return]
