import sys
from typing import Any, Dict, cast

from dlt._workspace.deployment import job
from dlt._workspace.deployment.launchers.job import run as job_run
from dlt._workspace.deployment.manifest import generate_manifest
from dlt._workspace.deployment.typing import TJobDefinition, TJobRunContext, TRuntimeEntryPoint


@job
def with_run_context(run_context: TJobRunContext = None) -> Any:
    return run_context["run_id"]


@job
def without_run_context() -> str:
    return "no run context"


@job
def described() -> None:
    """The docstring."""


@job
def redescribed() -> None:
    """The docstring."""


redescribed.description = "Set on the job."


def _jobs() -> Dict[str, TJobDefinition]:
    manifest, _ = generate_manifest(sys.modules[__name__], None, use_all=False)
    return {str(job_def["job_ref"]).rsplit(".", 1)[-1]: job_def for job_def in manifest["jobs"]}


def _launch(job_def: TJobDefinition, run_id: str) -> Any:
    entry_point = cast(
        TRuntimeEntryPoint, {**job_def["entry_point"], "job_ref": job_def["job_ref"]}
    )
    return job_run(entry_point, run_id=run_id, trigger="manual:")


def test_run_passes_run_context_when_declared() -> None:
    jobs = _jobs()
    assert _launch(jobs["with_run_context"], "run-1") == "run-1"
    assert _launch(jobs["without_run_context"], "run-2") == "no run context"


def test_description_set_on_job_wins_over_docstring() -> None:
    jobs = _jobs()
    assert jobs["redescribed"]["description"] == "Set on the job."
    assert jobs["described"]["description"] == "The docstring."
