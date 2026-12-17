import sys
from typing import Any, Optional, cast

import pytest

from dlt._workspace.deployment import JobFactory, make_job_factory
from dlt._workspace.deployment.launchers.job import run as job_run
from dlt._workspace.deployment.manifest import generate_manifest
from dlt._workspace.deployment.typing import TJobRunContext, TRuntimeEntryPoint


class RecordingJob(JobFactory[Any, Any]):
    """A job without a function that keeps the run context of its last run."""

    def __init__(self) -> None:
        super().__init__()
        self.run_context: Optional[TJobRunContext] = None

    def run(self, run_context: TJobRunContext) -> Any:
        self.run_context = run_context
        return self.name


recorded = cast(RecordingJob, make_job_factory(factory_cls=RecordingJob, name="recording"))
described = cast(
    RecordingJob, make_job_factory(factory_cls=RecordingJob, name="described", section="custom")
)
described.description = "Records its run context."
# does not override `run`
bodiless = make_job_factory(name="bodiless", section="custom")

MODULE = sys.modules[__name__]
SECTION = __name__.rsplit(".", 1)[-1]


def test_section_set_at_declaration_names_job_before_manifest() -> None:
    assert described.job_ref == "jobs.custom.described"
    assert described.success == "job.success:jobs.custom.described"
    assert described.fail == "job.fail:jobs.custom.described"


def test_manifest_entry_of_job_without_function() -> None:
    manifest, _ = generate_manifest(MODULE, None, use_all=False)
    jobs = {str(job["job_ref"]): job for job in manifest["jobs"]}

    # entry point is the module attribute, the section is the module unless set
    job = jobs[f"jobs.{SECTION}.recording"]
    assert job["entry_point"] == {
        "module": __name__,
        "function": "recorded",
        "job_type": "batch",
        "launcher": "dlt._workspace.deployment.launchers.job",
    }
    assert "description" not in job
    assert "inputs" not in job
    assert "config_keys" not in job

    job = jobs["jobs.custom.described"]
    assert job["entry_point"]["function"] == "described"
    assert job["description"] == "Records its run context."


def _entry_point(function: str, job_ref: str, refresh: bool = False) -> TRuntimeEntryPoint:
    return {
        "module": __name__,
        "function": function,
        "job_type": "batch",
        "launcher": "dlt._workspace.deployment.launchers.job",
        "job_ref": job_ref,  # type: ignore[typeddict-item]
        "refresh": refresh,
    }


def test_launcher_runs_job_without_function() -> None:
    job_ref = f"jobs.{SECTION}.recording"
    result = job_run(
        _entry_point("recorded", job_ref, refresh=True), run_id="run-1", trigger="manual:"
    )
    # what `run` returns is the result of the job
    assert result == "recording"
    assert recorded.run_context["run_id"] == "run-1"
    assert recorded.run_context["refresh"] is True
    # bound by the launcher too, in a process that did not build the manifest
    assert recorded.job_ref == job_ref


def test_job_without_function_must_override_run_and_call() -> None:
    with pytest.raises(NotImplementedError, match="bodiless.*`run`"):
        job_run(_entry_point("bodiless", "jobs.custom.bodiless"), run_id="run-2", trigger="manual:")
    with pytest.raises(NotImplementedError, match="bodiless.*`__call__`"):
        bodiless()
