import sys
from typing import Any, Optional, cast

from dlt._workspace.deployment.decorators import JobFactory, _make_job_factory
from dlt._workspace.deployment.launchers.job import run as job_run
from dlt._workspace.deployment.manifest import generate_manifest
from dlt._workspace.deployment.typing import TJobRunContext, TRuntimeEntryPoint


class RecordingJob(JobFactory[Any, Any]):
    """A job without a function that keeps the run context of its last run."""

    def __init__(self) -> None:
        super().__init__()
        self.run_context: Optional[TJobRunContext] = None

    def __call__(self, run_context: Optional[TJobRunContext] = None) -> None:
        self.run_context = run_context


class PlainJob(JobFactory[Any, Any]):
    def __init__(self) -> None:
        super().__init__()
        self.calls = 0

    def __call__(self) -> None:
        self.calls += 1


recorded = cast(RecordingJob, _make_job_factory(factory_cls=RecordingJob, name="recording"))
plain = cast(PlainJob, _make_job_factory(factory_cls=PlainJob, name="plain", section="custom"))

MODULE = sys.modules[__name__]
SECTION = __name__.rsplit(".", 1)[-1]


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
    assert jobs["jobs.custom.plain"]["entry_point"]["function"] == "plain"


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
    job_run(_entry_point("recorded", job_ref, refresh=True), run_id="run-1", trigger="manual:")
    # `__call__` declares `run_context`
    assert recorded.run_context["run_id"] == "run-1"
    assert recorded.run_context["refresh"] is True
    # bound by the launcher too, in a process that did not build the manifest
    assert recorded.job_ref == job_ref

    job_run(_entry_point("plain", "jobs.custom.plain"), run_id="run-2", trigger="manual:")
    assert plain.calls == 1
