"""Tests for manifest generation from deployment modules."""

import sys
from importlib import import_module
from io import BytesIO
from types import ModuleType
from typing import List, Optional, Tuple

import pytest

from dlt.common.configuration import plugins
from dlt._workspace.deployment.decorators import job
from dlt._workspace.deployment.exceptions import InvalidManifest, InvalidTrigger
from dlt._workspace.deployment.manifest import (
    DASHBOARD_JOB_REF,
    default_dashboard_manifest,
    generate_manifest,
    is_module_missing,
    load_manifest,
    manifest_from_module,
    save_manifest,
    validate_manifest,
)
from dlt._workspace.deployment.typing import (
    MANIFEST_ENGINE_VERSION,
    TIntervalSpec,
    TJobDefinition,
    TJobRef,
    TJobsDeploymentManifest,
    TTrigger,
)
from dlt._workspace.typing import TEnvironmentDefinition

from tests.workspace.utils import full_environment, isolated_workspace

WORKSPACE = "tests.workspace.cases.runtime_workspace"


def _user_jobs(jobs: List[TJobDefinition]) -> List[TJobDefinition]:
    """Filter out auto-included workspace jobs (dashboard)."""
    return [j for j in jobs if j["job_ref"] != DASHBOARD_JOB_REF]


def test_manifest_round_trip_preserves_require_instance() -> None:
    """`require.instance.size` survives serialization — the backend reads it from the manifest."""

    @job(require={"instance": {"size": "medium"}})
    def train():
        pass

    module = ModuleType("__deployment_instance_test__")
    module.train = train  # type: ignore[attr-defined]
    module.__all__ = ["train"]  # type: ignore[attr-defined]
    manifest, _ = generate_manifest(module, None)

    buf = BytesIO()
    save_manifest(manifest, buf)
    buf.seek(0)
    loaded = load_manifest(buf)

    train_job = _user_jobs(loaded["jobs"])[0]
    assert train_job["require"]["instance"] == {"size": "medium"}


@pytest.mark.parametrize(
    "trigger,tz,interval,expected,snapped_bounds",
    [
        (
            "schedule:0 0 * * *",
            "UTC",
            {"start": "2024-01-01T00:00:00Z", "end": "2024-02-01T00:00:00Z"},
            {"start": "2024-01-01T00:00:00Z", "end": "2024-02-01T00:00:00Z"},
            [],
        ),
        (
            "schedule:0 0 * * *",
            "UTC",
            {"start": "2024-01-01T06:30:00Z", "end": "2024-02-01T06:30:00Z"},
            {"start": "2024-01-01T00:00:00+00:00", "end": "2024-02-01T00:00:00+00:00"},
            ["start", "end"],
        ),
        # dlt reads a naive value in the timezone of the job and writes it in UTC for the runtime
        (
            "schedule:0 0 * * *",
            "Europe/Berlin",
            {"start": "2024-01-01T00:00:00"},
            {"start": "2023-12-31T23:00:00+00:00"},
            [],
        ),
        (
            "schedule:0 0 * * *",
            "Europe/Berlin",
            {"start": "2024-01-01T06:30:00"},
            {"start": "2023-12-31T23:00:00+00:00"},
            ["start"],
        ),
        ("every:1h", "Europe/Berlin", {"start": "2024-01-01T06:30:00"}, None, []),
    ],
    ids=["on-ticks", "off-ticks", "naive-on-tick", "naive-off-tick", "every-job"],
)
def test_manifest_snaps_interval_to_schedule(
    trigger: str,
    tz: str,
    interval: TIntervalSpec,
    expected: Optional[TIntervalSpec],
    snapped_bounds: List[str],
) -> None:
    """The manifest holds the interval bounds of a `schedule:` job as the job reads them."""

    @job(trigger=trigger, interval=interval, require={"timezone": tz})
    def load():
        pass

    module = ModuleType("__deployment_interval_test__")
    module.load = load  # type: ignore[attr-defined]
    module.__all__ = ["load"]  # type: ignore[attr-defined]
    manifest, warnings = generate_manifest(module, None)

    assert _user_jobs(manifest["jobs"])[0]["interval"] == (expected or interval)
    snap_warnings = [w for w in warnings if "snapped backward" in w]
    assert [w.split(" interval ")[1].split()[0] for w in snap_warnings] == snapped_bounds
    # the job keeps the interval as declared and validation does not warn again
    assert load.interval == interval
    assert not any("snapped" in w for w in validate_manifest(manifest).warnings)


def test_full_deployment() -> None:
    """Full deployment module discovers all job types."""
    mod = import_module(f"{WORKSPACE}.deployment_full")
    manifest, warnings = generate_manifest(mod, None)

    assert manifest["engine_version"] == MANIFEST_ENGINE_VERSION
    assert manifest["deployment_module"] == f"{WORKSPACE}.deployment_full"
    # only the first line of the multi-line docstring is used as the manifest description
    assert manifest["description"] == "Full workspace deployment with all job types."
    assert "second line" not in manifest["description"]
    assert "\n" not in manifest["description"]
    assert manifest["tags"] == ["production", "team:data"]

    job_refs = {j["job_ref"] for j in manifest["jobs"]}

    # batch jobs
    assert "jobs.batch_jobs.backfill" in job_refs
    assert "jobs.batch_jobs.daily_ingest" in job_refs
    assert "jobs.batch_jobs.transform" in job_refs
    assert "jobs.batch_jobs.maintenance" in job_refs

    # interactive jobs
    assert "jobs.interactive_jobs.api_server" in job_refs
    assert "jobs.interactive_jobs.mcp_tools" in job_refs

    # module-level framework jobs
    assert "jobs.marimo_notebook" in job_refs
    assert "jobs.mcp_server" in job_refs
    assert "jobs.streamlit_app" in job_refs

    assert len(_user_jobs(manifest["jobs"])) == 9
    assert warnings == []


def test_full_deployment_job_details() -> None:
    """Check individual job properties in full deployment."""
    mod = import_module(f"{WORKSPACE}.deployment_full")
    manifest, _ = generate_manifest(mod, None)

    jobs_by_ref = {j["job_ref"]: j for j in manifest["jobs"]}

    # batch job with timeout — schedule trigger is default_trigger
    daily = jobs_by_ref[TJobRef("jobs.batch_jobs.daily_ingest")]
    assert daily["entry_point"]["job_type"] == "batch"
    assert daily["execute"]["timeout"]["timeout"] == 14400.0
    assert daily["default_trigger"] == TTrigger("schedule:0 8 * * *")

    # batch job with chained triggers only: a job event names the run that fired it, so it
    # never stands in for a manual run and the job has no default trigger
    transform = jobs_by_ref[TJobRef("jobs.batch_jobs.transform")]
    assert len(transform["triggers"]) == 2
    assert all("job.success:" in t for t in transform["triggers"])
    assert "default_trigger" not in transform
    assert transform["description"] == "Transform ingested data."

    # starred job with config keys
    maintenance = jobs_by_ref[TJobRef("jobs.batch_jobs.maintenance")]
    assert maintenance["expose"]["starred"] is True
    assert maintenance["expose"]["tags"] == ["ops"]
    assert "cleanup_days" in maintenance.get("config_keys", [])

    # interactive rest api
    api = jobs_by_ref[TJobRef("jobs.interactive_jobs.api_server")]
    assert api["entry_point"]["job_type"] == "interactive"
    assert api["expose"]["interface"] == "rest_api"
    assert api["expose"]["manual"] is True
    assert "http:" in api["triggers"]

    # marimo notebook (detected from module)
    notebook = jobs_by_ref[TJobRef("jobs.marimo_notebook")]
    assert notebook["entry_point"]["job_type"] == "interactive"
    assert notebook["entry_point"]["launcher"] == "dlt._workspace.deployment.launchers.marimo"
    assert "Test Notebook" in notebook.get("description", "")
    assert notebook.get("expose", {}).get("category") == "notebook"

    # mcp server (detected from module)
    mcp = jobs_by_ref[TJobRef("jobs.mcp_server")]
    assert mcp["expose"]["interface"] == "mcp"
    assert "test-tools" in mcp.get("description", "")

    # streamlit (detected from module)
    st_app = jobs_by_ref[TJobRef("jobs.streamlit_app")]
    assert st_app["expose"]["interface"] == "gui"
    assert st_app["description"] == "Test dashboard."
    assert st_app.get("expose", {}).get("category") == "dashboard"


def test_inputs_and_config_keys_are_one_list() -> None:
    """A job declares the arguments configuration injects, twice: as names and as a schema."""
    module = ModuleType("__deployment_inputs_test__")
    from tests.workspace.cases.runtime_workspace import batch_jobs

    names = ["backfill", "maintenance", "context_aware", "context_optional", "interval_aware"]
    for name in names:
        setattr(module, name, getattr(batch_jobs, name))
    module.__all__ = names  # type: ignore[attr-defined]
    manifest, _ = generate_manifest(module, None)

    for job_def in manifest["jobs"]:
        declared = set((job_def.get("inputs") or {}).get("properties") or {})
        assert declared == set(job_def.get("config_keys") or []), job_def["job_ref"]
        # neither is written empty: nothing to declare means no key at all
        assert ("inputs" in job_def) == ("config_keys" in job_def), job_def["job_ref"]

    jobs_by_ref = {j["job_ref"]: j for j in manifest["jobs"]}
    maintenance = jobs_by_ref[TJobRef("jobs.batch_jobs.maintenance")]
    assert maintenance["inputs"]["required"] == ["cleanup_days"]
    # the run context is the launcher's to pass, in either form it is written
    assert "inputs" not in jobs_by_ref[TJobRef("jobs.batch_jobs.context_optional")]
    assert "config_keys" not in jobs_by_ref[TJobRef("jobs.batch_jobs.context_optional")]


def test_batch_only_deployment() -> None:
    """Deployment with only batch jobs."""
    mod = import_module(f"{WORKSPACE}.deployment_batch_only")
    manifest, warnings = generate_manifest(mod, None)

    user_jobs = _user_jobs(manifest["jobs"])
    assert len(user_jobs) == 3
    assert warnings == []

    for j in user_jobs:
        assert j["entry_point"]["job_type"] == "batch"


def test_deployment_with_unknown_warns() -> None:
    """Unknown items in __all__ produce warnings."""
    mod = import_module(f"{WORKSPACE}.deployment_with_unknown")
    manifest, warnings = generate_manifest(mod, None)

    assert len(_user_jobs(manifest["jobs"])) == 1
    assert any("helper" in w and "not a recognized" in w for w in warnings)


def test_deployment_with_local_module() -> None:
    """Plain local module detected as batch job via __all__."""
    mod = import_module(f"{WORKSPACE}.deployment_with_local_module")
    manifest, warnings = generate_manifest(mod, None)

    job_refs = {j["job_ref"] for j in manifest["jobs"]}
    assert "jobs.batch_jobs.backfill" in job_refs
    assert "jobs.etl_script" in job_refs
    assert warnings == []

    etl = next(j for j in manifest["jobs"] if j["job_ref"] == "jobs.etl_script")
    assert etl["entry_point"]["job_type"] == "batch"
    assert etl["entry_point"]["function"] is None
    assert etl["description"] == "ETL script that runs as __main__."


def test_chained_triggers_resolved() -> None:
    """Triggers referencing jobs in same deployment are resolved."""
    mod = import_module(f"{WORKSPACE}.deployment_batch_only")
    manifest, _ = generate_manifest(mod, None)

    result = validate_manifest(manifest)
    assert result.unresolved_triggers == {}


def test_missing_all_falls_back_to_dict() -> None:
    """Module without __all__ falls back to __dict__ scan with warning."""
    mod = import_module(f"{WORKSPACE}.batch_jobs")
    manifest, warnings = generate_manifest(mod, None, use_all=True)

    assert any("no __all__" in w for w in warnings)
    assert len(manifest["jobs"]) > 0


def test_use_all_false_with_all_present() -> None:
    """`use_all=False` on a module that has `__all__` scans `__dict__` ad-hoc.

    Third-party imports must be filtered by `is_local_module`, helpers/constants
    must not produce "not a recognized" warnings, and the no-`__all__` advisory
    must not fire (the module does have `__all__`).
    """
    from unittest.mock import patch

    import dlt._workspace.deployment.manifest as M

    mod = import_module(f"{WORKSPACE}.deployment_with_extras")

    detect_calls: List[str] = []
    original_detect = M.detect_module_job

    def spy_detect_module_job(m: object) -> object:
        detect_calls.append(getattr(m, "__name__", repr(m)))
        return original_detect(m)  # type: ignore[arg-type]

    with patch.object(M, "detect_module_job", side_effect=spy_detect_module_job):
        manifest, warnings = generate_manifest(mod, None, use_all=False)

    job_refs = {j["job_ref"] for j in manifest["jobs"]}
    assert "jobs.batch_jobs.backfill" in job_refs

    # third-party / stdlib imports must be filtered out before framework detection
    assert "pendulum" not in detect_calls
    assert "os" not in detect_calls

    # no spurious "not a recognized" warnings for helpers/constants in __dict__
    assert not any("not a recognized" in w for w in warnings)

    # no advisory about missing __all__ — the module does have one
    assert not any("no __all__" in w for w in warnings)


def test_ad_hoc_batch_jobs() -> None:
    """Ad-hoc deployment scans __dict__ and finds all JobFactory instances."""
    mod = import_module(f"{WORKSPACE}.batch_jobs")
    manifest, warnings = generate_manifest(mod, None, use_all=False)

    job_refs = {j["job_ref"] for j in manifest["jobs"]}
    assert "jobs.batch_jobs.backfill" in job_refs
    assert "jobs.batch_jobs.daily_ingest" in job_refs
    assert "jobs.batch_jobs.transform" in job_refs
    assert "jobs.batch_jobs.maintenance" in job_refs

    # ad-hoc scan (no __all__) does not warn about non-job names
    assert not any("not a recognized" in w for w in warnings)

    # all user-defined are batch
    for j in _user_jobs(manifest["jobs"]):
        assert j["entry_point"]["job_type"] == "batch"


def test_ad_hoc_interactive_jobs() -> None:
    """Ad-hoc deployment from a module with interactive jobs."""
    mod = import_module(f"{WORKSPACE}.interactive_jobs")
    manifest, warnings = generate_manifest(mod, None, use_all=False)

    job_refs = {j["job_ref"] for j in manifest["jobs"]}
    assert "jobs.interactive_jobs.api_server" in job_refs
    assert "jobs.interactive_jobs.mcp_tools" in job_refs

    for j in manifest["jobs"]:
        assert j["entry_point"]["job_type"] == "interactive"


def test_ad_hoc_framework_mcp() -> None:
    """Ad-hoc deployment detects FastMCP singleton in the module itself."""
    mod = import_module(f"{WORKSPACE}.mcp_server")
    manifest, _ = generate_manifest(mod, None, use_all=False)

    jobs_by_ref = {j["job_ref"]: j for j in manifest["jobs"]}
    assert "jobs.mcp_server" in jobs_by_ref

    mcp_job = jobs_by_ref[TJobRef("jobs.mcp_server")]
    assert mcp_job["expose"]["interface"] == "mcp"
    assert "test-tools" in mcp_job.get("description", "")


def test_ad_hoc_framework_marimo() -> None:
    """Ad-hoc deployment detects marimo.App in the module itself."""
    mod = import_module(f"{WORKSPACE}.marimo_notebook")
    manifest, _ = generate_manifest(mod, None, use_all=False)

    jobs_by_ref = {j["job_ref"]: j for j in manifest["jobs"]}
    assert "jobs.marimo_notebook" in jobs_by_ref

    nb_job = jobs_by_ref[TJobRef("jobs.marimo_notebook")]
    assert nb_job["entry_point"]["launcher"] == "dlt._workspace.deployment.launchers.marimo"
    assert "Test Notebook" in nb_job.get("description", "")


def test_ad_hoc_framework_streamlit() -> None:
    """Ad-hoc deployment detects streamlit import in the module itself."""
    mod = import_module(f"{WORKSPACE}.streamlit_app")
    manifest, _ = generate_manifest(mod, None, use_all=False)

    jobs_by_ref = {j["job_ref"]: j for j in manifest["jobs"]}
    assert "jobs.streamlit_app" in jobs_by_ref

    st_job = jobs_by_ref[TJobRef("jobs.streamlit_app")]
    assert st_job["entry_point"]["launcher"] == "dlt._workspace.deployment.launchers.streamlit"
    assert st_job["description"] == "Test dashboard."


def test_ad_hoc_plain_module() -> None:
    """Ad-hoc deployment promotes a plain local Python module to a batch job."""
    mod = import_module(f"{WORKSPACE}.plain_module")
    manifest, _ = generate_manifest(mod, None, use_all=False)

    user_jobs = _user_jobs(manifest["jobs"])
    assert len(user_jobs) == 1
    job = user_jobs[0]
    assert job["job_ref"] == "jobs.plain_module"
    assert job["entry_point"]["job_type"] == "batch"
    assert job["entry_point"]["function"] is None
    assert job["entry_point"]["module"] == f"{WORKSPACE}.plain_module"
    assert job["description"] == "A plain module with no jobs."


def test_ad_hoc_etl_script() -> None:
    """Ad-hoc deployment promotes a plain Python script (no JobFactory, no framework)."""
    mod = import_module(f"{WORKSPACE}.etl_script")
    manifest, _ = generate_manifest(mod, None, use_all=False)

    user_jobs = _user_jobs(manifest["jobs"])
    assert len(user_jobs) == 1
    job = user_jobs[0]
    assert job["job_ref"] == "jobs.etl_script"
    assert job["entry_point"]["job_type"] == "batch"
    assert job["entry_point"]["function"] is None
    assert job["entry_point"]["module"] == f"{WORKSPACE}.etl_script"
    assert job["description"] == "ETL script that runs as __main__."


def test_ad_hoc_plain_module_not_promoted_with_use_all() -> None:
    """The self-promotion fallback only fires in ad-hoc (`use_all=False`) mode.

    A `__deployment__.py` that legitimately declares no jobs in `__all__` must
    not be accidentally promoted to a job.
    """
    mod = import_module(f"{WORKSPACE}.plain_module")
    manifest, _ = generate_manifest(mod, None, use_all=True)
    assert _user_jobs(manifest["jobs"]) == []


def test_ad_hoc_uses_fully_qualified_module_name() -> None:
    """Ad-hoc deployment stores fully qualified module name."""
    mod = import_module(f"{WORKSPACE}.batch_jobs")
    manifest, _ = generate_manifest(mod, None, use_all=False)

    assert manifest["deployment_module"] == f"{WORKSPACE}.batch_jobs"


def test_all_framework_triggers_use_portless_http() -> None:
    """All framework-detected jobs use http: trigger without port."""
    mod = import_module(f"{WORKSPACE}.deployment_full")
    manifest, _ = generate_manifest(mod, None)

    framework_refs = {
        "jobs.marimo_notebook",
        "jobs.mcp_server",
        "jobs.streamlit_app",
    }
    for j in manifest["jobs"]:
        if j["job_ref"] in framework_refs:
            assert "http:" in j["triggers"], f"{j['job_ref']} should use http: trigger"


def test_tags_in_expose() -> None:
    """Job tags are stored in expose spec, not as triggers."""
    mod = import_module(f"{WORKSPACE}.deployment_full")
    manifest, _ = generate_manifest(mod, None)

    jobs_by_ref = {j["job_ref"]: j for j in manifest["jobs"]}

    # maintenance has tags=["ops"] in expose
    maintenance = jobs_by_ref[TJobRef("jobs.batch_jobs.maintenance")]
    assert "ops" in maintenance["expose"]["tags"]
    assert "tag:ops" not in maintenance["triggers"]

    # streamlit has category="dashboard" in expose (not a tag)
    st_app = jobs_by_ref[TJobRef("jobs.streamlit_app")]
    assert st_app["expose"]["category"] == "dashboard"


def test_self_detection_before_dict_scan() -> None:
    """Framework module run ad-hoc is self-detected, not scanned for sub-modules."""
    mod = import_module(f"{WORKSPACE}.marimo_notebook")
    manifest, _ = generate_manifest(mod, None, use_all=False)

    user_jobs = _user_jobs(manifest["jobs"])
    assert len(user_jobs) == 1
    job = user_jobs[0]
    assert job["job_ref"] == "jobs.marimo_notebook"
    assert job["entry_point"]["job_type"] == "interactive"
    assert job["entry_point"]["launcher"] == "dlt._workspace.deployment.launchers.marimo"

    # no spurious batch job for the imported `marimo` package
    refs = {j["job_ref"] for j in manifest["jobs"]}
    assert "jobs.marimo" not in refs


def test_ad_hoc_does_not_pick_up_venv_modules() -> None:
    """Ad-hoc __dict__ scan skips installed packages even if venv is inside project."""
    mod = import_module(f"{WORKSPACE}.batch_jobs")
    manifest, _ = generate_manifest(mod, None, use_all=False)

    refs = {j["job_ref"] for j in _user_jobs(manifest["jobs"])}
    # batch_jobs imports dlt — should not appear as a job
    assert all(not ref.startswith("jobs.dlt") for ref in refs)
    # only actual JobFactory jobs from this module
    assert "jobs.batch_jobs.backfill" in refs


def test_default_dashboard_job_shape() -> None:
    """The dashboard that dlt adds is an interactive gui job served over http."""
    mod = import_module(f"{WORKSPACE}.__deployment__")
    manifest, _ = generate_manifest(mod, None)

    jobs_by_ref = {j["job_ref"]: j for j in manifest["jobs"]}
    dashboard = jobs_by_ref[DASHBOARD_JOB_REF]
    assert dashboard["entry_point"]["job_type"] == "interactive"
    assert dashboard["entry_point"]["launcher"] == "dlt._workspace.deployment.launchers.dashboard"
    assert dashboard["expose"]["interface"] == "gui"
    assert dashboard["expose"]["category"] == "dashboard"
    assert "http:" in dashboard["triggers"]


def test_dashboard_goes_with_the_deployment_module_of_the_default_environment() -> None:
    """A local run gets the dashboard. So does the deployment module of an environment that sets
    `deploy_dashboard`, by default the default environment when it is not strict."""
    # the workspace does not declare the environments: the manifest comes from the arguments alone
    mod = import_module(f"{WORKSPACE}.deployment_batch_only")
    qa: TEnvironmentDefinition = {
        **full_environment("qa"),
        "strict_access": False,
        "deployment_module": mod.__name__,
    }
    default_qa: TEnvironmentDefinition = {**qa, "default": True}
    cases: List[Tuple[Optional[TEnvironmentDefinition], bool, bool]] = [
        (None, True, True),
        (default_qa, True, True),
        (qa, True, False),
        # the module is not the deployment module of the environment
        ({**default_qa, "deployment_module": "__deployment__"}, True, False),
        ({**default_qa, "deploy_dashboard": False}, True, False),
        # `None` is not set
        ({**default_qa, "deploy_dashboard": None}, True, True),
        # a strict environment deploys it only when it sets `deploy_dashboard`
        ({**default_qa, "strict_access": True}, True, False),
        ({**default_qa, "strict_access": True, "deploy_dashboard": True}, True, True),
        # so does another environment, also a strict one
        ({**qa, "deploy_dashboard": True}, True, True),
        ({**qa, "strict_access": True, "deploy_dashboard": True}, True, True),
        # ad-hoc: `dlthub local serve <file>` serves that file alone
        (None, False, False),
        (default_qa, False, False),
    ]
    with isolated_workspace("default"):
        for environment, use_all, has_dashboard in cases:
            manifest, _ = generate_manifest(mod, environment, use_all=use_all)
            assert (DASHBOARD_JOB_REF in {j["job_ref"] for j in manifest["jobs"]}) is has_dashboard
            if environment is not None:
                assert manifest["environment"] == "qa"


def test_default_dashboard_manifest() -> None:
    """The dashboard-only manifest is for an environment: the dashboard gets the default profile
    with read data access, and an environment that deploys no dashboard gets none."""
    qa: TEnvironmentDefinition = {**full_environment("qa"), "strict_access": False}
    with isolated_workspace("default"):
        manifest = default_dashboard_manifest({**qa, "default": True})
        assert manifest["environment"] == "qa"
        assert [(j["job_ref"], j["require"]["profile"]) for j in manifest["jobs"]] == [
            (DASHBOARD_JOB_REF, "qa-read")
        ]
        assert default_dashboard_manifest(qa)["jobs"] == []
        # a local run gets the dashboard without a profile
        assert [j["job_ref"] for j in default_dashboard_manifest(None)["jobs"]] == [
            DASHBOARD_JOB_REF
        ]


def test_plugin_processes_manifest() -> None:
    """A plugin processes every manifest that dlt generates, the dashboard-only one too, before
    dlt validates it."""

    class Processor:
        def __init__(self) -> None:
            self.environments: List[Optional[str]] = []
            self.duplicate_job = False

        @plugins.hookimpl(specname="plug_deployment_manifest_processor")
        def process(
            self, manifest: TJobsDeploymentManifest, environment: Optional[TEnvironmentDefinition]
        ) -> Optional[List[str]]:
            self.environments.append(environment["name"] if environment else None)
            for job_def in manifest["jobs"]:
                job_def.setdefault("require", {})["provider"] = "test"
            if self.duplicate_job:
                manifest["jobs"].append(manifest["jobs"][0])
            return ["processed"]

    processor = Processor()
    manager = plugins.manager()
    manager.register(processor, name="test-manifest-processor")
    try:
        manifest, warnings = manifest_from_module(f"{WORKSPACE}.deployment_batch_only", None)
        assert {j["require"]["provider"] for j in manifest["jobs"]} == {"test"}
        assert warnings == ["processed"]

        qa: TEnvironmentDefinition = {**full_environment("qa"), "strict_access": False}
        with isolated_workspace("default"):
            dashboard = default_dashboard_manifest({**qa, "default": True})
        assert [j["require"]["provider"] for j in dashboard["jobs"]] == ["test"]
        assert processor.environments == [None, "qa"]

        # dlt validates the manifest that the plugin made
        processor.duplicate_job = True
        with pytest.raises(InvalidManifest):
            manifest_from_module(f"{WORKSPACE}.deployment_batch_only", None)
    finally:
        manager.unregister(name="test-manifest-processor")


@pytest.mark.parametrize(
    "mutation,error_frag",
    [
        (lambda j: j["entry_point"].__setitem__("job_type", "batch"), "must be interactive"),
        (lambda j: j["expose"].__setitem__("interface", "mcp"), "must have gui interface"),
        (lambda j: j["expose"].__setitem__("category", "notebook"), "must have dashboard category"),
    ],
    ids=["wrong-type", "wrong-interface", "wrong-category"],
)
def test_dashboard_validation_rejects_invalid(mutation: object, error_frag: str) -> None:
    """Dashboard job must be interactive with gui interface and dashboard category."""
    from dlt._workspace.deployment.manifest import default_dashboard_job, validate_job_definition

    job = default_dashboard_job()
    mutation(job)  # type: ignore[operator]
    result = validate_job_definition(job)
    assert any(error_frag in e for e in result.errors), f"expected {error_frag!r} in {result}"


@pytest.mark.parametrize("isolated", [False, True], ids=["inprocess", "isolated"])
def test_manifest_from_module_full_deployment(isolated: bool) -> None:
    """manifest_from_module discovers all jobs and returns valid manifest."""
    manifest, warnings = manifest_from_module(
        f"{WORKSPACE}.deployment_full", None, isolated=isolated
    )

    assert manifest["engine_version"] == MANIFEST_ENGINE_VERSION
    assert manifest["deployment_module"] == f"{WORKSPACE}.deployment_full"
    assert len(_user_jobs(manifest["jobs"])) == 9
    assert warnings == []

    job_refs = {j["job_ref"] for j in manifest["jobs"]}
    assert "jobs.batch_jobs.daily_ingest" in job_refs
    assert "jobs.marimo_notebook" in job_refs


@pytest.mark.parametrize("isolated", [False, True], ids=["inprocess", "isolated"])
def test_manifest_from_module_use_all_false(isolated: bool) -> None:
    """manifest_from_module with use_all=False scans __dict__ ad-hoc."""
    manifest, warnings = manifest_from_module(
        f"{WORKSPACE}.batch_jobs", None, use_all=False, isolated=isolated
    )

    job_refs = {j["job_ref"] for j in manifest["jobs"]}
    assert "jobs.batch_jobs.backfill" in job_refs
    assert "jobs.batch_jobs.daily_ingest" in job_refs


@pytest.mark.parametrize("isolated", [False, True], ids=["inprocess", "isolated"])
def test_manifest_from_module_invalid_module(isolated: bool) -> None:
    """Both modes raise ModuleNotFoundError for a bad module name, with the name of the module
    that is missing."""
    with pytest.raises(ModuleNotFoundError, match="nonexistent_module_xyz_123") as exc_info:
        manifest_from_module("nonexistent_module_xyz_123", None, isolated=isolated)
    assert is_module_missing(exc_info.value, "nonexistent_module_xyz_123")


@pytest.mark.parametrize("isolated", [False, True], ids=["inprocess", "isolated"])
def test_manifest_from_module_invalid_trigger(isolated: bool) -> None:
    """A definition error in the module comes back as itself from both modes."""
    with pytest.raises(InvalidTrigger, match="period must be like") as exc_info:
        manifest_from_module(f"{WORKSPACE}.invalid_trigger_jobs", None, isolated=isolated)
    exc = exc_info.value
    # only the message crosses the worker boundary, so the rebuilt error carries it whole
    assert exc.errors == ([str(exc)] if isolated else ["period must be like '5m', '1h', '1d'"])


def test_manifest_from_module_isolated_no_pollution() -> None:
    """Isolated mode does not leak the deployment module into the parent process."""
    module_path = f"{WORKSPACE}.deployment_full"
    marker = "deployment_full"

    # clean up any prior import of this module
    leaked_before = [k for k in sys.modules if marker in k]
    for k in leaked_before:
        del sys.modules[k]

    manifest_from_module(module_path, None, isolated=True)

    leaked = [k for k in sys.modules if marker in k]
    assert not leaked, f"isolated mode leaked modules: {leaked}"
