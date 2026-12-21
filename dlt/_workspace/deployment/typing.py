from datetime import datetime  # noqa: I251
from typing import Any, Dict, Final, List, Literal, Mapping, NamedTuple, NewType, Optional, Union

from dlt.common.pipeline import TFrameworkSetting  # noqa: F401
from dlt.common.pipeline import TFrameworkSpec, TRefreshMode
from dlt.common.typing import Annotated, NotRequired, TypedDict
from dlt.common.warnings import Deprecated

from dlt._workspace.typing import DEFAULT_DEPLOYMENT_MODULE  # noqa: F401
from dlt._workspace.typing import TWorkspaceAccess


MANIFEST_ENGINE_VERSION = 2
WORKSPACE_DEPRECATED_SINCE = "1.29.0"
"""dlt version the job-definition field renames were introduced in."""
REQUIREMENTS_ENGINE_VERSION = 2
AGENT_DEFINITION_ENGINE_VERSION = 1
JOB_RESULT_ENGINE_VERSION = 1
JOB_RESULT_PAYLOAD_TYPE = "job_result"
"""Beacon payload type for job results, at most 16 characters."""
MAIN_GROUP = "main"
"""Conventional group name for top-level workspace dependencies."""
TJobRef = NewType("TJobRef", str)
"""Resolved job reference in `jobs.<section>.<name>` or `jobs.<name>` form."""

DASHBOARD_JOB_REF = TJobRef("jobs.workspace.dashboard")
"""job_ref of the synthesized dashboard; doubles as its requirements group name."""

TTrigger = NewType("TTrigger", str)
"""Normalized trigger string in `type:expr` form, e.g. `"schedule:0 8 * * *"`."""

TTriggerType = Literal[
    "schedule",
    "every",
    "once",
    "job.success",
    "job.fail",
    "http",
    "deployment",
    "webhook",
    "tag",
    "manual",
    "pipeline_name",
]

TFreshnessConstraint = NewType("TFreshnessConstraint", str)
"""Opaque freshness constraint string in `type:job_ref` form."""

TFreshnessType = Literal["job.is_matching_interval_fresh", "job.is_fresh"]
"""Constraint types for interval freshness checks — not triggers."""

TTerminalRunStatus = Literal["completed", "failed", "cancelled", "skipped"]
"""Statuses of a finished run. Any other run status is a run in progress."""

TRefreshPolicy = Literal["always", "auto", "block", "skip"]
"""Where the refresh signal of a job goes
- `auto` - a refresh clears the job and passes on to the jobs below
- `always` - every start of the job refreshes it and all jobs below it
- `block` - a refresh stops before the job and does not reach the jobs below it
- `skip` - a refresh clears the job and passes on to the jobs below, but the runs of the job never
  get the refresh signal: it keeps its data and processes its intervals again
"""

TIncrementalSource = Literal["interval", "pipeline"]
"""How incrementals obtain their range during a job run
- `interval` - incrementals assume the interval of the job, state is managed by the scheduler
- `pipeline` - incrementals keep their own state in the pipeline (default).
"""

TIntervalMode = Literal["sequential", "parallel"]
"""How discrete intervals of a job are scheduled
- `sequential` - intervals are processed one after another, advancing a watermark (default)
- `parallel` - intervals are processed independently and tracked in the interval store.
"""


class HttpTriggerInfo(NamedTuple):
    port: Optional[int]
    path: str


class TParsedTrigger(NamedTuple):
    type: TTriggerType  # noqa: A003
    expr: Union[None, str, float, datetime, HttpTriggerInfo]
    raw: TTrigger


TJobType = Literal["batch", "interactive", "stream"]
"""Execution model: batch (run to completion), interactive (long-running HTTP), stream (consumer loop)."""

TInterfaceType = Literal["gui", "rest_api", "mcp"]
"""What a job exposes: web UI, programmatic API, or MCP tool server."""

TJobExposeCategory = Literal["pipeline", "mcp", "dashboard", "notebook", "background_agent"]
"""UI category for grouping jobs in the runtime interface."""

TJobResultCategory = Literal["job", "background_agent"]
"""Kind of result: `background_agent` for agent jobs, `job` for all others. See `TJobResult.type`."""

JOB_RESULT_CATEGORY: Final = "job"
BACKGROUND_AGENT_CATEGORY: Final = "background_agent"

THubEntityType = Literal["job-runs", "job", "workspace", "pipeline", "dataset"]
"""Kinds of workspace entity a job can act on. Hyphenated: the values are URI path segments."""
TLegacyHubEntityType = Literal["job-run"]
"""Deprecated spelling of `job-runs`, kept for older backends."""


class TJobExposeSpec(TypedDict, total=False):
    """User-facing UI presentation metadata, accepted by decorators."""

    display_name: str
    """Human-friendly label shown in the UI. May contain spaces and punctuation."""
    tags: Union[str, List[str]]
    """Job tags that can also be used to trigger group of jobs."""
    starred: bool
    """Show in top-level runtime UI."""
    manual: bool
    """When `True` (default), runner creates a `manual:` trigger for this job."""


class TJobObjectInput(TypedDict):
    """The input a UI fills with the entity a job is started from."""

    entity_type: Union[THubEntityType, TLegacyHubEntityType]
    input: str  # noqa: A003
    """Full config key of the input: `jobs.<section>.<job>.<input>`."""


class TExposeSpec(TJobExposeSpec):
    """Extends TJobExposeSpec will elements not directly set by users."""

    interface: NotRequired[TInterfaceType]
    """What the job exposes: `"gui"`, `"rest_api"` or `"mcp"`."""
    category: NotRequired[TJobExposeCategory]
    """UI grouping category (e.g. `"pipeline"`, `"notebook"`)."""
    object_input: NotRequired[TJobObjectInput]
    """First entity-typed input of the job; a UI fills it with the entity id to run the job for."""
    framework: NotRequired[TFrameworkSpec]
    """Framework the job runs."""


class TRequireSpec(TypedDict, total=False):
    """Runner (machine, environment) requirements for a job."""

    dependency_groups: List[str]
    """PEP 735 groups to install on top of the workspace's `default_groups`."""
    profile: str
    """Workspace profile name to activate for this job."""
    provider: str
    """Infra provider identifier (e.g. `"modal"`). Runtime default when unset."""
    instance: Dict[str, Any]
    """Runner instance requirements, e.g. `{"size": "medium"}`. Consult the online
    documentation for all supported instance configuration keys."""
    region: str
    """Runner region for placement (e.g. `"us-east-1"`, `"eu-west"`)."""
    timezone: str
    """IANA timezone for cron ticks and intervals (e.g. `"America/New_York"`). Default: UTC."""
    static_egress_ips: bool
    """When `True`, route outbound traffic through the workspace static egress IPs."""


TInstallMode = Literal["pypi", "path", "editable", "git", "archive"]


class TInstallSpec(TypedDict):
    """How a Python package is installed, derived from PEP 610 `direct_url.json`."""

    name: str
    extras: List[str]
    version: str
    mode: TInstallMode
    path: NotRequired[str]
    git_url: NotRequired[str]
    git_rev: NotRequired[str]
    archive_url: NotRequired[str]


TDependencyChangeOp = Literal["add", "upgrade", "newer"]


class TDependencyChange(TypedDict):
    """A change that makes a declared dependency meet what a workspace needs."""

    name: str
    op: TDependencyChangeOp
    """`add` a missing spec, `upgrade` a declared one, or keep a declared `newer` one."""
    spec: str
    """The spec to write. For `newer`, the spec that the workspace needs."""
    declared: NotRequired[str]
    """The declared spec that `upgrade` replaces or `newer` keeps."""


class TEntryPoint(TypedDict):
    """How to invoke the job code."""

    module: str
    """Python module path relative to workspace root."""
    function: Optional[str]
    """Function name within the module, or `None` for module-level jobs."""
    job_type: TJobType
    launcher: str
    """Fully qualified launcher module path."""


class TRunArgs(TypedDict, total=False):
    """Runtime-supplied arguments for launching a job.

    Provided by the runtime when invoking a launcher.
    """

    port: int
    """HTTP port assigned by the runtime for interactive jobs."""
    base_path: str
    """Reverse proxy subpath prefix (e.g. `"/workspace/123/notebook"`)."""


class TIntervalSpec(TypedDict):
    """Overall time range for interval-based job scheduling.

    Stored in the manifest. Together with the job's cron schedule, defines
    the set of discrete intervals to process.
    """

    start: Union[str, datetime]
    """ISO 8601 string or `datetime` for the start of the range. Required."""
    end: NotRequired[Union[str, datetime]]
    """ISO 8601 string or `datetime` for the end of the range. Defaults to now."""
    mode: NotRequired[TIntervalMode]
    """Interval scheduling mode. Defaults to `sequential` when not set."""


class TFreshnessOptions(TypedDict, total=False):
    """Tolerance of a freshness constraint on one upstream job."""

    max_stale_intervals: int
    """Upstream intervals that may be missing before the job is blocked. Defaults to 0."""
    stale_on_failed: bool
    """A failed or cancelled latest upstream run blocks the job. Defaults to `True`."""
    stale_when_running: bool
    """A run of the upstream in progress blocks the job. Defaults to `True`."""
    incremental: bool
    """The job reads the upstream's data interval by interval, so its interval ends where the
    upstream's data ends. `False` reads the upstream in full. Defaults to `True`, or to `False`
    when `max_stale_intervals` is above 0."""


MAX_STALE_INTERVALS_LIMIT: Final[int] = 1000
"""Largest accepted `max_stale_intervals`, freshness checks step back one interval at a time."""

DEFAULT_FRESHNESS_OPTIONS: Final[TFreshnessOptions] = {
    "max_stale_intervals": 0,
    "stale_on_failed": True,
    "stale_when_running": True,
    "incremental": True,
}


RUN_CONTEXT_INPUT = "run_context"
"""Job argument the launcher fills with `TJobRunContext`; never resolved from config."""


class TRetryContext(TypedDict):
    """Attempt metadata the platform attaches to a run."""

    attempt: int
    """Attempt number of this run, starting at 1."""
    max_retries: int
    """Retries allowed after the first attempt. `0` when retries are off."""
    previous_attempts: List[str]
    """Run ids of prior attempts, newest first. Empty on attempt 1."""
    run_number: NotRequired[int]
    """Run number shared by every attempt. Absent when not set."""


class TJobRunContext(TypedDict):
    """Job run context injected into job functions that declare a `run_context` argument."""

    run_id: str
    """Unique identifier for this job run."""
    trigger: TTrigger
    """The trigger string that fired this run."""
    run_args: NotRequired[TRunArgs]
    """Runtime-provided launch arguments (port, base_path), if available."""
    interval_start: NotRequired[datetime]
    """Start of the interval being processed."""
    interval_end: NotRequired[datetime]
    """End of the interval being processed."""
    refresh: bool
    """Refresh signal with request to refresh (reload) the data"""
    first_run: bool
    """The job never completed a run and was never refreshed. A first run started with a refresh
    also has the refresh signal."""
    profile: NotRequired[str]
    """Workspace profile that the job runs with. Absent outside a workspace."""
    retry: NotRequired[TRetryContext]
    """Attempt metadata of this run. Absent from platform versions that do not send it."""
    ai_loop: NotRequired[Any]  # `SupportsAgentLoop`, untyped to keep this module import free
    """Agent loop created by the agent launcher."""


class TRuntimeEntryPoint(TEntryPoint):
    """Entry point enriched with runtime-assigned launch arguments."""

    job_ref: TJobRef
    run_args: NotRequired[TRunArgs]
    interval_start: NotRequired[str]
    """ISO 8601 UTC start of the interval being processed."""
    interval_end: NotRequired[str]
    """ISO 8601 UTC end of the interval being processed."""
    interval_timezone: NotRequired[str]
    """IANA timezone name (from `require.timezone`); applied to the interval by the launcher."""
    incremental_mode: NotRequired[TIncrementalSource]
    """Incremental mode of the job, read by launchers from dlt 1.30.1 on."""
    allow_external_schedulers: NotRequired[bool]
    """Legacy form of `incremental_mode`, written only for launchers before dlt 1.30.1."""
    profile: NotRequired[str]
    """Active workspace profile, resolved from require.profile."""
    config: NotRequired[Dict[str, Any]]
    """Config key-value pairs injected as env vars before job execution."""
    refresh: NotRequired[bool]
    """Refresh signal with request to refresh (reload) the data"""
    first_run: NotRequired[bool]
    """The job never completed a run and was never refreshed."""
    retry: NotRequired[TRetryContext]
    """Attempt metadata of this run. Absent from platform versions that do not send it."""
    auto_refresh_pipeline_mode: NotRequired[TRefreshMode]
    """Refresh mode applied to every pipeline in the job when the refresh signal is set."""
    intercept_signals: NotRequired[bool]
    """Intercept SIGTERM and SIGINT during job execution. Defaults to `True` when
    absent; set to `False` to opt out."""


class TTimeoutSpec(TypedDict):
    """Expanded timeout specification stored in the manifest."""

    timeout: NotRequired[Union[int, float]]
    """Maximum duration of the job after which it will be terminated."""
    grace_period: NotRequired[Union[int, float]]
    """Seconds for graceful shutdown after sending termination signal."""


class TRetryPolicy(TypedDict):
    """`retry=` argument. Delay fields may be period strings; the manifest stores seconds."""

    max_retries: int
    """Retries after the first attempt, from `0` to `10`."""
    initial_delay: NotRequired[Union[int, float, str]]
    """Seconds, or a period such as `'30s'`. Default `30`."""
    backoff: NotRequired[Union[int, float]]
    """Multiplier from `1` to `100`. Default `2.0`."""
    max_delay: NotRequired[Union[int, float, str]]
    """Seconds, or a period. Caps every wait, including the first. Default `3600`."""
    jitter: NotRequired[bool]
    """Randomize each wait. Default `True`."""


class TRetrySpec(TypedDict):
    """Normalized retry policy stored as `execute.retry`."""

    max_retries: int
    """Retries after the first attempt, from `0` to `10`."""
    initial_delay: Union[int, float]
    """Seconds before the first retry. Finite and greater than zero."""
    backoff: Union[int, float]
    """Multiplier after each retry, from `1` to `100`. `1` is a constant delay."""
    max_delay: Union[int, float]
    """Cap on every wait, including the first, in seconds."""
    jitter: bool
    """Random wait from 50% to 100% of the capped delay. `False` turns that off."""


class TExecuteLimits(TypedDict):
    """How long a job's run may take and how many of them run at once."""

    timeout: NotRequired[Optional[TTimeoutSpec]]
    concurrency: NotRequired[Optional[int]]
    """Max concurrent runs. Default `1` for both batch and interactive jobs.
    Pass any positive integer to allow that many concurrent instances, or
    explicitly `None` to remove the limit."""


class TExecuteSpec(TExecuteLimits):
    """Runtime execution constraints for a job."""

    intercept_signals: NotRequired[bool]
    """Intercept SIGINT/SIGTERM around the whole job. Default `True`."""
    retry: NotRequired[TRetrySpec]
    """Retry policy. Set with the `retry` argument of the job decorator."""


class TDeliverSpec(TypedDict, total=False):
    """Associates a job with a data delivery target."""

    source_ref: str
    """Source rel_ref, e.g. `"sources.job_runs.chat_analytics"`."""
    pipeline_name: str
    """Pipeline name this job operates on."""
    deadline: str
    """Human-readable delivery deadline, e.g. `"8am on Mondays"`."""


class TAgentDefinition(TypedDict):
    """Agent declaration carried in the job manifest."""

    engine_version: int
    agent_file: NotRequired[str]
    """Source of the definition: an `AGENT.md` path or `<module>.py:<name>`; absent when inline."""
    name: str
    description: NotRequired[str]
    tools: NotRequired[List[str]]
    """MCP feature groups requested from the dlthub MCP server."""
    skills: NotRequired[List[str]]
    rules: NotRequired[List[str]]
    instructions: NotRequired[str]
    """User prompt from the decorator; configuration may replace it at run time."""
    model: NotRequired[str]


class TJobDefinition(TypedDict):
    """A single job in the deployment manifest."""

    engine_version: int
    job_ref: TJobRef
    """Unique job identity: `"jobs.<section>.<name>"` or `"jobs.<name>"` for module-level jobs."""
    description: NotRequired[str]
    entry_point: TEntryPoint
    expose: NotRequired[TExposeSpec]
    """UI presentation and scheduling metadata."""
    triggers: List[TTrigger]
    """When to run: 0, 1, or many trigger strings."""
    execute: TExecuteSpec
    config_keys: NotRequired[List[str]]
    """Config keys discovered from function signature (`dlt.config.value` defaults)."""
    inputs: NotRequired[Dict[str, Any]]
    """JSON Schema of the job's `config_keys`."""
    output: NotRequired[Dict[str, Any]]
    """JSON Schema of the job's result. Present when the job returns a `TJobResult`."""
    deliver: NotRequired[TDeliverSpec]
    interval: NotRequired[TIntervalSpec]
    """Overall time range for interval-based scheduling."""
    freshness: NotRequired[List[TFreshnessConstraint]]
    """Upstream freshness constraints for interval eligibility."""
    freshness_options: NotRequired[Dict[str, TFreshnessOptions]]
    """Tolerance of `freshness` constraints keyed by upstream `job_ref`. Holds only values that
    differ from the defaults."""
    incremental_mode: NotRequired[TIncrementalSource]
    """How incrementals obtain their range during a run. Unset falls back to `jobs` configuration."""
    require: NotRequired[TRequireSpec]
    """Runtime resource requirements."""
    access: NotRequired[TWorkspaceAccess]
    """What the job needs to run. Manifest generation sets it on a job that declares none."""
    default_trigger: NotRequired[TTrigger]
    """Primary trigger, computed during manifest generation. Prefers schedule/every triggers."""
    refresh_propagation: NotRequired[TRefreshPolicy]
    """How a refresh signal cascades through the job graph. Defaults to `auto`."""
    auto_refresh_pipeline_mode: NotRequired[TRefreshMode]
    """Refresh mode applied to every pipeline in the job when a refresh run is requested."""
    agent: NotRequired[TAgentDefinition]


class THubEntity(TypedDict):
    """A workspace entity, addressed relative to its workspace."""

    type: Union[THubEntityType, TLegacyHubEntityType]  # noqa: A003
    id: str  # noqa: A003
    """`{type}/{unique id}`: `job-runs/9ac2…`, `dataset/duckdb_prod/github_events`."""


class TJobResult(TypedDict):
    """Structured result of a job run, delivered to the dlthub beacon. The launcher builds it."""

    type: str  # noqa: A003
    """`job.{name}` or `job.background_agent.{name}`; name from `run.result(type=)` or the job."""
    engine_version: int
    result: NotRequired[Any]
    """JSON-serializable payload produced by the job."""
    object: NotRequired[List[THubEntity]]  # noqa: A003
    """Entities the run acted on: its entity-typed inputs, overwritten by same-named outputs."""
    job_ref: NotRequired[TJobRef]
    """Job that produced the result. The beacon dedups on it."""


class TDeploymentFileItem(TypedDict):
    """A file in the deployment package."""

    relative_path: str
    size_in_bytes: int
    sha3_256: str
    """Digest of file contents for regular files; digest of `linkname` for symlinks."""
    linkname: NotRequired[str]
    """Symlink target string; set for symlink entries only."""


class TFilesManifest(TypedDict):
    """Base manifest for file sync. Used by PackageBuilder."""

    engine_version: int
    files: List[TDeploymentFileItem]


def resolve_incremental_mode(d: Mapping[str, Any]) -> TIncrementalSource:
    """Incremental mode of a runtime entry point or job definition, `pipeline` when unset."""
    # `allow_external_schedulers` is written for launchers of older dlt versions only, never read
    mode: Optional[TIncrementalSource] = d.get("incremental_mode")
    return mode or "pipeline"


def resolve_refresh_propagation(d: Mapping[str, Any]) -> TRefreshPolicy:
    """Resolves refresh propagation policy from a job definition."""
    # never accepts an entry point: `TRuntimeEntryPoint.refresh` is a bool signal, not a policy
    return d.get("refresh_propagation") or "auto"


def resolve_freshness_options(options: Optional[Mapping[str, Any]]) -> TFreshnessOptions:
    """Freshness options with defaults filled in for unset values."""
    resolved = TFreshnessOptions(**DEFAULT_FRESHNESS_OPTIONS)
    resolved.update(options or {})  # type: ignore[typeddict-item]
    if "incremental" not in (options or {}):
        resolved["incremental"] = get_default_incremental(resolved)
    return resolved


def get_default_incremental(options: Mapping[str, Any]) -> bool:
    """Whether a job reads an upstream incrementally when `incremental` is not set: a job that
    tolerates stale data from the upstream reads it in full."""
    return bool(options.get("max_stale_intervals", 0) == 0)


def _bool_to_incremental_mode(allow_external: bool) -> TIncrementalSource:
    return "interval" if allow_external else "pipeline"


def _machine_to_instance(machine: str) -> Any:
    return {"size": machine}


class TRequireSpecDeprecated(TypedDict, total=False):
    """Deprecated `require` fields and their replacements."""

    machine: Annotated[
        str,
        Deprecated(
            maps_to="instance",
            convert=_machine_to_instance,
            message=(
                "`require.machine` is deprecated, use `require.instance` instead"
                " (e.g. `{'instance': {'size': 'medium'}}`)"
            ),
        ),
    ]


class TJobDefinitionDeprecated(TypedDict, total=False):
    """Deprecated job-definition fields and their replacements.

    Single source of the old to new field mapping, consumed by `apply_deprecations` at the
    job decorators and by `migrate_job_definition`. Nested specs (e.g. `require`) migrate
    recursively.
    """

    refresh: Annotated[TRefreshPolicy, Deprecated(maps_to="refresh_propagation")]
    allow_external_schedulers: Annotated[
        bool, Deprecated(maps_to="incremental_mode", convert=_bool_to_incremental_mode)
    ]
    require: TRequireSpecDeprecated


class TJobsDeploymentManifest(TypedDict):
    """Full deployment manifest with job definitions."""

    engine_version: int
    version: NotRequired[int]
    """Auto-incremented on content change."""
    version_hash: NotRequired[str]
    """SHA3-256 content hash, excluding version metadata."""
    previous_hashes: NotRequired[List[str]]
    """Last 10 version hashes for history."""
    created_at: str
    """ISO 8601 timestamp of manifest creation."""
    deployment_module: str
    """Name of the deployment module that the manifest was generated from."""
    description: NotRequired[str]
    """First line of the deployment module's `__doc__`."""
    tags: NotRequired[List[str]]
    """From `__tags__` of the deployment module."""
    environment: NotRequired[str]
    """The environment that the manifest was generated for: every job has one of its profiles in
    `require.profile`. Absent for a local run."""
    jobs: List[TJobDefinition]


class TWorkspaceRequirementsManifest(TypedDict):
    """Workspace Python dependencies exported per dependency group."""

    engine_version: int
    python_version: str
    """Client-side `major.minor` Python version captured at export time."""
    dlt_version: TInstallSpec
    """Installed dlt (version + source) captured at export time. Engine-1 manifests
    predate this field; `migrate_requirements` backfills them with dlt 1.28.0."""
    default_groups: List[str]
    """Groups installed on top of any job-declared `dependency_groups`."""
    groups: Dict[str, List[str]]
    """Group name to sorted PEP 508 specs. Always contains `"main"`."""
    launcher_requirements: Dict[str, List[str]]
    """Launcher module path to mandatory specs installed for jobs of that launcher."""
