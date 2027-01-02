"""Run-orchestration types — shared between local and remote `run` / `serve`."""

from datetime import datetime
from typing import Any, Dict, List, Literal, Tuple

from dlt.common.typing import NotRequired, TypedDict


TRunLocation = Literal["local", "remote"]


class TRunJobInfo(TypedDict):
    """Resolved `workspace run` request — all data needed to launch the job."""

    job_ref: str
    display_label: str
    trigger: str
    trigger_humanized: str
    launcher: str
    run_id: str
    entry_point: Dict[str, Any]
    manifest_warnings: List[str]
    refresh_warning: NotRequired[str]
    profile_warning: NotRequired[str]


class TRunBannerInfo(TypedDict):
    """Data shown in the unified `Starting <job> [local|remote] ...` banner."""

    display_label: str
    job_ref: str
    trigger: str
    trigger_humanized: str
    profile: str
    location: TRunLocation
    run_id: NotRequired[str]
    workspace_name: NotRequired[str]
    port: NotRequired[int]
    interval: NotRequired[Tuple[datetime, datetime]]
    """Interval of the run, in the time zone of the job. Absent for a point in time."""
    refresh: NotRequired[bool]
    first_run: NotRequired[bool]
    attempt: NotRequired[int]
