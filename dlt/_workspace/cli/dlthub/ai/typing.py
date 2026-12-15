from typing import Any, Dict, List, Literal, Optional

from dlt.common.typing import NotRequired, TypedDict

from dlt._workspace.typing import TVerifiedSourceInfo


TAIAgentName = Literal["claude", "cursor", "codex", "cortex"]
"""Names of the AI coding agents a toolkit can be installed for."""


class TAgentVisibility(TypedDict, total=False):
    """AI coding agents that see a toolkit or a component: only `include`, or all but `exclude`."""

    include: List[str]
    exclude: List[str]


TAiStatusWarning = Literal[
    "not_initialized",
    "no_init_toolkit",
    "no_toolkits",
    "mcp_unavailable",
    "remote_profile_active",
]


class TAiStatusInfo(TypedDict):
    """AI setup status: version, agent, active profile, toolkits, and readiness warnings."""

    dlt_version: str
    agent_name: Optional[str]
    initialized: bool
    has_init_toolkit: bool
    toolkits: Dict[str, "TToolkitIndexEntry"]
    verified_sources: List[TVerifiedSourceInfo]
    warnings: List[TAiStatusWarning]
    mcp_error: NotRequired[str]
    profile: NotRequired[str]
    """The active profile. Present in a workspace."""
    profile_environment: NotRequired[str]
    """The environment of the active profile. Present when the profile is a remote one."""


class TWorkbenchComponentInfo(TypedDict):
    """A skill, command, rule, or agent inside a dltHub AI Harness toolkit."""

    name: str
    description: str


class TSkillInfo(TWorkbenchComponentInfo):
    """A skill read from its `SKILL.md`."""

    path: str
    """Absolute path of the `SKILL.md`."""
    body: str
    """`SKILL.md` without its frontmatter."""


class TWorkbenchMcpServerInfo(TypedDict):
    """MCP server definition inside a dltHub AI Harness toolkit."""

    command: str
    args: List[str]


class TToolkitInfo(TypedDict):
    """Core toolkit info from plugin.json + toolkit.json."""

    name: str
    version: str
    description: str
    tags: List[str]
    dependencies: NotRequired[List[str]]
    workflow_entry_skill: NotRequired[str]
    agent_visibility: NotRequired[TAgentVisibility]
    """AI coding agents that see the toolkit, from `agents` in `toolkit.json`."""
    component_visibility: NotRequired[Dict[str, TAgentVisibility]]
    """AI coding agents that see single components, keyed by folder and name (`skills/setup`)."""
    mcp_features: NotRequired[Dict[str, List[str]]]
    """Feature groups the toolkit adds to (`name`, `+name`) or removes from (`-name`) MCP servers
    of other toolkits, keyed by server name, from `mcp_features` in `toolkit.json`."""


class TWorkbenchToolkitInfo(TToolkitInfo):
    """Extends meta with structural data from directory scan."""

    skills: List[TWorkbenchComponentInfo]
    commands: List[TWorkbenchComponentInfo]
    rules: List[TWorkbenchComponentInfo]
    agents: List[TWorkbenchComponentInfo]
    mcp_servers: NotRequired[Dict[str, TWorkbenchMcpServerInfo]]
    has_ignore: bool


class TToolkitIndexEntry(TToolkitInfo, total=False):
    """Installed toolkit record. Inherits required meta fields, adds optional tracking."""

    installed_at: str
    agent: str
    files: Dict[str, Any]
    mcp_servers: List[str]
    see_all: bool
    """Installed with `--see-all`: an update also installs the components hidden from the agent."""


class TToolkitsIndex(TypedDict):
    """The installed toolkits in `.dlt/.toolkits`, and the harness source given last."""

    engine_version: int
    toolkits: Dict[str, TToolkitIndexEntry]
    location: NotRequired[str]
    """Harness location given last to a command, when not the default."""
    branch: NotRequired[str]
    """Harness branch given last to a command, when not the default."""
