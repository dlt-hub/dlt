import os
import sys
import warnings
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    List,
    NamedTuple,
    Optional,
    Protocol,
    Sequence,
    Set,
    Type,
)

from dlt.common.configuration import plugins as _plugins
from dlt.common.configuration.specs.pluggable_run_context import RunContextBase
from dlt.common.runtime.run_context import DOT_DLT, RunContext, global_dir

if TYPE_CHECKING:
    from dlt._workspace.deployment.typing import TJobsDeploymentManifest
    from dlt._workspace.typing import TEnvironmentDefinition


class SupportsMcpFeatures(Protocol):
    """Protocol for contributing MCP tools, prompts, and providers via plug_mcp hook"""

    name: str
    """unique name identifying this feature set"""
    tools: Sequence[Any]
    """tool functions or Tool objects to register"""
    prompts: Sequence[Any]
    """prompt functions or Prompt objects to register"""
    providers: Sequence[Any]
    """provider instances (e.g. SkillProvider) to register"""


@_plugins.hookspec()
def plug_mcp(features: Set[str]) -> Optional[SupportsMcpFeatures]:
    """Spec for plugin hook that contributes MCP tools, prompts, and providers.

    MCP server will broadcast `features` to all registered plugins that may
    decide to return a MCP feature (combination of tools, skills and prompts)
    or not. The server collects all non-None results and registers everything on the
    FastMCP instance.

    Args:
        features: set of feature keywords the server requests
    """


@_plugins.hookspec()
def plug_deployment_manifest_processor(
    manifest: "TJobsDeploymentManifest", environment: Optional["TEnvironmentDefinition"]
) -> Optional[List[str]]:
    """Spec for plugin hook that processes a deployment manifest that dlt generates.

    dlt calls it when the manifest is complete and before dlt validates it, on every path that
    generates a manifest. A plugin changes `manifest` in place. To reject the manifest, a plugin
    raises a `DeploymentValidationError`. An isolated generation raises it again in the caller when
    the caller has imported its class.

    Args:
        manifest (TJobsDeploymentManifest): The generated manifest.
        environment (Optional[TEnvironmentDefinition]): The environment of the deployment, `None`
            for a local run.

    Returns:
        Optional[List[str]]: Warnings to report with the manifest, or `None`.
    """


class McpFeatures(NamedTuple):
    name: str
    tools: Sequence[Any] = ()
    prompts: Sequence[Any] = ()
    providers: Sequence[Any] = ()


def is_workspace_dir(run_dir: str) -> bool:
    """Checks if `run_dir` contains dlt workspace, this is true if a config file is found"""
    return os.path.isfile(os.path.join(run_dir, DOT_DLT, ".workspace"))


@_plugins.hookimpl(specname="plug_run_context", trylast=False)
def plug_workspace_context_impl(
    run_dir: Optional[str], runtime_kwargs: Optional[Dict[str, Any]]
) -> Optional[RunContextBase]:
    # TODO: if recursive search was requested
    # if runtime_kwargs.get("_look_recursive")
    run_dir = os.path.abspath(run_dir or ".")
    if is_workspace_dir(run_dir):
        # import workspace only when context detected
        from dlt._workspace.settings_files import read_profile_pin
        from dlt._workspace.run_context import default_name
        from dlt._workspace._workspace_context import WorkspaceRunContext
        from dlt._workspace._known_env import WORKSPACE__PROFILE

        profile: str = None
        if runtime_kwargs:
            profile = runtime_kwargs.get("profile")
        # without a profile the context assumes the default local profile the workspace declares
        profile = (
            profile or os.environ.get(WORKSPACE__PROFILE) or read_profile_pin(RunContext(run_dir))
        )
        context = WorkspaceRunContext(default_name(run_dir), run_dir, profile)
        # an undeclared profile is refused here, so a failed switch keeps the previous context
        context.workspace_definition
        return context
    elif runtime_kwargs and runtime_kwargs.get("_required") == "WorkspaceRunContext":
        from dlt._workspace.exceptions import WorkspaceRunContextNotAvailable

        raise WorkspaceRunContextNotAvailable(run_dir)

    settings_dir = os.path.join(run_dir, DOT_DLT)
    if os.path.isdir(settings_dir) and os.path.normcase(
        os.path.abspath(settings_dir)
    ) != os.path.normcase(os.path.abspath(global_dir())):
        from dlt._workspace.settings_files import unloaded_profile_settings_warning

        warning = unloaded_profile_settings_warning(settings_dir)
        if warning:
            warnings.warn(warning, UserWarning, stacklevel=_external_stacklevel())

    return None


def _external_stacklevel() -> int:
    """Return stacklevel pointing past this module, pluggy, and pluggable_run_context."""
    frame = sys._getframe(1)
    level = 1
    while frame is not None:
        module_name = frame.f_globals.get("__name__", "")
        if (
            module_name == __name__
            or module_name == "pluggy"
            or module_name.startswith("pluggy.")
            or module_name == "dlt.common.configuration.specs.pluggable_run_context"
        ):
            frame = frame.f_back
            level += 1
            continue
        break
    return level


@_plugins.hookimpl(specname="plug_mcp")
def plug_mcp_pipeline(features: Set[str]) -> Optional[McpFeatures]:
    """Contribute pipeline-scoped tools: table inspection, SQL queries.

    Activated by the "pipeline" feature. Used by both WorkspaceMCP (features=
    {"workspace", "pipeline"}) and PipelineMCP (features={"pipeline"}).
    """
    if "pipeline" not in features:
        return None

    from dlt._workspace.mcp.tools import data_tools

    _workspace_only = {data_tools.list_pipelines, data_tools.list_profiles}
    tools_list = [t for t in data_tools.__tools__ if t not in _workspace_only]

    return McpFeatures(
        name="pipeline",
        tools=tools_list,
    )


@_plugins.hookimpl(specname="plug_mcp")
def plug_mcp_workspace(features: Set[str]) -> Optional[McpFeatures]:
    """Contribute workspace-level tools: pipeline discovery.

    Activated by the "workspace" feature. Used by WorkspaceMCP only (features=
    {"workspace", "pipeline"}) so users can list available pipelines.
    """
    if "workspace" not in features:
        return None

    from dlt._workspace.mcp.tools import data_tools

    return McpFeatures(
        name="workspace",
        tools=[data_tools.list_pipelines, data_tools.list_profiles, data_tools.get_workspace_info],
    )


@_plugins.hookimpl(specname="plug_mcp")
def plug_mcp_toolkit(features: Set[str]) -> Optional[McpFeatures]:
    """Contribute toolkit discovery tools: list and inspect available toolkits.

    Activated by the "toolkit" feature.
    """
    if "toolkit" not in features:
        return None

    from dlt._workspace.mcp.tools import toolkit_tools

    return McpFeatures(name="toolkit", tools=list(toolkit_tools.__tools__))


@_plugins.hookimpl(specname="plug_mcp")
def plug_mcp_secrets(features: Set[str]) -> Optional[McpFeatures]:
    """Contribute secrets management tools: list, view-redacted, update.

    Activated by the "secrets" feature.
    """
    if "secrets" not in features:
        return None

    from dlt._workspace.mcp.tools import secrets_tools

    return McpFeatures(name="secrets", tools=list(secrets_tools.__tools__))


@_plugins.hookimpl(specname="plug_mcp")
def plug_mcp_context(features: Set[str]) -> Optional[McpFeatures]:
    """Contribute AI context tools: search dlthub sources.

    Activated by the "context" feature.
    """
    if "context" not in features:
        return None

    from dlt._workspace.mcp.tools import context_tools

    return McpFeatures(name="context", tools=list(context_tools.__tools__))


@_plugins.hookimpl(specname="plug_agent_loop")
def plug_agent_loop_pydantic_ai(loop_type: str) -> Optional[Type[_plugins.SupportsAgentLoop]]:
    """Contribute the Pydantic AI agent loop."""
    # the plugin module loads with the run context, so the deployment package stays out of it
    from dlt._workspace.deployment.launchers import LOOP_PYDANTIC_AI

    if loop_type != LOOP_PYDANTIC_AI:
        return None
    from dlt._workspace.deployment.agent.loops.pydantic_ai import PydanticAILoop

    return PydanticAILoop


@_plugins.hookimpl(specname="plug_agent_loop")
def plug_agent_loop_claude_sdk(loop_type: str) -> Optional[Type[_plugins.SupportsAgentLoop]]:
    """Contribute the Claude Agent SDK loop."""
    from dlt._workspace.deployment.launchers import LOOP_CLAUDE_AGENT_SDK

    if loop_type != LOOP_CLAUDE_AGENT_SDK:
        return None
    from dlt._workspace.deployment.agent.loops.claude_sdk import ClaudeAgentSdkLoop

    return ClaudeAgentSdkLoop


__all__ = [
    # hookspecs: dlt adds them when it loads `dlt.__plugins__`
    "plug_mcp",
    "plug_deployment_manifest_processor",
    "plug_workspace_context_impl",
    "plug_mcp_pipeline",
    "plug_mcp_workspace",
    "plug_mcp_toolkit",
    "plug_mcp_secrets",
    "plug_mcp_context",
    "plug_agent_loop_pydantic_ai",
    "plug_agent_loop_claude_sdk",
]
