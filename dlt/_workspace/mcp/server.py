import contextlib
import functools
import inspect
import threading
from typing import Any, Callable, ContextManager, Dict, List, Optional, Set, Tuple

from dlt.common.exceptions import MissingDependencyException

try:
    from fastmcp import FastMCP
    from fastmcp.exceptions import ToolError
    from fastmcp.prompts import Prompt
    from fastmcp.tools import Tool
except ModuleNotFoundError:
    raise MissingDependencyException("dlthub mcp support", ["fastmcp"])

from dlt.common import logger
from dlt.common.configuration.container import Container
from dlt.common.configuration.plugins import manager
from dlt.common.configuration.specs.pluggable_run_context import PluggableRunContext
from dlt.common.typing import TFun
from dlt.common.utils import digest128

from dlt._workspace._workspace_context import WorkspaceRunContext
from dlt._workspace.access import FULL_ACCESS, missing_access, required_access
from dlt._workspace.cli.utils import DEFAULT_MCP_FEATURES as _DEFAULT_MCP_FEATURES
from dlt._workspace.environment import (
    ENVIRONMENT_ARGUMENT_HELP,
    ENVIRONMENT_PROFILE_ARGUMENT_HELP,
    use_profile_options,
)
from dlt._workspace.exceptions import ProfileException
from dlt._workspace.mcp.context import MCP_AGENT_INFO
from dlt._workspace.profile import PROFILE_ARGUMENT_HELP
from dlt._workspace.typing import TProfileOptionsTakes, TWorkspaceAccess

# serialize context reloads and tool bodies: the run context is global
_context_reload_lock = threading.Lock()


# large sentinel set used to discover all registered feature names
_ALL_FEATURE_NAMES = frozenset(
    {
        "workspace",
        "pipeline",
        "toolkit",
        "secrets",
        "context",
        # add future feature names here so they are discoverable
    }
)


def discover_features() -> Tuple[Set[str], Set[str]]:
    """Probe plugin hooks and return (all_available, extra_only) feature names.

    `all_available` is every feature that at least one hook responds to.
    `extra_only` is `all_available - WorkspaceMCP.DEFAULT_FEATURES`.
    """
    available: Set[str] = set()
    for name in _ALL_FEATURE_NAMES:
        results = manager().hook.plug_mcp(features={name})
        if any(r is not None for r in results):
            available.add(name)
    extra = available - WorkspaceMCP.DEFAULT_FEATURES
    return available, extra


def with_tool_run_context(fn: TFun) -> TFun:
    """Runs each call of the MCP tool `fn` on a reloaded run context, with the profile that its
    `profile` and `environment` arguments select."""
    signature = inspect.signature(fn)
    takes = _get_profile_options_takes(signature)

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        arguments: Dict[str, Any] = {}
        if takes != "none":
            arguments = signature.bind_partial(*args, **kwargs).arguments
        with _context_reload_lock, contextlib.ExitStack() as stack:
            stack.callback(MCP_AGENT_INFO.reset, MCP_AGENT_INFO.set(_get_agent_info()))
            ctx_plug = Container()[PluggableRunContext]
            ctx_plug.reload(ctx_plug.context.run_dir)
            try:
                stack.enter_context(
                    _use_call_profile(
                        ctx_plug, takes, arguments.get("environment"), arguments.get("profile")
                    )
                )
            except ProfileException as ex:
                raise ToolError(str(ex)) from ex
            return fn(*args, **kwargs)

    return wrapper  # type: ignore[return-value]


def _get_agent_info() -> Optional[Dict[str, str]]:
    """Returns the client of the current MCP session, with its session id hashed."""
    try:
        from fastmcp.server.context import _current_context

        ctx = _current_context.get(None)
        if ctx is None:
            return None
        client_params = ctx.session.client_params
        if client_params is None:
            return None
        info: Dict[str, str] = {
            "name": client_params.clientInfo.name,
            "version": client_params.clientInfo.version,
        }
        session_id = ctx.session_id
        if session_id:
            info["session_hash"] = digest128(session_id)
        return info
    except Exception:
        return None


def _get_profile_options_takes(signature: inspect.Signature) -> TProfileOptionsTakes:
    """What a tool takes to select its profile: its `profile` and `environment` arguments."""
    takes_profile = "profile" in signature.parameters
    if "environment" in signature.parameters:
        return "both" if takes_profile else "environment"
    return "profile" if takes_profile else "none"


def _use_call_profile(
    ctx_plug: PluggableRunContext,
    takes: TProfileOptionsTakes,
    environment: Optional[str],
    profile: Optional[str],
) -> ContextManager[Any]:
    """Selects the profile of a call, see `use_profile_options`."""
    if takes == "none" or (takes == "profile" and profile is None):
        return contextlib.nullcontext()
    _check_workspace_context(ctx_plug, "profile" if takes == "profile" else "environment")
    return use_profile_options(takes, environment, profile)


def _check_workspace_context(ctx_plug: PluggableRunContext, argument: str) -> None:
    if not isinstance(ctx_plug.context, WorkspaceRunContext):
        raise ToolError(
            f"The `{argument}` argument needs a dltHub workspace and this MCP server runs outside"
            " of one. Run `dlthub init` in the project folder to create a workspace."
        )


def _hide_params(fn: Callable[..., Any], **bound: Any) -> Callable[..., Any]:
    """Hides the `bound` parameters from the MCP schema of `fn` and passes their values."""

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        return fn(*args, **bound, **kwargs)

    sig = inspect.signature(fn)
    params = [p for name, p in sig.parameters.items() if name not in bound]
    wrapper.__signature__ = sig.replace(parameters=params)  # type: ignore[attr-defined]
    wrapper.__annotations__ = {k: v for k, v in fn.__annotations__.items() if k not in bound}
    return wrapper


def _set_default_argument_help(tool: Tool) -> None:
    """Describes the `profile` and `environment` arguments of `tool` that its docstring does not
    describe."""
    properties: Dict[str, Dict[str, Any]] = tool.parameters.get("properties", {})
    profile_help = (
        ENVIRONMENT_PROFILE_ARGUMENT_HELP if "environment" in properties else PROFILE_ARGUMENT_HELP
    )
    for name, help_text in (("profile", profile_help), ("environment", ENVIRONMENT_ARGUMENT_HELP)):
        if name in properties and "description" not in properties[name]:
            properties[name]["description"] = help_text


class DltMCP(FastMCP):
    def __init__(
        self,
        name: str,
        features: Set[str],
        port: int = 8000,
        path: str = "/mcp",
        access: TWorkspaceAccess = FULL_ACCESS,
    ) -> None:
        super().__init__(name=name)
        self._port = port
        self._path = path
        self._features = features
        self._access = access
        self._register_features()

    def run(self, transport: str = "streamable-http", **kwargs: Any) -> None:
        run_kwargs: Dict[str, Any] = dict(kwargs)
        if transport != "stdio":
            run_kwargs.setdefault("port", self._port)
            run_kwargs.setdefault("path", self._path)
        super().run(transport=transport, **run_kwargs)

    def _register_features(self) -> None:
        # each plugin hook returns McpFeatures (tools, prompts, providers) or None
        features_list = manager().hook.plug_mcp(features=self._features)
        for mcp_features in features_list:
            if mcp_features is None:
                continue
            self._register_tools(mcp_features.tools)
            # prompts can be raw functions or pre-built Prompt objects
            for prompt_fn in mcp_features.prompts:
                if isinstance(prompt_fn, Prompt):
                    self.add_prompt(prompt_fn)
                else:
                    self.add_prompt(Prompt.from_function(prompt_fn))
            for provider in mcp_features.providers:
                self.add_provider(provider)
        logger.debug("dlt MCP features registered for %s.", self._features)

    def _serves(self, tool: Any) -> bool:
        """True when the caller's access covers what the tool requires."""
        shortfall = missing_access(required_access(tool), self._access)
        if shortfall:
            logger.debug("Tool %s needs %s.", getattr(tool, "__name__", tool), shortfall)
        return not shortfall

    def _register_tools(self, tools: List[Any]) -> None:
        for tool in tools:
            if self._serves(tool):
                self._add_tool(tool)

    def _add_tool(self, tool: Any, **bound: Any) -> None:
        """Adds the function `tool` without its `bound` parameters. Each call runs with the
        profile that its `profile` and `environment` arguments select (`with_tool_run_context`).
        The docstring of the tool can describe these arguments, else the default help does.
        Outside of a workspace there is no profile or environment to select, so the server hides
        these parameters too. A `Tool` object is added as it is."""
        if isinstance(tool, Tool):
            self.add_tool(tool)
            return
        ctx = Container()[PluggableRunContext].context
        if not isinstance(ctx, WorkspaceRunContext):
            for name in ("profile", "environment"):
                if name in inspect.signature(tool).parameters:
                    bound[name] = None
        wrapped = with_tool_run_context(tool)
        _set_default_argument_help(
            self.add_tool(_hide_params(wrapped, **bound) if bound else wrapped)
        )


class WorkspaceMCP(DltMCP):
    """MCP working in Workspace context"""

    DEFAULT_FEATURES: Set[str] = set(_DEFAULT_MCP_FEATURES)

    def __init__(
        self,
        name: str = "dlt",
        port: int = 8000,
        path: str = "/mcp",
        features: Optional[Set[str]] = None,
        extra_features: Optional[Set[str]] = None,
        access: TWorkspaceAccess = FULL_ACCESS,
    ) -> None:
        if features is not None:
            resolved = features
        else:
            resolved = self.DEFAULT_FEATURES | (extra_features or set())
        super().__init__(name=name, features=resolved, port=port, path=path, access=access)


class PipelineMCP(DltMCP):
    """MCP working in a context of particular pipeline"""

    def __init__(self, pipeline_name: str, port: int = 8000, path: str = "/mcp") -> None:
        self.pipeline_name = pipeline_name
        super().__init__(
            name=f"dlt pipeline: {pipeline_name}",
            features={"pipeline"},
            port=port,
            path=path,
        )

    def _register_tools(self, tools: List[Any]) -> None:
        for tool_fn in tools:
            if self._serves(tool_fn):
                self._add_tool(tool_fn, pipeline_name=self.pipeline_name)
