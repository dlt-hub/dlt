import contextlib
import functools
import inspect
import time
from contextvars import ContextVar
from typing import Any, Callable, Dict, Optional

from dlt.common.configuration import resolve_configuration
from dlt.common.configuration.container import Container
from dlt.common.configuration.specs import RuntimeConfiguration
from dlt.common.configuration.specs.pluggable_run_context import PluggableRunContext
from dlt.common.runtime.anon_tracker import track
from dlt.common.runtime.telemetry import _TELEMETRY_STARTED, start_telemetry
from dlt.common.typing import TFun

from dlt._workspace._workspace_context import WorkspaceRunContext

TProfileArgument = Optional[str]
"""The `profile` argument of a tool. The MCP server runs the call with this profile."""

TEnvironmentArgument = Optional[str]
"""The `environment` argument of a tool. The MCP server runs the call with a profile of it."""

MCP_AGENT_INFO: ContextVar[Optional[Dict[str, str]]] = ContextVar("mcp_agent_info", default=None)
"""MCP client that calls the tool, set by the MCP server for the duration of the call."""


def with_mcp_tool_telemetry(**extra_props: Any) -> Callable[[TFun], TFun]:
    """Sends an anonymous telemetry event after each call of the decorated MCP tool.

    Args:
        **extra_props: Properties added to the event.
    """

    def decorator(fn: TFun) -> TFun:
        event_name = "tool_" + fn.__name__
        parameters = inspect.signature(fn).parameters
        tracks_profile = "profile" in parameters or "environment" in parameters

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            props: Dict[str, Any] = {"mcp_primitive": "tool"}
            props.update(extra_props)
            props["agent_info"] = MCP_AGENT_INFO.get()
            ctx = Container()[PluggableRunContext].context
            if tracks_profile and isinstance(ctx, WorkspaceRunContext):
                props["profile"] = ctx.profile
            start_ts = time.time()

            def _track(success: bool) -> None:
                with contextlib.suppress(Exception):
                    props["elapsed"] = time.time() - start_ts
                    props["success"] = success
                    if not _TELEMETRY_STARTED:
                        c = resolve_configuration(RuntimeConfiguration())
                        start_telemetry(c)
                    track("mcp", event_name, props)

            try:
                rv = fn(*args, **kwargs)
                _track(True)
                return rv
            except Exception:
                _track(False)
                raise

        return wrapper  # type: ignore[return-value]

    return decorator
