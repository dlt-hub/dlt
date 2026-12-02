"""Agent loop on Pydantic AI."""

import functools
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable, ClassVar, Dict, Iterable, List, Optional, Set, Tuple, cast

from dlt.common import logger
from dlt.common.exceptions import MissingDependencyException

from dlt._workspace.cli.dlthub.ai.typing import TSkillInfo
from dlt._workspace.deployment.agent.loops.tools import (
    LOCAL_TOOL_VERBS,
    LOCAL_TOOLS,
    MCP_SERVER_ID,
    LocalTools,
    mcp_server_command,
    workspace_note,
)
from dlt._workspace.deployment.agent.exceptions import (
    AgentRunFailed,
    LocalToolError,
    UnsupportedAgentModel,
)
from dlt._workspace.deployment.agent.loop import AgentLoop, distinct_tools_used
from dlt._workspace.deployment.agent.manifest import (
    granted,
    inline_components,
    inputs_schema,
    load_agent_skills,
)
from dlt._workspace.deployment.agent.typing import (
    TAgentLimits,
    TAgentSpec,
    TAgentToolUse,
    TAgentTurn,
)
from dlt._workspace.deployment.launchers import LOOP_PYDANTIC_AI
from dlt._workspace.deployment.reflection import model_schema
from dlt._workspace.typing import (
    TWorkspaceAccess,
    TWorkspaceDataVerb,
    TWorkspaceLocalVerb,
    TWorkspaceContextVerb,
)

try:
    from jsonschema import Draft202012Validator  # type: ignore[import-untyped]
    from fastmcp.client.transports import StdioTransport
    from pydantic_ai import Agent, ModelRetry, Tool, ToolFailed
    from pydantic_ai.capabilities import AbstractCapability, Capability
    from pydantic_ai.mcp import MCPToolset
    from pydantic_ai.models import infer_model
    from pydantic_ai.native_tools import WebFetchTool, WebSearchTool
    from pydantic_ai.providers import infer_provider, infer_provider_class
    from pydantic_ai.messages import (
        ModelResponse,
        PartEndEvent,
        RetryPromptPart,
        TextPart,
        ToolResultEvent,
        ThinkingPart,
        ToolCallPart,
    )
    from pydantic_ai.exceptions import AgentRunError, ToolRetryError, UsageLimitExceeded
    from pydantic_ai.usage import UsageLimits
except ModuleNotFoundError as ex:
    raise MissingDependencyException(
        "dlthub background agents on pydantic-ai",
        ["pydantic-ai-slim[anthropic,openai,google,mcp,spec]"],
    ) from ex


OUTPUT_TOOL_NAME = "final_result"
"""How pydantic-ai names the tool that carries the answer."""

LOAD_SKILL_TOOL_NAME = "load_capability"
"""How pydantic-ai names the tool that loads a deferred capability, which is how skills load."""

UNBOUNDED_RETRIES = 10_000
"""Retry budget given to pydantic-ai when the run has no turn limit."""

MCP_INIT_TIMEOUT = 60.0
"""Seconds the workspace MCP server gets to answer the first handshake. Generous on purpose:
the server imports dlt and fastmcp before it can answer, which is slow in a cold container."""

GATEWAY_PREFIX = "gateway/"

DEFAULT_URL_ARG = "base_url"
DEFAULT_KEY_ARG = "api_key"

PROVIDER_URL_ARG: Dict[str, Optional[str]] = {
    "azure": "azure_endpoint",
    "azure-responses": "azure_endpoint",
    "litellm": "api_base",
    "xai": "api_host",
    # these reach one endpoint of their own and take no url; `openrouter` has `app_url`,
    # which is the attribution header and not the endpoint
    "cerebras": None,
    "cohere": None,
    "crusoe": None,
    "deepseek": None,
    "fireworks": None,
    "github": None,
    "moonshotai": None,
    "nebius": None,
    "openrouter": None,
    "ovhcloud": None,
    "together": None,
    "vercel": None,
    "voyageai": None,
    "zai": None,
}
"""What each provider calls `api_url` in its constructor. `base_url` where it is not listed"""

PROVIDER_KEY_ARG: Dict[str, str] = {"snowflake": "token"}
"""What each provider calls `api_key` in its constructor. `api_key` where it is not listed."""

PROVIDER_VERSION_ARG: Dict[str, str] = {"azure": "api_version", "azure-responses": "api_version"}
"""Providers that version their API. Azure is the only one pydantic-ai gives the argument to."""

NATIVE_CAPABILITIES: Dict[str, Dict[str, Any]] = {
    "network": {"WebSearch": WebSearchTool, "WebFetch": WebFetchTool},
}
"""Local verbs the model provider serves with its own tools; `execute` always runs locally."""

NATIVE_CAPABILITY_SPECS: Dict[str, Dict[str, Any]] = {
    "WebSearch": {"WebSearch": {}},
    "WebFetch": {"WebFetch": {}},
}
"""How each native tool is written in an `AgentSpec` `capabilities` list."""


def _as_tool_function(fn: Callable[..., str], retries: int) -> Callable[..., str]:
    """Wraps a local tool so its errors reach pydantic-ai as a retry or a failed call."""
    # with no retry budget a tool error fails the call at once
    error_cls = ModelRetry if retries else ToolFailed

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> str:
        try:
            return fn(*args, **kwargs)
        except LocalToolError as ex:
            raise error_cls(str(ex)) from ex

    return wrapper


def _validation_reason(error: Any) -> str:
    """The failed fields of a rejected call, on one line."""
    if isinstance(error, ModelRetry):
        return str(error.message)
    return "; ".join(
        f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" if e.get("loc") else str(e["msg"])
        for e in error.errors()
    )


def is_retry_part(part: Any) -> bool:
    """Tells if a message part sends a failed call back to the model for a retry."""
    # newer pydantic-ai sends a retried tool call back as a tool return with a `retried` outcome
    return isinstance(part, RetryPromptPart) or getattr(part, "outcome", None) == "retried"


class ToolRetryBudget(AbstractCapability[Any]):
    """Allows `loop_run_args.retries` retries per tool, then fails its calls."""

    def __init__(self, retries: int) -> None:
        self.retries = retries

    async def on_tool_validate_error(
        self, ctx: Any, *, call: Any, tool_def: Any, args: Any, error: Any
    ) -> Any:
        # pydantic-ai counts retries per tool and resets the count when a call succeeds
        if ctx.retry < self.retries:
            raise error
        # pydantic-ai would end the run here; a failed result lets the model go on
        raise ToolFailed(self._failure_message(ctx, _validation_reason(error))) from error

    async def wrap_tool_execute(
        self, ctx: Any, *, call: Any, tool_def: Any, args: Any, handler: Any
    ) -> Any:
        try:
            return await handler(args)
        except (ModelRetry, ToolRetryError) as ex:
            # a tool's `ModelRetry` arrives already wrapped as the retry prompt it would become
            if ctx.retry < self.retries:
                raise
            raise ToolFailed(self._failure_message(ctx, str(ex))) from ex

    def _failure_message(self, ctx: Any, reason: str) -> str:
        retries = ""
        if ctx.retry:
            retries = f" after {ctx.retry} retr{'ies' if ctx.retry > 1 else 'y'}"
        return f"{ctx.tool_name} failed{retries}: {reason}"


def output_validator(schema: Dict[str, Any]) -> Callable[[Any], Any]:
    """Re-asks the model, within the output budget, for an answer the output schema rejects."""
    validator = Draft202012Validator(schema)

    def validate(answer: Any) -> Any:
        errors = sorted(validator.iter_errors(answer), key=lambda e: list(e.absolute_path))
        if errors:
            raise ModelRetry(
                "The answer does not match the output schema: "
                + "; ".join(f"{e.json_path}: {e.message}" for e in errors)
            )
        return answer

    return validate


def _answer_text(answer: Dict[str, Any]) -> str:
    """What the agent said when it answered: its summary, or the whole answer."""
    return str(answer.get("summary") or answer)


def _failure_reason(ex: Exception) -> str:
    """The framework's reason, plus where the limit lives when it names one."""
    reason = str(ex)
    if isinstance(ex, UsageLimitExceeded) and "request_limit" in reason:
        reason += " In dlt that limit is `max_turns`."
    elif "retries" in reason:
        reason += " In dlt that limit is `loop_run_args.retries` in the agent defaults."
    return reason


def make_local_tools(tools: LocalTools, verbs: Set[str], retries: int = 0) -> List[Any]:
    """Builds pydantic-ai `Tool`s for the local verbs the agent declared."""
    served = tools.by_name()
    return [
        Tool(_as_tool_function(served[name], retries), name=name)
        for verb, names in LOCAL_TOOLS.items()
        if verb in verbs
        for name in names
        if name in served
    ]


def make_skill_capabilities(skills: Iterable[TSkillInfo], workspace_root: str) -> List[Any]:
    """Builds one capability per skill. The model sees their names and descriptions and loads a
    skill's body with `load_capability`."""
    root = os.path.realpath(workspace_root)
    capabilities: List[Any] = []
    for skill in skills:
        folder = Path(os.path.relpath(os.path.realpath(os.path.dirname(skill["path"])), root))
        capabilities.append(
            Capability(
                id=skill["name"],
                description=skill["description"] or None,
                # a plain string: pydantic-ai templates only `TemplateStr`, so `{{ }}` stays
                instructions=(
                    f"The files of this skill are in `{folder.as_posix()}`.\n\n{skill['body']}"
                ),
                defer_loading=True,
            )
        )
    return capabilities


class PydanticAILoop(AgentLoop):
    """Pydantic AI has no shell, so it enforces access at the tool surface, not the process."""

    LOOP_TYPE: ClassVar[str] = LOOP_PYDANTIC_AI
    DEFAULT_MODEL: ClassVar[str] = "sonnet"
    DEFAULT_PROVIDER: ClassVar[str] = "anthropic"
    DEFAULT_MAX_TURNS: ClassVar[Optional[int]] = 50
    DEFAULT_MAX_TOKENS: ClassVar[Optional[int]] = None

    def __init__(self, settings: Any) -> None:
        super().__init__(settings)
        self._agent: Any = None
        self._tools: LocalTools = None
        self._local_tools: Set[str] = set()
        self._native_tools: Set[str] = set()
        self._skills: Dict[str, TSkillInfo] = {}
        self._turn: int = 0
        self._input_seen: int = 0
        self._output_seen: int = 0

    @property
    def native(self) -> Any:
        return self._agent

    @property
    def tool_retries(self) -> int:
        """`loop_run_args.retries`: retries allowed per failing tool call, 0 by default."""
        return int(self.settings["loop_run_args"].get("retries") or 0)

    def init(self, agent_spec: TAgentSpec) -> None:
        self.spec = agent_spec
        workspace_root = self.settings["workspace_root"]
        # skills load on demand as deferred capabilities; rules have no such thing and are inlined
        self._skills = load_agent_skills(agent_spec.get("skills") or [], workspace_root)
        self._native_skills = list(self._skills)
        self._tools = LocalTools(workspace_root)
        self._system_prompt = agent_spec["system_prompt"]
        self._prompt_appendix = [
            *inline_components(agent_spec.get("rules") or [], "rule", workspace_root),
            workspace_note(self._tools.root, self._tools.scratch),
        ]

    def _build_agent(self, system_prompt: str) -> Any:
        model = self._build_model()
        agent = Agent.from_spec(
            self._agent_spec_dict(model),
            model=model,
            tools=self._build_tools(),
            toolsets=self._build_toolsets(),
            capabilities=[
                ToolRetryBudget(self.tool_retries),
                *make_skill_capabilities(self._skills.values(), self.settings["workspace_root"]),
            ],
        )
        agent.output_validator(output_validator(self.spec["output"]))
        # the prompt is already rendered; spec `instructions` would template it and drop `{{ }}`
        agent.instructions(lambda ctx: system_prompt)
        return agent

    def _agent_spec_dict(self, model: Any) -> Dict[str, Any]:
        """The manifest as an `AgentSpec`. The system prompt is attached to the agent itself."""
        spec_dict: Dict[str, Any] = {
            "name": self.spec["name"],
            "deps_schema": model_schema(inputs_schema(self.spec)),
            "output_schema": model_schema(self.spec["output"]),
        }
        if description := self.spec.get("description"):
            spec_dict["description"] = description
        # loop_run_args is already AgentSpec vocabulary, so it merges without translation
        spec_dict.update(self.settings["loop_run_args"])
        # pydantic-ai ends the run when a tool runs out of retries, so tools get the turn limit
        # and `ToolRetryBudget` enforces the declared budget by failing the call instead
        spec_dict["retries"] = {
            "tools": self.settings["max_turns"] or UNBOUNDED_RETRIES,
            "output": self.tool_retries or 1,
        }
        verbs = granted(self.spec, "local")
        # a profile may name native tools the model class does not implement
        served = model.profile.get("supported_native_tools", frozenset())
        served &= type(model).supported_native_tools()
        native_names = [
            name
            for verb, tools in NATIVE_CAPABILITIES.items()
            if verb in verbs
            for name, tool in tools.items()
            if tool in served
        ]
        self._native_tools = set(native_names)
        native: List[Any] = [NATIVE_CAPABILITY_SPECS[name] for name in native_names]
        if native:
            capabilities: List[Any] = list(spec_dict.get("capabilities") or [])
            spec_dict["capabilities"] = capabilities + native
        return spec_dict

    def _build_tools(self) -> List[Any]:
        """Local tools the declaration permits."""
        tools = make_local_tools(self._tools, granted(self.spec, "local"), self.tool_retries)
        self._local_tools = {tool.name for tool in tools}
        return tools

    def _build_toolsets(self) -> List[Any]:
        """The workspace MCP server, limited to the tools the granted access covers."""
        tools = list(self.spec.get("tools") or [])
        if not tools:
            # an agent that asks for no feature group gets no server to ask
            return []
        server = mcp_server_command(tools, self.spec.get("access") or {})
        transport = StdioTransport(
            command=server["command"],
            args=server["args"],
            env=server["env"],
            cwd=self.settings["workspace_root"],
        )
        return [
            MCPToolset(
                transport,
                id=MCP_SERVER_ID,
                tool_error_behavior="retry" if self.tool_retries else "failed",
                init_timeout=MCP_INIT_TIMEOUT,
            )
        ]

    def local_tools(self) -> Dict[str, TWorkspaceLocalVerb]:
        """Local and native tools wired for this run, mapped to their local verb."""
        wired = self._local_tools | self._native_tools
        verbs = {
            **LOCAL_TOOL_VERBS,
            **{name: verb for verb, tools in NATIVE_CAPABILITIES.items() for name in tools},
        }
        return {name: cast(TWorkspaceLocalVerb, verbs[name]) for name in verbs if name in wired}

    def _build_model(self) -> Any:
        """The model this run names, on a provider carrying the configured key and url."""
        return infer_model(self.model_id(), provider_factory=self._build_provider)

    def _build_provider(self, name: str) -> Any:
        """The named provider, carrying the configured key and url. Its env vars fill the rest."""
        try:
            provider_cls = infer_provider_class(name)
        except ImportError as ex:
            raise MissingDependencyException(
                f"dlt background agents on {name} models", [f"pydantic-ai-slim[{name}]"], str(ex)
            ) from ex
        except ValueError as ex:
            raise UnsupportedAgentModel(self.LOOP_TYPE, self.model_id(), str(ex)) from ex

        args: Dict[str, Any] = {}
        if key := self.settings.get("api_key"):
            args[PROVIDER_KEY_ARG.get(name, DEFAULT_KEY_ARG)] = key
        if url := self.settings.get("api_url"):
            url_arg = PROVIDER_URL_ARG.get(name, DEFAULT_URL_ARG)
            if url_arg is None:
                raise UnsupportedAgentModel(
                    self.LOOP_TYPE,
                    self.model_id(),
                    f"provider {name!r} calls its own endpoint and takes no api_url. Drop"
                    " `agent.api_url`, or name a provider that takes one, such as `openai`",
                )
            args[url_arg] = url
        if version := self.settings.get("api_version"):
            version_arg = PROVIDER_VERSION_ARG.get(name)
            if version_arg is None:
                # an unused version is harmless, unlike a url that sends the run elsewhere
                logger.warning(f"Provider {name!r} takes no api_version; {version!r} is ignored.")
            else:
                args[version_arg] = version
        if not args:
            return infer_provider(name)
        if name.startswith(GATEWAY_PREFIX):
            # the gateway routes to an upstream provider, so it is built by name, not by class
            from pydantic_ai.providers.gateway import gateway_provider

            return gateway_provider(name[len(GATEWAY_PREFIX) :], **args)
        return provider_cls(**args)

    async def run(
        self,
        instructions: Optional[str] = None,
        inputs: Optional[Dict[str, Any]] = None,
        model: Optional[str] = None,
        limits: Optional[TAgentLimits] = None,
        run_args: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        inputs = self.run_inputs(inputs)
        self.resolve_run(model, limits, instructions)
        # the usage offsets belong to one run, like the counters `resolve_run` starts over
        self._input_seen = self._output_seen = 0
        if run_args:
            self.settings["loop_run_args"] = {**self.settings["loop_run_args"], **run_args}
        self._agent = self._build_agent(self.render_system_prompt(inputs))

        # tokens are counted by the loop, turn by turn, the same way on every framework
        usage_limits = UsageLimits(request_limit=self.settings["max_turns"])
        self.emit_run_start(self.user_turn)
        self._turn = 0
        async with self._agent:
            if self.spec.get("tools"):
                self.emit("mcp", text=f"{MCP_SERVER_ID} connected")
            try:
                result = await self._agent.run(
                    self.user_turn,
                    deps=inputs,
                    usage_limits=usage_limits,
                    event_stream_handler=self._emit_events,
                )
            # `max_turns` ends here too, as `UsageLimitExceeded`
            except AgentRunError as ex:
                raise AgentRunFailed(self.LOOP_TYPE, self.agent_ref, _failure_reason(ex)) from ex
        self._trace = self._build_trace(inputs, result)
        self.emit_run_finished(result.output.get("status"))
        return result.output  # type: ignore[no-any-return]

    async def _emit_events(self, ctx: Any, events: Any) -> None:
        """Emits what the model says, thinks and calls during one turn."""
        # the run context's usage is cumulative through the previous turn, so this is where
        # that turn's tokens are known; over the limit, the raise ends the run before this one
        usage = ctx.usage
        self.count_tokens(
            usage.input_tokens - self._input_seen, usage.output_tokens - self._output_seen
        )
        self._input_seen, self._output_seen = usage.input_tokens, usage.output_tokens
        # the handler also runs for the tool calls of a turn: only a new request starts a turn
        if usage.requests > self._turn:
            self._turn = usage.requests
            self.emit("turn", turn=self._turn)
        async for event in events:
            try:
                if isinstance(event, PartEndEvent):
                    part = event.part
                    if isinstance(part, ThinkingPart):
                        self.emit("thinks", text=part.content)
                    elif isinstance(part, TextPart):
                        self.emit("says", text=part.content)
                    elif isinstance(part, ToolCallPart):
                        if part.tool_name == OUTPUT_TOOL_NAME:
                            self.emit("says", text=_answer_text(part.args_as_dict()))
                        elif part.tool_name == LOAD_SKILL_TOOL_NAME:
                            args = part.args_as_dict()
                            self.emit("tool_call", tool=str(args.get("id")), detail=args)
                        else:
                            self.emit(
                                "tool_call",
                                tool=part.tool_name,
                                server=(
                                    None if part.tool_name in self._local_tools else MCP_SERVER_ID
                                ),
                                detail=part.args_as_dict(),
                            )
                elif isinstance(event, ToolResultEvent):
                    if event.part.tool_name == OUTPUT_TOOL_NAME:
                        continue
                    self.emit(
                        "tool_result",
                        tool=event.part.tool_name,
                        detail=event.part.content,
                        error=(
                            is_retry_part(event.part)
                            or getattr(event.part, "outcome", None) == "failed"
                        ),
                    )
            except Exception as ex:
                # a run must never fail because it could not be reported
                logger.debug(f"Could not report agent event {type(event).__name__}: {ex}")

    def _build_trace(self, inputs: Dict[str, Any], result: Any) -> Any:
        trace = self.base_trace(inputs)
        # `usage` was a method before pydantic-ai 2.36 and is a property from it on
        usage = result.usage
        if callable(usage):
            usage = usage()
        trace["turn_count"] = usage.requests
        trace["input_tokens"] = usage.input_tokens
        trace["output_tokens"] = usage.output_tokens
        trace["total_tokens"] = usage.total_tokens
        turns: List[TAgentTurn] = []
        for message in result.all_messages():
            if not isinstance(message, ModelResponse):
                continue
            turns.append(
                {
                    "tools": [
                        self._classify_tool_call(p.tool_name, p.args_as_dict())
                        for p in message.parts
                        if isinstance(p, ToolCallPart) and p.tool_name != OUTPUT_TOOL_NAME
                    ],
                    "input_tokens": message.usage.input_tokens,
                    "output_tokens": message.usage.output_tokens,
                }
            )
        trace["turns"] = turns
        trace["tools_used"], trace["skills_used"], trace["mcp_tools_used"] = distinct_tools_used(
            turns
        )
        return trace

    def _classify_tool_call(self, name: str, args: Dict[str, Any]) -> TAgentToolUse:
        """A skill load, a function tool of the loop, or else a tool of the workspace server."""
        if name == LOAD_SKILL_TOOL_NAME:
            return {"name": str(args.get("id")), "kind": "skill"}
        if name in self._local_tools:
            return {"name": name, "kind": "builtin"}
        return {"name": name, "kind": "mcp", "server": MCP_SERVER_ID}
