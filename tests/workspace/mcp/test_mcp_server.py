import asyncio
import os
import subprocess
import sys
from typing import Annotated, Any, Callable, List, Optional, Set
from unittest.mock import Mock, patch

import pytest
from pytest_mock import MockerFixture
from fastmcp.prompts import Prompt
from fastmcp.tools import Tool
from pydantic import Field

import dlt
from dlt.common.configuration import plugins
from dlt.common.configuration.container import Container
from dlt.common.configuration.providers.toml import SecretsTomlProvider
from dlt.common.configuration.plugins import manager as get_manager
from dlt.common.configuration.specs.pluggable_run_context import RunContextBase, PluggableRunContext
from dlt.common.runtime.anon_tracker import disable_anon_tracker
from dlt.common.typing import DictStrAny

from dlt._workspace.mcp.server import PipelineMCP, WorkspaceMCP, with_tool_run_context
from dlt._workspace.cli.utils import (
    DEFAULT_MCP_FEATURES,
    add_mcp_features,
    make_mcp_run_flags,
    mcp_stdio_args,
    resolve_features,
)
from dlt._workspace._plugins import (
    McpFeatures,
    plug_mcp_context,
    plug_mcp_pipeline,
    plug_mcp_secrets,
    plug_mcp_toolkit,
    plug_mcp_workspace,
)
from dlt._workspace.configuration import WorkspaceRuntimeConfiguration
from dlt._workspace.environment import (
    ENVIRONMENT_ARGUMENT_HELP,
    ENVIRONMENT_PROFILE_ARGUMENT_HELP,
)
from dlt._workspace.mcp.context import MCP_AGENT_INFO, TEnvironmentArgument, TProfileArgument
from dlt._workspace.mcp.tools import secrets_tools
from dlt._workspace.profile import PROFILE_ARGUMENT_HELP

from tests.common.runtime.utils import mock_github_env, mock_pod_env
from tests.utils import (
    disable_temporary_telemetry as disable_temporary_telemetry,
    start_test_telemetry,
)
from tests.workspace.utils import (
    declare_environment,
    isolated_workspace,
    pokemon_pipeline_context as pokemon_pipeline_context,
)


def test_pipeline_mcp_server(pokemon_pipeline_context: RunContextBase) -> None:
    pipeline_name = "rest_api_pokemon"

    mcp = PipelineMCP(pipeline_name)
    tools = asyncio.run(mcp.list_tools())

    tool_names_expected = [
        "list_tables",
        "get_table_schema",
        "get_table_create_sql",
        "preview_table",
        "execute_sql_query",
        "get_row_counts",
        "export_schema",
        "get_local_pipeline_state",
    ]

    tool_names_actual = [tool.name for tool in tools]
    assert tool_names_actual == tool_names_expected
    assert all(tool.description for tool in tools)

    # pipeline_name should NOT be exposed as a parameter
    for tool in tools:
        param_names = list(tool.parameters.get("properties", {}).keys())
        assert (
            "pipeline_name" not in param_names
        ), f"Tool {tool.name} should not expose pipeline_name parameter"


def test_workspace_mcp_server(pokemon_pipeline_context: RunContextBase) -> None:
    mcp = WorkspaceMCP(pokemon_pipeline_context.name)
    tools = asyncio.run(mcp.list_tools())

    tool_names_actual = [tool.name for tool in tools]
    # workspace tools: list_pipelines, list_profiles, get_workspace_info
    assert "list_pipelines" in tool_names_actual
    assert "list_profiles" in tool_names_actual
    assert "get_workspace_info" in tool_names_actual
    # toolkit tools: list_toolkits, toolkit_info
    assert "list_toolkits" in tool_names_actual
    assert "toolkit_info" in tool_names_actual
    # secrets tools
    assert "secrets_list" in tool_names_actual
    assert "secrets_view_redacted" in tool_names_actual
    assert "secrets_update_fragment" in tool_names_actual
    # context tools
    assert "search_dlthub_sources" in tool_names_actual
    # pipeline tools
    for pipeline_tool in [
        "list_tables",
        "get_table_schema",
        "get_table_create_sql",
        "preview_table",
        "execute_sql_query",
        "get_row_counts",
        "export_schema",
        "get_local_pipeline_state",
    ]:
        assert pipeline_tool in tool_names_actual
    assert all(tool.description for tool in tools)

    # tools that should NOT expose pipeline_name
    no_pipeline_name = {
        "list_pipelines",
        "list_profiles",
        "get_workspace_info",
        "list_toolkits",
        "toolkit_info",
        "secrets_list",
        "secrets_view_redacted",
        "secrets_update_fragment",
        "search_dlthub_sources",
    }
    # pipeline-scoped tools should expose pipeline_name
    for tool in tools:
        param_names = list(tool.parameters.get("properties", {}).keys())
        if tool.name in no_pipeline_name:
            assert (
                "pipeline_name" not in param_names
            ), f"Tool {tool.name} should not expose pipeline_name"
        else:
            assert (
                "pipeline_name" in param_names
            ), f"Tool {tool.name} should expose pipeline_name parameter"
    # in a workspace the profile tools take a profile with the default help, the tools that
    # manage profiles take none
    by_name = {tool.name: tool for tool in tools}
    profile_param = by_name["get_workspace_info"].parameters["properties"]["profile"]
    assert profile_param["description"] == PROFILE_ARGUMENT_HELP
    assert "profile" not in by_name["list_profiles"].parameters.get("properties", {})


def test_workspace_mcp_server_outside_workspace() -> None:
    """Outside a workspace there is no profile to run with, so the server hides the argument."""
    with isolated_workspace("legacy", required=None):
        mcp = WorkspaceMCP("dlt")
        by_name = {tool.name: tool for tool in asyncio.run(mcp.list_tools())}
        assert "profile" not in by_name["get_workspace_info"].parameters.get("properties", {})
        assert "profile" not in by_name["list_pipelines"].parameters.get("properties", {})


@pytest.mark.parametrize(
    "hook_fn,feature",
    [
        (plug_mcp_pipeline, "pipeline"),
        (plug_mcp_workspace, "workspace"),
        (plug_mcp_toolkit, "toolkit"),
        (plug_mcp_secrets, "secrets"),
        (plug_mcp_context, "context"),
    ],
)
def test_plug_mcp_returns_none_for_unknown_features(
    hook_fn: Callable[[Set[str]], Optional[McpFeatures]], feature: str
) -> None:
    assert hook_fn({"unknown"}) is None


@pytest.mark.parametrize(
    "hook_fn,feature,expected_name,expected_tool_names",
    [
        (
            plug_mcp_pipeline,
            "pipeline",
            "pipeline",
            [
                "list_tables",
                "get_table_schema",
                "get_table_create_sql",
                "preview_table",
                "execute_sql_query",
                "get_row_counts",
                "export_schema",
                "get_local_pipeline_state",
            ],
        ),
        (
            plug_mcp_workspace,
            "workspace",
            "workspace",
            ["list_pipelines", "list_profiles", "get_workspace_info"],
        ),
        (
            plug_mcp_toolkit,
            "toolkit",
            "toolkit",
            ["list_toolkits", "toolkit_info"],
        ),
        (
            plug_mcp_secrets,
            "secrets",
            "secrets",
            ["secrets_list", "secrets_view_redacted", "secrets_update_fragment"],
        ),
        (
            plug_mcp_context,
            "context",
            "context",
            ["search_dlthub_sources"],
        ),
    ],
)
def test_plug_mcp_returns_expected_tools(
    hook_fn: Callable[[Set[str]], Optional[McpFeatures]],
    feature: str,
    expected_name: str,
    expected_tool_names: List[str],
) -> None:
    result = hook_fn({feature})
    assert result is not None
    assert result.name == expected_name
    actual_names = [t.__name__ for t in result.tools]
    assert actual_names == expected_tool_names


def test_plug_mcp_pipeline_excludes_workspace_tools() -> None:
    """Pipeline feature must not include list_pipelines or list_profiles."""
    result = plug_mcp_pipeline({"pipeline"})
    assert result is not None
    tool_names = [t.__name__ for t in result.tools]
    assert "list_pipelines" not in tool_names
    assert "list_profiles" not in tool_names


def test_register_tool_and_prompt_objects(pokemon_pipeline_context: RunContextBase) -> None:
    """Tools and prompts can be passed as Tool/Prompt objects, not just functions."""

    def extra_tool(x: str) -> str:
        """An extra tool."""
        return x

    def extra_prompt() -> str:
        """An extra prompt."""
        return "hello"

    tool_obj = Tool.from_function(extra_tool)
    prompt_obj = Prompt.from_function(extra_prompt)

    class _ObjPlugin:
        @plugins.hookimpl(specname="plug_mcp")
        def plug_mcp_obj(self, features: Set[str]) -> Optional[McpFeatures]:
            if "pipeline" not in features:
                return None
            return McpFeatures(name="obj-plugin", tools=[tool_obj], prompts=[prompt_obj])

    plugin = _ObjPlugin()
    m = get_manager()
    m.register(plugin, name="test-obj-plugin")
    try:
        mcp = WorkspaceMCP("test")
        tools = asyncio.run(mcp.list_tools())
        prompts = asyncio.run(mcp.list_prompts())
        tool_names = [t.name for t in tools]
        prompt_names = [p.name for p in prompts]
        assert "extra_tool" in tool_names
        assert "extra_prompt" in prompt_names
    finally:
        m.unregister(name="test-obj-plugin")


def test_server_runs_tool_with_its_environment() -> None:
    """The server runs a plugin tool with the profile that its `environment` argument selects,
    without any decorator on the tool. A tool that fails gives the run context back as well."""
    failed_with: List[str] = []

    def deployment_tool(environment: TEnvironmentArgument = None) -> str:
        """Names the profile of the call."""
        return dlt.current.workspace().profile

    def failing_tool(environment: TEnvironmentArgument = None) -> str:
        """Fails after it records the profile of the call."""
        failed_with.append(dlt.current.workspace().profile)
        raise ValueError("the tool failed")

    # pydantic describes the argument: fastmcp parses docstrings only when the installed `griffe`
    # is the one it expects
    def restore_tool(
        environment: Annotated[
            TEnvironmentArgument,
            Field(description="The environment whose workspace deployment has the run."),
        ] = None,
        profile: TProfileArgument = None,
    ) -> str:
        """Names the profile of the call."""
        return dlt.current.workspace().profile

    class _EnvironmentPlugin:
        @plugins.hookimpl(specname="plug_mcp")
        def plug_mcp_environment(self, features: Set[str]) -> Optional[McpFeatures]:
            if "workspace" not in features:
                return None
            return McpFeatures(
                name="environment-plugin", tools=[deployment_tool, restore_tool, failing_tool]
            )

    m = get_manager()
    m.register(_EnvironmentPlugin(), name="test-environment-plugin")
    try:
        with isolated_workspace("default") as ctx:
            declare_environment(ctx, "ci")
            mcp = WorkspaceMCP("test")
            for arguments, profile in (({}, "prod"), ({"environment": "ci"}, "ci-write")):
                result = asyncio.run(mcp.call_tool("deployment_tool", arguments))
                assert result.content[0].text == profile
            active_profile = dlt.current.workspace().profile
            with pytest.raises(Exception):
                asyncio.run(mcp.call_tool("failing_tool", {"environment": "ci"}))
            assert failed_with == ["ci-write"]
            assert dlt.current.workspace().profile == active_profile
            result = asyncio.run(mcp.call_tool("deployment_tool", {}))
            assert result.content[0].text == "prod"
            # the server describes the arguments that the tool does not
            by_name = {tool.name: tool for tool in asyncio.run(mcp.list_tools())}
            deployment_params = by_name["deployment_tool"].parameters["properties"]
            assert deployment_params["environment"]["description"] == ENVIRONMENT_ARGUMENT_HELP
            restore_params = by_name["restore_tool"].parameters["properties"]
            assert (
                restore_params["environment"]["description"]
                == "The environment whose workspace deployment has the run."
            )
            assert restore_params["profile"]["description"] == ENVIRONMENT_PROFILE_ARGUMENT_HELP
    finally:
        m.unregister(name="test-environment-plugin")


@pytest.mark.parametrize(
    "tokens,expected_in,expected_not_in",
    [
        (None, {"pipeline", "workspace", "toolkit", "secrets"}, set()),
        ([], {"pipeline", "workspace", "toolkit", "secrets"}, set()),
        (["-secrets", "+context"], {"pipeline", "workspace", "toolkit", "context"}, {"secrets"}),
        (["context"], {"pipeline", "workspace", "toolkit", "secrets", "context"}, set()),
        (["-secrets,+context"], {"pipeline", "workspace", "toolkit", "context"}, {"secrets"}),
    ],
    ids=["none", "empty", "add-remove", "plain-add", "comma-separated"],
)
def test_resolve_features(
    tokens: Optional[List[str]],
    expected_in: Set[str],
    expected_not_in: Set[str],
) -> None:
    result = resolve_features(tokens)
    for f in expected_in:
        assert f in result, f"{f} should be in {result}"
    for f in expected_not_in:
        assert f not in result, f"{f} should not be in {result}"


def test_resolve_features_cli_argparse() -> None:
    """Prove that argparse can parse --features=-secrets,+context."""
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--features", nargs="*", default=None)
    # use = form so argparse doesn't treat -secrets as a flag
    args = parser.parse_args(["--features=-secrets,+context"])
    result = resolve_features(args.features)
    assert "secrets" not in result
    assert "context" in result
    assert "pipeline" in result
    assert "workspace" in result
    assert "toolkit" in result


@pytest.mark.parametrize(
    "workspace_name,profile,required",
    [
        ("empty", "dev", "WorkspaceRunContext"),
        ("legacy", None, "RunContext"),
    ],
    ids=["workspace", "oss"],
)
def test_secrets_update_then_merged_view_reflects_change(
    autouse_test_storage: None,
    preserve_run_context: None,
    workspace_name: str,
    profile: Optional[str],
    required: str,
) -> None:
    """After secrets_update_fragment writes a key, the merged view (no path)
    must include that key. Calls MCP tool functions as the server runs them, on a run context
    reloaded for each call."""
    view_redacted = with_tool_run_context(secrets_tools.secrets_view_redacted)

    with isolated_workspace(workspace_name, profile=profile, required=required):
        os.makedirs(".dlt", exist_ok=True)

        # 1) merged view before update — should be empty or raise ToolError
        try:
            before = view_redacted()
        except Exception:
            before = None
        if before is not None:
            assert "api_key" not in before

        # 2) find the target path from the actual SecretsTomlProvider locations
        # (secrets_list only returns project-scoped locations, which may be empty
        # in OSS context where test conftest redirects providers to tests/.dlt)
        locations = secrets_tools.secrets_list()
        if locations:
            target_path = locations[0]["path"]
        else:
            # get the path directly from the provider
            providers = Container()[PluggableRunContext].providers.providers
            secrets_provider = next(p for p in providers if isinstance(p, SecretsTomlProvider))
            target_path = secrets_provider.locations[0]

        # 3) write a new secret via the MCP tool
        fragment = '[sources.my_source]\napi_key = "sk-test-12345"\n'
        result = secrets_tools.secrets_update_fragment(fragment, target_path)
        assert "***" in result
        assert "sk-test-12345" not in result

        # 4) merged view after update — must see the new section
        after = view_redacted()
        assert after is not None, "Merged view returned None after update"
        assert "[sources.my_source]" in after
        assert "api_key" in after
        assert "sk-test-12345" not in after
        assert "***" in after


SENT_ITEMS: list[DictStrAny] = []


def _mock_before_send(event: DictStrAny, _unused_hint: Any = None) -> DictStrAny:
    SENT_ITEMS.append(event)
    return event


def test_mcp_tool_telemetry_emits_event(
    autouse_test_storage: None,
    preserve_run_context: None,
    mocker: MockerFixture,
    disable_temporary_telemetry: None,
) -> None:
    """MCP tools emit mcp_tool_<name> telemetry with primitive, elapsed, success."""
    mock_github_env(os.environ)
    mock_pod_env(os.environ)
    SENT_ITEMS.clear()
    config = WorkspaceRuntimeConfiguration(dlthub_telemetry=True)

    with patch("dlt.common.runtime.anon_tracker.before_send", _mock_before_send):
        start_test_telemetry(config)
        mocker.patch(
            "dlt.common.runtime.anon_tracker.requests.post",
            return_value=Mock(status_code=204),
        )
        with isolated_workspace("empty", profile="dev"):
            secrets_tools.secrets_list()
            # the server passes the client of the MCP session to the telemetry of the tool
            agent_info = {"name": "claude-code", "version": "2.0.0"}
            with patch("dlt._workspace.mcp.server._get_agent_info", return_value=agent_info):
                with_tool_run_context(secrets_tools.secrets_list)()
            assert MCP_AGENT_INFO.get() is None
        disable_anon_tracker()

    assert len(SENT_ITEMS) == 2
    assert SENT_ITEMS[1]["properties"]["agent_info"] == agent_info
    event = SENT_ITEMS[0]
    assert event["event"] == "mcp_tool_secrets_list"
    props = event["properties"]
    assert props["event_category"] == "mcp"
    assert props["event_name"] == "tool_secrets_list"
    assert props["mcp_primitive"] == "tool"
    assert props["success"] is True
    assert isinstance(props["elapsed"], (int, float))
    # agent_info is None when called outside a real MCP session
    assert "agent_info" in props
    assert props["agent_info"] is None


def test_no_default_features_serves_only_what_was_asked() -> None:
    """A background agent gets its declared feature groups, not the interactive defaults."""
    assert resolve_features(["telemetry"], set()) == {"telemetry"}
    assert resolve_features(None, set()) == set()

    args = mcp_stdio_args(["telemetry"], with_defaults=False)
    assert args == [
        "ai",
        "mcp",
        "run",
        "--stdio",
        "--no-default-features",
        "--features",
        "telemetry",
    ]
    # the server the loop spawns parses them back into the same set
    parsed = make_mcp_run_flags().parse_args(args[3:])
    assert parsed.no_default_features is True
    assert resolve_features(parsed.features, set()) == {"telemetry"}


@pytest.mark.parametrize(
    "tokens,expected",
    [
        (None, set(DEFAULT_MCP_FEATURES)),
        (["+dlthub.jobs"], set(DEFAULT_MCP_FEATURES) | {"dlthub.jobs"}),
        (["-secrets"], set(DEFAULT_MCP_FEATURES) - {"secrets"}),
        (["-workspace,-pipeline,-toolkit,-secrets"], {"context"}),
        (["-secrets,+dlthub.jobs"], set(DEFAULT_MCP_FEATURES) - {"secrets"} | {"dlthub.jobs"}),
    ],
    ids=["defaults", "add-feature", "remove-default", "only-context", "add-and-remove"],
)
def test_installed_server_serves_the_requested_features(
    tokens: Optional[List[str]], expected: Set[str]
) -> None:
    """The arguments that `ai mcp install` writes resolve to the requested feature groups in the
    server."""
    parsed = make_mcp_run_flags().parse_args(mcp_stdio_args(tokens)[3:])
    defaults: Optional[Set[str]] = set() if parsed.no_default_features else None
    assert resolve_features(parsed.features, defaults) == expected


@pytest.mark.parametrize(
    "args,features,expected,unchanged",
    [
        (["--stdio"], ["jobs"], DEFAULT_MCP_FEATURES | {"jobs"}, False),
        (
            ["--stdio", "--features", "context", "pipeline"],
            ["jobs"],
            DEFAULT_MCP_FEATURES | {"jobs"},
            False,
        ),
        (
            ["--stdio", "--features=-secrets", "--access", "data:read"],
            ["jobs"],
            DEFAULT_MCP_FEATURES - {"secrets"} | {"jobs"},
            False,
        ),
        (
            ["--stdio", "--no-default-features", "--features", "context"],
            ["jobs"],
            {"context", "jobs"},
            False,
        ),
        (["--stdio", "--features", "+jobs"], ["jobs"], DEFAULT_MCP_FEATURES | {"jobs"}, True),
        # a feature group that the user removed stays removed
        (["--stdio", "--features=-jobs"], ["jobs"], DEFAULT_MCP_FEATURES, True),
        (["--stdio"], ["+jobs", "-secrets"], DEFAULT_MCP_FEATURES - {"secrets"} | {"jobs"}, False),
        (["--stdio"], ["+jobs", "jobs"], DEFAULT_MCP_FEATURES | {"jobs"}, False),
        (["--stdio", "--features="], ["jobs"], DEFAULT_MCP_FEATURES | {"jobs"}, False),
        (["--stdio", "--features"], ["jobs"], DEFAULT_MCP_FEATURES | {"jobs"}, False),
        (
            ["--stdio", "--features", "context", "context"],
            ["jobs"],
            DEFAULT_MCP_FEATURES | {"jobs"},
            False,
        ),
        # argparse keeps only the last `--features`
        (
            ["--stdio", "--no-default-features", "--features", "pipeline", "--features=context"],
            ["jobs"],
            {"context", "jobs"},
            False,
        ),
    ],
    ids=[
        "no-features",
        "space-form",
        "removed-default",
        "no-defaults",
        "plus-already-there",
        "removed-by-user",
        "add-and-remove",
        "same-feature-twice",
        "empty-features",
        "features-last",
        "duplicate-tokens",
        "last-features-wins",
    ],
)
def test_add_mcp_features(
    args: List[str], features: List[str], expected: Set[str], unchanged: bool
) -> None:
    """Feature groups added to the args of an installed server reach the server. Other args
    stay."""
    prefix = ["run", "dlthub", "ai", "mcp"]
    added = add_mcp_features(prefix + args, features)
    assert (added == prefix + args) is unchanged
    assert added[:4] == prefix
    parsed, rest = make_mcp_run_flags().parse_known_args(added)
    assert rest == prefix
    defaults: Optional[Set[str]] = set() if parsed.no_default_features else None
    assert resolve_features(parsed.features, defaults) == expected
    if "--access" in args:
        assert parsed.access == "data:read"
    # the feature groups are there, nothing to add
    assert add_mcp_features(added, features) == added


def test_only_server_imports_fastmcp() -> None:
    """Plugin tools decorated with the `context` helpers import and run without fastmcp."""
    code = (
        "import sys\n"
        "from dlt.common.exceptions import MissingDependencyException\n"
        "import dlt._workspace.mcp\n"
        "from dlt._workspace.mcp.context import TEnvironmentArgument, with_mcp_tool_telemetry\n"
        "tool = with_mcp_tool_telemetry()(lambda environment=None: 'ok')\n"
        "assert tool() == 'ok'\n"
        "assert 'fastmcp' not in sys.modules, 'fastmcp was imported'\n"
        "sys.modules['fastmcp'] = None\n"
        "try:\n"
        "    import dlt._workspace.mcp.server\n"
        "except MissingDependencyException:\n"
        "    pass\n"
        "else:\n"
        "    raise AssertionError('the MCP server imported without fastmcp')\n"
    )
    env = {**os.environ, "RUNTIME__DLTHUB_TELEMETRY": "false"}
    result = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, env=env
    )
    assert result.returncode == 0, result.stderr
