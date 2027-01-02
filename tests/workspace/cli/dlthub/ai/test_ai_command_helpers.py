import hashlib
import json
import os
import shutil
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Set, Type
from unittest.mock import patch

import pytest
import tomlkit
import yaml

from dlt.common.storages import FileStorage

from dlt._workspace._workspace_context import WorkspaceRunContext
from dlt._workspace.cli import echo as fmt
from dlt._workspace.cli.dlthub.ai.commands import (
    _execute_install,
    _install_dependencies,
    _install_toolkit,
    _plan_toolkit_install,
    _report_and_execute,
    _resolve_agent,
    ai_secrets_update_fragment_command,
    ai_secrets_view_redacted_command,
    ai_toolkit_info_command,
    ai_toolkit_install_command,
    ai_toolkit_list_command,
)
from dlt._workspace.cli.dlthub.ai.agents import (
    _AIAgent,
    _ClaudeAgent,
    _CodexAgent,
    _CortexAgent,
    _CursorAgent,
)
from dlt._workspace.cli.dlthub.ai.utils import (
    AI_WORKBENCH_BASE_DIR,
    DLTHUB_AGENTS_DIR,
    build_toolkits_dependency_map,
    fetch_workbench_base,
    load_toolkits_index,
    resolve_toolkit_dependencies,
    fetch_workbench_toolkit_info,
    fetch_workbench_toolkits,
)
from dlt._workspace.cli.exceptions import CliCommandException
from dlt._workspace.cli.markdown import MarkdownDocument

from tests.workspace.cli.dlthub.ai.utils import (
    AI_CASES_DIR,
    MOCK_WORKBENCH_LOCATION,
    assert_toolkit_install,
    make_mock_toolkit,
    make_mock_toolkit_info,
    make_mock_workbench,
    make_versioned_workbench,
)


@pytest.mark.parametrize(
    ("variant_cls", "expected_kinds", "rule_path", "rule_check", "ignore_file"),
    [
        (
            _ClaudeAgent,
            {"skill", "command", "rule", "agent", "ignore"},
            ".claude/rules/test-toolkit-coding.md",
            lambda c: "alwaysApply" not in c and "# Coding Style" in c,
            ".claudeignore",
        ),
        (
            _CursorAgent,
            {"skill", "command", "rule", "agent", "ignore"},
            ".cursor/rules/test-toolkit-coding.mdc",
            lambda c: "alwaysApply: true" in c,
            ".cursorignore",
        ),
        (
            _CodexAgent,
            # the session start hook lists the rule skills
            {"skill", "agent", "ignore", "hook"},
            ".agents/skills/test-toolkit-coding/SKILL.md",
            lambda c: "Coding Style" in c,
            ".codexignore",
        ),
    ],
    ids=["claude", "cursor", "codex"],
)
def test_toolkit_install_all_variants(
    variant_cls: Type[_AIAgent],
    expected_kinds: Set[str],
    rule_path: str,
    rule_check: Callable[..., bool],
    ignore_file: str,
) -> None:
    """Plans and executes a full install for each variant, verifying component types and output."""
    toolkit_dir = make_mock_toolkit()
    # what a toolkit checkout compiled next to the agent's code
    compiled = toolkit_dir / DLTHUB_AGENTS_DIR / "find-crash" / "__pycache__"
    compiled.mkdir(exist_ok=True)
    (compiled / "crash_helper.cpython-312.pyc").write_bytes(b"\0")
    # a host subagent the toolkit ships next to its dlt agents
    host_subagent = toolkit_dir / "agents" / "reviewer"
    host_subagent.mkdir(parents=True)
    (host_subagent / "AGENT.md").write_text("---\nname: reviewer\n---\n\nReview code.\n")
    project_root = Path("project")
    project_root.mkdir()

    variant = variant_cls()
    actions, _warnings = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")

    assert {a.kind for a in actions} == expected_kinds
    assert all(not a.conflict for a in actions)

    _execute_install(actions)

    # skill dir always copied with all files
    skill_base = variant.component_dir("skill", project_root) / "find-source"
    assert (skill_base / "SKILL.md").exists()
    assert (skill_base / "helper.py").exists()

    # agent dir is copied verbatim under its toolkit's folder, supporting files included
    agents_dir = variant.component_dir("agent", project_root)
    agent_base = agents_dir / "test-toolkit" / "find-crash"
    assert (agent_base / "AGENT.md").exists()
    assert (agent_base / "crash_helper.py").exists()
    assert not (agent_base / "__pycache__").exists()
    assert "You are a test agent." in (agent_base / "AGENT.md").read_text(encoding="utf-8")
    # a `<toolkit>:<agent>` ref resolves to the folder the install wrote
    resolved = variant.component_path("agent", "find-crash", "test-toolkit", project_root)
    assert resolved == agent_base / "AGENT.md"
    # the host's own agents folder is left to its native subagents
    assert agents_dir.parent.name == "dlthub"
    assert not (agents_dir.parent.parent / "agents").exists()
    # only `dlthub/agents` holds dlt agents, a toolkit's own `agents` folder is not one of them
    assert not (agent_base.parent / "reviewer").exists()

    # rule/converted-rule written with correct content
    rule_dest = project_root / rule_path
    assert rule_dest.is_file()
    assert rule_check(rule_dest.read_text(encoding="utf-8"))

    # ignore file written with platform-specific name
    ignore_dest = project_root / ignore_file
    assert ignore_dest.is_file()
    assert "secrets.toml" in ignore_dest.read_text(encoding="utf-8")

    # codex gets a session start hook that lists the rule skills, AGENTS.md is not touched
    if variant_cls == _CodexAgent:
        assert not (project_root / "AGENTS.md").exists()
        hooks = json.loads((project_root / ".codex/hooks.json").read_text(encoding="utf-8"))
        assert hooks["hooks"]["SessionStart"] == [_CodexAgent.RULES_HOOK]
        context = variant.get_session_context(project_root)
        assert context is not None and "`test-toolkit-coding`" in context


def test_toolkit_install_skips_bad_frontmatter() -> None:
    """Skills and commands with invalid YAML frontmatter are skipped with a warning."""
    toolkit_dir = make_mock_toolkit()
    project_root = Path("project")
    project_root.mkdir()

    # break the skill's SKILL.md frontmatter
    skill_md = toolkit_dir / "skills" / "find-source" / "SKILL.md"
    skill_md.write_text(
        "---\nname: find-source\nargument-hint: [pipeline] [-- <hints>]\n---\n# Body",
        encoding="utf-8",
    )
    # break a command's frontmatter
    cmd_md = toolkit_dir / "commands" / "bootstrap.md"
    cmd_md.write_text(
        "---\nname: Bootstrap\nhint: [bad: yaml[\n---\n# Bootstrap",
        encoding="utf-8",
    )

    variant = _ClaudeAgent()
    actions, warn_list = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")

    assert any("Skipping skill find-source" in w for w in warn_list)
    assert any("Skipping command bootstrap" in w for w in warn_list)

    assert any(a.kind == "rule" for a in actions)
    assert any(a.kind == "ignore" for a in actions)
    assert not any(a.source_name == "find-source" for a in actions)
    assert not any(a.source_name == "bootstrap" for a in actions)


def test_toolkit_install_strict_fails_on_bad_frontmatter(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """With --strict, validation warnings cause CliCommandException."""
    toolkit_dir = make_mock_toolkit()
    project_root = Path("project")
    project_root.mkdir()

    skill_md = toolkit_dir / "skills" / "find-source" / "SKILL.md"
    skill_md.write_text(
        "---\nname: find-source\nargument-hint: [pipeline] [-- <hints>]\n---\n# Body",
        encoding="utf-8",
    )

    variant = _ClaudeAgent()
    actions, warn_list = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")
    assert len(warn_list) > 0

    with pytest.raises(CliCommandException):
        _report_and_execute(actions, warn_list, strict=True)


def test_toolkit_install_skip_existing() -> None:
    """Pre-existing destinations are flagged as conflicts and left untouched."""
    toolkit_dir = make_mock_toolkit()
    project_root = Path("project")
    project_root.mkdir()

    variant = _ClaudeAgent()

    existing_skill = project_root / ".claude" / "skills" / "find-source"
    existing_skill.mkdir(parents=True)
    (existing_skill / "SKILL.md").write_text("custom content", encoding="utf-8")

    actions, _warnings = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")

    skill_action = next(a for a in actions if a.source_name == "find-source")
    assert skill_action.conflict is True

    installed, _ = _execute_install(actions)
    # agent, command, rule and ignore file; the conflicting skill is skipped
    assert installed == 4
    assert (existing_skill / "SKILL.md").read_text(encoding="utf-8") == "custom content"


def test_codex_install_caps_long_descriptions() -> None:
    """Codex truncates over-long descriptions for verbatim skills and command/rule skills."""
    toolkit_dir = make_mock_toolkit()
    project_root = Path.cwd()

    long = "A" * 1200
    # verbatim skill (copytree): description in frontmatter
    skill_md = toolkit_dir / "skills" / "find-source" / "SKILL.md"
    skill_md.write_text(
        "---\nname: find-source\ndescription: %s\n---\n# Body\nFind a source." % long,
        encoding="utf-8",
    )
    # command → skill: description carried through wrap_as_skill
    (toolkit_dir / "commands" / "bootstrap.md").write_text(
        "---\nname: Bootstrap\ndescription: %s\n---\n# Bootstrap\nDo stuff." % long,
        encoding="utf-8",
    )
    # rule → always-apply skill: prefixed then capped
    (toolkit_dir / "rules" / "coding.md").write_text(
        "---\ndescription: %s\n---\n# Coding Style\nFollow these." % long,
        encoding="utf-8",
    )

    actions, _warnings = _plan_toolkit_install(
        toolkit_dir, _CodexAgent(), project_root, "test-toolkit"
    )
    _execute_install(
        actions,
        toolkit_info=make_mock_toolkit_info(description="mock"),
        project_root=project_root,
        agent_name="codex",
    )

    # every installed SKILL.md description fits the limit and is marked truncated
    for rel in (
        ".agents/skills/find-source/SKILL.md",
        ".agents/skills/bootstrap/SKILL.md",
        ".agents/skills/test-toolkit-coding/SKILL.md",
    ):
        fm, _ = MarkdownDocument(
            (project_root / rel).read_text(encoding="utf-8")
        ).split_frontmatter()
        assert len(fm["description"]) <= _CodexAgent._MAX_SKILL_DESCRIPTION
        assert fm["description"].endswith("…")

    # workbench source is left untouched
    src_fm, _ = MarkdownDocument(skill_md.read_text(encoding="utf-8")).split_frontmatter()
    assert len(src_fm["description"]) == 1200

    # tracked index hashes match the capped files on disk
    assert_toolkit_install(project_root, "test-toolkit", "codex")


@pytest.mark.parametrize(
    ("variant_cls", "config_rel_path", "top_key"),
    [
        (_ClaudeAgent, ".mcp.json", "mcpServers"),
        (_CursorAgent, ".cursor/mcp.json", "mcpServers"),
        (_CodexAgent, ".codex/config.toml", "mcp_servers"),
    ],
    ids=["claude", "cursor", "codex"],
)
def test_toolkit_install_mcp_all_variants(
    variant_cls: Type[_AIAgent],
    config_rel_path: str,
    top_key: str,
) -> None:
    """Plans and executes MCP install for each variant, verifying format."""
    toolkit_dir = make_mock_toolkit(with_mcp=True)
    project_root = Path("project")
    project_root.mkdir()

    variant = variant_cls()
    actions, _warnings = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")

    mcp_actions = [a for a in actions if a.kind == "mcp"]
    assert len(mcp_actions) == 1
    assert not mcp_actions[0].conflict
    assert isinstance(mcp_actions[0].content_or_path, str)

    _execute_install(actions)

    config_file = project_root / config_rel_path
    assert config_file.is_file()
    content = config_file.read_text(encoding="utf-8")

    if variant_cls in (_ClaudeAgent, _CursorAgent):
        data = json.loads(content)
        srv = data[top_key]["dlt-workspace-mcp"]
        assert srv["command"] == "uv"
        if variant_cls == _ClaudeAgent:
            assert srv["type"] == "stdio"
        else:
            assert "type" not in srv
    else:
        doc = tomlkit.parse(content)
        srv = doc[top_key]["dlt-workspace-mcp"]  # type: ignore[index]
        assert srv["command"] == "uv"  # type: ignore[index]
        assert "type" not in srv  # type: ignore[operator]
        # codex waits for the server before the first turn
        assert doc["mcp_optional_startup_grace_ms"] == 5000


def test_toolkit_install_mcp_conflict() -> None:
    """Pre-existing server names are skipped, file left untouched."""
    toolkit_dir = make_mock_toolkit(with_mcp=True)
    project_root = Path("project")
    project_root.mkdir()

    variant = _ClaudeAgent()
    config_path = project_root / ".mcp.json"
    original = json.dumps({"mcpServers": {"dlt-workspace-mcp": {"command": "existing"}}})
    config_path.write_text(original, encoding="utf-8")

    actions, _warnings = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")
    assert not any(a.kind == "mcp" for a in actions)

    _execute_install(actions)

    assert config_path.read_text(encoding="utf-8") == original


def test_toolkit_install_mcp_merge_existing() -> None:
    """New server merges with existing different-named servers."""
    toolkit_dir = make_mock_toolkit(with_mcp=True)
    project_root = Path("project")
    project_root.mkdir()

    variant = _ClaudeAgent()
    config_path = project_root / ".mcp.json"
    config_path.write_text(
        json.dumps({"mcpServers": {"other-server": {"command": "other"}}}),
        encoding="utf-8",
    )

    actions, _warnings = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")
    mcp_actions = [a for a in actions if a.kind == "mcp"]
    assert len(mcp_actions) == 1
    merged_data = json.loads(str(mcp_actions[0].content_or_path))
    assert "other-server" in merged_data["mcpServers"]
    assert "dlt-workspace-mcp" in merged_data["mcpServers"]

    _execute_install(actions)

    data = json.loads(config_path.read_text(encoding="utf-8"))
    assert "other-server" in data["mcpServers"]
    assert "dlt-workspace-mcp" in data["mcpServers"]


PLATFORM_FEATURES = {"dlt-workspace-mcp": ["dlthub.jobs", "dlthub.logs"]}
# the `init` server as dlt 1.32 installed it from the harness
OLD_INIT_SERVER: Dict[str, Any] = {
    "command": "uv",
    "args": ["run", "dlthub", "ai", "mcp", "--stdio"],
}


@pytest.mark.parametrize(
    "variant_cls",
    [_ClaudeAgent, _CursorAgent, _CodexAgent, _CortexAgent],
    ids=["claude", "cursor", "codex", "cortex"],
)
def test_toolkit_install_mcp_features(
    variant_cls: Type[_AIAgent],
    capsys: pytest.CaptureFixture[str],
    auto_isolated_workspace: WorkspaceRunContext,
) -> None:
    """Feature groups go into the server of another toolkit, in every MCP config of the agent."""
    project_root = Path(auto_isolated_workspace.run_dir)
    variant = variant_cls()
    config_paths = variant.get_mcp_config_paths(project_root)
    for path in config_paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        servers = {"dlt-workspace-mcp": OLD_INIT_SERVER, "other": {"command": "other"}}
        path.write_text(variant.merge_mcp_servers("", servers), encoding="utf-8")
    toolkit_dir = make_mock_toolkit()
    info = make_mock_toolkit_info(mcp_features=PLATFORM_FEATURES)

    actions, warnings = _plan_toolkit_install(
        toolkit_dir, variant, project_root, "test-toolkit", toolkit_info=info
    )
    mcp_actions = [a for a in actions if a.kind == "mcp"]
    assert [a.dest_path for a in mcp_actions] == config_paths
    for a in mcp_actions:
        assert a.source_name == "dlt-workspace-mcp (+dlthub.jobs, +dlthub.logs)"
        # the server is not the toolkit's own
        assert a.mcp_servers == ()
    _report_and_execute(actions, warnings, toolkit_meta=info, agent_name=variant.name)

    for path in config_paths:
        servers = variant.parse_mcp_servers(path.read_text(encoding="utf-8"))
        assert servers["dlt-workspace-mcp"]["command"] == "uv"
        assert servers["dlt-workspace-mcp"]["args"] == [
            *OLD_INIT_SERVER["args"],
            "--features=dlthub.jobs,dlthub.logs",
        ]
        assert servers["other"]["command"] == "other"
    # one warning per server, also when the agent reads two configs
    assert capsys.readouterr().out.count("MCP server dlt-workspace-mcp changed") == 1

    # a second install has nothing to add and nothing to reconnect
    actions, warnings = _plan_toolkit_install(
        toolkit_dir, variant, project_root, "test-toolkit", toolkit_info=info
    )
    assert not any(a.kind == "mcp" for a in actions)
    _report_and_execute(actions, warnings, toolkit_meta=info, agent_name=variant.name)
    assert "changed" not in capsys.readouterr().out


def test_toolkit_install_mcp_features_hidden_from_agent(
    capsys: pytest.CaptureFixture[str], auto_isolated_workspace: WorkspaceRunContext
) -> None:
    """Feature groups for a server the agent does not see are not merged and need no reconnect."""
    project_root = Path(auto_isolated_workspace.run_dir)
    config_path = project_root / ".mcp.json"
    config_path.write_text(
        json.dumps({"mcpServers": {"dlt-workspace-mcp": OLD_INIT_SERVER}}), encoding="utf-8"
    )
    original = config_path.read_text(encoding="utf-8")
    toolkit_dir = make_mock_toolkit(with_mcp=True)
    info = make_mock_toolkit_info(mcp_features=PLATFORM_FEATURES)
    info["component_visibility"] = {"mcp/dlt-workspace-mcp": {"exclude": ["claude"]}}

    actions, warnings = _plan_toolkit_install(
        toolkit_dir, _ClaudeAgent(), project_root, "test-toolkit", toolkit_info=info
    )
    _report_and_execute(actions, warnings, toolkit_meta=info, agent_name="claude")

    assert config_path.read_text(encoding="utf-8") == original
    assert "changed" not in capsys.readouterr().out


def test_toolkit_install_mcp_features_without_server(
    auto_isolated_workspace: WorkspaceRunContext,
) -> None:
    """Feature groups for a server that is not configured, or not started by a command, are skipped
    with a warning that `--strict` turns into an error."""
    project_root = Path(auto_isolated_workspace.run_dir)
    config_path = project_root / ".mcp.json"
    info = make_mock_toolkit_info(mcp_features=PLATFORM_FEATURES)
    toolkit_dir = make_mock_toolkit()

    actions, warnings = _plan_toolkit_install(
        toolkit_dir, _ClaudeAgent(), project_root, "test-toolkit", toolkit_info=info
    )
    assert not any(a.kind == "mcp" for a in actions)
    assert warnings == [
        "Toolkit test-toolkit adds feature groups to MCP server dlt-workspace-mcp, but"
        " dlt-workspace-mcp is not in %s. Install the toolkit that provides dlt-workspace-mcp."
        " Then run dlthub ai toolkit install test-toolkit --overwrite." % config_path
    ]
    assert not config_path.exists()
    with pytest.raises(CliCommandException):
        _report_and_execute(actions, warnings, strict=True, toolkit_meta=info)

    # a remote server takes no command line flags
    config_path.write_text(
        json.dumps({"mcpServers": {"dlt-workspace-mcp": {"url": "https://mcp.example.com"}}}),
        encoding="utf-8",
    )
    actions, warnings = _plan_toolkit_install(
        toolkit_dir, _ClaudeAgent(), project_root, "test-toolkit", toolkit_info=info
    )
    assert not any(a.kind == "mcp" for a in actions)
    assert warnings == [
        "MCP server dlt-workspace-mcp in %s has no command, so toolkit test-toolkit cannot add"
        " feature groups to it." % config_path
    ]


@pytest.mark.parametrize(
    "variant_cls",
    [_ClaudeAgent, _CodexAgent, _CortexAgent],
    ids=["claude", "codex", "cortex"],
)
def test_toolkit_install_mcp_server_keeps_features(
    variant_cls: Type[_AIAgent], auto_isolated_workspace: WorkspaceRunContext
) -> None:
    """A toolkit can add feature groups to its own server. A reinstall keeps those of others."""
    toolkit_dir = make_mock_toolkit(with_mcp=True)
    project_root = Path(auto_isolated_workspace.run_dir)
    variant = variant_cls()
    config_paths = variant.get_mcp_config_paths(project_root)
    info = make_mock_toolkit_info(mcp_features={"dlt-workspace-mcp": ["dlthub.jobs"]})

    def _servers() -> List[Dict[str, Any]]:
        return [
            variant.parse_mcp_servers(path.read_text(encoding="utf-8"))["dlt-workspace-mcp"]
            for path in config_paths
        ]

    actions, _ = _plan_toolkit_install(
        toolkit_dir, variant, project_root, "test-toolkit", toolkit_info=info
    )
    assert {a.mcp_servers for a in actions if a.kind == "mcp"} == {("dlt-workspace-mcp",)}
    _execute_install(actions)
    servers = _servers()
    for server in servers:
        assert server["args"] == [
            "run",
            "dlt",
            "workspace",
            "mcp",
            "--stdio",
            "--features=dlthub.jobs",
        ]

    # the toolkit reinstalled without feature groups writes the same server
    actions, _ = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit", True)
    _execute_install(actions)
    assert _servers() == servers

    # a reinstall over a server that changed keeps the feature groups it has
    for path in config_paths:
        changed = {"command": "dlt", "args": ["--no-default-features", "--features=dlthub.logs"]}
        path.write_text(
            variant.merge_mcp_servers("", {"dlt-workspace-mcp": changed}), encoding="utf-8"
        )
    actions, _ = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit", True)
    _execute_install(actions)
    for server in _servers():
        assert server["command"] == "uv"
        assert server["args"][-2:] == ["--no-default-features", "--features=dlthub.logs"]


def test_toolkit_install_mcp_features_in_workspace_of_older_dlt(
    auto_isolated_workspace: WorkspaceRunContext,
) -> None:
    """A toolkit adds feature groups to the server of a workspace that dlt 1.32 set up."""
    project_root = Path(auto_isolated_workspace.run_dir)
    index_path = project_root / ".dlt" / ".toolkits"
    shutil.copy(os.path.join(AI_CASES_DIR, "toolkits_index_dlt_1_32.yaml"), index_path)
    original = yaml.safe_load(index_path.read_text(encoding="utf-8"))
    config_path = project_root / ".mcp.json"
    config_path.write_text(
        json.dumps({"mcpServers": {"dlt-workspace-mcp": OLD_INIT_SERVER}}), encoding="utf-8"
    )
    make_mock_toolkit("platform", mcp_features=PLATFORM_FEATURES)

    _install_toolkit("platform", Path("repo"), _ClaudeAgent(), project_root)
    # an update writes nothing new
    content = config_path.read_text(encoding="utf-8")
    _install_toolkit("platform", Path("repo"), _ClaudeAgent(), project_root, overwrite=True)
    assert config_path.read_text(encoding="utf-8") == content

    servers = json.loads(content)["mcpServers"]
    assert servers["dlt-workspace-mcp"]["args"] == [
        *OLD_INIT_SERVER["args"],
        "--features=dlthub.jobs,dlthub.logs",
    ]
    saved = yaml.safe_load(index_path.read_text(encoding="utf-8"))["toolkits"]
    assert saved["init"] == {k: v for k, v in original["init"].items() if k != "name"}
    assert saved["rest-api-pipeline"] == original["rest-api-pipeline"]
    # feature groups for the server of another toolkit are not recorded
    assert "mcp_features" not in saved["platform"]
    assert "mcp_servers" not in saved["platform"]


def test_build_dependency_map() -> None:
    """build_dependency_map reads dependencies from plugin.json."""
    base = make_mock_workbench()
    toolkits, _ = fetch_workbench_toolkits(base)
    dep_map = build_toolkits_dependency_map(toolkits)
    assert dep_map["rest-api-pipeline"] == ["init"]
    assert dep_map["sql-database"] == ["init"]
    assert dep_map["init"] == []


def test_resolve_dependencies_order() -> None:
    """resolve_dependencies returns deps in install order."""
    dep_map = {"a": ["b", "c"], "b": ["c"], "c": [], "d": []}
    assert resolve_toolkit_dependencies("a", dep_map) == ["c", "b"]


@pytest.mark.parametrize(
    ("dep_map", "start"),
    [
        ({"a": ["b"], "b": ["a"]}, "a"),
        ({"a": ["a"]}, "a"),
        ({"a": ["b"], "b": ["c"], "c": ["a"]}, "a"),
        ({"a": ["b"], "b": ["c"], "c": ["b"]}, "a"),
    ],
    ids=["pair", "self", "chain", "indirect"],
)
def test_resolve_dependencies_circular(dep_map: Dict[str, Any], start: str) -> None:
    with pytest.raises(ValueError, match="Circular"):
        resolve_toolkit_dependencies(start, dep_map)


def test_install_dependencies(
    capsys: pytest.CaptureFixture[str], auto_isolated_workspace: WorkspaceRunContext
) -> None:
    """_install_dependencies installs upstream deps that are not yet installed."""
    base = make_mock_workbench()
    project_root = Path(auto_isolated_workspace.run_dir)
    agent = _ClaudeAgent()
    toolkits, _ = fetch_workbench_toolkits(base)

    _install_dependencies("rest-api-pipeline", toolkits, base, agent, project_root)

    assert (project_root / ".claude" / "rules" / "init-base.md").is_file()
    assert (project_root / ".claudeignore").is_file()
    output = capsys.readouterr().out
    assert "item(s) installed" in output


def test_install_dependencies_already_installed(
    capsys: pytest.CaptureFixture[str], auto_isolated_workspace: WorkspaceRunContext
) -> None:
    """_install_dependencies skips deps already in the index."""
    base = make_mock_workbench()
    project_root = Path(auto_isolated_workspace.run_dir)
    agent = _ClaudeAgent()
    toolkits, _ = fetch_workbench_toolkits(base)

    _install_dependencies("rest-api-pipeline", toolkits, base, agent, project_root)
    capsys.readouterr()

    _install_dependencies("rest-api-pipeline", toolkits, base, agent, project_root)

    output = capsys.readouterr().out
    assert output == ""


def test_install_dependencies_no_deps(capsys: pytest.CaptureFixture[str]) -> None:
    """_install_dependencies is a no-op for toolkits without dependencies."""
    base = make_mock_workbench()
    project_root = Path("project")
    project_root.mkdir()
    agent = _ClaudeAgent()
    toolkits, _ = fetch_workbench_toolkits(base)

    _install_dependencies("init", toolkits, base, agent, project_root)
    output = capsys.readouterr().out
    assert output == ""


def test_toolkit_install_overwrite() -> None:
    """With overwrite=True, pre-existing files get replaced."""
    toolkit_dir = make_mock_toolkit()
    project_root = Path("project")
    project_root.mkdir()

    variant = _ClaudeAgent()

    rule_dest = project_root / ".claude" / "rules"
    rule_dest.mkdir(parents=True)
    (rule_dest / "test-toolkit-coding.md").write_text("old content", encoding="utf-8")

    actions, _warnings = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")
    rule_action = next(a for a in actions if a.source_name == "coding")
    assert rule_action.conflict is True

    actions, _warnings = _plan_toolkit_install(
        toolkit_dir, variant, project_root, "test-toolkit", overwrite=True
    )
    rule_action = next(a for a in actions if a.source_name == "coding")
    assert rule_action.conflict is False

    installed, _ = _execute_install(actions)
    # overwrite clears the conflict: skill, agent, command, rule and ignore file are installed
    assert installed == 5
    new_content = (rule_dest / "test-toolkit-coding.md").read_text(encoding="utf-8")
    assert new_content != "old content"
    assert "Coding Style" in new_content


def test_toolkit_install_overwrite_mcp() -> None:
    """With overwrite=True, existing MCP server gets replaced."""
    toolkit_dir = make_mock_toolkit(with_mcp=True)
    project_root = Path("project")
    project_root.mkdir()

    variant = _ClaudeAgent()
    config_path = project_root / ".mcp.json"
    config_path.write_text(
        json.dumps({"mcpServers": {"dlt-workspace-mcp": {"command": "old-cmd"}}}),
        encoding="utf-8",
    )

    actions_no_ow, _ = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")
    assert not any(a.kind == "mcp" for a in actions_no_ow)

    actions_ow, _ = _plan_toolkit_install(
        toolkit_dir, variant, project_root, "test-toolkit", overwrite=True
    )
    mcp_actions = [a for a in actions_ow if a.kind == "mcp"]
    assert len(mcp_actions) == 1
    merged = json.loads(str(mcp_actions[0].content_or_path))
    assert merged["mcpServers"]["dlt-workspace-mcp"]["command"] == "uv"


def test_toolkit_install_overwrite_skill() -> None:
    """With overwrite=True, an existing skill dir gets the shipped files, user files stay."""
    toolkit_dir = make_mock_toolkit()
    project_root = Path("project")
    project_root.mkdir()

    variant = _ClaudeAgent()

    existing_skill = project_root / ".claude" / "skills" / "find-source"
    existing_skill.mkdir(parents=True)
    (existing_skill / "SKILL.md").write_text("custom content", encoding="utf-8")
    (existing_skill / "extra.txt").write_text("user file", encoding="utf-8")

    actions, _warnings = _plan_toolkit_install(
        toolkit_dir, variant, project_root, "test-toolkit", overwrite=True
    )
    skill_action = next(a for a in actions if a.source_name == "find-source")
    assert skill_action.conflict is False

    _execute_install(actions)

    assert (existing_skill / "SKILL.md").read_text(encoding="utf-8") != "custom content"
    assert (existing_skill / "helper.py").exists()
    assert (existing_skill / "extra.txt").read_text(encoding="utf-8") == "user file"


def test_unreadable_source_changes_nothing_on_disk() -> None:
    toolkit_dir = make_mock_toolkit()
    project_root = Path("project")
    project_root.mkdir()
    actions, _ = _plan_toolkit_install(toolkit_dir, _ClaudeAgent(), project_root, "test-toolkit")
    # a source file disappears after planning; the skill before it must not be written either
    (toolkit_dir / DLTHUB_AGENTS_DIR / "find-crash" / "crash_helper.py").unlink()

    with pytest.raises(FileNotFoundError):
        _execute_install(actions, project_root=project_root)
    assert not any(p.is_file() for p in project_root.rglob("*"))


def test_install_tracks_files_in_index(auto_isolated_workspace: WorkspaceRunContext) -> None:
    """After install, the index has a files dict with correct relative paths and sha3_256 hashes."""
    toolkit_dir = make_mock_toolkit()
    project_root = Path(auto_isolated_workspace.run_dir)
    variant = _ClaudeAgent()

    actions, _ = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")
    assert not any(a.kind == "mcp" for a in actions)

    _execute_install(
        actions,
        toolkit_info=make_mock_toolkit_info("test-toolkit", "1.0.0"),
        agent_name="claude",
        project_root=project_root,
    )
    idx = load_toolkits_index()

    entry = idx["test-toolkit"]
    assert "files" in entry
    files = entry["files"]
    assert isinstance(files, dict)
    assert len(files) > 0

    for rel_path in files:
        assert not rel_path.startswith("/")
        assert "sha3_256" in files[rel_path]
        disk_path = project_root / rel_path
        assert disk_path.is_file()
        expected = hashlib.sha3_256(disk_path.read_bytes()).hexdigest()
        assert files[rel_path]["sha3_256"] == expected

    skill_files = [p for p in files if "find-source" in p]
    assert len(skill_files) >= 2

    mcp_files = [p for p in files if ".mcp.json" in p]
    assert len(mcp_files) == 0

    assert "mcp_servers" not in entry


def test_install_tracks_mcp_server_names(auto_isolated_workspace: WorkspaceRunContext) -> None:
    """MCP server names appear in the mcp_servers list in the index."""
    toolkit_dir = make_mock_toolkit(with_mcp=True)
    project_root = Path(auto_isolated_workspace.run_dir)
    variant = _ClaudeAgent()

    actions, _ = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")
    mcp_actions = [a for a in actions if a.kind == "mcp"]
    assert len(mcp_actions) == 1

    _execute_install(
        actions,
        toolkit_info=make_mock_toolkit_info("test-toolkit", "1.0.0"),
        agent_name="claude",
        project_root=project_root,
    )
    idx = load_toolkits_index()

    entry = idx["test-toolkit"]
    assert "mcp_servers" in entry
    assert "dlt-workspace-mcp" in entry["mcp_servers"]
    assert ".mcp.json" not in entry.get("files", {})


def test_overwrite_replaces_file_index(auto_isolated_workspace: WorkspaceRunContext) -> None:
    """Overwrite install updates file hashes in the index."""
    toolkit_dir = make_mock_toolkit()
    project_root = Path(auto_isolated_workspace.run_dir)
    variant = _ClaudeAgent()

    actions, _ = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")
    _execute_install(
        actions,
        toolkit_info=make_mock_toolkit_info("test-toolkit", "1.0.0"),
        agent_name="claude",
        project_root=project_root,
    )
    idx = load_toolkits_index()
    original_files = dict(idx["test-toolkit"]["files"])

    rules_dir = toolkit_dir / "rules"
    (rules_dir / "coding.md").write_text(
        "---\ndescription: Updated rule\n---\n# Updated\nNew content.",
        encoding="utf-8",
    )

    actions2, _ = _plan_toolkit_install(
        toolkit_dir, variant, project_root, "test-toolkit", overwrite=True
    )
    _execute_install(
        actions2,
        toolkit_info=make_mock_toolkit_info("test-toolkit", "2.0.0"),
        agent_name="claude",
        project_root=project_root,
    )
    idx2 = load_toolkits_index()

    new_files = idx2["test-toolkit"]["files"]
    assert idx2["test-toolkit"]["version"] == "2.0.0"

    rule_paths = [p for p in new_files if "coding" in p]
    assert len(rule_paths) == 1
    rule_path = rule_paths[0]
    assert rule_path in original_files
    assert new_files[rule_path]["sha3_256"] != original_files[rule_path]["sha3_256"]

    disk_path = project_root / rule_path
    expected = hashlib.sha3_256(disk_path.read_bytes()).hexdigest()
    assert new_files[rule_path]["sha3_256"] == expected


def test_overwrite_removes_files_the_new_version_does_not_ship(
    auto_isolated_workspace: WorkspaceRunContext,
) -> None:
    toolkit_dir = make_mock_toolkit()
    project_root = Path(auto_isolated_workspace.run_dir)
    variant = _ClaudeAgent()
    skill_dest = project_root / ".claude" / "skills" / "find-source"
    agent_dest = project_root / ".claude" / DLTHUB_AGENTS_DIR / "test-toolkit" / "find-crash"
    rule_dest = project_root / ".claude" / "rules" / "test-toolkit-coding.md"
    (toolkit_dir / "skills" / "find-source" / "refs").mkdir()
    (toolkit_dir / "skills" / "find-source" / "refs" / "old.md").write_text("old", encoding="utf-8")

    actions, _ = _plan_toolkit_install(toolkit_dir, variant, project_root, "test-toolkit")
    _execute_install(
        actions,
        toolkit_info=make_mock_toolkit_info("test-toolkit", "1.0.0"),
        agent_name="claude",
        project_root=project_root,
    )
    previous_files = load_toolkits_index()["test-toolkit"]["files"]
    assert skill_dest / "refs" / "old.md" in {project_root / p for p in previous_files}

    # the user adds a file to the skill and edits a rule the new version drops
    (skill_dest / "mine.txt").write_text("user file", encoding="utf-8")
    rule_dest.write_text("edited by the user", encoding="utf-8")
    # the new version drops a skill reference, an agent helper and the rule
    shutil.rmtree(toolkit_dir / "skills" / "find-source" / "refs")
    (toolkit_dir / DLTHUB_AGENTS_DIR / "find-crash" / "crash_helper.py").unlink()
    (toolkit_dir / "rules" / "coding.md").unlink()

    actions, _ = _plan_toolkit_install(
        toolkit_dir,
        variant,
        project_root,
        "test-toolkit",
        overwrite=True,
        previous_files=previous_files,
    )
    removals = {a.dest_path: a for a in actions if a.op == "remove"}
    assert set(removals) == {
        skill_dest / "refs" / "old.md",
        agent_dest / "crash_helper.py",
        rule_dest,
    }
    assert removals[agent_dest / "crash_helper.py"].kind == "agent"
    assert removals[rule_dest].kind == "rule"
    _execute_install(
        actions,
        toolkit_info=make_mock_toolkit_info("test-toolkit", "2.0.0"),
        agent_name="claude",
        project_root=project_root,
    )
    new_files = load_toolkits_index()["test-toolkit"]["files"]

    # stale files are removed, a modified one too, and the folder they emptied
    assert not (skill_dest / "refs").exists()
    assert not (agent_dest / "crash_helper.py").exists()
    assert not rule_dest.exists()
    # the coding agent's folders stay, even when the last rule was removed
    assert rule_dest.parent.is_dir()
    assert (agent_dest / "AGENT.md").is_file()
    # a file the toolkit never installed stays and is not tracked
    assert (skill_dest / "mine.txt").read_text(encoding="utf-8") == "user file"
    assert {project_root / p for p in new_files} == {
        skill_dest / "SKILL.md",
        skill_dest / "helper.py",
        agent_dest / "AGENT.md",
        project_root / ".claude" / "commands" / "bootstrap.md",
        project_root / ".claudeignore",
    }


@pytest.mark.parametrize("overwrite", [False, True], ids=["no-overwrite", "overwrite"])
def test_overlapping_toolkits(
    overwrite: bool, auto_isolated_workspace: WorkspaceRunContext
) -> None:
    """Two toolkits targeting the same .claudeignore path."""
    project_root = Path(auto_isolated_workspace.run_dir)
    variant = _ClaudeAgent()

    toolkit_a = make_mock_toolkit(toolkit_name="toolkit-a")
    toolkit_b_dir = Path("repo") / "toolkit-b"
    meta_dir = toolkit_b_dir / ".claude-plugin"
    meta_dir.mkdir(parents=True)
    (meta_dir / "plugin.json").write_text(
        json.dumps({"name": "toolkit-b", "version": "1.0.0", "description": "Toolkit B"}),
        encoding="utf-8",
    )
    (toolkit_b_dir / ".claudeignore").write_text("node_modules/\n", encoding="utf-8")
    rules_dir = toolkit_b_dir / "rules"
    rules_dir.mkdir(parents=True)
    (rules_dir / "style.md").write_text(
        "---\ndescription: Style rule\n---\n# Style\nBe consistent.", encoding="utf-8"
    )

    actions_a, _ = _plan_toolkit_install(toolkit_a, variant, project_root, "toolkit-a")
    _execute_install(
        actions_a,
        toolkit_info=make_mock_toolkit_info("toolkit-a", "1.0.0"),
        agent_name="claude",
        project_root=project_root,
    )
    idx = load_toolkits_index()
    a_ignore_hash = idx["toolkit-a"]["files"][".claudeignore"]["sha3_256"]

    actions_b, _ = _plan_toolkit_install(
        toolkit_b_dir, variant, project_root, "toolkit-b", overwrite=overwrite
    )
    _execute_install(
        actions_b,
        toolkit_info=make_mock_toolkit_info("toolkit-b", "1.0.0"),
        agent_name="claude",
        project_root=project_root,
    )
    idx = load_toolkits_index()

    assert idx["toolkit-a"]["files"][".claudeignore"]["sha3_256"] == a_ignore_hash
    disk_hash = hashlib.sha3_256((project_root / ".claudeignore").read_bytes()).hexdigest()

    if overwrite:
        b_ignore_hash = idx["toolkit-b"]["files"][".claudeignore"]["sha3_256"]
        assert disk_hash == b_ignore_hash
        assert b_ignore_hash != a_ignore_hash
        assert idx["toolkit-b"]["installed_at"] > idx["toolkit-a"]["installed_at"]
    else:
        assert disk_hash == a_ignore_hash
        assert ".claudeignore" not in idx["toolkit-b"]["files"]
        assert any("style" in p for p in idx["toolkit-b"]["files"])


def test_update_keeps_files_another_toolkit_installed(
    auto_isolated_workspace: WorkspaceRunContext,
) -> None:
    project_root = Path(auto_isolated_workspace.run_dir)
    variant = _ClaudeAgent()
    toolkit_a = make_mock_toolkit(toolkit_name="toolkit-a")
    make_mock_toolkit(toolkit_name="toolkit-b")

    _install_toolkit("toolkit-a", toolkit_a.parent, variant, project_root)
    _install_toolkit("toolkit-b", toolkit_a.parent, variant, project_root, overwrite=True)
    # the new version of toolkit-a drops the ignore file toolkit-b also installed
    (toolkit_a / ".claudeignore").unlink()
    _install_toolkit("toolkit-a", toolkit_a.parent, variant, project_root, overwrite=True)
    idx = load_toolkits_index()

    assert (project_root / ".claudeignore").is_file()
    assert ".claudeignore" not in idx["toolkit-a"]["files"]
    assert ".claudeignore" in idx["toolkit-b"]["files"]


def test_resolve_agent_from_init_index(capsys: pytest.CaptureFixture[str]) -> None:
    """_resolve_agent uses agent from init toolkit index, falls through without it."""
    project_root = Path.cwd()
    settings_dir = project_root / ".dlt"
    os.makedirs(settings_dir, exist_ok=True)
    index_path = settings_dir / ".toolkits"

    with open(index_path, "w", encoding="utf-8") as f:
        yaml.dump({"init": {"version": "1.0.0", "agent": "cursor"}}, f)
    agent = _resolve_agent(None, project_root)
    assert agent.name == "cursor"

    with open(index_path, "w", encoding="utf-8") as f:
        yaml.dump({"init": {"version": "1.0.0"}}, f)
    with (
        patch.dict(os.environ, {}, clear=True),
        patch("dlt._workspace.cli.dlthub.ai.agents.home_dir", return_value=None),
        pytest.raises(CliCommandException),
    ):
        _resolve_agent(None, project_root)


@pytest.mark.parametrize(
    ("global_markers", "offered", "answer"),
    [
        ([".claude", ".codex"], ["claude", "codex"], "codex"),
        ([], ["claude", "codex", "cortex", "cursor"], "cortex"),
    ],
    ids=["several-detected", "none-detected"],
)
def test_resolve_agent_asks_in_terminal(
    global_markers: List[str],
    offered: List[str],
    answer: str,
    environment: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The user picks from the detected agents, or from all of them when none is detected."""
    fake_home = Path("home")
    fake_home.mkdir()
    for m in global_markers:
        (fake_home / m).mkdir()
    monkeypatch.setattr("dlt._workspace.cli.dlthub.ai.agents.home_dir", lambda: fake_home)
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr(sys.stdout, "isatty", lambda: True)

    with patch("click.prompt", return_value=answer) as prompt:
        assert _resolve_agent(None, Path.cwd()).name == answer
    assert list(prompt.call_args.kwargs["type"].choices) == offered


@pytest.mark.parametrize(
    ("stdin_tty", "stdout_tty", "auto_yes"),
    [(False, True, False), (True, False, False), (True, True, True)],
    ids=["no-stdin", "captured-output", "auto-yes"],
)
def test_resolve_agent_raises_when_it_cannot_ask(
    stdin_tty: bool,
    stdout_tty: bool,
    auto_yes: bool,
    environment: Any,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("dlt._workspace.cli.dlthub.ai.agents.home_dir", lambda: None)
    monkeypatch.setattr(sys.stdin, "isatty", lambda: stdin_tty)
    monkeypatch.setattr(sys.stdout, "isatty", lambda: stdout_tty)
    monkeypatch.setattr(fmt, "ALWAYS_CONFIRM", auto_yes)

    with pytest.raises(CliCommandException):
        _resolve_agent(None, Path.cwd())
    assert "Use --agent to specify one of: claude, codex, cortex, cursor" in capsys.readouterr().out


def test_ai_secrets_update_fragment_creates_new(capsys: pytest.CaptureFixture[str]) -> None:
    secrets_file = Path("secrets.toml")
    fragment = '[destination.bigquery]\nproject_id = "my-project"\n'
    ai_secrets_update_fragment_command(fragment=fragment, path=str(secrets_file))
    output = capsys.readouterr().out
    assert "**********" in output
    assert "my-project" not in output
    content = secrets_file.read_text(encoding="utf-8")
    assert "my-project" in content


def test_ai_secrets_update_fragment_merges_existing(capsys: pytest.CaptureFixture[str]) -> None:
    secrets_file = Path("secrets.toml")
    secrets_file.write_text('[sources.my_source]\napi_key = "existing-key"\n', encoding="utf-8")
    fragment = '[destination.postgres]\npassword = "pg-pass"\n'
    ai_secrets_update_fragment_command(fragment=fragment, path=str(secrets_file))
    content = secrets_file.read_text(encoding="utf-8")
    assert "existing-key" in content
    assert "pg-pass" in content


def test_ai_secrets_update_fragment_invalid_toml() -> None:
    secrets_file = Path("secrets.toml")
    with pytest.raises(CliCommandException):
        ai_secrets_update_fragment_command(
            fragment="this is [not valid toml", path=str(secrets_file)
        )


def test_ai_secrets_update_fragment_multiline(capsys: pytest.CaptureFixture[str]) -> None:
    """Multiline TOML fragment with real newlines (bash heredoc style)."""
    secrets_file = Path("secrets.toml")
    fragment = (
        "[destination.postgres.credentials]\n"
        'host = "localhost"\n'
        "port = 5432\n"
        'database = "analytics"\n'
        'username = "loader"\n'
        'password = "secret-pw"\n'
    )
    ai_secrets_update_fragment_command(fragment=fragment, path=str(secrets_file))
    content = secrets_file.read_text(encoding="utf-8")
    assert "localhost" in content
    assert "5432" in content or "port" in content
    assert "analytics" in content
    assert "loader" in content
    assert "secret-pw" in content
    output = capsys.readouterr().out
    assert "secret-pw" not in output


def test_ai_secrets_update_fragment_escaped_newlines(capsys: pytest.CaptureFixture[str]) -> None:
    """Fragment with literal \\n characters (PowerShell backtick-n produces this)."""
    secrets_file = Path("secrets.toml")
    fragment = '[sources.stripe]\napi_key = "sk-test-xxxxxxxxxxxx"\n'
    ai_secrets_update_fragment_command(fragment=fragment, path=str(secrets_file))
    content = secrets_file.read_text(encoding="utf-8")
    assert "sk-test-xxxxxxxxxxxx" in content
    assert "[sources.stripe]" in content


def test_ai_secrets_update_fragment_single_line(capsys: pytest.CaptureFixture[str]) -> None:
    """Single-line fragment with section and key on one TOML inline."""
    secrets_file = Path("secrets.toml")
    fragment = '[sources.github]\napi_key = "ghp_xxxxxxxxxxxx"\n'
    ai_secrets_update_fragment_command(fragment=fragment, path=str(secrets_file))
    content = secrets_file.read_text(encoding="utf-8")
    assert "ghp_xxxxxxxxxxxx" in content


def test_ai_secrets_update_fragment_escaped_newlines_single_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    r"""Literal \n (two chars) is converted to real newlines for cross-platform compat."""
    secrets_file = Path("secrets.toml")
    fragment = r'[sources.stripe]\napi_key = "sk-test-xxxxxxxxxxxx"'
    ai_secrets_update_fragment_command(fragment=fragment, path=str(secrets_file))
    content = secrets_file.read_text(encoding="utf-8")
    assert "sk-test-xxxxxxxxxxxx" in content
    assert "[sources.stripe]" in content


def test_ai_secrets_update_fragment_with_path(capsys: pytest.CaptureFixture[str]) -> None:
    """update-fragment writes to the exact file specified by --path."""
    target = Path(".dlt/prod.secrets.toml")
    fragment = '[sources.my_api]\ntoken = "secret-prod-token"\n'
    ai_secrets_update_fragment_command(fragment=fragment, path=str(target))
    assert target.is_file()
    content = target.read_text(encoding="utf-8")
    assert "secret-prod-token" in content


def test_ai_secrets_roundtrip(capsys: pytest.CaptureFixture[str]) -> None:
    """Write via update-fragment, then read back via view-redacted."""
    custom = Path(".dlt/staging.secrets.toml")
    fragment = '[destination.postgres]\npassword = "staging-pw"\n'
    ai_secrets_update_fragment_command(fragment=fragment, path=str(custom))
    capsys.readouterr()

    ai_secrets_view_redacted_command(path=str(custom))
    output = capsys.readouterr().out
    assert "staging-pw" not in output
    assert "[destination.postgres]" in output
    assert "***" in output


def test_toolkit_list(capsys: pytest.CaptureFixture[str]) -> None:
    """ai_toolkit_list_command lists toolkits with descriptions."""
    base = make_mock_workbench()
    with patch("dlt._workspace.cli.dlthub.ai.commands.fetch_workbench_base", return_value=base):
        ai_toolkit_list_command(location="mock://repo", branch=None)
    output = capsys.readouterr().out
    assert "Available toolkits:" in output
    assert "Installed toolkits:" not in output
    assert "rest-api-pipeline" in output
    assert "REST API source pipeline toolkit" in output
    assert "sql-database" in output
    assert "SQL database source toolkit" in output
    assert "init" in output
    assert "Init toolkit" in output
    assert "bootstrap" not in output


def test_toolkit_info(capsys: pytest.CaptureFixture[str]) -> None:
    """ai_toolkit_info_command shows toolkit components."""
    base = make_mock_workbench()
    with patch("dlt._workspace.cli.dlthub.ai.utils.fetch_workbench_base", return_value=base):
        ai_toolkit_info_command(name="rest-api-pipeline", location="mock://repo", branch=None)
    output = capsys.readouterr().out
    assert "rest-api-pipeline" in output
    assert "REST API source pipeline toolkit" in output
    assert "Use find-source skill to start!" in output
    assert "Dependencies:" not in output
    assert "Skills:" in output
    assert "find-source" in output
    assert "Commands:" in output
    assert "bootstrap" in output
    assert "Rules:" in output
    assert "coding" in output
    assert "MCP servers:" in output
    assert "dlt-workspace-mcp" in output
    assert ".claudeignore" in output


def test_toolkit_info_lists_agents(capsys: pytest.CaptureFixture[str]) -> None:
    """ai_toolkit_info_command shows the agents a toolkit carries."""
    toolkit_dir = make_mock_toolkit()
    with patch(
        "dlt._workspace.cli.dlthub.ai.utils.fetch_workbench_base", return_value=toolkit_dir.parent
    ):
        ai_toolkit_info_command(name="test-toolkit", location="mock://repo", branch=None)
    output = capsys.readouterr().out
    assert "Agents:" in output
    assert "find-crash" in output
    assert "Test agent used by the toolkit install tests." in output


def test_toolkit_info_lists_mcp_features(capsys: pytest.CaptureFixture[str]) -> None:
    """ai_toolkit_info_command shows the feature groups a toolkit adds to the servers of others."""
    toolkit_dir = make_mock_toolkit(mcp_features=PLATFORM_FEATURES)
    with patch(
        "dlt._workspace.cli.dlthub.ai.utils.fetch_workbench_base", return_value=toolkit_dir.parent
    ):
        ai_toolkit_info_command(name="test-toolkit", location="mock://repo", branch=None)
    output = capsys.readouterr().out
    assert "MCP servers:" not in output
    assert "MCP feature groups:" in output
    assert "dlt-workspace-mcp" in output and "+dlthub.jobs, +dlthub.logs" in output


def test_toolkit_info_names_skills_and_agents_by_folder() -> None:
    """A SKILL.md or AGENT.md without `name` takes its folder name, not the file stem."""
    toolkit_dir = make_mock_toolkit()
    for folder, md in (
        ("skills/quiet-skill", "SKILL.md"),
        (f"{DLTHUB_AGENTS_DIR}/quiet-agent", "AGENT.md"),
    ):
        (toolkit_dir / folder).mkdir()
        (toolkit_dir / folder / md).write_text(
            "---\ndescription: No name.\n---\n", encoding="utf-8"
        )
    with patch(
        "dlt._workspace.cli.dlthub.ai.utils.fetch_workbench_base", return_value=toolkit_dir.parent
    ):
        info = fetch_workbench_toolkit_info("test-toolkit", "mock://repo", None)
    assert info is not None
    assert [s["name"] for s in info["skills"]] == ["find-source", "quiet-skill"]
    assert [a["name"] for a in info["agents"]] == ["find-crash", "quiet-agent"]


def test_toolkit_info_not_found(capsys: pytest.CaptureFixture[str]) -> None:
    """ai_toolkit_info_command warns on missing toolkit."""
    base = make_mock_workbench()
    with patch("dlt._workspace.cli.dlthub.ai.utils.fetch_workbench_base", return_value=base):
        ai_toolkit_info_command(name="nonexistent", location="mock://repo", branch=None)
    output = capsys.readouterr().out
    assert "not found" in output.lower()


def test_toolkit_index_lifecycle(
    capsys: pytest.CaptureFixture[str], auto_isolated_workspace: WorkspaceRunContext
) -> None:
    """Full lifecycle: install, same-version skip, version-mismatch hint, overwrite,
    zero-file install keeps old date, and dependency tracking."""
    project_root = Path(auto_isolated_workspace.run_dir)
    location = MOCK_WORKBENCH_LOCATION
    make_versioned_workbench(version="1.0.0")

    # 1. First install
    ai_toolkit_install_command(name="my-toolkit", agent="claude", location=location)
    out = capsys.readouterr().out
    assert "item(s) installed" in out
    idx = load_toolkits_index()
    assert "my-toolkit" in idx
    assert idx["my-toolkit"]["version"] == "1.0.0"
    assert "installed_at" in idx["my-toolkit"]
    assert idx["my-toolkit"]["agent"] == "claude"
    assert idx["my-toolkit"]["description"] == "Test toolkit"
    assert idx["my-toolkit"]["tags"] == ["testing", "dlt"]
    assert "files" in idx["my-toolkit"]
    assert isinstance(idx["my-toolkit"]["files"], dict)
    assert len(idx["my-toolkit"]["files"]) > 0
    first_date = idx["my-toolkit"]["installed_at"]
    assert "init" in idx
    assert "files" in idx["init"]
    assert idx["init"]["version"] == "1.0.0"
    assert idx["init"]["agent"] == "claude"
    assert idx["init"]["description"] == "Init toolkit"

    # 2. Reinstall same version — early return "already installed"
    ai_toolkit_install_command(name="my-toolkit", agent="claude", location=location)
    out = capsys.readouterr().out
    assert "already installed" in out
    idx = load_toolkits_index()
    assert idx["my-toolkit"]["installed_at"] == first_date

    # 3. Bump remote version — reinstall without overwrite
    base2 = make_versioned_workbench(version="2.0.0")
    ai_toolkit_install_command(name="my-toolkit", agent="claude", location=location)
    out = capsys.readouterr().out
    assert "Use --overwrite to update" in out
    idx = load_toolkits_index()
    assert idx["my-toolkit"]["version"] == "1.0.0"
    assert idx["my-toolkit"]["installed_at"] == first_date

    # 4. Overwrite install with new version
    ai_toolkit_install_command(name="my-toolkit", agent="claude", location=location, overwrite=True)
    out = capsys.readouterr().out
    assert "item(s) installed" in out
    idx = load_toolkits_index()
    assert idx["my-toolkit"]["version"] == "2.0.0"
    assert idx["my-toolkit"]["installed_at"] != first_date
    assert idx["my-toolkit"]["agent"] == "claude"

    # 5. Install where all files conflict (0 written) — index NOT updated
    overwrite_date = idx["my-toolkit"]["installed_at"]
    variant = _ClaudeAgent()
    actions, _ = _plan_toolkit_install(base2 / "my-toolkit", variant, project_root, "my-toolkit")
    assert all(a.conflict for a in actions)
    installed, _ = _execute_install(
        actions, toolkit_info=make_mock_toolkit_info("my-toolkit", "3.0.0")
    )
    assert installed == 0
    idx = load_toolkits_index()
    assert idx["my-toolkit"]["version"] == "2.0.0"
    assert idx["my-toolkit"]["installed_at"] == overwrite_date


def test_install_stores_workflow_entry_skill(capsys: pytest.CaptureFixture[str]) -> None:
    """workflow_entry_skill from toolkit.json is stored in the index after install."""
    make_mock_workbench()
    ai_toolkit_install_command(
        name="rest-api-pipeline", agent="claude", location=MOCK_WORKBENCH_LOCATION
    )

    out = capsys.readouterr().out
    assert "Use find-source skill to start!" in out

    idx = load_toolkits_index()
    assert "rest-api-pipeline" in idx
    assert idx["rest-api-pipeline"]["workflow_entry_skill"] == "find-source"
    assert not idx["init"].get("workflow_entry_skill")


def test_fetch_workbench_base_checks_out_only_the_workbench() -> None:
    # use a folder in the auto isolated workspace, `test_storage` would wipe the cwd
    repo_storage = FileStorage(os.path.abspath("repo"), makedirs=True)
    repo_storage.create_folder(AI_WORKBENCH_BASE_DIR)
    with patch("dlt.common.libs.git.get_fresh_repo_files", return_value=repo_storage) as fetch:
        base = fetch_workbench_base("https://github.com/dlt-hub/dlthub-ai-harness.git", None)

    assert fetch.call_args.kwargs["path"] == AI_WORKBENCH_BASE_DIR
    assert base == Path(repo_storage.make_full_path(AI_WORKBENCH_BASE_DIR))
