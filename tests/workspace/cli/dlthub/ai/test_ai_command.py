import json
import os
import shutil
import sys
from pathlib import Path
from typing import Any, List, Optional
from unittest.mock import patch

import pytest
from pytest_console_scripts import ScriptRunner

from dlt.common.configuration.container import Container
from dlt.common.configuration.specs.pluggable_run_context import PluggableRunContext
from dlt.version import __version__ as dlt_version

from dlt._workspace._workspace_context import WorkspaceRunContext
from dlt._workspace.cli.exceptions import CliCommandException
from dlt._workspace.cli.dlthub.ai.agents import AI_AGENTS, _CodexAgent, _CortexAgent
from dlt._workspace.cli.dlthub.ai.commands import (
    ai_status_command,
    ai_init_command,
    ai_mcp_install_command,
    ai_rules_command,
    ai_secrets_list_command,
    ai_secrets_update_fragment_command,
    ai_secrets_view_redacted_command,
    ai_toolkit_info_command,
    ai_toolkit_install_command,
    ai_toolkit_list_command,
)
from dlt._workspace.cli.dlthub.ai.utils import (
    AI_WORKBENCH_BASE_DIR,
    build_toolkits_dependency_map,
    fetch_ai_status,
    load_toolkits_index,
    resolve_harness_source,
    resolve_toolkit_dependencies,
    fetch_workbench_toolkits,
)
from dlt._workspace.cli._urls import DEFAULT_AI_WORKBENCH_BRANCH, DEFAULT_AI_WORKBENCH_REPO

from tests.workspace.cli.dlthub.ai.utils import (
    AGENT_NAMES,
    INSTALLABLE_TOOLKITS,
    KNOWN_TOOLKITS,
    MOCK_WORKBENCH_LOCATION,
    assert_toolkit_install,
    make_mock_workbench,
    workbench_repo,  # noqa: F401 (session-scoped fixture)
)
from tests.workspace.cli.utils import add_installed_verified_source
from tests.workspace.utils import isolated_workspace


def test_ai_status_no_toolkits(capsys: pytest.CaptureFixture[str]) -> None:
    """ai info with empty workspace shows version, warns about init and toolkits."""
    with isolated_workspace("empty"):
        ai_status_command()

    out = capsys.readouterr().out
    assert dlt_version in out
    assert "not yet initialized" in out.lower()
    assert "dlthub ai init" in out.lower()
    assert "no toolkit" in out.lower()
    assert "verified sources" not in out.lower()


def test_ai_status_lists_verified_sources(capsys: pytest.CaptureFixture[str]) -> None:
    with isolated_workspace("empty"):
        add_installed_verified_source("jira", version="2.0.0")
        add_installed_verified_source("pipedrive")
        ai_status_command()

    out = capsys.readouterr().out
    assert "Installed verified sources:" in out
    assert "  jira 2.0.0\n" in out
    assert "  pipedrive a1b2c3d (2026-11-20)\n" in out


@pytest.mark.parametrize(
    "profile, expected_line, environment",
    (
        pytest.param(None, "Active profile: dev (local)", None, id="default-profile"),
        pytest.param("tests", "Active profile: tests (local)", None, id="local-profile"),
        pytest.param(
            "prod", "Active profile: prod (remote, environment prod)", "prod", id="remote-profile"
        ),
    ),
)
def test_ai_status_shows_active_profile(
    capsys: pytest.CaptureFixture[str],
    profile: Optional[str],
    expected_line: str,
    environment: Optional[str],
) -> None:
    """ai status shows the active profile and warns when it is a remote one."""
    with isolated_workspace("empty", profile=profile) as ctx:
        status = fetch_ai_status(Path(ctx.run_dir))
        ai_status_command()

    assert status["profile"] == (profile or "dev")
    assert status.get("profile_environment") == environment
    assert ("remote_profile_active" in status["warnings"]) is (environment is not None)

    out = capsys.readouterr().out
    assert expected_line in out
    assert ("A remote profile is active" in out) is (environment is not None)


def test_ai_status_with_toolkits(capsys: pytest.CaptureFixture[str]) -> None:
    """ai info after install shows agent and toolkit with entry skill, no init."""
    make_mock_workbench()
    # create config.toml so workspace is "initialized"
    Path(".dlt", "config.toml").write_text("[runtime]\n", encoding="utf-8")

    ai_toolkit_install_command(
        name="rest-api-pipeline", agent="claude", location=MOCK_WORKBENCH_LOCATION
    )
    capsys.readouterr()  # discard install output
    ai_status_command()

    out = capsys.readouterr().out
    assert "Agent: claude" in out
    assert "not initialized" not in out.lower()
    assert "run dlthub ai init" not in out.lower()

    if sys.version_info < (3, 10):
        # fastmcp requires Python >=3.10, so the MCP warning must appear
        assert "mcp server cannot be started" in out.lower()
        assert "fastmcp" in out.lower(), "MCP warning should suggest fastmcp dependency"
    else:
        assert "mcp server cannot be started" not in out.lower()
    assert "rest-api-pipeline" in out
    assert "find-source" in out
    # init toolkit should not be listed
    assert "\n  init" not in out
    assert "no toolkit" not in out.lower()


@pytest.mark.skipif(sys.version_info < (3, 10), reason="fastmcp requires Python >=3.10")
def test_ai_init_warns_mcp(capsys: pytest.CaptureFixture[str]) -> None:
    """ai_init_command shows MCP warning when MCP server cannot start."""
    make_mock_workbench()

    def raise_mcp(*_a: Any, **_kw: Any) -> None:
        raise RuntimeError("fastmcp not installed")

    with patch("dlt._workspace.mcp.server.WorkspaceMCP", side_effect=raise_mcp):
        ai_init_command(agent="claude", location=MOCK_WORKBENCH_LOCATION)

    out = capsys.readouterr().out
    assert "mcp server cannot be started" in out.lower()
    assert "dlthub ai status" in out.lower()


def _update_toolkit_json(base: Path, toolkit: str, **fields: Any) -> None:
    toolkit_json = base / toolkit / ".claude-plugin" / "toolkit.json"
    meta = json.loads(toolkit_json.read_text(encoding="utf-8")) if toolkit_json.exists() else {}
    meta.update(fields)
    toolkit_json.write_text(json.dumps(meta), encoding="utf-8")


def test_toolkit_visibility(
    capsys: pytest.CaptureFixture[str], auto_isolated_workspace: WorkspaceRunContext
) -> None:
    """Hidden toolkits, dependencies and components stay out unless `--see-all`."""
    project_root = Path(auto_isolated_workspace.run_dir)
    location = MOCK_WORKBENCH_LOCATION
    base = make_mock_workbench()
    _update_toolkit_json(base, "sql-database", agents={"exclude": ["cortex"]})
    (base / "sql-database" / "rules").mkdir()
    (base / "sql-database" / "rules" / "sql.md").write_text("# SQL\nUse sql.", encoding="utf-8")
    _update_toolkit_json(
        base,
        "rest-api-pipeline",
        dependencies=["init", "sql-database"],
        components={"skills/find-source": {"agents": {"include": ["claude"]}}},
    )

    # the list shows what the agent can install
    ai_toolkit_list_command(location=location, agent="cortex")
    out = capsys.readouterr().out
    assert "Showing what dlt can install for cortex" in out
    assert "sql-database" not in out
    assert "rest-api-pipeline" in out
    ai_toolkit_list_command(location=location, agent="cortex", see_all=True)
    assert "sql-database" in capsys.readouterr().out
    ai_toolkit_list_command(location=location, agent="claude")
    assert "sql-database" in capsys.readouterr().out

    # info leaves out hidden components and refuses a hidden toolkit
    ai_toolkit_info_command(name="rest-api-pipeline", location=location, agent="cortex")
    out = capsys.readouterr().out
    assert "Skills:" not in out and "Rules:" in out
    ai_toolkit_info_command(name="sql-database", location=location, agent="cortex")
    out = capsys.readouterr().out
    assert "not available for cortex" in out and "Rules:" not in out
    ai_toolkit_info_command(name="sql-database", location=location, agent="cortex", see_all=True)
    assert "Rules:" in capsys.readouterr().out

    # a hidden dependency is skipped, a hidden component is not installed
    ai_toolkit_install_command(name="rest-api-pipeline", agent="cortex", location=location)
    out = capsys.readouterr().out
    assert "Skipping dependency sql-database: it is not available for cortex" in out
    index = load_toolkits_index()
    assert "sql-database" not in index
    assert set(index) == {"init", "rest-api-pipeline"}
    assert not (project_root / ".cortex/skills/find-source").exists()
    assert (project_root / ".cortex/rules/rest-api-pipeline-coding.md").is_file()

    # a hidden toolkit needs --see-all
    with pytest.raises(CliCommandException):
        ai_toolkit_install_command(name="sql-database", agent="cortex", location=location)
    assert "not available for cortex" in capsys.readouterr().out
    ai_toolkit_install_command(name="sql-database", agent="cortex", location=location, see_all=True)
    assert load_toolkits_index()["sql-database"]["see_all"] is True

    # an update without --see-all keeps what --see-all installed
    ai_toolkit_install_command(
        name="sql-database", agent="cortex", location=location, overwrite=True
    )
    assert load_toolkits_index()["sql-database"]["see_all"] is True


def test_toolkit_list_with_several_agents_detected(
    capsys: pytest.CaptureFixture[str], environment: Any
) -> None:
    """With several detected agents, the list shows every toolkit and asks for --agent."""
    environment.update({"CLAUDECODE": "1", "CURSOR_AGENT": "1"})
    make_mock_workbench()
    ai_toolkit_list_command(location=MOCK_WORKBENCH_LOCATION)
    out = capsys.readouterr().out
    assert "dlt detected several AI coding agents (claude, cursor)" in out
    assert "sql-database" in out


def _make_toolkit(base: Path, name: str, dependencies: List[str], **toolkit_json: Any) -> None:
    meta_dir = base / name / ".claude-plugin"
    meta_dir.mkdir(parents=True)
    (meta_dir / "plugin.json").write_text(
        json.dumps({"name": name, "version": "1.0.0", "description": name}), encoding="utf-8"
    )
    (meta_dir / "toolkit.json").write_text(
        json.dumps({"dependencies": dependencies, **toolkit_json}), encoding="utf-8"
    )
    (base / name / "rules").mkdir()
    (base / name / "rules" / "rule.md").write_text("# %s\nrule" % name, encoding="utf-8")


def test_ai_init_installs_init_dependencies(capsys: pytest.CaptureFixture[str]) -> None:
    """ai init installs the toolkits that init depends on and skips the hidden ones."""
    base = make_mock_workbench()
    _make_toolkit(base, "local-workspace", [], listed=False)
    _make_toolkit(base, "not-for-claude", [], agents={"exclude": ["claude"]})
    _update_toolkit_json(base, "init", dependencies=["local-workspace", "not-for-claude"])

    ai_init_command(agent="claude", location=MOCK_WORKBENCH_LOCATION)
    out = capsys.readouterr().out
    assert set(load_toolkits_index()) == {"init", "local-workspace"}
    assert "Skipping dependency not-for-claude: it is not available for claude" in out
    # the dependencies of init do not count as a first toolkit
    assert "install your first toolkit" in out

    # init is already installed: no readiness checks and no hints
    with patch("dlt._workspace.cli.dlthub.ai.commands.fetch_ai_status") as fetch_status:
        ai_init_command(agent="claude", location=MOCK_WORKBENCH_LOCATION)
    fetch_status.assert_not_called()
    out = capsys.readouterr().out
    assert "Toolkit init 1.0.0 is already installed." in out
    assert "install your first toolkit" not in out


def test_toolkits_reuse_recorded_harness_location(capsys: pytest.CaptureFixture[str]) -> None:
    """The harness location and branch given last to any command are the defaults of the next
    ones. An empty value resets them."""
    base = make_mock_workbench()
    harness_location = os.path.abspath(MOCK_WORKBENCH_LOCATION)
    ai_init_command(agent="claude", location=MOCK_WORKBENCH_LOCATION)
    assert resolve_harness_source() == (harness_location, DEFAULT_AI_WORKBENCH_BRANCH)
    assert "location" not in load_toolkits_index()["init"]

    # no location: the recorded one, which is the mock harness
    ai_toolkit_install_command(name="rest-api-pipeline", agent="claude")
    assert harness_location in capsys.readouterr().out

    def fetch_base(location: str, branch: Optional[str]) -> Path:
        return base

    with patch(
        "dlt._workspace.cli.dlthub.ai.commands.fetch_workbench_base", side_effect=fetch_base
    ) as fetch:
        # a branch given to an install of an installed toolkit is recorded too
        ai_toolkit_install_command(name="rest-api-pipeline", agent="claude", branch="feat")
        ai_toolkit_list_command()
        assert fetch.call_args.args == (harness_location, "feat")

        # a tag or a commit is used once and the recorded branch stays
        with patch("dlt.common.libs.git.is_head_detached", return_value=True):
            ai_toolkit_list_command(branch="v1.0")
            assert fetch.call_args.args == (harness_location, "v1.0")
            assert resolve_harness_source() == (harness_location, "feat")
            # with a new location, only the location is recorded
            ai_toolkit_list_command(location="https://example.com/fork.git", branch="v1.0")
            assert resolve_harness_source() == (
                "https://example.com/fork.git",
                DEFAULT_AI_WORKBENCH_BRANCH,
            )

        # a reset given to a list sticks
        ai_toolkit_list_command(location="")
        ai_toolkit_list_command()
        assert fetch.call_args.args == (DEFAULT_AI_WORKBENCH_REPO, DEFAULT_AI_WORKBENCH_BRANCH)
    assert resolve_harness_source() == (DEFAULT_AI_WORKBENCH_REPO, DEFAULT_AI_WORKBENCH_BRANCH)


def test_toolkit_visibility_nested_dependencies(capsys: pytest.CaptureFixture[str]) -> None:
    """A hidden dependency is skipped with everything only it needs, at any depth."""
    base = make_mock_workbench()
    _make_toolkit(base, "app", ["mid"])
    _make_toolkit(base, "mid", ["hidden", "other-leaf", "shared"])
    _make_toolkit(base, "hidden", ["leaf", "shared"], agents={"exclude": ["cortex"]})
    _make_toolkit(base, "leaf", [])
    _make_toolkit(base, "other-leaf", [])
    _make_toolkit(base, "shared", [])

    ai_toolkit_install_command(name="app", agent="cortex", location=MOCK_WORKBENCH_LOCATION)
    out = capsys.readouterr().out
    # `shared` is needed by `hidden` but also by `mid`, so it stays
    assert set(load_toolkits_index()) == {"app", "mid", "other-leaf", "shared"}
    assert "Skipping dependency hidden: it is not available for cortex" in out
    # visible, but only the hidden toolkit needs it
    assert (
        "Skipping dependency leaf: only toolkits that are not available for cortex need it" in out
    )
    assert "Skipping dependency shared" not in out

    # --see-all also installs the hidden dependencies
    ai_toolkit_install_command(
        name="app", agent="cortex", location=MOCK_WORKBENCH_LOCATION, see_all=True
    )
    index = load_toolkits_index()
    assert set(index) == {"app", "mid", "other-leaf", "shared", "hidden", "leaf"}
    assert index["hidden"]["see_all"] is True


def _write_skill(base: Path, toolkit: str, skill: str, body: str) -> None:
    skill_dir = base / toolkit / "skills" / skill
    skill_dir.mkdir(parents=True, exist_ok=True)
    (skill_dir / "SKILL.md").write_text(
        "---\nname: %s\ndescription: d\n---\n%s\n" % (skill, body), encoding="utf-8"
    )


def test_upgrade_moves_skill_into_new_dependency(
    auto_isolated_workspace: WorkspaceRunContext,
) -> None:
    """A new version of a toolkit moves a skill into a dependency it did not have. The upgrade with
    --overwrite keeps the skill: the dependency takes it over, and the upgraded toolkit does not
    remove it as stale. Without --overwrite nothing is taken over."""
    project_root = Path(auto_isolated_workspace.run_dir)
    skill_file = ".claude/skills/moved/SKILL.md"
    base = make_mock_workbench()
    _make_toolkit(base, "platform", [])
    _write_skill(base, "platform", "moved", "v1")
    ai_toolkit_install_command(name="platform", agent="claude", location=MOCK_WORKBENCH_LOCATION)
    assert skill_file in load_toolkits_index()["platform"]["files"]

    # the next version ships the skill in a new dependency
    _make_toolkit(base, "destination", [])
    shutil.rmtree(base / "platform" / "skills")
    _write_skill(base, "destination", "moved", "v2")
    _update_toolkit_json(base, "platform", dependencies=["destination"])

    ai_toolkit_install_command(
        name="platform", agent="claude", location=MOCK_WORKBENCH_LOCATION, overwrite=True
    )

    assert "v2" in (project_root / skill_file).read_text(encoding="utf-8")
    index = load_toolkits_index()
    assert skill_file in index["destination"]["files"]
    assert skill_file not in index["platform"]["files"]


def test_new_dependency_takes_over_nothing_without_overwrite(
    auto_isolated_workspace: WorkspaceRunContext,
) -> None:
    """A dependency installed without --overwrite skips the files that exist, as before."""
    project_root = Path(auto_isolated_workspace.run_dir)
    skill_file = ".claude/skills/moved/SKILL.md"
    base = make_mock_workbench()
    _make_toolkit(base, "platform", [])
    _write_skill(base, "platform", "moved", "v1")
    ai_toolkit_install_command(name="platform", agent="claude", location=MOCK_WORKBENCH_LOCATION)
    _make_toolkit(base, "destination", [])
    _write_skill(base, "destination", "moved", "v2")
    _update_toolkit_json(base, "platform", dependencies=["destination"])

    ai_toolkit_install_command(name="platform", agent="claude", location=MOCK_WORKBENCH_LOCATION)

    assert "v1" in (project_root / skill_file).read_text(encoding="utf-8")
    index = load_toolkits_index()
    assert skill_file in index["platform"]["files"]
    assert skill_file not in index["destination"].get("files", {})


def test_cortex_install(
    capsys: pytest.CaptureFixture[str],
    _snowflake_home: Path,
    auto_isolated_workspace: WorkspaceRunContext,
) -> None:
    """Cortex gets skills, rule files, a CORTEX.md section and both MCP configs."""
    project_root = Path(auto_isolated_workspace.run_dir)
    location = MOCK_WORKBENCH_LOCATION
    make_mock_workbench()
    ai_init_command(agent="cortex", location=location)
    out = capsys.readouterr().out
    assert "Start a new session" in out
    ai_toolkit_install_command(name="rest-api-pipeline", agent="cortex", location=location)
    out = capsys.readouterr().out
    # each MCP config gets its own line, relative to the workspace when it is in the workspace
    for mcp_path in (os.path.join(".cortex", "mcp.json"), _snowflake_home / "cortex/mcp.json"):
        assert "+ mcp dlt-workspace-mcp -> %s" % mcp_path in out

    assert (project_root / ".cortex/skills/find-source/SKILL.md").is_file()
    assert (project_root / ".cortex/commands/bootstrap.md").is_file()
    assert (project_root / ".cortex/rules/init-base.md").is_file()
    # cortex has no ignore file
    assert not (project_root / ".claudeignore").exists()
    assert not list(project_root.glob(".*ignore"))

    cortex_md = (project_root / "CORTEX.md").read_text(encoding="utf-8")
    assert cortex_md.startswith(_CortexAgent.RULES_HEADING + "\n")
    # all installed rule files in sorted order, headings demoted, no frontmatter
    assert cortex_md.index("## Base") < cortex_md.index("## Coding")
    assert "description:" not in cortex_md

    index = load_toolkits_index()
    assert index["rest-api-pipeline"]["agent"] == "cortex"
    assert "CORTEX.md" not in index["rest-api-pipeline"]["files"]
    assert_toolkit_install(project_root, "rest-api-pipeline", "cortex")
    for mcp_path in (project_root / ".cortex/mcp.json", _snowflake_home / "cortex" / "mcp.json"):
        servers = json.loads(mcp_path.read_text(encoding="utf-8"))["mcpServers"]
        assert servers["dlt-workspace-mcp"]["type"] == "stdio"

    # the next install rewrites the section from the rule files and keeps the user's text
    (project_root / "CORTEX.md").write_text("# Mine\nkeep\n\n" + cortex_md, encoding="utf-8")
    (project_root / ".cortex/rules/init-base.md").unlink()
    capsys.readouterr()
    ai_toolkit_install_command(
        name="rest-api-pipeline", agent="cortex", location=location, overwrite=True
    )
    assert "~ rule CORTEX.md" in capsys.readouterr().out
    updated = (project_root / "CORTEX.md").read_text(encoding="utf-8")
    assert updated.startswith("# Mine\nkeep\n\n" + _CortexAgent.RULES_HEADING)
    assert updated.count(_CortexAgent.RULES_HEADING) == 1
    assert "## Coding" in updated
    assert "## Base" not in updated
    # an install that leaves CORTEX.md as it is does not report it
    ai_toolkit_install_command(
        name="rest-api-pipeline", agent="cortex", location=location, overwrite=True
    )
    assert "CORTEX.md" not in capsys.readouterr().out

    # `ai mcp install` writes the project and the user config
    user_mcp = _snowflake_home / "cortex" / "mcp.json"
    user_mcp.unlink()
    ai_mcp_install_command(agent="cortex", name="dlt-workspace-mcp")
    out = capsys.readouterr().out
    assert "already configured in %s" % os.path.join(".cortex", "mcp.json") in out
    assert "Installed MCP server dlt-workspace-mcp in %s" % user_mcp in out
    server = json.loads(user_mcp.read_text(encoding="utf-8"))["mcpServers"]["dlt-workspace-mcp"]
    assert server["type"] == "stdio"


def test_codex_install(
    capsys: pytest.CaptureFixture[str], auto_isolated_workspace: WorkspaceRunContext
) -> None:
    """Codex gets rules as skills and a session start hook that lists them, never AGENTS.md."""
    project_root = Path(auto_isolated_workspace.run_dir)
    make_mock_workbench()
    ai_init_command(agent="codex", location=MOCK_WORKBENCH_LOCATION)
    out = capsys.readouterr().out
    assert "+ hook SessionStart -> %s" % os.path.join(".codex", "hooks.json") in out
    assert "/hooks" in out
    ai_toolkit_install_command(
        name="rest-api-pipeline", agent="codex", location=MOCK_WORKBENCH_LOCATION
    )
    # the hook is already there
    assert "+ hook" not in capsys.readouterr().out
    assert not (project_root / "AGENTS.md").exists()
    hooks = json.loads((project_root / ".codex/hooks.json").read_text(encoding="utf-8"))
    assert hooks["hooks"]["SessionStart"] == [_CodexAgent.RULES_HOOK]
    assert ".codex/hooks.json" not in load_toolkits_index()["init"]["files"]

    # the hook command prints links to the rule skills of every installed toolkit
    ai_rules_command()
    out = capsys.readouterr().out
    assert out.startswith(_CodexAgent.RULES_INTRO)
    assert "- `init-base`: .agents/skills/init-base/SKILL.md" in out
    assert "- `rest-api-pipeline-coding`: " in out
    # agents that read rule files get no session context
    ai_rules_command(agent="claude")
    assert capsys.readouterr().out == ""


def test_ai_secrets_list_workspace(capsys: pytest.CaptureFixture[str]) -> None:
    """In workspace context, lists project-scoped secrets.toml paths, profile first."""
    os.makedirs(".dlt", exist_ok=True)
    Path(".dlt/secrets.toml").write_text('[sources]\nkey = "val"\n', encoding="utf-8")
    Path(".dlt/dev.secrets.toml").write_text('[sources]\nkey = "dev"\n', encoding="utf-8")

    ai_secrets_list_command()
    output = capsys.readouterr().out
    assert "Secret file locations:" in output
    assert "dev.secrets.toml" in output
    assert "profile: dev" in output
    assert "secrets.toml" in output
    assert "global" not in output.lower()
    assert "not found" not in output.lower()
    lines = output.strip().splitlines()
    secret_lines = [line.strip() for line in lines if "secrets.toml" in line]
    assert len(secret_lines) >= 2
    assert "dev.secrets.toml" in secret_lines[0]


def test_ai_secrets_view_redacted(capsys: pytest.CaptureFixture[str]) -> None:
    secrets_file = Path("secrets.toml")
    secrets_file.write_text(
        '[sources.my_source]\napi_key = "sk-12345"\npassword = "hunter2"\n',
        encoding="utf-8",
    )
    ai_secrets_view_redacted_command(path=str(secrets_file))
    output = capsys.readouterr().out
    assert "[sources.my_source]" in output
    assert "api_key" in output
    assert "password" in output
    assert "**********" in output
    assert "sk-12345" not in output
    assert "hunter2" not in output


def test_ai_secrets_view_redacted_missing_file(capsys: pytest.CaptureFixture[str]) -> None:
    ai_secrets_view_redacted_command(path="nonexistent.toml")
    output = capsys.readouterr().out
    assert "not found" in output.lower()


def test_ai_secrets_view_redacted_unified(capsys: pytest.CaptureFixture[str]) -> None:
    """Without --path, shows the unified merged view from SecretsTomlProvider."""
    os.makedirs(".dlt", exist_ok=True)
    Path(".dlt/secrets.toml").write_text('[sources]\nkey = "val"\n', encoding="utf-8")
    Path(".dlt/dev.secrets.toml").write_text('[destination]\npw = "secret"\n', encoding="utf-8")
    Container()[PluggableRunContext].reload_providers()

    ai_secrets_view_redacted_command()
    output = capsys.readouterr().out
    assert "[sources]" in output
    assert "[destination]" in output
    assert "val" not in output
    assert "secret" not in output
    assert "***" in output


def test_ai_secrets_oss_context(legacy_workspace_context) -> None:
    """In OSS context (no profiles), update-fragment writes to given path."""
    target = ".dlt/secrets.toml"
    fragment = '[sources.oss]\nkey = "oss-value"\n'
    ai_secrets_update_fragment_command(fragment=fragment, path=target)
    assert Path(target).is_file()
    content = Path(target).read_text(encoding="utf-8")
    assert "oss-value" in content


def test_cli_secrets_update_fragment_multiline(script_runner: ScriptRunner) -> None:
    """CLI: multiline fragment with real newlines (POSIX shells)."""
    result = script_runner.run(
        [
            "dlthub",
            "ai",
            "secrets",
            "update-fragment",
            "--path",
            ".dlt/cli-test.secrets.toml",
            '[sources.stripe]\napi_key = "sk-cli-test"\n',
        ]
    )
    assert result.returncode == 0
    content = Path(".dlt/cli-test.secrets.toml").read_text(encoding="utf-8")
    assert "sk-cli-test" in content
    assert "[sources.stripe]" in content


def test_cli_secrets_update_fragment_escaped_newlines(script_runner: ScriptRunner) -> None:
    r"""CLI: literal \n (two chars) converted to real newlines (Windows compat)."""
    result = script_runner.run(
        [
            "dlthub",
            "ai",
            "secrets",
            "update-fragment",
            "--path",
            ".dlt/cli-escaped.secrets.toml",
            r'[sources.github]\napi_key = "ghp-escaped-test"',
        ]
    )
    assert result.returncode == 0
    content = Path(".dlt/cli-escaped.secrets.toml").read_text(encoding="utf-8")
    assert "ghp-escaped-test" in content
    assert "[sources.github]" in content


def test_cli_secrets_roundtrip(script_runner: ScriptRunner) -> None:
    """CLI: write via update-fragment, read via view-redacted."""
    custom = ".dlt/cli-roundtrip.secrets.toml"
    result = script_runner.run(
        [
            "dlthub",
            "ai",
            "secrets",
            "update-fragment",
            "--path",
            custom,
            '[destination.postgres.credentials]\nhost = "localhost"\npassword = "secret-pw"\n',
        ]
    )
    assert result.returncode == 0

    result = script_runner.run(["dlthub", "ai", "secrets", "view-redacted", "--path", custom])
    assert result.returncode == 0
    assert "secret-pw" not in result.stdout
    assert "[destination.postgres.credentials]" in result.stdout
    assert "***" in result.stdout


@pytest.mark.parametrize(
    "workspace_type",
    ["empty", "legacy"],
    ids=["dlthub-workspace", "oss"],
)
def test_user_session_e2e(
    workspace_type: str,
    workbench_repo: str,
    script_runner: ScriptRunner,
) -> None:
    """End-to-end user session: status, init, list, install all, list installed."""
    required = "WorkspaceRunContext" if workspace_type == "empty" else "RunContext"
    with isolated_workspace(workspace_type, required=required):
        location_args = ["--location", workbench_repo]

        # 1. ai status — fresh workspace has warnings
        result = script_runner.run(["dlthub", "ai", "status"])
        assert result.returncode == 0
        if workspace_type == "empty":
            assert "not yet initialized" in result.stdout.lower()
        assert "no toolkit" in result.stdout.lower()

        # 2. dlt ai init
        result = script_runner.run(["dlthub", "ai", "init", "--agent", "claude"] + location_args)
        assert result.returncode == 0
        assert "item(s) installed" in result.stdout

        # 3. ai toolkit list — discover available toolkits
        result = script_runner.run(["dlthub", "ai", "toolkit", "list"] + location_args)
        assert result.returncode == 0
        assert "Available toolkits:" in result.stdout
        for name in KNOWN_TOOLKITS:
            assert name in result.stdout

        # 4. install all installable toolkits
        base = Path(workbench_repo) / AI_WORKBENCH_BASE_DIR
        available, _ = fetch_workbench_toolkits(base, listed_only=True, agent_name="claude")
        installable = [name for name in available if name != "init"]

        for toolkit_name in installable:
            result = script_runner.run(
                ["dlthub", "ai", "toolkit", "install", toolkit_name, "--agent", "claude"]
                + location_args
            )
            assert result.returncode == 0, "install %s failed: %s" % (toolkit_name, result.stderr)

        # 5. ai toolkit list again — shows installed toolkits
        result = script_runner.run(["dlthub", "ai", "toolkit", "list"] + location_args)
        assert result.returncode == 0
        assert "Installed toolkits:" in result.stdout
        for toolkit_name in installable:
            assert toolkit_name in result.stdout

        # 6. verify index and installed files
        project_root = Path.cwd()
        assert_toolkit_install(project_root, "init", "claude")
        for toolkit_name in installable:
            assert_toolkit_install(project_root, toolkit_name, "claude")


def test_toolkit_list_workbench(workbench_repo: str, capsys: pytest.CaptureFixture[str]) -> None:
    """List toolkits from the real workbench repo."""
    ai_toolkit_list_command(location=workbench_repo, branch=None)
    output = capsys.readouterr().out
    assert "Available toolkits:" in output
    for name in KNOWN_TOOLKITS:
        assert name in output
    assert "init" in output


@pytest.mark.parametrize("toolkit_name", KNOWN_TOOLKITS)
def test_toolkit_info_workbench(
    toolkit_name: str, workbench_repo: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Info for each real toolkit shows its name."""
    ai_toolkit_info_command(name=toolkit_name, location=workbench_repo, branch=None)
    output = capsys.readouterr().out
    assert toolkit_name in output


@pytest.mark.parametrize("agent_name", AGENT_NAMES)
@pytest.mark.parametrize("toolkit_name", INSTALLABLE_TOOLKITS)
def test_toolkit_install_workbench(
    toolkit_name: str,
    agent_name: str,
    workbench_repo: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Install one toolkit for one agent, validate index, files, hashes."""
    project_root = Path.cwd()
    ai_toolkit_install_command(
        name=toolkit_name,
        agent=agent_name,
        location=workbench_repo,
        branch=None,
    )

    output = capsys.readouterr().out
    assert "item(s) installed" in output

    entry = assert_toolkit_install(project_root, toolkit_name, agent_name)
    if wes := entry.get("workflow_entry_skill"):
        assert wes in output, "entry skill %s should appear in output" % wes

    # init is always installed as a dependency
    assert_toolkit_install(project_root, "init", agent_name)


@pytest.mark.parametrize("agent_name", AGENT_NAMES)
def test_init_workbench(
    agent_name: str, workbench_repo: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Run ai init for each agent, validate index, files, hashes."""
    project_root = Path.cwd()
    ai_init_command(
        agent=agent_name,
        location=workbench_repo,
        branch=None,
    )

    output = capsys.readouterr().out
    assert "item(s) installed" in output
    assert_toolkit_install(project_root, "init", agent_name)


@pytest.mark.parametrize("agent_name", AGENT_NAMES)
def test_toolkit_install_overwrite_workbench(
    agent_name: str, workbench_repo: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Install, skip, overwrite flow for each agent against real repo."""
    project_root = Path.cwd()

    ai_toolkit_install_command(
        name="rest-api-pipeline",
        agent=agent_name,
        location=workbench_repo,
        branch=None,
    )
    first_output = capsys.readouterr().out
    assert "already exists" not in first_output
    assert_toolkit_install(project_root, "rest-api-pipeline", agent_name)

    ai_toolkit_install_command(
        name="rest-api-pipeline",
        agent=agent_name,
        location=workbench_repo,
        branch=None,
    )
    skip_output = capsys.readouterr().out
    assert "already installed" in skip_output

    ai_toolkit_install_command(
        name="rest-api-pipeline",
        agent=agent_name,
        location=workbench_repo,
        branch=None,
        overwrite=True,
    )
    overwrite_output = capsys.readouterr().out
    assert "already exists" not in overwrite_output
    assert "item(s) installed" in overwrite_output
    assert_toolkit_install(project_root, "rest-api-pipeline", agent_name)


def test_dependency_map_workbench(workbench_repo: str) -> None:
    """Listed workflow toolkits depend on init, except the toolkits that init itself depends on."""
    repo_root = Path(workbench_repo)
    base = repo_root / AI_WORKBENCH_BASE_DIR
    toolkits, _ = fetch_workbench_toolkits(base)
    dep_map = build_toolkits_dependency_map(toolkits)
    for name in KNOWN_TOOLKITS:
        assert name in dep_map, "%s missing from workbench" % name
    init_deps = resolve_toolkit_dependencies("init", dep_map)
    assert "init" not in init_deps

    listed_toolkits, _ = fetch_workbench_toolkits(base, listed_only=True)
    for name in listed_toolkits:
        # dlthub-setup installs dlt[hub] that init requires, so it cannot depend on init
        if name in ("init", "dlthub-setup") or name in init_deps:
            continue
        resolved = resolve_toolkit_dependencies(name, dep_map)
        assert "init" in resolved, "%s should depend on init" % name


def test_toolkit_info_entry_skill_workbench(
    workbench_repo: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """toolkit info shows entry skill for real toolkits."""
    ai_toolkit_info_command(name="rest-api-pipeline", location=workbench_repo, branch=None)
    output = capsys.readouterr().out
    assert "Use find-source skill to start!" in output
    assert "Dependencies:" not in output


@pytest.mark.parametrize("agent_name", AGENT_NAMES)
def test_toolkit_install_all_together_workbench(
    agent_name: str, workbench_repo: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Install all listed toolkits into one project, validate each."""
    project_root = Path.cwd()

    # get available toolkits from the workbench (same source as list command)
    available, _ = fetch_workbench_toolkits(
        Path(workbench_repo) / AI_WORKBENCH_BASE_DIR, listed_only=True, agent_name=agent_name
    )
    installable = [name for name in available if name != "init"]

    # hardcoded list must be a subset of what the workbench actually provides
    assert set(INSTALLABLE_TOOLKITS) <= set(
        installable
    ), "INSTALLABLE_TOOLKITS has entries not in workbench: %s" % (
        set(INSTALLABLE_TOOLKITS) - set(installable)
    )

    for toolkit_name in installable:
        ai_toolkit_install_command(
            name=toolkit_name,
            agent=agent_name,
            location=workbench_repo,
            branch=None,
        )
        capsys.readouterr()

    idx = load_toolkits_index()
    for toolkit_name in installable:
        assert toolkit_name in idx, "toolkit %s not in index after install" % toolkit_name
        assert_toolkit_install(project_root, toolkit_name, agent_name)
    assert_toolkit_install(project_root, "init", agent_name)


@pytest.mark.parametrize("agent_name", AGENT_NAMES)
def test_init_autodetect_workbench(
    agent_name: str,
    workbench_repo: str,
    environment: Any,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """ai_init_command(agent=None) auto-detects agent via global marker."""
    project_root = Path.cwd()

    # plant exactly one agent's global marker in a fake home
    fake_home = Path("fake_home")
    fake_home.mkdir()
    marker = AI_AGENTS[agent_name]._GLOBAL_MARKER
    (fake_home / marker).mkdir()
    monkeypatch.setattr("dlt._workspace.cli.dlthub.ai.agents.home_dir", lambda: fake_home)

    ai_init_command(
        agent=None,
        location=workbench_repo,
        branch=None,
    )

    output = capsys.readouterr().out
    assert "item(s) installed" in output
    assert agent_name in output
    assert_toolkit_install(project_root, "init", agent_name)
