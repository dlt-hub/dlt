import io
import json
import os
import re
import subprocess
import sys
from contextlib import nullcontext
from pathlib import Path
from typing import Any, ContextManager, Dict, List, Literal, Set, Tuple, get_args
from unittest.mock import patch

import pytest
import tomlkit
from packaging.requirements import Requirement
from packaging.version import Version

import dlt

from dlt._workspace.deployment.launchers import (
    AGENT_LOOP_GROUP_PREFIX,
    LAUNCHER_AGENT,
    LAUNCHER_DASHBOARD,
    LAUNCHER_JOB,
    LAUNCHER_MARIMO,
    LAUNCHER_MCP,
    LAUNCHER_MODULE,
    LAUNCHER_STREAMLIT,
    LOOP_CLAUDE_AGENT_SDK,
    LOOP_PYDANTIC_AI,
    agent_loop_group,
)
from dlt._workspace.cli.dlthub._init_command import init_dlthub_workspace
from dlt._workspace.cli.dlthub.utils import fetch_init_plan
from dlt._workspace.deployment.manifest import default_dashboard_job
from dlt._workspace.deployment.requirements import (
    DLTHUB_CLIENT_PKG_NAME,
    DLTHUB_PKG_NAME,
    MAIN_GROUP,
    PRE_TRACKING_DLT_INSTALL_SPEC,
    REQUIREMENTS_ENGINE_VERSION,
    WorkspaceRequirementsError,
    dlt_extra_specs,
    build_agent_loop_groups,
    build_dashboard_group,
    build_launcher_requirements,
    default_requirements_manifest,
    export_workspace_requirements,
    export_workspace_requirements_with_warnings,
    get_dlt_requirement_spec,
    get_pkg_install_spec,
    load_requirements,
    migrate_requirements,
    plan_dependency_changes,
    python_version,
    render_pyproject,
    save_requirements,
    _add_transitive_names,
    _collect_package_names,
    _prune_resolved_groups,
    _prune_specs,
)
from dlt._workspace.deployment.typing import (
    DASHBOARD_JOB_REF,
    TInstallMode,
    TInstallSpec,
    TWorkspaceRequirementsManifest,
)

from tests.workspace.utils import isolated_workspace


_SHUTIL_WHICH = "dlt._workspace.deployment.requirements.shutil.which"
_RUN_UV = "dlt._workspace.deployment.requirements.run_uv"
_BUILD_LAUNCHERS = "dlt._workspace.deployment.requirements.build_launcher_requirements"
UV_WORKSPACE_CASE = "deps_uv_workspace"
"""A uv workspace whose member `workspace` is a dlt workspace, with the lock at the root."""
_DLTHUB = dlt_extra_specs("hub")["dlthub"]
_S3_NAMES = ["botocore", "s3fs"]

TDepsSource = Literal[
    "requirements-declared",
    "requirements-resolved",
    "pyproject-declared",
    "pyproject-resolved",
]
"""Workspace deps taken as declared, or resolved by uv: pip compile or uv.lock."""


def _get_names(specs: List[str]) -> List[str]:
    # a universal lock pins a package once per python version range, e.g. `packaging`
    return sorted({Requirement(s).name for s in specs})


def _run_uv_lock(run_dir: str) -> None:
    """Generate uv.lock inside an isolated workspace copy."""
    subprocess.run(["uv", "lock"], cwd=run_dir, check=True, capture_output=True)


# this checkout of dlt, so extras resolve with the bounds under test rather than PyPI's
_DLT_CHECKOUT_SPEC = f"dlt @ {Path(dlt.__file__).parents[1].as_uri()}"


def _run_uv_compile(specs: List[str], tmp_path: Path) -> subprocess.CompletedProcess[str]:
    """Resolve `specs` together the way the runtime installs a run's requirements."""
    requirements = tmp_path / "requirements.in"
    requirements.write_text("".join(f"{s}\n" for s in specs))
    return subprocess.run(
        [
            "uv",
            "pip",
            "compile",
            "--python-version",
            python_version(),
            "--no-header",
            requirements.name,
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )


def test_get_dlt_requirement_spec() -> None:
    spec = get_dlt_requirement_spec()
    req = Requirement(spec)
    assert req.name == "dlt"
    assert spec.startswith("dlt==") or spec.startswith("dlt @ ")


def test_empty_workspace_dlt_in_every_launcher() -> None:
    with isolated_workspace("deps_none") as ctx:
        result = export_workspace_requirements(Path(ctx.run_dir))
    assert result["engine_version"] == REQUIREMENTS_ENGINE_VERSION
    assert result["default_groups"] == [MAIN_GROUP]
    # main is empty — no dep files in the workspace
    assert result["groups"][MAIN_GROUP] == []
    # dlt got injected into every launcher entry (including dashboard)
    dlt_spec = get_dlt_requirement_spec()
    for launcher, specs in result["launcher_requirements"].items():
        assert dlt_spec in specs, f"dlt missing from {launcher!r}"


@pytest.mark.parametrize(
    "fixture_name, expected_user_groups",
    [
        (
            "deps_pyproject",
            {
                "main": ["packaging>=23.0", "tomlkit>=0.12"],
                "dev": ["pytest>=7.0"],
                "gpu": ["numpy>=1.24"],
            },
        ),
        ("deps_pyproject_minimal", {"main": ["requests>=2.0"]}),
    ],
    ids=["with-groups", "minimal"],
)
def test_pyproject_no_lock(fixture_name: str, expected_user_groups: Dict[str, List[str]]) -> None:
    with isolated_workspace(fixture_name) as ctx:
        result = export_workspace_requirements(Path(ctx.run_dir))
    assert result["engine_version"] == REQUIREMENTS_ENGINE_VERSION
    assert result["default_groups"] == [MAIN_GROUP]
    for name, specs in expected_user_groups.items():
        assert result["groups"][name] == specs
    assert DASHBOARD_JOB_REF in result["groups"]


def test_pyproject_with_lock_resolves_all_groups() -> None:
    with isolated_workspace("deps_pyproject") as ctx:
        _run_uv_lock(ctx.run_dir)
        result = export_workspace_requirements(Path(ctx.run_dir))

    groups = result["groups"]
    user_groups = {
        k: v
        for k, v in groups.items()
        if k != DASHBOARD_JOB_REF and not k.startswith(AGENT_LOOP_GROUP_PREFIX)
    }
    assert set(user_groups.keys()) == {"main", "dev", "gpu"}

    # every user spec must be pinned, and free of hashes / local paths
    for group, specs in user_groups.items():
        assert specs, f"group {group!r} is empty"
        for spec in specs:
            assert "==" in spec, f"unpinned spec in {group!r}: {spec}"
            assert "file://" not in spec, f"local path in {group!r}: {spec}"
            assert "sha256:" not in spec, f"hash leaked into {group!r}: {spec}"

    # named packages landed in the right groups
    main_names = {Requirement(s).name for s in groups["main"]}
    assert {"tomlkit", "packaging"}.issubset(main_names)

    dev_names = {Requirement(s).name for s in groups["dev"]}
    assert "pytest" in dev_names

    gpu_names = {Requirement(s).name for s in groups["gpu"]}
    assert "numpy" in gpu_names

    # the runtime installs a group on top of main: `packaging`, which pytest needs, is in main only
    assert "packaging" not in dev_names
    assert not (set(groups["dev"]) | set(groups["gpu"])) & set(groups["main"])


def test_pyproject_lock_out_of_sync_raises() -> None:
    with isolated_workspace("deps_pyproject") as ctx:
        # empty lockfile is guaranteed to be out of sync
        (Path(ctx.run_dir) / "uv.lock").write_text("")
        with pytest.raises(WorkspaceRequirementsError):
            export_workspace_requirements(Path(ctx.run_dir))


def test_stale_lock_raises_with_uv_frozen() -> None:
    """A lock that misses a dependency added after locking fails the export, also with
    `UV_FROZEN`. CI and Docker images set `UV_FROZEN` to skip the lock check."""
    with isolated_workspace("deps_pyproject") as ctx:
        root = Path(ctx.run_dir)
        _run_uv_lock(ctx.run_dir)
        pyproject = root / "pyproject.toml"
        doc = tomlkit.parse(pyproject.read_text(encoding="utf-8"))
        doc["project"]["dependencies"].append("six")  # type: ignore[index, union-attr, call-arg]
        pyproject.write_text(tomlkit.dumps(doc), encoding="utf-8")
        with patch.dict(os.environ, {"UV_FROZEN": "1"}):
            with pytest.raises(WorkspaceRequirementsError, match="lock --check"):
                export_workspace_requirements(root)


def _get_user_groups(groups: Dict[str, List[str]]) -> Dict[str, List[str]]:
    return {
        k: v
        for k, v in groups.items()
        if k != DASHBOARD_JOB_REF and not k.startswith(AGENT_LOOP_GROUP_PREFIX)
    }


def test_uv_workspace_member_exports_from_root_lock() -> None:
    """A dlt workspace that is a member of a uv workspace exports its own dependencies from the
    lock at the root, without the dependencies of the root project and of the other members."""
    with isolated_workspace(UV_WORKSPACE_CASE, workspace_subdir="workspace") as ctx:
        _run_uv_lock(os.path.dirname(ctx.run_dir))
        groups = _get_user_groups(export_workspace_requirements(Path(ctx.run_dir))["groups"])

    assert set(groups) == {MAIN_GROUP, "gpu", "all"}
    for group, specs in groups.items():
        assert specs and all("==" in spec for spec in specs), (group, specs)
    assert _get_names(groups[MAIN_GROUP]) == ["tomlkit"]
    assert _get_names(groups["gpu"]) == ["packaging"]
    # the lock resolves `include-group`
    assert _get_names(groups["all"]) == ["packaging", "six"]
    exported = {name for specs in groups.values() for name in _get_names(specs)}
    assert not exported & {"requests", "pytest", "shared"}


@pytest.mark.parametrize("uv", ["no-root-lock", "uv-missing", "old-uv"])
def test_uv_workspace_member_falls_back_to_declarations(uv: str) -> None:
    """Without the lock at the root, without uv, or with a uv that cannot tell the workspace, the
    member's dependencies are taken as declared."""
    context: ContextManager[Any] = nullcontext()
    if uv == "uv-missing":
        context = patch(_SHUTIL_WHICH, return_value=None)
    elif uv == "old-uv":
        context = patch(_RUN_UV, side_effect=WorkspaceRequirementsError("unknown command"))
    with isolated_workspace(UV_WORKSPACE_CASE, workspace_subdir="workspace") as ctx:
        if uv != "no-root-lock":
            _run_uv_lock(os.path.dirname(ctx.run_dir))
        with context:
            groups = _get_user_groups(export_workspace_requirements(Path(ctx.run_dir))["groups"])

    assert groups == {
        MAIN_GROUP: ["tomlkit>=0.12"],
        "gpu": ["packaging>=23.0"],
        # declarations do not resolve `include-group`
        "all": ["six"],
    }


def test_uv_workspace_member_depending_on_another_member_raises() -> None:
    """A dlt workspace that depends on a library member of its uv workspace cannot deploy: the
    deployment ships the dlt workspace only."""
    with isolated_workspace(UV_WORKSPACE_CASE, workspace_subdir="reporting") as ctx:
        _run_uv_lock(os.path.dirname(ctx.run_dir))
        with pytest.raises(WorkspaceRequirementsError, match="depends on other members") as exc:
            export_workspace_requirements(Path(ctx.run_dir))
    assert "shared" in str(exc.value)


@pytest.mark.parametrize(
    "fixture_name, required_names",
    [
        ("deps_requirements_txt", {"dlt", "requests", "pydantic"}),
        ("deps_requirements_in", {"dlt", "s3fs"}),
    ],
    ids=["txt", "in"],
)
def test_requirements_file_resolved_with_uv(fixture_name: str, required_names: Set[str]) -> None:
    with isolated_workspace(fixture_name) as ctx:
        result = export_workspace_requirements(Path(ctx.run_dir))

    user_group_names = [
        k
        for k in result["groups"]
        if k != DASHBOARD_JOB_REF and not k.startswith(AGENT_LOOP_GROUP_PREFIX)
    ]
    assert user_group_names == [MAIN_GROUP]
    specs = result["groups"][MAIN_GROUP]
    assert specs
    # every spec is pinned by uv pip compile --universal
    for spec in specs:
        assert "==" in spec, f"unpinned spec: {spec}"

    resolved_names = {Requirement(s).name for s in specs}
    assert required_names.issubset(resolved_names)


def test_requirements_txt_fallback_without_uv() -> None:
    with isolated_workspace("deps_requirements_txt") as ctx:
        with patch(_SHUTIL_WHICH, return_value=None):
            result = export_workspace_requirements(Path(ctx.run_dir))
    # parsed as authored (sorted, normalized through Requirement())
    assert result["groups"][MAIN_GROUP] == ["dlt>=1.0", "pydantic", "requests==2.31.0"]


def test_requirements_fallback_drops_flag_lines(tmp_path: Path) -> None:
    # marker so `isolated_workspace` is not needed — this targets the pure parser
    (tmp_path / ".dlt").mkdir()
    (tmp_path / ".dlt" / ".workspace").touch()
    (tmp_path / "requirements.txt").write_text(
        "# a leading comment\n"
        "\n"
        "-e .\n"
        "-r other.txt\n"
        "--index-url https://example.com/simple\n"
        "requests>=2.0  # inline comment\n"
        "pydantic \\\n"
        ">=2.0\n"
    )
    with patch(_SHUTIL_WHICH, return_value=None):
        result = export_workspace_requirements(tmp_path)
    # both real specs survive; flags/comments dropped; line-continuation joined
    assert result["groups"][MAIN_GROUP] == ["pydantic>=2.0", "requests>=2.0"]


def test_pyproject_with_lock_missing_uv_raises_friendly_error() -> None:
    with isolated_workspace("deps_pyproject") as ctx:
        _run_uv_lock(ctx.run_dir)
        with patch(_SHUTIL_WHICH, return_value=None):
            with pytest.raises(WorkspaceRequirementsError) as exc_info:
                export_workspace_requirements(Path(ctx.run_dir))
    message = str(exc_info.value)
    assert "astral.sh/uv/install" in message
    assert "docs.astral.sh/uv" in message


def test_output_is_json_serializable_and_deterministic() -> None:
    with isolated_workspace("deps_pyproject") as ctx:
        _run_uv_lock(ctx.run_dir)
        first = export_workspace_requirements(Path(ctx.run_dir))
        second = export_workspace_requirements(Path(ctx.run_dir))

    assert first == second
    # JSON round-trip must not lose anything
    assert json.loads(json.dumps(first)) == first
    # group keys sorted
    groups = first["groups"]
    assert list(groups.keys()) == sorted(groups.keys())
    # each group's specs sorted
    for specs in groups.values():
        assert specs == sorted(specs)


def test_export_default_groups_override() -> None:
    with isolated_workspace("deps_pyproject") as ctx:
        result = export_workspace_requirements(Path(ctx.run_dir), default_groups=["main", "gpu"])
    assert result["default_groups"] == ["main", "gpu"]
    # override does not affect the `groups` map itself
    assert "main" in result["groups"]
    assert "gpu" in result["groups"]


def test_save_load_roundtrip() -> None:
    with isolated_workspace("deps_pyproject") as ctx:
        original = export_workspace_requirements(Path(ctx.run_dir))

    buf = io.BytesIO()
    save_requirements(original, buf)
    buf.seek(0)
    restored = load_requirements(buf)

    assert restored == original
    assert restored["engine_version"] == REQUIREMENTS_ENGINE_VERSION
    assert restored["default_groups"] == [MAIN_GROUP]
    assert MAIN_GROUP in restored["groups"]


def test_migrate_requirements_same_version_is_noop() -> None:
    manifest = {
        "engine_version": REQUIREMENTS_ENGINE_VERSION,
        "default_groups": [MAIN_GROUP],
        "groups": {MAIN_GROUP: ["dlt==1.0.0"]},
    }
    result = migrate_requirements(
        manifest, REQUIREMENTS_ENGINE_VERSION, REQUIREMENTS_ENGINE_VERSION
    )
    assert result == manifest


def test_migrate_requirements_unknown_path_raises() -> None:
    with pytest.raises(ValueError, match="no requirements migration path"):
        migrate_requirements({}, 99, REQUIREMENTS_ENGINE_VERSION)


def test_migrate_requirements_v1_backfills_dlt_version() -> None:
    """Engine-1 manifests (no dlt_version) load as engine 2 with the 1.28.0 default."""
    data = json.dumps(
        {
            "engine_version": 1,
            "python_version": "3.11",
            "default_groups": [MAIN_GROUP],
            "groups": {MAIN_GROUP: ["dlt==1.0.0"]},
            "launcher_requirements": {},
        }
    ).encode("utf-8")
    manifest = load_requirements(io.BytesIO(data))
    assert manifest["engine_version"] == REQUIREMENTS_ENGINE_VERSION
    assert manifest["dlt_version"] == PRE_TRACKING_DLT_INSTALL_SPEC
    assert manifest["dlt_version"]["version"] == "1.28.0"


def test_load_unknown_engine_version_raises() -> None:
    data = json.dumps(
        {
            "engine_version": 99,
            "default_groups": [MAIN_GROUP],
            "groups": {MAIN_GROUP: ["dlt==1.0.0"]},
        }
    ).encode("utf-8")
    with pytest.raises(WorkspaceRequirementsError, match="migration path"):
        load_requirements(io.BytesIO(data))


def test_load_invalid_shape_raises_validation_error() -> None:
    # missing required `groups` field — other required fields present
    data = json.dumps(
        {
            "engine_version": REQUIREMENTS_ENGINE_VERSION,
            "python_version": python_version(),
            "default_groups": [MAIN_GROUP],
            "launcher_requirements": {"": []},
        }
    ).encode("utf-8")
    with pytest.raises(WorkspaceRequirementsError, match="invalid requirements manifest"):
        load_requirements(io.BytesIO(data))


def test_launcher_requirements_shape() -> None:
    lreq = build_launcher_requirements()
    assert set(lreq.keys()) == {
        LAUNCHER_JOB,
        LAUNCHER_MODULE,
        LAUNCHER_MARIMO,
        LAUNCHER_MCP,
        LAUNCHER_STREAMLIT,
        LAUNCHER_DASHBOARD,
        LAUNCHER_AGENT,
    }
    # every launcher but the agent gets dlthub within the bounds of dlt's hub extra
    for launcher, specs in lreq.items():
        assert (_DLTHUB in specs) is (launcher != LAUNCHER_AGENT)
        assert not {"dlt", "dlthub-client"} & set(_get_names(specs))
        assert specs == sorted(specs)
    # dlt itself is NOT in the bare launcher dict — it's injected conditionally
    # by export_workspace_requirements / default_requirements_manifest
    s3 = list(dlt_extra_specs("s3").values())
    for launcher in (LAUNCHER_JOB, LAUNCHER_MODULE):
        assert lreq[launcher] == sorted([*s3, _DLTHUB])
    # loop packages live in agent-loop-* groups, not here
    assert lreq[LAUNCHER_AGENT] == sorted(s3)
    assert _get_names(lreq[LAUNCHER_MARIMO]) == ["dlthub", "marimo", "uvicorn"]
    assert _get_names(lreq[LAUNCHER_MCP]) == ["dlthub", "fastmcp", "uvicorn"]
    assert _get_names(lreq[LAUNCHER_STREAMLIT]) == ["dlthub", "streamlit"]
    assert lreq[LAUNCHER_DASHBOARD] == [_DLTHUB]


def test_interactive_launchers_omit_artifact_storage_deps() -> None:
    lreq = build_launcher_requirements()
    for launcher in (LAUNCHER_MARIMO, LAUNCHER_MCP, LAUNCHER_STREAMLIT, LAUNCHER_DASHBOARD):
        assert not set(_S3_NAMES) & set(_get_names(lreq[launcher]))


def test_export_injects_dlt_when_absent_from_default_group() -> None:
    # deps_pyproject declares packaging+tomlkit in main; no dlt there
    with isolated_workspace("deps_pyproject") as ctx:
        result = export_workspace_requirements(Path(ctx.run_dir))
    dlt_spec = get_dlt_requirement_spec()
    for specs in result["launcher_requirements"].values():
        assert dlt_spec in specs


def test_export_skips_dlt_injection_when_present_in_default_group() -> None:
    # deps_requirements_txt fixture already lists dlt>=1.0 in main
    with isolated_workspace("deps_requirements_txt") as ctx:
        with patch(_SHUTIL_WHICH, return_value=None):
            result = export_workspace_requirements(Path(ctx.run_dir))
    for specs in result["launcher_requirements"].values():
        assert get_dlt_requirement_spec() not in specs


def test_dashboard_group_always_present() -> None:
    dashboard_specs = build_dashboard_group()
    # dashboard runner packages (marimo, pyarrow, ibis-framework) + dlt's s3 extra for artifacts
    assert _get_names(dashboard_specs) == sorted(
        ["ibis-framework", "marimo", "pyarrow"] + _S3_NAMES
    )
    assert set(dlt_extra_specs("parquet").values()) <= set(dashboard_specs)
    assert set(dlt_extra_specs("s3").values()) <= set(dashboard_specs)

    # present in every export path
    with isolated_workspace("deps_none") as ctx:
        result = export_workspace_requirements(Path(ctx.run_dir))
    assert result["groups"][DASHBOARD_JOB_REF] == dashboard_specs


def test_default_dashboard_job_declares_dashboard_group() -> None:
    job = default_dashboard_job()
    assert job["require"]["dependency_groups"] == [DASHBOARD_JOB_REF]
    # matches the group injected by export_workspace_requirements
    with isolated_workspace("deps_none") as ctx:
        result = export_workspace_requirements(Path(ctx.run_dir))
    for group in job["require"]["dependency_groups"]:
        assert group in result["groups"]


def test_default_requirements_manifest_shape() -> None:
    manifest = default_requirements_manifest()
    assert manifest["engine_version"] == REQUIREMENTS_ENGINE_VERSION
    # dlt version + source captured at export time
    assert manifest["dlt_version"] == get_pkg_install_spec("dlt")
    assert manifest["dlt_version"]["version"]
    assert manifest["default_groups"] == [MAIN_GROUP]
    # empty main + dashboard group + one group per built-in agent loop
    assert manifest["groups"] == {
        MAIN_GROUP: [],
        DASHBOARD_JOB_REF: build_dashboard_group(),
        **build_agent_loop_groups(),
    }
    # dlt injected into every launcher entry
    dlt_spec = get_dlt_requirement_spec()
    lreq = manifest["launcher_requirements"]
    for specs in lreq.values():
        assert dlt_spec in specs
        assert specs == sorted(specs)
    for launcher, specs in lreq.items():
        assert (_DLTHUB in specs) is (launcher != LAUNCHER_AGENT)
    # batch launchers carry dlt's s3 extra; interactive don't
    s3 = set(dlt_extra_specs("s3").values())
    assert s3 <= set(lreq[LAUNCHER_JOB])
    assert not s3 & set(lreq[LAUNCHER_MARIMO])
    # dashboard has dlthub + dlt (extras come from DASHBOARD_JOB_REF group)
    assert lreq[LAUNCHER_DASHBOARD] == sorted([_DLTHUB, dlt_spec])


def test_default_requirements_manifest_is_save_load_stable() -> None:
    original = default_requirements_manifest()
    buf = io.BytesIO()
    save_requirements(original, buf)
    buf.seek(0)
    assert load_requirements(buf) == original


@pytest.mark.parametrize(
    "spec",
    [
        "dlt",
        "dlt==1.14.0",
        "dlt>=1.0,<2.0",
        "dlt[hub]",
        "dlt[hub]==1.14.0",
        "dlt @ https://github.com/dlt-hub/dlt/archive/refs/heads/devel.zip",
        (
            "dlt[hub] @"
            " https://github.com/dlt-hub/dlt/archive/refs/heads/feat/workspace-manifest-concept.zip"
        ),
        "dlt[workspace,providers] @ https://example.com/dlt.zip",
        "  dlt[hub] @ https://example.com/dlt.zip  ",
    ],
)
def test_collect_package_names_recognizes_dlt_in_every_form(spec: str) -> None:
    assert "dlt" in _collect_package_names([spec])


@pytest.mark.parametrize(
    "spec, names, kept",
    [
        ("s3fs", {"s3fs"}, False),
        ("s3fs==2024.1", {"s3fs"}, False),
        ("ibis-framework[duckdb]", {"ibis-framework"}, False),
        ("ibis_framework>=12", {"ibis-framework"}, False),
        ('s3fs ; python_version > "3.8"', {"s3fs"}, False),
        ("Pandas", {"pandas"}, False),
        ("marimo", {"s3fs"}, True),
        ("croniter", set(), True),
        ("", {"s3fs"}, True),
        ("# comment", {"s3fs"}, True),
    ],
    ids=[
        "bare-name",
        "pinned",
        "extras",
        "underscore-separator",
        "marker",
        "case-insensitive",
        "no-match",
        "empty-set",
        "empty-line",
        "comment-line",
    ],
)
def test_prune_specs_normalization(spec: str, names: Set[str], kept: bool) -> None:
    assert _prune_specs([spec], names) == ([spec] if kept else [])


def test_prune_resolved_groups_keeps_differing_pins() -> None:
    """A resolved group drops only the lines that a default group has too, so its own pin wins."""
    main = [
        "anyio==4.0.0",
        "colorama==0.4.6 ; sys_platform == 'win32'",
        "typing-extensions==4.16.0 ; python_full_version < '3.15'",
        "-e ./packages/shared",
    ]
    groups = {
        "main": list(main),
        "dev": [
            "anyio==4.0.0",
            "colorama==0.4.6",
            "mypy==1.20.0",
            "typing-extensions==4.16.0",
            "-e ./packages/shared",
        ],
    }
    _prune_resolved_groups(groups, ["main"])
    assert groups["main"] == main
    assert groups["dev"] == ["colorama==0.4.6", "mypy==1.20.0", "typing-extensions==4.16.0"]


def test_export_keeps_workspace_deps_and_prunes_ours() -> None:
    loop_group = agent_loop_group(LOOP_PYDANTIC_AI)
    with isolated_workspace("deps_none") as ctx:
        Path(ctx.run_dir, "pyproject.toml").write_text(
            "[project]\n"
            'name = "deps-kept"\n'
            'version = "0.0.1"\n'
            'dependencies = ["s3fs==2023.6.0", "marimo==0.10.0"]\n'
            "\n"
            "[dependency-groups]\n"
            f'{loop_group} = ["pydantic-ai-slim==2.20.0"]\n'
        )
        result = export_workspace_requirements(Path(ctx.run_dir))
    groups = result["groups"]
    # the workspace's specs and groups are exported as declared, also below our floors
    assert groups[MAIN_GROUP] == ["marimo==0.10.0", "s3fs==2023.6.0"]
    assert groups[loop_group] == ["pydantic-ai-slim==2.20.0"]
    # ours are dropped where the workspace declares the package or one that installs it
    lreq = result["launcher_requirements"]
    for launcher in (LAUNCHER_JOB, LAUNCHER_MODULE, LAUNCHER_AGENT):
        assert not set(_S3_NAMES) & set(_get_names(lreq[launcher]))
    assert not {"marimo", "uvicorn"} & set(_get_names(lreq[LAUNCHER_MARIMO]))
    assert _get_names(groups[DASHBOARD_JOB_REF]) == ["ibis-framework", "pyarrow"]
    # a loop group the workspace does not declare is added as usual
    claude_group = agent_loop_group(LOOP_CLAUDE_AGENT_SDK)
    assert groups[claude_group] == build_agent_loop_groups()[claude_group]


def test_export_prunes_dashboard_group_with_normalized_names() -> None:
    with isolated_workspace("deps_none") as ctx:
        Path(ctx.run_dir, "requirements.txt").write_text(
            "ibis_framework>=12\nPandas\nnumpy>=1.24\n"
        )
        with patch(_SHUTIL_WHICH, return_value=None):
            result = export_workspace_requirements(Path(ctx.run_dir))
    dashboard = _get_names(result["groups"][DASHBOARD_JOB_REF])
    assert "ibis-framework" not in dashboard
    # rest of the synthesized group survives
    assert dashboard == sorted(["marimo", "pyarrow"] + _S3_NAMES)
    # launcher lists share none of these names — untouched except dlt injection
    dlt_spec = get_dlt_requirement_spec()
    assert result["launcher_requirements"][LAUNCHER_JOB] == sorted(
        [*dlt_extra_specs("s3").values(), _DLTHUB, dlt_spec]
    )


@pytest.mark.parametrize(
    "default_groups, pyarrow_pruned",
    [(None, False), (["main", "extras"], True)],
    ids=["main-only", "main-and-extras"],
)
def test_export_prunes_only_against_default_groups(
    default_groups: List[str], pyarrow_pruned: bool
) -> None:
    with isolated_workspace("deps_none") as ctx:
        Path(ctx.run_dir, "pyproject.toml").write_text(
            "[project]\n"
            'name = "deps-groups"\n'
            'version = "0.0.1"\n'
            'dependencies = ["requests>=2.0"]\n'
            "\n"
            "[dependency-groups]\n"
            'extras = ["pyarrow>=16.0.0"]\n'
        )
        result = export_workspace_requirements(Path(ctx.run_dir), default_groups=default_groups)
    dashboard = _get_names(result["groups"][DASHBOARD_JOB_REF])
    assert ("pyarrow" not in dashboard) is pyarrow_pruned
    # user groups are never modified by pruning
    assert result["groups"]["extras"] == ["pyarrow>=16.0.0"]


@pytest.mark.parametrize(
    "spec, expected",
    [
        ("dlt>=1.0", {"dlt"}),
        ("dlt[hub]==1.2", {"dlt", "dlt[hub]"}),
        ("dlt[Hub , providers]>=1.0", {"dlt", "dlt[hub]", "dlt[providers]"}),
        ("dlt[hub] @ https://example.com/dlt.zip", {"dlt", "dlt[hub]"}),
    ],
    ids=["no-extras", "single-extra", "multiple-extras-normalized", "extras-with-direct-ref"],
)
def test_collect_package_names_extras(spec: str, expected: Set[str]) -> None:
    assert _collect_package_names([spec]) == expected


def _export_with_deps(
    specs: List[str], source: TDepsSource
) -> Tuple[TWorkspaceRequirementsManifest, List[str]]:
    """Exports a workspace whose main dependencies are `specs`, read from `source`."""
    deps_file, resolve = source.split("-")
    with isolated_workspace("deps_none") as ctx:
        run_dir = Path(ctx.run_dir)
        if deps_file == "pyproject":
            deps = ", ".join(f'"{s}"' for s in specs)
            (run_dir / "pyproject.toml").write_text(
                '[project]\nname = "deps-case"\nversion = "0.0.1"\n'
                f'requires-python = ">={python_version()}"\ndependencies = [{deps}]\n'
            )
            if resolve == "resolved":
                _run_uv_lock(ctx.run_dir)
            return export_workspace_requirements_with_warnings(run_dir)
        (run_dir / "requirements.txt").write_text("".join(f"{s}\n" for s in specs))
        if resolve == "resolved":
            return export_workspace_requirements_with_warnings(run_dir)
        # without uv on PATH the requirements file is taken as declared
        with patch(_SHUTIL_WHICH, return_value=None):
            return export_workspace_requirements_with_warnings(run_dir)


@pytest.mark.parametrize(
    "main_lines, installed_mode, expected_version, warns",
    [
        (["dlt==1.32.0", "requests==2.32.0"], "editable", "1.32.0", True),
        (["dlt==1.33.0a3"], "editable", "1.33.0a3", False),
        (["-e {path}"], "editable", None, False),
        (["dlt @ {url}"], "path", None, False),
        (["dlt @ git+https://github.com/dlt-hub/dlt@abc"], "editable", None, True),
        (["dlt @ git+https://github.com/dlt-hub/dlt@abc"], "git", None, False),
        (["requests==2.32.0"], "editable", None, False),
    ],
    ids=[
        "other-pin",
        "same-pin",
        "editable-installed-path",
        "direct-ref-installed-path",
        "git-ref-elsewhere",
        "git-ref-installed",
        "no-dlt",
    ],
)
def test_get_deployed_dlt_spec(
    tmp_path: Path,
    main_lines: List[str],
    installed_mode: TInstallMode,
    expected_version: str,
    warns: bool,
) -> None:
    """A resolved requirements file decides the dlt that the deployment runs. `None` expects the
    installed dlt."""
    from dlt._workspace.deployment.requirements import _get_deployed_dlt_spec

    dlt_path = tmp_path / "dlt"
    installed: TInstallSpec = {
        "name": "dlt",
        "extras": [],
        "version": "1.33.0a3",
        "mode": installed_mode,
        "path": str(dlt_path),
        "git_url": "https://github.com/dlt-hub/dlt",
        "git_rev": "abc",
    }
    main = [line.format(path=dlt_path, url=dlt_path.as_uri()) for line in main_lines]
    deployed, warning = _get_deployed_dlt_spec(main, installed, tmp_path, "requirements.txt")
    if expected_version is None:
        assert deployed == installed
    else:
        assert deployed == {
            "name": "dlt",
            "extras": [],
            "version": expected_version,
            "mode": "pypi",
        }
    assert (warning is not None) is warns


def test_export_names_the_dlt_that_requirements_resolve() -> None:
    """With uv, `dlt_version` is the dlt that `requirements.txt` resolves, not the installed one."""
    result, warnings = _export_with_deps(["dlt==1.32.0"], "requirements-resolved")
    assert result["dlt_version"] == {
        "name": "dlt",
        "extras": [],
        "version": "1.32.0",
        "mode": "pypi",
    }
    assert len(warnings) == 1
    assert "resolves dlt 1.32.0" in warnings[0]
    # declared as written, the installed dlt stays
    result, warnings = _export_with_deps(["dlt==1.32.0"], "requirements-declared")
    assert result["dlt_version"] == get_pkg_install_spec("dlt")
    assert warnings == []


def _collect_keys(specs: List[str]) -> Set[str]:
    """Package names in `specs`, plus a `name[extra]` key per declared extra."""
    keys: Set[str] = set()
    for s in specs:
        req = Requirement(s)
        keys.add(req.name)
        keys.update(f"{req.name}[{extra}]" for extra in req.extras)
    return keys


def _get_spec_key(spec: str) -> str:
    """Name of a spec the export adds, `dlt[extra]` for a dlt extra."""
    req = Requirement(spec)
    return f"{req.name}[{','.join(sorted(req.extras))}]" if req.name == "dlt" else req.name


@pytest.mark.parametrize("source", get_args(TDepsSource))
@pytest.mark.parametrize(
    "specs, skipped, dlt_injected",
    [
        (["requests>=2.0"], set(), True),
        (["dlt>=1.0"], set(), False),
        (["dlt[hub]>=1.0"], {"dlthub"}, False),
        (["dlthub"], {"dlthub"}, True),
        (["dlthub-client"], set(), True),
        (["dlt[s3]>=1.0"], {"botocore", "s3fs"}, False),
        (["dlt[parquet]>=1.0"], {"pyarrow"}, False),
        (["botocore>=1.28"], {"botocore"}, True),
        (["s3fs>=2024.1"], {"botocore", "s3fs"}, True),
        (["dlt[hub,s3]>=1.0"], {"dlthub", "botocore", "s3fs"}, False),
        (["pydantic-ai>=2.45.0"], {"pydantic-ai-slim"}, True),
        (["marimo>=0.14.5"], {"marimo", "uvicorn"}, True),
        (
            [
                "ibis-framework>=12.0.0",
                "streamlit>=1.50.0",
                "claude-agent-sdk>=0.2.126",
                "pydantic-ai-slim>=2.45.0",
            ],
            {"ibis-framework", "streamlit", "claude-agent-sdk", "pydantic-ai-slim"},
            True,
        ),
    ],
    ids=[
        "unrelated",
        "plain-dlt",
        "dlt-hub-extra",
        "dlthub-alone",
        "dlthub-client-alone",
        "dlt-s3-extra",
        "dlt-parquet-extra",
        "botocore-alone",
        "s3fs-with-botocore",
        "dlt-hub-and-s3-extras",
        "pydantic-ai-meta-package",
        "marimo-with-uvicorn",
        "floored-packages-direct",
    ],
)
def test_export_skips_specs_the_workspace_declares(
    specs: List[str], skipped: Set[str], dlt_injected: bool, source: TDepsSource
) -> None:
    result, _ = _export_with_deps(specs, source)
    main = result["groups"][MAIN_GROUP]
    # uv-resolved sources pin every spec and flatten extras, declared ones keep them unchanged
    declared = source.endswith("-declared")
    assert not declared or all(s in main for s in specs)
    assert declared or all("==" in s and not Requirement(s).extras for s in main)

    # a resolved main also lists transitive packages, which skip our spec for them as well
    main_keys = _collect_keys(main)
    built = {
        **build_launcher_requirements(),
        DASHBOARD_JOB_REF: build_dashboard_group(),
        **build_agent_loop_groups(),
    }
    exported = {**result["groups"], **result["launcher_requirements"]}
    dlt_spec = get_dlt_requirement_spec()
    for name, ours in built.items():
        expected = [s for s in ours if _get_spec_key(s) not in skipped | main_keys]
        assert [s for s in exported[name] if s != dlt_spec] == expected, name
    for launcher_specs in result["launcher_requirements"].values():
        assert (dlt_spec in launcher_specs) is dlt_injected


@pytest.mark.parametrize(
    "names, added",
    [
        # the hub extra installs dlthub-client on python 3.11 and newer
        (
            {"dlt", "dlt[hub]"},
            {"dlthub", "dlthub-client"} if sys.version_info >= (3, 11) else {"dlthub"},
        ),
        ({"dlt", "dlt[s3]"}, {"botocore", "s3fs"}),
        ({"dlt", "dlt[not-an-extra]"}, set()),
        ({"s3fs"}, {"botocore"}),
        ({"pydantic-ai"}, {"pydantic-ai-slim"}),
        ({"marimo"}, {"uvicorn"}),
        ({"dlt"}, set()),
    ],
    ids=[
        "dlt-hub-extra",
        "dlt-s3-extra",
        "unknown-dlt-extra",
        "s3fs",
        "pydantic-ai",
        "marimo",
        "plain-dlt",
    ],
)
def test_add_transitive_names(names: Set[str], added: Set[str]) -> None:
    expanded = set(names)
    _add_transitive_names(expanded)
    assert expanded - names == added


def test_export_scaffolded_workspace_prunes_all_launcher_specs() -> None:
    """A `dlthub init` workspace declares every launcher dep except streamlit."""
    with isolated_workspace("deps_none") as ctx:
        plan = fetch_init_plan(ctx.run_dir, dependencies="pyproject")
        init_dlthub_workspace(plan)
        result = export_workspace_requirements(Path(ctx.run_dir))
    for launcher, specs in result["launcher_requirements"].items():
        if launcher == LAUNCHER_STREAMLIT:
            assert _get_names(specs) == ["streamlit"]
        else:
            assert specs == [], f"{launcher!r} not fully pruned: {specs}"
    assert result["groups"][DASHBOARD_JOB_REF] == []


def test_export_prunes_marker_guarded_specs() -> None:
    """Marker-guarded user specs count toward the prune set — name-level only."""
    with isolated_workspace("deps_none") as ctx:
        Path(ctx.run_dir, "requirements.txt").write_text('s3fs ; python_version >= "3.8"\n')
        with patch(_SHUTIL_WHICH, return_value=None):
            result = export_workspace_requirements(Path(ctx.run_dir))
    assert "s3fs" not in _get_names(result["launcher_requirements"][LAUNCHER_JOB])
    assert "s3fs" not in _get_names(result["groups"][DASHBOARD_JOB_REF])


def _get_added_specs() -> List[str]:
    return [
        *(s for specs in build_launcher_requirements().values() for s in specs),
        *build_dashboard_group(),
        *(s for specs in build_agent_loop_groups().values() for s in specs),
    ]


def test_added_specs_have_lower_bounds() -> None:
    # an unbounded spec lets a conflict walk the resolver back to an ancient release. the dlt
    # extra is bounded by whichever dlt resolves
    unbounded = []
    for s in _get_added_specs():
        req = Requirement(s)
        if req.name == "dlt" and req.extras and not req.specifier:
            continue
        if not any(c.operator in (">=", ">", "==", "~=") for c in req.specifier):
            unbounded.append(s)
    assert unbounded == []


def _resolve_export(main_specs: List[str], tmp_path: Path) -> subprocess.CompletedProcess[str]:
    """Resolves a workspace's main group together with every spec the export adds."""
    # the union is a superset of what any single run installs, this checkout stands in for dlt
    result, _ = _export_with_deps(main_specs, "requirements-declared")
    dlt_spec = get_dlt_requirement_spec()
    added = {
        s
        for specs in [
            *result["launcher_requirements"].values(),
            result["groups"][DASHBOARD_JOB_REF],
            *(result["groups"][g] for g in build_agent_loop_groups()),
        ]
        for s in specs
        if s != dlt_spec
    }
    return _run_uv_compile(
        [*result["groups"][MAIN_GROUP], *sorted(added), _DLT_CHECKOUT_SPEC], tmp_path
    )


@pytest.mark.parametrize(
    "main_specs",
    [
        [_DLT_CHECKOUT_SPEC, "dlthub==0.29.0"],
        ["dlthub==0.29.0"],
        [_DLT_CHECKOUT_SPEC, "s3fs==2023.6.0"],
        [_DLT_CHECKOUT_SPEC, "marimo==0.10.0"],
        [_DLT_CHECKOUT_SPEC, "pydantic-ai-slim==2.20.0"],
        [_DLT_CHECKOUT_SPEC, "pydantic-ai==1.0.0"],
    ],
    ids=[
        "old-dlthub",
        "old-dlthub-dlt-injected",
        "old-s3fs",
        "old-marimo",
        "old-pydantic-ai-slim",
        "old-pydantic-ai",
    ],
)
def test_export_resolves_with_workspace_pins(main_specs: List[str], tmp_path: Path) -> None:
    # a package the workspace pins resolves at that version next to what the export adds
    result = _resolve_export(main_specs, tmp_path)
    assert result.returncode == 0, result.stderr
    resolved = {line.strip() for line in result.stdout.splitlines()}
    assert {s for s in main_specs if "==" in s} <= resolved


@pytest.mark.parametrize(
    "main_specs, needs",
    [
        ([_DLT_CHECKOUT_SPEC, "anthropic==0.75.0"], "pydantic-ai-slim"),
        ([_DLT_CHECKOUT_SPEC, "botocore==1.27.0"], "s3fs"),
    ],
    ids=["anthropic-before-1", "botocore-before-1.28"],
)
def test_export_fails_on_pins_below_floors(
    main_specs: List[str], needs: str, tmp_path: Path
) -> None:
    # a pin our floors exclude stops the resolve instead of walking a package back
    result = _resolve_export(main_specs, tmp_path)
    assert result.returncode != 0
    assert needs in result.stderr


@pytest.mark.parametrize(
    "job_specs",
    # botocore 1.34.0 caps python-dateutil<3 and urllib3<2.1, a main resolved alone takes newer
    [list(dlt_extra_specs("s3").values()), ["botocore==1.34.0"]],
    ids=["s3-specs", "capped-botocore"],
)
def test_resolved_main_installs_with_job_launcher(job_specs: List[str], tmp_path: Path) -> None:
    """A resolved main pins every package, so a launcher spec it never saw can contradict it."""
    with patch(_BUILD_LAUNCHERS, return_value={LAUNCHER_JOB: job_specs}):
        result, _ = _export_with_deps(["dlt[hub]", "requests"], "requirements-resolved")
    assert result["launcher_requirements"][LAUNCHER_JOB] == job_specs
    compiled = _run_uv_compile([*result["groups"][MAIN_GROUP], *job_specs], tmp_path)
    assert compiled.returncode == 0, compiled.stderr


@pytest.mark.parametrize(
    "main_specs, names_job_specs",
    # the injected dlt needs requests>=2.26.0
    [(["requests==2.25.1"], True), (["requests==2.25.1", "requests>=2.26"], False)],
    ids=["pin-below-injected-dlt", "broken-on-its-own"],
)
def test_resolved_main_failure_names_its_cause(
    main_specs: List[str], names_job_specs: bool
) -> None:
    """A main the job launcher entry cannot install next to fails the export, not every run."""
    with pytest.raises(WorkspaceRequirementsError) as exc_info:
        _export_with_deps(main_specs, "requirements-resolved")
    assert ("the specs that every job installs" in str(exc_info.value)) is names_job_specs


@pytest.mark.parametrize(
    "pin", ["marimo==0.10.0", "protobuf==3.19.6"], ids=["below-floor", "below-streamlit-dependency"]
)
def test_resolved_main_keeps_pins_conflicting_with_other_launchers(pin: str) -> None:
    """Only the job launcher entry joins the resolution: a workspace may never run the others."""
    result, _ = _export_with_deps([pin], "requirements-resolved")
    assert pin in result["groups"][MAIN_GROUP]


@pytest.mark.parametrize("line", ["-e ./mylib", "./mylib"], ids=["editable", "path"])
def test_resolved_main_keeps_local_package(line: str) -> None:
    """uv echoes a local package back and rejects it as a constraint."""
    with isolated_workspace("deps_none") as ctx:
        run_dir = Path(ctx.run_dir)
        (run_dir / "mylib").mkdir()
        (run_dir / "mylib" / "pyproject.toml").write_text(
            '[project]\nname = "mylib"\nversion = "0.1.0"\ndependencies = ["python-dateutil"]\n'
        )
        (run_dir / "requirements.txt").write_text(f"{line}\n")
        # botocore 1.34.0 caps python-dateutil<3, so main's pins move and get constrained
        with patch(_BUILD_LAUNCHERS, return_value={LAUNCHER_JOB: ["botocore==1.34.0"]}):
            main = export_workspace_requirements(run_dir)["groups"][MAIN_GROUP]
    assert line in main
    assert "python-dateutil==2.9.0.post0" in main


def test_dlt_extra_specs() -> None:
    s3 = dlt_extra_specs("s3")
    assert set(s3) == set(_S3_NAMES)
    assert not Requirement(s3["s3fs"]).specifier.contains("0.4.2")
    with pytest.raises(WorkspaceRequirementsError, match="no `not-an-extra` extra"):
        dlt_extra_specs("not-an-extra")


def test_python_version_shape() -> None:
    version = python_version()
    assert re.fullmatch(r"\d+\.\d+", version)
    assert version == f"{sys.version_info.major}.{sys.version_info.minor}"


def test_export_includes_python_version() -> None:
    with isolated_workspace("deps_pyproject") as ctx:
        result = export_workspace_requirements(Path(ctx.run_dir))
    assert result["python_version"] == python_version()


def test_default_manifest_includes_python_version() -> None:
    manifest = default_requirements_manifest()
    assert manifest["python_version"] == python_version()


# absolute on every platform, with a space that a file URL percent-encodes
LOCAL_INSTALL_PATH = os.path.abspath("/abs/my path")
LOCAL_INSTALL_URL = Path(LOCAL_INSTALL_PATH).as_uri()


def _make_dist(direct_url_payload):
    """Return a fake `importlib.metadata.Distribution`-like object."""
    from unittest.mock import MagicMock

    dist = MagicMock()
    dist.metadata = {"Version": "9.9.9"}
    if direct_url_payload is None:
        dist.read_text.return_value = None
    else:
        dist.read_text.return_value = json.dumps(direct_url_payload)
    return dist


def _patch_distribution(monkeypatch: pytest.MonkeyPatch, payload) -> None:
    monkeypatch.setattr(
        "dlt._workspace.deployment.requirements.importlib.metadata.distribution",
        lambda _name: _make_dist(payload),
    )


def test_get_pkg_install_spec_pypi(monkeypatch: pytest.MonkeyPatch) -> None:
    """No `direct_url.json` -> pypi install with version from metadata."""
    from dlt._workspace.deployment.requirements import get_pkg_install_spec

    _patch_distribution(monkeypatch, None)
    spec = get_pkg_install_spec("dlt", extras=["hub"])
    assert spec["mode"] == "pypi"
    assert spec["version"] == "9.9.9"
    assert spec["extras"] == ["hub"]
    assert "path" not in spec and "git_url" not in spec


def test_get_pkg_install_spec_editable(monkeypatch: pytest.MonkeyPatch) -> None:
    from dlt._workspace.deployment.requirements import get_pkg_install_spec

    _patch_distribution(
        monkeypatch,
        {"url": LOCAL_INSTALL_URL, "dir_info": {"editable": True}},
    )
    spec = get_pkg_install_spec("dlthub-client")
    assert spec["mode"] == "editable"
    assert spec["path"] == LOCAL_INSTALL_PATH


@pytest.mark.parametrize(
    "url,path",
    [
        (LOCAL_INSTALL_URL, LOCAL_INSTALL_PATH),
        # a UNC path keeps its host
        (
            "file://server/share/my%20pkg",
            r"\\server\share\my pkg" if os.name == "nt" else "//server/share/my pkg",
        ),
    ],
    ids=["local", "unc"],
)
def test_get_pkg_install_spec_path_non_editable(
    monkeypatch: pytest.MonkeyPatch, url: str, path: str
) -> None:
    from dlt._workspace.deployment.requirements import get_pkg_install_spec

    _patch_distribution(monkeypatch, {"url": url, "dir_info": {"editable": False}})
    spec = get_pkg_install_spec("dlthub")
    assert spec["mode"] == "path"
    assert spec["path"] == path


def test_get_pkg_install_spec_git(monkeypatch: pytest.MonkeyPatch) -> None:
    from dlt._workspace.deployment.requirements import get_pkg_install_spec

    _patch_distribution(
        monkeypatch,
        {
            "url": "https://github.com/dlt-hub/dlt.git",
            "vcs_info": {"vcs": "git", "commit_id": "abc123"},
        },
    )
    spec = get_pkg_install_spec("dlt")
    assert spec["mode"] == "git"
    assert spec["git_url"] == "https://github.com/dlt-hub/dlt.git"
    assert spec["git_rev"] == "abc123"


@pytest.mark.parametrize(
    "url,extra_block",
    [
        (
            "https://github.com/dlt-hub/dlt/archive/refs/heads/main.zip?v=13",
            {"archive_info": {"hashes": {"sha256": "deadbeef"}}},
        ),
        ("https://files.pythonhosted.org/packages/dlt-1.0.0-py3-none-any.whl", {}),
    ],
    ids=["github-archive-with-query", "https-wheel-no-archive-info"],
)
def test_get_pkg_install_spec_archive(
    monkeypatch: pytest.MonkeyPatch, url: str, extra_block: Dict[str, object]
) -> None:
    """`pip install https://...zip|whl` with or without `archive_info` becomes mode=archive."""
    from dlt._workspace.deployment.requirements import get_pkg_install_spec

    payload = {"url": url, **extra_block}
    _patch_distribution(monkeypatch, payload)
    spec = get_pkg_install_spec("dlt")
    assert spec["mode"] == "archive"
    assert spec["archive_url"] == url


def _make_install_spec(name, mode, **extra):
    """Build a minimal `TInstallSpec` dict for render-helper tests."""
    base = {"name": name, "extras": [], "version": "9.9.9", "mode": mode}
    base.update(extra)
    return base


@pytest.mark.parametrize(
    "spec,for_deployment,expected",
    [
        (_make_install_spec("dlt", "pypi"), True, "dlt==9.9.9"),
        (_make_install_spec("dlt", "pypi", extras=["hub"]), True, "dlt[hub]==9.9.9"),
        (_make_install_spec("dlt", "editable", path="/abs"), True, "dlt==9.9.9"),
        (_make_install_spec("dlt", "editable", path="/abs"), False, "dlt==9.9.9"),
        (
            _make_install_spec("dlt", "path", path=LOCAL_INSTALL_PATH),
            True,
            f"dlt @ {LOCAL_INSTALL_URL}",
        ),
        (_make_install_spec("dlt", "path", path="/abs"), False, "dlt==9.9.9"),
        (
            _make_install_spec("dlt", "git", git_url="https://example.com/dlt.git", git_rev="abc"),
            True,
            "dlt @ git+https://example.com/dlt.git@abc",
        ),
        (
            _make_install_spec("dlt", "git", git_url="https://example.com/dlt.git", git_rev="abc"),
            False,
            "dlt==9.9.9",
        ),
        (
            _make_install_spec(
                "dlt",
                "archive",
                archive_url="https://github.com/dlt-hub/dlt/archive/main.zip?v=13",
            ),
            True,
            "dlt @ https://github.com/dlt-hub/dlt/archive/main.zip?v=13",
        ),
        (
            _make_install_spec(
                "dlt",
                "archive",
                extras=["hub"],
                archive_url="https://github.com/dlt-hub/dlt/archive/main.zip?v=13",
            ),
            False,
            "dlt[hub] @ https://github.com/dlt-hub/dlt/archive/main.zip?v=13",
        ),
    ],
    ids=[
        "pypi-deployment",
        "pypi-with-extras",
        "editable-deployment",
        "editable-scaffold",
        "path-deployment-direct-ref",
        "path-scaffold-version-pin",
        "git-deployment-direct-ref",
        "git-scaffold-version-pin",
        "archive-deployment-direct-ref",
        "archive-scaffold-direct-ref-with-extras",
    ],
)
def test_render_pep508(spec, for_deployment, expected) -> None:
    from dlt._workspace.deployment.requirements import render_pep508

    assert render_pep508(spec, for_deployment=for_deployment) == expected


@pytest.mark.parametrize(
    "spec,expected",
    [
        (_make_install_spec("dlt", "pypi"), None),
        (_make_install_spec("dlt", "path", path="/abs"), {"path": "/abs"}),
        (_make_install_spec("dlt", "editable", path="/abs"), {"path": "/abs", "editable": True}),
        (
            _make_install_spec("dlt", "git", git_url="https://x/dlt.git", git_rev="abc"),
            {"git": "https://x/dlt.git", "rev": "abc"},
        ),
        (
            _make_install_spec("dlt", "git", git_url="https://x/dlt.git"),
            {"git": "https://x/dlt.git"},
        ),
        # archive direct refs go inline in dependencies — no override needed
        (_make_install_spec("dlt", "archive", archive_url="https://x/dlt.zip"), None),
    ],
    ids=["pypi-none", "path", "editable", "git-with-rev", "git-no-rev", "archive-none"],
)
def test_render_uv_source(spec, expected) -> None:
    from dlt._workspace.deployment.requirements import render_uv_source

    assert render_uv_source(spec) == expected


@pytest.mark.parametrize(
    "spec,expected",
    [
        (_make_install_spec("dlt", "pypi"), ["dlt==9.9.9"]),
        (_make_install_spec("dlt", "pypi", extras=["hub"]), ["dlt[hub]==9.9.9"]),
        (_make_install_spec("dlt", "editable", path="/abs"), ["-e /abs"]),
        (
            _make_install_spec("dlt", "path", path=LOCAL_INSTALL_PATH),
            [f"dlt @ {LOCAL_INSTALL_URL}"],
        ),
        (
            _make_install_spec("dlt", "git", git_url="https://x/dlt.git", git_rev="abc"),
            ["dlt @ git+https://x/dlt.git@abc"],
        ),
        (
            _make_install_spec("dlt", "archive", archive_url="https://x/dlt.zip?v=13"),
            ["dlt @ https://x/dlt.zip?v=13"],
        ),
    ],
    ids=[
        "pypi",
        "pypi-with-extras",
        "editable-dash-e",
        "path-direct-ref",
        "git",
        "archive-direct-ref",
    ],
)
def test_render_requirements_lines(spec, expected) -> None:
    from dlt._workspace.deployment.requirements import render_requirements_lines

    assert render_requirements_lines(spec) == expected


@pytest.mark.parametrize(
    "uv_sources,expect_tool_section",
    [
        ({}, False),
        ({"dlt": {"path": "/home/me/dlt", "editable": True}}, True),
        ({"dlt": {"git": "https://example.com/dlt.git", "rev": "abc123"}}, True),
    ],
    ids=["empty-omits-tool", "editable-path", "git-with-rev"],
)
def test_render_pyproject_emits_uv_sources_when_present(
    uv_sources: Dict[str, Dict[str, Any]], expect_tool_section: bool
) -> None:
    """Valid TOML with `[project]` always; `[tool.uv.sources]` iff the map is non-empty."""
    deps: List[str] = ["dlt[hub]==1.26.0", "duckdb>=0.9"]
    parsed = tomlkit.parse(render_pyproject("hello", deps, uv_sources))
    assert parsed["project"]["name"] == "hello"  # type: ignore[index]
    assert list(parsed["project"]["dependencies"]) == deps  # type: ignore[index, arg-type]
    if not expect_tool_section:
        assert "tool" not in parsed
        return
    rendered = parsed["tool"]["uv"]["sources"]  # type: ignore[index]
    for pkg, src in uv_sources.items():
        assert dict(rendered[pkg]) == src  # type: ignore[index, arg-type]


@pytest.mark.parametrize(
    "declared,desired,expected",
    [
        (["requests"], ["fastmcp>=3.1.0"], [("add", "fastmcp>=3.1.0")]),
        (["fastmcp>=3.0"], ["fastmcp>=3.1.0"], []),
        (["dlt[hub]>=1.30"], ["dlt[hub]==1.33.0a1"], []),
        (["dlt[hub]==1.20.0"], ["dlt[hub]==1.33.0a1"], [("upgrade", "dlt[hub]==1.33.0a1")]),
        (
            ["dlt[snowflake]==1.20.0"],
            ["dlt[hub]==1.33.0a1"],
            [("upgrade", "dlt[hub,snowflake]==1.33.0a1")],
        ),
        (
            ["DLT[snowflake]>=1.30"],
            ["dlt[hub]==1.33.0a1"],
            [("upgrade", "DLT[hub,snowflake]>=1.30")],
        ),
        (["fastmcp==4.0"], ["fastmcp>=3.1.0"], [("newer", "fastmcp>=3.1.0")]),
        (["dlt==2.0"], ["dlt[hub]==1.33.0a1"], [("upgrade", "dlt[hub]==2.0")]),
        (
            ["mowidgets==0.1 ; python_version >= '3.11'"],
            ["mowidgets>=0.2.1"],
            [("upgrade", 'mowidgets>=0.2.1; python_version >= "3.11"')],
        ),
        (
            ["dlt[hub]==1.20.0"],
            ["dlt[hub] @ file:///home/me/dlt"],
            [("upgrade", "dlt[hub]@ file:///home/me/dlt")],
        ),
        (["dlt @ git+https://example.com/dlt.git"], ["dlt[hub]==1.33.0a1"], []),
    ],
    ids=[
        "missing-adds",
        "admits-keeps",
        "admits-prerelease-keeps",
        "older-pin-upgrades",
        "older-pin-keeps-other-extras",
        "missing-extra-keeps-version",
        "newer-pin-kept",
        "newer-pin-gets-extra",
        "marker-kept",
        "direct-reference-replaces",
        "own-source-kept",
    ],
)
def test_plan_dependency_changes(
    declared: List[str], desired: List[str], expected: List[Tuple[str, str]]
) -> None:
    changes = plan_dependency_changes(declared, desired)
    # packaging versions render a direct reference with or without a space before `@`
    assert [(change["op"], str(Requirement(change["spec"]))) for change in changes] == [
        (op, str(Requirement(spec))) for op, spec in expected
    ]
    for change in changes:
        if change["op"] == "add":
            assert "declared" not in change
        else:
            assert change["declared"] in declared


def test_get_workspace_install_specs_includes_dlt_with_hub_extra() -> None:
    from dlt._workspace.deployment.requirements import get_workspace_install_specs

    specs = get_workspace_install_specs()
    # dlt is always present (we're running inside it)
    dlt_spec = next((s for s in specs if s["name"] == "dlt"), None)
    assert dlt_spec is not None
    assert dlt_spec["extras"] == ["hub"]


def test_get_workspace_install_specs_skips_uninstalled_packages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When dlthub / dlthub-client aren't installed, they're omitted (PyPI-via-extra fallback)."""
    from dlt._workspace.deployment import requirements as req_mod

    real_dist = req_mod.importlib.metadata.distribution

    def _get_distribution_without_hubs(name: str):
        if name in ("dlthub", "dlthub-client"):
            raise req_mod.importlib.metadata.PackageNotFoundError(name)
        return real_dist(name)

    monkeypatch.setattr(req_mod.importlib.metadata, "distribution", _get_distribution_without_hubs)
    specs = req_mod.get_workspace_install_specs()
    names = {s["name"] for s in specs}
    assert names == {"dlt"}
