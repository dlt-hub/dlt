import sys
import io
from copy import deepcopy
import hashlib
import os
import contextlib
from pathlib import Path
from subprocess import CalledProcessError
from typing import List, Tuple, Optional
import pytest
from pytest_console_scripts import ScriptRunner
from unittest import mock
from git import Repo
from pytest import MonkeyPatch
import re
from packaging.requirements import Requirement
from typing import Dict
import shutil
from dlt.common.libs.hexbytes import HexBytes

# import that because O3 modules cannot be unloaded
import cryptography.hazmat.bindings._rust


import dlt
from dlt.common.libs import git
from dlt.common.configuration.providers import CONFIG_TOML, SECRETS_TOML, SecretsTomlProvider
from dlt.common.pipeline import get_dlt_repos_dir
from dlt.common.runners import Venv
from dlt.common.storages.file_storage import FileStorage
from dlt.common.utils import uniq_id


from dlt._workspace.cli import (
    _init_command,
    echo,
    utils,
    DEFAULT_VERIFIED_SOURCES_REPO,
)
from dlt._workspace.cli._init_command import (
    SOURCES_MODULE_NAME,
    SourceConfiguration,
    utils as cli_utils,
    files_ops,
    _select_source_files,
    _list_core_sources,
    _list_template_sources,
    _list_verified_sources,
)
from dlt._workspace.cli.exceptions import CliCommandException
from dlt._workspace.cli.requirements import SourceRequirements
from dlt.reflection.script_visitor import PipelineScriptVisitor
from dlt.reflection import names as n
from dlt._workspace.cli.config_toml_writer import TYPE_EXAMPLES
from dlt._workspace.cli._pipeline_files import TSourceType
from dlt._workspace.typing import TConflictResolution

from tests.workspace.cli.utils import (
    auto_echo_default_choice,
    repo_dir,
    workspace_files,
    cloned_init_repo,
    get_repo_dir,
    get_workspace_files,
    _cached_init_repo,
)
from tests.common.utils import COMMIT_IDENTITY, modify_and_commit_file
from tests.utils import IMPLEMENTED_DESTINATIONS, get_test_storage_root


# we hardcode the core sources here so we can check that the init script picks
# up the right source
CORE_SOURCES_CONFIG = {
    "rest_api": {"requires_extra": False},
    "sql_database": {"requires_extra": True},
    "filesystem": {"requires_extra": True},
}
CORE_SOURCES = list(CORE_SOURCES_CONFIG.keys())

# we also hardcode all the templates here for testing
TEMPLATES = [
    "context_rest_api",
    "debug",
    "default",
    "arrow",
    "requests",
    "dataframe",
    "fruitshop",
    "github_api",
]

# a few verified sources we know to exist
SOME_KNOWN_VERIFIED_SOURCES = ["chess", "google_sheets", "pipedrive"]

from tests.utils import (
    auto_unload_modules,
)


@pytest.fixture(autouse=True)
def auto_unload_core_sources(auto_unload_modules) -> None:
    """Unload core sources so all init tests will pass"""
    sys.modules.pop("dlt.sources.rest_api", None)
    sys.modules.pop("dlt.sources.sql_database", None)
    sys.modules.pop("dlt.sources.filesystem", None)


def get_source_candidates(repo_dir: str, source_type: TSourceType = "verified") -> List[str]:
    sources_storage = FileStorage(os.path.join(repo_dir, SOURCES_MODULE_NAME))
    return files_ops.get_sources_names(sources_storage, source_type=source_type)


def test_init_command_pipeline_template(repo_dir: str, workspace_files: FileStorage) -> None:
    _init_command.init_command("debug", "bigquery", repo_dir)
    visitor = assert_init_files(workspace_files, "debug_pipeline", "bigquery")
    # single resource
    assert len(visitor.known_resource_calls) == 1


def test_init_command_pipeline_default_template(
    repo_dir: str, workspace_files: FileStorage
) -> None:
    _init_command.init_command("some_random_name", "redshift", repo_dir)
    visitor = assert_init_files(workspace_files, "some_random_name_pipeline", "redshift")
    # multiple resources
    assert len(visitor.known_resource_calls) == 1


@pytest.mark.parametrize(
    "source_name,destination",
    [
        ("robin-ai", "bigquery"),  # hyphen
        ("123source", "bigquery"),  # starts with digit
        ("my source", "bigquery"),  # space
    ],
    ids=["hyphen", "digit_start", "space"],
)
def test_init_command_invalid_identifiers(
    repo_dir: str, workspace_files: FileStorage, source_name: str, destination: str
) -> None:
    with pytest.raises(CliCommandException):
        _init_command.init_command(source_name, destination, repo_dir)


def test_init_command_dotted_destination_accepted(
    repo_dir: str, workspace_files: FileStorage
) -> None:
    """Dotted destination references like dlt.destinations.dremio must not be
    rejected by the source name identifier validation."""
    # must not raise CliCommandException for invalid identifier
    try:
        _init_command.init_command("debug", "dlt.destinations.duckdb", repo_dir)
    except CliCommandException:
        pytest.fail("Dotted destination name was incorrectly rejected as invalid identifier")


def test_default_source_file_selection() -> None:
    templates_storage = files_ops.get_single_file_templates_storage()

    # try a known source, it will take the known pipeline script
    tconf = files_ops.get_template_configuration(templates_storage, "debug", "debug")
    assert tconf.dest_pipeline_script == "debug_pipeline.py"
    assert tconf.src_pipeline_script == "debug_pipeline.py"

    # random name will select the default script
    tconf = files_ops.get_template_configuration(
        templates_storage, "very_nice_name", "very_nice_name"
    )
    assert tconf.dest_pipeline_script == "very_nice_name_pipeline.py"
    assert tconf.src_pipeline_script == "default_pipeline.py"


def test_init_command_new_pipeline_same_name(repo_dir: str, workspace_files: FileStorage) -> None:
    _init_command.init_command("debug_pipeline", "bigquery", repo_dir)
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.init_command("debug_pipeline", "bigquery", repo_dir)
        _out = buf.getvalue()
    assert "already exists, exiting" in _out


def test_init_command_reuses_recorded_repo_location(
    repo_dir: str, workspace_files: FileStorage
) -> None:
    """The repo given last to `dlt init` or `dlt init --list-sources` is recorded in `.sources`
    and the next commands without `--location`, `--update` included, reuse it. An empty value
    resets it. A `.sources` that an older dlt wrote still loads and keeps its sources."""
    legacy_source = files_ops.load_verified_sources_local_index("legacy")
    files_ops._save_dot_sources(
        {
            "engine_version": files_ops.SOURCES_INIT_INFO_ENGINE_VERSION,
            "sources": {"legacy": legacy_source},
        }
    )
    assert files_ops.resolve_verified_sources_repo() == (DEFAULT_VERIFIED_SOURCES_REPO, None)

    _init_command.init_command_wrapper("chess", "duckdb", repo_dir, None)
    index = files_ops._load_dot_sources()
    assert index["location"] == os.path.abspath(repo_dir)
    assert "branch" not in index
    assert set(index["sources"]) == {"legacy", "chess"}

    assert files_ops.resolve_verified_sources_repo() == (os.path.abspath(repo_dir), None)
    _init_command.init_command_wrapper("pipedrive", "duckdb", None, None)
    assert "pipedrive" in files_ops._load_dot_sources()["sources"]
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.update_source_command_wrapper("pipedrive", None, None)
        _init_command.list_source_updates_command_wrapper(None, None, "pipedrive")
        _out = buf.getvalue()
    assert _out.count(f"Looking up verified sources at {os.path.abspath(repo_dir)}") == 2

    # a branch given to a list is recorded, a tag or a commit is used once
    repo_location = os.path.abspath(repo_dir)
    with mock.patch.object(_init_command, "list_sources_command"):
        _init_command.list_sources_command_wrapper(None, "dev")
        assert files_ops.resolve_verified_sources_repo() == (repo_location, "dev")
        with mock.patch.object(_init_command.git, "is_head_detached", return_value=True):
            _init_command.list_sources_command_wrapper(None, "v1.0")
    assert files_ops.resolve_verified_sources_repo() == (repo_location, "dev")

    # a list of the sources records too, here a reset (the default repo is not cloned)
    with mock.patch.object(_init_command, "list_sources_command"):
        _init_command.list_sources_command_wrapper("", None)
    assert "location" not in files_ops._load_dot_sources()
    assert files_ops.resolve_verified_sources_repo() == (DEFAULT_VERIFIED_SOURCES_REPO, None)


def test_init_command_chess_verified_source(
    repo_dir: str, workspace_files: FileStorage, monkeypatch: MonkeyPatch
) -> None:
    _init_command.init_command("chess", "duckdb", repo_dir)
    assert_source_files(workspace_files, "chess", "duckdb", has_source_section=True)
    assert_requirements_txt(workspace_files, "duckdb")
    # check files hashes
    local_index = files_ops.load_verified_sources_local_index("chess")
    # chess has one file
    assert len(local_index["files"]) == 4
    # relative to "sources" folder
    assert local_index["files"][os.path.join("chess", "__init__.py")] is not None

    # delete existing pipeline if exist
    # works only if working dir is not changed by fixture
    try:
        pipeline = dlt.attach(pipeline_name="chess_players_games")
        pipeline.drop()
    except Exception as e:
        print(e)

    # now run the pipeline
    monkeypatch.delenv(
        "DESTINATION__DUCKDB__CREDENTIALS", raising=False
    )  # settings from local project (secrets.toml etc.)
    venv = Venv.restore_current()
    try:
        print(venv.run_script("chess_pipeline.py"))
    except CalledProcessError as cpe:
        print(cpe.stdout)
        print(cpe.stderr)
        raise


def test_list_sources(repo_dir: str) -> None:
    def check_results(items: Dict[str, SourceConfiguration]) -> None:
        for name, source in items.items():
            assert source.doc, f"{name} missing docstring"

    core_sources = _list_core_sources()
    assert set(core_sources) == set(CORE_SOURCES)
    check_results(core_sources)

    verified_sources = _list_verified_sources(
        FileStorage(os.path.join(repo_dir, SOURCES_MODULE_NAME))
    )
    assert set(SOME_KNOWN_VERIFIED_SOURCES).issubset(verified_sources.keys())
    check_results(verified_sources)
    assert len(verified_sources.keys()) > 10
    # only the sources folder of the verified sources repo is cloned
    _init_command._clone_and_get_verified_sources_storage(DEFAULT_VERIFIED_SOURCES_REPO)
    clone_storage = FileStorage(os.path.join(get_dlt_repos_dir(), "verified-sources"))
    assert sorted(os.path.basename(d) for d in clone_storage.list_folder_dirs(".")) == [
        ".git",
        SOURCES_MODULE_NAME,
    ]

    templates = _list_template_sources()
    assert set(templates) == set(TEMPLATES)
    check_results(templates)


def test_init_list_sources(repo_dir: str, workspace_files: FileStorage) -> None:
    # a version makes pipedrive a versioned source
    FileStorage(repo_dir).save(PIPEDRIVE_VERSION_REMOTE_PATH, '__version__ = "1.0.0"\n')
    # a broken index of installed sources does not break the listing
    dot_sources_path = cli_utils.make_dlt_settings_path(files_ops.SOURCES_INIT_INFO_FILE)
    os.makedirs(os.path.dirname(dot_sources_path), exist_ok=True)
    with open(dot_sources_path, "w", encoding="utf-8") as f:
        f.write("sources: [broken")
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.list_sources_command(repo_dir)
        _out = buf.getvalue()

    lines = _out.splitlines()
    verified_line = lines.index("Available verified sources:")
    # core sources are listed before verified sources
    for source in CORE_SOURCES:
        assert any(line.startswith(source + ": ") for line in lines[:verified_line])
    # verified sources with a version are listed before the ones without
    pipedrive_line = next(i for i, line in enumerate(lines) if line.startswith("pipedrive 1.0.0: "))
    for source in ["chess", "google_sheets"]:
        source_line = next(i for i, line in enumerate(lines) if line.startswith(source + ": "))
        assert verified_line < pipedrive_line < source_line
    # templates are listed by a separate command
    assert "Available dlt single file templates:" not in _out
    assert "init --list-init-templates" in _out


def test_init_list_init_templates() -> None:
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.list_init_templates_command()
        _out = buf.getvalue()

    for template in TEMPLATES:
        assert any(line.startswith(template + ": ") for line in _out.splitlines())


def test_init_list_destinations() -> None:
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.list_destinations_command()
        _out = buf.getvalue()

    for destination in IMPLEMENTED_DESTINATIONS:
        assert destination in _out


@pytest.mark.parametrize(
    "source_name",
    [name for name in CORE_SOURCES_CONFIG if CORE_SOURCES_CONFIG[name]["requires_extra"]],
)
def test_init_command_core_source_requirements_with_extras(
    source_name: str, repo_dir: str, workspace_files: FileStorage
) -> None:
    _init_command.init_command(source_name, "duckdb", repo_dir)
    source_requirements = SourceRequirements.from_string(
        workspace_files.load(cli_utils.REQUIREMENTS_TXT)
    )
    canonical_name = source_name.replace("_", "-")
    assert canonical_name in source_requirements.dlt_requirement.extras


@pytest.mark.parametrize(
    "source_name",
    [name for name in CORE_SOURCES_CONFIG if not CORE_SOURCES_CONFIG[name]["requires_extra"]],
)
def test_init_command_core_source_requirements_without_extras(
    source_name: str, repo_dir: str, workspace_files: FileStorage
) -> None:
    _init_command.init_command(source_name, "duckdb", repo_dir)
    source_requirements = SourceRequirements.from_string(
        workspace_files.load(cli_utils.REQUIREMENTS_TXT)
    )
    assert source_requirements.dlt_requirement.extras == {
        "duckdb"
    }, "Only duckdb should be in extras"


def test_init_list_sources_update_warning(repo_dir: str, workspace_files: FileStorage) -> None:
    """Sources listed include a warning if a different dlt version is required"""
    with mock.patch.object(SourceRequirements, "current_dlt_version", return_value="0.0.1"):
        with io.StringIO() as buf, contextlib.redirect_stdout(buf):
            _init_command.list_sources_command(repo_dir)
            _out = buf.getvalue()

    # Check one listed source
    fb_line = [line for line in _out.splitlines() if line.startswith("facebook_ads")][0]

    pat = re.compile(r"^facebook_ads:.+\[needs update: (dlt.+)\]$")
    match = pat.match(fb_line)

    assert match
    # Try parsing the printed requiremnt string to verify it's valid
    parsed_requirement = Requirement(match.group(1))
    assert "0.0.1" not in parsed_requirement.specifier


def test_init_all_sources_together(repo_dir: str, workspace_files: FileStorage) -> None:
    source_candidates = [*get_source_candidates(repo_dir), *CORE_SOURCES, *TEMPLATES]

    # source_candidates = [source_name for source_name in source_candidates if source_name == "salesforce"]
    for source_name in source_candidates:
        # all must install correctly
        _init_command.init_command(source_name, "bigquery", repo_dir)
        # verify files
        _, secrets = assert_source_files(workspace_files, source_name, "bigquery")

    # requirements.txt is created from the first source and not overwritten afterwards
    assert_index_version_constraint(workspace_files, list(source_candidates)[0])
    # secrets should contain sections for all sources
    for source_name in source_candidates:
        assert secrets.get_value(source_name, type, None, "sources") is not None
        # must have index for this source
        assert files_ops.load_verified_sources_local_index(source_name) is not None
    # credentials for all destinations
    for destination_name in ["bigquery", "postgres", "redshift"]:
        assert secrets.get_value(destination_name, type, None, "destination") is not None


def test_init_all_sources_isolated(cloned_init_repo: FileStorage) -> None:
    # Get initial repo dir for source candidates enumeration
    repo_dir = get_repo_dir(cloned_init_repo, f"verified_sources_repo_{uniq_id()}")
    # ensure we test both sources form verified sources and core sources
    source_candidates = (
        set(get_source_candidates(repo_dir)).union(set(CORE_SOURCES)).union(set(TEMPLATES))
    )

    # Clean up the initial repo dir as we don't need it anymore
    shutil.rmtree(repo_dir, ignore_errors=True)

    for candidate in source_candidates:
        # Clean workspace by removing all files except .dlt and .global_dir
        for item in os.listdir(os.getcwd()):
            if item not in [".dlt", ".global_dir"]:
                item_path = os.path.join(os.getcwd(), item)
                if os.path.isdir(item_path):
                    shutil.rmtree(item_path, ignore_errors=True)
                else:
                    os.remove(item_path)

        repo_dir = get_repo_dir(cloned_init_repo, f"verified_sources_repo_{uniq_id()}")
        files = get_workspace_files(clear_all_sources=False)
        _init_command.init_command(candidate, "bigquery", repo_dir)
        assert_source_files(files, candidate, "bigquery")
        assert_requirements_txt(files, "bigquery")
        if candidate not in CORE_SOURCES + TEMPLATES:
            assert_index_version_constraint(files, candidate)


def test_init_core_sources_ejected(cloned_init_repo: FileStorage) -> None:
    # Get initial repo dir for source candidates enumeration
    initial_repo_dir = get_repo_dir(cloned_init_repo, f"verified_sources_repo_{uniq_id()}")
    # ensure we test both sources form verified sources and core sources
    source_candidates = set(CORE_SOURCES)

    # Clean up the initial repo dir as we don't need it anymore
    shutil.rmtree(initial_repo_dir, ignore_errors=True)

    for candidate in source_candidates:
        # Clean workspace by removing all files except .dlt and .global_dir
        for item in os.listdir(os.getcwd()):
            if item not in [".dlt", ".global_dir"]:
                item_path = os.path.join(os.getcwd(), item)
                if os.path.isdir(item_path):
                    shutil.rmtree(item_path, ignore_errors=True)
                else:
                    os.remove(item_path)

        repo_dir = get_repo_dir(cloned_init_repo, f"verified_sources_repo_{uniq_id()}")
        files = get_workspace_files(clear_all_sources=False)
        _init_command.init_command(candidate, "bigquery", repo_dir, eject_source=True)
        assert_requirements_txt(files, "bigquery")
        # check if files copied
        assert files.has_folder(candidate)


def test_init_writes_example_config_placeholders(
    repo_dir: str, workspace_files: FileStorage
) -> None:
    _init_command.init_command("filesystem", "bigquery", repo_dir)
    # check that written secret of type string was replaced with correct placeholder value
    secrets = SecretsTomlProvider(settings_dir=dlt.current.run_context().settings_dir)
    access_key_value, _ = secrets.get_value(
        "aws_access_key_id", str, "", "sources", "filesystem", "credentials"
    )
    assert access_key_value == TYPE_EXAMPLES["text"]


@pytest.mark.parametrize("destination_name", sorted(IMPLEMENTED_DESTINATIONS))
def test_init_all_destinations(
    destination_name: str, workspace_files: FileStorage, repo_dir: str
) -> None:
    source_name = "generic"
    _init_command.init_command(source_name, destination_name, repo_dir)
    assert_init_files(workspace_files, source_name + "_pipeline", destination_name)


def test_custom_destination_note(repo_dir: str, workspace_files: FileStorage):
    source_name = "generic"
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.init_command(source_name, "destination", repo_dir)
        _out = buf.getvalue()
    assert "to add a destination function that will consume your data" in _out


def test_init_code_update_index_diff(repo_dir: str, workspace_files: FileStorage) -> None:
    sources_storage = FileStorage(os.path.join(repo_dir, SOURCES_MODULE_NAME))
    new_content = '"""New docstrings"""'
    new_content_hash = hashlib.sha3_256(bytes(new_content, encoding="ascii")).hexdigest()
    _init_command.init_command("pipedrive", "duckdb", repo_dir)

    # modify existing file, no commit
    mod_file_path = os.path.join("pipedrive", "__init__.py")
    new_file_path = os.path.join("pipedrive", "new_pipedrive_X.py")
    del_file_path = os.path.join("pipedrive", "README.md")

    sources_storage.save(mod_file_path, new_content)
    sources_storage.save(new_file_path, new_content)
    sources_storage.delete(del_file_path)

    source_files = files_ops.get_verified_source_configuration(sources_storage, "pipedrive")
    remote_index = files_ops.get_remote_source_index(
        sources_storage.storage_path, source_files.files, ">=0.3.5"
    )
    assert mod_file_path in remote_index["files"]
    assert remote_index["is_dirty"] is True
    assert remote_index["files"][mod_file_path]["sha3_256"] == new_content_hash
    assert remote_index["files"][new_file_path]["sha3_256"] == new_content_hash

    # get diff
    local_index = files_ops.load_verified_sources_local_index("pipedrive")
    new, modified, deleted = files_ops.gen_index_diff(local_index, remote_index)
    # remote file entry in new
    assert new[new_file_path] == remote_index["files"][new_file_path]
    # no git sha yet
    assert new[new_file_path]["git_sha"] is None
    # remote file entry in modified
    assert modified[mod_file_path] == remote_index["files"][mod_file_path]
    # git sha didn't change (not committed)
    assert modified[mod_file_path]["git_sha"] == local_index["files"][mod_file_path]["git_sha"]
    # local entry in deleted
    assert deleted[del_file_path] == local_index["files"][del_file_path]

    # get conflicts
    conflict_modified, conflict_deleted = files_ops.find_conflict_files(
        local_index, new, modified, deleted, workspace_files
    )
    assert conflict_modified == []
    assert conflict_deleted == []

    # the local index with the diff applied is the remote index, an update saves the remote index
    updated_files = {**local_index["files"], **modified, **new}
    for name in deleted:
        del updated_files[name]
    assert updated_files == remote_index["files"]

    # generate local conflicts
    local_content = '"""Local changes"""'
    workspace_files.save(new_file_path, local_content)
    workspace_files.save(mod_file_path, local_content)
    workspace_files.save(del_file_path, local_content)
    # add one more modified REMOTE file without conflict to test Merge option
    mod_file_path_2 = os.path.join("pipedrive", "new_munger_X.py")
    sources_storage.save(mod_file_path_2, local_content)
    local_index = files_ops.load_verified_sources_local_index("pipedrive")
    source_files = files_ops.get_verified_source_configuration(sources_storage, "pipedrive")
    remote_index = files_ops.get_remote_source_index(
        sources_storage.storage_path, source_files.files, ">=0.3.5"
    )
    new, modified, deleted = files_ops.gen_index_diff(local_index, remote_index)
    assert mod_file_path_2 in new
    conflict_modified, conflict_deleted = files_ops.find_conflict_files(
        local_index, new, modified, deleted, workspace_files
    )
    assert set(conflict_modified) == set([mod_file_path, new_file_path])
    assert set(conflict_deleted) == set([del_file_path])

    modified.update(new)
    # resolve conflicts in three different ways
    # keep current (the default): only non conflicting changes are applied
    res, sel_modified, sel_deleted = _select_source_files(
        "pipedrive", deepcopy(modified), deepcopy(deleted), conflict_modified, conflict_deleted
    )
    assert res == "keep-current"
    assert len(sel_modified) == 1 and mod_file_path_2 in sel_modified
    assert sel_deleted == {}
    # skip: nothing is written, including non-conflicting file
    with echo.always_choose(False, "s"):
        res, sel_modified, sel_deleted = _select_source_files(
            "pipedrive", deepcopy(modified), deepcopy(deleted), conflict_modified, conflict_deleted
        )
        assert res == "skip"
        assert sel_modified == {}
        assert sel_deleted == {}
    # keep incoming: modifications of conflicting files are lost
    with echo.always_choose(False, "i"):
        res, sel_modified, sel_deleted = _select_source_files(
            "pipedrive", deepcopy(modified), deepcopy(deleted), conflict_modified, conflict_deleted
        )
        assert res == "keep-incoming"
        assert sel_modified == modified
        assert sel_deleted == deleted
    # a resolution passed by the caller is not asked for
    with echo.always_choose(False, "i"):
        res, _, _ = _select_source_files(
            "pipedrive",
            deepcopy(modified),
            deepcopy(deleted),
            conflict_modified,
            conflict_deleted,
            on_conflict="skip",
        )
        assert res == "skip"

    # get rid of all the conflicts by making the local changes identical to the remote changes so they can be fast forwarded
    sources_storage.save(new_file_path, local_content)
    sources_storage.save(mod_file_path, local_content)
    workspace_files.delete(del_file_path)
    source_files = files_ops.get_verified_source_configuration(sources_storage, "pipedrive")
    remote_index = files_ops.get_remote_source_index(
        sources_storage.storage_path, source_files.files, ">=0.3.5"
    )
    new, modified, deleted = files_ops.gen_index_diff(local_index, remote_index)
    conflict_modified, conflict_deleted = files_ops.find_conflict_files(
        local_index, new, modified, deleted, workspace_files
    )
    assert conflict_modified == []
    assert conflict_deleted == []

    # generate a conflict by deleting file locally that is modified on remote
    workspace_files.delete(mod_file_path)
    source_files = files_ops.get_verified_source_configuration(sources_storage, "pipedrive")
    remote_index = files_ops.get_remote_source_index(
        sources_storage.storage_path, source_files.files, ">=0.3.5"
    )
    new, modified, deleted = files_ops.gen_index_diff(local_index, remote_index)
    conflict_modified, conflict_deleted = files_ops.find_conflict_files(
        local_index, new, modified, deleted, workspace_files
    )
    assert conflict_modified == [mod_file_path]


def test_select_source_files_lists_files_once() -> None:
    """Merged files and files with the same code are listed by the caller, not as UPDATED."""
    entry: files_ops.TVerifiedSourceFileEntry = {"commit_sha": "", "git_sha": "", "sha3_256": ""}
    modified = {name: entry for name in ("merged.py", "same.py", "conflict.py", "plain.py")}
    with echo.always_choose(False, "c"):
        with io.StringIO() as buf, contextlib.redirect_stdout(buf):
            res, sel_modified, _ = _select_source_files(
                "pipedrive", modified, {}, ["conflict.py"], [], ["merged.py"], ["same.py"]
            )
            _out = buf.getvalue()
    assert res == "keep-current"
    updated_line = next(line for line in _out.splitlines() if "files are UPDATED" in line)
    assert "plain.py" in updated_line
    assert "merged.py" not in updated_line and "same.py" not in updated_line
    assert set(sel_modified) == {"merged.py", "same.py", "plain.py"}


def test_update_source_no_conflict(repo_dir: str, workspace_files: FileStorage) -> None:
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    with git.get_repo(repo_dir) as repo:
        assert git.is_clean_and_synced(repo) is True

    # a case of a new commit to existing file

    # get local index
    local_index = files_ops.load_verified_sources_local_index("pipedrive")
    # modify file in original dir
    assert get_test_storage_root() in repo_dir
    new_content = '"""New docstrings"""'
    mod_local_path = os.path.join("pipedrive", "__init__.py")
    mod_remote_path = os.path.join(SOURCES_MODULE_NAME, mod_local_path)
    assert workspace_files.has_file(mod_local_path)
    _, commit = modify_and_commit_file(repo_dir, mod_remote_path, content=new_content)
    config_toml = workspace_files.load(os.path.join(".dlt", CONFIG_TOML))
    # update without conflict
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.update_source_command("pipedrive", repo_dir)
        _out = buf.getvalue()
    assert "Verified source pipedrive was updated to the newest version!" in _out
    assert "Add the required dependencies to requirements.txt" in _out
    # only source files change
    assert workspace_files.load(os.path.join(".dlt", CONFIG_TOML)) == config_toml
    # was file copied
    assert workspace_files.load(mod_local_path) == new_content
    with git.get_repo(repo_dir) as repo:
        assert git.is_clean_and_synced(repo) is False
        assert git.is_dirty(repo) is False
    new_local_index = files_ops.load_verified_sources_local_index("pipedrive")
    assert new_local_index["is_dirty"] is False
    assert new_local_index["last_commit_sha"] == commit.hexsha
    assert new_local_index["files"][mod_local_path]["commit_sha"] == commit.hexsha
    assert (
        new_local_index["files"][mod_local_path]["sha3_256"]
        == hashlib.sha3_256(bytes(new_content, encoding="ascii")).hexdigest()
    )
    assert (
        new_local_index["files"][mod_local_path]["git_sha"]
        != local_index["files"][mod_local_path]["git_sha"]
    )
    # all the other files must keep the old hashes
    for old_f, new_f in zip(local_index["files"].items(), new_local_index["files"].items()):
        # assert new_f[1]["commit_sha"] == commit.hexsha
        if old_f[0] != mod_local_path:
            assert old_f[1]["git_sha"] == new_f[1]["git_sha"]
            assert old_f[1]["sha3_256"] == new_f[1]["sha3_256"]

    # repeat the same: no files to update
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        assert _init_command.update_source_command("pipedrive", repo_dir) is None
        _out = buf.getvalue()
    assert "Verified source pipedrive is up to date." in _out

    # delete file
    repo_storage = FileStorage(repo_dir)
    repo_storage.delete(mod_remote_path)
    _init_command.update_source_command("pipedrive", repo_dir)
    # file should be deleted
    assert not workspace_files.has_file(mod_local_path)

    # new file
    new_local_path = os.path.join("pipedrive", "__init__X.py")
    new_remote_path = os.path.join(SOURCES_MODULE_NAME, new_local_path)
    repo_storage.save(new_remote_path, new_content)
    _init_command.update_source_command("pipedrive", repo_dir)
    # was file copied
    assert workspace_files.load(new_local_path) == new_content

    # deleting the source folder will fully reload
    workspace_files.delete_folder("pipedrive", recursively=True)
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.init_command("pipedrive", "duckdb", repo_dir)
        _out = buf.getvalue()
    # source was added anew
    assert "was added to your project!" in _out
    assert workspace_files.has_folder("pipedrive")
    # files are there
    assert workspace_files.load(new_local_path) == new_content


@pytest.mark.parametrize("on_conflict", ["skip", "keep-incoming", "keep-current"])
def test_update_source_conflict(
    repo_dir: str, workspace_files: FileStorage, on_conflict: TConflictResolution
) -> None:
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    repo_storage = FileStorage(repo_dir)
    mod_local_path = os.path.join("pipedrive", "__init__.py")
    mod_remote_path = os.path.join(SOURCES_MODULE_NAME, mod_local_path)
    mod_local_path_2 = os.path.join("pipedrive", "__init__X.py")
    mod_remote_path_2 = os.path.join(SOURCES_MODULE_NAME, "pipedrive", "__init__X.py")
    # change remote
    repo_storage.save(mod_remote_path, "'''VERSION 1'''")
    repo_storage.save(mod_remote_path_2, "'''VERSION 3'''")
    # change local
    workspace_files.save(mod_local_path, "'''VERSION 2'''")

    _out = _update_with_output(repo_dir, on_conflict, fails=on_conflict == "skip")

    # both sides replace the whole file
    assert "were MERGED with incoming changes" not in _out
    assert "CONFLICT with the newest version" in _out
    if on_conflict == "skip":
        assert "Skipping the update. No files were changed." in _out
        # the user is told where to find the newest version
        assert "dlt did not update verified source pipedrive" in _out
        assert "Merge the incoming changes from" in _out
        assert os.path.join(SOURCES_MODULE_NAME, "pipedrive") in _out
        assert "init pipedrive --update" in _out
        # local not touched
        assert workspace_files.load(mod_local_path) == "'''VERSION 2'''"
        assert not workspace_files.has_file(mod_local_path_2)
        return
    if on_conflict == "keep-incoming":
        assert "conflicting files are replaced with the newest version" in _out
        assert workspace_files.load(mod_local_path) == "'''VERSION 1'''"
    else:
        assert "Keeping the current version of conflicting files" in _out
        assert "did not get the incoming changes" in _out
        assert "was updated to the newest version, except for the conflicting files" in _out
        # modifications kept
        assert workspace_files.load(mod_local_path) == "'''VERSION 2'''"
    # remote changes without conflicts applied
    assert workspace_files.load(mod_local_path_2) == "'''VERSION 3'''"
    # the index has the newest version of all files, also of the kept ones
    local_index = files_ops.load_verified_sources_local_index("pipedrive")
    assert local_index["files"][mod_local_path]["sha3_256"] == (
        hashlib.sha3_256(repo_storage.load(mod_remote_path).encode()).hexdigest()
    )
    assert "Verified source pipedrive is up to date." in _update_with_output(repo_dir)


PIPEDRIVE_INIT_PATH = os.path.join("pipedrive", "__init__.py")
PIPEDRIVE_INIT_REMOTE_PATH = os.path.join(SOURCES_MODULE_NAME, PIPEDRIVE_INIT_PATH)
PIPEDRIVE_VERSION_PATH = os.path.join("pipedrive", files_ops.SOURCE_VERSION_FILE)
PIPEDRIVE_VERSION_REMOTE_PATH = os.path.join(SOURCES_MODULE_NAME, PIPEDRIVE_VERSION_PATH)


def _update_with_output(
    repo_dir: str, on_conflict: Optional[TConflictResolution] = None, fails: bool = False
) -> str:
    """Updates pipedrive and returns the output, prompts take the default. When `fails`, the
    update must fail."""
    with echo.always_choose(True, None):
        with io.StringIO() as buf, contextlib.redirect_stdout(buf):
            if fails:
                with pytest.raises(CliCommandException):
                    _init_command.update_source_command(
                        "pipedrive", repo_dir, on_conflict=on_conflict
                    )
            else:
                _init_command.update_source_command("pipedrive", repo_dir, on_conflict=on_conflict)
            return buf.getvalue()


def test_update_source_merge(repo_dir: str, workspace_files: FileStorage) -> None:
    """Local and incoming changes that do not overlap are merged without a prompt, also on the
    next update."""
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    original = workspace_files.load(PIPEDRIVE_INIT_PATH)
    workspace_files.save(PIPEDRIVE_INIT_PATH, "# local change\n" + original)
    upstream = original + "\n# upstream change\n"
    _, commit = modify_and_commit_file(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content=upstream)

    _out = _update_with_output(repo_dir)
    assert "were MERGED with incoming changes" in _out
    assert "Review the merged files" in _out
    assert "Skipping" not in _out
    assert workspace_files.load(PIPEDRIVE_INIT_PATH) == "# local change\n" + upstream
    # the index has the incoming file, the next update merges with it
    entry = files_ops.load_verified_sources_local_index("pipedrive")["files"][PIPEDRIVE_INIT_PATH]
    assert entry["commit_sha"] == commit.hexsha
    with open(os.path.join(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH), "rb") as f:
        assert entry["sha3_256"] == hashlib.sha3_256(f.read()).hexdigest()

    upstream_2 = upstream + "# second upstream change\n"
    modify_and_commit_file(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content=upstream_2)
    _out = _update_with_output(repo_dir)
    assert "were MERGED with incoming changes" in _out
    assert workspace_files.load(PIPEDRIVE_INIT_PATH) == "# local change\n" + upstream_2


@pytest.mark.parametrize("on_conflict", ["skip", "keep-incoming", "keep-current"])
def test_update_source_merge_with_conflict(
    repo_dir: str, workspace_files: FileStorage, on_conflict: TConflictResolution
) -> None:
    """Keep current and keep incoming write a merged file next to a conflicting one, skip writes
    neither."""
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    conflict_path = next(
        f
        for f in files_ops.load_verified_sources_local_index("pipedrive")["files"]
        if f.endswith(".py") and f != PIPEDRIVE_INIT_PATH
    )
    original = workspace_files.load(PIPEDRIVE_INIT_PATH)
    local = "# local change\n" + original
    upstream = original + "\n# upstream change\n"
    workspace_files.save(PIPEDRIVE_INIT_PATH, local)
    workspace_files.save(conflict_path, "'''LOCAL'''")
    modify_and_commit_file(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content=upstream)
    modify_and_commit_file(
        repo_dir, os.path.join(SOURCES_MODULE_NAME, conflict_path), content="'''UPSTREAM'''"
    )

    _out = _update_with_output(repo_dir, on_conflict, fails=on_conflict == "skip")
    assert "were MERGED with incoming changes" in _out
    assert "CONFLICT with the newest version" in _out
    if on_conflict == "skip":
        assert "Review the merged files" not in _out
        assert workspace_files.load(PIPEDRIVE_INIT_PATH) == local
        assert workspace_files.load(conflict_path) == "'''LOCAL'''"
    else:
        assert "Review the merged files" in _out
        assert workspace_files.load(PIPEDRIVE_INIT_PATH) == "# local change\n" + upstream
        expected_conflict = "'''UPSTREAM'''" if on_conflict == "keep-incoming" else "'''LOCAL'''"
        assert workspace_files.load(conflict_path) == expected_conflict


def test_update_source_merge_invalid_python(repo_dir: str, workspace_files: FileStorage) -> None:
    """Changes that do not overlap but produce invalid python code are a conflict."""
    prefix = FileStorage(repo_dir).load(PIPEDRIVE_INIT_REMOTE_PATH).rstrip("\n") + "\n\n\n"
    copied_block = "def f(a):\n    if a:\n        x = 1\n\n    y = 2\n\n    z = 3\n"
    # local indents `y`, incoming removes the `if`: a merge leaves `y` with an unexpected indent
    local_block = copied_block.replace("\n    y = 2", "\n        y = 2")
    incoming_block = copied_block.replace("    if a:\n        x = 1\n", "    x = 1\n")
    modify_and_commit_file(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content=prefix + copied_block)
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    workspace_files.save(PIPEDRIVE_INIT_PATH, prefix + local_block)
    modify_and_commit_file(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content=prefix + incoming_block)

    _out = _update_with_output(repo_dir)
    assert "were MERGED with incoming changes" not in _out
    assert "CONFLICT with the newest version" in _out
    assert "Keeping the current version of conflicting files" in _out
    assert workspace_files.load(PIPEDRIVE_INIT_PATH) == prefix + local_block


@pytest.mark.parametrize(
    "local_block,is_updated",
    [
        pytest.param(
            'def f(a):\n    """Local docstring."""\n    return (\n        a + 1  # local note\n  '
            "  )\n",
            True,
            id="formatting-comment-docstring",
        ),
        pytest.param("def f(a):\n    return (\n        a + 3\n    )\n", False, id="code-edit"),
    ],
)
def test_update_source_same_code(
    repo_dir: str, workspace_files: FileStorage, local_block: str, is_updated: bool
) -> None:
    """When local and incoming changes overlap, a python file whose code did not change locally
    takes the incoming file."""
    prefix = FileStorage(repo_dir).load(PIPEDRIVE_INIT_REMOTE_PATH).rstrip("\n") + "\n\n\n"
    copied = prefix + "def f(a):\n    return a + 1\n"
    incoming = prefix + "def f(a):\n    return a + 2\n"
    modify_and_commit_file(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content=copied)
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    workspace_files.save(PIPEDRIVE_INIT_PATH, prefix + local_block)
    modify_and_commit_file(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content=incoming)

    _out = _update_with_output(repo_dir)
    assert "were MERGED with incoming changes" not in _out
    if is_updated:
        assert "only in formatting, comments or docstrings" in _out
        assert "CONFLICT" not in _out
        assert workspace_files.load(PIPEDRIVE_INIT_PATH) == incoming
    else:
        assert "only in formatting, comments or docstrings" not in _out
        assert "CONFLICT with the newest version" in _out
        assert workspace_files.load(PIPEDRIVE_INIT_PATH) == prefix + local_block


def test_update_source_merge_without_copied_file(
    repo_dir: str, workspace_files: FileStorage
) -> None:
    """A source copied from a repo with uncommitted changes has no copied file to merge with."""
    repo_storage = FileStorage(repo_dir)
    dirty = repo_storage.load(PIPEDRIVE_INIT_REMOTE_PATH) + "\n# uncommitted change\n"
    repo_storage.save(PIPEDRIVE_INIT_REMOTE_PATH, dirty)
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    workspace_files.save(PIPEDRIVE_INIT_PATH, "# local change\n" + dirty)
    modify_and_commit_file(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content=dirty + "# upstream\n")

    _out = _update_with_output(repo_dir)
    assert "were MERGED with incoming changes" not in _out
    assert "CONFLICT with the newest version" in _out
    assert workspace_files.load(PIPEDRIVE_INIT_PATH) == "# local change\n" + dirty


@pytest.mark.parametrize("versioned", [True, False], ids=["versioned", "unversioned"])
def test_update_source_merge_by_hand(
    repo_dir: str, workspace_files: FileStorage, versioned: bool
) -> None:
    """Files the user merged by hand after a skipped update are kept and the source is up to
    date after the next update."""
    if versioned:
        _commit_pipedrive_version(repo_dir, "1.0.0")
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    original = workspace_files.load(PIPEDRIVE_INIT_PATH)
    # both sides add a different line at the same place
    workspace_files.save(PIPEDRIVE_INIT_PATH, "LOCAL = 1\n" + original)
    modify_and_commit_file(
        repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content="UPSTREAM = 1\n" + original
    )
    if versioned:
        _commit_pipedrive_version(repo_dir, "2.0.0")

    _out = _update_with_output(repo_dir, "skip", fails=True)
    assert "CONFLICT with the newest version" in _out
    hand_merged = "UPSTREAM = 1\nLOCAL = 1\n" + original
    workspace_files.save(PIPEDRIVE_INIT_PATH, hand_merged)

    # the update still conflicts with the copied file, keep current leaves the hand merged file
    _out = _update_with_output(repo_dir)
    assert "CONFLICT with the newest version" in _out
    if versioned:
        # version.py has incoming changes without a conflict
        assert (
            "was updated from 1.0.0 to 2.0.0, except for the conflicting files that keep the"
            " current version"
            in _out
        )
    else:
        assert "was marked as updated to the newest version. No files were changed" in _out
    assert workspace_files.load(PIPEDRIVE_INIT_PATH) == hand_merged
    sources_storage = FileStorage(os.path.join(repo_dir, SOURCES_MODULE_NAME))
    [update] = files_ops.fetch_verified_source_updates(
        sources_storage, files_ops.fetch_installed_verified_sources()
    )
    assert update["status"] == "up_to_date"
    assert "Verified source pipedrive is up to date." in _update_with_output(repo_dir)
    assert workspace_files.load(PIPEDRIVE_INIT_PATH) == hand_merged


@pytest.mark.parametrize(
    "host,update_cmd",
    [("dlt", "dlt init pipedrive --update"), ("dlthub", "dlthub pipeline update pipedrive")],
    ids=["dlt", "dlthub"],
)
def test_init_installed_source_fails(
    repo_dir: str, workspace_files: FileStorage, host: str, update_cmd: str
) -> None:
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    echo.set_cli_host_name(host)
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        with pytest.raises(CliCommandException):
            _init_command.init_command("pipedrive", "duckdb", repo_dir)
        _out = buf.getvalue()
    assert "dlt did not add verified source pipedrive because it is already in your project" in _out
    assert update_cmd in _out


def test_update_source_not_installed() -> None:
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        with pytest.raises(CliCommandException):
            _init_command.update_source_command("pipedrive", DEFAULT_VERIFIED_SOURCES_REPO)
        with pytest.raises(CliCommandException):
            _init_command.list_source_updates_command(
                DEFAULT_VERIFIED_SOURCES_REPO, source_name="pipedrive"
            )
        _init_command.list_source_updates_command(DEFAULT_VERIFIED_SOURCES_REPO)
        _out = buf.getvalue()
    assert "dlt cannot update verified source pipedrive because it is not in your project" in _out
    assert "Verified source pipedrive is not in your project" in _out
    assert "dlt init pipedrive <destination>" in _out
    assert "There are no verified sources in your project." in _out


def _commit_pipedrive_version(repo_dir: str, version: str) -> None:
    FileStorage(repo_dir).save(PIPEDRIVE_VERSION_REMOTE_PATH, f'__version__ = "{version}"\n')
    # the git command reads the index of a sparse checkout, which GitPython cannot
    with Repo(repo_dir) as repo, repo.git.custom_environment(**COMMIT_IDENTITY):
        repo.git.add(Path(PIPEDRIVE_VERSION_REMOTE_PATH).as_posix())
        repo.git.commit("-m", f"pipedrive {version}")


def test_update_source_version(repo_dir: str, workspace_files: FileStorage) -> None:
    _commit_pipedrive_version(repo_dir, "1.0.0")
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    assert files_ops.load_verified_sources_local_index("pipedrive")["version"] == "1.0.0"
    installed = files_ops.fetch_installed_verified_sources()
    assert [(info["name"], info.get("version")) for info in installed] == [("pipedrive", "1.0.0")]
    sources_storage = FileStorage(os.path.join(repo_dir, SOURCES_MODULE_NAME))
    [update] = files_ops.fetch_verified_source_updates(sources_storage, installed)
    assert update["status"] == "up_to_date"

    # new version in the repository
    _commit_pipedrive_version(repo_dir, "1.1.0")
    [update] = files_ops.fetch_verified_source_updates(sources_storage, installed)
    assert update["status"] == "update_available"
    assert update["available"]["version"] == "1.1.0"
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.list_source_updates_command(repo_dir)
        _init_command.list_sources_command(repo_dir)
        _out = buf.getvalue()
    assert "pipedrive: 1.0.0 -> 1.1.0 (update available)" in _out
    assert "dlt init <source> --update" in _out
    assert re.search(
        r"^pipedrive 1\.1\.0: .+ \[installed 1\.0\.0, update available\]$", _out, re.MULTILINE
    )

    _out = _update_with_output(repo_dir)
    assert "Verified source pipedrive was updated from 1.0.0 to 1.1.0!" in _out
    assert workspace_files.load(PIPEDRIVE_VERSION_PATH) == '__version__ = "1.1.0"\n'
    assert files_ops.load_verified_sources_local_index("pipedrive")["version"] == "1.1.0"
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.list_source_updates_command(repo_dir, source_name="pipedrive")
        _out = buf.getvalue()
    assert "pipedrive: 1.1.0 (up to date)" in _out

    # a different version with the same files is an update that only changes the index
    dot_sources = files_ops._load_dot_sources()
    dot_sources["sources"]["pipedrive"]["version"] = "1.0.0"
    files_ops._save_dot_sources(dot_sources)
    [update] = files_ops.fetch_verified_source_updates(
        sources_storage, files_ops.fetch_installed_verified_sources()
    )
    assert update["status"] == "update_available"
    _out = _update_with_output(repo_dir)
    assert "Verified source pipedrive was updated from 1.0.0 to 1.1.0!" in _out
    assert files_ops.load_verified_sources_local_index("pipedrive")["version"] == "1.1.0"
    assert "Verified source pipedrive is up to date." in _update_with_output(repo_dir)

    # an index written by an older dlt version has no version, the copied file has it
    dot_sources = files_ops._load_dot_sources()
    del dot_sources["sources"]["pipedrive"]["version"]
    files_ops._save_dot_sources(dot_sources)
    assert files_ops.fetch_installed_verified_sources()[0]["version"] == "1.1.0"

    # the source is broken or was removed from the repository
    for remove in ("pipedrive_pipeline.py", "pipedrive"):
        if sources_storage.has_folder(remove):
            sources_storage.delete_folder(remove, recursively=True)
        else:
            sources_storage.delete(remove)
        [update] = files_ops.fetch_verified_source_updates(
            sources_storage, files_ops.fetch_installed_verified_sources()
        )
        assert update["status"] == "not_in_repository"
        assert "available" not in update
        _out = _update_with_output(repo_dir, fails=True)
        assert "dlt cannot update verified source pipedrive" in _out


@pytest.mark.parametrize(
    "content,version",
    [
        pytest.param('__version__ = "1.0.0"\n', "1.0.0", id="assign"),
        pytest.param('__version__: str = "1.0.0"\n', "1.0.0", id="annotated-assign"),
        pytest.param("__version__ = \n", None, id="syntax-error"),
        pytest.param('VERSION = "1.0.0"\n', None, id="no-version"),
        pytest.param(None, None, id="no-version-file"),
    ],
)
def test_get_source_version(content: Optional[str], version: Optional[str]) -> None:
    storage = FileStorage(os.path.join(get_test_storage_root(), "source_version"), makedirs=True)
    storage.create_folder("my_source", exists_ok=True)
    if content is not None:
        storage.save(os.path.join("my_source", files_ops.SOURCE_VERSION_FILE), content)
    assert files_ops.get_source_version(storage, "my_source") == version


def test_update_source_reinstall(repo_dir: str, workspace_files: FileStorage) -> None:
    _commit_pipedrive_version(repo_dir, "1.0.0")
    _init_command.init_command("pipedrive", "duckdb", repo_dir)
    original = workspace_files.load(PIPEDRIVE_INIT_PATH)
    local = "# local change\n" + original
    workspace_files.save(PIPEDRIVE_INIT_PATH, local)
    user_file = os.path.join("pipedrive", "my_helpers.py")
    workspace_files.save(user_file, "x = 1\n")
    # the repository changes and drops files without a new version
    upstream = original + "\n# upstream change\n"
    modify_and_commit_file(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH, content=upstream)
    dropped_path = os.path.join("pipedrive", "README.md")
    with Repo(repo_dir) as repo, repo.git.custom_environment(**COMMIT_IDENTITY):
        repo.git.rm(Path(SOURCES_MODULE_NAME, dropped_path).as_posix())
        repo.git.commit("-m", "drop readme")

    # a source with a version is up to date at the newest version
    sources_storage = FileStorage(os.path.join(repo_dir, SOURCES_MODULE_NAME))
    [update] = files_ops.fetch_verified_source_updates(
        sources_storage, files_ops.fetch_installed_verified_sources()
    )
    assert update["status"] == "up_to_date"
    assert "Verified source pipedrive is up to date." in _update_with_output(repo_dir)
    assert workspace_files.load(PIPEDRIVE_INIT_PATH) == local

    # reinstall overwrites all files without a prompt and deletes the dropped ones
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.update_source_command("pipedrive", repo_dir, reinstall=True)
    assert workspace_files.load(PIPEDRIVE_INIT_PATH) == upstream
    assert not workspace_files.has_file(dropped_path)
    # files added by the user stay
    assert workspace_files.load(user_file) == "x = 1\n"
    local_index = files_ops.load_verified_sources_local_index("pipedrive")
    assert dropped_path not in local_index["files"]
    with open(os.path.join(repo_dir, PIPEDRIVE_INIT_REMOTE_PATH), "rb") as f:
        assert local_index["files"][PIPEDRIVE_INIT_PATH]["sha3_256"] == (
            hashlib.sha3_256(f.read()).hexdigest()
        )


def test_get_copied_file() -> None:
    repo_path = os.path.join(get_test_storage_root(), "copied_file_repo")
    with Repo.init(repo_path) as repo:
        # the file below is not checked out, keep line endings of the blob on all platforms
        with repo.config_writer() as config:
            config.set_value("core", "autocrlf", "false")
        file_path = os.path.join(repo_path, "module.py")
        with open(file_path, "wb") as f:
            f.write(b"x = 1\n")
        repo.index.add(["module.py"])
        repo.index.commit("add module")
        git_sha = repo.head.commit.tree["module.py"].hexsha
        sha3 = hashlib.sha3_256(b"x = 1\n").hexdigest()
        entry: files_ops.TVerifiedSourceFileEntry = {
            "commit_sha": repo.head.commit.hexsha,
            "git_sha": git_sha,
            "sha3_256": sha3,
        }

        # the trailing newline is kept
        assert files_ops.get_copied_file(repo, file_path, entry) == b"x = 1\n"
        assert files_ops.get_copied_file(repo, file_path, {**entry, "git_sha": None}) is None
        wrong_hash = hashlib.sha3_256(b"x = 2\n").hexdigest()
        assert files_ops.get_copied_file(repo, file_path, {**entry, "sha3_256": wrong_hash}) is None
        unknown_blob = {**entry, "git_sha": "0" * 40}
        assert files_ops.get_copied_file(repo, file_path, unknown_blob) is None  # type: ignore[arg-type]

        # a checkout converts line endings, the index has the hash of the converted file
        with repo.config_writer() as config:
            config.set_value("core", "autocrlf", "true")
        crlf_entry = {**entry, "sha3_256": hashlib.sha3_256(b"x = 1\r\n").hexdigest()}
        assert files_ops.get_copied_file(repo, file_path, crlf_entry) == b"x = 1\r\n"  # type: ignore[arg-type]


def test_init_pyproject_toml(repo_dir: str, workspace_files: FileStorage) -> None:
    # add pyproject.toml to trigger dependency system
    workspace_files.save(cli_utils.PYPROJECT_TOML, "# toml")
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.init_command("google_sheets", "bigquery", repo_dir)
        _out = buf.getvalue()
    assert "pyproject.toml" in _out
    assert "google-api-python-client" in _out
    assert "uv add" in _out
    assert "dlt[bigquery]" in _out


def test_init_requirements_text(repo_dir: str, workspace_files: FileStorage) -> None:
    # add pyproject.toml to trigger dependency system
    workspace_files.save(cli_utils.REQUIREMENTS_TXT, "# requirements")
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.init_command("google_sheets", "bigquery", repo_dir)
        _out = buf.getvalue()
    assert "requirements.txt" in _out
    assert "google-api-python-client" in _out
    assert "pip3 install" in _out


# def test_pipeline_template_sources_in_single_file(
#     repo_dir: str, workspace_files: FileStorage
# ) -> None:
#     _init_command.init_command("debug", "bigquery", repo_dir)
#     # SourceReference.SOURCES now contains the sources from pipeline.py which simulates loading from two places
#     with pytest.raises(CliCommandException) as cli_ex:
#         _init_command.init_command("arrow", "redshift", repo_dir)
#     assert "In init scripts you must declare all sources and resources in single file." in str(
#         cli_ex.value
#     )


def test_incompatible_dlt_version_warning(repo_dir: str, workspace_files: FileStorage) -> None:
    with mock.patch.object(SourceRequirements, "current_dlt_version", return_value="0.1.1"):
        with io.StringIO() as buf, contextlib.redirect_stdout(buf):
            _init_command.init_command("facebook_ads", "bigquery", repo_dir)
            _out = buf.getvalue()

    assert (
        "WARNING: This pipeline requires a newer version of dlt than your installed version"
        " (0.1.1)."
        in _out
    )


def test_init_dlthub_prefix_fallback(repo_dir: str, workspace_files: FileStorage) -> None:
    """dlthub: prefix uses context_rest_api template with AST renames and a deprecation warning."""
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        _init_command.init_command("dlthub:github", "duckdb", repo_dir)
        _out = buf.getvalue()

    assert "deprecated" in _out.lower()
    assert "dlt ai init" in _out
    assert "github" in _out
    # should have used the context_rest_api template, output named after display name
    assert workspace_files.has_file("github_pipeline.py")
    # AST rewriting should have renamed pipeline_name and source functions
    script = workspace_files.load("github_pipeline.py")
    assert "github_pipeline" in script
    assert "github_rest_api_source" in script


def assert_init_files(
    workspace_files: FileStorage,
    pipeline_name: str,
    destination_name: str,
    dependency_destination: Optional[str] = None,
) -> PipelineScriptVisitor:
    visitor, _ = assert_common_files(workspace_files, pipeline_name + ".py", destination_name)
    assert not workspace_files.has_folder(pipeline_name)
    assert_requirements_txt(workspace_files, dependency_destination or destination_name)
    return visitor


def assert_requirements_txt(workspace_files: FileStorage, destination_name: str) -> None:
    # check requirements
    assert workspace_files.has_file(cli_utils.REQUIREMENTS_TXT)
    assert "dlt" in workspace_files.load(cli_utils.REQUIREMENTS_TXT)
    # dlt dependency specifies destination_name as extra
    source_requirements = SourceRequirements.from_string(
        workspace_files.load(cli_utils.REQUIREMENTS_TXT)
    )
    assert destination_name in source_requirements.dlt_requirement.extras
    # Check that at least some version range is specified
    assert len(source_requirements.dlt_requirement.specifier) >= 1


def assert_index_version_constraint(workspace_files: FileStorage, source_name: str) -> None:
    # check dlt version constraint in .sources index for given source matches the one in requirements.txt
    local_index = files_ops.load_verified_sources_local_index(source_name)
    index_constraint = local_index["dlt_version_constraint"]
    assert (
        index_constraint
        == SourceRequirements.from_string(
            workspace_files.load(cli_utils.REQUIREMENTS_TXT)
        ).dlt_version_constraint()
    )


def assert_source_files(
    workspace_files: FileStorage,
    source_name: str,
    destination_name: str,
    has_source_section: bool = True,
) -> Tuple[PipelineScriptVisitor, SecretsTomlProvider]:
    visitor, secrets = assert_common_files(
        workspace_files, source_name + "_pipeline.py", destination_name
    )
    assert workspace_files.has_folder(source_name) == (
        source_name not in [*CORE_SOURCES, *TEMPLATES]
    )
    source_secrets = secrets.get_value(source_name, type, None, source_name)
    if has_source_section:
        assert source_secrets is not None
    else:
        assert source_secrets is None
    local_index = files_ops.load_verified_sources_local_index(source_name)
    for file_entry in local_index["files"].values():
        # all files have the newest commit (first time clone)
        assert file_entry["commit_sha"] == local_index["last_commit_sha"]
        # sha1
        assert len(HexBytes(file_entry["commit_sha"])) == 20
        # git sha
        assert len(HexBytes(file_entry["git_sha"])) == 20
        # sha3
        assert len(HexBytes(file_entry["sha3_256"])) == 32

    return visitor, secrets


def assert_common_files(
    workspace_files: FileStorage, pipeline_script: str, destination_name: str
) -> Tuple[PipelineScriptVisitor, SecretsTomlProvider]:
    # cwd must be project files - otherwise assert won't work
    assert os.getcwd() == workspace_files.storage_path
    assert workspace_files.has_file(utils.make_dlt_settings_path(SECRETS_TOML))
    assert workspace_files.has_file(utils.make_dlt_settings_path(CONFIG_TOML))
    assert workspace_files.has_file(".gitignore")
    assert workspace_files.has_file(pipeline_script)
    # inspect script
    visitor = cli_utils.parse_init_script(
        "test", workspace_files.load(pipeline_script), pipeline_script
    )
    # check destinations
    for args in visitor.known_calls[n.PIPELINE]:
        assert args.arguments["destination"].value == destination_name
    # load secrets
    secrets = SecretsTomlProvider(settings_dir=dlt.current.run_context().settings_dir)
    if destination_name not in ["duckdb", "dummy"]:
        # destination is there
        assert secrets.get_value(destination_name, type, None, "destination") is not None
    # certain values are never there
    for not_there in [
        "destination_name",
        "default_schema_name",
        "as_staging",
        "staging_config",
        "dataset_name",
    ]:
        assert secrets.get_value(not_there, type, None, "destination", destination_name)[0] is None

    return visitor, secrets


def test_invoke_init_chess_and_template(
    legacy_workspace_context, script_runner: ScriptRunner
) -> None:
    result = script_runner.run(["dlt", "init", "chess", "dummy"])
    assert "Verified source chess was added to your project!" in result.stdout
    assert result.returncode == 0
    result = script_runner.run(["dlt", "init", "debug_pipeline", "dummy"])
    assert "Your new pipeline debug_pipeline is ready to be customized!" in result.stdout
    assert result.returncode == 0


def test_invoke_list_sources(legacy_workspace_context, script_runner: ScriptRunner) -> None:
    known_sources = ["chess", "sql_database", "google_sheets", "pipedrive"]
    result = script_runner.run(["dlt", "init", "--list-sources"])
    assert result.returncode == 0
    for known_source in known_sources:
        assert known_source in result.stdout
    result = script_runner.run(["dlt", "init", "--list-init-templates"])
    assert result.returncode == 0
    for template in TEMPLATES:
        assert template in result.stdout


def test_invoke_update_source(legacy_workspace_context, script_runner: ScriptRunner) -> None:
    result = script_runner.run(["dlt", "init", "chess", "dummy"])
    assert result.returncode == 0
    # an installed source is not added again
    result = script_runner.run(["dlt", "init", "chess", "dummy"])
    assert result.returncode != 0
    assert "dlt init chess --update" in result.stdout
    result = script_runner.run(["dlt", "init", "chess", "--update"])
    assert result.returncode == 0
    assert "Verified source chess is up to date." in result.stdout
    result = script_runner.run(["dlt", "init", "chess", "--update", "--on-conflict", "skip"])
    assert result.returncode == 0
    assert "Verified source chess is up to date." in result.stdout
    result = script_runner.run(["dlt", "init", "--list-sources", "--update"])
    assert result.returncode == 0
    assert "chess: " in result.stdout
    assert "(up to date)" in result.stdout
    # update does not take a destination
    result = script_runner.run(["dlt", "init", "chess", "dummy", "--update"])
    assert result.returncode != 0
    # conflict options work only with update and not together
    result = script_runner.run(["dlt", "init", "chess", "dummy", "--reinstall"])
    assert result.returncode != 0
    assert "work only with --update" in result.stdout
    result = script_runner.run(
        ["dlt", "init", "chess", "--update", "--reinstall", "--on-conflict", "keep-current"]
    )
    assert result.returncode != 0
    assert "not allowed with argument" in result.stderr
