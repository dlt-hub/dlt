import ast
import fnmatch
import hashlib
import os
import tempfile
import yaml
import posixpath
from importlib.resources import files
from pathlib import Path
from typing import Dict, NamedTuple, Optional, Sequence, Tuple, List, Literal
from dlt._workspace.cli.exceptions import VerifiedSourceRepoError

from dlt.common.libs import git
from dlt.common.runtime import run_context
from dlt.common.storages import FileStorage
from dlt.common.typing import NotRequired, TypedDict

from dlt.common.reflection.utils import (
    dump_code_without_docstrings,
    evaluate_node_literal,
    get_module_docstring,
)

from dlt._workspace.cli import utils
from dlt._workspace.cli.requirements import SourceRequirements
from dlt._workspace.typing import TVerifiedSourceInfo, TVerifiedSourceUpdateInfo

TSourceType = Literal["core", "verified", "template"]

SOURCES_INIT_INFO_ENGINE_VERSION = 1

SOURCES_MODULE_NAME = "sources"
TEMPLATES_MODULE_NAME = "_templates"
CORE_SOURCE_TEMPLATE_MODULE_NAME = "_core_source_templates"
SINGLE_FILE_TEMPLATE_MODULE_NAME = "_single_file_templates"

SOURCES_INIT_INFO_FILE = ".sources"
IGNORE_FILES = ["*.py[cod]", "*$py.class", "__pycache__", "py.typed", "requirements.txt"]
IGNORE_VERIFIED_SOURCES = [".*", "_*"]
IGNORE_CORE_SOURCES = [
    ".*",
    "_*",
    "helpers",
    SINGLE_FILE_TEMPLATE_MODULE_NAME,
    CORE_SOURCE_TEMPLATE_MODULE_NAME,
]
PIPELINE_FILE_SUFFIX = "_pipeline.py"
SOURCE_VERSION_FILE = "version.py"
# hardcode default template files here
TEMPLATE_FILES = [".gitignore", ".dlt/config.toml"]
DEFAULT_PIPELINE_TEMPLATE = "default_pipeline.py"


class SourceConfiguration(NamedTuple):
    source_type: TSourceType
    source_module_prefix: str
    storage: FileStorage
    src_pipeline_script: str
    dest_pipeline_script: str
    files: List[str]
    requirements: SourceRequirements
    doc: str
    is_default_template: bool
    version: Optional[str] = None


class TVerifiedSourceFileEntry(TypedDict):
    commit_sha: str
    git_sha: str
    sha3_256: str


class TVerifiedSourceFileIndex(TypedDict):
    is_dirty: bool
    last_commit_sha: str
    last_commit_timestamp: str
    files: Dict[str, TVerifiedSourceFileEntry]
    dlt_version_constraint: str
    version: NotRequired[str]


class TVerifiedSourcesFileIndex(TypedDict):
    engine_version: int
    sources: Dict[str, TVerifiedSourceFileIndex]


def _save_dot_sources(index: TVerifiedSourcesFileIndex) -> None:
    with open(utils.make_dlt_settings_path(SOURCES_INIT_INFO_FILE), "w", encoding="utf-8") as f:
        yaml.dump(index, f, allow_unicode=True, default_flow_style=False, sort_keys=False)


def _load_dot_sources() -> TVerifiedSourcesFileIndex:
    try:
        with open(utils.make_dlt_settings_path(SOURCES_INIT_INFO_FILE), "r", encoding="utf-8") as f:
            index: TVerifiedSourcesFileIndex = yaml.safe_load(f)
            if not index:
                raise FileNotFoundError(SOURCES_INIT_INFO_FILE)
            return index
    except FileNotFoundError:
        return {"engine_version": SOURCES_INIT_INFO_ENGINE_VERSION, "sources": {}}


def _merge_remote_index(
    local_index: TVerifiedSourceFileIndex,
    remote_index: TVerifiedSourceFileIndex,
    remote_modified: Dict[str, TVerifiedSourceFileEntry],
    remote_deleted: Dict[str, TVerifiedSourceFileEntry],
) -> TVerifiedSourceFileIndex:
    # update all modified files
    local_index["files"].update(remote_modified)
    # delete all deleted
    for deleted in remote_deleted:
        del local_index["files"][deleted]
    # update global info
    local_index["is_dirty"] = remote_index["is_dirty"]
    local_index["last_commit_sha"] = remote_index["last_commit_sha"]
    local_index["last_commit_timestamp"] = remote_index["last_commit_timestamp"]
    local_index["dlt_version_constraint"] = remote_index["dlt_version_constraint"]
    if "version" in remote_index:
        local_index["version"] = remote_index["version"]
    else:
        local_index.pop("version", None)

    return local_index


def load_verified_sources_local_index(source_name: str) -> TVerifiedSourceFileIndex:
    return _load_dot_sources()["sources"].get(
        source_name,
        {
            "is_dirty": False,
            "last_commit_sha": None,
            "last_commit_timestamp": None,
            "files": {},
            "dlt_version_constraint": ">=0.1.0",
        },
    )


def save_verified_source_local_index(
    source_name: str,
    remote_index: TVerifiedSourceFileIndex,
    remote_modified: Dict[str, TVerifiedSourceFileEntry],
    remote_deleted: Dict[str, TVerifiedSourceFileEntry],
) -> None:
    all_sources = _load_dot_sources()
    local_index = all_sources["sources"].setdefault(source_name, remote_index)
    _merge_remote_index(local_index, remote_index, remote_modified, remote_deleted)
    _save_dot_sources(all_sources)


def _get_repo_file_path(repo: git.Repo, file_path: str) -> str:
    """Gets the posix path of `file_path` relative to the working dir of `repo`"""
    return posixpath.join(*Path(os.path.relpath(file_path, repo.working_dir)).parts)


def get_remote_source_index(
    repo_path: str,
    files: Sequence[str],
    dlt_version_constraint: str,
    version: Optional[str] = None,
) -> TVerifiedSourceFileIndex:
    with git.get_repo(repo_path) as repo:
        tree = repo.tree()
        commit_sha = repo.head.commit.hexsha
        files_sha: Dict[str, TVerifiedSourceFileEntry] = {}
        for file in files:
            posix_file = _get_repo_file_path(repo, os.path.join(repo_path, file))
            try:
                blob_sha3 = tree.join(posix_file).hexsha
            except KeyError:
                # if directory is dirty and we do not have git sha
                blob_sha3 = None

            with open(os.path.join(repo_path, file), "rb") as f:
                file_blob = f.read()
            files_sha[file] = {
                "commit_sha": commit_sha,
                "git_sha": blob_sha3,
                "sha3_256": hashlib.sha3_256(file_blob).hexdigest(),
            }

        index: TVerifiedSourceFileIndex = {
            "is_dirty": git.is_dirty(repo),
            "last_commit_sha": commit_sha,
            "last_commit_timestamp": repo.head.commit.committed_datetime.isoformat(),
            "files": files_sha,
            "dlt_version_constraint": dlt_version_constraint,
        }
        if version:
            index["version"] = version
        return index


def get_sources_names(sources_storage: FileStorage, source_type: TSourceType) -> List[str]:
    candidates: List[str] = []

    if source_type == "template":
        for name in sources_storage.list_folder_files(".", to_root=False):
            if name.endswith(PIPELINE_FILE_SUFFIX):
                candidates.append(name.replace(PIPELINE_FILE_SUFFIX, ""))
    else:
        ignore_cases = IGNORE_VERIFIED_SOURCES if source_type == "verified" else IGNORE_CORE_SOURCES
        for name in [
            n
            for n in sources_storage.list_folder_dirs(".", to_root=False)
            if not any(fnmatch.fnmatch(n, ignore) for ignore in ignore_cases)
        ]:
            # must contain at least one valid python script
            if any(
                f.endswith(".py") for f in sources_storage.list_folder_files(name, to_root=False)
            ):
                candidates.append(name)

    candidates.sort()
    return candidates


def _get_docstring_for_module(sources_storage: FileStorage, source_name: str) -> str:
    # read the docs
    init_py = os.path.join(source_name, utils.MODULE_INIT)
    docstring: str = ""
    if sources_storage.has_file(init_py):
        docstring = get_module_docstring(sources_storage.load(init_py))
        if docstring:
            docstring = docstring.splitlines()[0]
    return docstring


def get_source_version(sources_storage: FileStorage, source_name: str) -> Optional[str]:
    """Reads `__version__` from `version.py` of source `source_name`, `None` if not declared"""
    version_py = os.path.join(source_name, SOURCE_VERSION_FILE)
    if not sources_storage.has_file(version_py):
        return None
    for node in ast.parse(sources_storage.load(version_py)).body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "__version__" for target in node.targets
        ):
            version = evaluate_node_literal(node.value)
            return str(version) if version else None
    return None


def get_template_configuration(
    sources_storage: FileStorage, source_name: str, display_source_name: str
) -> SourceConfiguration:
    destination_pipeline_file_name = display_source_name + PIPELINE_FILE_SUFFIX
    source_pipeline_file_name = source_name + PIPELINE_FILE_SUFFIX

    if not sources_storage.has_file(source_pipeline_file_name):
        source_pipeline_file_name = DEFAULT_PIPELINE_TEMPLATE

    docstring = get_module_docstring(sources_storage.load(source_pipeline_file_name))
    if docstring:
        docstring = docstring.splitlines()[0]
    return SourceConfiguration(
        "template",
        source_pipeline_file_name.replace("pipeline.py", ""),
        sources_storage,
        source_pipeline_file_name,
        destination_pipeline_file_name,
        [],
        SourceRequirements([]),
        docstring,
        source_pipeline_file_name == DEFAULT_PIPELINE_TEMPLATE,
    )


def _get_source_files(sources_storage: FileStorage, source_name: str) -> List[str]:
    """Get all files that belong to source `source_name`"""
    files: List[str] = []
    for root, subdirs, _files in os.walk(sources_storage.make_full_path(source_name)):
        # filter unwanted files
        for subdir in list(subdirs):
            if any(fnmatch.fnmatch(subdir, ignore) for ignore in IGNORE_FILES):
                subdirs.remove(subdir)
        rel_root = sources_storage.to_relative_path(root)
        files.extend(
            [
                os.path.join(rel_root, file)
                for file in _files
                if all(not fnmatch.fnmatch(file, ignore) for ignore in IGNORE_FILES)
            ]
        )
    return files


def get_core_source_configuration(
    sources_storage: FileStorage, source_name: str, eject_source: bool
) -> SourceConfiguration:
    src_pipeline_file_root = Path(os.path.dirname(os.path.realpath(__file__))).parent

    src_pipeline_file = src_pipeline_file_root.joinpath(
        TEMPLATES_MODULE_NAME, CORE_SOURCE_TEMPLATE_MODULE_NAME, source_name + PIPELINE_FILE_SUFFIX
    )
    dest_pipeline_file = source_name + PIPELINE_FILE_SUFFIX
    files: List[str] = _get_source_files(sources_storage, source_name) if eject_source else []

    return SourceConfiguration(
        "core",
        "dlt.sources." + source_name,
        sources_storage,
        str(src_pipeline_file),
        dest_pipeline_file,
        files,
        SourceRequirements([]),
        _get_docstring_for_module(sources_storage, source_name),
        False,
    )


def get_verified_source_configuration(
    sources_storage: FileStorage, source_name: str
) -> SourceConfiguration:
    if not sources_storage.has_folder(source_name):
        raise VerifiedSourceRepoError(
            f"Verified source {source_name} could not be found in the repository", source_name
        )
    # find example script
    example_script = f"{source_name}{PIPELINE_FILE_SUFFIX}"
    if not sources_storage.has_file(example_script):
        raise VerifiedSourceRepoError(
            f"Pipeline example script {example_script} could not be found in the repository",
            source_name,
        )
    files = _get_source_files(sources_storage, source_name)
    # read requirements
    requirements_path = os.path.join(source_name, utils.REQUIREMENTS_TXT)
    if sources_storage.has_file(requirements_path):
        requirements = SourceRequirements.from_string(sources_storage.load(requirements_path))
    else:
        requirements = SourceRequirements([])
    # find requirements
    return SourceConfiguration(
        "verified",
        source_name,
        sources_storage,
        example_script,
        example_script,
        files,
        requirements,
        _get_docstring_for_module(sources_storage, source_name),
        False,
        get_source_version(sources_storage, source_name),
    )


def get_core_sources_storage() -> FileStorage:
    """Get FileStorage for core sources"""
    local_path = (
        Path(os.path.dirname(os.path.realpath(__file__))).parent.parent / SOURCES_MODULE_NAME
    )
    return FileStorage(str(local_path))


def get_single_file_templates_storage() -> FileStorage:
    """Get FileStorage for single file templates."""
    init_path = files("dlt._workspace._templates._single_file_templates")
    return FileStorage(str(init_path))


def gen_index_diff(
    local_index: TVerifiedSourceFileIndex, remote_index: TVerifiedSourceFileIndex
) -> Tuple[
    Dict[str, TVerifiedSourceFileEntry],
    Dict[str, TVerifiedSourceFileEntry],
    Dict[str, TVerifiedSourceFileEntry],
]:
    deleted: Dict[str, TVerifiedSourceFileEntry] = {}
    modified: Dict[str, TVerifiedSourceFileEntry] = {}
    new: Dict[str, TVerifiedSourceFileEntry] = {}

    for name, entry in remote_index["files"].items():
        if name not in local_index["files"]:
            new[name] = entry
        elif entry["sha3_256"] != local_index["files"][name]["sha3_256"]:
            modified[name] = entry

    for name, entry in local_index["files"].items():
        if name not in remote_index["files"]:
            deleted[name] = entry

    return new, modified, deleted


def find_conflict_files(
    local_index: TVerifiedSourceFileIndex,
    remote_new: Dict[str, TVerifiedSourceFileEntry],
    remote_modified: Dict[str, TVerifiedSourceFileEntry],
    remote_deleted: Dict[str, TVerifiedSourceFileEntry],
    dest_storage: FileStorage,
) -> Tuple[List[str], List[str]]:
    """Use files index from .sources to identify modified files via sha3 content hash"""

    conflict_modified: List[str] = []

    def is_file_modified(file: str, entry: TVerifiedSourceFileEntry) -> bool:
        with dest_storage.open_file(file, "rb") as f:
            file_blob = f.read()
        # file exists but was not changed
        return hashlib.sha3_256(file_blob).hexdigest() != entry["sha3_256"]

    for file, entry in remote_new.items():
        if dest_storage.has_file(file):
            # if incoming file is different from local
            if is_file_modified(file, entry):
                conflict_modified.append(file)
        else:
            # file is new local and remote
            pass

    for file, entry in remote_modified.items():
        if dest_storage.has_file(file):
            # if local file was changes and it is different from incoming
            if is_file_modified(file, entry) and is_file_modified(file, local_index["files"][file]):
                conflict_modified.append(file)
        else:
            # file was deleted but is modified on remote
            conflict_modified.append(file)

    conflict_deleted: List[str] = []
    for file, entry in remote_deleted.items():
        if dest_storage.has_file(file):
            if is_file_modified(file, entry):
                conflict_deleted.append(file)
        else:
            # file deleted locally and on remote -> ok
            pass

    return conflict_modified, conflict_deleted


def get_copied_file(
    repo: git.Repo, file_path: str, entry: TVerifiedSourceFileEntry
) -> Optional[bytes]:
    """Reads the file at `file_path` in `repo` as it was copied with `entry`, `None` when `repo`
    does not have it."""
    from git import GitCommandError

    if not entry.get("git_sha"):
        return None
    try:
        # the hash is of the checked out file, filters convert line endings like a checkout
        content: bytes = repo.git.cat_file(
            "--filters",
            f"--path={_get_repo_file_path(repo, file_path)}",
            entry["git_sha"],
            stdout_as_string=False,
            strip_newline_in_stdout=False,
        )
    except GitCommandError:
        return None
    # an index made from a dirty repo records the blob of HEAD and the hash of the working file
    if hashlib.sha3_256(content).hexdigest() != entry["sha3_256"]:
        return None
    return content


def merge_file(
    repo: git.Repo, local_path: str, copied: bytes, incoming_path: str
) -> Optional[bytes]:
    """Merges local and incoming changes of a file into its `copied` content, `None` on a conflict."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        copied_path = os.path.join(tmp_dir, os.path.basename(local_path))
        with open(copied_path, "wb") as f:
            f.write(copied)
        merged: bytes
        status, merged, _ = repo.git.merge_file(
            "-p",
            "-L",
            "local",
            "-L",
            "copied",
            "-L",
            "incoming",
            local_path,
            copied_path,
            incoming_path,
            with_extended_output=True,
            with_exceptions=False,
            stdout_as_string=False,
            strip_newline_in_stdout=False,
        )
    if status != 0:
        return None
    # edits that do not overlap may still break python code, ie. its indentation
    if local_path.endswith(".py"):
        try:
            ast.parse(merged)
        except (SyntaxError, ValueError):
            return None
    return merged


def _is_same_code(local_path: str, copied: bytes) -> bool:
    """Tells if the python file at `local_path` has the code of `copied`, ignoring formatting,
    comments and docstrings"""
    with open(local_path, "rb") as f:
        local = f.read()
    try:
        return dump_code_without_docstrings(local) == dump_code_without_docstrings(copied)
    except (SyntaxError, ValueError):
        return False


def merge_conflict_files(
    source_storage: FileStorage,
    local_index: TVerifiedSourceFileIndex,
    conflict_modified: Sequence[str],
    dest_storage: FileStorage,
) -> Tuple[Dict[str, bytes], List[str]]:
    """Merges local and incoming changes of `conflict_modified` files that were copied before.
    When changes overlap, a python file whose code did not change locally takes the incoming file.

    Returns:
        Tuple[Dict[str, bytes], List[str]]: Merged content of files without a conflict, and names
            of python files that changed locally only in formatting, comments or docstrings.
    """
    merged_files: Dict[str, bytes] = {}
    same_code_files: List[str] = []
    candidates = [
        file
        for file in conflict_modified
        if file in local_index["files"] and dest_storage.has_file(file)
    ]
    if not candidates:
        return merged_files, same_code_files
    with git.get_repo(source_storage.storage_path) as repo:
        for file in candidates:
            local_path = dest_storage.make_full_path(file)
            incoming_path = source_storage.make_full_path(file)
            copied = get_copied_file(repo, incoming_path, local_index["files"][file])
            if copied is None:
                continue
            merged = merge_file(repo, local_path, copied, incoming_path)
            if merged is not None:
                merged_files[file] = merged
            elif file.endswith(".py") and _is_same_code(local_path, copied):
                same_code_files.append(file)
    return merged_files, same_code_files


def _make_source_info(
    source_name: str, index: TVerifiedSourceFileIndex, version: Optional[str]
) -> TVerifiedSourceInfo:
    info = TVerifiedSourceInfo(
        name=source_name,
        commit_sha=index["last_commit_sha"],
        commit_timestamp=index["last_commit_timestamp"],
    )
    if version:
        info["version"] = version
    return info


def fetch_installed_verified_sources() -> List[TVerifiedSourceInfo]:
    """Returns verified sources copied into the workspace, sorted by name."""
    dest_storage = FileStorage(run_context.active().run_dir)
    installed: List[TVerifiedSourceInfo] = []
    for source_name, index in sorted(_load_dot_sources()["sources"].items()):
        # init adds a source with a deleted folder anew
        if not index["files"] or not dest_storage.has_folder(source_name):
            continue
        # indexes written by older dlt versions do not store the version
        version = index.get("version") or get_source_version(dest_storage, source_name)
        installed.append(_make_source_info(source_name, index, version))
    return installed


def fetch_verified_source_updates(
    sources_storage: FileStorage, installed: Sequence[TVerifiedSourceInfo]
) -> List[TVerifiedSourceUpdateInfo]:
    """Compares `installed` verified sources with the verified sources at `sources_storage`."""
    available_sources = get_sources_names(sources_storage, source_type="verified")
    local_indexes = _load_dot_sources()["sources"]
    updates: List[TVerifiedSourceUpdateInfo] = []
    for info in installed:
        source_name = info["name"]
        if source_name not in available_sources:
            updates.append(TVerifiedSourceUpdateInfo(installed=info, status="not_in_repository"))
            continue
        configuration = get_verified_source_configuration(sources_storage, source_name)
        remote_index = get_remote_source_index(
            sources_storage.storage_path,
            configuration.files,
            configuration.requirements.dlt_version_constraint(),
            configuration.version,
        )
        if info.get("version") or configuration.version:
            is_update = info.get("version") != configuration.version
        else:
            is_update = any(gen_index_diff(local_indexes[source_name], remote_index))
        updates.append(
            TVerifiedSourceUpdateInfo(
                installed=info,
                status="update_available" if is_update else "up_to_date",
                available=_make_source_info(source_name, remote_index, configuration.version),
            )
        )
    return updates
