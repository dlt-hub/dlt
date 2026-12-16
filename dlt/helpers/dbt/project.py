"""Folders and settings of a dbt project, found the way dbt finds them. Does not import dbt."""

import os
from typing import Dict, List, Optional, Sequence, Tuple

import yaml

from dlt.common import logger

PROJECT_FILE = "dbt_project.yml"
PROFILES_FILE = "profiles.yml"
MANIFEST_FILE = "manifest.json"
"""manifest of a parsed dbt project in its target path"""
DEFAULT_TARGET_PATH = "target"
DBT_PROFILES_DIR_ENV = "DBT_PROFILES_DIR"
DBT_TARGET_PATH_ENV = "DBT_TARGET_PATH"
PROFILES_DIR_FLAG = "--profiles-dir"
TARGET_PATH_FLAG = "--target-path"
STATE_FLAG = "--state"
TARGET_PATH_SETTING = "target-path"
"""setting of the target path in `dbt_project.yml`"""
SKIPPED_FOLDERS = frozenset(
    ("dbt_packages", "target", "logs", "node_modules", "venv", "__pycache__")
)
"""Folders that `find_projects` does not look into: installed packages, artifacts and envs"""


def find_flag_value(params: Sequence[str], flag: str) -> Optional[str]:
    """Returns the value of `flag` in dbt command line `params`, given as `--flag value` or
    `--flag=value`."""
    for index, param in enumerate(params):
        if param == flag and index + 1 < len(params):
            return params[index + 1]
        if param.startswith(flag + "="):
            return param[len(flag) + 1 :]
    return None


def read_project_setting(package_path: str, key: str) -> Optional[str]:
    """Returns setting `key` of `dbt_project.yml` in `package_path`. Returns None when the setting
    is missing or when jinja renders it, which only dbt can do."""
    try:
        with open(os.path.join(package_path, PROJECT_FILE), encoding="utf-8") as f:
            project = yaml.safe_load(f)
    except (OSError, yaml.YAMLError) as exc:
        logger.warning(f"dlt could not read `{key}` from `{PROJECT_FILE}`: {exc}")
        return None
    value = project.get(key) if isinstance(project, dict) else None
    if not isinstance(value, str) or "{{" in value:
        return None
    return value


def read_project_name(package_path: str) -> Optional[str]:
    """Returns the name of the dbt project in `package_path`.

    Args:
        package_path: Folder with `dbt_project.yml`.

    Returns:
        Optional[str]: `name` in `dbt_project.yml`, None when it is missing or jinja renders it.
    """
    return read_project_setting(package_path, "name")


def find_projects(root: str, max_depth: int = 3) -> Dict[str, List[str]]:
    """Finds the folders with `dbt_project.yml` in `root` and its subfolders.

    Hidden folders and the folders of installed packages, artifacts and envs are skipped.
    Projects without a name are skipped as well.

    Args:
        root: Folder to search.
        max_depth: How many folders below `root` to search. `root` itself is at depth 0.

    Returns:
        Dict[str, List[str]]: Sorted folders of the projects by the name of the dbt project.
    """
    projects: Dict[str, List[str]] = {}
    folders: List[Tuple[str, int]] = [(root, 0)]
    while folders:
        folder, depth = folders.pop()
        if os.path.isfile(os.path.join(folder, PROJECT_FILE)):
            name = read_project_name(folder)
            if name:
                projects.setdefault(name, []).append(folder)
        if depth >= max_depth:
            continue
        try:
            children = sorted(os.listdir(folder))
        except OSError:
            continue
        for child in children:
            child_path = os.path.join(folder, child)
            if (
                os.path.isdir(child_path)
                and not child.startswith(".")
                and child not in SKIPPED_FOLDERS
            ):
                folders.append((child_path, depth + 1))
    return {name: sorted(paths) for name, paths in sorted(projects.items())}


def resolve_profiles_dir(package_path: str, command_args: Sequence[str] = ()) -> str:
    """Returns the folder with the `profiles.yml` that dbt reads when started in `package_path`:
    `--profiles-dir`, `DBT_PROFILES_DIR`, `package_path` when it holds `profiles.yml`, then
    `~/.dbt`. A relative folder is relative to `package_path`, as for dbt."""
    profiles_dir = find_flag_value(command_args, PROFILES_DIR_FLAG) or os.environ.get(
        DBT_PROFILES_DIR_ENV
    )
    if profiles_dir:
        return os.path.abspath(os.path.join(package_path, os.path.expanduser(profiles_dir)))
    if os.path.isfile(os.path.join(package_path, PROFILES_FILE)):
        return os.path.abspath(package_path)
    return os.path.join(os.path.expanduser("~"), ".dbt")
