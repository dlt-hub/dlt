"""Files that dlt keeps in the settings dir: the yaml files `.workspace`, `.sources` and
`.toolkits`, and the settings files of profiles. `profile-name` records the active profile."""

import os
import re
from typing import Any, List, Mapping, MutableMapping, Optional, Sequence, Tuple

import yaml

from dlt.common.configuration.specs import known_sections
from dlt.common.configuration.specs.pluggable_run_context import RunContextBase
from dlt.common.storages.file_storage import FileStorage
from dlt.common.typing import DictStrAny

from dlt._workspace.configuration import WorkspaceRuntimeConfiguration

PIN_FILE_NAME = "profile-name"
WORKSPACE_FILE_NAME = ".workspace"

PROFILE_FILE_RE = re.compile(r"^(?P<profile>[A-Za-z0-9_-]+)\.(?:config|secrets)\.toml$")
"""The settings file of a profile in `.dlt/`: `<profile>.config.toml` or
`<profile>.secrets.toml`."""


def dump_yaml(doc: Mapping[str, Any]) -> str:
    return yaml.dump(doc, allow_unicode=True, default_flow_style=False, sort_keys=False)


def load_yaml_file(path: str) -> DictStrAny:
    """Loads a yaml mapping from `path`. A missing or empty file is an empty mapping.

    Raises:
        ValueError: The content is not valid yaml or not a mapping.
    """
    if not os.path.isfile(path):
        return {}
    with open(path, "r", encoding="utf-8") as f:
        try:
            doc = yaml.safe_load(f)
        except yaml.YAMLError as ex:
            raise ValueError(f"`{path}` is not valid yaml: {ex}") from ex
    if doc is None:
        return {}
    if not isinstance(doc, dict):
        raise ValueError(f"`{path}` must contain a yaml mapping, not {type(doc).__name__}")
    return doc


def save_yaml_file(path: str, doc: Mapping[str, Any]) -> None:
    save_file_atomic(path, dump_yaml(doc))


def save_file_atomic(path: str, content: str) -> None:
    """Writes `content` to `path`, so a concurrent reader never sees a partial file."""
    dir_name = os.path.dirname(path) or "."
    os.makedirs(dir_name, exist_ok=True)
    FileStorage.save_atomic(dir_name, os.path.basename(path), content)


def list_profile_settings_files(settings_dir: str) -> List[str]:
    """Names of `<profile>.config.toml` and `<profile>.secrets.toml` in `settings_dir`."""
    try:
        names = os.listdir(settings_dir)
    except OSError:
        return []
    return sorted(
        n
        for n in names
        if PROFILE_FILE_RE.match(n) and os.path.isfile(os.path.join(settings_dir, n))
    )


def list_profiles_with_settings(settings_dir: str) -> List[str]:
    """Profiles with a `<profile>.config.toml` or `<profile>.secrets.toml` in `settings_dir`."""
    profiles = set()
    for name in list_profile_settings_files(settings_dir):
        match = PROFILE_FILE_RE.match(name)
        if match:
            profiles.add(match.group("profile"))
    return sorted(profiles)


def unloaded_profile_settings_warning(settings_dir: str) -> Optional[str]:
    """Message for profile settings files that are not loaded because workspace mode is off.
    Returns `None` when there are no profile settings files, `settings_dir` is the global dlt
    directory, or the workspace marker exists.
    """
    from dlt.common.runtime.run_context import global_dir

    if os.path.normcase(os.path.abspath(settings_dir)) == os.path.normcase(
        os.path.abspath(global_dir())
    ):
        return None
    marker = os.path.join(settings_dir, WORKSPACE_FILE_NAME)
    if os.path.isfile(marker):
        return None
    profile_files = list_profile_settings_files(settings_dir)
    if not profile_files:
        return None
    return (
        f"Found profile config files ({', '.join(profile_files)}) in `{settings_dir}`"
        f" but `{marker}` is missing, so these files will not be loaded."
        " Create that marker file to enable profile support."
    )


def get_profile_settings_files(context: RunContextBase, name: str) -> Tuple[str, str]:
    """Paths of the `<name>.config.toml` and `<name>.secrets.toml` of profile `name`."""
    return context.get_setting(f"{name}.config.toml"), context.get_setting(f"{name}.secrets.toml")


def get_runtime_sections(doc: Mapping[str, Any]) -> List[MutableMapping[str, Any]]:
    """Gets `[runtime]` and `[workspace.runtime]` of the settings file `doc`, the sections that
    the runtime configuration resolves from."""
    section = WorkspaceRuntimeConfiguration.__section__
    workspace = doc.get(known_sections.WORKSPACE)
    found = [doc.get(section), workspace.get(section) if isinstance(workspace, Mapping) else None]
    return [runtime for runtime in found if isinstance(runtime, MutableMapping)]


def create_profile_settings(context: RunContextBase, names: Sequence[str]) -> List[str]:
    """Creates the settings files of profiles `names` that do not exist yet.

    Returns:
        List[str]: The paths created.
    """
    created: List[str] = []
    for name in names:
        config, secrets = get_profile_settings_files(context, name)
        headers = (
            (config, f"# settings of profile {name}, they override config.toml\n"),
            (secrets, f"# credentials of profile {name}, they override secrets.toml\n"),
        )
        for path, header in headers:
            if os.path.exists(path):
                continue
            with open(path, "x", encoding="utf-8") as f:
                f.write(header)
            created.append(path)
    return created


def get_profile_pin_file(context: RunContextBase) -> str:
    return context.get_setting(PIN_FILE_NAME)


def read_profile_pin(context: RunContextBase) -> Optional[str]:
    profile_pin = get_profile_pin_file(context)
    if os.path.isfile(profile_pin):
        with open(profile_pin, "tr", encoding="utf-8") as pin:
            return pin.readline().strip()
    return None


def save_profile_pin(context: RunContextBase, profile: str) -> None:
    save_file_atomic(get_profile_pin_file(context), profile)
