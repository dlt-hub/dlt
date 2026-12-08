import os
import ast
import warnings
from importlib.metadata import Distribution
from typing import Collection, Dict, Optional, Sequence, Tuple

from dlt.common.libs import git
from dlt.common.configuration.specs import known_sections
from dlt.common.configuration.providers import SECRETS_TOML
from dlt.common.pipeline import get_dlt_repos_dir
from dlt.version import DLT_PKG_NAME, __version__
from dlt.common.destination import Destination
from dlt.common.reflection.utils import rewrite_python_script
from dlt.common.runtime import run_context
from dlt.common.schema.utils import is_valid_schema_name
from dlt.common.schema.exceptions import InvalidSchemaName
from dlt.common.storages.file_storage import FileStorage

import dlt.destinations
from dlt.sources import SourceReference
import dlt.reflection.names as n
from dlt.reflection.script_inspector import import_pipeline_script

from dlt._workspace.cli import (
    DEFAULT_VERIFIED_SOURCES_REPO,
    echo as fmt,
    _pipeline_files as files_ops,
    source_detection,
    utils,
)
from dlt._workspace.cli._repo_source import format_repo_source
from dlt._workspace.cli.config_toml_writer import WritableConfigValue
from dlt._workspace.cli._pipeline_files import (
    TEMPLATE_FILES,
    SOURCES_MODULE_NAME,
    SINGLE_FILE_TEMPLATE_MODULE_NAME,
    SourceConfiguration,
    TVerifiedSourceFileEntry,
    TVerifiedSourceFileIndex,
)
from dlt._workspace.cli._write_state import WorkspaceWriteState
from dlt._workspace.cli.exceptions import (
    CliCommandException,
    CliCommandInnerException,
    VerifiedSourceRepoError,
)
from dlt._workspace.cli._urls import DLT_INIT_DOCS_URL, DLT_AI_DOCS_URL  # noqa: F401
from dlt._workspace.typing import TConflictResolution, TVerifiedSourceUpdateInfo

CONFLICT_RESOLUTION_KEYS: Dict[str, TConflictResolution] = {
    "s": "skip",
    "i": "keep-incoming",
    "c": "keep-current",
}
"""Keys of the conflict resolutions in the update prompt"""


def list_sources_command(repo_location: Optional[str] = None, branch: Optional[str] = None) -> None:
    repo_location, branch = files_ops.resolve_verified_sources_repo(repo_location, branch)
    fmt.echo("---")
    fmt.echo("Available dlt core sources:")
    fmt.echo("---")
    for source_name, source_configuration in _list_core_sources().items():
        msg = "%s: %s" % (fmt.bold(source_name), source_configuration.doc)
        fmt.echo(msg)

    verified_sources_storage = _clone_and_get_verified_sources_storage(repo_location, branch)
    updates = {
        update["installed"]["name"]: update
        for update in files_ops.fetch_verified_source_updates(
            verified_sources_storage, files_ops.fetch_installed_verified_sources()
        )
    }
    fmt.echo("---")
    fmt.echo("Available verified sources:")
    fmt.echo("---")
    # sources with a version go first, the sort keeps the name order within each group
    for source_name, source_configuration in sorted(
        _list_verified_sources(verified_sources_storage).items(),
        key=lambda item: item[1].version is None,
    ):
        _echo_verified_source(source_name, source_configuration, updates.get(source_name))

    fmt.echo("---")
    fmt.echo(
        "To list the single file templates, run %s."
        % fmt.bold(fmt.cli_cmd("init --list-init-templates"))
    )


def list_init_templates_command() -> None:
    fmt.echo("---")
    fmt.echo("Available dlt single file templates:")
    fmt.echo("---")
    for source_name, source_configuration in _list_template_sources().items():
        msg = "%s: %s" % (fmt.bold(source_name), source_configuration.doc)
        fmt.echo(msg)


def _echo_verified_source(
    source_name: str,
    source_configuration: SourceConfiguration,
    update: Optional[TVerifiedSourceUpdateInfo],
) -> None:
    reqs = source_configuration.requirements
    msg = fmt.bold(source_name)
    if source_configuration.version:
        msg += " " + source_configuration.version
    msg += ": " + source_configuration.doc
    if not reqs.is_installed_dlt_compatible():
        msg += fmt.warning_style(" [needs update: %s]" % (reqs.dlt_requirement_base))
    if update:
        installed = " ".join(["installed", update["installed"].get("version", "")]).strip()
        if update["status"] == "update_available":
            installed += ", update available"
        msg += " [%s]" % installed
    fmt.echo(msg)


def list_source_updates_command(
    repo_location: Optional[str] = None, branch: Optional[str] = None, source_name: str = None
) -> None:
    repo_location, branch = files_ops.resolve_verified_sources_repo(repo_location, branch)
    installed = files_ops.fetch_installed_verified_sources()
    if source_name:
        installed = [info for info in installed if info["name"] == source_name]
        if not installed:
            fmt.error("Verified source %s is not in your project." % fmt.bold(source_name))
            raise CliCommandException()
    if not installed:
        fmt.echo("There are no verified sources in your project.")
        return
    verified_sources_storage = _clone_and_get_verified_sources_storage(repo_location, branch)
    _print_source_updates(
        files_ops.fetch_verified_source_updates(verified_sources_storage, installed)
    )


def _print_source_updates(updates: Sequence[TVerifiedSourceUpdateInfo]) -> None:
    for update in updates:
        versions = utils.format_verified_source_version(update["installed"])
        if update["status"] == "update_available":
            versions += " -> " + utils.format_verified_source_version(update["available"])
        fmt.echo(
            "%s: %s (%s)"
            % (fmt.bold(update["installed"]["name"]), versions, update["status"].replace("_", " "))
        )
    if any(update["status"] == "update_available" for update in updates):
        fmt.echo("To update verified source, run %s." % fmt.bold(_update_source_cmd("<source>")))


def list_destinations_command() -> None:
    fmt.echo("---")
    fmt.echo("Available dlt core destinations:")
    fmt.echo("---")
    core_destinations = _list_core_destinations()
    for destination_name in core_destinations:
        msg = "%s" % fmt.bold(destination_name)
        fmt.echo(msg)


def init_command(
    source_name: str,
    destination_type: str,
    repo_location: Optional[str] = None,
    branch: Optional[str] = None,
    eject_source: bool = False,
    dry_run: bool = False,
    add_example_pipeline_script: bool = True,
) -> Tuple[Dict[str, str], files_ops.TSourceType]:
    # `repo_location` and `branch` default to the ones that a command got last
    repo_location, branch = files_ops.resolve_verified_sources_repo(repo_location, branch)
    # detect and warn on deprecated dlthub: pattern
    display_source_name: Optional[str] = None
    if source_name.startswith("dlthub:"):
        display_source_name = source_name[7:]
        fmt.warning(
            "The `dlthub:<source>` syntax is deprecated. Use dltHub AI Harness instead:\n"
            "%s\n"
            "will get you started. See %s for more details."
            % (fmt.cli_cmd("ai init"), fmt.bold(DLT_AI_DOCS_URL))
        )
        source_name = "context_rest_api"

    run_ctx = run_context.active()
    destination_storage_path = run_ctx.run_dir
    settings_dir = run_ctx.settings_dir
    sources_dir = run_ctx.get_run_entity("sources")

    return init_pipeline_at_destination(
        source_name,
        destination_type,
        repo_location,
        branch,
        eject_source,
        dry_run,
        add_example_pipeline_script,
        destination_storage_path,
        settings_dir,
        sources_dir,
        display_source_name=display_source_name,
    )


def init_pipeline_at_destination(
    source_name: str,
    destination_type: str,
    repo_location: str,
    branch: str = None,
    eject_source: bool = False,
    dry_run: bool = False,
    add_example_pipeline_script: bool = True,
    destination_storage_path: str = None,
    settings_dir: str = None,
    sources_dir: str = None,
    target_dependency_system: str = None,
    display_source_name: str = None,
) -> Tuple[Optional[Dict[str, str]], files_ops.TSourceType]:
    """Scaffold a pipeline (config, secrets, optional example script) for `source_name` → `destination_type`.

    Args:
        source_name (str): Name of the source to initialize.
        destination_type (str): Destination name (e.g. "bigquery", "redshift").
        repo_location (str): Verified-sources repository URL or local path.
        branch (str): Branch in `repo_location` to fetch from.
        eject_source (bool): When True, copy the core source's code into the project so the user can edit it.
        dry_run (bool): When True, return the planned file copies without writing.
        add_example_pipeline_script (bool): When True, generate an example pipeline script.
        destination_storage_path (str): Project root to write into.
        settings_dir (str): Directory for `config.toml` / `secrets.toml`.
        sources_dir (str): Directory under which verified sources are copied.
        target_dependency_system (str): `"requirements.txt"` or `"pyproject.toml"`; controls the welcome message.
        display_source_name (str): User-facing source name (e.g. for deprecated `dlthub:<source>` syntax).

    Returns:
        `(copied_files, source_type)` where `copied_files` maps destination paths to source paths
        (or `None` on dry-run) and `source_type` is `"template"`, `"core"`, or `"verified"`.
    """
    # validate the user-facing name (display_source_name for dlthub: sources)
    name_to_validate = display_source_name or source_name
    # source and destination names are used as Python identifiers in generated code
    if not is_valid_schema_name(name_to_validate):
        fmt.error(
            "Source name %s is not a valid Python identifier. Use snake_case names"
            " containing only lowercase letters, numbers and underscores (max %d"
            " characters)."
            % (fmt.bold(name_to_validate), InvalidSchemaName.MAXIMUM_SCHEMA_NAME_LENGTH)
        )
        raise CliCommandException()
    # try to import the destination and get config spec
    if destination_type:
        destination_reference = Destination.from_reference(destination_type)
        destination_spec = destination_reference.spec

    # lookup core storages
    core_sources_storage = files_ops.get_core_sources_storage()
    templates_storage = files_ops.get_single_file_templates_storage()

    # discover type of source
    source_type: files_ops.TSourceType = "template"
    if source_name in files_ops.get_sources_names(core_sources_storage, source_type="core"):
        source_type = "core"
    # skip verified sources lookup for dlthub: sources (always use template)
    elif not display_source_name:
        verified_sources_storage = _clone_and_get_verified_sources_storage(repo_location, branch)
        if source_name in files_ops.get_sources_names(
            verified_sources_storage, source_type="verified"
        ):
            source_type = "verified"

    # prepare destination storage
    dest_storage = FileStorage(destination_storage_path)
    if not dest_storage.has_folder(settings_dir):
        dest_storage.create_folder(settings_dir)
    # get local index of verified source files
    local_index = files_ops.load_verified_sources_local_index(source_name)
    # folder deleted at dest - full refresh
    if not dest_storage.has_folder(source_name):
        local_index["files"] = {}
    # is update or new source
    is_new_source = len(local_index["files"]) == 0

    # look for existing source
    source_configuration: SourceConfiguration = None
    remote_index: TVerifiedSourceFileIndex = None
    remote_modified: Dict[str, TVerifiedSourceFileEntry] = {}
    remote_deleted: Dict[str, TVerifiedSourceFileEntry] = {}
    merged_files: Dict[str, bytes] = {}

    if source_type == "verified":
        if not is_new_source:
            fmt.error(
                "dlt did not add verified source %s because it is already in your project. To"
                " update verified source, run %s. To add the source again, delete the %s folder."
                % (
                    fmt.bold(source_name),
                    fmt.bold(_update_source_cmd(source_name)),
                    fmt.bold(source_name),
                )
            )
            raise CliCommandException()
        # get pipeline files
        source_configuration = files_ops.get_verified_source_configuration(
            verified_sources_storage, source_name
        )
        remote_index, remote_modified, remote_deleted, merged_files, resolution = (
            _get_incoming_source_files(source_name, source_configuration, local_index, dest_storage)
        )
        if resolution == "skip":
            fmt.echo("dlt did not add verified source %s." % fmt.bold(source_name))
            return None, source_type

    else:
        if source_type == "core":
            source_configuration = files_ops.get_core_source_configuration(
                core_sources_storage, source_name, eject_source
            )
            dist = Distribution.from_name(DLT_PKG_NAME)
            extras = dist.metadata.get_all("Provides-Extra") or []

            # Match the extra name to the source name
            canonical_source_name = source_name.replace("_", "-").lower()

            if canonical_source_name in extras:
                source_configuration.requirements.update_dlt_extras(canonical_source_name)

            #  create remote modified index to copy files when ejecting
            remote_modified = {file_name: None for file_name in source_configuration.files}
        else:
            # is single file template source
            source_configuration = files_ops.get_template_configuration(
                templates_storage, source_name, display_source_name or source_name
            )

        if dest_storage.has_file(source_configuration.dest_pipeline_script):
            fmt.warning(
                "Pipeline script %s already exists, exiting"
                % source_configuration.dest_pipeline_script
            )
            return None, source_type

    # add .dlt/*.toml files to be copied
    # source_configuration.files.extend(
    #     [run_ctx.get_setting(CONFIG_TOML), run_ctx.get_setting(SECRETS_TOML)]
    # )

    # add dlt extras line to requirements
    if destination_type:
        source_configuration.requirements.update_dlt_extras(destination_type)

    # Check compatibility with installed dlt
    if not source_configuration.requirements.is_installed_dlt_compatible():
        msg = (
            "This pipeline requires a newer version of dlt than your installed version"
            f" ({source_configuration.requirements.current_dlt_version()}). Pipeline requires"
            f" '{source_configuration.requirements.dlt_requirement_base}'"
        )
        fmt.warning(msg)
        if not fmt.confirm(
            "Would you like to continue anyway? (you can update dlt after this step)", default=True
        ):
            fmt.echo(
                "You can update dlt with: pip3 install -U"
                f' "{source_configuration.requirements.dlt_requirement_base}"'
            )
            return None, source_type

    # read module source and parse it
    visitor = utils.parse_init_script(
        "init",
        source_configuration.storage.load(source_configuration.src_pipeline_script),
        source_configuration.src_pipeline_script,
    )
    if visitor.is_destination_imported:
        raise CliCommandInnerException(
            "init",
            f"The pipeline script {source_configuration.src_pipeline_script} imports a destination"
            " from dlt.destinations. You should specify destinations by name when calling"
            " dlt.pipeline or dlt.run in init scripts.",
        )
    if n.PIPELINE not in visitor.known_calls:
        raise CliCommandInnerException(
            "init",
            f"The pipeline script {source_configuration.src_pipeline_script} does not seem to"
            " initialize a pipeline with dlt.pipeline. Please initialize pipeline explicitly in"
            " your init scripts.",
        )

    # find all arguments in all calls to replace
    transformed_nodes = source_detection.find_call_arguments_to_replace(
        visitor,
        [
            ("destination", destination_type or "duckdb", True),
        ],
        source_configuration.src_pipeline_script,
    )

    # inspect the script to populate source references
    # suppress warnings emitted during import (e.g. psutil missing from LogCollector)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        if source_configuration.source_type != "core":
            import_pipeline_script(
                source_configuration.storage.storage_path,
                source_configuration.storage.to_relative_path(
                    source_configuration.src_pipeline_script
                ),
                ignore_missing_imports=True,
            )
        else:
            # core sources are imported directly from the pipeline script
            # which is in the _workspace module
            import_pipeline_script(
                os.path.dirname(source_configuration.src_pipeline_script),
                os.path.basename(source_configuration.src_pipeline_script),
                ignore_missing_imports=True,
            )

    # detect all the required secrets and configs that should go into tomls files
    if source_configuration.source_type == "template":
        # replace destination, pipeline_name and dataset_name in templates
        # template sources are always in module starting with "pipeline"
        # for templates, place config and secrets into top level section
        required_secrets, required_config, checked_sources = source_detection.detect_source_configs(
            SourceReference.SOURCES, source_configuration.source_module_prefix, ()
        )
        # dlthub: sources get extra AST transforms: rename pipeline, dataset, sources
        if display_source_name:
            transformed_nodes = source_detection.find_call_arguments_to_replace(
                visitor,
                [
                    ("destination", destination_type or "duckdb", True),
                    ("pipeline_name", display_source_name + "_pipeline", True),
                    ("dataset_name", display_source_name + "_data", False),
                ],
                source_configuration.src_pipeline_script,
            )
            for source_q_name, source_config in checked_sources.items():
                if source_q_name not in visitor.known_sources_resources:
                    raise CliCommandInnerException(
                        "init",
                        "The pipeline script %s imports a source/resource %s from"
                        " section %s. In init scripts you must declare all sources"
                        " and resources in single file. Known names are %s."
                        % (
                            source_configuration.src_pipeline_script,
                            source_config.name,
                            source_config.section,
                            list(visitor.known_sources_resources.keys()),
                        ),
                    )
            transformed_nodes.extend(
                source_detection.find_source_calls_to_replace(visitor, display_source_name)
            )
    else:
        # pipeline sources are in module with name starting from {pipeline_name}
        # for verified pipelines place in the specific source section
        required_secrets, required_config, checked_sources = source_detection.detect_source_configs(
            SourceReference.SOURCES,
            source_configuration.source_module_prefix,
            (known_sections.SOURCES, source_name),
        )
        if len(checked_sources) == 0:
            raise CliCommandInnerException(
                "init",
                f"The pipeline script {source_configuration.src_pipeline_script} is not creating or"
                " importing any sources or resources. Exiting...",
            )

    # add destination spec to required secrets
    if destination_type or add_example_pipeline_script:
        required_secrets["destinations:" + destination_type] = WritableConfigValue(
            destination_type, destination_spec, None, ("destination",)
        )
    # add the global telemetry to required config
    required_config["runtime.dlthub_telemetry"] = WritableConfigValue(
        "dlthub_telemetry", bool, utils.get_telemetry_status(), ("runtime",)
    )

    # modify the script
    script_lines = rewrite_python_script(visitor.source_lines, transformed_nodes)
    dest_script_source = "".join(script_lines)
    # validate by parsing
    ast.parse(source=dest_script_source)

    # ask for confirmation
    if is_new_source:
        if source_configuration.source_type == "core":
            fmt.echo(
                "Creating a new pipeline with the dlt core source %s (%s)"
                % (fmt.bold(source_name), source_configuration.doc)
            )
            if eject_source:
                fmt.echo(
                    "NOTE: Source code of %s will be ejected. Remember to modify the pipeline "
                    "example script to import the ejected source." % (fmt.bold(source_name))
                )
            else:
                fmt.echo(
                    "NOTE: Beginning with dlt 1.0.0, the source %s will no longer be copied from"
                    " the verified sources repo but imported from dlt.sources. You can provide the"
                    " --eject flag to revert to the old behavior." % (fmt.bold(source_name))
                )
        elif source_configuration.source_type == "verified":
            new_entity_type = "a new pipeline with" if destination_type else ""
            fmt.echo(
                "Creating and configuring %s the verified source %s (%s)"
                % (new_entity_type, fmt.bold(source_name), source_configuration.doc)
            )
        else:
            if source_configuration.is_default_template:
                fmt.echo(
                    "NOTE: Could not find a dlt source or template with the name %s. Selecting the"
                    " default template." % (fmt.bold(source_name))
                )
                fmt.echo(
                    "NOTE: In case you did not want to use the default template, run '%s' or"
                    " '%s' to see all available sources and templates."
                    % (fmt.cli_cmd("init -l"), fmt.cli_cmd("init --list-init-templates"))
                )
            fmt.echo(
                "Creating and configuring a new pipeline with the dlt core template %s (%s)"
                % (
                    fmt.bold(source_configuration.dest_pipeline_script),
                    source_configuration.doc,
                )
            )

        if not fmt.confirm("Do you want to proceed?", default=True):
            raise CliCommandInnerException("init", "Aborted")

    dependency_system = target_dependency_system or _get_dependency_system(dest_storage)
    _welcome_message(
        source_name,
        destination_type,
        source_configuration,
        dependency_system,
        is_new_source,
        add_example_pipeline_script,
    )

    # stage all writes; commit at the very end
    state = WorkspaceWriteState(dest_storage, settings_dir)

    for file_name in TEMPLATE_FILES:
        if templates_storage.has_file(file_name):
            state.add_file_copy(
                templates_storage.make_full_path(file_name),
                dest_storage.make_full_path(file_name),
                accept_existing=True,
            )

    _add_source_files(
        state,
        source_configuration.storage,
        dest_storage,
        sources_dir,
        remote_modified,
        merged_files,
    )

    pipeline_script_target_path = dest_storage.make_full_path(
        os.path.join(sources_dir, source_configuration.dest_pipeline_script)
    )

    for value in required_secrets.values():
        state.add_secrets_value(value)
    for value in required_config.values():
        state.add_config_value(value)

    if dependency_system is None:
        state.add_new_file(
            dest_storage.make_full_path(utils.REQUIREMENTS_TXT),
            "\n".join(source_configuration.requirements.compiled()),
        )

    if dry_run:
        files_to_create = state.preview()
        if add_example_pipeline_script:
            files_to_create[pipeline_script_target_path] = dest_script_source
        # todo: handle remote index changes?
        return files_to_create, source_type

    copied_files = state.commit(allow_overwrite=True)

    if remote_index:
        _save_source_files(
            source_name, dest_storage, remote_index, remote_modified, remote_deleted, merged_files
        )

    if (
        not dest_storage.has_file(source_configuration.dest_pipeline_script)
        and add_example_pipeline_script
    ):
        dest_storage.save(pipeline_script_target_path, dest_script_source)

    return copied_files, source_type


def _clone_and_get_verified_sources_storage(repo_location: str, branch: str = None) -> FileStorage:
    """Clone and get FileStorage for verified sources templates"""

    fmt.echo("Looking up verified sources at %s..." % format_repo_source(repo_location, branch))
    clone_storage = git.get_fresh_repo_files(
        repo_location, get_dlt_repos_dir(), branch=branch, path=SOURCES_MODULE_NAME
    )
    # copy dlt source files from here
    return FileStorage(clone_storage.make_full_path(SOURCES_MODULE_NAME))


def update_source_command(
    source_name: str,
    repo_location: Optional[str] = None,
    branch: Optional[str] = None,
    reinstall: bool = False,
    on_conflict: Optional[TConflictResolution] = None,
) -> Optional[Dict[str, str]]:
    """Updates the files of verified source `source_name` in the workspace to the newest version.

    Args:
        source_name (str): Name of the verified source in the workspace.
        repo_location (Optional[str]): Verified sources repository URL or local path. Defaults to
            the one given last to a command, else the default repository.
        branch (Optional[str]): Branch in `repo_location` to fetch from.
        reinstall (bool): When True, overwrites all files of the source and drops modifications.
        on_conflict (Optional[TConflictResolution]): Resolution of conflicting files, asks the
            user when not set.

    Returns:
        `{dest_path: src_path}` of copied files, `None` when there was nothing to update.
    """
    repo_location, branch = files_ops.resolve_verified_sources_repo(repo_location, branch)
    run_ctx = run_context.active()
    dest_storage = FileStorage(run_ctx.run_dir)
    sources_dir = run_ctx.get_run_entity("sources")
    local_index = files_ops.load_verified_sources_local_index(source_name)
    if not local_index["files"] or not dest_storage.has_folder(source_name):
        fmt.error(
            "dlt cannot update verified source %s because it is not in your project. To add the"
            " source, run %s."
            % (fmt.bold(source_name), fmt.bold(fmt.cli_cmd("init %s <destination>" % source_name)))
        )
        raise CliCommandException()
    installed_version = local_index.get("version") or files_ops.get_source_version(
        dest_storage, source_name
    )

    verified_sources_storage = _clone_and_get_verified_sources_storage(repo_location, branch)
    try:
        source_configuration = files_ops.get_verified_source_configuration(
            verified_sources_storage, source_name
        )
    except VerifiedSourceRepoError as ex:
        fmt.error(
            "dlt cannot update verified source %s. %s: %s"
            % (fmt.bold(source_name), ex, fmt.bold(repo_location))
        )
        raise CliCommandException()
    new_version = source_configuration.version
    # a source with a version is up to date at the newest version, whatever its files are
    if not reinstall and new_version and installed_version == new_version:
        fmt.echo("Verified source %s is up to date." % fmt.bold(source_name))
        return None
    remote_index, remote_modified, remote_deleted, merged_files, resolution = (
        _get_incoming_source_files(
            source_name, source_configuration, local_index, dest_storage, reinstall, on_conflict
        )
    )
    if resolution == "skip":
        fmt.error(
            "dlt did not update verified source %s because files you modified conflict with the"
            " newest version. Merge the incoming changes from %s into your files, then run %s"
            " again. It keeps the current version of conflicting files and updates all other files."
            % (
                fmt.bold(source_name),
                fmt.bold(source_configuration.storage.make_full_path(source_name)),
                fmt.bold(_update_source_cmd(source_name)),
            )
        )
        raise CliCommandException()
    # kept conflicting files or a new version with the same files still update the index
    if (
        resolution is None
        and not remote_deleted
        and not remote_modified
        and installed_version == new_version
    ):
        fmt.echo("Verified source %s is up to date." % fmt.bold(source_name))
        return None

    state = WorkspaceWriteState(dest_storage, run_ctx.settings_dir)
    _add_source_files(
        state,
        source_configuration.storage,
        dest_storage,
        sources_dir,
        remote_modified,
        merged_files,
    )
    copied_files = state.commit(allow_overwrite=True)
    _save_source_files(
        source_name, dest_storage, remote_index, remote_modified, remote_deleted, merged_files
    )

    if installed_version and new_version and installed_version != new_version:
        updated_to = "from %s to %s" % (installed_version, new_version)
    else:
        updated_to = "to the newest version"
    fmt.echo()
    if resolution != "keep-current":
        fmt.echo("Verified source %s was updated %s!" % (fmt.bold(source_name), updated_to))
    elif remote_modified or remote_deleted:
        fmt.echo(
            "Verified source %s was updated %s, except for the conflicting files that keep the"
            " current version." % (fmt.bold(source_name), updated_to)
        )
    else:
        fmt.echo(
            "Verified source %s was marked as updated %s. No files were changed because all"
            " incoming changes conflict and the conflicting files keep the current version."
            % (fmt.bold(source_name), updated_to)
        )
    requirements = source_configuration.requirements
    if not requirements.is_installed_dlt_compatible():
        fmt.warning(
            "Verified source %s requires '%s'. Your dlt version is %s."
            % (source_name, requirements.dlt_requirement_base, requirements.current_dlt_version())
        )
    _echo_dependencies(
        source_configuration, _get_dependency_system(dest_storage) or utils.REQUIREMENTS_TXT
    )
    return copied_files


def _update_source_cmd(source_name: str) -> str:
    if fmt.get_cli_host_name() == "dlthub":
        return "dlthub pipeline update %s" % source_name
    return fmt.cli_cmd("init %s --update" % source_name)


def _get_incoming_source_files(
    source_name: str,
    source_configuration: SourceConfiguration,
    local_index: TVerifiedSourceFileIndex,
    dest_storage: FileStorage,
    reinstall: bool = False,
    on_conflict: Optional[TConflictResolution] = None,
) -> Tuple[
    TVerifiedSourceFileIndex,
    Dict[str, TVerifiedSourceFileEntry],
    Dict[str, TVerifiedSourceFileEntry],
    Dict[str, bytes],
    Optional[TConflictResolution],
]:
    """Finds the files of verified source `source_name` to copy and to delete. Merges user
    modifications into them and resolves conflicts with `on_conflict` or asks the user. With
    `reinstall`, all files of the source are copied and user modifications are dropped.

    Returns:
        Remote index, files to copy, files to delete, merged content of files to copy and
        the resolution of conflicts, `None` when there were no conflicts.
    """
    remote_index = files_ops.get_remote_source_index(
        source_configuration.storage.storage_path,
        source_configuration.files,
        source_configuration.requirements.dlt_version_constraint(),
        source_configuration.version,
    )
    merged_files: Dict[str, bytes] = {}
    resolution: Optional[TConflictResolution] = None
    if reinstall:
        remote_modified = dict(remote_index["files"])
        remote_deleted = {
            f: e for f, e in local_index["files"].items() if f not in remote_index["files"]
        }
    else:
        remote_new, remote_modified, remote_deleted = files_ops.gen_index_diff(
            local_index, remote_index
        )
        # find files that are modified locally
        conflict_modified, conflict_deleted = files_ops.find_conflict_files(
            local_index, remote_new, remote_modified, remote_deleted, dest_storage
        )
        merged_files, same_code_files = files_ops.merge_conflict_files(
            source_configuration.storage, local_index, conflict_modified, dest_storage
        )
        if merged_files:
            fmt.echo(
                "Following files you modified were MERGED with incoming changes: %s"
                % fmt.bold(", ".join(merged_files))
            )
        if same_code_files:
            fmt.echo(
                "Following files you changed only in formatting, comments or docstrings are"
                " REPLACED with the newest version: %s"
                % fmt.bold(", ".join(same_code_files))
            )
        conflict_modified = [
            f for f in conflict_modified if f not in merged_files and f not in same_code_files
        ]
        remote_modified.update(remote_new)
        if conflict_modified or conflict_deleted:
            resolution, remote_modified, remote_deleted = _select_source_files(
                source_name,
                remote_modified,
                remote_deleted,
                conflict_modified,
                conflict_deleted,
                merged_files,
                same_code_files,
                on_conflict,
            )
            if resolution == "keep-current":
                fmt.echo(
                    "Conflicting files %s did not get the incoming changes. To merge them yourself,"
                    " see the newest version in %s."
                    % (
                        fmt.bold(", ".join(conflict_modified + conflict_deleted)),
                        fmt.bold(source_configuration.storage.make_full_path(source_name)),
                    )
                )
    if remote_index["is_dirty"] and (remote_modified or remote_deleted):
        fmt.warning(
            f"The verified sources repository is dirty. {source_name} source files may"
            " not update correctly in the future."
        )
    return remote_index, remote_modified, remote_deleted, merged_files, resolution


def _add_source_files(
    state: WorkspaceWriteState,
    source_storage: FileStorage,
    dest_storage: FileStorage,
    sources_dir: str,
    remote_modified: Dict[str, TVerifiedSourceFileEntry],
    merged_files: Dict[str, bytes],
) -> None:
    for file_name in remote_modified:
        dest_path = dest_storage.make_full_path(os.path.join(sources_dir, file_name))
        if file_name in merged_files:
            state.add_new_file(dest_path, merged_files[file_name])
        else:
            state.add_file_copy(source_storage.make_full_path(file_name), dest_path)


def _save_source_files(
    source_name: str,
    dest_storage: FileStorage,
    remote_index: TVerifiedSourceFileIndex,
    remote_modified: Dict[str, TVerifiedSourceFileEntry],
    remote_deleted: Dict[str, TVerifiedSourceFileEntry],
    merged_files: Dict[str, bytes],
) -> None:
    """Deletes files removed from verified source `source_name` and saves its index"""
    for file_name in remote_deleted:
        if dest_storage.has_file(file_name):
            dest_storage.delete(file_name)
    files_ops.save_verified_source_local_index(source_name, remote_index)
    merged_written = [f for f in remote_modified if f in merged_files]
    if merged_written:
        fmt.echo(
            "Review the merged files, for example with %s: %s"
            % (fmt.bold("git diff"), fmt.bold(", ".join(merged_written)))
        )


def _select_source_files(
    source_name: str,
    remote_modified: Dict[str, TVerifiedSourceFileEntry],
    remote_deleted: Dict[str, TVerifiedSourceFileEntry],
    conflict_modified: Sequence[str],
    conflict_deleted: Sequence[str],
    merged_files: Collection[str] = (),
    same_code_files: Collection[str] = (),
    on_conflict: Optional[TConflictResolution] = None,
) -> Tuple[
    TConflictResolution, Dict[str, TVerifiedSourceFileEntry], Dict[str, TVerifiedSourceFileEntry]
]:
    fmt.echo(
        "Following files of verified source %s CONFLICT with the newest version:"
        % fmt.bold(source_name)
    )
    if conflict_modified:
        fmt.echo(
            "* CHANGED in the newest version and modified or deleted by you: %s"
            % fmt.bold(", ".join(conflict_modified))
        )
    if conflict_deleted:
        fmt.echo(
            "* DELETED in the newest version and modified by you: %s"
            % fmt.bold(", ".join(conflict_deleted))
        )
    can_update_files = set(remote_modified.keys()) - set(conflict_modified)
    can_delete_files = set(remote_deleted.keys()) - set(conflict_deleted)
    # merged files and files with the same code are listed by the caller
    show_update_files = can_update_files - set(merged_files) - set(same_code_files)
    if show_update_files:
        fmt.echo(
            "Unless you skip, following files are UPDATED: %s"
            % fmt.bold(", ".join(sorted(show_update_files)))
        )
    if can_delete_files:
        fmt.echo(
            "Unless you skip, following files are DELETED: %s"
            % fmt.bold(", ".join(sorted(can_delete_files)))
        )
    resolution = on_conflict
    if resolution is None:
        fmt.echo("  s: skip - change no files and stop")
        fmt.echo(
            "  i: keep incoming - replace conflicting files with the newest version, your"
            " modifications are lost"
        )
        fmt.echo("  c: keep current - leave conflicting files as they are, update all other files")
        key = fmt.prompt(
            "What should dlt do with the conflicting files?",
            "".join(CONFLICT_RESOLUTION_KEYS),
            default="c",
        )
        resolution = CONFLICT_RESOLUTION_KEYS[key]
    if resolution == "skip":
        fmt.echo("Skipping the update. No files were changed.")
        remote_modified.clear()
        remote_deleted.clear()
    elif resolution == "keep-current":
        fmt.echo("Keeping the current version of conflicting files and updating all other files.")
        remote_modified = {n: e for n, e in remote_modified.items() if n in can_update_files}
        remote_deleted = {n: e for n, e in remote_deleted.items() if n in can_delete_files}
    else:
        fmt.echo(
            "Keeping the incoming version: conflicting files are replaced with the newest version."
        )

    return resolution, remote_modified, remote_deleted


def _welcome_message(
    source_name: str,
    destination_type: str,
    source_configuration: SourceConfiguration,
    dependency_system: str,
    is_new_source: bool,
    added_pipeline_script: bool = True,
) -> None:
    new_entity_type = "pipeline" if destination_type else "source"
    fmt.echo()
    if source_configuration.source_type in ["template", "core"]:
        fmt.echo(
            "Your new %s %s is ready to be customized!" % (new_entity_type, fmt.bold(source_name))
        )
        if added_pipeline_script:
            fmt.echo(
                "* Review and change how dlt loads your data in %s"
                % fmt.bold(source_configuration.dest_pipeline_script)
            )
    else:
        fmt.echo("Verified source %s was added to your project!" % fmt.bold(source_name))
        if added_pipeline_script:
            fmt.echo(
                "* See the usage examples and code snippets to copy from %s"
                % fmt.bold(source_configuration.dest_pipeline_script)
            )

    if is_new_source:
        destination_str = " for %s" % fmt.bold(destination_type) if destination_type else ""
        fmt.echo(
            "* Add credentials%s and other secrets to %s"
            % (destination_str, fmt.bold(utils.make_dlt_settings_path(SECRETS_TOML)))
        )

    if destination_type == "destination":
        fmt.echo(
            "* You have selected the custom destination as your pipelines destination. Please refer"
            " to our docs at https://dlthub.com/docs/dlt-ecosystem/destinations/destination on how"
            " to add a destination function that will consume your data."
        )

    if dependency_system:
        _echo_dependencies(source_configuration, dependency_system)
    else:
        fmt.echo(
            "* %s was created. Install it with:\npip3 install -r %s"
            % (fmt.bold(utils.REQUIREMENTS_TXT), utils.REQUIREMENTS_TXT)
        )

    if is_new_source and new_entity_type == "pipeline":
        fmt.echo(
            "* Read %s for more information"
            % fmt.bold("https://dlthub.com/docs/walkthroughs/create-a-pipeline")
        )
    else:
        fmt.echo(
            "* Read %s for more information"
            % fmt.bold("https://dlthub.com/docs/walkthroughs/add-a-verified-source")
        )


def _echo_dependencies(source_configuration: SourceConfiguration, dependency_system: str) -> None:
    fmt.echo("* Add the required dependencies to %s:" % fmt.bold(dependency_system))
    compiled_requirements = source_configuration.requirements.compiled()
    for dep in compiled_requirements:
        fmt.echo("  " + fmt.bold(dep))
    qs = "' '"
    if dependency_system == utils.REQUIREMENTS_TXT:
        fmt.echo(
            "  To install with pip: %s"
            % fmt.bold(f"pip3 install '{qs.join(compiled_requirements)}'")
        )
    elif dependency_system == utils.PYPROJECT_TOML:
        fmt.echo("  To add with uv: %s" % fmt.bold(f"uv add '{qs.join(compiled_requirements)}'"))
    fmt.echo()


def _get_dependency_system(dest_storage: FileStorage) -> str:
    if dest_storage.has_file(utils.PYPROJECT_TOML):
        return utils.PYPROJECT_TOML
    elif dest_storage.has_file(utils.REQUIREMENTS_TXT):
        return utils.REQUIREMENTS_TXT
    else:
        return None


def _list_template_sources() -> Dict[str, SourceConfiguration]:
    template_storage = files_ops.get_single_file_templates_storage()
    sources: Dict[str, SourceConfiguration] = {}
    for source_name in files_ops.get_sources_names(template_storage, source_type="template"):
        sources[source_name] = files_ops.get_template_configuration(
            template_storage, source_name, source_name
        )
    return sources


def _list_core_sources() -> Dict[str, SourceConfiguration]:
    core_sources_storage = files_ops.get_core_sources_storage()

    sources: Dict[str, SourceConfiguration] = {}
    for source_name in files_ops.get_sources_names(core_sources_storage, source_type="core"):
        sources[source_name] = files_ops.get_core_source_configuration(
            core_sources_storage, source_name, eject_source=False
        )
    return sources


def _list_verified_sources(verified_sources_storage: FileStorage) -> Dict[str, SourceConfiguration]:
    sources: Dict[str, SourceConfiguration] = {}
    for source_name in files_ops.get_sources_names(
        verified_sources_storage, source_type="verified"
    ):
        try:
            sources[source_name] = files_ops.get_verified_source_configuration(
                verified_sources_storage, source_name
            )
        except Exception as ex:
            fmt.warning(f"Verified source {source_name} not available: {ex}")

    return sources


def _list_core_destinations() -> list[str]:
    return dlt.destinations.__all__


def init_command_wrapper(
    source_name: str,
    destination_type: str,
    repo_location: Optional[str],
    branch: Optional[str],
    eject_source: bool = False,
) -> None:
    init_command(
        source_name,
        destination_type,
        repo_location,
        branch,
        eject_source,
    )
    _save_given_verified_sources_repo(repo_location, branch)


def update_source_command_wrapper(
    source_name: str,
    repo_location: Optional[str],
    branch: Optional[str],
    reinstall: bool = False,
    on_conflict: Optional[TConflictResolution] = None,
) -> None:
    update_source_command(source_name, repo_location, branch, reinstall, on_conflict)
    _save_given_verified_sources_repo(repo_location, branch)


@utils.track_command("list_sources", False)
def list_sources_command_wrapper(repo_location: Optional[str], branch: Optional[str]) -> None:
    list_sources_command(repo_location, branch)
    _save_given_verified_sources_repo(repo_location, branch)


def _save_given_verified_sources_repo(repo_location: Optional[str], branch: Optional[str]) -> None:
    """Records the verified sources repository when the command got `--location` or `--branch`. A
    branch that names a tag or a commit is used once and is not recorded."""
    if branch:
        location, _ = files_ops.resolve_verified_sources_repo(repo_location, branch)
        if git.is_head_detached(location, get_dlt_repos_dir()):
            branch = None
    if repo_location is not None or branch is not None:
        files_ops.save_verified_sources_repo(
            *files_ops.resolve_verified_sources_repo(repo_location, branch)
        )


@utils.track_command("list_sources", False, operation="init_templates")
def list_init_templates_command_wrapper() -> None:
    list_init_templates_command()


@utils.track_command("list_sources", False, operation="updates")
def list_source_updates_command_wrapper(
    repo_location: Optional[str], branch: Optional[str], source_name: str = None
) -> None:
    list_source_updates_command(repo_location, branch, source_name)
    _save_given_verified_sources_repo(repo_location, branch)


@utils.track_command("list_destinations", False)
def list_destinations_command_wrapper() -> None:
    list_destinations_command()
