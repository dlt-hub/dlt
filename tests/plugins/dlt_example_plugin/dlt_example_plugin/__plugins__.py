import os
import argparse
from typing import TYPE_CHECKING, Any, ClassVar, Dict, List, Optional, Sequence, Type

from dlt.common.configuration import plugins
from dlt.common.configuration.providers import ConfigProvider
from dlt.common.configuration.specs.pluggable_run_context import RunContextBase
from dlt._workspace.cli import SupportsCliCommand
from dlt.common.runtime.run_context import RunContext, DOT_DLT, active

from dlt._workspace._workspace_context import WorkspaceRunContext
from dlt._workspace.cli.exceptions import CliCommandException

if TYPE_CHECKING:
    from dlt._workspace.deployment.typing import TJobsDeploymentManifest
    from dlt._workspace.typing import TEnvironmentDefinition


class RunContextTest(RunContext):
    @property
    def run_dir(self) -> str:
        # use the location of __init__ as run dir so we are running inside the Python module
        # and we can obtain it via `module` property of run_context
        return os.path.dirname(__file__)

    @property
    def settings_dir(self) -> str:
        return os.path.join(self.run_dir, DOT_DLT)

    @property
    def data_dir(self) -> str:
        from tests.utils import get_test_storage_root

        return os.path.abspath(get_test_storage_root())

    @property
    def local_dir(self) -> str:
        return os.path.join(self.data_dir, "tmp")

    @property
    def runtime_kwargs(self) -> Dict[str, Any]:
        return {"profile": "dev"}

    @property
    def name(self) -> str:
        return "dlt-test"


@plugins.hookimpl(specname="plug_run_context", tryfirst=True)
def plug_run_context_impl(
    run_dir: Optional[str], runtime_kwargs: Optional[Dict[str, Any]]
) -> Optional[RunContextBase]:
    print("PLUG TEST")
    # test fallback to OSS, also when a test activates a workspace
    runtime_kwargs = runtime_kwargs or {}
    if runtime_kwargs.get("passthrough") or runtime_kwargs.get("_required"):
        return None
    return RunContextTest(run_dir)


class ExampleException(Exception):
    pass


class ExampleCommand(SupportsCliCommand):
    command: str = "example"
    help_string: str = "Example command"
    docs_url: str = "DEFAULT_DOCS_URL"

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--name", type=str, help="Name to print")
        parser.add_argument("--result", type=str, help="How to result")

    def execute(self, args: argparse.Namespace) -> None:
        print(f"Example command executed with name: {args.name}")

        # pass without return
        if args.result == "pass":
            pass
        if args.result == "known_error":
            raise CliCommandException(error_code=-33, docs_url="MODIFIED_DOCS_URL")
        if args.result == "unknown_error":
            raise ExampleException("No one knows what is going on")


class InitCommand(SupportsCliCommand):
    command: str = "init"
    help_string: str = "Init command"
    docs_url: str = "INIT_DOCS_URL"

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        pass

    def execute(self, args: argparse.Namespace) -> None:
        print("Plugin overwrote init command")
        raise CliCommandException(error_code=-55)


class LegacyCommand(SupportsCliCommand):
    command: str = "legacy"
    help_string: str = "Legacy command registered without host parameter"
    docs_url: str = "LEGACY_DOCS_URL"

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        pass

    def execute(self, args: argparse.Namespace) -> None:
        print("Legacy command executed")


@plugins.hookimpl(specname="plug_cli")
def plug_cli_example(host: str) -> Optional[Type[SupportsCliCommand]]:
    if host not in ("dlt", "dlthub"):
        return None
    return ExampleCommand


@plugins.hookimpl(specname="plug_cli", tryfirst=True)
def plug_cli_init_new(host: str) -> Optional[Type[SupportsCliCommand]]:
    # should be executed before dlt command got plugged in (tryfirst) to override it.
    # `init` is a dlt-only built-in, so the override is also dlt-only.
    if host != "dlt":
        return None
    return InitCommand


@plugins.hookimpl(specname="plug_cli")
def plug_cli_legacy() -> Type[SupportsCliCommand]:
    # legacy hookimpl without `host` parameter; pluggy keeps calling it because
    # it discovers args by introspection. Verifies backward compatibility.
    return LegacyCommand


class TInfoACommand(SupportsCliCommand):
    """Top-level extend, first plugin — defines parser args and executes."""

    command: str = "t_info"
    help_string: str = "Show info (combined from multiple plugins)"
    compose = "extend"

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        # `--detailed` (not `--verbose`) so it doesn't clash with the global `-v/--verbose`
        # consumed by the top-level pre-parser before subparsers see argv.
        parser.add_argument("--detailed", action="store_true", help="Detailed output")

    def execute(self, args: argparse.Namespace) -> None:
        print(f"t_info A: detailed={args.detailed}")


class TInfoBCommand(SupportsCliCommand):
    """Top-level extend, second plugin — only its execute fires; configure_parser is skipped.

    Declares the same `--detailed` arg as `TInfoACommand`. If the dispatcher ever calls
    both plugins' `configure_parser` (violating the extend contract), argparse will
    raise `ArgumentError: conflicting option string --detailed` and the test will fail.
    """

    command: str = "t_info"
    help_string: str = "Show info (combined from multiple plugins)"
    compose = "extend"

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--detailed", action="store_true", help="Detailed output")

    def execute(self, args: argparse.Namespace) -> None:
        print(f"t_info B: detailed={args.detailed}")


class TWorkspaceCommand(SupportsCliCommand):
    """Top-level additive — base for sub-subcommand additions."""

    command: str = "t_workspace"
    help_string: str = "Test workspace (additive base for subcommand tests)"
    compose = "additive"

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        sub = parser.add_subparsers(dest="t_workspace_op")
        info = sub.add_parser("info", help="Show test workspace info")
        info.set_defaults(func=lambda args: print("t_workspace info"))

    def execute(self, args: argparse.Namespace) -> None:
        # fallback when no sub-subcommand selected
        print("t_workspace (no subcommand)")


class TWorkspaceSwitchCommand(SupportsCliCommand):
    """Sub-subcommand — adds `switch` under `t_workspace` from a separate plugin."""

    parent: str = "t_workspace"
    command: str = "switch"
    help_string: str = "Switch workspaces (added from addon plugin)"

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--target", type=str, help="Target workspace")

    def execute(self, args: argparse.Namespace) -> None:
        print(f"t_workspace switch: target={args.target}")


@plugins.hookimpl(specname="plug_cli", tryfirst=True)
def plug_cli_t_info_a(host: str) -> Optional[Type[SupportsCliCommand]]:
    if host != "dlthub":
        return None
    return TInfoACommand


@plugins.hookimpl(specname="plug_cli")
def plug_cli_t_info_b(host: str) -> Optional[Type[SupportsCliCommand]]:
    if host != "dlthub":
        return None
    return TInfoBCommand


@plugins.hookimpl(specname="plug_cli")
def plug_cli_t_workspace(host: str) -> Optional[Type[SupportsCliCommand]]:
    if host != "dlthub":
        return None
    return TWorkspaceCommand


@plugins.hookimpl(specname="plug_cli")
def plug_cli_t_workspace_switch(host: str) -> Optional[Type[SupportsCliCommand]]:
    if host != "dlthub":
        return None
    return TWorkspaceSwitchCommand


class TAiStatusCheckCommand(SupportsCliCommand):
    """Extends `dlthub ai status` with an additional check."""

    command: str = "status"
    parent = "ai"
    help_string: str = "Show AI setup status"
    compose = "extend"

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        raise AssertionError("dlt `ai status` must configure the parser")

    def execute(self, args: argparse.Namespace) -> None:
        print("t_ai_status check: ok")


@plugins.hookimpl(specname="plug_cli")
def plug_cli_t_ai_status(host: str) -> Optional[Type[SupportsCliCommand]]:
    if host != "dlthub":
        return None
    return TAiStatusCheckCommand


class TLocalRunCommand(SupportsCliCommand):
    """Adds `dlthub local t_run`, which finds a job by its name and runs it like `local run`."""

    command: str = "t_run"
    parent = "local"
    help_string: str = "Run a job by its name"

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        from dlt._workspace.cli.local_run import add_run_args

        add_run_args(parser, include_interval_and_refresh=True, selector_help="Name of the job")

    def execute(self, args: argparse.Namespace) -> None:
        from dlt._workspace.cli.local_run import execute_run
        from dlt._workspace.deployment.local_run import load_manifest_with_warnings, pick_one_job

        manifest, _, _ = load_manifest_with_warnings(args.deployment, None)
        job_def, _ = pick_one_job(
            [
                (job_def, "manual:")
                for job_def in manifest["jobs"]
                if job_def["job_ref"].split(".")[-1] == args.selector_or_job_ref
            ]
        )
        execute_run(args, job_ref=job_def["job_ref"])


@plugins.hookimpl(specname="plug_cli")
def plug_cli_t_local_run(host: str) -> Optional[Type[SupportsCliCommand]]:
    # `dlthub local` exists only in a workspace
    if host != "dlthub" or not isinstance(active(), WorkspaceRunContext):
        return None
    return TLocalRunCommand


@plugins.hookimpl(specname="plug_deployment_manifest_processor")
def plug_deployment_manifest_processor_impl(
    manifest: "TJobsDeploymentManifest", environment: Optional["TEnvironmentDefinition"]
) -> Optional[List[str]]:
    # the deployment package is imported when dlt generates a manifest, not when it loads plugins
    from dlt_example_plugin.manifest_processor import process_manifest  # type: ignore[import-not-found]

    return process_manifest(manifest)


@plugins.hookimpl(specname="plug_config_providers")
def plug_config_providers_impl() -> Sequence[ConfigProvider]:
    from dlt.common.configuration.providers.doc import CustomLoaderDocProvider

    return [
        CustomLoaderDocProvider(
            "example_plugin", lambda: {"example_plugin": {"api_key": "from-plugin"}}
        )
    ]
