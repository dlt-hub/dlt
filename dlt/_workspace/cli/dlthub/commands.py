"""Parser classes for the `dlthub` CLI host."""

import argparse
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, List, Optional, get_args

from dlt.common.configuration.plugins import TCliCommandCompose

from dlt._workspace.cli import echo as fmt
from dlt._workspace.cli import SupportsCliCommand, DEFAULT_VERIFIED_SOURCES_REPO
from dlt._workspace.cli.dlthub._profile_options import (
    MANAGES_PROFILES_REFUSAL,
    NO_PROFILE_OPTIONS,
)
from dlt._workspace.cli.dlthub.typing import TProfileOptions
from dlt._workspace.cli.dlthub.ai.typing import TAIAgentName
from dlt._workspace.cli.exceptions import CliCommandException
from dlt._workspace.access import DATA_ACCESS_LEVELS
from dlt._workspace.cli.utils import (
    add_update_conflict_args,
    display_run_context_info,
    make_mcp_run_flags,
    track_command,
)
from dlt._workspace.cli.commands import (
    InitCommand,
    PipelineCommand as DltPipelineCommand,
    SchemaCommand,
    TelemetryCommand,
)

if TYPE_CHECKING:
    from dlt._workspace.cli.dlthub.ai.agents import _AIAgent

AI_AGENT_CHOICES: List[str] = list(get_args(TAIAgentName))


class AiCommand(SupportsCliCommand):
    command = "ai"
    compose: TCliCommandCompose = "additive"
    profile_options: TProfileOptions = {
        "subcommands": {
            "init": NO_PROFILE_OPTIONS,
            "rules": NO_PROFILE_OPTIONS,
            "toolkit": NO_PROFILE_OPTIONS,
            # bare `ai mcp` runs the server, as `ai mcp run` does
            "mcp": {"takes": "profile", "subcommands": {"install": NO_PROFILE_OPTIONS}},
        }
    }
    help_string = "Use AI-powered development tools and utilities"
    description = "Configure your LLM-enabled IDE and MCP server."

    def configure_parser(self, ai_cmd: argparse.ArgumentParser) -> None:
        self.parser = ai_cmd

        # additive parent declares the subparsers action so plugin sub-subcommands can find it
        ai_subparsers = ai_cmd.add_subparsers(
            title="Available subcommands", dest="operation", required=False
        )

        # init command
        from dlt._workspace.cli._repo_source import add_repo_source_arguments
        from dlt._workspace.cli._urls import DEFAULT_AI_WORKBENCH_REPO

        init_cmd = ai_subparsers.add_parser(
            "init",
            help="Install initial AI rules and skills for your AI coding agent",
        )
        init_cmd.add_argument(
            "--agent",
            choices=AI_AGENT_CHOICES,
            default=None,
            help="AI coding agent to install for. Auto-detected if omitted.",
        )
        add_repo_source_arguments(
            init_cmd, "dltHub AI Harness repository", DEFAULT_AI_WORKBENCH_REPO
        )
        init_cmd.add_argument(
            "--overwrite",
            default=False,
            action="store_true",
            help=(
                "Overwrite existing files instead of skipping them. Remove files that the"
                " installed version shipped and the new version does not."
            ),
        )

        rules_cmd = ai_subparsers.add_parser(
            "rules",
            help="Print the rules your AI coding agent gets when a session starts",
            description=(
                "Prints links to the installed rule skills for agents without rule files. Codex"
                " runs it from the session start hook that toolkit install adds."
            ),
        )
        rules_cmd.add_argument(
            "--agent",
            choices=AI_AGENT_CHOICES,
            default=None,
            help=(
                "AI coding agent to print the rules for. Defaults to the agent that"
                " `dlthub ai init` configured."
            ),
        )

        # secrets command group
        secrets_cmd = ai_subparsers.add_parser(
            "secrets",
            help="Manage secrets files used by dlt",
            description="List, view (redacted), or update secret files used by dlt providers.",
        )
        secrets_subparsers = secrets_cmd.add_subparsers(
            title="Available subcommands", dest="secrets_operation", required=False
        )
        secrets_subparsers.add_parser(
            "list",
            help="List secret file locations from providers",
        )
        view_cmd = secrets_subparsers.add_parser(
            "view-redacted",
            help="Print secrets TOML with all values replaced by '***'",
            description=(
                "Without --path, shows the unified view merged from all project"
                " secret files. With --path, shows that exact file."
            ),
        )
        view_cmd.add_argument(
            "--path",
            default=None,
            help="Show this exact file instead of the unified provider view",
        )
        update_cmd = secrets_subparsers.add_parser(
            "update-fragment",
            help="Merge a TOML fragment into the secrets file",
        )
        update_cmd.add_argument(
            "fragment",
            nargs="?",
            default=None,
            help="TOML fragment string to merge; reads from stdin if omitted",
        )
        update_cmd.add_argument(
            "--path",
            required=True,
            help="Path to the secrets TOML file to write to",
        )

        # toolkit command group — verb-first form: `ai toolkit <verb> <name>`
        toolkit_cmd = ai_subparsers.add_parser(
            "toolkit",
            help="Manage AI toolkit plugins (list, info, install)",
        )
        toolkit_sub = toolkit_cmd.add_subparsers(dest="toolkit_operation", required=False)

        # shared parent with --location and --branch
        toolkit_common = argparse.ArgumentParser(add_help=False)
        add_repo_source_arguments(
            toolkit_common, "dltHub AI Harness repository", DEFAULT_AI_WORKBENCH_REPO
        )
        toolkit_common.add_argument(
            "--see-all",
            default=False,
            action="store_true",
            help="Include toolkits and components that are hidden from the AI coding agent.",
        )

        list_cmd = toolkit_sub.add_parser(
            "list",
            help="List available toolkits",
            parents=[toolkit_common],
        )
        info_cmd = toolkit_sub.add_parser(
            "info",
            help="Show toolkit contents and components",
            parents=[toolkit_common],
        )
        info_cmd.add_argument("name", help="Toolkit name")
        for agent_scoped_cmd in (list_cmd, info_cmd):
            agent_scoped_cmd.add_argument(
                "--agent",
                choices=AI_AGENT_CHOICES,
                default=None,
                help="AI coding agent whose toolkits to show. Auto-detected if omitted.",
            )
        install_cmd = toolkit_sub.add_parser(
            "install",
            help="Install toolkit components into project",
            parents=[toolkit_common],
        )
        install_cmd.add_argument("name", help="Toolkit name")
        install_cmd.add_argument(
            "--agent",
            choices=AI_AGENT_CHOICES,
            default=None,
            help="AI coding agent to install for. Auto-detected if omitted.",
        )
        install_cmd.add_argument(
            "--overwrite",
            default=False,
            action="store_true",
            help=(
                "Overwrite existing files instead of skipping them. Remove files that the"
                " installed version shipped and the new version does not."
            ),
        )
        install_cmd.add_argument(
            "--strict",
            default=False,
            action="store_true",
            help="Fail on validation warnings (invalid frontmatter, etc.).",
        )

        # shared run flags — used by both `dlt ai mcp [flags]` and `dlt ai mcp run [flags]`
        mcp_run_flags = make_mcp_run_flags(default_port=8000)

        mcp_cmd = ai_subparsers.add_parser(
            "mcp",
            help="Run or install the dlt MCP server",
            parents=[mcp_run_flags],
        )
        mcp_sub = mcp_cmd.add_subparsers(dest="mcp_operation", required=False)

        mcp_sub.add_parser("run", help="Start the MCP server (default)", parents=[mcp_run_flags])

        mcp_install_cmd = mcp_sub.add_parser(
            "install",
            help="Install MCP server config into the current project",
        )
        mcp_install_cmd.add_argument(
            "--agent",
            choices=AI_AGENT_CHOICES,
            default=None,
            help="AI coding agent to install for. Auto-detected if omitted.",
        )
        mcp_install_cmd.add_argument(
            "--features",
            nargs="*",
            default=None,
            help="MCP feature sets to include in the server config",
        )
        mcp_install_cmd.add_argument(
            "--name",
            default="dlt-workspace",
            help="Server name in the MCP config (default: dlt-workspace)",
        )
        mcp_install_cmd.add_argument(
            "--overwrite",
            default=False,
            action="store_true",
            help="Overwrite existing server config instead of skipping.",
        )

    def execute(self, args: argparse.Namespace) -> None:
        from dlt._workspace.cli.dlthub.ai import (
            ai_init_command,
            ai_mcp_run_command,
            ai_mcp_install_command,
            ai_rules_command,
            ai_secrets_list_command,
            ai_secrets_view_redacted_command,
            ai_secrets_update_fragment_command,
            ai_toolkit_install_command,
            ai_toolkit_list_command,
            ai_toolkit_info_command,
        )

        # the composer dispatches `status` and the other plugin sub-subcommands via `args.execute`
        if args.operation == "init":
            ai_init_command(
                agent=args.agent,
                location=args.location,
                branch=args.branch,
                overwrite=args.overwrite,
            )
        elif args.operation == "rules":
            ai_rules_command(agent=args.agent)
        elif args.operation == "secrets":
            op = getattr(args, "secrets_operation", None)
            if op == "view-redacted":
                ai_secrets_view_redacted_command(path=args.path)
            elif op == "update-fragment":
                fragment = args.fragment or sys.stdin.read()
                ai_secrets_update_fragment_command(fragment=fragment, path=args.path)
            else:
                ai_secrets_list_command()
        elif args.operation == "toolkit":
            tk_op = getattr(args, "toolkit_operation", None)
            if tk_op == "list":
                ai_toolkit_list_command(
                    location=args.location,
                    branch=args.branch,
                    agent=args.agent,
                    see_all=args.see_all,
                )
            elif tk_op == "info":
                if not args.name:
                    fmt.error("Toolkit name is required for 'info'.")
                    raise CliCommandException()
                ai_toolkit_info_command(
                    name=args.name,
                    location=args.location,
                    branch=args.branch,
                    agent=args.agent,
                    see_all=args.see_all,
                )
            elif tk_op == "install":
                if not args.name:
                    fmt.error("Toolkit name is required for 'install'.")
                    raise CliCommandException()
                ai_toolkit_install_command(
                    name=args.name,
                    agent=args.agent,
                    location=args.location,
                    branch=args.branch,
                    overwrite=args.overwrite,
                    strict=args.strict,
                    see_all=args.see_all,
                )
            else:
                # default: list toolkits
                ai_toolkit_list_command()
        elif args.operation == "mcp":
            mcp_op = getattr(args, "mcp_operation", None)
            if mcp_op == "install":
                ai_mcp_install_command(
                    agent=args.agent,
                    features=args.features,
                    name=args.name,
                    overwrite=args.overwrite,
                )
            else:
                # default: run
                ai_mcp_run_command(
                    port=getattr(args, "port", 8000),
                    stdio=getattr(args, "stdio", False),
                    sse=getattr(args, "sse", False),
                    features=getattr(args, "features", None),
                    no_default_features=getattr(args, "no_default_features", False),
                    access=getattr(args, "access", None),
                )
        else:
            self.parser.print_usage()


class AiStatusCommand(SupportsCliCommand):
    """`dlthub ai status` — plugins add their own checks with `compose="extend"`."""

    command = "status"
    parent = "ai"
    compose: TCliCommandCompose = "extend"
    profile_options: TProfileOptions = NO_PROFILE_OPTIONS
    help_string = (
        "Show AI setup status: dlt version, agent, active profile, toolkits, readiness checks"
    )
    description: Optional[str] = None
    docs_url: Optional[str] = None

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        self.parser = parser

    def execute(self, args: argparse.Namespace) -> None:
        from dlt._workspace.cli.dlthub.ai import ai_status_command

        ai_status_command()


def _add_common_run_args(
    parser: argparse.ArgumentParser, *, include_interval_and_refresh: bool
) -> None:
    """Shared arg surface for `dlthub local run` / `local serve` / `local pipeline run`."""
    parser.add_argument(
        "selector_or_job_ref",
        nargs="?",
        default=None,
        help="Job ref, trigger selector (tag:..., schedule:*), or a .py file to run as a script.",
    )
    parser.add_argument(
        "--deployment",
        default=None,
        metavar="FILE",
        help=(
            "Path to a .py deployment module. Defaults to the deployment module of the"
            " environment, else __deployment__.py."
        ),
    )
    parser.add_argument(
        "--job-ref",
        default=None,
        metavar="REF",
        help="Pick this job when the selector matches multiple jobs.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Resolve the job and print the entry point without launching",
    )
    parser.add_argument(
        "-c",
        "--config",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Config key=value pairs passed to the job (repeatable)",
    )
    if include_interval_and_refresh:
        parser.add_argument(
            "--start",
            default=None,
            metavar="ISO",
            help=(
                "Override interval start (ISO 8601). Naive values use the job's timezone. A"
                " schedule: job snaps it back to the latest cron tick."
            ),
        )
        parser.add_argument(
            "--end",
            default=None,
            metavar="ISO",
            help=(
                "Override interval end (ISO 8601). Defaults to the end of the last elapsed tick or"
                " period if --start is set, never past the declared interval end."
            ),
        )
        parser.add_argument(
            "--refresh",
            action="store_true",
            help="Request a refresh run.",
        )


_DESTRUCTIVE_OPS = frozenset({"run", "serve", "drop", "clean", "sync"})


def _is_destructive_local_op(args: argparse.Namespace) -> bool:
    """Ops that change workspace state"""
    op = getattr(args, "local_op", None)
    inner = getattr(args, "operation", None)
    return op in _DESTRUCTIVE_OPS or inner in _DESTRUCTIVE_OPS


class LocalWorkspaceCommand(SupportsCliCommand):
    """`dlthub local` — replace-mode shell hosting run/info/show/clean/schema/telemetry/pipeline."""

    command = "local"
    compose: TCliCommandCompose = "replace"
    profile_options: TProfileOptions = {
        "subcommands": {
            "profile": {"takes": "none", "refusal": MANAGES_PROFILES_REFUSAL},
            "schema": NO_PROFILE_OPTIONS,
        }
    }
    help_string = (
        "Operations on the local Workspace (run, serve, info, show, clean, schema,"
        " telemetry, pipeline)"
    )
    description = "Local-only operations on the current workspace."
    docs_url: Optional[str] = None

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        self.parser = parser
        # `dest="local_op"` keeps the inner pipeline subparsers' `dest="operation"` from clashing
        sub = parser.add_subparsers(title="Available subcommands", dest="local_op", required=False)

        info_p = sub.add_parser("info", help="Display detailed local workspace info")
        info_p.add_argument(
            "--show-manifest",
            action="store_true",
            help="Print only the expanded deployment manifest, as YAML",
        )
        info_p.add_argument(
            "--show-requirements",
            action="store_true",
            help="Print only the requirements manifest that a deployment uploads, as JSON",
        )

        show_p = sub.add_parser("show", help="Show workspace dashboard")
        show_p.add_argument(
            "--edit",
            action="store_true",
            help="Eject Dashboard and start editable version",
            default=None,
        )

        run_p = sub.add_parser(
            "run",
            help="Run a single batch workspace job locally",
            description=(
                "Run one batch job by selector or job ref. A plain `.py` path is run as a"
                " regular script."
            ),
        )
        _add_common_run_args(run_p, include_interval_and_refresh=True)

        serve_p = sub.add_parser(
            "serve",
            help="Serve an interactive workspace job locally (notebook, dashboard, app)",
            description=(
                "Serve one interactive job (marimo, Streamlit, FastMCP, ...). Same selector"
                " / `--job-ref` semantics as `dlthub local run`."
            ),
        )
        _add_common_run_args(serve_p, include_interval_and_refresh=False)

        clean_p = sub.add_parser(
            "clean",
            help=(
                "Remove the state and data folders of the active profile: locally loaded data and"
                " pipeline working directories. Remote destinations are not affected."
            ),
        )
        clean_p.add_argument(
            "--skip-local-data-dir",
            action="store_true",
            default=False,
            help="Does not delete locally loaded data but removes pipeline working dirs.",
        )

        profile_p = sub.add_parser(
            "profile",
            help="Profile operations that affect only the local workspace",
            description="Profile operations scoped to the local workspace.",
        )
        profile_sub = profile_p.add_subparsers(
            title="Available subcommands", dest="operation", required=False
        )
        use_p = profile_sub.add_parser(
            "use",
            help=(
                "Make a profile the active profile. Local commands run with it until you make"
                " another profile active."
            ),
        )
        use_p.add_argument(
            "profile_name", nargs="?", help="Profile name. Omit it to show the active profile."
        )

        # delegate parser definition; `execute` re-instantiates fresh — these classes
        # don't reach for `self.parser` after configure_parser
        schema_p = sub.add_parser(
            "schema",
            help=SchemaCommand.help_string,
            description=SchemaCommand.description,
        )
        SchemaCommand().configure_parser(schema_p)
        TelemetryCommand().configure_parser(
            sub.add_parser(
                "telemetry",
                help=TelemetryCommand.help_string,
                description=TelemetryCommand.description,
            )
        )

        # dlt OSS pipeline verbs — verb-first form: `pipeline <verb> <pipeline_name>`
        pipeline_p = sub.add_parser(
            "pipeline",
            help="Local pipeline operations (info, drop, sync, load-package, etc.)",
        )
        pipeline_p.add_argument("--pipelines-dir", help="Pipelines working directory", default=None)
        # PipelineCommand.execute reads list_pipelines and pipeline_name even when no verb is set
        pipeline_p.set_defaults(list_pipelines=False, pipeline_name=None)
        pipeline_sub = pipeline_p.add_subparsers(
            title="Available subcommands", dest="operation", required=False
        )
        pipeline_sub.add_parser(
            "list",
            help="List local pipelines",
            description="List pipelines in the working directory.",
        )

        # `pipeline run <name>` — run the job that delivers to the named pipeline.
        # Defined here, before `_add_operation_subparsers`, because it doesn't
        # follow the verb-first <verb> <pipeline> form of dlt-OSS verbs.
        pipeline_run_p = pipeline_sub.add_parser(
            "run",
            help="Run a job by pipeline name",
            description=(
                "Run the job whose `deliver.pipeline_name` matches. Use --job-ref"
                " when multiple jobs target the same pipeline."
            ),
        )
        pipeline_run_p.add_argument(
            "pipeline_name", help="Pipeline name to match against `deliver.pipeline_name`"
        )
        pipeline_run_p.add_argument(
            "--job-ref",
            default=None,
            metavar="REF",
            help="Narrow to this job when multiple jobs deliver to the same pipeline",
        )
        pipeline_run_p.add_argument(
            "--refresh",
            action="store_true",
            help=(
                "Request a refresh run. A job with refresh_propagation=block ignores it. A job"
                " with skip processes its intervals again without the refresh signal."
            ),
        )
        pipeline_run_p.add_argument(
            "--dry-run",
            action="store_true",
            help="Resolve the job and print the entry point without launching",
        )

        # stash so `execute` reuses the same instance with `self.parser` set —
        # PipelineCommand.execute calls `self.parser.print_usage()` when pipeline_name is missing
        from dlt._workspace.cli.dlthub._local_workspace_command import _add_pipeline_name

        self._pipeline_cmd = DltPipelineCommand()
        self._pipeline_cmd.parser = pipeline_p
        self._pipeline_cmd._add_operation_subparsers(
            pipeline_sub, pre_positional_callback=_add_pipeline_name
        )

    def execute(self, args: argparse.Namespace) -> None:
        from dlt._workspace._workspace_context import active
        from dlt._workspace.cli.dlthub._local_workspace_command import (
            clean_workspace,
            execute_pipeline_run,
            execute_run,
            execute_serve,
            print_workspace_info,
            show_workspace,
        )

        if _is_destructive_local_op(args):
            display_run_context_info()

        op = getattr(args, "local_op", None)
        if op == "pipeline":
            if getattr(args, "operation", None) == "run":
                track_command("local.pipeline", False, operation="run")(execute_pipeline_run)(args)
                return
            self._pipeline_cmd.execute(args)
            return
        if op == "schema":
            SchemaCommand().execute(args)
            return
        if op == "telemetry":
            TelemetryCommand().execute(args)
            return
        if op == "run":
            track_command("local", False, operation="run")(execute_run)(args)
            return
        if op == "serve":
            track_command("local", False, operation="serve")(execute_serve)(args)
            return
        if op == "show":
            show_workspace(active(), args.edit)
            return
        if op == "clean":
            clean_workspace(active(), args)
            return
        if op == "info":
            print_workspace_info(
                active(),
                getattr(args, "verbosity", 0),
                show_manifest=args.show_manifest,
                show_requirements=args.show_requirements,
            )
            return
        if op == "profile":
            from dlt._workspace.cli.dlthub._profile_command import pin_profile

            if getattr(args, "operation", None) == "use":
                pin_profile(active(), args.profile_name)
            else:
                self.parser.print_help()
            return
        # bare `dlthub local` — print help
        self.parser.print_help()


class ProfileCommand(SupportsCliCommand):
    """`dlthub profile` — additive shell with inline info / list."""

    command = "profile"
    compose: TCliCommandCompose = "additive"
    profile_options: TProfileOptions = {"takes": "none", "refusal": MANAGES_PROFILES_REFUSAL}
    help_string = "Manage workspace profiles and environments"
    description = (
        "Show, list and add workspace profiles and environments. A local profile never leaves"
        " this machine. A remote profile belongs to an environment and deploys with it. Each"
        " profile gives none, read or write data access."
    )
    docs_url: Optional[str] = None

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        self.parser = parser
        # additive parent declares the subparsers action so plugin sub-subcommands can find it
        sub = parser.add_subparsers(title="Available subcommands", dest="operation", required=False)

        sub.add_parser(
            "info",
            help="Display the active profile (location, data access, paths, providers)",
        )
        sub.add_parser(
            "list",
            help="List the declared profiles, with the workspace deployment of each environment",
        )
        add_p = sub.add_parser(
            "add",
            help="Add a profile",
            description=(
                "Adds a profile to .dlt/.workspace and creates its settings files,"
                " NAME.config.toml and NAME.secrets.toml in .dlt. Without --local, the profile is"
                " a remote profile. It belongs to the environment that --environment names, else"
                " to the default environment. It gets the data access that --access gives, else"
                " write data access. The first profile with a data access in an environment"
                " becomes the default profile for that data access. `profile add-environment`"
                " adds the default write profile, which deployments are made with. A local"
                " profile has write data access, belongs to no environment and"
                " never deploys. A profile without data access gets no settings files. For a"
                " declared profile, dlt creates only the settings files that are missing and"
                " fails when none is missing. dlt shows what it will change and asks for"
                " confirmation."
            ),
        )
        add_p.add_argument("profile_name", help="Profile name: letters, digits, `_` and `-`")
        location = add_p.add_mutually_exclusive_group()
        location.add_argument(
            "--remote",
            action="store_const",
            const="remote",
            dest="location",
            default=None,
            help="Add a remote profile (default)",
        )
        location.add_argument(
            "--local",
            action="store_const",
            const="local",
            dest="location",
            help="Add a local profile",
        )
        add_p.add_argument(
            "--access",
            choices=DATA_ACCESS_LEVELS,
            default=None,
            dest="data_access",
            help="Data access of a remote profile: none, read or write (default)",
        )
        # the environment to add the profile to, not one to activate: `dlthub profile` takes no
        # profile options
        add_p.add_argument(
            "--environment",
            dest="env",
            metavar="NAME",
            help="Environment of a remote profile. Defaults to the default environment.",
        )
        env_p = sub.add_parser(
            "add-environment",
            help="Add an environment",
            description=(
                "An environment is what a deployment is made to. Adds environment NAME to"
                " .dlt/.workspace, strict about access, with one profile. NAME-write is its"
                " default write profile, which deployments are made with."
                " Creates NAME-write.config.toml and NAME-write.secrets.toml in .dlt. `profile"
                " add` adds the other profiles that jobs need, for example NAME-read with"
                " --access read for interactive jobs. For a declared environment, dlt creates"
                " only the settings files that its profiles miss and fails when none is missing."
                " dlt shows what it will change and asks for confirmation."
            ),
        )
        env_p.add_argument(
            "environment_name",
            metavar="name",
            help="Environment name: letters, digits, `_` and `-`",
        )

    def execute(self, args: argparse.Namespace) -> None:
        # plugin sub-subcommands are dispatched by the composer via `args.execute`;
        # only inline operations are handled here. Default (no operation) shows info.
        op = getattr(args, "operation", None)
        if op == "list":
            self._list(args)
        elif op == "add":
            self._add(args)
        elif op == "add-environment":
            self._add_environment(args)
        else:
            self._info(args)

    def _add(self, args: argparse.Namespace) -> None:
        from dlt._workspace._workspace_context import active
        from dlt._workspace.cli.dlthub._profile_command import add_profile

        add_profile(active(), args.profile_name, args.location, args.data_access, args.env)

    def _add_environment(self, args: argparse.Namespace) -> None:
        from dlt._workspace._workspace_context import active
        from dlt._workspace.cli.dlthub._profile_command import add_environment

        add_environment(active(), args.environment_name)

    def _info(self, args: argparse.Namespace) -> None:
        from dlt._workspace.cli.dlthub._profile_command import print_profile_info
        from dlt._workspace.cli.dlthub.utils import fetch_profile_info

        info = fetch_profile_info()
        if info is None:
            fmt.warning("No active profile (not running inside a workspace).")
            return
        print_profile_info(info, getattr(args, "verbosity", 0))

    def _list(self, args: argparse.Namespace) -> None:
        from dlt._workspace._workspace_context import active
        from dlt._workspace.cli.dlthub._profile_command import list_profiles

        list_profiles(active())


class PipelineCommand(SupportsCliCommand):
    """`dlthub pipeline` — additive shell. Inlines `init` and `update`, cloud verbs are sibling
    plugins."""

    command = "pipeline"
    compose: TCliCommandCompose = "additive"
    profile_options: TProfileOptions = {
        "subcommands": {"init": NO_PROFILE_OPTIONS, "update": NO_PROFILE_OPTIONS}
    }
    help_string = "Interact with pipelines running in dlthub"
    description = """Create, run, inspect and monitor pipelines at dltHub"""
    docs_url: Optional[str] = None

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        from dlt._workspace.cli._repo_source import add_repo_source_arguments

        self.parser = parser
        # additive parent declares the subparsers action so plugin sub-subcommands can find it
        sub = parser.add_subparsers(title="Available subcommands", dest="operation", required=False)

        init_p = sub.add_parser(
            "init",
            help=InitCommand.help_string,
            description=InitCommand.description,
        )
        self._init_cmd = InitCommand()
        self._init_cmd.configure_parser(init_p)

        update_p = sub.add_parser(
            "update",
            help="Update verified source to the newest version",
            description=(
                "Updates the files of a verified source to the newest version. dlt detects your"
                " modifications to these files and tries to merge them with the newest version."
                " If dlt cannot merge them, you can merge them yourself."
            ),
        )
        update_p.add_argument(
            "source", nargs="?", help="Name of the verified source in your workspace"
        )
        update_p.add_argument(
            "--list-updates",
            "-l",
            action="store_true",
            help=(
                "Shows the verified sources in your workspace with their installed and newest"
                " versions. The command does not change files."
            ),
        )
        add_update_conflict_args(update_p)
        add_repo_source_arguments(
            update_p, "verified sources repository", DEFAULT_VERIFIED_SOURCES_REPO
        )

    def execute(self, args: argparse.Namespace) -> None:
        # plugin sub-subcommands are dispatched by the composer via `args.execute`;
        # only inline operations are handled here.
        if args.operation == "init":
            self._init_cmd.execute(args)
        elif args.operation == "update":
            self._update(args)
        else:
            self.parser.print_usage()

    def _update(self, args: argparse.Namespace) -> None:
        from dlt._workspace.cli._init_command import (
            list_source_updates_command_wrapper,
            update_source_command_wrapper,
        )

        if args.list_updates:
            list_source_updates_command_wrapper(args.location, args.branch, args.source)
            return
        if not args.source:
            self.parser.print_usage()
            raise CliCommandException()
        track_command("pipeline.update", False, "source_name", "reinstall", "on_conflict")(
            update_source_command_wrapper
        )(args.source, args.location, args.branch, args.reinstall, args.on_conflict)


class InitWorkspaceCommand(SupportsCliCommand):
    command = "init"
    compose: TCliCommandCompose = "replace"
    profile_options: TProfileOptions = NO_PROFILE_OPTIONS
    help_string = "Initialize a new dlthub workspace"
    description = (
        "Creates local workspace files: config, secrets, gitignore and Python"
        " pyproject/requirements. In an existing Python project, adds the missing .gitignore"
        " entries and the missing or outdated dependencies. Shows these changes and asks for"
        " confirmation first. `-y` accepts the changes without asking. Refuses to run in an"
        " existing workspace."
    )
    docs_url: Optional[str] = None

    def configure_parser(self, parser: argparse.ArgumentParser) -> None:
        self.parser = parser
        parser.add_argument(
            "--name",
            default=None,
            help="Workspace name (defaults to current directory basename).",
        )
        existing = parser.add_mutually_exclusive_group()
        existing.add_argument(
            "--overwrite",
            action="store_true",
            help=(
                "Overwrite existing pyproject.toml/requirements.txt and .gitignore instead of"
                " merging into them. Shows what it overwrites and asks for confirmation first."
                " dlt never overwrites config.toml and secrets.toml."
            ),
        )
        # the name of --overwrite before 1.33
        existing.add_argument(
            "--force", dest="overwrite", action="store_true", help=argparse.SUPPRESS
        )
        existing.add_argument(
            "--skip",
            action="store_true",
            help=(
                "Keep existing files as they are and create only the missing ones, without asking."
            ),
        )
        parser.add_argument(
            "--dependencies",
            choices=["auto", "pyproject", "requirements"],
            default="auto",
            help=(
                "Dependency file to scaffold. `auto` (default) uses pyproject.toml when"
                " uv is on PATH and requirements.txt otherwise. `pyproject` /"
                " `requirements` force the choice."
            ),
        )
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Print the full file plan without writing anything.",
        )
        parser.add_argument(
            "--agent",
            nargs="?",
            const="auto",
            default=None,
            choices=["auto", *AI_AGENT_CHOICES],
            help=(
                "Configure an AI coding agent after dlt creates the workspace. dlt installs its"
                " rules and skills and selects the workspace dependencies that it needs. Without"
                " a name, dlt detects the coding agent. Without this option, dlt configures no"
                " coding agent."
            ),
        )

    def execute(self, args: argparse.Namespace) -> None:
        _execute_init(
            name=args.name,
            overwrite=args.overwrite,
            skip=args.skip,
            dry_run=args.dry_run,
            dependencies=args.dependencies,
            verbosity=getattr(args, "verbosity", 0),
            agent=args.agent,
        )


@track_command("dlthub_init", track_before=False)
def _execute_init(
    *,
    name: Optional[str],
    dry_run: bool,
    overwrite: bool = False,
    skip: bool = False,
    dependencies: str = "auto",
    verbosity: int = 0,
    agent: Optional[str] = None,
) -> None:
    from dlt._workspace.cli.dlthub.utils import fetch_init_plan
    from dlt._workspace.cli.dlthub._init_command import (
        _print_init_changes,
        _print_init_declined,
        _print_init_dry_run,
        _print_init_merge_error,
        _print_init_plan,
        _print_init_welcome,
        _print_init_workspace_exists,
        _print_newer_dependencies,
        init_dlthub_workspace,
    )

    # the agent decides the dependencies, so it is resolved before anything is written
    ai_agent: Optional["_AIAgent"] = None
    if agent is not None:
        from dlt._workspace.cli.dlthub.ai.commands import _resolve_agent

        ai_agent = _resolve_agent(None if agent == "auto" else agent, Path(os.getcwd()))

    plan = fetch_init_plan(
        os.getcwd(),
        name=name,
        overwrite=overwrite,
        skip=skip,
        dependencies=dependencies,  # type: ignore[arg-type]
        agent=ai_agent,
    )
    if plan["workspace_exists"]:
        _print_init_workspace_exists(plan)
        raise CliCommandException()

    plan_shown = dry_run or verbosity > 0
    if plan_shown:
        _print_init_plan(plan, agent_name=ai_agent.name if ai_agent else None)
    if "merge_error" in plan:
        _print_init_merge_error(plan)
        raise CliCommandException()
    if dry_run:
        _print_init_dry_run()
        return

    statuses = {f["status"] for f in plan["files"]}
    if statuses & {"merge", "overwrite"}:
        if not plan_shown:
            _print_init_changes(plan)
        if not fmt.confirm("Proceed?", default=False):
            _print_init_declined(overwrite)
            raise CliCommandException()
    elif not plan_shown:
        _print_newer_dependencies(plan)

    init_dlthub_workspace(plan, overwrite=overwrite)
    agent_configured = False
    if ai_agent is not None:
        from dlt._workspace._workspace_context import switch_context
        from dlt._workspace.cli.dlthub.ai.commands import ai_init_command
        from dlt._workspace.cli.dlthub.ai.utils import _INIT_TOOLKIT, is_toolkit_installed

        # the agent setup writes into the workspace that was just created
        switch_context(plan["run_dir"], required="WorkspaceRunContext")
        # the scaffold's dependencies are not synced yet, so the MCP server cannot start here
        ai_init_command(agent=ai_agent.name, check_mcp_server=False)
        # the harness can be unreachable. Then the user must configure the agent
        agent_configured = is_toolkit_installed(_INIT_TOOLKIT)
    _print_init_welcome(plan, agent_configured=agent_configured)
