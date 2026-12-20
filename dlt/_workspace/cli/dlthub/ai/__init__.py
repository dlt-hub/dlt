from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt._workspace.cli.dlthub.ai.utils import (
        DEFAULT_AI_WORKBENCH_BRANCH,
        DEFAULT_AI_WORKBENCH_REPO,
    )
    from dlt._workspace.cli.dlthub.ai.commands import (
        ai_status_command,
        ai_init_command,
        ai_mcp_run_command,
        ai_mcp_install_command,
        ai_rules_command,
        ai_secrets_list_command,
        ai_secrets_update_fragment_command,
        ai_secrets_view_redacted_command,
        ai_toolkit_info_command,
        ai_toolkit_install_command,
        ai_toolkit_list_command,
    )

_LAZY_NAMES: TLazyNames = {
    "DEFAULT_AI_WORKBENCH_BRANCH": (
        "dlt._workspace.cli.dlthub.ai.utils",
        "DEFAULT_AI_WORKBENCH_BRANCH",
    ),
    "DEFAULT_AI_WORKBENCH_REPO": (
        "dlt._workspace.cli.dlthub.ai.utils",
        "DEFAULT_AI_WORKBENCH_REPO",
    ),
    "ai_status_command": ("dlt._workspace.cli.dlthub.ai.commands", "ai_status_command"),
    "ai_init_command": ("dlt._workspace.cli.dlthub.ai.commands", "ai_init_command"),
    "ai_mcp_run_command": ("dlt._workspace.cli.dlthub.ai.commands", "ai_mcp_run_command"),
    "ai_mcp_install_command": ("dlt._workspace.cli.dlthub.ai.commands", "ai_mcp_install_command"),
    "ai_rules_command": ("dlt._workspace.cli.dlthub.ai.commands", "ai_rules_command"),
    "ai_secrets_list_command": ("dlt._workspace.cli.dlthub.ai.commands", "ai_secrets_list_command"),
    "ai_secrets_update_fragment_command": (
        "dlt._workspace.cli.dlthub.ai.commands",
        "ai_secrets_update_fragment_command",
    ),
    "ai_secrets_view_redacted_command": (
        "dlt._workspace.cli.dlthub.ai.commands",
        "ai_secrets_view_redacted_command",
    ),
    "ai_toolkit_info_command": ("dlt._workspace.cli.dlthub.ai.commands", "ai_toolkit_info_command"),
    "ai_toolkit_install_command": (
        "dlt._workspace.cli.dlthub.ai.commands",
        "ai_toolkit_install_command",
    ),
    "ai_toolkit_list_command": ("dlt._workspace.cli.dlthub.ai.commands", "ai_toolkit_list_command"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)

__all__ = [
    "DEFAULT_AI_WORKBENCH_BRANCH",
    "DEFAULT_AI_WORKBENCH_REPO",
    "ai_status_command",
    "ai_init_command",
    "ai_mcp_run_command",
    "ai_mcp_install_command",
    "ai_rules_command",
    "ai_secrets_list_command",
    "ai_secrets_update_fragment_command",
    "ai_secrets_view_redacted_command",
    "ai_toolkit_info_command",
    "ai_toolkit_install_command",
    "ai_toolkit_list_command",
]
