"""Launcher for plain Python modules via __main__."""

import sys
from typing import Any, Dict, Optional

from dlt._workspace.deployment.launchers._launcher import (
    configure_run,
    exec_process,
    parse_launcher_args,
)
from dlt._workspace.deployment.typing import TRuntimeEntryPoint


def run(entry_point: TRuntimeEntryPoint) -> None:
    """Replace current process with python -m <module_name>."""
    module_name = entry_point["module"]
    # exec'd process inherits the env
    configure_run(entry_point)
    exec_process([sys.executable, "-m", module_name])


if __name__ == "__main__":
    args = parse_launcher_args()
    run(args.entry_point)
