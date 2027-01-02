from typing import Any, Dict

from dlt.common.configuration import resolve_configuration

from dlt._workspace.deployment.configuration import StreamlitConfiguration
from dlt._workspace.deployment.launchers._launcher import (
    configure_run,
    exec_process,
    get_config_sections,
    get_run_args_base_path,
    get_run_args_port,
    parse_launcher_args,
    resolve_module_path,
)
from dlt._workspace.deployment.typing import TRuntimeEntryPoint


def run(entry_point: TRuntimeEntryPoint) -> None:
    """Resolve config and exec streamlit run."""
    module_name = entry_point["module"]
    configure_run(entry_point)
    sections = get_config_sections(entry_point)

    port = get_run_args_port(entry_point)
    base_path = get_run_args_base_path(entry_point)
    sc = resolve_configuration(StreamlitConfiguration(), sections=sections)
    script_path = resolve_module_path(module_name)

    args = [
        "streamlit",
        "run",
        script_path,
        "--server.address=0.0.0.0",
        f"--server.port={port}",
        "--server.headless=true",
        f"--server.enableCORS={'true' if sc.enable_cors else 'false'}",
        f"--server.enableXsrfProtection={'true' if sc.enable_xsrf_protection else 'false'}",
        "--server.enableWebsocketCompression=false",
        f"--browser.gatherUsageStats={'true' if sc.gather_usage_stats else 'false'}",
        "--browser.serverAddress=0.0.0.0",
        f"--browser.serverPort={port}",
    ]
    if base_path:
        args.append(f"--server.baseUrlPath={base_path}")

    exec_process(args)


if __name__ == "__main__":
    args = parse_launcher_args()
    run(args.entry_point)
