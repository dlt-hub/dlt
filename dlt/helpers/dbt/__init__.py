import contextlib
from importlib.metadata import PackageNotFoundError, version as package_version
from subprocess import CalledProcessError
from typing import Dict, List, Optional
from packaging.requirements import Requirement
from packaging.version import Version

from dlt.common.runners import Venv
from dlt.common.destination.client import DestinationClientDwhConfiguration, JobClientBase
from dlt.common.typing import TSecretStrValue, ConfigValue
from dlt.version import get_installed_requirement_string

from dlt.helpers.dbt.profiles import (
    DBT_CREDENTIAL_ALIASES,
    SNOWFLAKE_AUTHENTICATOR_PROFILES,
    DltProfileOutput,
    create_profile_env,
    get_dlt_profile_name,
    load_dlt_profile_output,
    normalize_target_keys,
    read_profiles,
    verify_dbt_destination,
    write_dlt_profile,
)
from dlt.helpers.dbt.project import resolve_profiles_dir
from dlt.helpers.dbt.run_results import DBTRetryInfo, is_transient_dbt_failure, read_retry_info
from dlt.helpers.dbt.runner import create_runner, fetch_package, DBTPackageRunner, FetchedPackage

DEFAULT_DBT_VERSION = ">=1.9.3,<2"

# a map of destination names to dbt adapter requirements (without the `dbt-` prefix) in case they
# don't match the pure destination name
DBT_DESTINATION_MAP = {
    # `dbt-athena` 0.0.5 is an unrelated 2021 package
    "athena": "athena>=1.9.0",
    "motherduck": "duckdb",
    # dbt-duckdb supports ducklake table materializations from 1.11
    "ducklake": "duckdb>=1.11.0",
    "mssql": "sqlserver",
}


def _create_dbt_deps(
    destination_types: List[str], dbt_version: str = DEFAULT_DBT_VERSION
) -> List[str]:
    if dbt_version:
        # if parses as version use "==" operator
        with contextlib.suppress(ValueError):
            Version(dbt_version)
            dbt_version = "==" + dbt_version
    else:
        dbt_version = ""

    # add version only to the core package. the other packages versions must be resolved by pip
    all_packages = ["core" + dbt_version] + destination_types
    for idx, package in enumerate(all_packages):
        package = "dbt-" + DBT_DESTINATION_MAP.get(package, package)
        # verify package
        Requirement(package)
        all_packages[idx] = package

    dlt_requirement = get_installed_requirement_string(allow_earlier=True)
    # get additional requirements
    additional_deps: List[str] = []
    if any(dest in destination_types for dest in ("duckdb", "motherduck", "ducklake")):
        # force locally installed duckdb
        additional_deps = ["duckdb" + "==" + package_version("duckdb")]

    return all_packages + additional_deps + [dlt_requirement]


def _get_package_version(package: str, venv: Optional[Venv]) -> Optional[str]:
    if venv is None or venv.current:
        try:
            return package_version(package)
        except PackageNotFoundError:
            return None
    script = f"from importlib.metadata import version; print(version({package!r}))"
    try:
        return venv.run_command(venv.context.env_exe, "-c", script).strip()
    except CalledProcessError:
        return None


def get_installed_dbt_version(venv: Optional[Venv] = None) -> Optional[str]:
    """Returns the version of dbt Core in `venv`, without importing dbt.

    Args:
        venv (Optional[Venv]): The environment of dbt. Defaults to the current environment.

    Returns:
        Optional[str]: The version of `dbt-core`, None when it is not installed.
    """
    return _get_package_version("dbt-core", venv)


def is_dbt_adapter_installed(destination_type: str, venv: Optional[Venv] = None) -> bool:
    """Tells if the dbt adapter of `destination_type` is installed in `venv`, ie. `dbt-sqlserver`
    of `mssql`, without importing dbt.

    Args:
        destination_type (str): Type of the dlt destination.
        venv (Optional[Venv]): The environment of dbt. Defaults to the current environment.

    Returns:
        bool: True when the adapter package is installed.
    """
    adapter = Requirement("dbt-" + DBT_DESTINATION_MAP.get(destination_type, destination_type))
    return _get_package_version(adapter.name, venv) is not None


def restore_venv(
    venv_dir: str, destination_types: List[str], dbt_version: str = DEFAULT_DBT_VERSION
) -> Venv:
    venv = Venv.restore(venv_dir)
    venv.add_dependencies(_create_dbt_deps(destination_types, dbt_version))
    return venv


def create_venv(
    venv_dir: str, destination_types: List[str], dbt_version: str = DEFAULT_DBT_VERSION
) -> Venv:
    return Venv.create(venv_dir, _create_dbt_deps(destination_types, dbt_version))


def package_runner(
    venv: Venv,
    destination_configuration: DestinationClientDwhConfiguration,
    working_dir: str,
    package_location: str,
    package_repository_branch: str = ConfigValue,
    package_repository_ssh_key: TSecretStrValue = "",
    auto_full_refresh_when_out_of_sync: bool = ConfigValue,
    destination_client: Optional[JobClientBase] = None,
) -> DBTPackageRunner:
    # the runner picks the profile of the destination in dlt's bundled profiles
    return create_runner(
        venv,
        destination_configuration,
        working_dir,
        package_location,
        package_repository_branch=package_repository_branch,
        package_repository_ssh_key=package_repository_ssh_key,
        auto_full_refresh_when_out_of_sync=auto_full_refresh_when_out_of_sync,
        destination_client=destination_client,
    )
