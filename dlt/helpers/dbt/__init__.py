import contextlib
from typing import Dict, List
from packaging.requirements import Requirement
from packaging.version import Version

from dlt.common.runners import Venv
from dlt.common.destination.client import DestinationClientDwhConfiguration, JobClientBase
from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.configuration.specs import CredentialsWithDefault
from dlt.common.typing import TSecretStrValue, ConfigValue
from dlt.version import get_installed_requirement_string

from dlt.helpers.dbt.runner import create_runner, DBTPackageRunner

DEFAULT_DBT_VERSION = ">=1.9.3,<2"

# a map of destination names to dbt package names in case they don't match the pure destination name
DBT_DESTINATION_MAP = {
    "motherduck": "duckdb",
    # dbt-duckdb materializes ducklake tables reliably from 1.11
    "ducklake": "duckdb>=1.11.0",
    "mssql": "sqlserver",
}

SNOWFLAKE_AUTHENTICATOR_PROFILES: Dict[str, str] = {
    "snowflake": "",
    "oauth": "_oauth",
    "programmatic_access_token": "_pat",
}
"""dbt profile suffixes per Snowflake `authenticator`, for credentials without a key pair"""


def _default_profile_name(credentials: DestinationClientDwhConfiguration) -> str:
    profile_name = credentials.destination_type
    creds = credentials.credentials
    has_default = isinstance(creds, CredentialsWithDefault) and creds.has_default_credentials()
    if profile_name == "snowflake":
        # dlt loads the credentials of a `connections.toml` connection into the config fields
        authenticator = (getattr(creds, "authenticator", None) or "snowflake").lower()
        if getattr(creds, "private_key", None):
            profile_name += "_pkey"
        elif authenticator in SNOWFLAKE_AUTHENTICATOR_PROFILES:
            profile_name += SNOWFLAKE_AUTHENTICATOR_PROFILES[authenticator]
        elif not getattr(creds, "password", None):
            raise ConfigurationValueError(
                f"dlt cannot pass Snowflake authenticator `{authenticator}` to dbt, and the"
                " credentials have no password that dbt can use instead. dlt shares only a"
                " password, a key pair, an OAuth token or a programmatic access token with dbt."
            )
    elif has_default:
        # in case of credentials with default add default to the profile name
        profile_name += "_default"
    return profile_name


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
        from importlib.metadata import version as pkg_version

        # force locally installed duckdb
        additional_deps = ["duckdb" + "==" + pkg_version("duckdb")]

    return all_packages + additional_deps + [dlt_requirement]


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
    destination_client: JobClientBase = None,
) -> DBTPackageRunner:
    default_profile_name = _default_profile_name(destination_configuration)
    return create_runner(
        venv,
        destination_configuration,
        working_dir,
        package_location,
        package_repository_branch=package_repository_branch,
        package_repository_ssh_key=package_repository_ssh_key,
        package_profile_name=default_profile_name,
        auto_full_refresh_when_out_of_sync=auto_full_refresh_when_out_of_sync,
        destination_client=destination_client,
    )
