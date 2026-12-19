"""dlt's bundled dbt profiles: the profile of a destination, its output with its authentication
and the environment variables that pass dlt credentials to it. `profiles.yml` of a dbt user, as
dlt reads it without dbt."""

import os
import re
from typing import Any, Dict, Mapping, NamedTuple, Optional, Set

import yaml

from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.configuration.specs import CredentialsWithDefault
from dlt.common.configuration.utils import add_config_to_env
from dlt.common.destination.client import DestinationClientDwhConfiguration
from dlt.common.storages import FileStorage

from dlt.helpers.dbt.project import PROFILES_FILE

DLT_PROFILES_DIR = os.path.dirname(__file__)
"""Folder with dlt's bundled `profiles.yml` and `auth.yml`"""
DLT_AUTH_FILE = "auth.yml"
"""the authentication of the outputs of dlt's bundled profiles, by profile"""
DLT_PROFILE_TARGET = "analytics"
"""the target of dlt's bundled profiles"""
DLT_PROFILE_SCHEMA = "{{ var('destination_dataset_name', var('source_dataset_name')) }}"
"""the schema of a profile that the runner writes: from the variables that it passes to dbt"""
DLT_PROFILE_ENV_SECTIONS = ("dlt",)
"""Sections of the `DLT__...` environment variables that the bundled profiles read"""
ENV_VAR_PATTERN = re.compile(r"""env_var\(\s*['"]([^'"]+)['"]""")
"""finds the names of the environment variables that jinja `env_var` reads"""

SNOWFLAKE_AUTHENTICATOR_PROFILES: Dict[str, str] = {
    "snowflake": "",
    "oauth": "_oauth",
    "programmatic_access_token": "_pat",
}
"""dbt profile suffixes per Snowflake `authenticator`, for credentials without a key pair"""

_SQLSERVER_ALIASES = {
    "user": "UID",
    "username": "UID",
    "pass": "PWD",
    "password": "PWD",
    "server": "host",
    "trusted_connection": "windows_login",
    "auth": "authentication",
    "app_id": "client_id",
    "app_secret": "client_secret",
    "TrustServerCertificate": "trust_cert",
    "schema_auth": "schema_authorization",
    "SQL_ATTR_TRACE": "trace_flag",
}
_FABRIC_ALIASES = {
    **_SQLSERVER_ALIASES,
    "workspace": "workspace_name",
    "purview": "purview_endpoint",
}
DBT_CREDENTIAL_ALIASES: Dict[str, Dict[str, str]] = {
    "postgres": {"dbname": "database", "pass": "password"},
    "redshift": {"dbname": "database", "pass": "password"},
    "bigquery": {
        "project": "database",
        "dataset": "schema",
        "target_project": "target_database",
        "target_dataset": "target_schema",
        "retries": "job_retries",
        "timeout_seconds": "job_execution_timeout_seconds",
        "dataproc_region": "compute_region",
    },
    "databricks": {"catalog": "database", "target_catalog": "target_database"},
    "athena": {"catalog": "database"},
    "sqlserver": _SQLSERVER_ALIASES,
    "fabric": _FABRIC_ALIASES,
    "synapse": _FABRIC_ALIASES,
}
"""Aliases of the credential keys of a target by adapter type, ie. `dbname` of `database`, as the
credentials of each dbt adapter declare them in `_ALIASES`. The adapters of duckdb, snowflake and
clickhouse have none"""


class DltProfileOutput(NamedTuple):
    """The output of one of dlt's bundled profiles, not rendered: its values refer to
    `env_var('DLT__...')`"""

    auth: Dict[str, Any]
    """the identity, the secrets and the location of the destination. They replace the
    authentication of a target of the user, and None removes its key"""
    defaults: Dict[str, Any]
    """`type` and the settings that fill in the keys a target of the user does not set"""

    def create_output(self, schema: str = DLT_PROFILE_SCHEMA) -> Dict[str, Any]:
        """The whole output, as dbt reads it from a profile that dlt writes. It writes to
        `schema`."""
        auth = {k: v for k, v in self.auth.items() if v is not None}
        return {**self.defaults, "schema": schema, **auth}


def verify_dbt_destination(config: DestinationClientDwhConfiguration) -> None:
    """Checks that dbt can run on the destination of `config`. dbt-clickhouse builds a dbt schema
    as a ClickHouse database, so dlt must store a ClickHouse dataset with a name as a database.

    Args:
        config (DestinationClientDwhConfiguration): Configuration of the destination.

    Raises:
        ConfigurationValueError: ClickHouse that stores a dataset as table name prefixes.
    """
    # in `prefix` mode only a dataset without a name keeps the table names that dbt reads
    if (
        config.destination_type == "clickhouse"
        and getattr(config, "dataset_mode", None) != "database"
        and config.dataset_name
    ):
        section = config.destination_name or config.destination_type
        raise ConfigurationValueError(
            "dbt runs on ClickHouse only when dlt stores each dataset as a ClickHouse database,"
            " as dbt does with a dbt schema, or when the dataset has no name and its tables"
            " no prefix. Set `dataset_mode` of the ClickHouse destination to `database`, ie."
            f' `dataset_mode="database"` in `[destination.{section}]` of `config.toml`.'
        )


def get_dbt_source_dataset_name(config: DestinationClientDwhConfiguration) -> Optional[str]:
    """Returns the dataset where dbt finds the tables that dlt loaded with `config`."""
    if config.destination_type == "clickhouse" and not config.dataset_name:
        # the tables of a dataset without a name are in the database of the credentials
        database: Optional[str] = getattr(config.credentials, "database", None)
        return database
    return config.dataset_name


def get_dlt_profile_name(credentials: DestinationClientDwhConfiguration) -> str:
    """Returns the name of the profile in dlt's bundled `profiles.yml` that dbt runs with
    `credentials`.

    Args:
        credentials (DestinationClientDwhConfiguration): Configuration of the destination.

    Returns:
        str: The profile name, ie. `postgres` or `snowflake_pkey`.

    Raises:
        ConfigurationValueError: Snowflake credentials that dlt cannot share with dbt.
    """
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


def has_dlt_profile(profile_name: str) -> bool:
    """Tells if dlt bundles a profile named `profile_name`, ie. `postgres` or `bigquery_default`."""
    with open(os.path.join(DLT_PROFILES_DIR, DLT_AUTH_FILE), encoding="utf-8") as f:
        return profile_name in yaml.safe_load(f)


def load_dlt_profile_output(profile_name: str) -> DltProfileOutput:
    """Returns the output of `profile_name` of dlt's bundled profiles: its authentication from
    `auth.yml` and its defaults from `profiles.yml`.

    Args:
        profile_name (str): Name of the profile, see `get_dlt_profile_name`.

    Returns:
        DltProfileOutput: The authentication and the defaults of the output.
    """
    with open(os.path.join(DLT_PROFILES_DIR, PROFILES_FILE), encoding="utf-8") as f:
        profile = yaml.safe_load(f)[profile_name]
    with open(os.path.join(DLT_PROFILES_DIR, DLT_AUTH_FILE), encoding="utf-8") as f:
        auth = yaml.safe_load(f)[profile_name]
    return DltProfileOutput(dict(auth), dict(profile["outputs"][profile["target"]]))


def write_dlt_profile(profiles_dir: str, profile_name: str) -> str:
    """Writes `profile_name` of dlt's bundled profiles with its authentication to `profiles.yml`
    in `profiles_dir`, for dbt to read.

    Args:
        profiles_dir (str): Folder of `profiles.yml`, created when missing.
        profile_name (str): Name of the profile, see `get_dlt_profile_name`.

    Returns:
        str: `profiles_dir`.
    """
    output = load_dlt_profile_output(profile_name).create_output()
    os.makedirs(profiles_dir, exist_ok=True)
    profile = {"target": DLT_PROFILE_TARGET, "outputs": {DLT_PROFILE_TARGET: output}}
    # dbt of another runner may read the file while it is written
    FileStorage.save_atomic(
        profiles_dir, PROFILES_FILE, yaml.safe_dump({profile_name: profile}, sort_keys=False)
    )
    return profiles_dir


def create_profile_env(
    credentials: DestinationClientDwhConfiguration, profile: Optional[Mapping[str, Any]] = None
) -> Dict[str, str]:
    """Returns the environment variables that pass `credentials` to a dbt profile that reads them
    with `env_var`, ie. the outputs of dlt's bundled profiles. `os.environ` stays intact.

    Args:
        credentials (DestinationClientDwhConfiguration): Configuration of the destination.
        profile (Optional[Mapping[str, Any]]): The profile as `read_profiles` returns it. When
            given, only the variables that it reads are returned.

    Returns:
        Dict[str, str]: Environment variables by name, ie. `DLT__CREDENTIALS__HOST`.
    """
    environ: Dict[str, str] = {}
    add_config_to_env(credentials, DLT_PROFILE_ENV_SECTIONS, environ=environ)
    if profile is not None:
        names = _find_env_var_names(profile)
        environ = {name: value for name, value in environ.items() if name in names}
    return environ


def _find_env_var_names(value: Any) -> Set[str]:
    """Returns the names of the environment variables that `env_var` reads in `value`, a profile
    or a part of it, not rendered."""
    if isinstance(value, str):
        return set(ENV_VAR_PATTERN.findall(value))
    if isinstance(value, Mapping):
        value = list(value.values())
    names: Set[str] = set()
    if isinstance(value, list):
        for item in value:
            names |= _find_env_var_names(item)
    return names


def read_profiles(profiles_dir: str) -> Dict[str, Any]:
    """Reads the dbt profiles in `profiles.yml` of `profiles_dir`, not rendered.

    Args:
        profiles_dir (str): Folder with `profiles.yml`.

    Returns:
        Dict[str, Any]: The profiles by name, empty when there is no `profiles.yml`.

    Raises:
        ConfigurationValueError: `profiles.yml` is not YAML with a mapping of profiles.
    """
    path = os.path.join(profiles_dir, PROFILES_FILE)
    if not os.path.isfile(path):
        return {}
    try:
        with open(path, encoding="utf-8") as f:
            profiles = yaml.safe_load(f)
    except yaml.YAMLError as exc:
        raise ConfigurationValueError(f"dbt profiles in `{path}` are not valid YAML: {exc}")
    if profiles is None:
        return {}
    if not isinstance(profiles, dict):
        raise ConfigurationValueError(f"`{path}` does not hold a mapping of dbt profiles")
    return profiles


def normalize_target_keys(
    target: Mapping[str, Any], adapter_type: Optional[str] = None
) -> Dict[str, Any]:
    """Returns `target` of a dbt profile with the canonical credential keys of its adapter, ie.
    `database` instead of `dbname` of postgres. See `DBT_CREDENTIAL_ALIASES`. `adapter_type`
    defaults to `type` of `target`."""
    aliases = DBT_CREDENTIAL_ALIASES.get(str(adapter_type or target.get("type")), {})
    return {aliases.get(key, key): value for key, value in target.items()}
