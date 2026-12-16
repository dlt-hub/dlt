import os

import pytest
import yaml

from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.storages import FileStorage
from dlt.destinations.impl.clickhouse.configuration import (
    ClickHouseClientConfiguration,
    ClickHouseCredentials,
)
from dlt.helpers.dbt import (
    create_profile_env,
    create_runner,
    load_dlt_profile_output,
    normalize_target_keys,
    read_profiles,
    resolve_profiles_dir,
    verify_dbt_destination,
    write_dlt_profile,
)
from dlt.helpers.dbt.profiles import DLT_AUTH_FILE, DLT_PROFILE_SCHEMA, DLT_PROFILES_DIR

from tests.helpers.dbt_tests.utils import create_postgres_config, write_file
from tests.utils import preserve_environ, test_storage


def test_resolve_profiles_dir(test_storage: FileStorage) -> None:
    package_path = test_storage.make_full_path("package")
    os.makedirs(package_path)
    # without `profiles.yml` in the package dbt reads `~/.dbt`
    assert resolve_profiles_dir(package_path) == os.path.join(os.path.expanduser("~"), ".dbt")
    write_file(os.path.join(package_path, "profiles.yml"), "{}")
    assert resolve_profiles_dir(package_path) == os.path.abspath(package_path)
    # the environment variable and the flag come first
    os.environ["DBT_PROFILES_DIR"] = test_storage.make_full_path("env_dir")
    assert resolve_profiles_dir(package_path) == test_storage.make_full_path("env_dir")
    flag_dir = test_storage.make_full_path("flag_dir")
    assert resolve_profiles_dir(package_path, ["--profiles-dir", flag_dir]) == flag_dir
    # dbt runs in the package, so a relative folder is relative to it
    os.environ["DBT_PROFILES_DIR"] = "env_dir"
    assert resolve_profiles_dir(package_path) == os.path.join(package_path, "env_dir")
    assert resolve_profiles_dir(package_path, ["--profiles-dir", os.path.join("..", "up")]) == (
        test_storage.make_full_path("up")
    )


def test_dlt_profile_output_and_env() -> None:
    output = load_dlt_profile_output("postgres")
    assert output.defaults["type"] == "postgres"
    # not rendered: refers to the environment variables and the variables of the package
    assert output.auth["host"] == "{{ env_var('DLT__CREDENTIALS__HOST') }}"
    # authentication of other methods is removed from a target of the user
    assert output.auth["sslcert"] is None
    full_output = output.create_output()
    assert full_output["host"] == output.auth["host"]
    assert full_output["threads"] == 4
    assert "sslcert" not in full_output
    # the schema is set when dlt writes the profile: by default from the variables of the package
    assert "schema" not in output.defaults
    assert full_output["schema"] == DLT_PROFILE_SCHEMA
    assert output.create_output("marts")["schema"] == "marts"
    # on ClickHouse the schema is the database of the dataset, dbt creates it like dlt does
    clickhouse_output = load_dlt_profile_output("clickhouse").create_output("marts")
    assert clickhouse_output["schema"] == "marts"
    assert clickhouse_output["database_engine"] == "{{ env_var('DLT__DATABASE_ENGINE', '') }}"

    os.environ.pop("DLT__CREDENTIALS__HOST", None)
    env = create_profile_env(create_postgres_config())
    assert env["DLT__CREDENTIALS__HOST"] == "db.example.com"
    assert env["DLT__CREDENTIALS__PORT"] == "5433"
    assert env["DLT__CREDENTIALS__PASSWORD"] == "loader_secret"
    assert env["DLT__DATASET_NAME"] == "raw"
    # the process environment stays intact
    assert "DLT__CREDENTIALS__HOST" not in os.environ

    # with a profile, only the variables that it reads
    profile = {
        "target": "prod",
        "outputs": {
            "prod": {
                "host": "{{ env_var('DLT__CREDENTIALS__HOST') }}",
                "port": '{{ env_var("DLT__CREDENTIALS__PORT") | as_number }}',
                "keepalives": [{"user": "{{ env_var( 'DLT__CREDENTIALS__USERNAME', 'x' ) }}"}],
                "threads": 4,
            }
        },
    }
    assert create_profile_env(create_postgres_config(), profile) == {
        "DLT__CREDENTIALS__HOST": "db.example.com",
        "DLT__CREDENTIALS__PORT": "5433",
        "DLT__CREDENTIALS__USERNAME": env["DLT__CREDENTIALS__USERNAME"],
    }


def test_dbt_runs_on_clickhouse_in_database_mode(test_storage: FileStorage) -> None:
    credentials = ClickHouseCredentials("clickhouse://loader:loader@localhost:9000/dlt_data")
    credentials.resolve()
    config = ClickHouseClientConfiguration(credentials=credentials)._bind_dataset_name("raw")
    # a dataset stored as table name prefixes is not a dbt schema
    with pytest.raises(ConfigurationValueError, match="dataset_mode"):
        verify_dbt_destination(config)
    location = "https://example.com/package.git"
    with pytest.raises(ConfigurationValueError, match="dataset_mode"):
        create_runner(None, config, test_storage.storage_path, location)
    # a profile of the user decides where dbt finds the tables
    create_runner(None, config, test_storage.storage_path, location, package_profiles_dir=".")
    config.dataset_mode = "database"
    verify_dbt_destination(config)
    # the engine of the databases is passed to dbt when set
    assert "DLT__DATABASE_ENGINE" not in create_profile_env(config)
    config.database_engine = "Shared"
    assert create_profile_env(config)["DLT__DATABASE_ENGINE"] == "Shared"
    # other destinations have no mode
    verify_dbt_destination(create_postgres_config())


def test_runner_writes_the_bundled_profile_it_runs(test_storage: FileStorage) -> None:
    config = create_postgres_config()
    location = "https://example.com/package.git"
    # the profile of the destination
    runner = create_runner(None, config, test_storage.make_full_path("default"), location)
    assert runner.config.package_profile_name == "postgres"
    assert list(read_profiles(runner.config.package_profiles_dir)) == ["postgres"]
    # a bundled profile named explicitly
    runner = create_runner(
        None,
        config,
        test_storage.make_full_path("named"),
        location,
        package_profile_name="redshift",
    )
    assert list(read_profiles(runner.config.package_profiles_dir)) == ["redshift"]
    # a profile that dlt does not bundle is found by dbt
    runner = create_runner(
        None, config, test_storage.make_full_path("own"), location, package_profile_name="my_dbt"
    )
    assert runner.config.package_profiles_dir is None
    # in the profiles of the user, dbt picks the profile of `dbt_project.yml`
    runner = create_runner(
        None, config, test_storage.make_full_path("user"), location, package_profiles_dir="user"
    )
    assert runner.config.package_profile_name is None
    assert runner.config.package_profiles_dir == os.path.abspath("user")


def test_read_profiles(test_storage: FileStorage) -> None:
    profiles = read_profiles(DLT_PROFILES_DIR)
    assert profiles["postgres"]["outputs"]["analytics"]["type"] == "postgres"
    # no `profiles.yml`
    profiles_dir = test_storage.make_full_path("profiles")
    os.makedirs(profiles_dir)
    assert read_profiles(profiles_dir) == {}
    profiles_path = os.path.join(profiles_dir, "profiles.yml")
    write_file(profiles_path, "")
    assert read_profiles(profiles_dir) == {}
    write_file(profiles_path, "- not a profile\n")
    with pytest.raises(ConfigurationValueError, match="mapping of dbt profiles"):
        read_profiles(profiles_dir)
    write_file(profiles_path, "duckdb: [\n")
    with pytest.raises(ConfigurationValueError, match="not valid YAML"):
        read_profiles(profiles_dir)


def test_normalize_target_keys() -> None:
    assert normalize_target_keys({"type": "postgres", "dbname": "db", "pass": "secret"}) == {
        "type": "postgres",
        "database": "db",
        "password": "secret",
    }
    assert normalize_target_keys({"type": "bigquery", "project": "p", "dataset": "d"}) == {
        "type": "bigquery",
        "database": "p",
        "schema": "d",
    }
    # dlt's mssql profile names the credentials by their aliases
    mssql_auth = load_dlt_profile_output("mssql").auth
    assert set(normalize_target_keys(mssql_auth, "sqlserver")) >= {"host", "UID", "PWD"}
    # adapters without aliases keep their keys
    duckdb_target = {"type": "duckdb", "path": "x.duckdb", "schema": "raw"}
    assert normalize_target_keys(duckdb_target) == duckdb_target


def test_dlt_profiles_split_auth_from_defaults(test_storage: FileStorage) -> None:
    profiles = read_profiles(DLT_PROFILES_DIR)
    with open(os.path.join(DLT_PROFILES_DIR, DLT_AUTH_FILE), encoding="utf-8") as f:
        auth_profiles = yaml.safe_load(f)
    # every profile has its authentication
    assert set(auth_profiles) == set(profiles)
    for profile_name in profiles:
        output = load_dlt_profile_output(profile_name)
        # the type is a default, the authentication has no defaults
        assert "type" in output.defaults and "schema" not in output.defaults
        assert not set(output.auth) & set(output.defaults)
        assert output.auth, profile_name

    # the runner writes the whole output, as dbt reads it
    profiles_dir = write_dlt_profile(test_storage.make_full_path("written"), "snowflake_pkey")
    written = read_profiles(profiles_dir)["snowflake_pkey"]
    output = written["outputs"][written["target"]]
    assert output == load_dlt_profile_output("snowflake_pkey").create_output()
    assert output["private_key"].startswith("{{ env_var(")
    assert "authenticator" not in output and output["threads"] == 4
