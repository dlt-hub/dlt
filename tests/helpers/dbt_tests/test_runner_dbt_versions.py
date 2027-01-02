import os
import shutil
import tempfile
from datetime import datetime, timezone
from typing import Any, Iterator, List, Dict
from functools import partial
from typing import Tuple
from unittest.mock import patch

import pytest

import dlt
from dlt.common import json
from dlt.common.configuration import resolve_configuration
from dlt.common.configuration.container import Container
from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.configuration.specs import GcpServiceAccountCredentials, CredentialsWithDefault
from dlt.common.configuration.utils import add_config_to_env
from dlt.common.storages.file_storage import FileStorage
from dlt.common.storages.load_package import create_load_id
from dlt.common.runners import Venv
from dlt.common.runners.synth_pickle import decode_obj, encode_obj
from dlt.common.typing import AnyFun
from dlt.common.utils import uniq_id
from dlt.extract.incremental.context import TimeIntervalContext

from dlt.destinations.impl.postgres.configuration import PostgresCredentials
from dlt.destinations.impl.postgres.postgres import PostgresClient
from dlt.destinations.impl.bigquery.configuration import BigQueryClientConfiguration
from dlt.destinations.impl.clickhouse.configuration import (
    ClickHouseClientConfiguration,
    ClickHouseCredentials,
)
from dlt.helpers.dbt.configuration import DUCKLAKE_ATTACH_STATEMENTS_ENV, DBTRunnerConfiguration
from dlt.common.exceptions import TransientException
from dlt.helpers.dbt.exceptions import PrerequisitesException, DBTProcessingError, DBTTransientError
from dlt.helpers.dbt import (
    package_runner,
    create_runner,
    create_venv,
    _create_dbt_deps,
    get_dlt_profile_name,
    create_profile_env,
    verify_dbt_destination,
    DBTPackageRunner,
    DEFAULT_DBT_VERSION,
    read_retry_info,
)

from tests.helpers.dbt_tests.utils import (
    JAFFLE_SHOP_REPO,
    TEST_CASES_PATH,
    assert_jaffle_completed,
    clone_jaffle_repo,
    create_postgres_config,
    find_run_result,
)

from tests.utils import get_test_storage_root, test_storage, preserve_environ
from tests.load.utils import yield_client_with_storage, cm_yield_client_with_storage
from tests.load.snowflake.conftest import snowflake_home


@pytest.fixture(scope="function")
def client() -> Iterator[PostgresClient]:
    yield from yield_client_with_storage("postgres")  # type: ignore[misc]


PACKAGE_PARAMS = [
    ("postgres", "1.9.3"),
    ("postgres", "1.10.19"),
    ("postgres", "1.11.6"),
    ("postgres", None),
    ("snowflake", "1.9.3"),
    ("snowflake", "1.10.19"),
    ("snowflake", "1.11.6"),
    ("snowflake", None),
]
PACKAGE_IDS = [
    f"{destination}-venv-{version}" if version else f"{destination}-local"
    for destination, version in PACKAGE_PARAMS
]

SNOWFLAKE_PKEY_DER_B64 = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQ=="
"""Stands in for a base64 DER key: the profile only passes it through, never parses it."""


@pytest.fixture(scope="module", params=PACKAGE_PARAMS, ids=PACKAGE_IDS)
def dbt_package_f(request: Any) -> Iterator[Tuple[str, AnyFun]]:
    destination_name, version = request.param
    if version is None:
        yield destination_name, partial(package_runner, Venv.restore_current())
    else:
        with create_venv(tempfile.mkdtemp(), [destination_name], version) as venv:
            yield destination_name, partial(package_runner, venv)


def test_infer_venv_deps() -> None:
    requirements = _create_dbt_deps(["postgres", "mssql"])
    assert requirements[:3] == [f"dbt-core{DEFAULT_DBT_VERSION}", "dbt-postgres", "dbt-sqlserver"]
    # should lead to here
    assert os.path.isdir(requirements[-1])
    # provide exact version
    requirements = _create_dbt_deps(["postgres"], dbt_version="3.3.3")
    assert requirements[:-1] == ["dbt-core==3.3.3", "dbt-postgres"]
    # provide version ranges
    requirements = _create_dbt_deps(["duckdb"], dbt_version=">3")
    # special duckdb dependency
    assert requirements[:-1] == ["dbt-core>3", "dbt-duckdb", "duckdb==1.5.3"]
    # we do not validate version ranges, pip will do it and fail when creating venv
    requirements = _create_dbt_deps(["motherduck"], dbt_version="y")
    assert requirements[:-1] == ["dbt-corey", "dbt-duckdb", "duckdb==1.5.3"]
    # ducklake requires minimal dbt-duckdb version
    requirements = _create_dbt_deps(["ducklake"])
    assert requirements[1:-1] == ["dbt-duckdb>=1.11.0", "duckdb==1.5.3"]
    # athena uses the dbt labs package, not the community one
    requirements = _create_dbt_deps(["athena"])
    assert requirements[1:-1] == ["dbt-athena>=1.9.0"]


def test_get_dlt_profile_name() -> None:
    bigquery_config = BigQueryClientConfiguration(credentials=GcpServiceAccountCredentials())
    assert isinstance(bigquery_config.credentials, CredentialsWithDefault)
    # default credentials are not present
    assert get_dlt_profile_name(bigquery_config) == "bigquery"
    # force them to be present
    bigquery_config.credentials._set_default_credentials({})
    assert get_dlt_profile_name(bigquery_config) == "bigquery_default"


SNOWFLAKE_PKEY_PEM_PATH = "./tests/common/cases/secrets/encrypted-private-key"


@pytest.mark.parametrize(
    "connection,profile_name,expected_env",
    [
        pytest.param(
            '[dev]\naccount = "acc1"\nuser = "user1"\npassword = "pass1"\ndatabase = "db1"\n',
            "snowflake",
            {"HOST": "acc1", "USERNAME": "user1", "PASSWORD": "pass1", "DATABASE": "db1"},
            id="password",
        ),
        pytest.param(
            '[dev]\naccount = "acc1"\nuser = "user1"\ndatabase = "db1"\nauthenticator ='
            ' "SNOWFLAKE_JWT"\nprivate_key_file ='
            f' "{SNOWFLAKE_PKEY_PEM_PATH}"\nprivate_key_file_pwd = "12345"\n',
            "snowflake_pkey",
            {"PRIVATE_KEY_PASSPHRASE": "12345"},
            id="key_pair",
        ),
        pytest.param(
            '[dev]\naccount = "acc1"\ndatabase = "db1"\nauthenticator = "oauth"\ntoken = "TOK"\n',
            "snowflake_oauth",
            {"HOST": "acc1", "TOKEN": "TOK", "DATABASE": "db1"},
            id="oauth_token",
        ),
        pytest.param(
            '[dev]\naccount = "acc1"\ndatabase = "db1"\nauthenticator = "OAUTH"\ntoken = "TOK"\n',
            "snowflake_oauth",
            {"TOKEN": "TOK"},
            id="oauth_upper_case",
        ),
        pytest.param(
            '[dev]\naccount = "acc1"\nuser = "user1"\ndatabase = "db1"\nauthenticator ='
            ' "PROGRAMMATIC_ACCESS_TOKEN"\ntoken = "PAT1"\n',
            "snowflake_pat",
            {"USERNAME": "user1", "TOKEN": "PAT1"},
            id="programmatic_access_token",
        ),
        pytest.param(
            '[dev]\naccount = "acc1"\nuser = "user1"\npassword = "pass1"\ndatabase = "db1"\n'
            'authenticator = "username_password_mfa"\n',
            "snowflake",
            {"USERNAME": "user1", "PASSWORD": "pass1"},
            id="password_with_unmapped_authenticator",
        ),
    ],
)
def test_snowflake_dbt_profile_from_connection(
    preserve_environ: Any,
    snowflake_home: Any,
    connection: str,
    profile_name: str,
    expected_env: Dict[str, str],
) -> None:
    """A connection from `connections.toml` selects the matching dbt profile."""
    pytest.importorskip("snowflake.connector")
    from dlt.destinations.impl.snowflake.configuration import (
        SnowflakeClientConfiguration,
        SnowflakeCredentials,
    )

    snowflake_home(connection)
    credentials = resolve_configuration(
        SnowflakeCredentials(), explicit_value={"connection_name": "dev"}
    )
    config = SnowflakeClientConfiguration(credentials=credentials)._bind_dataset_name("ds")
    assert get_dlt_profile_name(config) == profile_name
    add_config_to_env(credentials, ("dlt",))
    for key, value in expected_env.items():
        assert os.environ[f"DLT__CREDENTIALS__{key}"] == value
    output = _render_profile(profile_name)
    assert output["account"] == "acc1"
    if profile_name == "snowflake_pkey":
        assert output["private_key"] == open(SNOWFLAKE_PKEY_PEM_PATH, encoding="ascii").read()
    if profile_name == "snowflake_oauth":
        assert output["authenticator"] == "oauth"
        assert output["token"] == "TOK"
    if profile_name == "snowflake_pat":
        # Snowflake takes the token as the password
        assert output["password"] == "PAT1"


def test_snowflake_dbt_profile_refuses_authenticator(snowflake_home: Any) -> None:
    pytest.importorskip("snowflake.connector")
    from dlt.destinations.impl.snowflake.configuration import (
        SnowflakeClientConfiguration,
        SnowflakeCredentials,
    )

    snowflake_home(
        '[dev]\naccount = "acc1"\ndatabase = "db1"\nauthenticator = "WORKLOAD_IDENTITY"\n'
        'workload_identity_provider = "AWS"\n'
    )
    credentials = resolve_configuration(
        SnowflakeCredentials(), explicit_value={"connection_name": "dev"}
    )
    config = SnowflakeClientConfiguration(credentials=credentials)._bind_dataset_name("ds")
    with pytest.raises(ConfigurationValueError, match="workload_identity"):
        get_dlt_profile_name(config)


@pytest.mark.parametrize("credentials_from", ["mounted_connection", "session_token"])
def test_snowflake_dbt_profile_in_snowpark_container(
    preserve_environ: Any, snowflake_home: Any, credentials_from: str
) -> None:
    """In a Snowpark container, dbt gets the session token and the host of the container.
    They come from the mounted connection or from `authenticator = "oauth"` alone."""
    pytest.importorskip("snowflake.connector")
    from dlt.destinations.impl.snowflake import utils as snowflake_utils
    from dlt.destinations.impl.snowflake.configuration import (
        SnowflakeClientConfiguration,
        SnowflakeCredentials,
    )

    home = snowflake_home("")
    token_path = home / "token"
    token_path.write_text("SNOW_TOK", encoding="utf-8")
    container_env = {"SNOWFLAKE_ACCOUNT": "acc1", "SNOWFLAKE_HOST": "acc1.spcs.internal"}
    with patch.object(snowflake_utils, "SNOWFLAKE_SESSION_TOKEN_PATH", str(token_path)):
        with patch.dict(os.environ, container_env):
            if credentials_from == "mounted_connection":
                snowflake_home(
                    '[default]\naccount = "acc1"\nhost = "acc1.spcs.internal"\nauthenticator ='
                    f' "oauth"\ntoken_file_path = "{token_path.as_posix()}"\n'
                )
                credentials = resolve_configuration(
                    SnowflakeCredentials(), explicit_value={"database": "db1"}
                )
            else:
                credentials = resolve_configuration(
                    SnowflakeCredentials(), explicit_value="snowflake:///db1?authenticator=oauth"
                )
    config = SnowflakeClientConfiguration(credentials=credentials)._bind_dataset_name("ds")
    assert get_dlt_profile_name(config) == "snowflake_oauth"
    add_config_to_env(credentials, ("dlt",))
    assert os.environ["DLT__CREDENTIALS__TOKEN"] == "SNOW_TOK"
    output = _render_profile("snowflake_oauth")
    assert (output["account"], output["host"], output["token"]) == (
        "acc1",
        "acc1.spcs.internal",
        "SNOW_TOK",
    )


def _render_profile(profile_name: str) -> Dict[str, Any]:
    """One of the shipped profiles with its authentication, as dbt renders it against the
    environment."""
    from jinja2 import Environment

    from dlt.helpers.dbt import load_dlt_profile_output

    def env_var(name: str, *default: Any) -> Any:
        # dbt refuses an `env_var` without a default when the variable is unset
        if default:
            return os.environ.get(name, default[0])
        return os.environ[name]

    # the jinja lives inside quoted scalars, so the files parse as YAML before rendering
    outputs = load_dlt_profile_output(profile_name).create_output()
    env = Environment()
    # dbt's type filters, the rendered values stay strings
    env.filters.update(as_number=str, as_bool=str)
    return {
        key: (
            env.from_string(value).render(
                env_var=env_var, var=lambda name, *default: default[0] if default else name
            )
            if isinstance(value, str)
            else value
        )
        for key, value in outputs.items()
    }


@pytest.mark.parametrize("with_password", [True, False], ids=["with-password", "key-only"])
def test_snowflake_pkey_profile_renders(preserve_environ: Any, with_password: bool) -> None:
    """The `snowflake_pkey` profile renders the private key, and a password only when one is set."""
    from dlt.destinations.impl.snowflake.configuration import (
        SnowflakeClientConfiguration,
        SnowflakeCredentials,
    )

    credentials = SnowflakeCredentials()
    credentials.host = "acct"
    credentials.database = "db"
    credentials.username = "loader"
    credentials.private_key = SNOWFLAKE_PKEY_DER_B64
    if with_password:
        credentials.password = "pwd"
    credentials.resolve()
    config = SnowflakeClientConfiguration(credentials=credentials)._bind_dataset_name("ds")
    assert get_dlt_profile_name(config) == "snowflake_pkey"

    os.environ["DLT__CREDENTIALS__PASSWORD"] = "stale"
    add_config_to_env(credentials, ("dlt",))
    assert ("DLT__CREDENTIALS__PASSWORD" in os.environ) is with_password

    output = _render_profile("snowflake_pkey")
    assert output["private_key"] == SNOWFLAKE_PKEY_DER_B64
    assert output["password"] == ("pwd" if with_password else "")


def test_ducklake_profile_attaches_pipeline_lake(preserve_environ: Any) -> None:
    """The plugin of the `ducklake` profile attaches the lake that the pipeline loaded to."""
    pytest.importorskip("dbt.adapters.duckdb")
    import duckdb

    from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials
    from dlt.helpers.dbt.ducklake_plugin import Plugin

    lake_name = "dbt_lake_" + uniq_id(4)
    lake_path = f"{get_test_storage_root()}/{lake_name}"
    credentials = DuckLakeCredentials(
        lake_name, catalog=f"sqlite:///{lake_path}.sqlite", storage=f"{lake_path}.files"
    )
    pipeline = dlt.pipeline(
        "dbt_ducklake_" + uniq_id(),
        destination=dlt.destinations.ducklake(credentials=credentials),
        dataset_name="raw",
    )
    pipeline.run([{"id": 1}], table_name="items", loader_file_format="insert_values")
    plugin = Plugin(name="ducklake_plugin", plugin_config={})
    conn = duckdb.connect()
    runner = dlt.dbt.package(pipeline, "dbt_package")

    # without the destination client the runner passes no statements and the plugin refuses
    no_client_runner = package_runner(
        Venv.restore_current(), runner.credentials, None, "dbt_package"
    )
    assert no_client_runner._get_ducklake_attach_statements() is None
    with pytest.raises(ConfigurationValueError):
        plugin.configure_connection(conn)

    add_config_to_env(runner.credentials, ("dlt",))
    assert _render_profile("ducklake")["database"] == lake_name
    os.environ[DUCKLAKE_ATTACH_STATEMENTS_ENV] = json.dumps(
        runner._get_ducklake_attach_statements()
    )
    plugin.configure_connection(conn)
    # dbt-duckdb skips the attach entry of the profile because the plugin took the alias
    conn.execute(f"ATTACH IF NOT EXISTS 'ducklake:{lake_name}' AS {lake_name}")
    assert conn.execute(f"SELECT id FROM {lake_name}.raw.items").fetchall() == [(1,)]
    conn.close()


def test_dbt_configuration() -> None:
    # check names normalized
    C: DBTRunnerConfiguration = resolve_configuration(
        DBTRunnerConfiguration(),
        explicit_value={
            "package_repository_ssh_key": "---NO NEWLINE---",
            "package_location": "/var/local",
        },
    )
    assert C.package_repository_ssh_key == "---NO NEWLINE---\n"
    assert C.package_additional_vars is None
    # the runner writes the profile of the destination, see `test_runner_setup`
    assert C.package_profiles_dir is None

    C = resolve_configuration(
        DBTRunnerConfiguration(),
        explicit_value={
            "package_repository_ssh_key": "---WITH NEWLINE---\n",
            "package_location": "/var/local",
            "package_additional_vars": {"a": 1},
        },
    )
    assert C.package_repository_ssh_key == "---WITH NEWLINE---\n"
    assert C.package_additional_vars == {"a": 1}


def test_clickhouse_dbt_profile_follows_dataset_mode(
    test_storage: FileStorage, preserve_environ: Any
) -> None:
    credentials = ClickHouseCredentials("clickhouse://loader:loader@localhost:9000/dlt_data")
    credentials.resolve()
    config = ClickHouseClientConfiguration(credentials=credentials)._bind_dataset_name("raw")
    location = "https://example.com/package.git"
    # a dataset stored as table name prefixes is not a dbt schema
    with pytest.raises(ConfigurationValueError, match=r"\[destination\.clickhouse\]"):
        verify_dbt_destination(config)
    with pytest.raises(ConfigurationValueError, match="dataset_mode"):
        create_runner(None, config, test_storage.storage_path, location)
    # a named destination is configured in its own section
    config.destination_name = "warehouse"
    with pytest.raises(ConfigurationValueError, match=r"\[destination\.warehouse\]"):
        verify_dbt_destination(config)
    # a profile of the user decides where dbt finds the tables
    create_runner(None, config, test_storage.storage_path, location, package_profiles_dir=".")
    config.dataset_mode = "database"
    verify_dbt_destination(config)
    create_runner(None, config, test_storage.storage_path, location)

    # the models go to the database of the dataset, created with the engine that dlt uses
    os.environ.update(create_profile_env(config))
    output = _render_profile("clickhouse")
    assert output["schema"] == "source_dataset_name"
    assert output["database_engine"] == ""
    config.database_engine = "Shared"
    os.environ.update(create_profile_env(config))
    assert _render_profile("clickhouse")["database_engine"] == "Shared"
    # other destinations have no mode
    verify_dbt_destination(create_postgres_config())


def test_dbt_runs_on_clickhouse_without_dataset_name(
    test_storage: FileStorage, preserve_environ: Any
) -> None:
    """In `prefix` mode, a dataset without a name keeps its tables without a prefix in the
    database of the credentials. dbt reads the sources and writes the models there"""
    credentials = ClickHouseCredentials("clickhouse://loader:loader@localhost:9000/dlt_data")
    credentials.resolve()
    config = ClickHouseClientConfiguration(credentials=credentials)._bind_dataset_name(None)
    runner = create_runner(
        None, config, test_storage.storage_path, "https://example.com/package.git"
    )
    assert runner._get_package_vars()["source_dataset_name"] == "dlt_data"


def test_dbt_run_exception_pickle() -> None:
    obj = decode_obj(
        encode_obj(
            DBTProcessingError("test", "A", "B"),  # type: ignore[arg-type]
            ignore_pickle_errors=False,
        ),
        ignore_pickle_errors=False,
    )
    assert obj.command == "test"
    assert obj.run_results == "A"
    assert obj.dbt_results == "B"
    assert str(obj) == "DBT command `test` could not be executed"

    # the parent process classifies the error, the exception of dbt is sent by name
    obj = decode_obj(
        encode_obj(
            DBTTransientError("run", [], None, "FailedToConnectError", "no route to host"),
            ignore_pickle_errors=False,
        ),
        ignore_pickle_errors=False,
    )
    assert isinstance(obj, DBTTransientError)
    assert isinstance(obj, TransientException)
    assert obj.exception_type == "FailedToConnectError"
    assert obj.exception_message == "no route to host"
    assert (
        str(obj)
        == "DBT command `run` could not be executed: FailedToConnectError: no route to host"
    )


def test_runner_setup(client: PostgresClient, test_storage: FileStorage) -> None:
    add_vars = {
        "source_dataset_name": "overwritten",
        "destination_dataset_name": "destination",
        "schema_name": "this_Schema",
    }
    os.environ["DBT_PACKAGE_RUNNER__PACKAGE_ADDITIONAL_VARS"] = json.dumps(add_vars)
    os.environ["AUTO_FULL_REFRESH_WHEN_OUT_OF_SYNC"] = "False"
    os.environ["DBT_PACKAGE_RUNNER__RUNTIME__LOG_LEVEL"] = "CRITICAL"
    test_storage.create_folder("jaffle")
    r = package_runner(
        Venv.restore_current(),
        client.config,
        test_storage.make_full_path("jaffle"),
        JAFFLE_SHOP_REPO,
    )
    # runner settings
    assert r.credentials is client.config
    assert r.working_dir == test_storage.make_full_path("jaffle")
    assert r.source_dataset_name == client.config.dataset_name
    assert client.config.dataset_name.startswith("test")
    # runner config init
    assert r.config.package_location == JAFFLE_SHOP_REPO
    assert r.config.package_repository_branch is None
    assert r.config.package_repository_ssh_key == ""
    assert r.config.package_profile_name == "postgres"
    assert r.config.package_profiles_dir == os.path.join(r.working_dir, "dbt_profiles")
    assert r.config.package_additional_vars == add_vars
    assert r.config.runtime.log_level == "CRITICAL"
    assert r.config.auto_full_refresh_when_out_of_sync is False

    assert r._get_package_vars() == {
        "source_dataset_name": client.config.dataset_name,
        "destination_dataset_name": "destination",
        "schema_name": "this_Schema",
    }
    assert r._get_package_vars(destination_dataset_name="dest_test_123") == {
        "source_dataset_name": client.config.dataset_name,
        "destination_dataset_name": "dest_test_123",
        "schema_name": "this_Schema",
    }
    assert r._get_package_vars(additional_vars={"add": 1, "schema_name": "ovr"}) == {
        "source_dataset_name": client.config.dataset_name,
        "destination_dataset_name": "destination",
        "schema_name": "ovr",
        "add": 1,
    }


def test_runner_dbt_destinations(
    test_storage: FileStorage, dbt_package_f: Tuple[str, AnyFun]
) -> None:
    destination_name, dbt_func = dbt_package_f
    with cm_yield_client_with_storage(destination_name) as client:
        jaffle_base_dir = "jaffle_" + destination_name
        test_storage.create_folder(jaffle_base_dir)
        results = dbt_func(
            client.config, test_storage.make_full_path(jaffle_base_dir), JAFFLE_SHOP_REPO
        ).run_all(["--fail-fast", "--full-refresh"])
        assert_jaffle_completed(
            test_storage, results, destination_name, jaffle_dir=jaffle_base_dir + "/jaffle_shop"
        )


def test_run_jaffle_from_folder_incremental(
    test_storage: FileStorage, dbt_package_f: Tuple[str, AnyFun]
) -> None:
    destination_name, dbt_func = dbt_package_f
    with cm_yield_client_with_storage(destination_name) as client:
        repo_path = clone_jaffle_repo(test_storage)
        # copy model with error into package to force run error in model
        shutil.copy(
            "./tests/helpers/dbt_tests/cases/jaffle_customers_incremental.sql",
            os.path.join(repo_path, "models", "customers.sql"),
        )
        results = dbt_func(client.config, None, repo_path).run_all(run_params=None)
        assert_jaffle_completed(test_storage, results, destination_name, jaffle_dir="jaffle_shop")
        results = dbt_func(client.config, None, repo_path).run_all()
        # out of 100 records 0 was inserted
        customers = find_run_result(results, "customers")
        assert customers.message in JAFFLE_MESSAGES_INCREMENTAL[destination_name]["customers"]
        # change the column name. that will force dbt to fail (on_schema_change='fail'). the runner should do a full refresh
        shutil.copy(
            "./tests/helpers/dbt_tests/cases/jaffle_customers_incremental_new_column.sql",
            os.path.join(repo_path, "models", "customers.sql"),
        )
        results = dbt_func(client.config, None, repo_path).run_all(run_params=None)
        assert_jaffle_completed(test_storage, results, destination_name, jaffle_dir="jaffle_shop")


def test_run_jaffle_fail_prerequisites(
    test_storage: FileStorage, dbt_package_f: Tuple[str, AnyFun]
) -> None:
    destination_name, dbt_func = dbt_package_f
    with cm_yield_client_with_storage(destination_name) as client:
        test_storage.create_folder("jaffle")
        # we run all the tests before tables are materialized
        with pytest.raises(PrerequisitesException) as pr_exc:
            dbt_func(
                client.config, test_storage.make_full_path("jaffle"), JAFFLE_SHOP_REPO
            ).run_all(["--fail-fast", "--full-refresh"], source_tests_selector="*")
        proc_err = pr_exc.value.args[0]
        assert isinstance(proc_err, DBTProcessingError)
        customers = find_run_result(proc_err.run_results, "unique_customers_customer_id")
        assert customers.status == "error"
        assert len(proc_err.run_results) == 20
        assert all(r.status == "error" for r in proc_err.run_results)
        # no load id was passed
        assert all(r.load_id is None for r in proc_err.run_results)


def test_run_jaffle_invalid_run_args(
    test_storage: FileStorage, dbt_package_f: Tuple[str, AnyFun]
) -> None:
    destination_name, dbt_func = dbt_package_f
    with cm_yield_client_with_storage(destination_name) as client:
        test_storage.create_folder("jaffle")
        # we run all the tests before tables are materialized
        with pytest.raises(DBTProcessingError) as pr_exc:
            dbt_func(
                client.config, test_storage.make_full_path("jaffle"), JAFFLE_SHOP_REPO
            ).run_all(["--wrong_flag"])
        # dbt >= 1.7 returns success False via dbtRunner, but SystemExit is handled defensively
        assert isinstance(pr_exc.value.dbt_results, SystemExit) or pr_exc.value.dbt_results is None


def test_run_jaffle_failed_run(
    test_storage: FileStorage, dbt_package_f: Tuple[str, AnyFun]
) -> None:
    destination_name, dbt_func = dbt_package_f
    with cm_yield_client_with_storage(destination_name) as client:
        repo_path = clone_jaffle_repo(test_storage)
        customers_path = os.path.join(repo_path, "models", "customers.sql")
        shutil.copy(customers_path, test_storage.make_full_path("customers.sql"))
        # copy model with error into package to force run error in model
        shutil.copy(
            "./tests/helpers/dbt_tests/cases/jaffle_customers_with_error.sql", customers_path
        )
        # dbt runs in the package folder, so a relative folder is resolved before
        runner = dbt_func(client.config, None, os.path.relpath(repo_path))
        assert runner.package_path == repo_path
        dataset_name = client.config.dataset_name + "_marts"
        load_id = create_load_id()
        with pytest.raises(DBTProcessingError) as pr_exc:
            runner.run_all(run_params=None, destination_dataset_name=dataset_name, load_id=load_id)
        assert len(pr_exc.value.run_results) == 5
        customers = find_run_result(pr_exc.value.run_results, "customers")
        assert customers.status == "error"
        # a database error is transient
        assert isinstance(pr_exc.value, DBTTransientError)
        retry_info = read_retry_info(os.path.join(repo_path, "target", "run_results.json"))
        assert retry_info.node_ids == ["model.jaffle_shop.customers"]
        assert retry_info.load_id == load_id

        # the retry runs the failed model in the same dataset with the same load id
        shutil.copy(test_storage.make_full_path("customers.sql"), customers_path)
        results = runner.retry()
        assert [(r.model_name, r.status, r.load_id) for r in results] == [
            ("customers", "success", load_id)
        ]
        with client.sql_client.with_alternative_dataset_name(dataset_name):
            table_name = client.sql_client.make_qualified_table_name("customers")
            assert client.sql_client.execute_sql(f"SELECT count(*) FROM {table_name}")[0][0] > 0


def test_run_microbatch_with_interval(
    test_storage: FileStorage, dbt_package_f: Tuple[str, AnyFun]
) -> None:
    """Loads with an injected interval and transforms the same interval with a dbt microbatch model."""
    destination_name, dbt_func = dbt_package_f
    if destination_name != "postgres":
        pytest.skip("microbatch flow is tested on postgres only")

    @dlt.resource(primary_key="id", write_disposition="merge")
    def events(
        created_at: dlt.sources.incremental[datetime] = dlt.sources.incremental(
            "created_at", allow_external_schedulers=True
        ),
    ) -> Iterator[Dict[str, Any]]:
        for day in range(1, 11):
            yield {"id": day, "created_at": datetime(2024, 1, day, 12, tzinfo=timezone.utc)}

    package_path = test_storage.make_full_path("microbatch_package")
    shutil.copytree(os.path.join(TEST_CASES_PATH, "microbatch_package"), package_path)
    pipeline = dlt.pipeline(
        "dbt_microbatch_" + uniq_id(),
        destination=destination_name,
        dataset_name="test_dbt_microbatch_" + uniq_id(),
    )

    def _select_model() -> List[Tuple[Any, ...]]:
        with pipeline.sql_client() as client:
            table_name = client.make_qualified_table_name("events_microbatch")
            rows = client.execute_sql(f"SELECT id, _dlt_load_id FROM {table_name} ORDER BY id")
            return [tuple(row) for row in rows]

    try:
        # load all 10 days, then merge days 3-5 again in a new load package
        with Container().injectable_context(
            TimeIntervalContext(interval=(datetime(2024, 1, 1), datetime(2024, 1, 11)))
        ):
            pipeline.run(events())
        with Container().injectable_context(
            TimeIntervalContext(interval=(datetime(2024, 1, 3), datetime(2024, 1, 6)))
        ):
            source_load_id = pipeline.run(events()).loads_ids[0]
            # models write the load id of the data they produce, not the one they process
            load_id = create_load_id()
            runner = dbt_func(pipeline.destination_client().config, None, package_path)
            models = runner.run_all(interval=dlt.current.interval(), load_id=load_id)
        assert load_id != source_load_id
        assert [m.load_id for m in models] == [load_id, load_id]
        # only batches within the interval were materialized
        assert _select_model() == [(3, load_id), (4, load_id), (5, load_id)]
        # postgres reports rows of a table model, dbt drops responses of microbatch batches
        assert find_run_result(models, "events_table").rows_affected == 10
        assert find_run_result(models, "events_microbatch").rows_affected is None
        tests = runner.test()
        assert find_run_result(tests, "events_before_jan_3").status == "pass"
        assert find_run_result(tests, "events_before_jan_3").failures == 0

        # without load id the package macro falls back to the dbt invocation start time
        models = runner.run_all(interval=(datetime(2024, 1, 1), datetime(2024, 1, 3)))
        assert all(m.load_id is None for m in models)
        # dbt anonymous usage stats are disabled by default, no cookie in profiles dir
        assert not runner.config.send_anonymous_usage_stats
        assert not os.path.exists(os.path.join(runner.config.package_profiles_dir, ".user.yml"))
        generated_load_id = _select_model()[0][1]
        assert float(generated_load_id) > float(load_id)
        assert _select_model() == [
            (1, generated_load_id),
            (2, generated_load_id),
            (3, load_id),
            (4, load_id),
            (5, load_id),
        ]
        # warn test reports the rows from before 01-03 as failures
        tests = runner.test()
        assert find_run_result(tests, "events_before_jan_3").status == "warn"
        assert find_run_result(tests, "events_before_jan_3").failures == 2
    finally:
        with pipeline.sql_client() as client:
            client.drop_dataset()


def test_run_package_with_user_profiles(
    test_storage: FileStorage, dbt_package_f: Tuple[str, AnyFun]
) -> None:
    """Runs a package with the profile of a dbt user: dbt finds `profiles.yml` in the package and
    the profile name in `dbt_project.yml`, the runner picks the target."""
    destination_name, dbt_func = dbt_package_f
    if destination_name != "postgres":
        pytest.skip("user profiles are tested on postgres only")
    venv: Venv = dbt_func.args[0]  # type: ignore[attr-defined]

    @dlt.resource(primary_key="id")
    def events() -> Iterator[Dict[str, Any]]:
        for day in range(1, 4):
            yield {"id": day, "created_at": datetime(2024, 1, day, 12, tzinfo=timezone.utc)}

    package_path = test_storage.make_full_path("microbatch_package")
    shutil.copytree(os.path.join(TEST_CASES_PATH, "microbatch_package"), package_path)
    shutil.copy(
        os.path.join(TEST_CASES_PATH, "postgres_user_profiles.yml"),
        os.path.join(package_path, "profiles.yml"),
    )
    dataset_name = "test_dbt_user_profiles_" + uniq_id()
    pipeline = dlt.pipeline(
        "dbt_user_profiles_" + uniq_id(), destination=destination_name, dataset_name=dataset_name
    )
    pipeline.run(events())
    credentials = pipeline.destination_client().config.credentials
    assert isinstance(credentials, PostgresCredentials)
    os.environ.update(
        {
            "PG_HOST": credentials.host,
            "PG_USER": credentials.username,
            "PG_PASSWORD": credentials.password,
            "PG_PORT": str(credentials.port),
            "PG_DATABASE": credentials.database,
            "PG_SCHEMA": dataset_name,
        }
    )
    os.environ["DBT_PACKAGE_RUNNER__CREATE_PACKAGE_PROFILE"] = "false"
    package_vars = {"source_dataset_name": dataset_name}

    def _create_runner(package_target: str = None) -> DBTPackageRunner:
        # no dlt credentials: dbt connects with the profile of the user
        return create_runner(venv, None, None, package_path, package_target=package_target)

    def _create_reader(dataset: str) -> dlt.Pipeline:
        return dlt.pipeline(
            "dbt_user_profiles_reader", destination=destination_name, dataset_name=dataset
        )

    def _count_rows(dataset: str, table_name: str) -> int:
        with _create_reader(dataset).sql_client() as sql_client:
            if not sql_client.has_dataset():
                return 0
            table = sql_client.make_qualified_table_name(table_name)
            rows = sql_client.execute_sql(f"SELECT count(*) FROM {table}")
        return int(rows[0][0])

    try:
        # the target that the runner picks, with seeds, models and tests in one `dbt build`
        runner = _create_runner("prod")
        assert runner.config.package_profile_name is None
        # the interval keeps the microbatch model to the days with data
        nodes = runner.build(
            additional_vars=package_vars, interval=(datetime(2024, 1, 1), datetime(2024, 1, 4))
        )
        assert {node.model_name for node in nodes} == {
            "events_table",
            "events_microbatch",
            "events_before_jan_3",
        }
        assert find_run_result(nodes, "events_before_jan_3").status == "warn"
        assert _count_rows(dataset_name + "_prod", "events_table") == 3
        assert _count_rows(dataset_name + "_dev", "events_table") == 0

        # without a target, dbt takes `DBT_TARGET`, then the target of the profile
        os.environ["DBT_TARGET"] = "prod"
        _create_runner().run(additional_vars=package_vars, cmd_params=["--select", "events_table"])
        os.environ.pop("DBT_TARGET")
        _create_runner().run(additional_vars=package_vars, cmd_params=["--select", "events_table"])
        assert _count_rows(dataset_name + "_dev", "events_table") == 3
    finally:
        for dataset in (dataset_name, dataset_name + "_dev", dataset_name + "_prod"):
            with _create_reader(dataset).sql_client() as sql_client:
                if sql_client.has_dataset():
                    sql_client.drop_dataset()


JAFFLE_MESSAGES_INCREMENTAL: Dict[str, Any] = {
    "snowflake": {
        # dbt < 1.10 returns "SUCCESS 1", dbt >= 1.10 returns actual row counts
        "customers": ("SUCCESS 1", "SUCCESS 0", "SUCCESS 100"),
    },
    "postgres": {"customers": ("INSERT 0 100",)},
}
