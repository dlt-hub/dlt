import os
from contextlib import contextmanager
from typing import Any, Dict, Iterator, List, Optional, Tuple, cast

import pytest
from pytest_mock import MockerFixture

from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.configuration.resolve import resolve_configuration
from dlt.common.destination.client import PreparedTableSchema
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.common.libs.sql_alchemy_compat import make_url
from dlt.common.schema import Schema
from dlt.common.schema.utils import new_table
from dlt.common.utils import custom_environ, digest128, uniq_id
from dlt.destinations import clickhouse
from dlt.destinations.impl.clickhouse.clickhouse import (
    ClickHouseClient,
    ClickHouseMergeJob,
    ClickHouseSqlLoadJob,
    ClickHouseStagingReplaceJob,
    _get_statement_kind,
    _get_temp_table_name,
)
from dlt.destinations.impl.clickhouse.configuration import (
    ClickHouseCredentials,
    ClickHouseClientConfiguration,
)
from dlt.destinations.impl.clickhouse.sql_client import ClickHouseServerInfo, ClickHouseSqlClient
from tests.load.utils import yield_client_with_storage
from tests.utils import get_test_storage_root

# mark all tests as essential, do not remove
pytestmark = pytest.mark.essential


@pytest.fixture(scope="function")
def client() -> Iterator[ClickHouseClient]:
    yield from yield_client_with_storage("clickhouse")  # type: ignore


def test_clickhouse_connection_string_with_all_params() -> None:
    url = (
        "clickhouse://user1:pass1@host1:9000/testdb?allow_experimental_lightweight_delete=1&"
        "allow_experimental_object_type=1&connect_timeout=230&date_time_input_format=best_effort&"
        "enable_http_compression=1&secure=0&send_receive_timeout=1000"
    )

    creds = ClickHouseCredentials()
    creds.parse_native_representation(url)

    assert creds.database == "testdb"
    assert creds.username == "user1"
    assert creds.password == "pass1"
    assert creds.host == "host1"
    assert creds.port == 9000
    assert creds.secure == 0
    assert creds.connect_timeout == 230
    assert creds.send_receive_timeout == 1000

    expected = make_url(url)

    # Test URL components regardless of query param order.
    assert make_url(creds.to_native_representation()) == expected


def test_clickhouse_credentials_resolved() -> None:
    with custom_environ(
        {
            "CREDENTIALS__HOST": "localhost",
            "CREDENTIALS__PORT": "9000",
            "CREDENTIALS__USERNAME": "user",
            "CREDENTIALS__PASSWORD": "pass",
            "CREDENTIALS__DATABASE": "test_db",
            "CREDENTIALS__S3_EXTRA_CREDENTIALS": '{"role_arn": "my_arn"}',
        }
    ):
        config = resolve_configuration(ClickHouseCredentials())

        assert config.host == "localhost"
        assert config.port == 9000
        assert config.username == "user"
        assert config.password == "pass"
        assert config.s3_extra_credentials
        assert config.s3_extra_credentials["role_arn"] == "my_arn"


def test_clickhouse_factory_select_sequential_consistency() -> None:
    dest = clickhouse(select_sequential_consistency=0)
    assert dest.config_params["select_sequential_consistency"] == 0

    dest = clickhouse()
    assert "select_sequential_consistency" not in dest.config_params


@pytest.mark.parametrize(
    "connection_string,expected_fingerprint",
    [
        pytest.param("", "", id="empty"),
        pytest.param(
            "clickhouse://user1:pass1@host1:9000/db1",
            digest128("host1"),
            id="legacy_host_only_custom_port",
        ),
        pytest.param(
            "clickhouse://user1:pass1@host1:9440/db1",
            digest128("host1"),
            id="legacy_host_only_default_port",
        ),
    ],
)
def test_clickhouse_fingerprint(connection_string: str, expected_fingerprint: str) -> None:
    if connection_string:
        credentials = resolve_configuration(
            ClickHouseCredentials(),
            explicit_value=connection_string,
        )
        config = ClickHouseClientConfiguration(credentials=credentials)
    else:
        config = ClickHouseClientConfiguration()

    assert config.fingerprint() == expected_fingerprint


def test_clickhouse_connection_settings(client: ClickHouseClient) -> None:
    """Test experimental settings are set correctly for the session."""
    # with client.sql_client.open_connection() as conn:
    conn = client.sql_client.native_connection
    cursor1 = conn.cursor()
    cursor2 = conn.cursor()

    cursors = [cursor1, cursor2]

    for cursor in cursors:
        cursor.execute("SELECT name, value FROM system.settings")
        res = cursor.fetchall()

        assert ("allow_experimental_lightweight_delete", "1") in res
        assert ("enable_http_compression", "1") in res
        assert ("date_time_input_format", "best_effort") in res
        assert ("select_sequential_consistency", "1") in res


def test_clickhouse_session_timezone(client: ClickHouseClient) -> None:
    credentials = client.config.credentials.copy()
    assert "session_timezone" not in credentials.get_query()

    credentials.session_timezone = "Asia/Tokyo"
    assert credentials.get_query()["session_timezone"] == "Asia/Tokyo"

    sql_client = ClickHouseSqlClient(
        client.sql_client.dataset_name,
        client.sql_client.staging_dataset_name,
        [],
        credentials,
        client.capabilities,
        dataset_mode="prefix",
        dataset_table_separator="___",
        dataset_sentinel_table_name="dlt_sentinel_table",
        table_engine_type="merge_tree",
        query_settings={"select_sequential_consistency": 1},
    )
    with sql_client:
        assert sql_client.execute_sql("SELECT timezone()")[0][0] == "Asia/Tokyo"


def test_clickhouse_settings_groups() -> None:
    """Configured settings override the defaults of each group. On ClickHouse Cloud, mutations
    and DDL wait only for active replicas. `exact_retries` keeps the row order of parquet files."""
    config = ClickHouseClientConfiguration()
    assert config.get_insert_settings() == {
        "deduplicate_insert": "backward_compatible_choice",
        "async_insert_deduplicate": 1,
        "deduplicate_insert_select": "enable_even_for_bad_queries",
        "input_format_parquet_preserve_order": 1,
    }
    assert config.get_mutation_settings("Atomic") == {
        "allow_nondeterministic_mutations": 1,
        "mutations_sync": 2,
        "lightweight_deletes_sync": 2,
    }
    assert config.get_ddl_settings("Replicated") == {"alter_sync": 2}
    assert config.get_mutation_settings("Shared")["lightweight_deletes_sync"] == 3
    assert config.get_ddl_settings("Shared") == {"alter_sync": 3}

    config.exact_retries = False
    config.insert_settings = {"max_insert_threads": 4}
    config.mutation_settings = {"mutations_sync": 1}
    config.ddl_settings = {"max_execution_time": 60}
    assert "input_format_parquet_preserve_order" not in config.get_insert_settings()
    assert config.get_insert_settings()["max_insert_threads"] == 4
    assert config.get_mutation_settings("Shared")["mutations_sync"] == 1
    assert config.get_ddl_settings("Shared") == {"alter_sync": 3, "max_execution_time": 60}


def test_clickhouse_query_settings(client: ClickHouseClient) -> None:
    """dlt sends the query settings with every query. The settings of a group apply only inside
    `with_query_settings`."""
    config = client.config.copy()
    config.query_settings = {"max_execution_time": 123, "dlt_unknown_setting": 1}
    config.mutation_settings = {"mutations_sync": 1}
    sql_client = ClickHouseSqlClient(
        client.sql_client.dataset_name,
        client.sql_client.staging_dataset_name,
        [],
        config.credentials,
        client.capabilities,
        dataset_mode=config.dataset_mode,
        dataset_table_separator=config.dataset_table_separator,
        dataset_sentinel_table_name=config.dataset_sentinel_table_name,
        table_engine_type=config.table_engine_type,
        query_settings=config.get_query_settings(),
    )

    def get_settings() -> Dict[str, str]:
        rows = sql_client.execute_sql(
            "SELECT name, value FROM system.settings WHERE name IN ('max_execution_time',"
            " 'select_sequential_consistency', 'async_insert_deduplicate',"
            " 'allow_nondeterministic_mutations', 'mutations_sync')"
        )
        return {name: value for name, value in rows}

    with sql_client:
        assert get_settings() == {
            "max_execution_time": "123",
            "select_sequential_consistency": "1",
            "async_insert_deduplicate": "0",
            "allow_nondeterministic_mutations": "0",
            "mutations_sync": "0",
        }
        with sql_client.with_query_settings(config.get_mutation_settings("Atomic")):
            assert get_settings() == {
                "max_execution_time": "123",
                "select_sequential_consistency": "1",
                "async_insert_deduplicate": "0",
                "allow_nondeterministic_mutations": "1",
                "mutations_sync": "1",
            }

        # file inserts skip settings that the server does not know
        qualified_table_name = sql_client.make_qualified_table_name("query_settings_items")
        sql_client.execute_sql(
            f"CREATE TABLE {qualified_table_name} (id Int64) ENGINE = MergeTree ORDER BY tuple()"
        )
        file_path = os.path.join(get_test_storage_root(), f"items_{uniq_id()}.jsonl")
        with open(file_path, "w", encoding="utf-8") as f:
            f.write('{"id": 1}\n')
        sql_client.insert_file(
            file_path,
            "query_settings_items",
            "JSONEachRow",
            "none",
            {**config.get_insert_settings(), "dlt_unknown_setting": 1},
        )
        assert sql_client.execute_sql(f"SELECT count() FROM {qualified_table_name}")[0][0] == 1


@pytest.mark.parametrize(
    "statement,kind",
    [
        ("INSERT INTO `d`.`t`(`a`) SETTINGS insert_deduplicate = 0 SELECT `a` FROM `s`", "insert"),
        ("DELETE FROM `d`.`t` WHERE `a` IN (SELECT `a` FROM `s`)", "mutation"),
        ("ALTER TABLE `d`.`t` UPDATE `b` = 1 WHERE `a` NOT IN (SELECT `a` FROM `s`)", "mutation"),
        ("ALTER TABLE `d`.`update` DELETE WHERE `a` = 1", "mutation"),
        ("ALTER TABLE `d`.`t` ATTACH PARTITION ALL FROM `d`.`s` SETTINGS alter_sync = 2", "ddl"),
        ("CREATE OR REPLACE TABLE `d`.`t` CLONE AS `d`.`s`", "ddl"),
        ("CREATE OR REPLACE TABLE `t` ENGINE = MergeTree PRIMARY KEY a AS SELECT a FROM s", "ddl"),
        ("EXCHANGE TABLES `d`.`a` AND `d`.`b`", "ddl"),
        ("TRUNCATE TABLE `d`.`t`", "ddl"),
        ("SELECT 1", "query"),
    ],
    ids=[
        "insert",
        "delete",
        "alter-update",
        "alter-delete-table-named-update",
        "attach-partition",
        "clone-as",
        "create-as-select",
        "exchange",
        "truncate",
        "select",
    ],
)
def test_get_statement_kind(statement: str, kind: str) -> None:
    assert _get_statement_kind(statement) == kind


def test_sql_job_groups_statements_by_kind(client: ClickHouseClient, mocker: MockerFixture) -> None:
    """Consecutive statements of the same kind run together with the settings of their kind."""
    mocker.patch.object(
        ClickHouseSqlClient, "get_server_info", return_value=ClickHouseServerInfo("Atomic", (26, 5))
    )
    executed: List[Tuple[Dict[str, Any], List[str]]] = []
    applied: List[Dict[str, Any]] = []

    @contextmanager
    def with_query_settings(settings: Dict[str, Any]) -> Iterator[ClickHouseSqlClient]:
        applied.append(settings)
        yield client.sql_client

    mocker.patch.object(client.sql_client, "with_query_settings", with_query_settings)
    mocker.patch.object(
        client.sql_client,
        "execute_many",
        side_effect=lambda statements: executed.append((applied[-1], list(statements))),
    )
    statements = [
        "CREATE OR REPLACE TABLE t ENGINE = MergeTree PRIMARY KEY a AS SELECT a FROM s",
        "DELETE FROM d WHERE a IN (SELECT a FROM s)",
        "DELETE FROM n WHERE b IN (SELECT b FROM t)",
        "INSERT INTO d(a) SETTINGS insert_deduplicate = 0 SELECT a FROM s",
        "INSERT INTO n(b) SETTINGS insert_deduplicate = 0 SELECT b FROM s",
    ]
    job_file = os.path.join(get_test_storage_root(), f"items.{uniq_id()}.0.sql")
    with open(job_file, "w", encoding="utf-8") as f:
        f.write("\n".join(statements))
    job = ClickHouseSqlLoadJob(job_file)
    job._job_client = client
    job.run()

    config = client.config
    assert executed == [
        (config.get_ddl_settings("Atomic"), statements[:1]),
        (config.get_mutation_settings("Atomic"), statements[1:3]),
        (config.get_insert_settings(), statements[3:]),
    ]


def test_client_has_dataset(client: ClickHouseClient) -> None:
    # with client.sql_client as sql_client:
    assert client.sql_client.has_dataset()
    separator = client.sql_client.dataset_table_separator

    def _assert_has_dataset() -> None:
        assert not client.sql_client.has_dataset()
        client.sql_client.create_dataset()
        assert client.sql_client.has_dataset()
        client.sql_client.drop_dataset()
        assert not client.sql_client.has_dataset()

    try:
        # change separator
        client.sql_client.dataset_table_separator = "_"
        _assert_has_dataset()

        client.sql_client.dataset_table_separator = ""
        _assert_has_dataset()
    finally:
        client.sql_client.dataset_table_separator = separator


def test_client_table_name_and_paths(client: ClickHouseClient) -> None:
    dataset_name = client.sql_client.dataset_name

    # we have could and local database names different
    databases = ["default", "dlt", "dlt_data"]

    assert client.sql_client.make_qualified_table_name_path(None, quote=False)[0] in databases
    parts = client.sql_client.make_qualified_table_name_path("test_table", quote=False)
    assert parts[0] in databases
    assert parts[1] == f"{dataset_name}___test_table"

    client.sql_client.dataset_table_separator = "###"

    assert client.sql_client.make_qualified_table_name_path(None, quote=False)[0] in databases
    parts = client.sql_client.make_qualified_table_name_path("test_table", quote=False)
    assert parts[0] in databases
    assert parts[1] == f"{dataset_name}###test_table"


def test_client_table_name_and_paths_in_database_mode(client: ClickHouseClient) -> None:
    sql_client = client.sql_client
    dataset_name = sql_client.dataset_name
    credentials_database = client.config.credentials.database
    try:
        sql_client.dataset_mode = "database"
        # the dataset is the database, its tables have no prefix
        assert sql_client.make_qualified_table_name_path("test_table", quote=False) == [
            dataset_name,
            "test_table",
        ]
        assert sql_client.fully_qualified_dataset_name(quote=False) == dataset_name
        assert sql_client.catalog_name(quote=False) == dataset_name
        assert sql_client._has_own_database()
        # a foreign dataset is a database as well
        assert sql_client.make_qualified_table_name_path(
            "test_table", quote=False, dataset_name="other"
        ) == ["other", "test_table"]
        with sql_client.with_staging_dataset():
            assert sql_client.catalog_name(quote=False) == f"{dataset_name}_staging"
        # the database of the credentials is never a database of its own
        with sql_client.with_alternative_dataset_name(credentials_database):
            assert sql_client.make_qualified_table_name_path("test_table", quote=False) == [
                credentials_database,
                "test_table",
            ]
            assert not sql_client._has_own_database()
    finally:
        sql_client.dataset_mode = "prefix"


def test_database_mode_needs_dataset_name() -> None:
    config = resolve_configuration(
        ClickHouseClientConfiguration()._bind_dataset_name(dataset_name=None),
        sections=("destination", "clickhouse"),
    )
    schema = Schema("events")
    # in prefix mode tables of a dataset without a name have no prefix
    assert config.normalize_dataset_name(schema) is None
    config.dataset_mode = "database"
    with pytest.raises(ConfigurationValueError, match="needs a dataset name"):
        config.normalize_dataset_name(schema)
    with pytest.raises(ConfigurationValueError, match="needs a dataset name"):
        clickhouse().client(schema, config)


def test_create_database_with_engine(client: ClickHouseClient, mocker: MockerFixture) -> None:
    # no rows: dlt finds no dataset stored in the other mode
    execute_sql = mocker.patch.object(client.sql_client, "execute_sql", return_value=[])
    client.sql_client.dataset_mode = "database"
    client.sql_client.database_engine = "Shared"
    try:
        client.sql_client.create_dataset()
    finally:
        client.sql_client.dataset_mode = "prefix"
        client.sql_client.database_engine = None
    assert execute_sql.call_args.args[0].endswith(" ENGINE = Shared")


@pytest.fixture
def mocked_server_info_cache(mocker: MockerFixture) -> None:
    # the class-level cache is shared, so other tests must not read the mocked server info
    mocker.patch.object(ClickHouseSqlClient, "_server_infos", {})


def test_server_info_of_database_that_does_not_exist(
    client: ClickHouseClient, mocker: MockerFixture, mocked_server_info_cache: None
) -> None:
    """A database that dlt did not create yet gets the configured engine, otherwise the engine of
    the database of the credentials. dlt reads the engine again once the database exists"""
    sql_client = client.sql_client
    execute_sql = mocker.patch.object(
        sql_client, "execute_sql", return_value=[("", "Shared", "26.5.1.882")]
    )
    assert sql_client.get_server_info() == ClickHouseServerInfo("Shared", (26, 5))
    assert execute_sql.call_args.args[1:] == (
        sql_client.catalog_name(quote=False),
        client.config.credentials.database,
    )
    # the configured engine is named without its arguments
    sql_client.database_engine = "Replicated('/clickhouse/databases/{uuid}', '{shard}')"
    try:
        assert sql_client.get_server_info().database_engine == "Replicated"
    finally:
        sql_client.database_engine = None

    execute_sql.return_value = [("Atomic", "Shared", "26.5.1.882")]
    assert sql_client.get_server_info().database_engine == "Atomic"
    assert sql_client.get_server_info().database_engine == "Atomic"
    assert execute_sql.call_count == 3


@pytest.mark.parametrize("engine", ["Atomic", "Replicated", "Shared"])
def test_staging_optimized_accepts_supported_engines(
    client: ClickHouseClient, mocker: MockerFixture, mocked_server_info_cache: None, engine: str
) -> None:
    mocker.patch.object(
        client.sql_client, "execute_sql", return_value=[(engine, engine, "26.5.1.882")]
    )
    client._verify_database_supports_exchange()
    # replace jobs reuse the server info that dlt reads when the load starts
    assert client.sql_client.get_server_info() == ClickHouseServerInfo(engine, (26, 5))


@pytest.mark.parametrize("engine", ["Ordinary", "Lazy", "Memory", ""])
def test_staging_optimized_rejects_unsupported_engines(
    client: ClickHouseClient, mocker: MockerFixture, mocked_server_info_cache: None, engine: str
) -> None:
    mocker.patch.object(
        client.sql_client, "execute_sql", return_value=[(engine, engine, "26.5.1.882")]
    )
    with pytest.raises(DestinationTerminalException, match=engine or "unknown"):
        client._verify_database_supports_exchange()


@pytest.mark.parametrize(
    "engine,version,expected_sql",
    [
        ("Atomic", (24, 8), ["EXCHANGE TABLES {staging} AND {table}"]),
        ("Atomic", (24, 10), ["CREATE OR REPLACE TABLE {table} CLONE AS {staging}"]),
        ("Shared", (26, 5), ["CREATE OR REPLACE TABLE {table} CLONE AS {staging}"]),
        ("Replicated", (24, 8), ["EXCHANGE TABLES {staging} AND {table}"]),
        (
            "Replicated",
            (26, 5),
            [
                "CREATE OR REPLACE TABLE {clone} AS {staging}",
                "ALTER TABLE {clone} ATTACH PARTITION ALL FROM {staging} SETTINGS alter_sync = 2",
                "EXCHANGE TABLES {clone} AND {table}",
                "TRUNCATE TABLE {clone}",
            ],
        ),
    ],
    ids=["atomic-24.8", "atomic-24.10", "shared", "replicated-24.8", "replicated"],
)
def test_staging_optimized_replace_sql(
    client: ClickHouseClient,
    mocker: MockerFixture,
    engine: str,
    version: Tuple[int, int],
    expected_sql: List[str],
) -> None:
    """Staging-optimized replace clones the staging table, in steps on `Replicated` databases.
    Servers without `CLONE AS` swap the staging and destination tables."""
    mocker.patch.object(
        ClickHouseSqlClient,
        "get_server_info",
        return_value=ClickHouseServerInfo(engine, version),
    )
    table = cast(PreparedTableSchema, {"name": "items", "x-replace-strategy": "staging-optimized"})
    sql_client = client.sql_client
    with sql_client.with_staging_dataset():
        staging = sql_client.make_qualified_table_name("items")
    names = {
        "table": sql_client.make_qualified_table_name("items"),
        "staging": staging,
        "clone": _get_temp_table_name("items", "replace", sql_client),
    }
    assert ClickHouseStagingReplaceJob.generate_sql([table], sql_client) == [
        sql.format(**names) for sql in expected_sql
    ]


@pytest.mark.parametrize("version", [(24, 8), (25, 3), (26, 5)], ids=["24.8", "25.3", "26.5"])
@pytest.mark.parametrize("engine", ["Atomic", "Replicated"])
def test_staging_optimized_replace_sql_between_databases(
    client: ClickHouseClient, mocker: MockerFixture, engine: str, version: Tuple[int, int]
) -> None:
    """With `dataset_mode="database"`, the staging tables are in another database. Tables do not
    move between `Replicated` databases, and CLONE AS of ClickHouse 25.3 ignores the database of
    its source. The job clones the table in the destination database and drops the clone."""
    mocker.patch.object(
        ClickHouseSqlClient,
        "get_server_info",
        return_value=ClickHouseServerInfo(engine, version),
    )
    table = cast(PreparedTableSchema, {"name": "items", "x-replace-strategy": "staging-optimized"})
    sql_client = client.sql_client
    sql_client.dataset_mode = "database"
    try:
        with sql_client.with_staging_dataset():
            staging = sql_client.make_qualified_table_name("items")
        table_name = sql_client.make_qualified_table_name("items")
        clone = _get_temp_table_name("items", "replace", sql_client, in_staging_dataset=False)
        assert clone.startswith(f"{sql_client.catalog_name()}.")
        assert ClickHouseStagingReplaceJob.generate_sql([table], sql_client) == [
            f"CREATE OR REPLACE TABLE {clone} AS {staging}",
            f"ALTER TABLE {clone} ATTACH PARTITION ALL FROM {staging} SETTINGS alter_sync = 2",
            f"EXCHANGE TABLES {clone} AND {table_name}",
            f"DROP TABLE {clone} SYNC",
        ]
    finally:
        sql_client.dataset_mode = "prefix"


@pytest.mark.parametrize(
    "hints,exact_retries,order_by",
    [
        ({"id": "primary_key", "code": "unique", "_dlt_id": "row_key"}, True, ["id"]),
        ({"code": "unique", "_dlt_id": "row_key"}, True, ["code"]),
        ({"_dlt_id": "row_key"}, True, ["_dlt_id"]),
        ({}, True, None),
        ({"id": "primary_key"}, False, None),
    ],
    ids=["primary-key", "unique", "row-key", "all-columns", "no-dedup"],
)
def test_merge_without_keys_insert_sql(
    client: ClickHouseClient,
    hints: Dict[str, str],
    exact_retries: bool,
    order_by: Optional[List[str]],
) -> None:
    """Merge without keys inserts sorted rows on a single thread with a token. Without
    `exact_retries`, it inserts without deduplication."""
    client.sql_client.exact_retries = exact_retries
    columns = {
        name: {"name": name, "data_type": "text", **({hints[name]: True} if name in hints else {})}
        for name in ("id", "code", "_dlt_id", "value")
    }
    table = cast(PreparedTableSchema, {"name": "items", "columns": columns})
    sql = ClickHouseMergeJob.gen_insert_sql(
        table, "items", "*", "SELECT * FROM staging", client.sql_client, idempotent=False
    )
    if not exact_retries:
        assert sql == "INSERT INTO items(*) SETTINGS insert_deduplicate = 0 SELECT * FROM staging"
        return
    assert "insert_deduplication_token" in sql and "max_threads = 1" in sql
    escaped = ", ".join(map(client.sql_client.escape_column_name, order_by or []))
    assert sql.endswith(f"SELECT * FROM staging ORDER BY {escaped or 'ALL'}")


def test_merge_delete_subquery_settings(client: ClickHouseClient) -> None:
    """Deletes of `merge` read the staging tables with sequential consistency. On ClickHouse
    Cloud, the replica that runs the mutation then sees all staged rows."""
    client.schema.update_table(
        new_table(
            "items",
            write_disposition="merge",
            columns=[
                {"name": "id", "data_type": "bigint", "primary_key": True, "nullable": False},
                {"name": "value", "data_type": "text"},
            ],
        )
    )
    sql = ClickHouseMergeJob.generate_sql([client.prepare_load_table("items")], client.sql_client)
    deletes = [statement for statement in sql if statement.startswith("DELETE")]
    assert deletes
    for statement in deletes:
        assert "SETTINGS select_sequential_consistency = 1)" in statement
