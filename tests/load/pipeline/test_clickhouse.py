from contextlib import nullcontext
from typing import TYPE_CHECKING, Any, Dict, Iterator, Optional, Set, cast
from unittest.mock import patch

import pytest

import dlt
from dlt.common.destination.client import (
    DestinationClientDwhConfiguration,
    RunnableLoadJob,
    WithStagingDataset,
)
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.common.schema.schema import Schema
from dlt.common.schema.typing import TWriteDispositionConfig
from dlt.common.typing import TDataItem
from dlt.common.utils import custom_environ, uniq_id
from dlt.destinations.exceptions import DatabaseUndefinedRelation
from dlt.destinations.impl.clickhouse.configuration import ClickHouseCredentials
from dlt.destinations.job_client_impl import SqlJobClientWithStagingDataset
from dlt.pipeline.exceptions import PipelineStepFailed
from tests.load.utils import destinations_configs, DestinationTestConfiguration, AWS_BUCKET
from tests.utils import get_test_storage_root
from tests.pipeline.utils import ModelResource, assert_load_info, load_table_counts

if TYPE_CHECKING:
    from dlt.destinations.impl.clickhouse.sql_client import ClickHouseSqlClient


# mark all tests as essential, do not remove
pytestmark = pytest.mark.essential


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, all_staging_configs=True, subset=["clickhouse"]),
    ids=lambda x: x.name,
)
def test_clickhouse_destination_append(destination_config: DestinationTestConfiguration) -> None:
    pipeline = destination_config.setup_pipeline(f"clickhouse_{uniq_id()}", dev_mode=True)

    try:

        @dlt.resource(name="items", write_disposition="append")
        def items() -> Iterator[TDataItem]:
            yield {
                "id": 1,
                "name": "item",
                "sub_items": [
                    {"id": 101, "name": "sub item 101"},
                    {"id": 101, "name": "sub item 102"},
                ],
            }

        pipeline.run(
            items,
            **destination_config.run_kwargs,
            staging=destination_config.staging,
        )

        table_counts = load_table_counts(
            pipeline, *[t["name"] for t in pipeline.default_schema._schema_tables.values()]
        )
        assert table_counts["items"] == 1
        assert table_counts["items__sub_items"] == 2
        assert table_counts["_dlt_loads"] == 1

        # Load again with schema evolution.
        @dlt.resource(name="items", write_disposition="append")
        def items2() -> Iterator[TDataItem]:
            yield {
                "id": 1,
                "name": "item",
                "new_field": "hello",
                "sub_items": [
                    {
                        "id": 101,
                        "name": "sub item 101",
                        "other_new_field": "hello 101",
                    },
                    {
                        "id": 101,
                        "name": "sub item 102",
                        "other_new_field": "hello 102",
                    },
                ],
            }

        pipeline.run(items2, **destination_config.run_kwargs)
        table_counts = load_table_counts(
            pipeline, *[t["name"] for t in pipeline.default_schema._schema_tables.values()]
        )
        assert table_counts["items"] == 2
        assert table_counts["items__sub_items"] == 4
        assert table_counts["_dlt_loads"] == 2

    except Exception as e:
        raise e

    finally:
        with pipeline.sql_client() as client:
            client.drop_dataset()


@pytest.mark.parametrize(
    "destination_config",
    [
        config
        for config in destinations_configs(default_sql_configs=True, subset=["clickhouse"])
        # a dataset in database mode needs a name
        if config.extra_info != "database-mode"
    ],
    ids=lambda x: x.name,
)
def test_clickhouse_no_dataset_name(destination_config: DestinationTestConfiguration) -> None:
    # add staging to cover staging dataset name that must be present
    destination_config.staging = dlt.destinations.filesystem(get_test_storage_root())
    # create explicitly empty dataset
    # NOTE: we use empty string here but when creating pipeline directly you can just skip
    # the dataset_name argument
    pipeline = destination_config.setup_pipeline("no_dataset_name_items", dataset_name="")
    # run only on localhost because we have a common dataset for all tests that may run in parallel
    dest_client, staging_client = pipeline._get_destination_clients(Schema("test"))

    # make sure staging has dataset name which is pipeline default
    assert isinstance(staging_client.config, DestinationClientDwhConfiguration)
    assert staging_client.config.dataset_name == pipeline._make_dataset_name(None, pipeline.staging)

    assert isinstance(dest_client.config, DestinationClientDwhConfiguration)
    print(dest_client.config.dataset_name)
    assert dest_client.config.dataset_name == ""

    if dest_client.config.credentials.host != "localhost":  # type: ignore[attr-defined]
        pytest.skip("Empty dataset may be tested only on a localhost clickhouse")

    @dlt.resource(name="items", write_disposition="merge", primary_key="id")
    def items() -> Iterator[Any]:
        yield {
            "id": 1,
            "name": "item",
            "sub_items": [{"id": 101, "name": "sub item 101"}, {"id": 101, "name": "sub item 102"}],
        }

    info = pipeline.run([items], **destination_config.run_kwargs)
    assert_load_info(info)

    table_counts = load_table_counts(
        pipeline, *[t["name"] for t in pipeline.default_schema._schema_tables.values()]
    )
    assert table_counts["items"] == 1
    assert table_counts["items__sub_items"] == 2
    assert table_counts["_dlt_loads"] == 1

    # a CTE with the name of a table hides it
    dataset = pipeline.dataset()
    assert dataset("SELECT id FROM items").fetchall() == [(1,)]
    cte_query = "WITH items AS (SELECT id + 76 AS id FROM items) SELECT id FROM items"
    assert dataset(cte_query).fetchall() == [(77,)]

    # test drop storage, first create additional table and make sure it was not destroyed
    pipeline_2 = destination_config.setup_pipeline("no_dataset_name_events", dataset_name="")
    info = pipeline_2.run([items.with_name("events")], **destination_config.run_kwargs)
    assert_load_info(info)

    table_counts_2 = load_table_counts(
        pipeline_2, *[t["name"] for t in pipeline_2.default_schema._schema_tables.values()]
    )
    assert table_counts_2["events"] == 1
    assert table_counts_2["events__sub_items"] == 2
    assert table_counts_2["_dlt_loads"] == 2

    with pipeline.destination_client() as dest_client:
        assert dest_client.is_storage_initialized()
        dest_client.drop_storage()
        assert not dest_client.is_storage_initialized()

    # events are still there
    table_counts_2 = load_table_counts(
        pipeline_2, *[t for t in pipeline_2.default_schema.data_table_names()]
    )
    assert table_counts_2["events"] == 1
    assert table_counts_2["events__sub_items"] == 2

    # all other tables got dropped
    with pytest.raises(DatabaseUndefinedRelation):
        table_counts_2 = load_table_counts(
            pipeline_2, *[t for t in pipeline_2.default_schema.dlt_table_names()]
        )

    # load again
    info = pipeline_2.run([items.with_name("events")], **destination_config.run_kwargs)
    assert_load_info(info)

    table_counts_2 = load_table_counts(
        pipeline_2, *[t["name"] for t in pipeline_2.default_schema._schema_tables.values()]
    )
    # merge
    assert table_counts_2["events"] == 1
    assert table_counts_2["events__sub_items"] == 2
    # table got dropped so we have 1 load
    assert table_counts_2["_dlt_loads"] == 1


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["clickhouse"]),
    ids=lambda x: x.name,
)
def test_query_reads_foreign_dataset(destination_config: DestinationTestConfiguration) -> None:
    """A query of one dataset reads the tables of a foreign dataset, in each dataset mode"""
    orders = destination_config.setup_pipeline("foreign_orders", dataset_name="o_" + uniq_id())
    customers = destination_config.setup_pipeline(
        "foreign_customers", dataset_name="c_" + uniq_id()
    )
    assert_load_info(
        orders.run(
            [{"id": 1, "customer_id": 7}], table_name="orders", **destination_config.run_kwargs
        )
    )
    assert_load_info(
        customers.run(
            [{"id": 7, "name": "alice"}], table_name="customers", **destination_config.run_kwargs
        )
    )

    joined = dlt.dataset(
        orders.destination, orders.dataset_name, foreign_datasets=[customers.dataset()]
    ).query(
        f"SELECT orders.id, c.name FROM orders JOIN {customers.dataset_name}.customers AS c"
        " ON orders.customer_id = c.id"
    )
    assert joined.fetchall() == [(1, "alice")]


@pytest.mark.parametrize(
    "destination_config",
    [
        config
        for config in destinations_configs(default_sql_configs=True, subset=["clickhouse"])
        if config.extra_info == "database-mode"
    ],
    ids=lambda x: x.name,
)
def test_dataset_is_a_database_in_database_mode(
    destination_config: DestinationTestConfiguration,
) -> None:
    orders = destination_config.setup_pipeline(
        "database_mode_orders", dataset_name="o_" + uniq_id()
    )
    customers = destination_config.setup_pipeline(
        "database_mode_customers", dataset_name="c_" + uniq_id()
    )
    assert_load_info(orders.run([{"id": 1, "customer_id": 7}], table_name="orders"))
    assert_load_info(customers.run([{"id": 7, "name": "alice"}], table_name="customers"))

    def _list_databases() -> Set[str]:
        with customers.sql_client() as client:
            return {name for (name,) in client.execute_sql("SELECT name FROM system.databases")}

    # opening a connection runs no query, the database of the dataset is expected to exist
    with patch(
        "dlt.destinations.impl.clickhouse.sql_client.ClickHouseSqlClient.execute_query"
    ) as execute_query:
        with orders.sql_client():
            pass
    execute_query.assert_not_called()

    # each dataset is a database, its tables have no prefix
    assert {orders.dataset_name, customers.dataset_name} <= _list_databases()
    with orders.sql_client() as client:
        credentials_database = client.credentials.database
        tables = client.execute_sql(
            "SELECT name FROM system.tables WHERE database = %s", orders.dataset_name
        )
        assert {"orders", "_dlt_loads", "_dlt_version"} <= {name for (name,) in tables}
        assert client.make_qualified_table_name_path("orders", quote=False) == [
            orders.dataset_name,
            "orders",
        ]

    # dropping the dataset drops its database and its staging database, the database of the
    # credentials stays
    with orders.destination_client() as dest_client:
        assert isinstance(dest_client, SqlJobClientWithStagingDataset)
        with dest_client.with_staging_dataset():
            dest_client.initialize_storage()
        staging_database = dest_client.sql_client.staging_dataset_name
        assert staging_database in _list_databases()
        dest_client.drop_storage()
        assert not dest_client.is_storage_initialized()
    databases = _list_databases()
    assert orders.dataset_name not in databases
    assert staging_database not in databases
    assert {customers.dataset_name, credentials_database} <= databases
    # a query on a dataset that does not exist fails
    with orders.sql_client() as client:
        with pytest.raises(DatabaseUndefinedRelation):
            client.execute_sql("SELECT 1")


@pytest.mark.parametrize(
    "destination_config",
    [
        config
        for config in destinations_configs(default_sql_configs=True, subset=["clickhouse"])
        if config.extra_info != "database-mode"
    ],
    ids=lambda x: x.name,
)
def test_dataset_in_prefix_mode_is_not_moved_to_database_mode(
    destination_config: DestinationTestConfiguration,
) -> None:
    dataset_name = "mode_switch_" + uniq_id()
    prefix_pipeline = destination_config.setup_pipeline(
        "mode_switch_prefix", dataset_name=dataset_name
    )
    assert_load_info(prefix_pipeline.run([{"id": 1}], table_name="items"))
    try:
        # a database for the same dataset would split its data
        with custom_environ({"DESTINATION__CLICKHOUSE__DATASET_MODE": "database"}):
            database_pipeline = destination_config.setup_pipeline(
                "mode_switch_database", dataset_name=dataset_name
            )
            with pytest.raises(PipelineStepFailed) as py_exc:
                database_pipeline.run([{"id": 2}], table_name="items")
        assert isinstance(py_exc.value.exception, DestinationTerminalException)
        assert 'stored with `dataset_mode="prefix"`' in str(py_exc.value.exception)
    finally:
        with prefix_pipeline.destination_client() as client:
            client.drop_storage()


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(
        default_staging_configs=True,
        subset=["clickhouse"],
        bucket_subset=[AWS_BUCKET],
        with_file_format="parquet",
    ),
    ids=lambda x: x.name,
)
def test_clickhouse_s3_extra_credentials_produces_valid_sql(
    destination_config: DestinationTestConfiguration,
) -> None:
    """Verify that s3_extra_credentials generates syntactically valid SQL for ClickHouse.

    Uses a fake role_arn with a real S3 bucket and staging config. ClickHouse Cloud
    parses the extra_credentials() clause and attempts to assume the role, resulting
    in a 403/access error from S3 — proving the SQL syntax is valid.

    Skipped on OSS ClickHouse (localhost) where extra_credentials is not supported.
    """
    # extra_credentials is a ClickHouse Cloud-only feature, skip on localhost (OSS)
    pipeline = destination_config.setup_pipeline(f"ch_extra_creds_{uniq_id()}", dev_mode=True)
    with pipeline.destination_client() as dest_client:
        if dest_client.config.credentials.host == "localhost":  # type: ignore[attr-defined]
            pytest.skip("extra_credentials is only supported on ClickHouse Cloud")

    # set a fake role_arn via env var so it's picked up during credential resolution
    fake_role = "arn:aws:iam::000000000000:role/fake-test-role"
    with custom_environ(
        {"DESTINATION__CREDENTIALS__S3_EXTRA_CREDENTIALS": f'{{"role_arn": "{fake_role}"}}'}
    ):
        pipeline = destination_config.setup_pipeline(f"ch_extra_creds_{uniq_id()}", dev_mode=True)

        @dlt.resource(name="test_items", write_disposition="append")
        def test_items() -> Iterator[TDataItem]:
            yield {"id": 1, "value": "test"}

        # the load must fail because the role_arn is fake, but the SQL must be parseable
        with pytest.raises(PipelineStepFailed) as exc_info:
            pipeline.run(
                test_items,
                **destination_config.run_kwargs,
                staging=destination_config.staging,
            )

    # ClickHouse parsed extra_credentials() and tried to read from S3 with the fake role.
    # A 403 / storage read error proves the SQL was accepted; a syntax error would not
    # reach the storage layer at all.
    error_msg = str(exc_info.value)
    assert (
        "403" in error_msg or "ReadFromObjectStorage" in error_msg
    ), f"Expected S3 access error (403) but got: {error_msg}"


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(
        default_sql_configs=True, default_staging_configs=True, subset=["clickhouse"]
    ),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize("table_engine_type", ["merge_tree", "replicated_merge_tree"])
@pytest.mark.parametrize(
    "write_disposition,primary_key,env,expected_rows,retried_rows",
    [
        ("append", "id", {}, 6, 6),
        ("append", "id", {"DESTINATION__CLICKHOUSE__EXACT_RETRIES": "false"}, 6, 9),
        ("merge", "id", {}, 3, 3),
        ("merge", None, {}, 6, 6),
        # the retry duplicates the staged rows and inserts all of them again
        ("merge", None, {"DESTINATION__CLICKHOUSE__EXACT_RETRIES": "false"}, 6, 12),
        ({"disposition": "merge", "strategy": "scd2"}, None, {}, 3, 3),
        ("replace", "id", {"DESTINATION__REPLACE_STRATEGY": "truncate-and-insert"}, 3, 3),
        ("replace", "id", {"DESTINATION__REPLACE_STRATEGY": "insert-from-staging"}, 3, 3),
    ],
    ids=[
        "append",
        "append-no-exact-retries",
        "merge",
        "merge-without-keys",
        "merge-without-keys-no-exact-retries",
        "scd2",
        "replace-truncate-and-insert",
        "replace-insert-from-staging",
    ],
)
def test_clickhouse_insert_deduplication(
    destination_config: DestinationTestConfiguration,
    table_engine_type: str,
    write_disposition: TWriteDispositionConfig,
    primary_key: Optional[str],
    env: Dict[str, str],
    expected_rows: int,
    retried_rows: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Loads the same data twice and retries all jobs of the second load. Both loads keep their
    rows. With `exact_retries`, the retry neither duplicates nor loses rows."""
    from dlt.common.libs.pyarrow import pyarrow as pa

    for name, value in env.items():
        monkeypatch.setenv(name, value)
    pipeline = _setup_deduplicating_pipeline(destination_config, table_engine_type, monkeypatch)

    @dlt.resource(write_disposition=write_disposition, primary_key=primary_key)
    def items() -> Iterator[Any]:
        rows = [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}, {"id": 3, "value": "c"}]
        if isinstance(write_disposition, dict):
            # scd2 needs the row hash that dlt adds to python rows
            yield rows
        else:
            # arrow tables carry no load id, so both loads insert the same blocks
            yield pa.Table.from_pylist(rows)

    try:
        for _ in range(2):
            load_info = pipeline.run(items, **destination_config.run_kwargs)
            assert_load_info(load_info)
        assert load_table_counts(pipeline, "items")["items"] == expected_rows

        load_id = load_info.loads_ids[-1]
        _rerun_completed_jobs(pipeline, destination_config, load_id)
        with pipeline.destination_client() as job_client:
            job_client.complete_load(load_id)
        table_counts = load_table_counts(pipeline, "items", "_dlt_loads")
        assert table_counts == {"items": retried_rows, "_dlt_loads": 2}
    finally:
        with pipeline.sql_client() as client:
            client.drop_dataset()


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["clickhouse"]),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize("table_engine_type", ["merge_tree", "replicated_merge_tree"])
@pytest.mark.parametrize(
    "write_disposition,expected_rows",
    [("merge", 3), ("append", 6)],
    ids=["merge", "append"],
)
def test_clickhouse_model_retry(
    destination_config: DestinationTestConfiguration,
    table_engine_type: str,
    write_disposition: TWriteDispositionConfig,
    expected_rows: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Loads a model twice and retries all jobs of the second load. The retry neither duplicates
    nor loses rows."""
    pipeline = _setup_deduplicating_pipeline(destination_config, table_engine_type, monkeypatch)

    try:
        pipeline.run(
            [{"id": 1, "value": "a"}, {"id": 2, "value": "b"}, {"id": 3, "value": "c"}],
            table_name="source_items",
            columns={"id": {"nullable": False}},
            **destination_config.run_kwargs,
        )
        dataset = pipeline.dataset()

        @dlt.resource(
            write_disposition=write_disposition, primary_key="id", _impl_cls=ModelResource
        )
        def items() -> Iterator[Any]:
            yield dataset["source_items"][["id", "value"]]

        for _ in range(2):
            load_info = pipeline.run(items(), loader_file_format="model")
            assert_load_info(load_info)
        assert load_table_counts(pipeline, "items")["items"] == expected_rows

        _rerun_completed_jobs(pipeline, destination_config, load_info.loads_ids[-1])
        assert load_table_counts(pipeline, "items")["items"] == expected_rows
        if write_disposition == "merge":
            # the retry duplicated the staged rows, but the merge deduplicates them by primary key
            with pipeline.sql_client() as client, client.with_staging_dataset():
                staged_rows = client.execute_sql(
                    f"SELECT count() FROM {client.make_qualified_table_name('items')}"
                )[0][0]
            assert staged_rows == 6
    finally:
        with pipeline.sql_client() as client:
            client.drop_dataset()


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["clickhouse"]),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize("table_engine_type", ["merge_tree", "replicated_merge_tree"])
def test_clickhouse_staging_optimized_retry(
    destination_config: DestinationTestConfiguration,
    table_engine_type: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retried staging-optimized replace keeps the data of its load."""
    from dlt.destinations.impl.clickhouse.clickhouse import CLONE_AS_MIN_VERSION

    monkeypatch.setenv("DESTINATION__REPLACE_STRATEGY", "staging-optimized")
    pipeline = _setup_deduplicating_pipeline(destination_config, table_engine_type, monkeypatch)
    with cast("ClickHouseSqlClient", pipeline.sql_client()) as ch_client:
        if ch_client.get_server_info().version < CLONE_AS_MIN_VERSION:
            pytest.skip("older servers swap the tables, so a retry restores the previous data")

    try:
        for values in (["a", "b", "c"], ["x", "y"]):
            load_info = pipeline.run(
                [{"id": idx, "value": value} for idx, value in enumerate(values)],
                table_name="items",
                write_disposition="replace",
                **destination_config.run_kwargs,
            )
            assert_load_info(load_info)

        _rerun_completed_jobs(pipeline, destination_config, load_info.loads_ids[-1])
        with pipeline.sql_client() as client:
            rows = client.execute_sql(
                f"SELECT value FROM {client.make_qualified_table_name('items')} ORDER BY value"
            )
        assert [row[0] for row in rows] == ["x", "y"]
    finally:
        with pipeline.sql_client() as client:
            client.drop_dataset()


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["clickhouse"]),
    ids=lambda x: x.name,
)
def test_clickhouse_merge_rejects_many_replicas(
    destination_config: DestinationTestConfiguration,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If the table of a merge has a second replica, the load fails before it starts."""
    pipeline = _setup_deduplicating_pipeline(
        destination_config, "replicated_merge_tree", monkeypatch
    )

    @dlt.resource(write_disposition="merge", primary_key="id")
    def items() -> Iterator[Any]:
        yield [{"id": 1, "value": "a"}]

    try:
        assert_load_info(pipeline.run(items, **destination_config.run_kwargs))
        with cast("ClickHouseSqlClient", pipeline.sql_client()) as client:
            database, table = client.make_qualified_table_name_path("items", quote=False)
            table_uuid, engine_full = client.execute_sql(
                "SELECT uuid, engine_full FROM system.tables WHERE database = %s AND name = %s",
                database,
                table,
            )[0]
            # keeps the Keeper path of the dlt table and the macros that `Replicated` requires
            engine = engine_full.replace("{uuid}", str(table_uuid)).replace(
                "'{replica}'", "'second_{replica}'"
            )
            with client.with_query_settings(
                {"database_replicated_allow_replicated_engine_arguments": 1}
            ):
                client.execute_sql(
                    f"CREATE TABLE {client.make_qualified_table_name('items_second_replica')} AS"
                    f" {client.make_qualified_table_name('items')} ENGINE = {engine}"
                )

        with pytest.raises(PipelineStepFailed) as py_exc:
            pipeline.run(items, **destination_config.run_kwargs)
        assert "more than one replica" in str(py_exc.value)
        assert load_table_counts(pipeline, "items")["items"] == 1
    finally:
        with pipeline.sql_client() as sql_client:
            sql_client.drop_dataset()


def _setup_deduplicating_pipeline(
    destination_config: DestinationTestConfiguration,
    table_engine_type: str,
    monkeypatch: pytest.MonkeyPatch,
) -> dlt.Pipeline:
    """Creates a pipeline whose tables deduplicate inserts. Replicated tables go to a local
    `Replicated` database."""
    pipeline = destination_config.setup_pipeline(f"ch_dedup_{uniq_id()}", dev_mode=True)
    if table_engine_type == "merge_tree":
        return pipeline

    credentials = cast(ClickHouseCredentials, pipeline.destination_client().config.credentials)
    if credentials.host != "localhost":
        pytest.skip("tables on ClickHouse Cloud are replicated already")
    replicated_database = f"{credentials.database}_replicated"
    with cast("ClickHouseSqlClient", pipeline.sql_client()) as client:
        # in `database` mode the database of the dataset does not exist yet
        with client.with_credentials_database():
            try:
                client.execute_sql("SELECT count() FROM system.zookeeper WHERE path = '/'")
            except Exception:
                pytest.skip("ClickHouse server runs without Keeper")
            # replicated tables without explicit Keeper paths need a `Replicated` database
            client.execute_sql(
                f"CREATE DATABASE IF NOT EXISTS {replicated_database} ENGINE ="
                f" Replicated('/clickhouse/databases/{replicated_database}', '{{shard}}',"
                " '{replica}')"
            )
    monkeypatch.setenv("DESTINATION__CLICKHOUSE__CREDENTIALS__DATABASE", replicated_database)
    monkeypatch.setenv("DESTINATION__CLICKHOUSE__TABLE_ENGINE_TYPE", table_engine_type)
    # in `database` mode, dlt creates the database of each dataset
    monkeypatch.setenv(
        "DESTINATION__CLICKHOUSE__DATABASE_ENGINE",
        "Replicated('/clickhouse/databases/{database}', '{shard}', '{replica}')",
    )
    return pipeline


def _rerun_completed_jobs(
    pipeline: dlt.Pipeline, destination_config: DestinationTestConfiguration, load_id: str
) -> None:
    """Retries the destination jobs of a load package, as if each job failed after its inserts
    committed."""
    client = pipeline.destination_client()
    staging_client = cast(WithStagingDataset, client)
    completed_jobs = pipeline.get_load_package_info(load_id).jobs["completed_jobs"]
    for job_info in sorted(completed_jobs, key=lambda j: j.job_file_info.file_format == "sql"):
        table_name = job_info.job_file_info.table_name
        if destination_config.staging and job_info.job_file_info.file_format not in (
            "reference",
            "sql",
        ):
            # the staging destination ran this job
            continue
        table = client.prepare_load_table(table_name)
        job = client.create_load_job(table, job_info.file_path, load_id)
        assert isinstance(job, RunnableLoadJob)
        job.set_run_vars(load_id=load_id, schema=client.schema, load_table=table)
        with (
            staging_client.with_staging_dataset()
            if staging_client.should_load_data_to_staging_dataset(table_name)
            else nullcontext()
        ):
            job.run_managed(client, None)
        assert job.state() == "completed", job.failed_message()
