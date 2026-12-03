from typing import Any, Callable, Dict, List, Tuple
import pytest
from botocore.exceptions import ClientError

import dlt
from dlt.common.configuration.specs.aws_credentials import AwsCredentials
from dlt.common.destination.exceptions import DestinationCapabilitiesException
from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.destination.utils import resolve_merge_strategy, resolve_replace_strategy
from dlt.common.schema.typing import (
    TLoaderMergeStrategy,
    TLoaderReplaceStrategy,
    TWriteDisposition,
)
from dlt.common.schema.utils import new_table, new_column
from dlt.common.storages.load_package import LoadJobInfo, LoadPackageInfo, TPackageJobState

from dlt.destinations.job_client_impl import SqlLoadJob
from dlt.extract.source import DltSource
from dlt.pipeline.exceptions import PipelineStepFailed

from tests.pipeline.utils import assert_load_info, load_table_counts, load_tables_to_dicts
from tests.load.utils import S3_TABLE_BUCKET_ARN, DestinationTestConfiguration

LOCAL_DESTINATIONS = ("duckdb", "ducklake", "postgres", "sqlalchemy", "filesystem")
"""Destinations that run without remote services, for tests that do not depend on the SQL dialect"""


class TableBucketTestClient:
    def __init__(
        self,
        credentials: AwsCredentials,
        table_bucket_arn: str = S3_TABLE_BUCKET_ARN,
    ):
        self.credentials = credentials
        self.table_bucket_arn = table_bucket_arn
        self.s3_tables_client = credentials._to_botocore_session().create_client("s3tables")

    def namespace_exists(self, namespace: str) -> bool:
        try:
            self.s3_tables_client.get_namespace(
                tableBucketARN=self.table_bucket_arn, namespace=namespace
            )
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "NotFoundException":
                return False
            else:
                raise

    def table_exists(self, namespace: str, name: str) -> bool:
        try:
            self.s3_tables_client.get_table(
                tableBucketARN=self.table_bucket_arn, namespace=namespace, name=name
            )
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "NotFoundException":
                return False
            else:
                raise


def get_load_package_jobs(
    package: LoadPackageInfo, state: TPackageJobState, table_name: str, file_format: str = ""
) -> List[LoadJobInfo]:
    completed_jobs = package.jobs[state]
    return [
        job
        for job in completed_jobs
        if job.job_file_info.table_name == table_name and job.file_path.endswith(file_format)
    ]


def get_sample_table(
    destination_config: DestinationTestConfiguration, write_disposition: TWriteDisposition
) -> PreparedTableSchema:
    """Returns a sample table created according to destination config used ie. to infer expected merge strategy"""
    return new_table(  # type: ignore[return-value]
        "sample_table",
        write_disposition=write_disposition,
        resource="sample_table",
        table_format=destination_config.table_format,
        file_format=destination_config.file_format,
        columns=[new_column("col1", "bigint")],
    )


def skip_if_unsupported_replace_strategy(
    destination_config: DestinationTestConfiguration, replace_strategy: TLoaderReplaceStrategy
):
    """Skip test if destination does not support the given replace strategy."""

    if not resolve_replace_strategy(
        get_sample_table(destination_config, "replace"),
        replace_strategy,
        destination_config.raw_capabilities(),
    ):
        pytest.skip(
            f"Destination {destination_config.name} does not support the replace strategy"
            f" {replace_strategy}"
        )


def skip_if_unsupported_merge_strategy(
    destination_config: DestinationTestConfiguration,
    merge_strategy: TLoaderMergeStrategy,
) -> None:
    sample_table = get_sample_table(destination_config, "merge")
    sample_table["x-merge-strategy"] = merge_strategy  # type: ignore[typeddict-unknown-key]
    try:
        resolve_merge_strategy(
            {"sample_table": sample_table},
            sample_table,
            destination_config.raw_capabilities(),
            is_prepared=False,
        )
    except DestinationCapabilitiesException:
        pytest.skip(
            f"`{merge_strategy}` merge strategy not supported for `{destination_config.name}`"
            " destination."
        )
    if merge_strategy == "delete-insert" and destination_config.table_format == "delta":
        # see `test_delta_delete_insert_destination_scope`
        pytest.skip("Delta `delete-insert` replaces only a destination scope, it has no key match.")


def versioned_items(version: int, nested: bool) -> List[Dict[str, Any]]:
    if nested:
        return [{"id": i, "version": version, "items": [{"n": 0}, {"n": 1}]} for i in range(3)]
    return [{"id": i, "version": version} for i in range(3)]


def assert_failed_followup_job_rolls_back(
    destination_config: DestinationTestConfiguration,
    hints: Dict[str, Any],
    nested: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails the follow-up job of a second load after all of its statements ran and checks that
    the root and nested tables keep the first load."""
    if destination_config.raw_capabilities().supports_transactions is False:
        pytest.skip("destination does not support transactions")
    # the failed job is not retried
    monkeypatch.setenv("LOAD__RAISE_ON_MAX_RETRIES", "1")

    p = destination_config.setup_pipeline("followup_rollback", dev_mode=True)
    items = dlt.resource(versioned_items(1, nested), name="items_table", **hints)
    assert_load_info(p.run(items, **destination_config.run_kwargs))

    split_fragments = SqlLoadJob._split_fragments

    def _split_fragments_and_fail(self: SqlLoadJob, sql: str) -> List[str]:
        return split_fragments(self, sql) + ["SELECT CAST('x' AS BIGINT)"]

    monkeypatch.setattr(SqlLoadJob, "_split_fragments", _split_fragments_and_fail)
    items = dlt.resource(versioned_items(2, nested), name="items_table", **hints)
    with pytest.raises(PipelineStepFailed):
        p.run(items, **destination_config.run_kwargs)

    rows = load_tables_to_dicts(p, "items_table").get("items_table", [])
    assert sorted((row["id"], row["version"]) for row in rows) == [(0, 1), (1, 1), (2, 1)]
    if nested:
        assert load_table_counts(p, "items_table__items") == {"items_table__items": 6}


def simple_nested_source() -> DltSource:
    data = ["a", ["a", "b", "c"], ["a", "b", "c"]]

    def d():
        yield data

    @dlt.source(name="nested")
    def _data():
        return dlt.resource(d(), name="lists", write_disposition="append")

    return _data()


def simple_nested_pipeline(
    destination_config: DestinationTestConfiguration, dataset_name: str, dev_mode: bool
) -> Tuple[dlt.Pipeline, Callable[[], DltSource]]:
    p = dlt.pipeline(
        pipeline_name=f"pipeline_{dataset_name}",
        dev_mode=dev_mode,
        destination=destination_config.destination_factory(),
        staging=destination_config.staging,
        dataset_name=dataset_name,
    )
    return p, simple_nested_source
