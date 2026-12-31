from typing import cast

import pytest

from dlt.common.configuration.specs import AwsCredentials
from dlt.common.typing import StrAny
from dlt.common.utils import digest128
from dlt.destinations.impl.athena.configuration import (
    AthenaClientConfiguration,
    DEFAULT_AWS_DATA_CATALOG,
)

from tests.load.utils import S3_TABLES_CATALOG, cm_yield_client


@pytest.mark.parametrize(
    "config,expected_fingerprint",
    [
        # even an empty config resolves to the default catalog, so the fingerprint is never empty
        pytest.param(
            AthenaClientConfiguration(),
            digest128(DEFAULT_AWS_DATA_CATALOG),
            id="default_catalog_no_region",
        ),
        pytest.param(
            AthenaClientConfiguration(credentials=AwsCredentials(region_name="us-west-2")),
            digest128(f"us-west-2/{DEFAULT_AWS_DATA_CATALOG}"),
            id="default_catalog",
        ),
        pytest.param(
            AthenaClientConfiguration(
                credentials=AwsCredentials(region_name="us-west-2"),
                aws_data_catalog="custom_catalog",
            ),
            digest128("us-west-2/custom_catalog"),
            id="custom_catalog",
        ),
    ],
)
def test_athena_fingerprint(config: AthenaClientConfiguration, expected_fingerprint: str) -> None:
    assert config.fingerprint() == expected_fingerprint


def test_s3_tables_naming_convention_setting() -> None:
    # naming convention should be adjusted to `s3_tables` when using S3 Tables Catalog
    config = {"aws_data_catalog": S3_TABLES_CATALOG}
    with cm_yield_client("athena", "dummy_dataset", config) as client:
        assert client.capabilities.naming_convention == "s3_tables"


def test_catalog_name() -> None:
    # use defaults for both aws_data_catalog and staging_aws_data_catalog
    config: StrAny = {}
    with cm_yield_client("athena", "dummy_dataset", config) as client:
        assert client.sql_client.catalog_name(quote=False) == DEFAULT_AWS_DATA_CATALOG
        with client.sql_client.with_staging_dataset():
            assert client.sql_client.catalog_name(quote=False) == DEFAULT_AWS_DATA_CATALOG

    # set aws_data_catalog to S3 Tables Catalog
    config = {"aws_data_catalog": S3_TABLES_CATALOG}
    with cm_yield_client("athena", "dummy_dataset", config) as client:
        assert client.sql_client.catalog_name(quote=False) == S3_TABLES_CATALOG
        with client.sql_client.with_staging_dataset():
            # staging catalog cannot be S3 Tables Catalog, should fallback to default
            assert client.sql_client.catalog_name(quote=False) == DEFAULT_AWS_DATA_CATALOG

    # set aws_data_catalog to non-S3 Tables Catalog
    config = {"aws_data_catalog": "dummycatalog"}
    with cm_yield_client("athena", "dummy_dataset", config) as client:
        assert client.sql_client.catalog_name(quote=False) == "dummycatalog"
        with client.sql_client.with_staging_dataset():
            assert client.sql_client.catalog_name(quote=False) == "dummycatalog"

    # set staging_aws_data_catalog to non-S3 Tables Catalog
    config = {"staging_aws_data_catalog": "dummycatalog"}
    with cm_yield_client("athena", "dummy_dataset", config) as client:
        assert client.sql_client.catalog_name(quote=False) == DEFAULT_AWS_DATA_CATALOG
        with client.sql_client.with_staging_dataset():
            assert client.sql_client.catalog_name(quote=False) == "dummycatalog"


def test_query_result_bucket_optional() -> None:
    # query_result_bucket is Optional[str] so it should be resolved even when None.
    # this enables users with Athena managed query results to omit it.
    # see: https://github.com/dlt-hub/dlt/issues/3565
    hints = AthenaClientConfiguration.get_resolvable_fields()
    # None must be accepted as resolved for optional fields
    assert AthenaClientConfiguration.is_field_resolved(None, hints["query_result_bucket"])
    # query_result_bucket maps to pyathena's s3_staging_dir in to_connector_params().
    # when None, pyathena omits OutputLocation from the StartQueryExecution request,
    # which is required for workgroups with managed query results.
    with cm_yield_client("athena", "dummy_dataset") as client:
        athena_config = cast(AthenaClientConfiguration, client.config)
        athena_config.query_result_bucket = None
        connector_params = athena_config.to_connector_params()
        assert connector_params["s3_staging_dir"] is None


def _make_mock_athena_client(
    staging_bucket_url: str,
    table_bucket_url: str = None,
    force_iceberg: bool = True,
):
    from unittest.mock import MagicMock
    from dlt.common.schema import Schema
    from dlt.common.storages.configuration import FilesystemConfiguration
    from dlt.destinations.impl.athena.athena import AthenaClient
    from dlt.destinations.impl.athena.factory import athena as athena_factory

    config = AthenaClientConfiguration(
        force_iceberg=force_iceberg,
        table_bucket_url=table_bucket_url,
        staging_config=FilesystemConfiguration(bucket_url=staging_bucket_url),
    )
    config.dataset_name = "test_dataset"
    caps = athena_factory().capabilities(config)
    schema = Schema("test_schema")
    schema.update_table(
        {
            "name": "events",
            "write_disposition": "append",
            "columns": {
                "id": {"name": "id", "data_type": "bigint", "nullable": False},
            },
        }
    )
    client = AthenaClient.__new__(AthenaClient)
    client.config = config
    client.capabilities = caps
    client.schema = schema
    client.in_staging_dataset_mode = False
    client.table_prefix_layout = "{table_name}"
    client.sql_client = MagicMock()
    client.sql_client.dataset_name = "test_dataset"
    client.sql_client.make_qualified_ddl_table_name.side_effect = (
        lambda name: f'"test_dataset"."{name}"'
    )
    client.type_mapper = caps.get_type_mapper()
    client.sql_client.escape_column_name.side_effect = lambda name: f'"{name}"'
    client.sql_client.escape_ddl_identifier.side_effect = lambda name: f'"{name}"'
    return client


def test_table_bucket_url_optional() -> None:
    hints = AthenaClientConfiguration.get_resolvable_fields()
    assert "table_bucket_url" in hints
    assert AthenaClientConfiguration.is_field_resolved(None, hints["table_bucket_url"])
    assert AthenaClientConfiguration().table_bucket_url is None


@pytest.mark.parametrize(
    "table_bucket_url",
    [
        "s3://datalake/source_system/output",
        "s3://datalake/source_system/output/",
    ],
)
def test_table_bucket_url_used_for_iceberg_but_not_staging_external_table(
    table_bucket_url: str,
) -> None:
    staging_bucket = "s3://datalake/source_system/private"
    client = _make_mock_athena_client(
        staging_bucket_url=staging_bucket,
        table_bucket_url=table_bucket_url,
        force_iceberg=True,
    )
    new_cols = [{"name": "id", "data_type": "bigint", "nullable": False}]

    iceberg_sql = client._get_table_update_sql("events", new_cols, generate_alter=False)[0]
    assert "LOCATION 's3://datalake/source_system/output/test_dataset/events'" in iceberg_sql
    assert staging_bucket not in iceberg_sql

    # External staging tables must continue using staging_config.bucket_url
    client.in_staging_dataset_mode = True
    staging_sql = client._get_table_update_sql("events", new_cols, generate_alter=False)[0]
    assert "CREATE EXTERNAL TABLE" in staging_sql
    assert "LOCATION 's3://datalake/source_system/private/test_dataset/events'" in staging_sql
    assert "s3://datalake/source_system/output" not in staging_sql


def test_table_bucket_url_defaults_to_staging_bucket() -> None:
    staging_bucket = "s3://datalake/source_system/private"
    client = _make_mock_athena_client(
        staging_bucket_url=staging_bucket,
        table_bucket_url=None,
        force_iceberg=True,
    )
    new_cols = [{"name": "id", "data_type": "bigint", "nullable": False}]

    iceberg_sql = client._get_table_update_sql("events", new_cols, generate_alter=False)[0]
    assert "LOCATION 's3://datalake/source_system/private/test_dataset/events'" in iceberg_sql
