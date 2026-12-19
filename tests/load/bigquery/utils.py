from datetime import datetime  # noqa: I251
from typing import Any, Dict, Optional
from unittest.mock import MagicMock

import google.cloud.bigquery as google_bigquery  # noqa: I250

from dlt.common.configuration.specs import GcpServiceAccountCredentials
from dlt.common.destination.client import DestinationClientStagingConfiguration
from dlt.common.schema import Schema
from dlt.common.utils import uniq_id
from dlt.destinations import bigquery
from dlt.destinations.impl.bigquery.bigquery import BigQueryClient
from dlt.destinations.impl.bigquery.configuration import BigQueryClientConfiguration
from dlt.destinations.impl.bigquery.job_utils import make_label_value


def make_offline_client(
    *, enable_atomic_replace: bool = True, staging_bucket: Optional[str] = "gs://bucket/path"
) -> BigQueryClient:
    creds = GcpServiceAccountCredentials()
    creds.project_id = "test_project_id"
    config = BigQueryClientConfiguration(credentials=creds)._bind_dataset_name(
        dataset_name=f"test_{uniq_id()}"
    )
    client = bigquery().client(Schema("test"), config)
    client.config.enable_atomic_replace = enable_atomic_replace
    if staging_bucket is not None:
        client.config.staging_config = DestinationClientStagingConfiguration(
            bucket_url=staging_bucket
        )
    return client


def mock_connection(client: BigQueryClient) -> MagicMock:
    conn = MagicMock()
    client.sql_client._client = conn
    return conn


def make_bq_load_job(
    client: BigQueryClient,
    job_id: str,
    state: str = "DONE",
    error_result: Dict[str, Any] = None,
    table_name: str = "items",
    load_id: Optional[str] = None,
    created: Optional[datetime] = None,
) -> MagicMock:
    """Returns a mocked BigQuery load job. Without `load_id` the job has no labels, as jobs
    created by older dlt versions.
    """
    return MagicMock(
        spec=google_bigquery.LoadJob,
        job_id=job_id,
        state=state,
        error_result=error_result,
        created=created,
        destination=google_bigquery.TableReference.from_string(
            client.sql_client.make_qualified_table_name(table_name, quote=False)
        ),
        labels={} if load_id is None else {"dlt_load_id": make_label_value(load_id)},
    )
