"""Ids, labels and lookups of BigQuery load jobs"""

import contextlib
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional

import google.cloud.bigquery as bigquery  # noqa: I250
from google.api_core import exceptions as api_core_exceptions
from google.api_core.retry import Retry

from dlt.common import logger
from dlt.common.normalizers.naming import NamingConvention
from dlt.common.storages.load_storage import ParsedLoadJobFileName
from dlt.destinations.exceptions import DatabaseTransientException
from dlt.destinations.impl.bigquery.sql_client import BigQuerySqlClient

RE_INVALID_JOB_ID_CHARS = re.compile(r"[^A-Za-z0-9_-]")
RE_INVALID_LABEL_CHARS = re.compile(r"[^a-z0-9_-]")
MAX_LABEL_LENGTH = 63
# job ids are unique per project and kept for about 6 months
JOB_ID_COLLISION_PROB = 1e-9
# load ids come from the clock of the loading machine, job creation times from BigQuery
MAX_CLOCK_SKEW = timedelta(minutes=10)


def get_job_id_from_file_path(file_path: str) -> str:
    """Returns BigQuery job id of a job file: its name with `.` replaced by `_`. Names with
    characters not allowed in job ids are sanitized and tagged.
    """
    file_name = os.path.basename(file_path)
    job_id = file_name.replace(".", "_")
    if RE_INVALID_JOB_ID_CHARS.search(job_id):
        # tag over the original name, sanitized names of different tables may be equal
        tag = NamingConvention._compute_tag(file_name, JOB_ID_COLLISION_PROB)
        job_id = f"{RE_INVALID_JOB_ID_CHARS.sub('_', job_id)}_{tag}"
    return job_id


def make_label_value(value: str) -> str:
    """Returns `value` with characters not allowed in BigQuery label values replaced by `_`."""
    return RE_INVALID_LABEL_CHARS.sub("_", value.lower())[:MAX_LABEL_LENGTH]


def make_load_job_labels(load_id: str, file_path: str) -> Dict[str, str]:
    """Returns labels that link a BigQuery load job to its load package and job file."""
    return {
        "dlt_load_id": make_label_value(load_id),
        "dlt_file_id": make_label_value(ParsedLoadJobFileName.parse(file_path).file_id),
    }


def is_load_job_succeeded(bq_load_job: bigquery.LoadJob) -> bool:
    return bq_load_job.state == "DONE" and bq_load_job.error_result is None


def is_load_job_of_package(bq_load_job: bigquery.LoadJob, load_id: str) -> bool:
    """Tells if `bq_load_job` was created for the load package `load_id`."""
    if "dlt_load_id" in bq_load_job.labels:
        return bool(bq_load_job.labels["dlt_load_id"] == make_label_value(load_id))
    # jobs created by older dlt versions have no labels. a job created before the package
    # belongs to another package with a colliding job id
    with contextlib.suppress(ValueError):
        package_created_at = datetime.fromtimestamp(float(load_id), timezone.utc)
        if (
            bq_load_job.created is not None
            and bq_load_job.created < package_created_at - MAX_CLOCK_SKEW
        ):
            return False
    return True


def find_load_job(
    client: bigquery.Client,
    job_id: str,
    qualified_table_name: str,
    load_id: str,
    retry: Retry,
    timeout: float,
) -> Optional[bigquery.LoadJob]:
    """Returns the BigQuery job `job_id` if it exists and loads `qualified_table_name` in
    `load_id`, otherwise `None`.
    """
    try:
        bq_job = client.get_job(job_id, retry=retry, timeout=timeout)
    except api_core_exceptions.NotFound:
        return None
    except api_core_exceptions.Forbidden as forbidden_ex:
        # jobs of other users in the project may not be accessible. other 403 errors,
        # ie. exceeded quotas, say nothing about the job
        if BigQuerySqlClient._get_reason_from_errors(forbidden_ex) == "accessDenied":
            return None
        raise DatabaseTransientException(forbidden_ex) from forbidden_ex
    destination = bigquery.TableReference.from_string(qualified_table_name)
    if (
        isinstance(bq_job, bigquery.LoadJob)
        and bq_job.destination == destination
        and is_load_job_of_package(bq_job, load_id)
    ):
        return bq_job
    logger.warning(
        f"BigQuery job `{job_id}` does not load `{destination}` in load `{load_id}` and is ignored"
    )
    return None


def find_load_job_of_earlier_attempt(
    client: bigquery.Client,
    file_path: str,
    qualified_table_name: str,
    load_id: str,
    retry: Retry,
    timeout: float,
) -> Optional[bigquery.LoadJob]:
    """Returns the BigQuery load job of the newest earlier attempt of the job file at
    `file_path`, or `None` if no earlier attempt created one.
    """
    parsed_file_name = ParsedLoadJobFileName.parse(file_path)
    # earlier attempts only, newest first: a newer attempt starts a job only if older jobs
    # failed. attempts that failed before reaching BigQuery have no job and are skipped
    for retry_count in range(parsed_file_name.retry_count - 1, -1, -1):
        job_id = get_job_id_from_file_path(
            parsed_file_name._replace(retry_count=retry_count).file_name()
        )
        bq_load_job = find_load_job(
            client, job_id, qualified_table_name, load_id, retry=retry, timeout=timeout
        )
        if bq_load_job is not None:
            return bq_load_job
    return None
