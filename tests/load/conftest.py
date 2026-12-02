import os
from typing import Iterator, List

import pytest

from dlt.destinations.job_impl import ReferenceFollowupJobRequest

from tests.load.utils import (
    ALL_BUCKETS,
    DEFAULT_BUCKETS,
    WITH_GDRIVE_BUCKETS,
    drop_pipeline,
    empty_schema,
)
from tests.utils import (
    preserve_environ,
    auto_test_run_context,
    autouse_test_storage,
)


@pytest.fixture(scope="function", params=DEFAULT_BUCKETS)
def default_buckets_env(request) -> Iterator[str]:
    """Parametrized fixture to configure filesystem destination bucket in env for each test bucket"""
    os.environ["DESTINATION__FILESYSTEM__BUCKET_URL"] = request.param
    yield request.param


# temporary solution to include gdrive bucket in tests,
# while gdrive is not working as a destination
@pytest.fixture(scope="function", params=WITH_GDRIVE_BUCKETS)
def with_gdrive_buckets_env(request) -> Iterator[str]:
    """
    The alternative fixture to the `default_buckets_env`, but
    it also includes a Google Drive bucket.
    """
    os.environ["DESTINATION__FILESYSTEM__BUCKET_URL"] = request.param
    yield request.param


@pytest.fixture(scope="function", params=ALL_BUCKETS)
def all_buckets_env(request) -> Iterator[str]:
    if isinstance(request.param, dict):
        bucket_url = request.param["bucket_url"]
        # R2 bucket needs to override all credentials
        for key, value in request.param["credentials"].items():
            os.environ[f"DESTINATION__FILESYSTEM__CREDENTIALS__{key.upper()}"] = value
    else:
        bucket_url = request.param
    os.environ["DESTINATION__FILESYSTEM__BUCKET_URL"] = bucket_url
    yield bucket_url


@pytest.fixture
def narrowest_load_file_first(monkeypatch: pytest.MonkeyPatch) -> None:
    """Makes reference followup jobs list their parquet files from the fewest to the most columns."""
    import pyarrow.parquet as pq

    resolve_references = ReferenceFollowupJobRequest.resolve_references

    def _narrowest_first(file_path: str) -> List[str]:
        return sorted(resolve_references(file_path), key=lambda p: len(pq.read_schema(p).names))

    monkeypatch.setattr(
        ReferenceFollowupJobRequest, "resolve_references", staticmethod(_narrowest_first)
    )
