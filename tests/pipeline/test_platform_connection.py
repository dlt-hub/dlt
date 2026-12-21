import os
from typing import Dict
from unittest.mock import patch

import pytest
import requests_mock

import dlt
from dlt.common.configuration import resolve_configuration
from dlt.common.configuration.specs import RuntimeConfiguration
from dlt.common.utils import uniq_id
from dlt.pipeline import platform
from dlt.pipeline.platform import _sync_schemas_to_platform

from tests.utils import capture_dlt_logger, start_test_telemetry, stop_telemetry

TRACE_URL_SUFFIX = "/trace"
STATE_URL_SUFFIX = "/state"


@pytest.mark.forked
@pytest.mark.parametrize(
    "use_single_dataset", [True, False], ids=["single-dataset", "dataset-per-schema"]
)
def test_platform_connection(use_single_dataset: bool) -> None:
    mock_platform_url = "http://platform.com/endpoint"
    os.environ["RUNTIME__DLTHUB_DSN"] = mock_platform_url
    # platform only; anon telemetry HTTP is not under test and can segfault on macOS after fork
    runtime_config = resolve_configuration(RuntimeConfiguration())
    runtime_config.dlthub_telemetry = False
    start_test_telemetry(runtime_config)

    trace_url = mock_platform_url + TRACE_URL_SUFFIX
    state_url = mock_platform_url + STATE_URL_SUFFIX

    # simple pipeline
    @dlt.source(name="first_source")
    def my_source():
        @dlt.resource(name="test_resource")
        def data():
            yield [1, 2, 3]

        return data()

    @dlt.source(name="second_source")
    def my_source_2():
        @dlt.resource(name="test_resource")
        def data():
            yield [1, 2, 3]

        return data()

    p = dlt.pipeline(
        destination="duckdb",
        pipeline_name="platform_test_pipeline",
        dataset_name="platform_test_dataset",
    )
    p.config.use_single_dataset = use_single_dataset

    with requests_mock.mock() as m:
        m.put(mock_platform_url, json={}, status_code=200)
        p.run([my_source(), my_source_2()])

        # this will flush all telemetry queues
        stop_telemetry()

        trace_result = None
        state_results = []

        # mock tracks all calls
        for call in m.request_history:
            if call.url == trace_url:
                assert not trace_result, "Multiple calls to trace endpoint"
                trace_result = call.json()

            if call.url == state_url:
                state_results.append(call.json())

        # basic check of trace result
        assert trace_result, "no trace"
        assert trace_result["pipeline_name"] == "platform_test_pipeline"
        # just extract, normalize and load steps. run step is not serialized to trace (it was just a copy of load)
        assert len(trace_result["steps"]) == 3
        assert trace_result["execution_context"]["library"]["name"] == "dlt"

        # basic check of state result
        assert state_results, "no state update"
        for state_result in state_results:
            assert state_result["pipeline_name"] == "platform_test_pipeline"
        # the last state holds all schemas
        assert {schema["name"] for schema in state_results[-1]["schemas"]} == {
            "first_source",
            "second_source",
        }
        if use_single_dataset:
            assert len(state_results) == 1
            assert state_results[0]["dataset_name"] == "platform_test_dataset"
            return

        # the first state that holds a schema names the dataset that stores it
        first_datasets: Dict[str, str] = {}
        for state_result in state_results:
            for schema in state_result["schemas"]:
                first_datasets.setdefault(schema["name"], state_result["dataset_name"])
        assert first_datasets == {
            "first_source": "platform_test_dataset",
            "second_source": "platform_test_dataset_second_source",
        }


def test_sync_schemas_by_job_datasets(caplog: pytest.LogCaptureFixture) -> None:
    """Schemas are synced with the datasets their jobs name, schemas the pipeline does not have
    are skipped"""
    p = dlt.pipeline(
        pipeline_name="platform_" + uniq_id(),
        destination="duckdb",
        dataset_name="platform_test_dataset",
        dev_mode=True,
    )
    info = p.run(dlt.resource([{"id": 1}], name="numbers"), schema=dlt.Schema("first_source"))
    job_metrics = info.metrics[info.loads_ids[0]][0]["job_metrics"]
    job = next(iter(job_metrics.values()))
    # jobs of an engine that writes many datasets, ie. dbt. failed jobs count too
    for job_id, state, dataset_name, schema_name in [
        ("engine_job", "completed", "engine_dataset", "first_source"),
        ("unknown_job", "completed", "engine_dataset", "unknown_schema"),
        ("failed_job", "failed", "failed_dataset", "first_source"),
        # the last state syncs all schemas of the pipeline with the dataset of the load
        ("own_dataset_job", "completed", info.dataset_name, "own_dataset_schema"),
    ]:
        job_metrics[job_id] = job._replace(
            job_id=job_id, state=state, dataset_name=dataset_name, schema_name=schema_name
        )

    with (
        patch.object(p.run_context.runtime_config, "dlthub_dsn", "http://platform.com/endpoint"),
        patch.object(platform, "send_payload") as send_payload,
        capture_dlt_logger(caplog),
    ):
        _sync_schemas_to_platform(p.last_trace, p)

    payloads = [
        (call.args[1]["dataset_name"], [schema["name"] for schema in call.args[1]["schemas"]])
        for call in send_payload.call_args_list
    ]
    # the last state is sent with the dataset of the load and all schemas
    assert payloads == [
        ("engine_dataset", ["first_source"]),
        ("failed_dataset", ["first_source"]),
        (info.dataset_name, ["first_source"]),
    ]
    assert "`unknown_schema` loaded to dataset `engine_dataset`" in caplog.text
    assert "own_dataset_schema" not in caplog.text
