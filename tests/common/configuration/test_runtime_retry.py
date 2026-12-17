"""Retry attempt metadata on `RuntimeConfiguration`."""

from typing import Any, Dict, Tuple

import pytest

import dlt
from dlt.common.configuration import (
    ConfigValueCannotBeCoercedException,
    resolve_configuration,
)
from dlt.common.configuration.container import Container
from dlt.common.configuration.specs.pluggable_run_context import PluggableRunContext
from dlt.common.configuration.specs.runtime_configuration import RuntimeConfiguration
from dlt.sources.helpers.requests.retry import Client
from dlt.sources.helpers.rest_client import RESTClient

from tests.common.configuration.utils import environment


def test_retry_defaults_when_unset(environment: Any) -> None:
    cfg = resolve_configuration(RuntimeConfiguration())
    assert (
        cfg.attempt,
        cfg.run_number,
        cfg.previous_attempt_run_id,
        cfg.max_retries,
    ) == (1, None, None, 0)


@pytest.mark.parametrize(
    "env,expected",
    [
        pytest.param(
            {
                "RUNTIME__ATTEMPT": "3",
                "RUNTIME__RUN_NUMBER": "42",
                "RUNTIME__PREVIOUS_ATTEMPT_RUN_ID": "r-2",
                "RUNTIME__MAX_RETRIES": "5",
            },
            (3, 42, "r-2", 5),
            id="all-set",
        ),
        pytest.param({"RUNTIME__ATTEMPT": "2"}, (2, None, None, 0), id="attempt-only"),
        pytest.param({"RUNTIME__RUN_NUMBER": "0"}, (1, 0, None, 0), id="run-number-zero"),
    ],
)
def test_retry_metadata_from_environment(
    environment: Any, env: Dict[str, str], expected: Tuple[Any, ...]
) -> None:
    environment.update(env)
    cfg = resolve_configuration(RuntimeConfiguration())
    assert (
        cfg.attempt,
        cfg.run_number,
        cfg.previous_attempt_run_id,
        cfg.max_retries,
    ) == expected


def test_current_run_context_reads_retry_metadata(environment: Any) -> None:
    environment["RUNTIME__ATTEMPT"] = "3"
    environment["RUNTIME__RUN_NUMBER"] = "42"
    environment["RUNTIME__PREVIOUS_ATTEMPT_RUN_ID"] = "r-2"
    environment["RUNTIME__MAX_RETRIES"] = "5"
    Container()[PluggableRunContext].reload_providers()
    runtime = dlt.current.run_context().runtime_config
    assert (
        runtime.attempt,
        runtime.run_number,
        runtime.previous_attempt_run_id,
        runtime.max_retries,
    ) == (3, 42, "r-2", 5)
    assert runtime.is_retry is True
    assert runtime.in_retry_chain is True


@pytest.mark.parametrize(
    "env",
    [
        pytest.param({"RUNTIME__ATTEMPT": ""}, id="attempt"),
        pytest.param({"RUNTIME__RUN_NUMBER": ""}, id="run-number"),
        pytest.param({"RUNTIME__PREVIOUS_ATTEMPT_RUN_ID": ""}, id="previous-attempt-run-id"),
        pytest.param({"RUNTIME__MAX_RETRIES": ""}, id="max-retries"),
        pytest.param(
            {
                "RUNTIME__ATTEMPT": "",
                "RUNTIME__RUN_NUMBER": "",
                "RUNTIME__PREVIOUS_ATTEMPT_RUN_ID": "",
                "RUNTIME__MAX_RETRIES": "",
            },
            id="all-empty",
        ),
    ],
)
def test_empty_retry_env_keeps_defaults(environment: Any, env: Dict[str, str]) -> None:
    environment.update(env)
    cfg = resolve_configuration(RuntimeConfiguration())
    assert (
        cfg.attempt,
        cfg.run_number,
        cfg.previous_attempt_run_id,
        cfg.max_retries,
    ) == (1, None, None, 0)


@pytest.mark.parametrize(
    "attempt,max_retries,is_retry,in_retry_chain",
    [
        pytest.param(1, 0, False, False, id="first-no-retries"),
        pytest.param(1, 3, False, True, id="first-with-retries"),
        pytest.param(2, 0, True, True, id="retry-no-budget"),
        pytest.param(2, 3, True, True, id="retry-with-budget"),
    ],
)
def test_retry_properties(
    attempt: int, max_retries: int, is_retry: bool, in_retry_chain: bool
) -> None:
    cfg = RuntimeConfiguration(attempt=attempt, max_retries=max_retries)
    assert cfg.is_retry is is_retry
    assert cfg.in_retry_chain is in_retry_chain


def test_retry_properties_are_not_config_fields(environment: Any) -> None:
    cfg = resolve_configuration(RuntimeConfiguration())
    assert "is_retry" not in dict(cfg)
    assert "in_retry_chain" not in dict(cfg)


@pytest.mark.parametrize(
    "env,field_name",
    [
        pytest.param({"RUNTIME__ATTEMPT": "abc"}, "attempt", id="attempt-abc"),
        pytest.param({"RUNTIME__ATTEMPT": "1.5"}, "attempt", id="attempt-float"),
        pytest.param({"RUNTIME__ATTEMPT": " "}, "attempt", id="attempt-blank"),
        pytest.param({"RUNTIME__RUN_NUMBER": "abc"}, "run_number", id="run-number-abc"),
        pytest.param({"RUNTIME__RUN_NUMBER": "1.5"}, "run_number", id="run-number-float"),
        pytest.param({"RUNTIME__MAX_RETRIES": "abc"}, "max_retries", id="max-retries-abc"),
        pytest.param({"RUNTIME__MAX_RETRIES": "1.5"}, "max_retries", id="max-retries-float"),
    ],
)
def test_malformed_retry_env_raises(environment: Any, env: Dict[str, str], field_name: str) -> None:
    environment.update(env)
    with pytest.raises(ConfigValueCannotBeCoercedException) as exc:
        resolve_configuration(RuntimeConfiguration())
    assert exc.value.field_name == field_name


@pytest.mark.parametrize(
    "env,expected_attempt,expected_max_retries",
    [
        pytest.param({"RUNTIME__ATTEMPT": "0"}, 1, 0, id="attempt-zero"),
        pytest.param({"RUNTIME__ATTEMPT": "-1"}, 1, 0, id="attempt-negative"),
        pytest.param({"RUNTIME__MAX_RETRIES": "-2"}, 1, 0, id="max-retries-negative"),
        pytest.param(
            {"RUNTIME__ATTEMPT": "2", "RUNTIME__MAX_RETRIES": "-2"},
            2,
            0,
            id="retry-with-negative-budget",
        ),
    ],
)
def test_retry_values_are_clamped(
    environment: Any,
    env: Dict[str, str],
    expected_attempt: int,
    expected_max_retries: int,
) -> None:
    environment.update(env)
    cfg = resolve_configuration(RuntimeConfiguration())
    assert cfg.attempt == expected_attempt
    assert cfg.max_retries == expected_max_retries


def test_empty_string_still_fails_other_int_fields(environment: Any) -> None:
    environment["RUNTIME__REQUEST_MAX_ATTEMPTS"] = ""
    with pytest.raises(ConfigValueCannotBeCoercedException) as exc:
        resolve_configuration(RuntimeConfiguration())
    assert exc.value.field_name == "request_max_attempts"


def test_empty_string_still_sets_other_optional_strings(environment: Any) -> None:
    environment["RUNTIME__PIPELINE_NAME"] = ""
    cfg = resolve_configuration(RuntimeConfiguration())
    assert cfg.pipeline_name == ""


@pytest.mark.parametrize(
    "env",
    [
        pytest.param({}, id="unset"),
        pytest.param(
            {
                "RUNTIME__ATTEMPT": "",
                "RUNTIME__RUN_NUMBER": "",
                "RUNTIME__PREVIOUS_ATTEMPT_RUN_ID": "",
                "RUNTIME__MAX_RETRIES": "",
            },
            id="empty",
        ),
        pytest.param(
            {"RUNTIME__ATTEMPT": "3", "RUNTIME__MAX_RETRIES": "4"},
            id="set",
        ),
    ],
)
def test_requests_client_keeps_http_retry_defaults(environment: Any, env: Dict[str, str]) -> None:
    environment.update(env)
    client = Client()
    assert client._retry_kwargs["max_attempts"] == 5
    assert client._retry_kwargs["max_delay"] == 300


def test_rest_client_reads_empty_retry_env_as_defaults(environment: Any) -> None:
    environment["RUNTIME__ATTEMPT"] = ""
    environment["RUNTIME__RUN_NUMBER"] = ""
    environment["RUNTIME__PREVIOUS_ATTEMPT_RUN_ID"] = ""
    environment["RUNTIME__MAX_RETRIES"] = ""
    client = RESTClient("https://example.invalid")
    assert (
        client._config.attempt,
        client._config.run_number,
        client._config.previous_attempt_run_id,
        client._config.max_retries,
    ) == (1, None, None, 0)
