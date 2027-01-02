"""Tests for checking run arguments against a job definition."""

import enum
import json
from datetime import date, datetime, time  # noqa: I251
from decimal import Decimal  # noqa: I251
from typing import Any, Dict, List, Literal, Optional, Tuple, Union, cast

import pytest

import dlt
from dlt.common.configuration.exceptions import ConfigValueCannotBeCoercedException
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.common.typing import TSecretStrValue

from dlt._workspace.deployment.decorators import job
from dlt._workspace.deployment.launchers._launcher import set_config_env_vars
from dlt._workspace.deployment.reflection import validate_job_inputs
from dlt._workspace.deployment.typing import TJobDefinition


class Color(enum.Enum):
    RED = "red"


@job
def load_tables(
    start_date: str = dlt.config.value,
    days: int = 7,
    full: bool = False,
    ratio: float = 1.0,
    price: Optional[Decimal] = None,
    since: Optional[datetime] = None,
    day: Optional[date] = None,
    at: Optional[time] = None,
    raw: Optional[bytes] = None,
    tables: List[str] = ["customers"],  # noqa: B006
    nums: Optional[List[int]] = None,
    pair: Optional[Tuple[str, ...]] = None,
    options: Optional[Dict[str, Any]] = None,
    env: Literal["dev", "prod"] = "dev",
    mode: Optional[Literal["drop_data", "drop_sources"]] = None,
    level: Literal[1, 2] = 1,
    color: Optional[Color] = None,
    limit: Optional[Union[int, str]] = None,
    source: Optional[Union[str, ConnectionStringCredentials]] = None,
    anything: Any = None,
    token: TSecretStrValue = dlt.secrets.value,
    credentials: Optional[ConnectionStringCredentials] = None,
):
    return None


def get_load_tables_definition() -> TJobDefinition:
    # the runtime reads the definition from a JSON manifest
    return cast(TJobDefinition, json.loads(json.dumps(load_tables.to_job_definition())))


@pytest.mark.parametrize(
    "name,value,expected",
    [
        pytest.param("days", "7", None, id="int"),
        pytest.param("days", 7, None, id="int-not-text"),
        pytest.param("days", "abc", "must be int", id="int-text"),
        pytest.param("days", "1.5", "must be int", id="int-fraction"),
        pytest.param("days", "", "must be int", id="int-empty"),
        pytest.param("start_date", 7, None, id="str-number"),
        pytest.param("full", "true", None, id="bool"),
        pytest.param("full", "maybe", "must be bool", id="bool-unknown-word"),
        pytest.param("ratio", "0.5", None, id="float"),
        pytest.param("ratio", "half", "must be float", id="float-text"),
        pytest.param("price", "1.10", None, id="decimal"),
        pytest.param("price", "cheap", "must be Decimal", id="decimal-text"),
        pytest.param("since", "2026-01-01", None, id="datetime"),
        pytest.param("since", "notadate", "must be datetime", id="datetime-text"),
        pytest.param("day", "2026-01-01", None, id="date"),
        pytest.param("day", "2026-13-01", "must be date", id="date-month-13"),
        pytest.param("at", "10:00", None, id="time"),
        pytest.param("at", "noon", "must be time", id="time-text"),
        pytest.param("raw", "YWI=", None, id="bytes"),
        pytest.param("raw", "?", "must be bytes", id="bytes-not-base64"),
        pytest.param("tables", '["a"]', None, id="list"),
        pytest.param("tables", ["a"], None, id="list-not-text"),
        pytest.param("tables", "a", "must be list", id="list-text"),
        pytest.param("pair", "('a', 'b')", None, id="tuple"),
        pytest.param("pair", " ('a',)", None, id="tuple-leading-space"),
        pytest.param("options", '{"a": 1}', None, id="dict"),
        pytest.param("options", "[1]", "must be dict", id="dict-list"),
        pytest.param("env", "prod", None, id="literal"),
        pytest.param("env", "bogus", "must be one of ('dev', 'prod')", id="literal-unknown"),
        pytest.param("mode", "drop_data", None, id="optional-literal"),
        pytest.param(
            "mode",
            "bogus",
            "must be one of ('drop_data', 'drop_sources')",
            id="optional-literal-unknown",
        ),
        pytest.param("level", "2", None, id="int-literal"),
        pytest.param("level", "3", "must be one of (1, 2)", id="int-literal-unknown"),
        pytest.param("limit", "5", None, id="union-first-type"),
        pytest.param("limit", "abc", "must be int", id="union-second-type"),
        pytest.param("source", "duckdb:///x.db", None, id="union-with-credentials"),
        pytest.param("anything", "x", None, id="any"),
        pytest.param("credentials", "duckdb:///x.db", None, id="credentials"),
    ],
)
def test_validation_agrees_with_the_run(name: str, value: Any, expected: Optional[str]) -> None:
    errors = validate_job_inputs(get_load_tables_definition(), {name: value})
    assert errors == ([(name, expected)] if expected else [])

    set_config_env_vars((), {"start_date": "x", "token": "t", name: value})
    if expected:
        with pytest.raises(ConfigValueCannotBeCoercedException):
            load_tables()
    else:
        load_tables()


def test_enum_values_are_checked() -> None:
    """A run passes an unknown enum value on to the function."""
    job_def = get_load_tables_definition()
    assert validate_job_inputs(job_def, {"color": "red"}) == []
    assert validate_job_inputs(job_def, {"color": "blue"}) == [("color", "must be one of ('red',)")]


def test_all_errors_are_reported() -> None:
    errors = validate_job_inputs(
        get_load_tables_definition(), {"days": "abc", "full": "true", "nums": "x"}
    )
    assert [error.name for error in errors] == ["days", "nums"]


def test_ignored_arguments() -> None:
    job_def = get_load_tables_definition()
    # missing or unset
    assert validate_job_inputs(job_def, {}) == []
    assert validate_job_inputs(job_def, {"days": None}) == []
    # unknown names, launcher settings and sections
    config = {"bogus": "1", "agent.instructions": "x", "agent": {"verbosity": 2}}
    assert validate_job_inputs(job_def, config) == []
    assert validate_job_inputs(job_def, {"credentials.host": "x"}) == []
    assert validate_job_inputs(job_def, {"credentials": {"host": "x"}}) == []

    # older definitions have no `inputs`
    del job_def["inputs"]
    assert validate_job_inputs(job_def, {"days": "abc"}) == []


@pytest.mark.parametrize(
    "schema,value,is_valid",
    [
        pytest.param({"type": ["string", "null"]}, "hello", True, id="nullable-string"),
        pytest.param({"type": "number", "enum": [1, 2.5]}, "2.5", True, id="mixed-number-enum"),
        pytest.param({"type": "string", "enum": [None, "a"]}, "a", True, id="nullable-enum"),
        pytest.param({"type": "string", "enum": [None, "a"]}, "b", False, id="nullable-enum-other"),
    ],
)
def test_agent_definition_schemas(schema: Dict[str, Any], value: str, is_valid: bool) -> None:
    """Inputs in `AGENT.md` are written by hand and use forms dlt does not generate."""
    job_def = get_load_tables_definition()
    job_def["inputs"] = {"type": "object", "properties": {"arg": schema}}
    assert (validate_job_inputs(job_def, {"arg": value}) == []) is is_valid


def test_agent_definition_union_takes_any_value() -> None:
    job_def = get_load_tables_definition()
    job_def["agent"] = {"name": "inspector"}  # type: ignore[typeddict-item]
    assert validate_job_inputs(job_def, {"limit": "abc"}) == []
    assert validate_job_inputs(job_def, {"days": "abc"}) == [("days", "must be int")]
