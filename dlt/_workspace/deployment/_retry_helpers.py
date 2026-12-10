import math
from typing import Any, Dict, Mapping, Union, cast

from dlt.common.time import parse_period_seconds

from dlt._workspace.deployment.typing import TRetrySpec

DEFAULT_RETRY_INITIAL_DELAY = 30
DEFAULT_RETRY_BACKOFF = 2.0
DEFAULT_RETRY_MAX_DELAY = 3600
DEFAULT_RETRY_JITTER = True
MAX_JOB_RETRIES = 10

_RETRY_FIELDS = frozenset({"max_retries", "initial_delay", "backoff", "max_delay", "jitter"})
_MAX_RETRIES_MESSAGE = f"max_retries must be an integer from 0 to {MAX_JOB_RETRIES}."
_JITTER_WORDS = frozenset({"true", "false"})


def _check_max_retries(value: Any) -> None:
    if isinstance(value, str):
        if not value.isascii() or not value.isdigit():
            raise ValueError(_MAX_RETRIES_MESSAGE)
        number = int(value)
    elif isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(_MAX_RETRIES_MESSAGE)
    else:
        number = value
    if not 0 <= number <= MAX_JOB_RETRIES:
        raise ValueError(_MAX_RETRIES_MESSAGE)


def _check_delay(name: str, value: Any) -> None:
    if isinstance(value, str):
        try:
            seconds = parse_period_seconds(value)
        except (ValueError, OverflowError):
            raise ValueError(f"{name} {value!r} is not a period.") from None
    elif isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} {value!r} is not a period.")
    else:
        seconds = float(value)
    if not math.isfinite(seconds):
        raise ValueError(f"{name} must be a finite number.")
    if seconds <= 0:
        raise ValueError(f"{name} must be greater than zero.")


def _check_backoff(value: Any) -> None:
    if isinstance(value, str):
        try:
            number = float(value)
        except (ValueError, OverflowError):
            raise ValueError(f"backoff {value!r} must be a number.") from None
    elif isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"backoff {value!r} must be a number.")
    else:
        number = float(value)
    if not math.isfinite(number):
        raise ValueError("backoff must be a finite number.")
    if number < 1:
        raise ValueError("backoff must be at least 1.")
    if number > 100:
        raise ValueError("backoff must be at most 100.")


def _check_jitter(value: Any) -> None:
    if isinstance(value, bool):
        return
    if isinstance(value, str) and value.strip().lower() in _JITTER_WORDS:
        return
    raise ValueError("jitter must be a boolean.")


def validate_retry_spec(retry: Any) -> None:
    """Check a retry policy. Strings are parsed only to validate them.

    `retry` is not modified. A field left out is valid: the run uses the default.

    Raises:
        ValueError: `retry` is not a mapping, or a field is missing, unknown, or out of range.
    """
    if not isinstance(retry, Mapping):
        raise ValueError(f"retry must be a mapping with max_retries. Got {retry!r}.")
    unexpected = sorted(set(retry) - _RETRY_FIELDS)
    if unexpected:
        listed = ", ".join(unexpected)
        raise ValueError(
            f"retry received unexpected fields: {listed}. Use max_retries, initial_delay,"
            " backoff, max_delay, jitter."
        )
    if "max_retries" not in retry:
        raise ValueError(f"retry requires max_retries, an integer from 0 to {MAX_JOB_RETRIES}.")
    _check_max_retries(retry["max_retries"])
    if "initial_delay" in retry:
        _check_delay("initial_delay", retry["initial_delay"])
    if "max_delay" in retry:
        _check_delay("max_delay", retry["max_delay"])
    if "backoff" in retry:
        _check_backoff(retry["backoff"])
    if "jitter" in retry:
        _check_jitter(retry["jitter"])


def normalize_retry(retry: Union[int, Mapping[str, Any]]) -> TRetrySpec:
    """Copy a decorator `retry` argument into the `execute.retry` mapping.

    An int is `max_retries`. A mapping must include `max_retries` and is stored
    as written, including strings. Fields left out are not filled in.

    Raises:
        ValueError: `retry` is not an int or a mapping, or a field is invalid.
    """
    if isinstance(retry, Mapping):
        spec: Dict[str, Any] = dict(retry)
    elif isinstance(retry, (int, float)):  # bool is an int
        spec = {"max_retries": retry}
    else:
        raise ValueError(f"retry must be an integer or a mapping with max_retries. Got {retry!r}.")
    validate_retry_spec(spec)
    return cast(TRetrySpec, spec)
