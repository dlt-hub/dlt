import math
import random
from typing import Any, Callable, Dict, Mapping, Union, cast

from dlt.common.time import parse_period_seconds

from dlt._workspace.deployment.typing import TRetrySpec

DEFAULT_RETRY_INITIAL_DELAY = 30
DEFAULT_RETRY_BACKOFF = 2.0
DEFAULT_RETRY_MAX_DELAY = 3600
DEFAULT_RETRY_JITTER = True
MAX_JOB_RETRIES = 10

_MAX_RETRIES_MESSAGE = f"max_retries must be an integer from 0 to {MAX_JOB_RETRIES}."


def _reject_unexpected(fields: Mapping[str, Any]) -> None:
    unexpected = sorted(set(fields) - TRetrySpec.__required_keys__)
    if unexpected:
        listed = ", ".join(unexpected)
        raise ValueError(
            f"retry received unexpected fields: {listed}. Use max_retries, initial_delay,"
            " backoff, max_delay, jitter."
        )


def _check_max_retries(value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= MAX_JOB_RETRIES:
        raise ValueError(_MAX_RETRIES_MESSAGE)


def _coerce_delay(name: str, value: Any) -> Union[int, float]:
    """A delay as stored: a number, or seconds parsed from a period string."""
    if isinstance(value, str):
        try:
            return parse_period_seconds(value)
        except (ValueError, OverflowError):
            raise ValueError(f"{name} {value!r} is not a period.") from None
    if isinstance(value, bool):
        raise ValueError(f"{name} {value!r} is not a period.")
    if isinstance(value, (int, float)):
        return value
    raise ValueError(f"{name} {value!r} is not a period.")


def _check_stored_delay(name: str, value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number.")
    if not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number.")
    if value <= 0:
        raise ValueError(f"{name} must be greater than zero.")


def _check_backoff(value: Any) -> None:
    if isinstance(value, str):
        raise ValueError(f"backoff {value!r} must be a number.")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"backoff {value!r} must be a number.")
    if not math.isfinite(value):
        raise ValueError("backoff must be a finite number.")
    if value < 1:
        raise ValueError("backoff must be at least 1.")
    if value > 100:
        raise ValueError("backoff must be at most 100.")


def _check_jitter(value: Any) -> None:
    if not isinstance(value, bool):
        raise ValueError("jitter must be a boolean.")


def validate_retry_spec(retry: Any) -> None:
    """Check a normalized `execute.retry` policy.

    Every field is present. Delays and `backoff` are numbers, `jitter` is a bool,
    and `max_retries` is an int.

    Raises:
        ValueError: `retry` is not that mapping, or a field is out of range.
    """
    if not isinstance(retry, Mapping):
        raise ValueError(f"retry must be a mapping with max_retries. Got {retry!r}.")
    _reject_unexpected(retry)
    missing = sorted(TRetrySpec.__required_keys__.difference(retry))
    if missing:
        raise ValueError(f"retry requires {', '.join(missing)}.")
    _check_max_retries(retry["max_retries"])
    _check_stored_delay("initial_delay", retry["initial_delay"])
    _check_backoff(retry["backoff"])
    _check_stored_delay("max_delay", retry["max_delay"])
    _check_jitter(retry["jitter"])


def normalize_retry(retry: Union[int, Mapping[str, Any]]) -> TRetrySpec:
    """Expand a decorator `retry` argument into the stored `execute.retry` mapping.

    An int is `max_retries`. A period string on a delay is stored as seconds.
    Fields left out take the defaults.

    Raises:
        ValueError: `retry` is not an int or a mapping, or a field is invalid.
    """
    if isinstance(retry, Mapping):
        fields: Dict[str, Any] = dict(retry)
    elif isinstance(retry, (int, float)):  # bool is an int
        fields = {"max_retries": retry}
    else:
        raise ValueError(f"retry must be an integer or a mapping with max_retries. Got {retry!r}.")
    _reject_unexpected(fields)
    if "max_retries" not in fields:
        raise ValueError(f"retry requires max_retries, an integer from 0 to {MAX_JOB_RETRIES}.")
    if "initial_delay" in fields:
        fields["initial_delay"] = _coerce_delay("initial_delay", fields["initial_delay"])
    else:
        fields["initial_delay"] = DEFAULT_RETRY_INITIAL_DELAY
    if "max_delay" in fields:
        fields["max_delay"] = _coerce_delay("max_delay", fields["max_delay"])
    else:
        fields["max_delay"] = DEFAULT_RETRY_MAX_DELAY
    fields.setdefault("backoff", DEFAULT_RETRY_BACKOFF)
    fields.setdefault("jitter", DEFAULT_RETRY_JITTER)
    validate_retry_spec(fields)
    return cast(TRetrySpec, fields)


def compute_retry_delay(
    spec: TRetrySpec, attempt: int, rng: Callable[[float, float], float] = random.uniform
) -> float:
    """Seconds to wait before the retry `attempt` of a failed run, `1` for the first retry.

    `initial_delay` grows by `backoff` with each retry and is capped at `max_delay`. With
    `jitter`, `rng(0.5, 1.0)` scales the capped delay.
    """
    delay = float(min(spec["initial_delay"] * spec["backoff"] ** (attempt - 1), spec["max_delay"]))
    if spec["jitter"]:
        delay *= rng(0.5, 1.0)
    return delay
