"""Freshness constraint parsing, creators, and normalization."""

from typing import Any, Callable, Dict, List, Mapping, NamedTuple, Optional, Sequence, Set, Union

from dlt._workspace.deployment._job_ref import resolve_job_ref
from dlt._workspace.deployment.exceptions import (
    InvalidFreshnessConstraint,
    InvalidFreshnessOptions,
)
from dlt._workspace.deployment.typing import (
    DEFAULT_FRESHNESS_OPTIONS,
    MAX_STALE_INTERVALS_LIMIT,
    TFreshnessConstraint,
    TFreshnessOptions,
    TJobDefinition,
    get_default_incremental,
    resolve_freshness_options,
    resolve_refresh_propagation,
)

__all__ = [
    "TFreshnessConstraintSpec",
    "FreshnessConstraint",
    "parse_freshness_constraint",
    "is_matching_interval_fresh",
    "is_fresh",
    "normalize_freshness_constraint",
    "normalize_freshness_constraints",
    "normalize_freshness_options",
    "collect_freshness_options",
    "get_direct_freshness_downstream",
    "get_transitive_freshness_downstream",
    "get_refresh_cascade_targets",
]


class TFreshnessConstraintSpec(NamedTuple):
    type: str  # noqa: A003
    expr: str


class FreshnessConstraint(str):
    """Freshness constraint string that carries the options of its upstream check.

    Call it to set the options, e.g. `ingest.is_fresh(max_stale_intervals=3)`.
    """

    options: TFreshnessOptions
    """Non-default options, stored under the upstream `job_ref` in `freshness_options` of the
    downstream job."""

    def __new__(
        cls, value: str, options: Optional[TFreshnessOptions] = None
    ) -> "FreshnessConstraint":
        instance = super().__new__(cls, value)
        instance.options = options or TFreshnessOptions()
        return instance

    def __call__(
        self,
        *,
        max_stale_intervals: Optional[int] = None,
        stale_on_failed: Optional[bool] = None,
        stale_when_running: Optional[bool] = None,
        incremental: Optional[bool] = None,
    ) -> "FreshnessConstraint":
        """Returns this constraint with the given freshness options.

        Args:
            max_stale_intervals (Optional[int]): Upstream intervals that may be missing before
                the job is blocked, at most `MAX_STALE_INTERVALS_LIMIT`. Defaults to 0.
            stale_on_failed (Optional[bool]): A failed or cancelled latest upstream run blocks
                the job. Defaults to `True`.
            stale_when_running (Optional[bool]): A run of the upstream in progress blocks the job.
                Defaults to `True`.
            incremental (Optional[bool]): The job reads the upstream's data interval by interval.
                `False` reads it whole. Defaults to `True`, or to `False` with
                `max_stale_intervals` above 0.

        Returns:
            FreshnessConstraint: The same constraint carrying the options.

        Raises:
            InvalidFreshnessOptions: If an option has a wrong type or value.
        """
        options = TFreshnessOptions()
        if max_stale_intervals is not None:
            options["max_stale_intervals"] = max_stale_intervals
        if stale_on_failed is not None:
            options["stale_on_failed"] = stale_on_failed
        if stale_when_running is not None:
            options["stale_when_running"] = stale_when_running
        if incremental is not None:
            options["incremental"] = incremental
        return FreshnessConstraint(self, normalize_freshness_options(options))


def _parse_job_is_matching_interval_fresh(expr: str) -> TFreshnessConstraintSpec:
    if not expr:
        raise InvalidFreshnessConstraint("job.is_matching_interval_fresh:", "requires a job_ref")
    if not expr.startswith("jobs."):
        raise InvalidFreshnessConstraint(
            f"job.is_matching_interval_fresh:{expr}", "expression must start with 'jobs.'"
        )
    return TFreshnessConstraintSpec(type="job.is_matching_interval_fresh", expr=expr)


def _parse_job_is_fresh(expr: str) -> TFreshnessConstraintSpec:
    if not expr:
        raise InvalidFreshnessConstraint("job.is_fresh:", "requires a job_ref")
    if not expr.startswith("jobs."):
        raise InvalidFreshnessConstraint(
            f"job.is_fresh:{expr}", "expression must start with 'jobs.'"
        )
    return TFreshnessConstraintSpec(type="job.is_fresh", expr=expr)


_FRESHNESS_PARSERS: Dict[str, Callable[[str], TFreshnessConstraintSpec]] = {
    "job.is_matching_interval_fresh": _parse_job_is_matching_interval_fresh,
    "job.is_fresh": _parse_job_is_fresh,
}


def parse_freshness_constraint(constraint: str) -> TFreshnessConstraintSpec:
    """Parse a freshness constraint string. Returns type and upstream job_ref."""
    if ":" not in constraint:
        raise InvalidFreshnessConstraint(constraint, "must be in type:expr form")
    constraint_type, expr = constraint.split(":", 1)
    parser = _FRESHNESS_PARSERS.get(constraint_type)
    if parser is None:
        raise InvalidFreshnessConstraint(constraint, f"unknown type {constraint_type!r}")
    return parser(expr)


def is_matching_interval_fresh(job_ref: str) -> TFreshnessConstraint:
    """Downstream interval must be fully covered by upstream completed intervals.

    Args:
        job_ref: Upstream job reference.
    """
    ref = resolve_job_ref(job_ref)
    _parse_job_is_matching_interval_fresh(ref)
    return TFreshnessConstraint(f"job.is_matching_interval_fresh:{ref}")


def is_fresh(job_ref: str) -> TFreshnessConstraint:
    """Upstream overall interval (intersected with downstream's) must be complete.

    Args:
        job_ref: Upstream job reference.
    """
    ref = resolve_job_ref(job_ref)
    _parse_job_is_fresh(ref)
    return TFreshnessConstraint(f"job.is_fresh:{ref}")


def normalize_freshness_constraint(
    constraint: Union[str, TFreshnessConstraint],
) -> TFreshnessConstraint:
    """Validate and normalize a single freshness constraint to canonical form."""
    s = str(constraint).strip()
    parsed = parse_freshness_constraint(s)
    return TFreshnessConstraint(f"{parsed.type}:{parsed.expr}")


def normalize_freshness_constraints(
    constraints: Union[
        None,
        str,
        TFreshnessConstraint,
        Sequence[Union[str, TFreshnessConstraint]],
    ],
) -> List[TFreshnessConstraint]:
    """Normalize freshness constraint input to a list of canonical values."""
    if constraints is None:
        return []
    if isinstance(constraints, str):
        constraints = [constraints]
    return [normalize_freshness_constraint(c) for c in constraints]


def normalize_freshness_options(options: Mapping[str, Any]) -> TFreshnessOptions:
    """Validates freshness options and drops the values equal to the defaults.

    Raises:
        InvalidFreshnessOptions: If an option is unknown or has a wrong type or value.
    """
    if not isinstance(options, Mapping):
        raise InvalidFreshnessOptions(options, "must be a mapping")
    normalized = TFreshnessOptions()
    for key, value in options.items():
        if key not in DEFAULT_FRESHNESS_OPTIONS:
            raise InvalidFreshnessOptions(options, f"unknown option {key!r}")
        if key == "max_stale_intervals" and (
            # bool is an int subclass
            isinstance(value, bool)
            or not isinstance(value, int)
            or not 0 <= value <= MAX_STALE_INTERVALS_LIMIT
        ):
            raise InvalidFreshnessOptions(
                options, f"{key} must be an int from 0 to {MAX_STALE_INTERVALS_LIMIT}"
            )
        if key in ("stale_on_failed", "stale_when_running", "incremental") and not isinstance(
            value, bool
        ):
            raise InvalidFreshnessOptions(options, f"{key} must be a bool")
        default = (
            get_default_incremental(options)
            if key == "incremental"
            else DEFAULT_FRESHNESS_OPTIONS[key]  # type: ignore[literal-required]
        )
        if value != default:
            normalized[key] = value  # type: ignore[literal-required]
    return normalized


def collect_freshness_options(
    constraints: Union[
        None,
        str,
        TFreshnessConstraint,
        Sequence[Union[str, TFreshnessConstraint]],
    ],
) -> Dict[str, TFreshnessOptions]:
    """Collects the freshness options carried by `FreshnessConstraint` entries.

    Plain strings carry the defaults.

    Returns:
        Dict[str, TFreshnessOptions]: Normalized options keyed by upstream `job_ref`. Upstreams
        with default options are omitted.

    Raises:
        InvalidFreshnessOptions: If entries on the same upstream carry different options.
    """
    if constraints is None:
        return {}
    if isinstance(constraints, str):
        constraints = [constraints]
    collected: Dict[str, TFreshnessOptions] = {}
    for c in constraints:
        spec = parse_freshness_constraint(str(c).strip())
        if spec.type != "job.is_fresh":
            continue
        options = resolve_freshness_options(getattr(c, "options", None))
        if (other := collected.setdefault(spec.expr, options)) != options:
            raise InvalidFreshnessOptions(
                options, f"another freshness constraint on {spec.expr!r} has options {other!r}"
            )
    normalized = {ref: normalize_freshness_options(o) for ref, o in collected.items()}
    return {ref: o for ref, o in normalized.items() if o}


def get_direct_freshness_downstream(
    upstream_ref: str,
    all_jobs: Mapping[str, TJobDefinition],
) -> List[str]:
    """All `job_ref`s whose `freshness` list mentions `upstream_ref`.

    Args:
        upstream_ref: The upstream job reference to look up.
        all_jobs: Map of `job_ref` to job definition.

    Returns:
        List[str]: Direct downstream job refs in `all_jobs` iteration order.
        `upstream_ref` itself is never included.
    """
    out: List[str] = []
    for ref, job_def in all_jobs.items():
        if ref == upstream_ref:
            continue
        for constraint in job_def.get("freshness", []):
            try:
                fc = parse_freshness_constraint(constraint)
            except InvalidFreshnessConstraint:
                continue
            if fc.expr == upstream_ref:
                out.append(ref)
                break
    return out


def get_transitive_freshness_downstream(
    upstream_ref: str,
    all_jobs: Mapping[str, TJobDefinition],
) -> List[str]:
    """Breadth-first search through `freshness` edges from `upstream_ref`.

    Args:
        upstream_ref: The upstream job reference to start the walk from.
        all_jobs: Map of `job_ref` to job definition.

    Returns:
        List[str]: All transitively reachable downstream job refs, in
        breadth-first search order. `upstream_ref` itself is excluded
        even if reachable via a cycle.
    """
    seen: Set[str] = {upstream_ref}
    result: List[str] = []
    queue: List[str] = [upstream_ref]
    while queue:
        cur = queue.pop(0)
        for ds in get_direct_freshness_downstream(cur, all_jobs):
            if ds not in seen:
                seen.add(ds)
                result.append(ds)
                queue.append(ds)
    return result


def get_refresh_cascade_targets(
    root_ref: str,
    all_jobs: Mapping[str, TJobDefinition],
) -> List[str]:
    """Jobs to which a refresh signal initiated at `root_ref` propagates.

    Walks the freshness graph downstream from `root_ref` and returns the
    affected job refs. The root itself is excluded — callers handle it
    separately.

    Args:
        root_ref: The job ref initiating the cascade.
        all_jobs: Map of `job_ref` to `TJobDefinition`.

    Returns:
        List[str]: Breadth-first search ordered downstream refs, excluding
        the root, `refresh_propagation="block"` nodes with their downstream and
        `refresh_propagation="skip"` nodes.
    """
    seen: Set[str] = {root_ref}
    result: List[str] = []
    queue: List[str] = [root_ref]
    while queue:
        cur = queue.pop(0)
        for ds_ref in get_direct_freshness_downstream(cur, all_jobs):
            if ds_ref in seen:
                continue
            ds_def = all_jobs.get(ds_ref)
            if ds_def is None:
                continue
            policy = resolve_refresh_propagation(ds_def)
            # `block` severs the freshness chain: the node is not refreshed and its
            # downstream is not recursed into
            if policy == "block":
                continue
            seen.add(ds_ref)
            # `skip` keeps the node itself out of the refresh, for example a job with migrated data
            if policy != "skip":
                result.append(ds_ref)
            queue.append(ds_ref)
    return result
