"""The failures of a dbt command in dbt's `run_results.json`: transient ones, which running the
command again may fix, and terminal ones."""

import os
from typing import Any, Dict, Iterable, List, NamedTuple, Optional, Tuple

from dlt.common import json

from dlt.helpers.dbt.configuration import METADATA_LOAD_ID_KEY

RUN_RESULTS_FILE = "run_results.json"
RETRYABLE_STATUSES = ("error", "fail", "skipped", "runtime error", "partial success")
"""statuses of the nodes that `dbt retry` runs again: `RETRYABLE_STATUSES` of dbt-core
`task/retry.py` in dbt 1.9 to 1.13. dbt v2 writes a subset of them"""
WARN_STATUS = "warn"
WARN_ERROR_ENV = "DBT_WARN_ERROR"
"""with it, `dbt retry` also runs the nodes that warned"""
DLT_METADATA_PREFIX = "dlt_"
"""prefix of the top level keys that dlt adds to a copy of a run results file"""
ERROR_STATUSES = ("error", "runtime error", "partial success")
FAIL_STATUS = "fail"
"""status of a data test that found failing rows"""
SKIPPED_STATUS = "skipped"
FAIL_FAST_SKIP_MESSAGE = "Skipping due to fail_fast"
"""message of the nodes that `--fail-fast` skipped. A node that was running gets it too, then the
error of its cancelled query"""
COMPILATION_ERROR_PREFIX = "Compilation Error"
CONNECTION_EXCEPTION_TYPES = ("FailedToConnectError", "ConnectionError", "GitCloningError")
"""exceptions that stop dbt before it runs any node and that a second attempt may not raise"""


def is_transient_dbt_failure(
    nodes: Iterable[Tuple[str, Optional[str], Optional[str]]],
    exception_type: Optional[str] = None,
) -> bool:
    """True when running a failed dbt command again may pass. `nodes` are the id, the status and
    the message of each node of the command.

    - the nodes that `--fail-fast` cancelled do not count, the node that failed first decides
    - a compilation error, ie. an incremental model out of sync, is terminal
    - else an error, a runtime error or a partial success is transient
    - else a failing test is terminal
    - without failed nodes, dbt stopped before it ran any: a connection error is transient, any
      other error is terminal
    """
    nodes = list(nodes)
    cancelled_ids = {
        node_id
        for node_id, status, message in nodes
        if status == SKIPPED_STATUS and message == FAIL_FAST_SKIP_MESSAGE
    }
    statuses: List[Optional[str]] = []
    for node_id, status, message in nodes:
        if node_id in cancelled_ids:
            continue
        if status in ERROR_STATUSES and (message or "").startswith(COMPILATION_ERROR_PREFIX):
            return False
        statuses.append(status)
    if any(status in ERROR_STATUSES for status in statuses):
        return True
    if FAIL_STATUS in statuses:
        return False
    return exception_type in CONNECTION_EXCEPTION_TYPES


class DBTRetryInfo(NamedTuple):
    """What `dbt retry` runs again, read from the run results of the last dbt command"""

    command: Optional[str]
    """dbt command that `dbt retry` runs again, ie. `run` or `test`. It stays the same when the
    retry is retried"""
    invocation_id: Optional[str]
    """dbt invocation that wrote the results"""
    load_id: Optional[str]
    """load id that the command got"""
    node_ids: List[str]
    """unique ids of the nodes that `dbt retry` runs again, empty when all nodes passed"""
    is_transient: bool
    """True when a retry may pass, see `is_transient_dbt_failure`"""
    dlt_metadata: Dict[str, Any]
    """top level keys of the run results that start with `dlt_`, as dlt added them to a copy"""


def read_run_results(target_dir: str) -> Optional[Dict[str, Any]]:
    """`run_results.json` in dbt's target folder `target_dir`, None when no dbt command wrote one"""
    path = os.path.join(target_dir, RUN_RESULTS_FILE)
    if not os.path.isfile(path):
        return None
    with open(path, "rb") as f:
        return json.load(f)  # type: ignore[no-any-return]


def read_retry_info(run_results_path: str) -> Optional[DBTRetryInfo]:
    """Reads what `dbt retry` runs again after the dbt command that wrote `run_results_path`.

    Args:
        run_results_path (str): Path of `run_results.json` or of a copy of it.

    Returns:
        Optional[DBTRetryInfo]: The nodes to retry, the command and the load id. None when there
            is no such file.
    """
    # dbt Core and dbt v2 both write the statuses of the nodes, the invocation, the environment
    # and the command
    if not os.path.isfile(run_results_path):
        return None
    with open(run_results_path, "rb") as f:
        run_results: Dict[str, Any] = json.load(f)
    args = run_results.get("args") or {}
    results = run_results.get("results") or []
    command = args.get("which")
    retryable_statuses: Tuple[str, ...] = RETRYABLE_STATUSES
    if os.environ.get(WARN_ERROR_ENV, "").strip().lower() in ("1", "true", "t", "yes", "y", "on"):
        retryable_statuses += (WARN_STATUS,)
    # `--fail-fast` can write a node twice: skipped, and failed when its connection was cancelled
    node_ids = list(
        dict.fromkeys(
            result["unique_id"]
            for result in results
            if result.get("status") in retryable_statuses
            # dbt retries hooks only of `dbt run-operation`
            and (command == "run-operation" or not result["unique_id"].startswith("operation."))
        )
    )
    metadata = run_results.get("metadata") or {}
    load_id = (metadata.get("env") or {}).get(METADATA_LOAD_ID_KEY)
    if load_id is None:
        # earlier versions of dlt passed the load id in the `load_id` variable
        load_id = (args.get("vars") or {}).get("load_id")
    return DBTRetryInfo(
        command=command,
        invocation_id=metadata.get("invocation_id"),
        load_id=load_id,
        node_ids=node_ids,
        is_transient=is_transient_dbt_failure(
            (result["unique_id"], result.get("status"), result.get("message")) for result in results
        ),
        dlt_metadata={
            key: value for key, value in run_results.items() if key.startswith(DLT_METADATA_PREFIX)
        },
    )
