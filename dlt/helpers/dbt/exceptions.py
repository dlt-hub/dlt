from typing import Any, Dict, Optional, Sequence, NamedTuple

from dlt.common.exceptions import DltException, TerminalException, TransientException


class DBTRunnerException(DltException):
    pass


class PrerequisitesException(DBTRunnerException, TransientException):
    """The tests of the sources failed, ie. their data is not loaded yet. `args[0]` holds the
    `DBTProcessingError` of the tests"""


class IncrementalSchemaOutOfSyncError(DBTRunnerException, TerminalException):
    """An incremental model is out of sync with its table. `args[0]` holds the
    `DBTProcessingError` of the dbt command. A run with `--full-refresh` rebuilds the model"""


class DBTNodeResult(NamedTuple):
    model_name: str
    """Name of the dbt node: a model, seed or test"""
    message: str
    """Message that dbt reports for the node, for example `SELECT 10`"""
    time: float
    """Execution time of the node in seconds"""
    status: str
    """Status that dbt reports for the node, for example `success`, `error`, `pass` or `warn`"""
    load_id: Optional[str] = None
    """Load id passed to the package in the `DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID` environment variable"""
    rows_affected: Optional[int] = None
    """Rows affected by the main statement of the node as reported by the dbt adapter"""
    failures: Optional[int] = None
    """Number of failing rows of a data test"""
    adapter_response: Optional[Dict[str, Any]] = None
    """Raw response of the dbt adapter, content depends on the adapter"""


class DBTProcessingError(DBTRunnerException):
    def __init__(
        self,
        command: str,
        run_results: Sequence[DBTNodeResult],
        dbt_results: Any,
        exception_type: Optional[str] = None,
        exception_message: Optional[str] = None,
    ) -> None:
        self.command = command
        self.run_results = run_results
        # the results from DBT may be anything
        self.dbt_results = dbt_results
        self.exception_type = exception_type
        """Class name of the exception that stopped dbt before it ran any node"""
        self.exception_message = exception_message
        msg = f"DBT command `{command}` could not be executed"
        if exception_message:
            msg += f": {exception_type}: {exception_message}"
        super().__init__(msg)


class DBTTransientError(DBTProcessingError, TransientException):
    """A dbt command failed and running it again may pass, ie. on a lost connection or a
    timeout. `dbt retry` runs the failed nodes again"""


class DBTTerminalError(DBTProcessingError, TerminalException):
    """A dbt command failed and running it again fails the same way, ie. on a compilation error
    or a failing test"""
