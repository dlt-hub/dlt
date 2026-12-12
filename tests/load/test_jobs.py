from datetime import datetime
from typing import Any, List, Optional, Tuple

import pytest

from dlt.common import pendulum
from dlt.common.destination.client import RunnableLoadJob, TJobRerunDecision, TLoadJobState
from dlt.common.destination.exceptions import (
    DestinationTerminalException,
    DestinationTransientException,
)
from dlt.destinations.job_impl import FinalizedLoadJob
from dlt.destinations.impl.sqlalchemy.load_jobs import build_mysql_adbc_dsn
from dlt.destinations.impl.mssql.configuration import escape_mssql_odbc_value, build_odbc_dsn


def test_instantiate_job() -> None:
    file_name = "table.1234.0.jsonl"
    file_path = "/path/" + file_name

    class SomeJob(RunnableLoadJob):
        def run(self) -> None:
            pass

    j = SomeJob(file_path)
    assert j._file_name == file_name
    assert j._file_path == file_path

    # providing only a filename is not allowed
    with pytest.raises(AssertionError):
        SomeJob(file_name)


def test_runnable_job_results() -> None:
    file_path = "/table.1234.0.jsonl"

    class SuccessfulJob(RunnableLoadJob):
        def run(self) -> None:
            5 + 5

    j: RunnableLoadJob = SuccessfulJob(file_path)
    assert j.state() == "ready"
    metrics = j.metrics()
    assert metrics.table_name == "table"
    assert metrics.state == "ready"
    assert metrics.started_at is not None
    assert metrics.finished_at is None
    assert metrics.retry_count == 0

    j.run_managed(MockClient(), None)  # type: ignore
    assert j.state() == "completed"
    metrics_2 = j.metrics()
    assert metrics_2.state == "completed"
    assert metrics.started_at == metrics_2.started_at
    assert metrics_2.finished_at is not None

    class RandomExceptionJob(RunnableLoadJob):
        def run(self) -> None:
            raise Exception("Oh no!")

    j = RandomExceptionJob(file_path)
    assert j.state() == "ready"
    j.run_managed(MockClient(), None)  # type: ignore
    assert j.state() == "retry"
    # failed_message is the full traceback, not just the exception message
    assert "Oh no!" in j.failed_message()
    assert "Traceback" in j.failed_message()
    assert isinstance(j.exception(), Exception)
    metrics_3 = j.metrics()
    assert metrics_3.state == "retry"
    assert metrics_3.started_at is not None
    assert metrics_3.finished_at is None
    # must change file name to increase retry count
    assert metrics_3.retry_count == 0

    class TerminalJob(RunnableLoadJob):
        def run(self) -> None:
            raise DestinationTerminalException("Oh no!")

    j = TerminalJob(file_path)
    assert j.state() == "ready"
    j.run_managed(MockClient(), None)  # type: ignore
    assert j.state() == "failed"
    # failed_message is the full traceback, not just the exception message
    assert "Oh no!" in j.failed_message()
    assert "Traceback" in j.failed_message()
    assert isinstance(j.exception(), Exception)
    metrics_4 = j.metrics()
    assert metrics_4.state == "failed"
    assert metrics_4.started_at is not None
    assert metrics_4.finished_at is not None
    assert metrics_4.retry_count == 0


class MockClient:
    def __init__(
        self,
        decision: TJobRerunDecision = "run",
        rerun_exception: Exception = None,
        exit_exception: Exception = None,
        events: List[str] = None,
    ) -> None:
        self.decision = decision
        self.rerun_exception = rerun_exception
        self.exit_exception = exit_exception
        self.events = events if events is not None else []
        self.rerun_jobs: List[RunnableLoadJob] = []

    def prepare_load_job_execution(self, j: RunnableLoadJob) -> None:
        pass

    def get_rerun_decision(self, j: RunnableLoadJob) -> TJobRerunDecision:
        self.rerun_jobs.append(j)
        if self.rerun_exception:
            raise self.rerun_exception
        return self.decision

    def __enter__(self) -> "MockClient":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.events.append("close")
        if self.exit_exception:
            raise self.exit_exception


@pytest.mark.parametrize(
    "file_name,restored,is_rerun",
    [
        ("table.1234.0.jsonl", False, False),
        ("table.1234.0.jsonl", True, True),
        ("table.1234.1.jsonl", False, True),
    ],
    ids=["first_attempt", "resumed", "retried"],
)
def test_rerun_decision_requested_on_rerun(file_name: str, restored: bool, is_rerun: bool) -> None:
    runs: List[str] = []

    class SomeJob(RunnableLoadJob):
        def run(self) -> None:
            runs.append(self._file_name)

    j = SomeJob("/" + file_name)
    j.set_run_vars(load_id="1", schema=None, load_table=None, restored=restored)
    assert j.is_rerun() is is_rerun
    client = MockClient()
    j.run_managed(client, None)  # type: ignore
    assert j.state() == "completed"
    assert client.rerun_jobs == ([j] if is_rerun else [])
    assert runs == [file_name]


def test_completion_persisted_before_client_closes() -> None:
    """Completion is persisted before the client closes, an error on close keeps it completed."""
    events: List[str] = []

    class SomeJob(RunnableLoadJob):
        def run(self) -> None:
            events.append("run")

    j = SomeJob("/table.1234.0.jsonl")
    j.set_run_vars(
        load_id="1",
        schema=None,
        load_table=None,
        on_completed=lambda state, *_: events.append(state),
    )
    client = MockClient(exit_exception=ConnectionError("lost on close"), events=events)
    j.run_managed(client, None)  # type: ignore
    assert events == ["run", "completed", "close"]
    assert j.state() == "completed"
    assert j.exception() is None


def test_rerun_decision_completed_skips_run() -> None:
    calls: List[Tuple[TLoadJobState, Optional[str], Optional[str]]] = []

    class FailingJob(RunnableLoadJob):
        def run(self) -> None:
            raise DestinationTerminalException("must not run")

    j = FailingJob("/table.1234.1.jsonl")
    j.set_run_vars(
        load_id="1",
        schema=None,
        load_table=None,
        on_completed=lambda *args: calls.append(args),
    )
    j.run_managed(MockClient(decision="completed"), None)  # type: ignore
    assert j.state() == "completed"
    assert j.exception() is None
    assert calls == [("completed", None, None)]


@pytest.mark.parametrize(
    "rerun_exception,expected_state",
    [
        (DestinationTransientException("lookup timed out"), "retry"),
        (DestinationTerminalException("job belongs to someone else"), "failed"),
    ],
    ids=["transient", "terminal"],
)
def test_rerun_decision_exception(
    rerun_exception: Exception, expected_state: TLoadJobState
) -> None:
    runs: List[str] = []

    class SomeJob(RunnableLoadJob):
        def run(self) -> None:
            runs.append(self._file_name)

    j = SomeJob("/table.1234.0.jsonl")
    j.set_run_vars(load_id="1", schema=None, load_table=None, restored=True)
    j.run_managed(MockClient(rerun_exception=rerun_exception), None)  # type: ignore
    assert j.state() == expected_state
    assert j.exception() is rerun_exception
    assert runs == []


def test_on_completed_called_on_success() -> None:
    """_on_completed fires with completed state and the external job id on successful run."""
    file_path = "/table.1234.0.jsonl"
    calls: List[Tuple[TLoadJobState, Optional[str], Optional[str]]] = []

    class SuccessfulJob(RunnableLoadJob):
        def run(self) -> None:
            self._external_job_id = "destination_job_1"

    j = SuccessfulJob(file_path)
    j.set_run_vars(
        load_id="1",
        schema=None,
        load_table=None,
        on_completed=lambda *args: calls.append(args),
    )
    j.run_managed(MockClient(), None)  # type: ignore

    assert j.state() == "completed"
    assert len(calls) == 1
    assert calls[0] == ("completed", None, "destination_job_1")
    assert j.metrics().external_job_id == "destination_job_1"


def test_on_completed_called_on_failure() -> None:
    """_on_completed fires with ('failed', traceback, None) on terminal exception."""
    file_path = "/table.1234.0.jsonl"
    calls: List[Tuple[TLoadJobState, Optional[str], Optional[str]]] = []

    class TerminalJob(RunnableLoadJob):
        def run(self) -> None:
            raise DestinationTerminalException("broke")

    j = TerminalJob(file_path)
    j.set_run_vars(
        load_id="1",
        schema=None,
        load_table=None,
        on_completed=lambda *args: calls.append(args),
    )
    j.run_managed(MockClient(), None)  # type: ignore

    assert j.state() == "failed"
    assert len(calls) == 1
    assert calls[0][0] == "failed"
    # full traceback is passed, not just the message
    assert "broke" in calls[0][1]
    assert "Traceback" in calls[0][1]
    assert "DestinationTerminalException" in calls[0][1]


def test_on_completed_not_called_on_retry() -> None:
    """_on_completed must NOT fire on transient (retry) exceptions."""
    file_path = "/table.1234.0.jsonl"
    calls: List[Tuple[TLoadJobState, Optional[str], Optional[str]]] = []

    class RetryJob(RunnableLoadJob):
        def run(self) -> None:
            raise Exception("transient")

    j = RetryJob(file_path)
    j.set_run_vars(
        load_id="1",
        schema=None,
        load_table=None,
        on_completed=lambda *args: calls.append(args),
    )
    j.run_managed(MockClient(), None)  # type: ignore

    assert j.state() == "retry"
    assert len(calls) == 0


def test_on_completed_exception_propagates() -> None:
    """If _on_completed raises, the exception is not swallowed and the job stays completed."""
    file_path = "/table.1234.0.jsonl"
    calls: List[TLoadJobState] = []

    class SuccessfulJob(RunnableLoadJob):
        def run(self) -> None:
            pass

    def bad_callback(
        state: TLoadJobState, msg: Optional[str], external_job_id: Optional[str]
    ) -> None:
        calls.append(state)
        raise OSError("disk full")

    j = SuccessfulJob(file_path)
    j.set_run_vars(
        load_id="1",
        schema=None,
        load_table=None,
        on_completed=bad_callback,
    )
    with pytest.raises(OSError, match="disk full"):
        j.run_managed(MockClient(), None)  # type: ignore
    assert calls == ["completed"]
    assert j.state() == "completed"


def test_on_completed_fires_before_semaphore_release() -> None:
    """_on_completed fires before _finished_at is set and before the
    semaphore is released."""
    from threading import BoundedSemaphore

    file_path = "/table.1234.0.jsonl"
    finished_at_during_callback: List[Optional[datetime]] = []

    class SuccessfulJob(RunnableLoadJob):
        def run(self) -> None:
            pass

    sem = BoundedSemaphore()
    sem.acquire()

    j = SuccessfulJob(file_path)
    j.set_run_vars(
        load_id="1",
        schema=None,
        load_table=None,
        on_completed=lambda *args: finished_at_during_callback.append(j._finished_at),
    )
    j.run_managed(MockClient(), sem)  # type: ignore

    assert j.state() == "completed"
    assert j._finished_at is not None
    # during the callback, _finished_at was not yet set
    assert len(finished_at_during_callback) == 1
    assert finished_at_during_callback[0] is None


def test_set_final_state_completed() -> None:
    """set_final_state puts a job into completed state."""
    file_path = "/table.1234.0.jsonl"

    class SomeJob(RunnableLoadJob):
        def run(self) -> None:
            pass

    j = SomeJob(file_path)
    assert j.state() == "ready"
    j.set_final_state("completed", external_job_id="destination_job_1")
    assert j.state() == "completed"
    assert j._finished_at is not None
    assert j.exception() is None
    assert j.metrics().external_job_id == "destination_job_1"


def test_set_final_state_failed() -> None:
    """set_final_state puts a job into failed state with error message."""
    file_path = "/table.1234.0.jsonl"

    class SomeJob(RunnableLoadJob):
        def run(self) -> None:
            pass

    j = SomeJob(file_path)
    j.set_final_state("failed", "something broke")
    assert j.state() == "failed"
    assert j._finished_at is not None
    assert isinstance(j.exception(), DestinationTerminalException)
    assert j.failed_message() == "something broke"


def test_set_final_state_rejects_non_terminal() -> None:
    """set_final_state only accepts completed and failed."""
    file_path = "/table.1234.0.jsonl"

    class SomeJob(RunnableLoadJob):
        def run(self) -> None:
            pass

    j = SomeJob(file_path)
    with pytest.raises(AssertionError):
        j.set_final_state("retry")


def test_set_final_state_on_finalized_job() -> None:
    """set_final_state works on FinalizedLoadJob too."""
    file_path = "/path/table.1234.0.jsonl"
    j = FinalizedLoadJob(file_path, status="completed")
    assert j.state() == "completed"

    j.set_final_state("failed", "override error")
    assert j.state() == "failed"
    assert j.failed_message() == "override error"
    assert isinstance(j.exception(), DestinationTerminalException)
    assert str(j.exception()) == "override error"
    assert j._finished_at is not None

    # also works without message
    j2 = FinalizedLoadJob(file_path, status="failed", failed_message="old")
    j2.set_final_state("completed")
    assert j2.state() == "completed"
    assert j2.failed_message() is None


def test_finalized_load_job() -> None:
    file_name = "table.1234.1.jsonl"
    file_path = "/path/" + file_name
    j = FinalizedLoadJob(file_path)
    assert j.state() == "completed"
    assert not j.failed_message()
    assert j.exception() is None
    assert isinstance(j._started_at, datetime)
    assert isinstance(j._finished_at, datetime)

    j = FinalizedLoadJob(
        file_path, status="failed", failed_message="oh no!", exception=RuntimeError()
    )
    assert j.state() == "failed"
    assert j.failed_message() == "oh no!"
    assert isinstance(j.exception(), RuntimeError)
    # start and finish dates will be automatically set for terminal states
    assert isinstance(j._started_at, datetime)
    assert isinstance(j._finished_at, datetime)
    metrics = j.metrics()
    assert metrics.table_name == "table"
    assert metrics.finished_at == j._finished_at
    assert metrics.started_at == j._started_at
    assert metrics.state == "failed"
    assert metrics.retry_count == 1

    j = FinalizedLoadJob(file_path, status="retry")
    assert isinstance(j._started_at, datetime)
    assert j._finished_at is None

    # explicit start and finish
    started_at = pendulum.now().subtract(days=-1)
    finished_at = pendulum.now().subtract(days=1)
    j = FinalizedLoadJob(file_path, status="retry", started_at=started_at, finished_at=finished_at)
    assert isinstance(j._started_at, datetime)
    assert j._finished_at is finished_at
    assert j._started_at is started_at

    # only actionable / terminal states are allowed
    with pytest.raises(AssertionError):
        FinalizedLoadJob(file_path, status="ready")


def test_build_mysql_adbc_dsn_basic() -> None:
    """Test basic DSN construction with simple inputs."""
    # minimal DSN
    dsn = build_mysql_adbc_dsn(database="mydb")
    assert dsn == "tcp(localhost:3306)/mydb"

    # with username only
    dsn = build_mysql_adbc_dsn(username="user", database="mydb")
    assert dsn == "user:@tcp(localhost:3306)/mydb"

    # with username and password
    dsn = build_mysql_adbc_dsn(username="user", password="pass", database="mydb")
    assert dsn == "user:pass@tcp(localhost:3306)/mydb"

    # with custom host and port
    dsn = build_mysql_adbc_dsn(
        username="user", password="pass", host="dbserver.example.com", port=3307, database="mydb"
    )
    assert dsn == "user:pass@tcp(dbserver.example.com:3307)/mydb"

    # query params
    dsn = build_mysql_adbc_dsn(
        username="user",
        password="pass",
        database="mydb",
        params={"loc": "Europe/Paris", "parseTime": "true"},
    )
    # Check that params are properly encoded
    assert dsn.startswith("user:pass@tcp(localhost:3306)/mydb?")
    assert "loc=Europe%2FParis" in dsn
    assert "parseTime=true" in dsn

    # all None
    dsn = build_mysql_adbc_dsn()
    assert dsn == "tcp(localhost:3306)/"

    # empty database
    dsn = build_mysql_adbc_dsn(database="")
    assert dsn == "tcp(localhost:3306)/"


def test_build_mysql_adbc_dsn_database_encoding() -> None:
    """Test that database names with special characters are properly URL-encoded."""
    # database with slash - should be encoded
    dsn = build_mysql_adbc_dsn(database="db/with/slashes and spaces")
    assert "db%2Fwith%2Fslashes+and+spaces" in dsn


def test_build_mysql_adbc_dsn_password_not_encoded() -> None:
    """Test that password is NOT URL-encoded (per go-sql-driver behavior)."""
    # Password with special characters - should NOT be encoded
    dsn = build_mysql_adbc_dsn(username="user", password="p@ss:word/123", database="mydb")
    # The password should appear as-is in the DSN
    assert "user:p@ss:word/123@" in dsn


def test_escape_mssql_odbc_value_basic() -> None:
    """Test basic values that don't need escaping."""
    # simple values pass through unchanged
    assert escape_mssql_odbc_value("localhost") == "localhost"
    assert escape_mssql_odbc_value("mypassword") == "mypassword"
    assert escape_mssql_odbc_value("MyDatabase") == "MyDatabase"
    assert escape_mssql_odbc_value("true") == "true"
    assert escape_mssql_odbc_value("1433") == "1433"


def test_escape_mssql_odbc_value_semicolon() -> None:
    """Test values containing semicolons are properly braced.

    Based on go-mssqldb ODBC parser (msdsn/conn_str.go):
    - Values containing `;` must be wrapped in `{}`
    """
    # semicolon in password
    assert escape_mssql_odbc_value("pass;word") == "{pass;word}"
    assert escape_mssql_odbc_value("a;b;c") == "{a;b;c}"
    # leading/trailing semicolons
    assert escape_mssql_odbc_value(";password") == "{;password}"
    assert escape_mssql_odbc_value("password;") == "{password;}"


def test_escape_mssql_odbc_value_closing_brace() -> None:
    """Test values containing closing braces are escaped.

    Based on go-mssqldb ODBC parser (msdsn/conn_str.go):
    - `}` inside braces must be doubled to `}}`
    """
    # single closing brace
    assert escape_mssql_odbc_value("pass}word") == "{pass}}word}"
    # multiple closing braces
    assert escape_mssql_odbc_value("a}b}c") == "{a}}b}}c}"
    # closing brace with semicolon
    assert escape_mssql_odbc_value("pass;wo}rd") == "{pass;wo}}rd}"


def test_escape_mssql_odbc_value_opening_brace() -> None:
    """Test values containing opening braces.

    Opening braces `{` don't need special escaping when inside braced values.
    """
    # opening brace alone doesn't trigger escaping
    assert escape_mssql_odbc_value("pass{word") == "pass{word"
    # but with semicolon, it gets braced
    assert escape_mssql_odbc_value("pass{;word") == "{pass{;word}"


def test_build_odbc_dsn_basic() -> None:
    """Test basic MSSQL DSN construction."""
    dsn = build_odbc_dsn({"SERVER": "localhost", "DATABASE": "mydb"})
    assert "SERVER=localhost" in dsn
    assert "DATABASE=mydb" in dsn
    assert dsn == "SERVER=localhost;DATABASE=mydb"


def test_build_odbc_dsn_with_credentials() -> None:
    """Test MSSQL DSN with username and password."""
    dsn = build_odbc_dsn(
        {
            "SERVER": "localhost",
            "DATABASE": "mydb",
            "UID": "sa",
            "PWD": "MyPassword123",
        }
    )
    assert "SERVER=localhost" in dsn
    assert "UID=sa" in dsn
    assert "PWD=MyPassword123" in dsn


def test_build_odbc_dsn_password_with_semicolon() -> None:
    """Test MSSQL DSN with password containing semicolons."""
    dsn = build_odbc_dsn(
        {
            "SERVER": "localhost",
            "PWD": "pass;word",
        }
    )
    assert "PWD={pass;word}" in dsn


def test_build_odbc_dsn_password_with_brace() -> None:
    """Test MSSQL DSN with password containing braces."""
    dsn = build_odbc_dsn(
        {
            "SERVER": "localhost",
            "PWD": "pass}word",
        }
    )
    assert "PWD={pass}}word}" in dsn


def test_build_odbc_dsn_skips_none() -> None:
    """Test MSSQL DSN skips None values."""
    dsn = build_odbc_dsn(
        {
            "SERVER": "localhost",
            "DATABASE": None,
            "PWD": "password",
        }
    )
    assert "SERVER=localhost" in dsn
    assert "PWD=password" in dsn
    assert "DATABASE" not in dsn
