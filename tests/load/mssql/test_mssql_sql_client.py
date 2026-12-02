import pyodbc
import pytest

from dlt.destinations.exceptions import DatabaseTransientException
from dlt.destinations.impl.mssql.sql_client import PyOdbcMsSqlClient

# mark all tests as essential, do not remove
pytestmark = pytest.mark.essential


def test_deadlock_victim_is_transient() -> None:
    deadlock = pyodbc.Error(
        "40001",
        "[40001] [SQL Server]Transaction (Process ID 71) was deadlocked on lock resources with"
        " another process and has been chosen as the deadlock victim. Rerun the transaction."
        " (1205)",
    )
    assert isinstance(
        PyOdbcMsSqlClient._make_database_exception(deadlock), DatabaseTransientException
    )
