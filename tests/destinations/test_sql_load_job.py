from pathlib import Path
from unittest.mock import MagicMock

import pytest

from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.client import DestinationClientDwhConfiguration
from dlt.destinations.job_client_impl import SqlLoadJob


@pytest.mark.parametrize(
    "sql,supports_transactions,supports_ddl_transactions,use_transactions,in_transaction",
    [
        ("DELETE FROM t WHERE 1 = 1", True, False, True, True),
        ("DELETE FROM t WHERE 1 = 1", True, False, False, False),
        ("DELETE FROM t WHERE 1 = 1", False, False, True, False),
        ("DROP TABLE t", True, False, True, False),
        ("DROP TABLE t", True, True, True, True),
        ("DROP TABLE t", True, True, False, False),
    ],
    ids=[
        "dml",
        "transactions-turned-off",
        "no-transaction-support",
        "ddl",
        "ddl-transaction-support",
        "ddl-transactions-turned-off",
    ],
)
def test_sql_job_transaction(
    tmp_path: Path,
    sql: str,
    supports_transactions: bool,
    supports_ddl_transactions: bool,
    use_transactions: bool,
    in_transaction: bool,
) -> None:
    """If the destination supports transactions and the config allows them, a SQL job runs in
    one."""
    job_file_path = tmp_path / "t.abc123.0.sql"
    job_file_path.write_text(sql, encoding="utf-8")
    caps = DestinationCapabilitiesContext.generic_capabilities()
    caps.supports_transactions = supports_transactions
    caps.supports_ddl_transactions = supports_ddl_transactions
    sql_client = MagicMock()
    job = SqlLoadJob(str(job_file_path))
    job._job_client = MagicMock(
        capabilities=caps,
        config=DestinationClientDwhConfiguration(use_transactions_for_sql_jobs=use_transactions),
        sql_client=sql_client,
    )
    job.run()
    assert sql_client.begin_transaction.called is in_transaction
    sql_client.execute_many.assert_called_once_with([sql])
