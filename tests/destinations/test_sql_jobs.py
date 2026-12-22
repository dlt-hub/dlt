from contextlib import nullcontext
from typing import Any, ContextManager, Dict, List, Optional, Sequence, cast

import pytest
import sqlglot
from sqlglot import exp

from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.destination.utils import prepare_load_table
from dlt.common.pendulum import pendulum
from dlt.common.schema import Schema
from dlt.common.schema.typing import TColumnSchema, TTableSchema
from dlt.destinations.sql_client import DBApiCursor, DBTransaction, SqlClientBase
from dlt.destinations.sql_jobs import (
    SqlFollowupJob,
    SqlMergeFollowupJob,
    SqlStagingReplaceFollowupJob,
)


class _BigQuerySqlClientStub(SqlClientBase[None]):
    def open_connection(self) -> None:
        return None

    def close_connection(self) -> None:
        return None

    def begin_transaction(self) -> ContextManager[DBTransaction]:
        return nullcontext()

    @property
    def native_connection(self) -> None:
        return None

    def execute_sql(self, sql: Any, *args: Any, **kwargs: Any) -> Optional[Sequence[Sequence[Any]]]:
        return None

    def execute_query(self, query: Any, *args: Any, **kwargs: Any) -> ContextManager[DBApiCursor]:
        raise NotImplementedError

    @staticmethod
    def _make_database_exception(ex: Exception) -> Exception:
        return ex


def _cols(columns: Dict[str, Dict[str, Any]]) -> Dict[str, TColumnSchema]:
    return cast(
        Dict[str, TColumnSchema],
        {name: {"name": name, **props} for name, props in columns.items()},
    )


def _make_bigquery_table_chain(
    caps: DestinationCapabilitiesContext,
    table_def: Dict[str, Any],
    nested_def: Optional[Dict[str, Any]] = None,
) -> List[PreparedTableSchema]:
    schema = Schema("test")
    schema.update_table(cast(TTableSchema, {"name": "bad_debts", **table_def}))
    tables: List[PreparedTableSchema] = [
        prepare_load_table(schema.tables, schema.get_table("bad_debts"), caps)
    ]
    if nested_def is not None:
        schema.update_table(
            cast(TTableSchema, {"name": "bad_debts__items", "parent": "bad_debts", **nested_def})
        )
        tables.append(prepare_load_table(schema.tables, schema.get_table("bad_debts__items"), caps))
    return tables


def _make_bigquery_sql_client_stub(caps: DestinationCapabilitiesContext) -> SqlClientBase[None]:
    return _BigQuerySqlClientStub("p", "ds", "ds_staging", caps)


def _assert_staging_tables_aliased(sql_statements: Sequence[str]) -> None:
    for statement in sql_statements:
        parsed = sqlglot.parse(statement, read="bigquery")
        assert parsed
        for tree in parsed:
            assert tree is not None
            for table in tree.find_all(exp.Table):
                if table.db == "ds_staging" and isinstance(table.parent, (exp.From, exp.Join)):
                    assert table.alias, f"Unaliased staging table {table.sql()} in: {statement}"


@pytest.mark.parametrize(
    "table_or_subquery,expected",
    [
        ("`p`.`ds_staging`.`bad_debts`", "`p`.`ds_staging`.`bad_debts` AS _dlt_staging_alias"),
        (
            (
                "(SELECT * FROM `p`.`ds_staging`.`bad_debts` AS _dlt_staging_alias"
                " WHERE bad_debts > 0) AS _dlt_merge_source"
            ),
            (
                "(SELECT * FROM `p`.`ds_staging`.`bad_debts` AS _dlt_staging_alias"
                " WHERE bad_debts > 0) AS _dlt_merge_source"
            ),
        ),
    ],
)
def test_alias_staging_table(table_or_subquery: str, expected: str) -> None:
    assert SqlFollowupJob._alias_staging_table(table_or_subquery) == expected


@pytest.mark.parametrize(
    "table_def,nested_def",
    [
        (
            {
                "columns": _cols(
                    {
                        "id": {"data_type": "bigint", "primary_key": True},
                        "bad_debts": {"data_type": "double"},
                        "_dlt_id": {"data_type": "text", "row_key": True},
                    }
                ),
                "write_disposition": "merge",
                "x-merge-strategy": "delete-insert",
            },
            None,
        ),
        (
            {
                "columns": _cols(
                    {
                        "bad_debts": {"data_type": "bigint", "primary_key": True},
                        "amount": {"data_type": "double"},
                    }
                ),
                "write_disposition": "merge",
                "x-merge-strategy": "delete-insert",
            },
            None,
        ),
        (
            {
                "columns": _cols(
                    {
                        "bad_debts": {"data_type": "double"},
                        "_dlt_id": {"data_type": "text"},
                    }
                ),
                "write_disposition": "merge",
                "x-merge-strategy": "delete-insert",
            },
            None,
        ),
        (
            {
                "columns": _cols(
                    {
                        "id": {"data_type": "bigint", "primary_key": True},
                        "bad_debts": {"data_type": "double"},
                        "is_deleted": {"data_type": "bool", "hard_delete": True},
                        "_dlt_id": {"data_type": "text", "row_key": True},
                    }
                ),
                "write_disposition": "merge",
                "x-merge-strategy": "delete-insert",
                "x-merge-source-filter": "bad_debts > 0",
            },
            {
                "columns": _cols(
                    {
                        "bad_debts": {"data_type": "double"},
                        "_dlt_id": {"data_type": "text", "row_key": True},
                        "_dlt_root_id": {"data_type": "text", "root_key": True},
                        "_dlt_parent_id": {"data_type": "text", "parent_key": True},
                    }
                ),
            },
        ),
        (
            {
                "columns": _cols(
                    {
                        "id": {"data_type": "bigint", "primary_key": True},
                        "bad_debts": {"data_type": "double"},
                        "is_deleted": {"data_type": "bool", "hard_delete": True},
                        "_dlt_id": {"data_type": "text", "row_key": True},
                    }
                ),
                "write_disposition": "merge",
                "x-merge-strategy": "upsert",
                "x-merge-source-filter": "bad_debts > 0",
            },
            {
                "columns": _cols(
                    {
                        "bad_debts": {"data_type": "double"},
                        "_dlt_id": {"data_type": "text", "row_key": True},
                        "_dlt_root_id": {"data_type": "text", "root_key": True},
                        "_dlt_parent_id": {"data_type": "text", "parent_key": True},
                    }
                ),
            },
        ),
    ],
    ids=[
        "delete-insert-pk",
        "delete-insert-pk-same-as-table",
        "delete-insert-skip-dedup",
        "delete-insert-filter-hard-delete-nested",
        "upsert-filter-hard-delete-nested",
    ],
)
def test_merge_sql_aliases_staging_tables(
    table_def: Dict[str, Any],
    nested_def: Dict[str, Any],
) -> None:
    from dlt.destinations.impl.bigquery.factory import bigquery

    caps = bigquery().capabilities()
    sql_client = _make_bigquery_sql_client_stub(caps)
    tables = _make_bigquery_table_chain(caps, table_def, nested_def)

    statements = SqlMergeFollowupJob.generate_sql(tables, sql_client)
    _assert_staging_tables_aliased(statements)


def test_scd2_sql_aliases_staging_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    from dlt.destinations.impl.bigquery.factory import bigquery

    caps = bigquery().capabilities()
    sql_client = _make_bigquery_sql_client_stub(caps)
    monkeypatch.setattr(
        "dlt.destinations.sql_jobs.get_scd2_timestamps",
        lambda *_args, **_kwargs: (pendulum.datetime(2026, 1, 1, tz="UTC"), None),
    )

    tables = _make_bigquery_table_chain(
        caps,
        {
            "columns": _cols(
                {
                    "id": {"data_type": "bigint", "primary_key": True},
                    "bad_debts": {"data_type": "double"},
                    "_dlt_valid_from": {"data_type": "timestamp", "x-valid-from": True},
                    "_dlt_valid_to": {"data_type": "timestamp", "x-valid-to": True},
                    "_dlt_id": {"data_type": "text", "row_key": True, "x-row-version": True},
                }
            ),
            "write_disposition": "merge",
            "x-merge-strategy": "scd2",
            "x-merge-source-filter": "bad_debts > 0",
        },
        {
            "columns": _cols(
                {
                    "bad_debts": {"data_type": "double"},
                    "_dlt_id": {"data_type": "text", "row_key": True},
                    "_dlt_parent_id": {"data_type": "text", "parent_key": True},
                }
            ),
        },
    )

    statements = SqlMergeFollowupJob.generate_sql(tables, sql_client)
    _assert_staging_tables_aliased(statements)


def test_insert_from_staging_sql_aliases_staging_tables() -> None:
    from dlt.destinations.impl.bigquery.factory import bigquery

    caps = bigquery().capabilities()
    sql_client = _make_bigquery_sql_client_stub(caps)
    tables = _make_bigquery_table_chain(
        caps,
        {
            "columns": _cols(
                {
                    "id": {"data_type": "bigint"},
                    "bad_debts": {"data_type": "double"},
                }
            ),
            "write_disposition": "replace",
            "x-replace-strategy": "insert-from-staging",
        },
        {
            "columns": _cols(
                {
                    "bad_debts": {"data_type": "double"},
                    "_dlt_parent_id": {"data_type": "text", "parent_key": True},
                }
            ),
        },
    )

    statements = SqlStagingReplaceFollowupJob.generate_sql(tables, sql_client)
    _assert_staging_tables_aliased(statements)


def test_bigquery_merge_job_aliases_staging_tables() -> None:
    pytest.importorskip("google.cloud.bigquery")
    from dlt.destinations import bigquery
    from dlt.destinations.impl.bigquery.bigquery import BigQueryMergeJob
    from dlt.destinations.impl.bigquery.configuration import GcpServiceAccountCredentials
    from dlt.destinations.impl.bigquery.sql_client import BigQuerySqlClient

    caps = bigquery().capabilities()
    creds = GcpServiceAccountCredentials(
        project_id="p", private_key="k", client_email="e@example.com"
    )
    sql_client = BigQuerySqlClient("ds", "ds_staging", creds, caps)
    tables = _make_bigquery_table_chain(
        caps,
        {
            "columns": _cols(
                {
                    "id": {"data_type": "bigint", "primary_key": True},
                    "bad_debts": {"data_type": "double"},
                    "_dlt_id": {"data_type": "text", "row_key": True},
                }
            ),
            "write_disposition": "merge",
            "x-merge-strategy": "delete-insert",
        },
        {
            "columns": _cols(
                {
                    "bad_debts": {"data_type": "double"},
                    "_dlt_id": {"data_type": "text", "row_key": True},
                    "_dlt_root_id": {"data_type": "text", "root_key": True},
                    "_dlt_parent_id": {"data_type": "text", "parent_key": True},
                }
            ),
        },
    )

    statements = BigQueryMergeJob.generate_sql(tables, sql_client)
    _assert_staging_tables_aliased(statements)
