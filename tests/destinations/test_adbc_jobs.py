import os
from typing import Any, List, Tuple
from unittest.mock import MagicMock

import pytest

from dlt.common.libs.pyarrow import pyarrow
from dlt.destinations._adbc_jobs import AdbcParquetCopyJob


def _write_parquet_with_row_groups(path: str, num_row_groups: int, rows_per_group: int) -> None:
    schema = pyarrow.schema([("id", pyarrow.int64())])
    with pyarrow.parquet.ParquetWriter(path, schema) as writer:
        for g in range(num_row_groups):
            tbl = pyarrow.table(
                {"id": list(range(g * rows_per_group, (g + 1) * rows_per_group))},
                schema=schema,
            )
            writer.write_table(tbl, row_group_size=rows_per_group)


# concrete subclass that bypasses RunnableLoadJob.__init__ so tests can drive run()
# without a real job client / filename parsing
class _StubAdbcParquetCopyJob(AdbcParquetCopyJob):
    def __init__(self, file_path: str, conn_cm: Any, table_name: str = "stub_table") -> None:
        self._file_path = file_path
        self._file_name = os.path.basename(file_path)
        self._conn_cm = conn_cm
        self._load_table = {"name": table_name}

    def _connect(self) -> Any:
        return self._conn_cm

    def _set_catalog_and_schema(self) -> Tuple[str, str]:
        return "cat", "sch"


def _make_mock_conn() -> Tuple[MagicMock, MagicMock, MagicMock]:
    cur = MagicMock()
    cur_cm = MagicMock()
    cur_cm.__enter__ = MagicMock(return_value=cur)
    cur_cm.__exit__ = MagicMock(return_value=False)

    conn = MagicMock()
    conn.commit = MagicMock()
    conn.cursor = MagicMock(return_value=cur_cm)

    conn_cm = MagicMock()
    conn_cm.__enter__ = MagicMock(return_value=conn)
    conn_cm.__exit__ = MagicMock(return_value=False)

    return conn_cm, conn, cur


@pytest.mark.parametrize(
    "num_row_groups,rows_per_group",
    [(3, 4), (1, 100_000), (0, 0)],
    ids=["multi_row_group", "large_row_group", "empty"],
)
def test_parquet_copy_streams_file_in_single_ingest(
    tmp_path, num_row_groups: int, rows_per_group: int
) -> None:
    file_path = str(tmp_path / "data.parquet")
    _write_parquet_with_row_groups(file_path, num_row_groups, rows_per_group)
    batch_rows: List[int] = []

    def _ingest(table_name: str, data: Any, **kwargs: Any) -> int:
        # anything but an arrow stream is read whole into memory by adbc_driver_manager
        assert isinstance(data, pyarrow.RecordBatchReader)
        batch_rows.extend(batch.num_rows for batch in data)
        return sum(batch_rows)

    conn_cm, conn, cur = _make_mock_conn()
    cur.adbc_ingest.side_effect = _ingest

    _StubAdbcParquetCopyJob(file_path, conn_cm).run()

    assert cur.adbc_ingest.call_count == 1
    assert conn.commit.call_count == 1
    assert cur.adbc_ingest.call_args.kwargs == {
        "mode": "append",
        "catalog_name": "cat",
        "db_schema_name": "sch",
    }
    assert sum(batch_rows) == num_row_groups * rows_per_group
    # a large row group arrives in several batches instead of being read whole
    assert all(rows < 100_000 for rows in batch_rows)
