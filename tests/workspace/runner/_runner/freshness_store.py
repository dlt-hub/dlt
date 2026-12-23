"""Per-job freshness state store: tracks `prev_completed_run` for non-interval jobs."""

from datetime import datetime  # noqa: I251
from typing import Optional, Protocol

from dlt.common.time import ensure_datetime_in_tz


class TJobFreshnessStore(Protocol):
    """Tracks the most recent successful work-window timestamp per job.

    Used by non-interval jobs as the source of the `refresh` signal: a job whose
    `prev_completed_run` was cleared runs with `refresh=True`, a first run does not.
    State is mutable independently of run history — `--refresh` and policy
    propagation reset entries here without rewriting `runs_store`.
    """

    def get_prev_completed_run(self, job_ref: str) -> Optional[datetime]:
        """Return the most recent completed-run timestamp for `job_ref`, or `None`."""
        ...

    def get_data_start(self, job_ref: str) -> Optional[datetime]:
        """Return the data start of `job_ref`, `None` without a watermark."""
        ...

    def get_clear_count(self, job_ref: str) -> int:
        """Return how many times `job_ref` was cleared."""
        ...

    def set_prev_completed_run(
        self, job_ref: str, value: Optional[datetime], data_start: Optional[datetime] = None
    ) -> None:
        """Set or clear the timestamp for `job_ref`. Passing `None` clears it and counts the clear.

        `data_start`, `value` by default, is stored only when the job has no watermark.
        """
        ...

    def clear_prev_completed_run(self, job_ref: str) -> None:
        """Clear the timestamp and the data start for `job_ref` and count the clear."""
        ...

    def close(self) -> None:
        """Release any resources held by the store."""
        ...


class DuckDBJobFreshnessStore:
    """Tracks `prev_completed_run` per job using in-memory DuckDB."""

    def __init__(self) -> None:
        import duckdb

        self._conn = duckdb.connect(":memory:")
        self._conn.execute(
            "CREATE TABLE job_freshness ("
            "  job_ref VARCHAR PRIMARY KEY,"
            "  prev_completed_run TIMESTAMPTZ,"
            "  data_start TIMESTAMPTZ,"
            "  clear_count INTEGER NOT NULL DEFAULT 0"
            ")"
        )

    def get_prev_completed_run(self, job_ref: str) -> Optional[datetime]:
        """Return the timestamp for `job_ref`, or `None` if absent or cleared."""
        return self._get_timestamp(job_ref, "prev_completed_run")

    def get_data_start(self, job_ref: str) -> Optional[datetime]:
        """Return the data start of `job_ref`, `None` without a watermark."""
        return self._get_timestamp(job_ref, "data_start")

    def get_clear_count(self, job_ref: str) -> int:
        """Return how many times `job_ref` was cleared."""
        rows = self._conn.execute(
            "SELECT clear_count FROM job_freshness WHERE job_ref = ?", [job_ref]
        ).fetchall()
        return int(rows[0][0]) if rows else 0

    def set_prev_completed_run(
        self, job_ref: str, value: Optional[datetime], data_start: Optional[datetime] = None
    ) -> None:
        """Upsert the timestamp for `job_ref`.

        `None` clears unconditionally. A non-`None` value only overwrites
        an existing entry when it is strictly greater than the current
        value (monotonic advance) — protects against concurrent runs
        of the same script completing out of order.
        """
        if value is None:
            self.clear_prev_completed_run(job_ref)
            return
        self._conn.execute(
            "INSERT INTO job_freshness (job_ref, prev_completed_run, data_start) VALUES (?, ?, ?)"
            " ON CONFLICT (job_ref) DO UPDATE SET"
            " data_start = CASE WHEN job_freshness.prev_completed_run IS NULL"
            "      THEN EXCLUDED.data_start ELSE job_freshness.data_start END,"
            " prev_completed_run = CASE WHEN job_freshness.prev_completed_run IS NULL"
            "      OR EXCLUDED.prev_completed_run > job_freshness.prev_completed_run"
            " THEN EXCLUDED.prev_completed_run"
            " ELSE job_freshness.prev_completed_run END",
            [job_ref, value, data_start or value],
        )

    def clear_prev_completed_run(self, job_ref: str) -> None:
        """Clear the timestamp and the data start for `job_ref` and count the clear."""
        self._conn.execute(
            "INSERT INTO job_freshness (job_ref, prev_completed_run, data_start, clear_count)"
            " VALUES (?, NULL, NULL, 1)"
            " ON CONFLICT (job_ref) DO UPDATE SET prev_completed_run = NULL, data_start = NULL,"
            " clear_count = job_freshness.clear_count + 1",
            [job_ref],
        )

    def close(self) -> None:
        self._conn.close()

    def _get_timestamp(self, job_ref: str, column: str) -> Optional[datetime]:
        rows = self._conn.execute(
            f"SELECT {column} FROM job_freshness WHERE job_ref = ?", [job_ref]
        ).fetchall()
        if not rows or rows[0][0] is None:
            return None
        return ensure_datetime_in_tz(rows[0][0])
