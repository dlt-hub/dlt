import os

from duckdb import DuckDBPyConnection
from dbt.adapters.duckdb.plugins import BasePlugin

from dlt.common.json import json

from dlt.helpers.dbt.configuration import DUCKLAKE_ATTACH_STATEMENTS_ENV


class Plugin(BasePlugin):
    """dbt-duckdb plugin that attaches the ducklake of a dlt destination to the dbt connection"""

    def configure_connection(self, conn: DuckDBPyConnection) -> None:
        # the dbt runner builds the statements from the destination configuration
        for statement in json.loads(os.environ[DUCKLAKE_ATTACH_STATEMENTS_ENV]):
            conn.execute(statement)
