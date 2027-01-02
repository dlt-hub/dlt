import os

from duckdb import DuckDBPyConnection
from dbt.adapters.duckdb.plugins import BasePlugin

from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.json import json

from dlt.helpers.dbt.configuration import DUCKLAKE_ATTACH_STATEMENTS_ENV


class Plugin(BasePlugin):
    """dbt-duckdb plugin that attaches the ducklake of a dlt destination to the dbt connection"""

    def configure_connection(self, conn: DuckDBPyConnection) -> None:
        statements = os.environ.get(DUCKLAKE_ATTACH_STATEMENTS_ENV)
        if statements is None:
            raise ConfigurationValueError(
                "The `ducklake` dbt profile attaches the lake with the destination client. Create"
                " the dbt runner with `dlt.dbt.package` or pass `destination_client` to"
                " `create_runner` or `package_runner`."
            )
        for statement in json.loads(statements):
            conn.execute(statement)
