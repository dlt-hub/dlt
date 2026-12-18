import dataclasses
from typing import ClassVar, Dict, List, Any, Final, cast, Optional
from typing_extensions import Annotated

from dlt.common.configuration import configspec
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.common.configuration.specs.base_configuration import NotResolved
from dlt.common.destination.client import (
    DestinationClientDwhWithStagingConfiguration,
)
from dlt.common.utils import digest128
from dlt.destinations.impl.clickhouse.typing import TSecureConnection, TTableEngineType


DEFAULT_DEDUP_INSERT_SETTINGS: Dict[str, Any] = {
    # servers with old defaults deduplicate async inserts by token only with this setting
    "async_insert_deduplicate": 1,
    # ClickHouse deduplicates a retried insert only if its rows split into the same blocks
    "input_format_parquet_preserve_order": 1,
}
"""Default settings of inserts that load files and models, deduplicated on retry"""

DEFAULT_IDEMPOTENT_MERGE_SETTINGS: Dict[str, Any] = {
    # without this setting, newer servers ignore `insert_deduplicate = 0` on the idempotent inserts
    "deduplicate_insert": "backward_compatible_choice",
    # replicated tables reject deletes and updates that select keys from the staging tables
    "allow_nondeterministic_mutations": 1,
}
"""Default settings of merge, replace and scd2 jobs, which copy data from the staging dataset"""


@configspec(init=False)
class ClickHouseCredentials(ConnectionStringCredentials):
    drivername: str = "clickhouse"
    host: str = None
    """Host with running ClickHouse server."""
    port: int = 9440
    """Native port ClickHouse server is bound to. Defaults to 9440."""
    http_port: int = 8443
    """HTTP Port to connect to ClickHouse server's HTTP interface.
    The HTTP port is additionally needed for loading files without a staging destination.
    Defaults to 8443."""
    username: str = "default"
    """Database user. Defaults to 'default'."""
    database: str = "default"
    """database connect to. Defaults to 'default'."""
    secure: TSecureConnection = 1
    """Enables TLS encryption when connecting to ClickHouse Server. 0 means no encryption, 1 means encrypted."""
    connect_timeout: int = 15
    """Timeout for establishing connection. Defaults to 10 seconds."""
    send_receive_timeout: int = 300
    """Timeout for sending and receiving data. Defaults to 300 seconds."""
    s3_extra_credentials: Optional[Dict[str, str]] = None
    """Arguments to pass to the `extra_credentials` function specifically for S3 function."""
    session_timezone: Optional[str] = None
    """Timezone set on each connection. `None` keeps the server default"""

    __config_gen_annotations__: ClassVar[List[str]] = [
        "host",
        "port",
        "http_port",
        "database",
        "username",
        "password",
        "s3_extra_credentials",
    ]

    def parse_native_representation(self, native_value: Any) -> None:
        super().parse_native_representation(native_value)
        self.connect_timeout = int(self.query.get("connect_timeout", self.connect_timeout))
        self.send_receive_timeout = int(
            self.query.get("send_receive_timeout", self.send_receive_timeout)
        )
        self.secure = cast(TSecureConnection, int(self.query.get("secure", self.secure)))

    def get_query(self) -> Dict[str, Any]:
        query = dict(super().get_query())
        query.update(
            {
                "connect_timeout": str(self.connect_timeout),
                "send_receive_timeout": str(self.send_receive_timeout),
                "secure": 1 if self.secure else 0,
                "allow_experimental_lightweight_delete": 1,
                "enable_http_compression": 1,
                "date_time_input_format": "best_effort",
            }
        )
        if self.session_timezone:
            query["session_timezone"] = self.session_timezone
        return query


@configspec
class ClickHouseClientConfiguration(DestinationClientDwhWithStagingConfiguration):
    destination_type: Final[str] = dataclasses.field(  # type: ignore[misc]
        default="clickhouse", init=False, repr=False, compare=False
    )
    # allow empty dataset names
    dataset_name: Annotated[Optional[str], NotResolved()] = dataclasses.field(
        default=None, init=False, repr=False, compare=False
    )
    credentials: ClickHouseCredentials = None

    dataset_table_separator: str = "___"
    """Separator for dataset table names, defaults to '___', i.e. 'database.dataset___table'."""
    table_engine_type: Optional[TTableEngineType] = "merge_tree"
    """The default table engine to use. Defaults to 'merge_tree'. Other implemented options are 'shared_merge_tree' and 'replicated_merge_tree'."""
    dataset_sentinel_table_name: str = "dlt_sentinel_table"
    """Special table to mark dataset as existing"""
    staging_use_https: bool = True
    """Connect to the staging buckets via https"""
    select_sequential_consistency: int = 1
    """Ensures read-after-write consistency on ClickHouse Cloud and clusters"""
    query_settings: Optional[Dict[str, Any]] = None
    """ClickHouse settings sent with every query. The server ignores settings it does not know."""
    dedup_insert_settings: Optional[Dict[str, Any]] = None
    """Settings of inserts that load files and models, deduplicated on retry"""
    idempotent_merge_settings: Optional[Dict[str, Any]] = None
    """Settings of merge, replace and scd2 jobs, which copy data from the staging dataset"""

    __config_gen_annotations__: ClassVar[List[str]] = [
        "dataset_table_separator",
        "dataset_sentinel_table_name",
        "table_engine_type",
    ]

    def get_query_settings(self) -> Dict[str, Any]:
        """Returns the ClickHouse settings sent with every query."""
        return {
            "select_sequential_consistency": self.select_sequential_consistency,
            **(self.query_settings or {}),
        }

    def get_dedup_insert_settings(self) -> Dict[str, Any]:
        """Returns the ClickHouse settings of the inserts that load files and models."""
        return {**DEFAULT_DEDUP_INSERT_SETTINGS, **(self.dedup_insert_settings or {})}

    def get_idempotent_merge_settings(self) -> Dict[str, Any]:
        """Returns the ClickHouse settings of the merge, replace and scd2 jobs."""
        return {**DEFAULT_IDEMPOTENT_MERGE_SETTINGS, **(self.idempotent_merge_settings or {})}

    def fingerprint(self) -> str:
        """Returns a fingerprint of the configured host."""
        if self.credentials and self.credentials.host:
            return digest128(self.credentials.host)
        return ""

    def data_location(self) -> str:
        """Returns host:port."""
        if not self.credentials or not self.credentials.host:
            self._no_data_location("the configuration has no host")
        return f"{self.credentials.host}:{self.credentials.port}"
