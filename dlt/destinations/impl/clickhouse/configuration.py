import dataclasses
from typing import ClassVar, Dict, List, Any, Final, cast, Optional
from typing_extensions import Annotated

from dlt.common.configuration import configspec
from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.common.configuration.specs.base_configuration import NotResolved
from dlt.common.destination.client import (
    DestinationClientDwhWithStagingConfiguration,
)
from dlt.common.utils import digest128
from dlt.destinations.impl.clickhouse.typing import (
    TDatasetMode,
    TSecureConnection,
    TTableEngineType,
)


DEFAULT_INSERT_SETTINGS: Dict[str, Any] = {
    # newer servers ignore `insert_deduplicate = 0` without this setting
    "deduplicate_insert": "backward_compatible_choice",
    # servers with old defaults deduplicate async inserts by token only with this setting
    "async_insert_deduplicate": 1,
    # servers 25.12 to 26.2 ignore the token of INSERT SELECT without this setting
    "deduplicate_insert_select": "enable_even_for_bad_queries",
}
"""Default settings of the inserts of load jobs"""

EXACT_RETRY_INSERT_SETTINGS: Dict[str, Any] = {
    # a retry skips the blocks that a failed insert wrote, so it must split the rows the same way
    "input_format_parquet_preserve_order": 1,
}
"""Default settings of the inserts of load jobs with `exact_retries`"""

DEFAULT_MUTATION_SETTINGS: Dict[str, Any] = {
    # replicated tables reject mutations that select keys from the staging tables
    "allow_nondeterministic_mutations": 1,
    # mutations read the staging tables when they run, so the job waits until they complete
    "mutations_sync": 2,
    "lightweight_deletes_sync": 2,
}
"""Default settings of the mutations (deletes and updates) of load jobs"""

DEFAULT_DDL_SETTINGS: Dict[str, Any] = {
    "alter_sync": 2,
}
"""Default settings of the DDL statements of load jobs"""

SHARED_SYNC_SETTINGS: Dict[str, Any] = {
    # with 3, jobs wait for active replicas only. `ReplicatedMergeTree` does not wait at all with 3
    "mutations_sync": 3,
    "lightweight_deletes_sync": 3,
    "alter_sync": 3,
}
"""Wait settings of mutations and DDL on ClickHouse Cloud"""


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

    dataset_mode: TDatasetMode = "prefix"
    """How a dataset is stored: `prefix` prefixes the names of its tables in the database of the
    credentials, `database` stores it as a database named like the dataset"""
    database_engine: Optional[str] = None
    """Engine of the databases that dlt creates in `database` mode, ie. `Shared`. Defaults to the
    engine of the server"""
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
    insert_settings: Optional[Dict[str, Any]] = None
    """Settings of the inserts of load jobs. They override the defaults of dlt"""
    mutation_settings: Optional[Dict[str, Any]] = None
    """Settings of the mutations of load jobs. They override the defaults of dlt"""
    ddl_settings: Optional[Dict[str, Any]] = None
    """Settings of the DDL statements of load jobs. They override the defaults of dlt"""
    exact_retries: bool = True
    """A retried job does not duplicate or lose records. Models and `merge` without keys then
    insert sorted records on a single thread. Parquet files keep their row order. If false, inserts
    of load jobs run on all threads without deduplication, and a retry can duplicate records."""

    __config_gen_annotations__: ClassVar[List[str]] = [
        "dataset_mode",
        "dataset_table_separator",
        "dataset_sentinel_table_name",
        "table_engine_type",
    ]

    def _make_dataset_name(self, schema_name: str) -> str:
        if self.dataset_mode == "database" and not self.dataset_name:
            raise ConfigurationValueError(
                'ClickHouse with `dataset_mode="database"` stores each dataset as a database, so it'
                " needs a dataset name. Pass `dataset_name` to the pipeline or to `dlt.dataset()`."
            )
        return super()._make_dataset_name(schema_name)

    def get_query_settings(self) -> Dict[str, Any]:
        """Returns the ClickHouse settings sent with every query."""
        return {
            "select_sequential_consistency": self.select_sequential_consistency,
            **(self.query_settings or {}),
        }

    def get_insert_settings(self) -> Dict[str, Any]:
        """Returns the ClickHouse settings of the inserts of load jobs."""
        settings = dict(DEFAULT_INSERT_SETTINGS)
        if self.exact_retries:
            settings.update(EXACT_RETRY_INSERT_SETTINGS)
        return {**settings, **(self.insert_settings or {})}

    def get_mutation_settings(self, database_engine: str) -> Dict[str, Any]:
        """Returns the ClickHouse settings of the mutations of load jobs on a database with
        `database_engine`."""
        return self._merge_sync_settings(
            DEFAULT_MUTATION_SETTINGS, self.mutation_settings, database_engine
        )

    def get_ddl_settings(self, database_engine: str) -> Dict[str, Any]:
        """Returns the ClickHouse settings of the DDL statements of load jobs on a database with
        `database_engine`."""
        return self._merge_sync_settings(DEFAULT_DDL_SETTINGS, self.ddl_settings, database_engine)

    @staticmethod
    def _merge_sync_settings(
        defaults: Dict[str, Any], configured: Optional[Dict[str, Any]], database_engine: str
    ) -> Dict[str, Any]:
        settings = dict(defaults)
        if database_engine == "Shared":
            settings.update({k: v for k, v in SHARED_SYNC_SETTINGS.items() if k in defaults})
        return {**settings, **(configured or {})}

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
