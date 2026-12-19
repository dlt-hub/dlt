import datetime  # noqa: I251
import re

from clickhouse_driver import dbapi as clickhouse_dbapi  # type: ignore[import-untyped]
import clickhouse_driver
import clickhouse_driver.errors  # type: ignore[import-untyped]
from clickhouse_driver.dbapi import OperationalError  # type: ignore[import-untyped]
from clickhouse_driver.dbapi.extras import DictCursor  # type: ignore[import-untyped]
from clickhouse_driver.util.helpers import parse_url  # type: ignore[import-untyped]
import clickhouse_connect
from clickhouse_connect.driver.tools import insert_file as clk_insert_file
from clickhouse_connect.driver.summary import QuerySummary

from contextlib import contextmanager, nullcontext
from typing import (
    Iterator,
    AnyStr,
    Any,
    Dict,
    List,
    Optional,
    Sequence,
    ClassVar,
    Literal,
    NamedTuple,
    Tuple,
    cast,
)


from dlt.common import logger
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.common.time import ensure_datetime, normalize_timezone
from dlt.common.typing import DictStrAny
from dlt.common.utils import removeprefix

from dlt.destinations.exceptions import (
    DatabaseUndefinedRelation,
    DatabaseTransientException,
    DatabaseTerminalException,
)
from dlt.destinations.impl.clickhouse.configuration import ClickHouseCredentials
from dlt.destinations.impl.clickhouse.typing import (
    TDatasetMode,
    TTableEngineType,
    TABLE_ENGINE_TYPE_TO_CLICKHOUSE_ATTR,
)
from dlt.destinations.sql_client import (
    DBApiCursorImpl,
    SqlClientBase,
    raise_database_error,
    raise_open_connection_error,
)
from dlt.destinations.typing import DBTransaction, DBApi
from dlt.destinations.utils import _convert_to_old_pyformat


TDeployment = Literal["ClickHouseOSS", "ClickHouseCloud"]
TRANSACTIONS_UNSUPPORTED_WARNING_MESSAGE = (
    "ClickHouse does not support transactions! Each statement is auto-committed separately."
)


class ClickHouseServerInfo(NamedTuple):
    database_engine: str
    """Engine of the database that holds the dataset tables, see `get_server_info`"""
    version: Tuple[int, int]
    """Major and minor version of the server"""


class ClickHouseDBApiCursorImpl(DBApiCursorImpl):
    native_cursor: DictCursor

    # TODO: implement arrow reading


class ClickHouseSqlClient(
    SqlClientBase[clickhouse_driver.dbapi.connection.Connection], DBTransaction
):
    dbapi: ClassVar[DBApi] = clickhouse_dbapi
    _server_infos: ClassVar[Dict[Tuple[str, int, str], ClickHouseServerInfo]] = {}
    """Server info by host, port and database name"""

    def __init__(
        self,
        dataset_name: Optional[str],
        staging_dataset_name: str,
        known_table_names: List[str],
        credentials: ClickHouseCredentials,
        capabilities: DestinationCapabilitiesContext,
        *,
        dataset_mode: TDatasetMode,
        dataset_table_separator: str,
        dataset_sentinel_table_name: str,
        table_engine_type: Optional[TTableEngineType],
        query_settings: DictStrAny,
        exact_retries: bool = True,
        database_engine: Optional[str] = None,
    ) -> None:
        super().__init__(credentials.database, dataset_name, staging_dataset_name, capabilities)
        self._conn: clickhouse_driver.dbapi.connection = None
        self._default_database: Optional[str] = None
        self.known_table_names = known_table_names
        self.credentials = credentials
        self.database_name = credentials.database
        self.dataset_mode = dataset_mode
        self.dataset_table_separator = dataset_table_separator
        self.dataset_sentinel_table_name = dataset_sentinel_table_name
        self.table_engine_type = table_engine_type
        self.query_settings = query_settings
        """Settings sent with every query"""
        self.exact_retries = exact_retries
        self.database_engine = database_engine
        self._query_settings: Optional[DictStrAny] = None

    @contextmanager
    def with_query_settings(self, settings: DictStrAny) -> Iterator["ClickHouseSqlClient"]:
        """Sends `settings` with each query that runs in this context. The server ignores settings
        it does not know."""
        previous_settings = self._query_settings
        self._query_settings = {**(previous_settings or {}), **settings}
        try:
            yield self
        finally:
            self._query_settings = previous_settings

    def has_dataset(self) -> bool:
        if self._has_own_database():
            with self.with_credentials_database():
                rows = self.execute_sql(
                    "SELECT 1 FROM system.databases WHERE name = %s", self.catalog_name(quote=False)
                )
            return len(rows) > 0
        # we do not need to normalize dataset_sentinel_table_name.
        sentinel_table = self.dataset_sentinel_table_name
        prefix = self._make_table_prefix()
        return sentinel_table in [removeprefix(t, prefix) for t in self._list_tables()]

    def _has_own_database(self) -> bool:
        """Tells if the dataset is a database of its own: in `database` mode, any database other
        than the database of the credentials, which dlt never creates or drops"""
        return (
            self.dataset_mode == "database"
            and bool(self.dataset_name)
            and self.dataset_name != self.credentials.database
        )

    def _make_table_prefix(self, dataset_name: Optional[str] = None) -> str:
        """The prefix of the table names of `dataset_name` or of the current dataset. Only `prefix`
        mode prefixes table names."""
        dataset_name = dataset_name or self.dataset_name
        if self.dataset_mode == "prefix" and dataset_name:
            return dataset_name + self.dataset_table_separator
        return ""

    def open_connection(self) -> clickhouse_driver.dbapi.connection.Connection:
        # unqualified names resolve in the dataset, like with the search path of other destinations.
        # a dataset that does not exist fails the first query as an undefined relation
        self._default_database = (
            self.catalog_name(quote=False)
            if self._has_own_database()
            else self.credentials.database
        )
        self._connect(self._default_database)
        return self._conn

    def _connect(self, database: str) -> None:
        """Connects with `database` as the default database. The driver connects each cursor
        anew, so `USE` does not last, and no query runs here."""
        if self._conn:
            self._conn.close()
        # the database is passed as an argument: the driver does not unquote the path of the dsn
        host, kwargs = parse_url(self.credentials.to_native_representation())
        kwargs["database"] = database
        # the driver sends query string params that are not connection options as settings
        kwargs["settings"] = {**kwargs.get("settings", {}), **self.query_settings}
        self._conn = clickhouse_driver.connect(host=host, **kwargs)

    @contextmanager
    def with_credentials_database(self) -> Iterator[None]:
        """Runs queries with the database of the credentials as the default database, so they work
        when the database of the dataset does not exist."""
        if not self._conn or self._default_database == self.credentials.database:
            yield
            return
        self._connect(self.credentials.database)
        try:
            yield
        finally:
            self._connect(self._default_database)

    @raise_open_connection_error
    def close_connection(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None

    @contextmanager
    @raise_database_error
    def begin_transaction(self) -> Iterator[DBTransaction]:
        yield self

    @raise_database_error
    def commit_transaction(self) -> None:
        self._conn.commit()

    @raise_database_error
    def rollback_transaction(self) -> None:
        self._conn.rollback()

    @property
    def native_connection(self) -> clickhouse_driver.dbapi.connection.Connection:
        return self._conn

    def execute_sql(
        self, sql: AnyStr, *args: Any, **kwargs: Any
    ) -> Optional[Sequence[Sequence[Any]]]:
        with self.execute_query(sql, *args, **kwargs) as curr:
            return None if curr.description is None else curr.fetchall()

    def create_dataset(self) -> None:
        if self._has_own_database():
            engine = f" ENGINE = {self.database_engine}" if self.database_engine else ""
            # the sentinel table of a dataset loaded in `prefix` mode
            prefix_sentinel = (
                self.dataset_name + self.dataset_table_separator + self.dataset_sentinel_table_name
            )
            with self.with_credentials_database():
                if self.execute_sql(
                    "SELECT 1 FROM system.tables WHERE database = %s AND name = %s",
                    self.credentials.database,
                    prefix_sentinel,
                ):
                    raise DestinationTerminalException(
                        f'Dataset `{self.dataset_name}` is stored with `dataset_mode="prefix"`, dlt'
                        f" found its table `{self.credentials.database}.{prefix_sentinel}`. dlt"
                        ' does not move a dataset between modes, so `dataset_mode="database"`'
                        ' would split its data. Set `dataset_mode="prefix"` again, or drop or'
                        " move the dataset."
                    )
                self.execute_sql(f"CREATE DATABASE {self.catalog_name()}{engine}")
            return
        # We create a sentinel table which defines whether we consider the dataset created.
        sentinel_table_name = self.make_qualified_table_name(self.dataset_sentinel_table_name)
        self.execute_sql(f"""
            CREATE TABLE {sentinel_table_name}
            (_dlt_id String NOT NULL)
            ENGINE={TABLE_ENGINE_TYPE_TO_CLICKHOUSE_ATTR.get(self.table_engine_type)}
            PRIMARY KEY _dlt_id
            COMMENT 'internal dlt sentinel table'""")

    def drop_dataset(self) -> None:
        if self._has_own_database():
            # an unknown database raises `DatabaseUndefinedRelation`
            with self.with_credentials_database():
                self.execute_sql(f"DROP DATABASE {self.catalog_name()} SYNC")
            return
        # always try to drop the sentinel table.
        sentinel_table_name = self.make_qualified_table_name(self.dataset_sentinel_table_name)

        all_ds_tables = self._list_tables()

        if self._make_table_prefix():
            # Since ClickHouse doesn't have schemas, we need to drop all tables in our virtual schema,
            # or collection of tables, that has the `dataset_name` as a prefix.
            to_drop_results = all_ds_tables
        else:
            # drop only tables known in logical (dlt) schema
            to_drop_results = [
                table_name for table_name in self.known_table_names if table_name in all_ds_tables
            ]

        catalog_name = self.catalog_name()
        # drop a sentinel table only when the tables have no prefix (it is not in the schema)
        if not self._make_table_prefix():
            self.execute_sql(f"DROP TABLE {sentinel_table_name} SYNC")
            logger.warning(
                "Dataset without a table prefix got dropped. Only tables known in the current dlt"
                " schema and sentinel tables were removed."
            )
        else:
            sentinel_table_name = self.make_qualified_table_name_path(
                self.dataset_sentinel_table_name, quote=False
            )[-1]
            if sentinel_table_name not in all_ds_tables:
                # no sentinel table, dataset does not exist
                self.execute_sql(f"SELECT 1 FROM {sentinel_table_name}")
                raise AssertionError(f"{sentinel_table_name} must not exist")
        for table in to_drop_results:
            # The "DROP TABLE" clause is discarded if we allow clickhouse_driver to handle parameter substitution.
            # This is because the driver incorrectly substitutes the entire query string, causing the "DROP TABLE" keyword to be omitted.
            # To resolve this, we are forced to provide the full query string here.
            self.execute_sql(
                f"DROP TABLE {catalog_name}.{self.capabilities.escape_identifier(table)} SYNC"
            )

    def drop_tables(self, *tables: str) -> None:
        """Drops a set of tables if they exist"""
        if not tables:
            return
        statements = [
            f"DROP TABLE IF EXISTS {self.make_qualified_table_name(table)} SYNC" for table in tables
        ]
        self.execute_many(statements)

    def insert_file(
        self,
        file_path: str,
        table_name: str,
        file_format: str,
        compression: str,
        insert_settings: DictStrAny,
    ) -> QuerySummary:
        """Inserts a local file into `table_name` with `insert_settings` added to the query
        settings."""
        # driver expects unqualified names
        database_name, table_name = self.make_qualified_table_name_path(table_name, quote=False)
        with clickhouse_connect.create_client(
            host=self.credentials.host,
            port=self.credentials.http_port,
            database=self.credentials.database,
            user_name=self.credentials.username,
            password=self.credentials.password,
            secure=bool(self.credentials.secure),
        ) as clickhouse_connect_client:
            server_settings = clickhouse_connect_client.server_settings
            settings = {**self.query_settings, **insert_settings}
            return clk_insert_file(
                clickhouse_connect_client,
                table_name,
                file_path,
                fmt=file_format,
                database=database_name,
                settings={
                    "allow_experimental_lightweight_delete": 1,
                    "enable_http_compression": 1,
                    "date_time_input_format": "best_effort",
                    # unlike the native driver, clickhouse_connect raises on unknown settings
                    **{name: value for name, value in settings.items() if name in server_settings},
                },
                compression=compression,
            )

    def get_server_info(self, cached: bool = True) -> ClickHouseServerInfo:
        """Returns the server version and the engine of the database that holds the dataset
        tables. A database that dlt did not create yet gets the configured `database_engine`,
        otherwise the engine of the database of the credentials. If `cached` is false, it reads
        them from the server."""
        database_name = self.catalog_name(quote=False)
        key = (self.credentials.host, self.credentials.port, database_name)
        if not cached or key not in self._server_infos:
            engine_sql = "SELECT any(engine) FROM system.databases WHERE name = %s"
            # the schema is verified before dlt creates the database of the dataset
            with self if self.native_connection is None else nullcontext():
                with self.with_credentials_database():
                    engine, credentials_database_engine, version = self.execute_sql(
                        f"SELECT ({engine_sql}), ({engine_sql}), version()",
                        database_name,
                        self.credentials.database,
                    )[0]
            major, minor = version.split(".")[:2]
            server_info = ClickHouseServerInfo(
                engine or self._get_new_database_engine(credentials_database_engine),
                (int(major), int(minor)),
            )
            if not engine:
                # the engine is known once the database exists
                return server_info
            self._server_infos[key] = server_info
        return self._server_infos[key]

    def _get_new_database_engine(self, credentials_database_engine: str) -> str:
        if self.database_engine:
            # an engine with arguments, ie. `Shared(...)`, is named before its arguments
            return self.database_engine.split("(")[0].strip()
        return credentials_database_engine or "unknown"

    def _list_tables(self) -> List[str]:
        catalog_name, table_name = self.make_qualified_table_name_path("%", quote=False)
        rows = self.execute_sql(
            """
            SELECT name
            FROM system.tables
            WHERE database = %s
            AND name LIKE %s
            """,
            catalog_name,
            table_name,
        )
        return [row[0] for row in rows]

    @staticmethod
    def _sanitise_dbargs(db_args: DictStrAny) -> DictStrAny:
        """For ClickHouse OSS, the DBapi driver doesn't parse datetime types.

        Converts datetime values to naive strings in the context timezone, preserving microsecond precision.
        """
        for key, value in db_args.items():
            if isinstance(value, datetime.datetime):
                value = ensure_datetime(value)
                db_args[key] = str(normalize_timezone(value, timezone=False))
        return db_args

    @contextmanager
    @raise_database_error
    def execute_query(
        self, query: AnyStr, *args: Any, **kwargs: Any
    ) -> Iterator[ClickHouseDBApiCursorImpl]:
        assert isinstance(query, str), "Query must be a string."

        db_args: DictStrAny = kwargs.copy()

        if args:
            query, db_args = _convert_to_old_pyformat(query, args, OperationalError)
            db_args.update(kwargs)

        db_args = self._sanitise_dbargs(db_args)

        with self._conn.cursor() as cursor:
            for query_line in query.split(";"):
                if query_line := self.escape_pct(query_line.strip()):
                    if self._query_settings:
                        # the cursor resets its settings after each query
                        cursor.set_settings(dict(self._query_settings))
                    try:
                        cursor.execute(query_line, db_args)
                    except KeyError as e:
                        raise DatabaseTransientException(OperationalError()) from e

            yield ClickHouseDBApiCursorImpl(cursor)

    def catalog_name(self, quote: bool = True, casefold: bool = True) -> Optional[str]:
        return self._format_identifier(self._make_database_name(), quote, casefold)

    def _make_database_name(
        self, dataset_name: Optional[str] = None, catalog: Optional[str] = None
    ) -> str:
        """The database of `dataset_name` or of the current dataset: the dataset itself in
        `database` mode, otherwise `catalog` or the database of the credentials."""
        if self.dataset_mode == "database":
            return dataset_name or self.dataset_name or catalog or self.credentials.database
        return catalog or self.credentials.database

    def _format_identifier(self, identifier: str, quote: bool, casefold: bool) -> str:
        if casefold:
            identifier = self.capabilities.casefold_identifier(identifier)
        if quote:
            identifier = self.capabilities.escape_identifier(identifier)
        return identifier

    def make_qualified_table_name_path(
        self,
        table_name: Optional[str],
        quote: bool = True,
        casefold: bool = True,
        dataset_name: Optional[str] = None,
        catalog: Optional[str] = None,
    ) -> List[str]:
        # a path has a database and a table, the table name includes the prefix of the dataset
        path = [
            self._format_identifier(
                self._make_database_name(dataset_name, catalog), quote, casefold
            )
        ]
        if table_name:
            table_name = self._make_table_prefix(dataset_name) + table_name
            path.append(self._format_identifier(table_name, quote, casefold))
        return path

    def _get_information_schema_components(self, *tables: str) -> Tuple[str, str, List[str]]:
        components = super()._get_information_schema_components(*tables)
        # clickhouse has a catalogue and no schema but uses catalogue as a schema to query the information schema 🤷
        # so we must disable catalogue search. also note that table name is prefixed with logical "dataset_name"
        return (None, components[0], components[2])

    @classmethod
    def _make_database_exception(cls, ex: Exception) -> Exception:
        if isinstance(ex, clickhouse_driver.dbapi.errors.OperationalError):
            # https://github.com/ClickHouse/ClickHouse/blob/master/src/Common/ErrorCodes.cpp
            TERMINAL_CODES = {44, 47, 57, 82}
            UNDEFINED_RELATION_CODES = {60, 81}

            match = re.match(r"Code: (\d+)\.", str(ex))
            if match:
                code = int(match.group(1))
                if code in TERMINAL_CODES:
                    return DatabaseTerminalException(ex)
                elif code in UNDEFINED_RELATION_CODES:
                    return DatabaseUndefinedRelation(ex)

            return DatabaseTransientException(ex)
        elif isinstance(ex, clickhouse_driver.dbapi.errors.InternalError):
            return DatabaseTransientException(ex)
        elif isinstance(
            ex,
            (
                clickhouse_driver.dbapi.errors.DataError,
                clickhouse_driver.dbapi.errors.ProgrammingError,
                clickhouse_driver.dbapi.errors.IntegrityError,
            ),
        ):
            return DatabaseTerminalException(ex)
        elif cls.is_dbapi_exception(ex):
            return DatabaseTransientException(ex)
        else:
            return ex

    @staticmethod
    def is_dbapi_exception(ex: Exception) -> bool:
        return isinstance(ex, clickhouse_driver.dbapi.Error)

    @staticmethod
    def escape_pct(expr: str) -> str:
        """Returns SQL expression with % characters escaped.

        This doubles % characters used as modulo, wildcard, or literal, but leaves those used in
        placeholders (%s) alone:
        - modulo: 16 % 4  ➜  16 %% 4
        - wildcard: 'test' LIKE '%es%'  ➜  'test' LIKE '%%es%%'
        - literal: '100% sure'  ➜  '100%% sure'
        - placeholder: SELECT %s AS value  ➜  SELECT %s AS value
        """

        return re.sub(r"%(?!\()", "%%", expr)
