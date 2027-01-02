from abc import abstractmethod
import re
import duckdb
from fsspec import AbstractFileSystem
from packaging.version import Version
from pathlib import Path
import sqlglot
import sqlglot.expressions as exp
from urllib.parse import urlparse
import math
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import (
    Any,
    AnyStr,
    ClassVar,
    Collection,
    Dict,
    Final,
    Iterator,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
    Generator,
    Type,
    TYPE_CHECKING,
    cast,
)

from dlt.common import logger
from dlt.common.configuration.specs.hf_credentials import HfCredentials
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.configuration.specs import (
    AwsCredentials,
    AzureCredentials,
    AzureServicePrincipalCredentials,
    AzureServicePrincipalCredentialsWithoutDefaults,
    AzureCredentialsWithoutDefaults,
    GcpCredentials,
)
from dlt.common.destination.client import JobClientBase
from dlt.common.destination.utils import prepare_load_table as _prepare_load_table
from dlt.common.schema import Schema
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.common.schema.utils import merge_columns
from dlt.common.destination.dataset import DBApiCursor

from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.storages.configuration import FileSystemCredentials
from dlt.destinations.exceptions import (
    DatabaseTerminalException,
    DatabaseTransientException,
    DatabaseUndefinedRelation,
)
from dlt.destinations.impl.duckdb.exceptions import IcebergViewException
from dlt.destinations.typing import DBApi, DBTransaction
from dlt.destinations.sql_client import (
    SqlClientBase,
    DBApiCursorImpl,
    TAttachStatement,
    TAttachType,
    WithAttach,
    WithSchemas,
    attach_statement,
    raise_database_error,
    raise_open_connection_error,
)

if TYPE_CHECKING:
    from pandas import DataFrame
    from pyarrow import Table as ArrowTable, RecordBatchReader, Schema as ArrowSchema

from dlt.destinations.impl.duckdb.configuration import (
    NON_ATTACHABLE_LOCATIONS,
    ConnStatement,
    DuckDbBaseCredentials,
    DuckDbClientConfiguration,
    DuckDbCredentials,
)


DUCKDB_VERSION: Final[Version] = Version(duckdb.__version__)
HAS_TO_ARROW_API: Final[bool] = DUCKDB_VERSION >= Version("1.5.0")
"""duckdb 1.5 added `to_arrow_*` on connections and relations and deprecated `fetch_arrow_*`"""
IS_DUCKDB_2: Final[bool] = DUCKDB_VERSION >= Version("2.0.0")
HAS_SUBMIT: Final[bool] = hasattr(duckdb.DuckDBPyConnection, "_submit")
"""duckdb 2 runs one statement to rows, an Arrow table or an Arrow stream with private `_submit`"""


def abort_unread_result(conn: duckdb.DuckDBPyConnection) -> None:
    """Discards a partly read result of `conn` so that the next relation query can run."""
    # duckdb 2 refuses relations while a partly read result is open, older versions have no abort
    abort = getattr(conn, "abort", None)
    if abort is not None:
        abort()


class DuckDB1CursorImpl(DBApiCursorImpl):
    """Reads the DB-API result of a duckdb connection, used before duckdb 2"""

    native_cursor: duckdb.DuckDBPyConnection  # type: ignore
    vector_size: ClassVar[int] = 2048  # vector size is 2048

    @classmethod
    def from_query(
        cls, conn: duckdb.DuckDBPyConnection, query: str, params: Any = None
    ) -> "DuckDB1CursorImpl":
        """Runs `query` with `params` on `conn` and returns a cursor over its result"""
        return cls(conn.execute(query, params))  # type: ignore[arg-type]

    def _get_page_count(self, chunk_size: int) -> int:
        """get the page count for vector size"""
        if chunk_size < self.vector_size:
            return 1
        return math.floor(chunk_size / self.vector_size)

    def iter_df(self, chunk_size: int) -> Generator["DataFrame", None, None]:
        # full frame
        if not chunk_size:
            yield self.native_cursor.fetch_df()
            return
        # iterate
        while True:
            df = self.native_cursor.fetch_df_chunk(self._get_page_count(chunk_size))
            if df.shape[0] == 0:
                break
            yield df

    def iter_arrow(self, chunk_size: int) -> Generator["ArrowTable", None, None]:
        # resolve pa at runtime; `ArrowTable` is a TYPE_CHECKING-only alias above
        from dlt.common.libs.pyarrow import pyarrow as pa

        cursor = self.native_cursor
        if not chunk_size:
            if HAS_TO_ARROW_API:
                table = cursor.to_arrow_table()  # type: ignore[attr-defined,unused-ignore]
            else:
                table = cursor.fetch_arrow_table()  # type: ignore[attr-defined,unused-ignore]
            # duckdb 2 returns nothing once an earlier read took the rows of the result
            if table is not None:
                yield table
            return
        if HAS_TO_ARROW_API:
            reader = cursor.to_arrow_reader(chunk_size)  # type: ignore[attr-defined,unused-ignore]
        else:
            reader = cursor.fetch_record_batch(chunk_size)  # type: ignore[attr-defined,unused-ignore]
        if reader is None:
            return
        for item in reader:
            yield pa.Table.from_batches([item])

    def close(self, *args: Any, **kwargs: Any) -> None:
        # duckdb cursor is just original connection so we cannot close it
        pass


class DuckDB2CursorImpl(DuckDB1CursorImpl):
    """Runs each query once and reads Arrow on duckdb 2 without the copy of a DB-API result"""

    def __init__(
        self, curr: duckdb.DuckDBPyConnection, query: str = None, params: Any = None
    ) -> None:
        # with a `query` nothing ran yet: the first read runs it, on DB-API for rows and with
        # `_submit` for Arrow. without it `curr` holds the result of a statement that already ran
        self._conn = curr
        self._query = query
        self._params = params
        self._ran_now = query is None
        self._arrow_started = False
        self._reader: "RecordBatchReader" = None
        self._pending: "ArrowTable" = None
        self._arrow_schema: "ArrowSchema" = None
        self._columns_schema: TTableSchemaColumns = None
        super().__init__(curr)  # type: ignore[arg-type]

    @classmethod
    def from_query(
        cls, conn: duckdb.DuckDBPyConnection, query: str, params: Any = None
    ) -> "DuckDB1CursorImpl":
        statements = conn.extract_statements(query)
        if len(statements) > 1:
            # duckdb binds parameters to the last statement only, the statements before it run now.
            # run as one script, duckdb 2 returns the result of a SELECT before the last statement
            for statement in statements[:-1]:
                conn.execute(statement)
                conn.complete()  # type: ignore[attr-defined,unused-ignore]
            query = statements[-1].query
        if not statements:
            return cls(conn.execute(query, params))
        if statements[-1].type != duckdb.StatementType.SELECT:
            # a parsed statement is not parsed again
            return cls(conn.execute(statements[-1], params))
        return cls(conn, query=query, params=params)

    @property  # type: ignore[override]
    def native_cursor(self) -> duckdb.DuckDBPyConnection:
        if self._arrow_started:
            raise ValueError(
                "Rows cannot be fetched from a duckdb cursor after arrow data was read from it."
            )
        if self._query is not None:
            query, self._query = self._query, None
            self._conn.execute(query, self._params)
        return self._conn

    @native_cursor.setter
    def native_cursor(self, value: duckdb.DuckDBPyConnection) -> None:
        self._conn = value

    def __getattr__(self, name: str) -> Any:
        # private names are not forwarded to the connection: looking them up must not run the query
        if name.startswith("_"):
            raise AttributeError(name)
        return super().__getattr__(name)

    @property
    def description(self) -> Any:  # type: ignore[override]
        if self._arrow_schema is not None:
            # `native_cursor` refuses rows after arrow was read. type codes are arrow types here
            return [(f.name, f.type, None, None, None, None, None) for f in self._arrow_schema]
        return self.native_cursor.description

    @property
    def columns_schema(self) -> TTableSchemaColumns:
        if self._columns_schema is None:
            super()._set_default_schema_columns()
        return self._columns_schema

    @columns_schema.setter
    def columns_schema(self, value: TTableSchemaColumns) -> None:
        self._columns_schema = value

    def _set_default_schema_columns(self) -> None:
        # the columns come from the description, which runs the query, so they are read on demand
        pass

    def execute(self, *args: Any, **kwargs: Any) -> None:
        self.close()
        self._query = None
        self._ran_now = True
        self._arrow_started = False
        self._arrow_schema = None
        self._columns_schema = None
        self._conn.execute(*args, **kwargs)

    def iter_arrow(self, chunk_size: int) -> Generator["ArrowTable", None, None]:
        if self._query is None and not self._arrow_started:
            # statements that ran in `from_query` and queries whose rows were read stay on DB-API
            yield from super().iter_arrow(chunk_size)
            return
        if not self._arrow_started:
            self._arrow_started = True
            if not chunk_size:
                table = self._read_arrow(None)
                self._arrow_schema = table.schema
                yield table
                return
            self._reader = self._read_arrow(chunk_size)
            self._arrow_schema = self._reader.schema
        if self._reader is None:
            return
        if not chunk_size:
            table = self._take_rows(None)
            reader, self._reader = self._reader, None
            reader.close()
            yield table
            return
        while (table := self._take_rows(chunk_size)) is not None:
            yield table

    def _read_arrow(self, chunk_size: Optional[int]) -> Any:
        """Runs the query once to an Arrow table, or to a reader of `chunk_size` batches"""
        # A partial fetch on the native connection blocks both _submit and sql.
        abort_unread_result(self._conn)
        values = list(self._params) if isinstance(self._params, tuple) else self._params
        if not HAS_SUBMIT:
            # a relation reads the same Arrow but binds the query one more time
            relation = self._conn.sql(self._query, params=values)
            if chunk_size:
                return relation.to_arrow_reader(chunk_size)  # type: ignore[attr-defined,unused-ignore]
            return relation.to_arrow_table()  # type: ignore[attr-defined,unused-ignore]
        if chunk_size:
            # the reader takes over the result and releases the connection when closed
            return self._conn._submit(self._query, values, "stream", chunk_size).arrow_reader()  # type: ignore[attr-defined,unused-ignore]
        result = self._conn._submit(self._query, values, "arrow")  # type: ignore[attr-defined,unused-ignore]
        try:
            return result.arrow_table()
        finally:
            result.close()

    def _take_rows(self, chunk_size: Optional[int]) -> Optional["ArrowTable"]:
        """Takes `chunk_size` rows or, with no `chunk_size`, all remaining rows from the reader"""
        from dlt.common.libs.pyarrow import pyarrow as pa

        # duckdb 2 does not fill batches across files, so batches are joined and sliced here.
        # neither copies the data
        while chunk_size is None or self._pending is None or self._pending.num_rows < chunk_size:
            try:
                batch = self._reader.read_next_batch()
            except StopIteration:
                break
            table = pa.Table.from_batches([batch])
            self._pending = (
                table if self._pending is None else pa.concat_tables([self._pending, table])
            )
        if chunk_size is None:
            chunk = (
                self._pending if self._pending is not None else self._reader.schema.empty_table()
            )
            self._pending = None
        elif self._pending is None or self._pending.num_rows == 0:
            return None
        else:
            chunk, self._pending = self._pending.slice(0, chunk_size), self._pending.slice(
                chunk_size
            )
        return chunk

    def close(self, *args: Any, **kwargs: Any) -> None:
        # an open reader or result blocks the connection. aborting a statement that may write
        # fails an open transaction, so a statement that ran in `from_query` is completed instead
        reader, self._reader = self._reader, None
        self._pending = None
        try:
            if reader is not None:
                reader.close()
        finally:
            if self._ran_now:
                self._conn.complete()  # type: ignore[attr-defined,unused-ignore]
            else:
                self._conn.abort()  # type: ignore[attr-defined,unused-ignore]


# duckdb 2 copies the Arrow output of a DB-API result and binds a relation twice
if IS_DUCKDB_2 and not TYPE_CHECKING:
    DuckDBDBApiCursorImpl = DuckDB2CursorImpl
else:
    DuckDBDBApiCursorImpl = DuckDB1CursorImpl


class DuckDbSqlClient(SqlClientBase[duckdb.DuckDBPyConnection], DBTransaction, WithAttach):
    dbapi: ClassVar[DBApi] = duckdb
    cursor_impl: ClassVar[Type[DuckDBDBApiCursorImpl]] = DuckDBDBApiCursorImpl
    attach_type: ClassVar[TAttachType] = "duckdb"
    RESERVED_CATALOGS: ClassVar[Tuple[str, ...]] = ("memory", "system", "temp")
    SECRET_REFRESH_MARGIN: ClassVar[timedelta] = timedelta(minutes=30)
    """Token lifetime left when the client creates a secret with a frozen token again."""

    def __init__(
        self,
        dataset_name: str,
        staging_dataset_name: str,
        credentials: DuckDbBaseCredentials,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        super().__init__(None, dataset_name, staging_dataset_name, capabilities)
        self._conn: duckdb.DuckDBPyConnection = None
        self.credentials = credentials
        # set additional connection options so derived class can change it
        # TODO: move that to methods that can be overridden, include local_config
        self._pragmas = ["enable_checkpoint_on_shutdown"]
        self._global_config: Dict[str, Any] = {
            "checkpoint_threshold": "1gb",
        }
        if credentials.session_timezone:
            # the database default, which each cloned session inherits and may override
            self._global_config["TimeZone"] = credentials.session_timezone
        # duckdb cannot refresh a token frozen in a secret, so the client creates the secret again
        self._secret_refresh_at: Optional[datetime] = None
        # arguments, not a bound method: a method of this client stored on it forms a cycle
        self._recreate_secret_args: Optional[
            Tuple[str, FileSystemCredentials, Optional[str], bool]
        ] = None

    @raise_open_connection_error
    def open_connection(self) -> duckdb.DuckDBPyConnection:
        self._conn = self.credentials.conn_pool.borrow_conn(
            pragmas=self._pragmas,
            global_config=self._global_config,
            local_config={"search_path": self.fully_qualified_dataset_name()},
        )
        return self._conn

    def close_connection(self) -> None:
        if self._conn:
            self.credentials.conn_pool.return_conn(self._conn)
            self._conn = None

    def attach_statements(
        self, *, alias: str, tables: Optional[Collection[str]] = None
    ) -> List[TAttachStatement]:
        # the statement attaches the whole database file, so `tables` cannot narrow it
        q_db_path = self.capabilities.escape_literal(self.credentials.database)
        q_alias = self.escape_column_name(alias)
        return [attach_statement(f"ATTACH IF NOT EXISTS {q_db_path} AS {q_alias} (READ_ONLY)")]

    def attach(self, alias: str, statements: Sequence[TAttachStatement]) -> None:
        pool = self.credentials.conn_pool
        if alias not in pool.attached_aliases:
            self._raise_on_catalog_collision(alias)
        # from here on the pool replays the statements. `conn` covers the connection already
        # borrowed here
        pool.add_statements(
            [ConnStatement(s["sql"], s["key"]) for s in statements],
            alias=alias,
            conn=self._conn,
        )

    def _raise_on_catalog_collision(self, alias: str) -> None:
        """Raises for an attach alias that shadows a reserved catalog or the primary catalog."""
        folded = self.capabilities.casefold_identifier(alias)
        reserved = {self.capabilities.casefold_identifier(c) for c in self.RESERVED_CATALOGS}
        if folded in reserved:
            raise ValueError(
                f"dlt cannot attach a foreign dataset under `{alias}`, a catalog name that"
                " duckdb reserves."
            )
        if self._conn is None:
            # only an open connection gives the primary catalog name
            return
        try:
            rows = self._conn.execute("SELECT current_database()").fetchall()
        except duckdb.Error:
            rows = None
        row = rows[0] if rows else None
        if row and row[0] and self.capabilities.casefold_identifier(str(row[0])) == folded:
            raise ValueError(
                f"The attach alias `{alias}` is the name of the primary database catalog."
            )

    @contextmanager
    @raise_database_error
    def begin_transaction(self) -> Iterator[DBTransaction]:
        try:
            self._conn.begin()
            yield self
        except Exception:
            # in some cases duckdb rollback the transaction automatically
            try:
                self.rollback_transaction()
            except DatabaseTransientException:
                pass
            raise
        try:
            self.commit_transaction()
        except Exception:
            try:
                self.rollback_transaction()
            except DatabaseTransientException:
                pass
            raise

    @raise_database_error
    def commit_transaction(self) -> None:
        self._conn.commit()

    @raise_database_error
    def rollback_transaction(self) -> None:
        self._conn.rollback()

    @property
    def native_connection(self) -> duckdb.DuckDBPyConnection:
        return self._conn

    def _get_information_schema_components(self, *tables: str) -> Tuple[str, str, List[str]]:
        catalog_name, schema_name, table_names = super()._get_information_schema_components(*tables)
        if catalog_name is None:
            # INFORMATION_SCHEMA lists also the attached databases
            catalog_name = self._conn.execute("SELECT current_database()").fetchall()[0][0]
        return catalog_name, schema_name, table_names

    def execute_sql(
        self, sql: AnyStr, *args: Any, **kwargs: Any
    ) -> Optional[Sequence[Sequence[Any]]]:
        with self.execute_query(sql, *args, **kwargs) as curr:
            if curr.description is None:
                return None
            else:
                return curr.fetchall()

    def _prepare_query(
        self, query: AnyStr, args: Tuple[Any, ...], kwargs: Dict[str, Any]
    ) -> Tuple[str, Any]:
        assert isinstance(query, str)
        self._refresh_expiring_secret()
        db_args = args if args else kwargs if kwargs else None
        if db_args:
            # TODO: must provide much better refactoring of params
            return query.replace("%s", "?"), db_args
        return query, db_args

    @contextmanager
    @raise_database_error
    def execute_query(self, query: AnyStr, *args: Any, **kwargs: Any) -> Iterator[DBApiCursor]:
        sql, db_args = self._prepare_query(query, args, kwargs)

        # we can't duplicate connection because local settings (ie. search path) are lost
        conn = self._conn
        cursor: DuckDBDBApiCursorImpl = None
        try:
            cursor = self.cursor_impl.from_query(conn, sql, db_args)
            yield cursor
        except duckdb.Error:
            # an open result blocks the rollback on duckdb 2
            if cursor is not None:
                cursor.close()
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            if cursor is not None:
                cursor.close()

    def warn_if_catalog_equals_dataset_name(self) -> None:
        """
        Checks if the DuckDB connection's current catalog equals the dataset name (schema).
        """
        try:
            # First try to get the catalog via a function that (if available) returns the current database.
            rows = self._conn.execute("SELECT current_database()").fetchall()
            if rows and len(rows[0]) > 0:
                catalog = rows[0][0]
            else:
                # fallback: use PRAGMA database_list to fetch the first (default) database name.
                rows = self._conn.execute("PRAGMA database_list").fetchall()
                catalog = rows[0][0] if rows else None
        except Exception:
            return

        if catalog is None:
            return

        if catalog == self.dataset_name:
            logger.warning(
                "The current catalog (typically database file name) '%s' is identical to the"
                " dataset name '%s'. This may lead to confusion in the DuckDB binder. Consider"
                " using distinct names. Most typically you use the same name for your pipeline and"
                " dataset or the same name for your destination and the dataset.",
                catalog,
                self.dataset_name,
            )

    def create_secret_name(self, scope: str) -> str:
        regex = re.compile("[^a-zA-Z]")
        escaped_bucket_name = regex.sub("", scope.lower())
        return f"{self.dataset_name}_{escaped_bucket_name}"

    @raise_database_error
    def list_secrets(self) -> Sequence[str]:
        """List secrets that belong to this dataset"""
        secrets = self._conn.execute(
            f"SELECT name FROM duckdb_secrets() WHERE name LIKE '{self.dataset_name}%'"
        ).fetchall()
        return [s[0] for s in secrets]

    @raise_database_error
    def drop_secret(self, secret_name: str) -> None:
        if not secret_name.startswith(self.dataset_name):
            raise ValueError(
                f"Secret name must start with dataset name `{self.dataset_name}`, got"
                f" `{secret_name}`."
            )

        self._conn.execute(f"DROP SECRET {secret_name}")

    @raise_database_error
    def create_secret(
        self,
        scope: str,
        credentials: FileSystemCredentials,
        secret_name: str = None,
        persist_secrets: bool = False,
    ) -> bool:
        #  home dir is a bad choice, it should be more explicit
        if not secret_name:
            secret_name = self.create_secret_name(scope)

        if not secret_name.startswith(self.dataset_name):
            raise ValueError(
                f"Secret name must start with dataset name {self.dataset_name}, got {secret_name}"
            )

        secrets_path = Path(
            self._conn.execute(
                "SELECT current_setting('secret_directory') AS secret_directory"
            ).fetchall()[0][0]
        )

        is_default_secrets_directory = (
            len(secrets_path.parts) >= 2
            and secrets_path.parts[-1] == "stored_secrets"
            and secrets_path.parts[-2] == ".duckdb"
        )

        if is_default_secrets_directory and persist_secrets:
            logger.warn(
                "You are persisting duckdb secrets but are storing them in the default folder"
                f" {secrets_path}. These secrets are saved there unencrypted, we"
                " recommend using a custom secret directory."
            )

        persistent_stmt = ""
        if persist_secrets:
            persistent_stmt = " PERSISTENT "

        recreate_secret_args = (scope, credentials, secret_name, persist_secrets)
        if "@" in scope:
            scope = scope.split("@")[0]

        # a cached token may live shorter than the refresh margin
        sql, expires_at = self._build_secret(
            scope,
            credentials,
            secret_name,
            persistent_stmt,
            persist_secrets,
            cached=not self._secret_expires_soon(),
        )
        if not sql:
            # could not create secret - the filesystem client falls back to fsspec
            return False
        self._conn.execute(";\n".join(sql))
        self._secret_refresh_at = expires_at - self.SECRET_REFRESH_MARGIN if expires_at else None
        self._recreate_secret_args = recreate_secret_args
        return True

    def _secret_expires_soon(self) -> bool:
        """Tells if the frozen token of the secret lives shorter than the refresh margin."""
        refresh_at = self._secret_refresh_at
        return refresh_at is not None and datetime.now(timezone.utc) >= refresh_at

    def _refresh_expiring_secret(self) -> None:
        """Creates the secret again with a new token when its frozen token is about to expire."""
        if self._secret_expires_soon():
            self.create_secret(*self._recreate_secret_args)

    @staticmethod
    def _build_secret_statements(
        scope: str,
        credentials: FileSystemCredentials,
        secret_name: str,
        persistent_stmt: str,
        persist_secrets: bool,
    ) -> List[str]:
        """Builds `CREATE SECRET` statements that the caller keeps, with a new frozen token, see
        `_build_secret`."""
        sql, _ = DuckDbSqlClient._build_secret(
            scope, credentials, secret_name, persistent_stmt, persist_secrets, cached=False
        )
        return sql

    @staticmethod
    def _build_secret(
        scope: str,
        credentials: FileSystemCredentials,
        secret_name: str,
        persistent_stmt: str,
        persist_secrets: bool,
        cached: bool = True,
    ) -> Tuple[List[str], Optional[datetime]]:
        """Builds `CREATE SECRET` statements for `scope`/`credentials`, empty when none apply.
        Returns the statements and the expiry of the token they freeze, if any. With `cached`, a
        frozen gcs token may come from an earlier call.

        Default credentials hand over to DuckDB's `credential_chain` (which refreshes); static
        and external-session credentials are frozen.
        """
        protocol = urlparse(scope).scheme
        sql: List[str] = []
        expires_at: Optional[datetime] = None

        # add secrets required for creating views
        if protocol == "s3":
            aws_creds = cast(AwsCredentials, credentials)

            use_ssl = "true"
            endpoint = aws_creds.endpoint_url or "s3.amazonaws.com"
            if aws_creds.endpoint_url and "http://" in aws_creds.endpoint_url:
                use_ssl = "false"
                endpoint = aws_creds.endpoint_url.replace("http://", "")
            elif aws_creds.endpoint_url and "https://" in aws_creds.endpoint_url:
                endpoint = aws_creds.endpoint_url.replace("https://", "")

            s3_url_style = aws_creds.s3_url_style or "path"

            if (
                isinstance(aws_creds, AwsCredentials)
                and aws_creds.has_default_credentials()
                and not aws_creds.is_external_session()
            ):
                # hand over to DuckDB's credential_chain (REFRESH auto re-resolves the AWS
                # chain on expiry, added in 1.1.0); external sessions are frozen below
                refresh_stmt = (
                    "REFRESH auto," if Version(duckdb.__version__) >= Version("1.1.0") else ""
                )
                sql.append(f"""
                CREATE OR REPLACE {persistent_stmt} SECRET {secret_name} (
                    TYPE S3,
                    PROVIDER credential_chain,
                    {refresh_stmt}
                    REGION '{aws_creds.region_name}',
                    ENDPOINT '{endpoint}',
                    SCOPE '{scope}',
                    URL_STYLE '{s3_url_style}',
                    USE_SSL {use_ssl}
                )""")
            else:
                sess_creds = aws_creds.to_session_credentials()
                session_token = sess_creds["aws_session_token"] or ""
                sql.append(f"""
                CREATE OR REPLACE {persistent_stmt} SECRET {secret_name} (
                    TYPE S3,
                    KEY_ID '{sess_creds["aws_access_key_id"]}',
                    SECRET '{sess_creds["aws_secret_access_key"]}',
                    SESSION_TOKEN '{session_token}',
                    REGION '{aws_creds.region_name}',
                    ENDPOINT '{endpoint}',
                    SCOPE '{scope}',
                    URL_STYLE '{s3_url_style}',
                    USE_SSL {use_ssl}
                )""")

        # azure with storage account creds
        elif protocol in ["az", "abfss"]:
            # the line below solves problems with certificate path lookup on linux
            # see duckdb docs
            sql.append("SET azure_transport_option_type = 'curl'")

            if (
                isinstance(credentials, (AzureCredentials, AzureServicePrincipalCredentials))
                and credentials.has_default_credentials()
            ):
                if credentials.is_external_session():
                    # DuckDB's chain cannot resolve a user-passed credential, so freeze a bearer
                    access_token = credentials.default_credentials().get_token(
                        "https://storage.azure.com/.default"
                    )
                    expires_at = datetime.fromtimestamp(access_token.expires_on, timezone.utc)
                    sql.append(f"""
                    CREATE OR REPLACE {persistent_stmt} SECRET {secret_name} (
                        TYPE AZURE,
                        PROVIDER access_token,
                        ACCESS_TOKEN '{access_token.token}',
                        ACCOUNT_NAME '{credentials.azure_storage_account_name}',
                        SCOPE '{scope}'
                    )""")
                else:
                    # hand over to DuckDB's azure credential_chain (env / workload / managed
                    # identity / az-cli), which refreshes; static branches can't express defaults
                    sql.append(f"""
                    CREATE OR REPLACE {persistent_stmt} SECRET {secret_name} (
                        TYPE AZURE,
                        PROVIDER credential_chain,
                        ACCOUNT_NAME '{credentials.azure_storage_account_name}',
                        SCOPE '{scope}'
                    )""")

            elif isinstance(credentials, AzureCredentialsWithoutDefaults):
                sql.append(f"""
                CREATE OR REPLACE {persistent_stmt} SECRET {secret_name} (
                    TYPE AZURE,
                    CONNECTION_STRING 'AccountName={credentials.azure_storage_account_name};AccountKey={credentials.azure_storage_account_key}',
                    SCOPE '{scope}'
                )""")

            # azure with service principal creds
            elif isinstance(credentials, AzureServicePrincipalCredentialsWithoutDefaults):
                sql.append(f"""
                CREATE OR REPLACE {persistent_stmt} SECRET {secret_name} (
                    TYPE AZURE,
                    PROVIDER SERVICE_PRINCIPAL,
                    TENANT_ID '{credentials.azure_tenant_id}',
                    CLIENT_ID '{credentials.azure_client_id}',
                    CLIENT_SECRET '{credentials.azure_client_secret}',
                    ACCOUNT_NAME '{credentials.azure_storage_account_name}',
                    SCOPE '{scope}'
                )""")

        elif protocol == "hf":
            credentials = cast(HfCredentials, credentials)
            sql.append(f"""
            CREATE OR REPLACE {persistent_stmt} SECRET {secret_name} (
                TYPE HUGGINGFACE,
                TOKEN '{credentials.hf_token}'
            )""")

        elif (
            protocol in ["gs", "gcs"]
            and not persist_secrets
            and Version(duckdb.__version__) >= Version("1.4.0")
        ):
            # DuckDB has no google credential chain, so freeze a bearer token
            token, expires_at = cast(GcpCredentials, credentials).to_gcs_bearer_token(cached)
            sql.append(f"""
            CREATE OR REPLACE SECRET {secret_name} (
                TYPE GCS,
                BEARER_TOKEN '{token}',
                SCOPE '{scope}'
            )""")

        elif persist_secrets:
            raise ValueError(
                "Cannot create persistent secret for filesystem protocol"
                f" `{protocol}`. If you are trying to use persistent secrets"
                " with gs/gcs, please use the s3 compatibility layer."
            )

        return sql, expires_at

    def use_dataset(self) -> None:
        """Makes duckdb schema corresponding to dataset_name the default"""
        fq_name = self.fully_qualified_dataset_name()
        self._conn.execute(f"SET search_path = '{fq_name}'")

    def _register_filesystem(self, fs: AbstractFileSystem, scheme: str) -> None:
        protocols = [fs.protocol] if isinstance(fs.protocol, str) else fs.protocol
        for protocol in protocols:
            if self._conn.filesystem_is_registered(protocol):
                self._conn.unregister_filesystem(protocol)
        self._conn.register_filesystem(fs)
        if scheme not in protocols:
            fs.protocol = scheme
            if self._conn.filesystem_is_registered(fs.protocol):
                self._conn.unregister_filesystem(fs.protocol)
            self._conn.register_filesystem(fs)

    @classmethod
    def _make_database_exception(cls, ex: Exception) -> Exception:
        if isinstance(ex, duckdb.CatalogException):
            if "already exists" in str(ex):
                return DatabaseTerminalException(ex)
            else:
                return DatabaseUndefinedRelation(ex)
        elif isinstance(ex, duckdb.BinderException) and "not found in DuckLakeCatalog" in str(ex):
            return DatabaseUndefinedRelation(ex)
        elif isinstance(ex, duckdb.InvalidInputException):
            if "Catalog Error" in str(ex):
                return DatabaseUndefinedRelation(ex)
            if "Invalid Avro file block count or size" in str(ex):
                return IcebergViewException(
                    ex,
                    "duckdb 2.0 cannot read an Iceberg snapshot without manifests. Older dlt"
                    " versions wrote such snapshots for empty tables. Load data into the table"
                    " to make it readable.",
                )
            # duckdb raises TypeError on malformed query parameters
            return DatabaseTransientException(duckdb.ProgrammingError(ex))
        elif isinstance(ex, duckdb.IOException):
            message = str(ex)
            if (
                "delta" in message and "No files in log segment" in message
            ) or "Path does not exist" in message:
                # delta scanner with no delta data and metadata exist in the location
                return DatabaseUndefinedRelation(ex)
            if "Could not guess Iceberg table version" in message:
                # same but iceberg
                return DatabaseUndefinedRelation(ex)
            if "No files found" in message:
                # glob patterns not found
                return DatabaseUndefinedRelation(ex)
            return DatabaseTransientException(ex)
        elif isinstance(ex, duckdb.InternalException):
            if "INTERNAL Error: Value::LIST(values)" in str(ex):
                return IcebergViewException(
                    ex,
                    "duckdb Iceberg extension raises this error when empty (no data) Iceberg table"
                    " is queried. https://github.com/duckdb/duckdb-iceberg/issues/65",
                )
            else:
                return DatabaseTransientException(ex)
        elif isinstance(
            ex,
            (
                duckdb.OperationalError,
                duckdb.InternalError,
                duckdb.SyntaxException,
                duckdb.ParserException,
            ),
        ):
            return DatabaseTransientException(ex)
        elif isinstance(
            ex,
            (
                duckdb.DataError,
                duckdb.ProgrammingError,
                duckdb.IntegrityError,
                duckdb.NotImplementedException,
            ),
        ):
            return DatabaseTerminalException(ex)
        elif cls.is_dbapi_exception(ex):
            return DatabaseTransientException(ex)
        else:
            return ex

    @staticmethod
    def is_dbapi_exception(ex: Exception) -> bool:
        return isinstance(ex, duckdb.Error)


class WithTableScanners(DuckDbSqlClient, WithSchemas):
    memory_db: duckdb.DuckDBPyConnection = None
    """Internally created in-mem database in case external is not provided. It is never closed:
    closing would kill the connections handed out of it, and duckdb frees the database when the
    last of them is gone"""

    def __init__(
        self,
        remote_client: JobClientBase,
        dataset_name: str,
        cache_db: DuckDbCredentials = None,
        persist_secrets: bool = False,
    ) -> None:
        """Allows to maps data in tables accessed via `remote_client` as VIEWs in duckdb database.
        Creates in memory "cache" database by default or allows for external database via "cache_db".
        Will attempt to create views lazily by parsing SQL queries, identifying tables and adding views
        before execution.
        """
        # if no credentials are passed from the outside
        # we know to keep an in memory instance here
        if not cache_db:
            if persist_secrets:
                raise Exception("Creating persistent secrets for in memory db is not allowed.")
            self.memory_db = duckdb.connect(":memory:")
            cache_db = DuckDbCredentials(self.memory_db)
        if not cache_db.is_resolved():
            # create connection pool
            cache_db.resolve()

        from dlt.destinations.impl.duckdb.factory import duckdb as duckdb_factory

        super().__init__(
            dataset_name=dataset_name,
            staging_dataset_name=None,
            credentials=cache_db,
            capabilities=duckdb_factory().capabilities(
                DuckDbClientConfiguration(credentials=cache_db), naming=remote_client.schema.naming
            ),
        )
        self.remote_client = remote_client
        self.schema = remote_client.schema
        self.schemas: Dict[str, Schema] = {remote_client.schema.name: remote_client.schema}
        self.persist_secrets = persist_secrets
        self._global_config.update(
            {
                "enable_http_metadata_cache": True,
            }
        )

        if Version(duckdb.__version__) >= Version("1.2.0"):
            self._global_config.update(
                {
                    # prevents HEAD command by caching parquet metadata
                    "parquet_metadata_cache": True,
                }
            )

        # views live in this schema, so it must exist before `search_path` names it. `USE` is not
        # necessary here: the pool sets `search_path` on each borrow. a pool-wide `USE` fights the
        # other sql clients that share this cache database
        q_dataset_name = self.fully_qualified_dataset_name()
        self.credentials.conn_pool.add_statements(
            [
                ConnStatement(
                    f"CREATE SCHEMA IF NOT EXISTS {q_dataset_name}", f"schema:{q_dataset_name}"
                )
            ]
        )

    @abstractmethod
    def should_replace_view(self, view_name: str, table_schema: PreparedTableSchema) -> bool:
        """Tells if view `view_name` should be replaced"""
        pass

    @abstractmethod
    def create_view_select(
        self, table_schema: PreparedTableSchema, schema: Schema = None
    ) -> Optional[Tuple[str, str]]:
        """Build the SELECT SQL for a view backed by destination data.

        Returns ``(data_location, select_sql)`` or ``None`` when the view
        cannot be created (e.g. unsupported file format).
        """
        pass

    @abstractmethod
    def can_create_view(self, table_schema: PreparedTableSchema) -> bool:
        """Tells if a view for a table `table_schema` can be created"""
        pass

    def set_schemas(self, schemas: Sequence[Schema]) -> None:
        """Register schemas for multi-schema view creation."""
        self.schemas = {s.name: s for s in schemas}

    def _schemas_for_table(self, table_name: str) -> List[Schema]:
        """Return all schemas that contain `table_name`, in dict order."""
        return [s for s in self.schemas.values() if table_name in s.tables]

    def _table_views(self, tables: Optional[Collection[str]] = None) -> Dict[str, str]:
        """Maps `tables` to views of the same name. When `tables` is `None`, maps every table of
        every schema."""
        if tables is not None:
            return {table_name: table_name for table_name in tables}
        all_tables: Dict[str, str] = {}
        for s in self.schemas.values():
            for table_name in s.tables.keys():
                all_tables.setdefault(table_name, table_name)
        return all_tables

    def create_views_for_all_tables(self) -> None:
        self.create_views_for_tables(self._table_views())

    def _build_pending_views(
        self, tables: Dict[str, str], existing_tables: Set[str]
    ) -> List[Tuple[str, str]]:
        """Builds `(view_name, select_sql)` for each table that needs a view.

        When a table name appears in multiple schemas, views are grouped by
        physical data location.  Co-located schemas get their columns merged
        into a single SELECT; different locations are combined with
        ``UNION ALL BY NAME``.
        """
        # TODO: existing table schemas and sql statements can be cached so we do not have to recompute everything
        #  with every query
        tables_with_data: Set[str] = set()
        for s in self.schemas.values():
            # dlt tables are created eagerly and may not be marked as seen data
            tables_with_data.update(s.dlt_table_names())
            tables_with_data.update(s.data_table_names(seen_data_only=True))

        pending_views: List[Tuple[str, str]] = []

        for table_name, view_name in tables.items():
            if table_name not in tables_with_data:
                continue

            owning_schemas = self._schemas_for_table(table_name)
            if not owning_schemas:
                continue
            prepared_tables = [
                _prepare_load_table(
                    s.tables, s.get_table(table_name), self.remote_client.capabilities
                )
                for s in owning_schemas
            ]
            # building the SELECT lists files or loads table metadata, check the existing view first
            if view_name in existing_tables and not self.should_replace_view(
                view_name, prepared_tables[0]
            ):
                continue

            location_sql: Dict[str, str] = {}
            location_schema: Dict[str, Schema] = {}
            location_table: Dict[str, PreparedTableSchema] = {}

            for s, schema_table in zip(owning_schemas, prepared_tables):
                if not self.can_create_view(schema_table):
                    continue

                result = self.create_view_select(schema_table, s)
                if result is None:
                    continue
                location, select_sql = result

                if location in location_sql:
                    # same physical data — merge columns and regenerate SELECT
                    merge_columns(
                        location_table[location]["columns"],
                        schema_table.get("columns", {}),
                    )
                    regen = self.create_view_select(
                        location_table[location], location_schema[location]
                    )
                    if regen:
                        location_sql[location] = regen[1]
                else:
                    location_sql[location] = select_sql
                    location_schema[location] = s
                    location_table[location] = schema_table

            if not location_sql:
                continue

            pending_views.append((view_name, " UNION ALL BY NAME ".join(location_sql.values())))

        return pending_views

    @raise_database_error
    def create_views_for_tables(self, tables: Dict[str, str]) -> None:
        """Add the required tables as views to the duckdb in memory instance."""
        existing_tables = set(tname[0] for tname in self._conn.execute("SHOW TABLES").fetchall())
        for view_name, final_sql in self._build_pending_views(tables, existing_tables):
            q_view = self.make_qualified_table_name(view_name)
            self._conn.execute(f"CREATE OR REPLACE VIEW {q_view} AS {final_sql}")

    def _attach_extension_statements(self) -> List[str]:
        """Non-secret `INSTALL` and `LOAD` statements that read the data of this scanner from a
        foreign connection. Raises `NotImplementedError` when the scanner needs an fsspec
        filesystem that only this process registers."""
        raise NotImplementedError(f"dlt cannot attach `{type(self).__name__}` with SQL statements.")

    def _attach_secret_statements(self) -> List[str]:
        """Credential-bearing `CREATE SECRET` statements that read the data of this scanner."""
        return []

    def attach_statements(
        self, *, alias: str, tables: Optional[Collection[str]] = None
    ) -> List[TAttachStatement]:
        q_alias = self.escape_column_name(alias)
        q_schema = self.escape_column_name(self.dataset_name)
        # every view costs one list operation on the data location, so this method builds only
        # the views that the query needs. the fresh attach catalog holds nothing, so no view
        # already exists. describing a view is also what tells the scanner which extensions it
        # needs, so this runs before `_attach_extension_statements`
        pending_views = self._build_pending_views(self._table_views(tables), set())
        # extensions load first, then secrets, then the views that reference them by scope
        statements = [attach_statement(s) for s in self._attach_extension_statements()]
        statements += [
            # one key for the whole set: when the client emits the set again, it replaces the
            # rotated credentials
            attach_statement(s, secret=True, key=f"{alias}:secret")
            for s in self._attach_secret_statements()
        ]
        statements.append(attach_statement(f"ATTACH IF NOT EXISTS ':memory:' AS {q_alias}"))
        statements.append(attach_statement(f"CREATE SCHEMA IF NOT EXISTS {q_alias}.{q_schema}"))
        for view_name, select_sql in pending_views:
            q_view = f"{q_alias}.{q_schema}.{self.escape_column_name(view_name)}"
            # the key is the view: data that grew since the last query redefines the view in place
            statements.append(
                attach_statement(f"CREATE OR REPLACE VIEW {q_view} AS {select_sql}", key=q_view)
            )
        return statements

    def _prepare_query(
        self, query: AnyStr, args: Tuple[Any, ...], kwargs: Dict[str, Any]
    ) -> Tuple[str, Any]:
        # DuckDB may read remote file metadata while binding CREATE VIEW.
        sql, db_args = super()._prepare_query(query, args, kwargs)
        # find all tables to preload
        expression = sqlglot.parse_one(sql, read="duckdb")
        load_tables: Dict[str, str] = {}
        for table in expression.find_all(exp.Table):
            # sqlglot has tables without tables ie. schemas are tables
            if not table.this:
                continue
            schema = table.db
            # add only tables that do not have schema prefix or schema prefix is actual dataset
            if not schema or schema.lower() == self.dataset_name.lower():
                load_tables[table.name] = table.name

        if load_tables:
            self.create_views_for_tables(load_tables)
        return sql, db_args

    @staticmethod
    def _iceberg_setup_statements() -> List[str]:
        """Database-scoped SQL that prepares a connection to read iceberg tables."""
        statements = []

        # reading the secret table once makes a persistent secret visible to `iceberg_scan`.
        # https://github.com/duckdb/duckdb_iceberg/issues/83 is fixed upstream, but old duckdb
        # still carries the bug and the statement costs well under a millisecond
        if Version(duckdb.__version__) < Version("1.4.2"):
            statements.append("FROM duckdb_secrets()")
        return statements
