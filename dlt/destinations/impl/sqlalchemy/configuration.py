import os
import threading
import warnings
import weakref
from typing import TYPE_CHECKING, ClassVar, List, Optional, Any, Final, Type, Dict, Union
import dataclasses

from dlt.common import logger
from dlt.common.configuration import configspec
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.common.configuration.specs.base_configuration import NotResolved
from dlt.common.destination.client import (
    DestinationClientConfiguration,
    DestinationClientDwhConfiguration,
)
from dlt.common.storages.configuration import WithLocalFiles
from dlt.common.typing import Annotated
from dlt.common.utils import digest128
from dlt.common.warnings import DltDeprecationWarning

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine, Dialect, Connection


class ManagedEngine:
    """Thread-safe engine lifecycle with ref-counted connection borrowing.

    Owned engines (created from URL) are disposed when the last borrowed
    connection is returned. External engines are never disposed.
    """

    def __init__(
        self,
        credentials: "SqlalchemyCredentials",
        engine: Optional["Engine"] = None,
    ) -> None:
        # the credentials own this engine. a strong reference back forms a cycle that keeps the
        # engine until a gc pass
        self._credentials: "SqlalchemyCredentials" = weakref.proxy(credentials)
        self._conn_lock = threading.RLock()
        self._conn_borrows: int = 0
        if engine is not None:
            # external engine — not owned, not disposed by us
            self._engine: Optional["Engine"] = engine
            self._conn_owner: bool = False
        else:
            # owned engine — lazily created, disposed when refcount hits 0
            self._engine = None
            self._conn_owner = True

    @property
    def engine(self) -> "Engine":
        """Lazily creates the engine for owned instances, returns external engine otherwise."""
        from dlt.common.libs.sql_alchemy import sa

        if self._engine is None:
            engine_kwargs = self._credentials._resolve_engine_kwargs()
            self._engine = sa.create_engine(
                self._credentials.to_url().render_as_string(hide_password=False),
                **engine_kwargs,
            )
        return self._engine

    def borrow_conn(self) -> "Connection":
        """Borrow a connection from the engine. Must be returned via return_conn."""
        with self._conn_lock:
            engine_ = self.engine
            self._conn_borrows += 1
        try:
            return engine_.connect()
        except Exception:
            with self._conn_lock:
                self._conn_borrows -= 1
                if self._conn_borrows == 0 and self._conn_owner:
                    self._dispose_engine()
            raise

    def return_conn(self, borrowed_conn: "Connection") -> None:
        """Return a borrowed connection. Disposes owned engine when refcount hits 0."""
        with self._conn_lock:
            borrowed_conn.close()
            assert self._conn_borrows > 0, "Returning connection when borrows is 0"
            self._conn_borrows -= 1
            if self._conn_borrows == 0 and self._conn_owner:
                self._dispose_engine()

    def _dispose_engine(self) -> None:
        if self._conn_borrows > 0:
            warnings.warn(
                f"Disposing engine {self._engine.url} with {self._conn_borrows} open conns.",
                stacklevel=2,
            )
        if self._engine:
            self._engine.dispose()
            self._engine = None


@configspec(init=False)
class SqlalchemyCredentials(ConnectionStringCredentials):
    engine_kwargs: Optional[Dict[str, Any]] = None
    """Additional keyword arguments passed to `sqlalchemy.create_engine`"""

    engine_args: Optional[Dict[str, Any]] = None
    """DEPRECATED: use engine_kwargs instead"""

    managed_engine: Annotated[Optional[ManagedEngine], NotResolved()] = None

    def __init__(
        self, connection_string: Optional[Union[str, Dict[str, Any], "Engine"]] = None
    ) -> None:
        super().__init__(connection_string)  # type: ignore[arg-type]

    def copy(self: "SqlalchemyCredentials") -> "SqlalchemyCredentials":
        new_obj = super().copy()
        # copy always holds the engine as unmanaged (never disposes)
        if self.managed_engine is not None and self.managed_engine._engine is not None:
            new_obj.managed_engine = ManagedEngine(new_obj, engine=self.managed_engine._engine)
        else:
            new_obj.managed_engine = None
        return new_obj

    def _resolve_engine_kwargs(self) -> Dict[str, Any]:
        if self.engine_kwargs and self.engine_args:
            raise ValueError(
                "Both engine_kwargs and engine_args were provided. Use engine_kwargs only."
            )

        if self.engine_args and not self.engine_kwargs:
            warnings.warn(
                DltDeprecationWarning(
                    "`engine_args` is deprecated; use `engine_kwargs` instead",
                    since="1.21.0",
                ),
                stacklevel=2,
            )
            return self.engine_args

        return self.engine_kwargs or {}

    def parse_native_representation(self, native_value: Any) -> None:
        from sqlalchemy.engine import Engine

        if isinstance(native_value, Engine):
            # triggers setter which creates ManagedEngine wrapping external engine
            self.engine = native_value
            super().parse_native_representation(
                native_value.url.render_as_string(hide_password=False)
            )
        else:
            super().parse_native_representation(native_value)

    def _ensure_managed_engine(self) -> ManagedEngine:
        """Lazily create ManagedEngine on first access."""
        if self.managed_engine is None:
            external = getattr(self, "_external_engine", None)
            self.managed_engine = ManagedEngine(self, engine=external)
        return self.managed_engine

    @property
    def engine(self) -> Optional["Engine"]:
        return self._ensure_managed_engine().engine

    @engine.setter
    def engine(self, value: "Engine") -> None:
        # backward compat: create ManagedEngine wrapping external engine
        self._external_engine = value
        self.managed_engine = ManagedEngine(self, engine=value)

    @property
    def is_external_engine(self) -> bool:
        """True when credentials wrap a user-provided engine that dlt does not own."""
        return self.managed_engine is not None and not self.managed_engine._conn_owner

    def get_dialect_class(self) -> Optional[Type["Dialect"]]:
        if not self.drivername:
            return None
        if engine := self.engine:
            return type(engine.dialect)
        return self.to_url().get_dialect()  # type: ignore[attr-defined,no-any-return]

    def get_backend_name(self) -> str:
        if not self.drivername:
            return None
        return self.to_url().get_backend_name()

    @staticmethod
    def is_memory_database(database: Optional[str], query: Optional[Dict[str, Any]] = None) -> bool:
        """Detect if the given database/query represent an in-memory SQLite database.

        Handles the following forms:
        - Classic: ``:memory:``
        - URI: ``file:<name>?mode=memory&cache=shared&uri=true``

        NOTE: empty/None database is NOT considered in-memory here because dlt's
        configuration system resolves it to a default file path.
        """
        if database == ":memory:":
            return True
        # URI format: file:<name> with mode=memory and uri=true in query params
        # uri=true is required for pysqlite to interpret the database as a URI
        if (
            database
            and database.startswith("file:")
            and query
            and query.get("mode") == "memory"
            and str(query.get("uri", "")).lower() == "true"
        ):
            return True
        return False

    __config_gen_annotations__: ClassVar[List[str]] = [
        "database",
        "port",
        "username",
        "password",
        "host",
    ]


SQLITE_DB_NAME_PAT = "%s.db"
DUCKDB_DB_NAME_PAT = "%s.duckdb"


@configspec
class SqlalchemyClientConfiguration(WithLocalFiles, DestinationClientDwhConfiguration):
    destination_type: Final[str] = dataclasses.field(default="sqlalchemy", init=False, repr=False, compare=False)  # type: ignore
    credentials: SqlalchemyCredentials = None
    """SQLAlchemy connection string"""
    create_unique_indexes: bool = False
    """Whether UNIQUE constrains should be created"""
    create_primary_keys: bool = False
    """Whether PRIMARY KEY constrains should be created"""

    engine_kwargs: Dict[str, Any] = dataclasses.field(default_factory=dict)
    """Additional keyword arguments passed to `sqlalchemy.create_engine`"""

    engine_args: Dict[str, Any] = dataclasses.field(default_factory=dict)
    """DEPRECATED: use engine_kwargs instead"""

    def get_dialect_class(self) -> Type["Dialect"]:
        return self.credentials.get_dialect_class()

    def get_backend_name(self) -> str:
        return self.credentials.get_backend_name()

    def on_resolved(self) -> None:
        if self.engine_kwargs and self.engine_args:
            raise ValueError(
                "Both engine_kwargs and engine_args were provided. Use engine_kwargs only."
            )

        if self.engine_args and not self.engine_kwargs:
            warnings.warn(
                DltDeprecationWarning(
                    "`engine_args` is deprecated; use `engine_kwargs` instead",
                    since="1.21.0",
                ),
                stacklevel=2,
            )
            self.engine_kwargs = self.engine_args

        if self.engine_kwargs and not self.credentials.engine_kwargs:
            self.credentials.engine_kwargs = self.engine_kwargs

        # resolve local file path for file-based backends
        if self.credentials.drivername in ("sqlite", "duckdb"):
            db = self.credentials.database
            # skip in-memory databases and special locations like motherduck (md:)
            if not SqlalchemyCredentials.is_memory_database(db, self.credentials.query) and not (
                db or ""
            ).startswith("md:"):
                if self.credentials.is_external_engine:
                    # external engines are never rebuilt from credentials: keep the engine's
                    # database so data_location() reports the file actually written to
                    if db and not os.path.isabs(db):
                        self.credentials.database = os.path.abspath(db)
                elif not db or not os.path.isabs(db):
                    name_pat = (
                        SQLITE_DB_NAME_PAT
                        if self.credentials.drivername == "sqlite"
                        else DUCKDB_DB_NAME_PAT
                    )
                    self.credentials.database = os.path.normpath(
                        self.make_location(db or None, name_pat)
                    )

    def _server_location(self) -> str:
        """Returns database file path for file-based backends, otherwise host:port."""
        if not self.credentials:
            return ""

        if self.get_backend_name() in ("sqlite", "duckdb"):
            # each in-memory database is a separate database
            if SqlalchemyCredentials.is_memory_database(
                self.credentials.database, self.credentials.query
            ):
                return ""
            return self.credentials.database or ""

        if self.credentials.host:
            # NOTE: default-vs-explicit port mismatches may reject otherwise valid joins
            if self.credentials.port:
                return f"{self.credentials.host}:{self.credentials.port}"
            return self.credentials.host
        return ""

    def fingerprint(self) -> str:
        """Returns a fingerprint of the physical SQLAlchemy location."""
        server_location = self._server_location()
        if server_location:
            return digest128(server_location)
        return ""

    def data_location(self) -> str:
        """Returns the server location. The dialect narrows this location to the data that one
        query engine accesses."""
        backend = self.get_backend_name()
        if not backend or not self.credentials:
            self._no_data_location("the configuration has no connection string")
        server_location = self._server_location()
        if not server_location:
            if SqlalchemyCredentials.is_memory_database(
                self.credentials.database, self.credentials.query
            ):
                # the database lives in the engine, so the engine is the only identity
                managed = self.credentials._ensure_managed_engine()
                handle = managed._engine if managed._engine is not None else managed
                return f"{backend}://:memory:{hex(id(handle))}"
            self._no_data_location("the connection string identifies no host or database")
        location = f"{backend}://{server_location}"

        if backend == "sqlite":
            # every dataset is a separate database file. a query engine attaches only its own file
            return f"{location}#{self.dataset_name}"
        if backend in ("mysql", "mssql", "duckdb"):
            # database is schema-like here, so a query engine reads across the databases of the
            # server. a duckdb file is the whole location already, and its database repeats the path
            return location
        # remaining dialects (postgresql, oracle, db2, unknown) bind a query engine to a single
        # database: oracle needs db links and db2 needs federation to query across databases
        database = self.credentials.database
        if not database and backend == "oracle":
            # oracle connects to a service name given in the query (`?service_name=...`) instead
            # of a SID in the database part of the url
            database = (self.credentials.query or {}).get("service_name")
        if not database:
            self._no_data_location(f"the `{backend}` connection string identifies no database")
        return f"{location}/{database}"
