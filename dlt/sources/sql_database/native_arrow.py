"""Readers that fetch Arrow tables straight from the database driver"""

import uuid
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, ClassVar, Dict, Generator, Optional, Sequence, Type, cast

from dlt.common import logger
from dlt.common.exceptions import DltException, MissingDependencyException
from dlt.common.time import UTC_NAME
from dlt.common.typing import TDataItem

from dlt.sources.sql_database.arrow_helpers import cast_arrow_to_columns

if TYPE_CHECKING:
    from dlt.common.libs.sql_alchemy import Engine
    from dlt.sources.sql_database.helpers import BaseTableLoader, SelectClause


class NativeArrowNotAvailable(DltException):
    """The driver cannot read the query as Arrow."""


class NativeArrowReader(ABC):
    """Reads the query of a table loader as Arrow tables straight from the driver.

    Implement `read_batches` and register the class with `register_native_arrow_reader`, or return
    it from `get_native_arrow_reader_class` of your table loader.

    Args:
        loader: Table loader with the engine, the reflected table, column hints and chunk size.
    """

    enabled_by_default: ClassVar[bool] = True
    """Used when `native_arrow` is not set in `backend_kwargs`."""

    def __init__(self, loader: "BaseTableLoader") -> None:
        self.loader = loader

    @abstractmethod
    def read_batches(
        self, query: "SelectClause", backend_kwargs: Dict[str, Any]
    ) -> Generator[TDataItem, None, None]:
        """Yields Arrow tables with the results of `query`.

        The generator is closed when the loader stops early, release the connection in it.

        Raises:
            NativeArrowNotAvailable: If the driver cannot read `query`. Raise it before the first
                table, the loader then reads rows instead.
        """

    def convert_batch(self, table: TDataItem, backend_kwargs: Dict[str, Any]) -> TDataItem:
        """Casts columns with a type hint to the types that converted rows have.

        Columns without a hint, ie. all columns on the `minimal` reflection level, keep the type of
        the driver, except UUIDs which are always text. Override to change the conversion.
        """
        return cast_arrow_to_columns(table, self.loader.columns, backend_kwargs.get("tz", UTC_NAME))

    @staticmethod
    def _reject_duplicate_names(names: Sequence[str]) -> None:
        # rows keep the first of columns with the same name, a table cannot select by such a name
        if len(set(names)) != len(names):
            raise NativeArrowNotAvailable("the query has duplicate column names")


NATIVE_ARROW_READER_REGISTRY: Dict[str, Type[NativeArrowReader]] = {}
"""Maps `dialect+driver` or dialect name to the reader class that handles it."""


def register_native_arrow_reader(dialect_name: str, reader_class: Type[NativeArrowReader]) -> None:
    """Register a reader that the `pyarrow` backend uses for connections of a SQLAlchemy dialect.

    Args:
        dialect_name: Dialect with a driver (ie. `mssql+mssqlpython`), or without one
            (ie. `postgresql`) to handle all drivers that have no reader of their own.
        reader_class: A subclass of `NativeArrowReader`.

    Raises:
        ValueError: If `reader_class` is not a subclass of `NativeArrowReader`.
    """
    if not issubclass(reader_class, NativeArrowReader):
        raise ValueError(
            f"Invalid native Arrow reader: `{reader_class.__name__}`. "
            "Must be a subclass of `NativeArrowReader`."
        )
    NATIVE_ARROW_READER_REGISTRY[dialect_name] = reader_class


def get_native_arrow_reader_class(engine: "Engine") -> Optional[Type[NativeArrowReader]]:
    """Look up the reader class registered for the dialect and driver of `engine`."""
    dialect = engine.dialect
    return NATIVE_ARROW_READER_REGISTRY.get(
        f"{dialect.name}+{dialect.driver}"
    ) or NATIVE_ARROW_READER_REGISTRY.get(dialect.name)


class MssqlPythonArrowReader(NativeArrowReader):
    """Reads Arrow with `arrow_reader` of the mssql-python cursor."""

    def read_batches(
        self, query: "SelectClause", backend_kwargs: Dict[str, Any]
    ) -> Generator[TDataItem, None, None]:
        from dlt.common.libs.pyarrow import pyarrow as pa, truncate_nanoseconds

        # no `yield_per`: SQLAlchemy would fetch the first row before the driver takes the cursor
        with self.loader.engine.connect() as conn:
            result = conn.execute(query)
            try:
                cursor = result.cursor
                if not hasattr(cursor, "arrow_reader"):
                    raise NativeArrowNotAvailable(
                        "the installed mssql-python has no `arrow_reader`, upgrade it to read Arrow"
                    )
                self._reject_duplicate_names([d[0] for d in cursor.description])
                # the driver returns upper case guids, SQLAlchemy returns them in lower case
                guid_columns = [d[0] for d in cursor.description if d[1] is uuid.UUID]
                driver = cast(Any, conn.dialect).dbapi
                try:
                    reader = cursor.arrow_reader(batch_size=self.loader.chunk_size)
                except (RuntimeError, driver.NotSupportedError) as ex:
                    # ie. `sql_variant` and `vector` columns are not supported
                    raise NativeArrowNotAvailable(str(ex)) from ex
                try:
                    for batch in reader:
                        if batch.num_rows == 0:
                            continue
                        table = pa.Table.from_batches([batch])
                        for idx, field in enumerate(table.schema):
                            values = table.column(idx)
                            if field.name in guid_columns:
                                values = pa.compute.ascii_lower(values)
                            elif pa.types.is_uint8(field.type):
                                # `dlt` stores 8 bit integers as signed, TINYINT is not
                                values = values.cast(pa.int16())
                            else:
                                continue
                            table = table.set_column(idx, field.with_type(values.type), values)
                        yield truncate_nanoseconds(table)
                finally:
                    reader.close()
            finally:
                result.close()


register_native_arrow_reader("mssql+mssqlpython", MssqlPythonArrowReader)


class ConnectorXArrowReader(NativeArrowReader):
    """Reads Arrow with ConnectorX, which opens its own connection."""

    def read_batches(
        self, query: "SelectClause", backend_kwargs: Dict[str, Any]
    ) -> Generator[TDataItem, None, None]:
        try:
            import connectorx as cx
        except ImportError:
            raise MissingDependencyException("Connector X table backend", ["connectorx"])

        from dlt.common.libs.pyarrow import pyarrow as pa, cast_connectorx_temporal_columns

        # default settings
        backend_kwargs = {
            "protocol": "binary",
            **backend_kwargs,
        }

        is_streaming = False
        if "return_type" in backend_kwargs:
            if backend_kwargs["return_type"] == "arrow_stream":
                is_streaming = True
                backend_kwargs["batch_size"] = backend_kwargs.get(
                    "batch_size", self.loader.chunk_size
                )
        else:
            backend_kwargs["return_type"] = "arrow"

        conn = backend_kwargs.pop("conn", self.loader.get_connection_url())
        query_str = self.loader.compile_query(query)
        logger.info(f"Executing query on ConnectorX: {query_str}")

        if is_streaming:
            record_reader = cx.read_sql(conn, query_str, **backend_kwargs)
            self._warn_on_decimal_precision_loss(record_reader.schema)
            for record_batch in record_reader:
                table = pa.Table.from_batches((record_batch,), schema=record_batch.schema)
                yield cast_connectorx_temporal_columns(table)
        else:
            df = cx.read_sql(conn, query_str, **backend_kwargs)
            if isinstance(df, pa.Table):
                self._warn_on_decimal_precision_loss(df.schema)
            if len(df) > self.loader.chunk_size:
                logger.info(
                    f"The size of the dataset being loaded is more than {self.loader.chunk_size},"
                    " consider using streaming mode (see"
                    " https://dlthub.com/docs/dlt-ecosystem/verified-sources/sql_database"
                    "/configuration#connectorx)"
                )
            yield df

    def convert_batch(self, table: TDataItem, backend_kwargs: Dict[str, Any]) -> TDataItem:
        from dlt.common.libs.pyarrow import pyarrow as pa, set_plus0000_timezone_to_utc

        # tables of existing pipelines have the types of connectorx. `return_type` may be pandas
        return set_plus0000_timezone_to_utc(table) if isinstance(table, pa.Table) else table

    def _warn_on_decimal_precision_loss(self, arrow_schema: Any) -> None:
        """Warns when reflected decimal columns are returned as floats or with a smaller scale."""
        from dlt.common.libs.pyarrow import pyarrow as pa

        lossy_columns = []
        for field in arrow_schema:
            column = self.loader.columns.get(field.name)
            if not column or column.get("data_type") != "decimal":
                continue
            if pa.types.is_floating(field.type) or (
                pa.types.is_decimal(field.type) and column.get("scale", 0) > field.type.scale
            ):
                lossy_columns.append(
                    f"`{field.name}` decimal({column.get('precision')},{column.get('scale')}) ->"
                    f" {field.type}"
                )
        if lossy_columns:
            logger.warning(
                f"ConnectorX returned decimal columns of table `{self.loader.table.name}` with"
                " lower"
                f" precision than reflected from the source database: {', '.join(lossy_columns)}."
                " Values are rounded to the returned scale or converted to floating point. Use the"
                " `pyarrow` backend for this table or read it from a view that casts the columns."
                " See https://dlthub.com/docs/dlt-ecosystem/verified-sources/sql_database"
                "/troubleshooting#decimals-and-money-types-with-connectorx"
            )
