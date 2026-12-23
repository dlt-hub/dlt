"""Reader that fetches Oracle tables as Arrow with `oracledb` data frames"""

import math
from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, Generator, List, Tuple, cast

from dlt.common.exceptions import DependencyVersionException
from dlt.common.libs.sql_alchemy import sa, sqltypes
from dlt.common.time import UTC_NAME
from dlt.common.typing import TDataItem
from dlt.common.utils import assert_min_pkg_version

from dlt.sources.sql_database.native_arrow import (
    NativeArrowNotAvailable,
    NativeArrowReader,
    register_native_arrow_reader,
)

if TYPE_CHECKING:
    from dlt.sources.sql_database.helpers import SelectClause

# marks a column that is read as text, the driver cannot return it exactly
_TEXT = object()

_STRING_TYPES = (
    "DB_TYPE_VARCHAR",
    "DB_TYPE_NVARCHAR",
    "DB_TYPE_CHAR",
    "DB_TYPE_NCHAR",
    "DB_TYPE_CLOB",
    "DB_TYPE_NCLOB",
    # LOBs are fetched inline and described as the LONG types
    "DB_TYPE_LONG",
    "DB_TYPE_LONG_NVARCHAR",
)
_BINARY_TYPES = (
    "DB_TYPE_RAW",
    "DB_TYPE_BLOB",
    "DB_TYPE_LONG_RAW",
)
_TIMESTAMP_TYPES = (
    "DB_TYPE_DATE",
    "DB_TYPE_TIMESTAMP",
    "DB_TYPE_TIMESTAMP_TZ",
    "DB_TYPE_TIMESTAMP_LTZ",
)


def convert_number_text(column: Any) -> Any:
    """Converts `TM9` number texts to decimals with the largest scale in `column`.

    Returns `column` if it has numbers with an exponent or over 76 digits.
    """
    from dlt.common.libs.pyarrow import pyarrow as pa

    pc = pa.compute
    if column.null_count == len(column):
        # the scale comes from values
        return pa.nulls(len(column))
    if not pc.any(pc.match_substring(column, "E")).as_py():
        digits = pc.ascii_ltrim(column, "-")
        point = pc.find_substring(digits, ".")
        length = pc.binary_length(digits)
        is_integer = pc.less(point, 0)
        scale = pc.max(
            pc.if_else(is_integer, 0, pc.subtract(pc.subtract(length, point), 1))
        ).as_py()
        precision = pc.max(pc.if_else(is_integer, length, point)).as_py() + scale
        if precision <= 38:
            return column.cast(pa.decimal128(38, scale))
        if precision <= 76:
            return column.cast(pa.decimal256(76, scale))
    # numbers with an exponent or more digits than any decimal type
    return column


def _get_arrow_type(info: Any) -> Any:
    """Arrow type to request for a described column, `_TEXT` for exact text, `None` if unsupported."""
    from dlt.common.libs.pyarrow import pyarrow as pa

    db_type = info.type.name
    if db_type == "DB_TYPE_NUMBER":
        if info.scale == -127:
            # FLOAT has a binary precision, a NUMBER without precision has any number of digits
            return pa.float64() if info.precision else _TEXT
        # the driver scales decimals with a negative scale wrongly
        if info.scale < 0:
            return _TEXT
        return pa.decimal128(info.precision or 38, info.scale)
    if db_type == "DB_TYPE_BINARY_DOUBLE":
        return pa.float64()
    if db_type == "DB_TYPE_BINARY_FLOAT":
        return pa.float32()
    if db_type in _STRING_TYPES:
        return pa.large_string()
    if db_type in _BINARY_TYPES:
        return pa.large_binary()
    if db_type in _TIMESTAMP_TYPES:
        # nanoseconds from the driver are truncated and wrap around outside of 1677-2262
        return pa.timestamp("us")
    if db_type == "DB_TYPE_BOOLEAN":
        return pa.bool_()
    return None


class OracleArrowReader(NativeArrowReader):
    """Reads Arrow batches from Oracle with `oracledb` data frames.

    Queries with columns that the driver cannot convert exactly are read as SQLAlchemy rows.
    """

    # existing pipelines keep converting rows
    enabled_by_default = False

    def read_batches(
        self, query: "SelectClause", backend_kwargs: Dict[str, Any]
    ) -> Generator[TDataItem, None, None]:
        with self.loader.engine.connect() as conn:
            raw = getattr(conn.connection, "dbapi_connection", None) or conn.connection
            yield from self._fetch_batches(raw, *self._prepare_query(raw, query))

    def _compile_query(self, query: "SelectClause") -> str:
        """SQL with literal values, raises `NativeArrowNotAvailable` if a value has no exact literal."""

        def reject_inexact_literal(value: Any, sql_type: Any) -> None:
            # SQLAlchemy renders the offset of an aware datetime into the literal, Oracle rejects it
            if (
                isinstance(value, datetime)
                and value.tzinfo is not None
                and isinstance(sql_type, sqltypes.DateTime)
            ):
                raise NativeArrowNotAvailable(
                    "a timezone aware value compared with a DATE or TIMESTAMP"
                )
            if isinstance(value, float) and not math.isfinite(value):
                raise NativeArrowNotAvailable(f"`{value}` has no SQL literal")
            # a literal without the N prefix loses characters outside of the database charset
            if (
                isinstance(value, str)
                and not value.isascii()
                and isinstance(sql_type, (sqltypes.NVARCHAR, sqltypes.NCHAR))
            ):
                raise NativeArrowNotAvailable("a national character value is compared")
            # rendered as text, which Oracle compares with the hex digits of a RAW column
            if isinstance(value, (bytes, bytearray, memoryview)):
                raise NativeArrowNotAvailable("a binary value is compared")
            if isinstance(value, tuple):
                raise NativeArrowNotAvailable("tuples of values are compared")

        def reject_inexact_literals(element: Any) -> None:
            value = element.effective_value
            for item in value if element.expanding and value is not None else [value]:
                reject_inexact_literal(item, element.type)

        sa.sql.visitors.traverse(query, {}, {"bindparam": reject_inexact_literals})
        try:
            return self.loader.compile_query(query)
        except NotImplementedError as ex:
            raise NativeArrowNotAvailable(str(ex)) from ex

    def _normalize_name(self, name: str) -> str:
        return cast(str, cast(Any, self.loader.engine.dialect).normalize_name(name))

    def _get_result_types(self, raw: Any, sql: str) -> Tuple[Dict[str, Any], List[str]]:
        """Arrow types of the result columns and the names of columns read as text."""
        from dlt.common.libs.pyarrow import pyarrow as pa

        with raw.cursor() as cursor:
            cursor.parse(sql)
            columns = list(cursor.description)
        self._reject_duplicate_names([info.name for info in columns])

        arrow_types: Dict[str, Any] = {}
        text_columns: List[str] = []
        for info in columns:
            arrow_type = _get_arrow_type(info)
            if arrow_type is None:
                raise NativeArrowNotAvailable(
                    f"column `{info.name}` of type {info.type.name} cannot be read as Arrow"
                )
            if arrow_type is _TEXT:
                text_columns.append(self._normalize_name(info.name))
                arrow_type = pa.large_string()
            arrow_types[info.name] = arrow_type
        return arrow_types, text_columns

    def _prepare_query(self, raw: Any, query: "SelectClause") -> Tuple[str, Any, List[str]]:
        """SQL, Arrow schema and text columns to fetch `query` as Arrow."""
        from dlt.common.libs.pyarrow import pyarrow as pa

        try:
            # older versions have data frames without `requested_schema`
            assert_min_pkg_version("oracledb", "3.4.0")
        except DependencyVersionException as ex:
            raise NativeArrowNotAvailable(str(ex)) from ex
        if not isinstance(query, sa.sql.Select):
            raise NativeArrowNotAvailable("the query is not a SELECT statement")
        sql = self._compile_query(query)
        arrow_types, text_columns = self._get_result_types(raw, sql)

        if text_columns:
            selected = list(query.selected_columns)
            if not set(text_columns) <= {column.name for column in selected}:
                raise NativeArrowNotAvailable("numbers without precision are computed in the query")
            # TO_CHAR keeps all digits of a number, which the driver would return as float.
            # the session may use another decimal separator
            query = query.with_only_columns(
                *(
                    (
                        sa.func.to_char(
                            column, "TM9", "NLS_NUMERIC_CHARACTERS='.,'", type_=sa.String
                        ).label(column.name)
                        if column.name in text_columns
                        else column
                    )
                    for column in selected
                )
            )
            sql = self._compile_query(query)
            arrow_types, still_text = self._get_result_types(raw, sql)
            if still_text:
                raise NativeArrowNotAvailable("numbers cannot be read as text")
        return sql, pa.schema(list(arrow_types.items())), text_columns

    def _fetch_batches(
        self, raw: Any, sql: str, schema: Any, text_columns: List[str]
    ) -> Generator[TDataItem, None, None]:
        from dlt.common.libs.pyarrow import pyarrow as pa
        from dlt.sources.sql_database.helpers import OracleUTCTimestamp

        utc_columns = [
            column.name
            for column in self.loader.table.columns
            if isinstance(column.type, OracleUTCTimestamp)
        ]
        for data_frame in raw.fetch_df_batches(
            sql, size=self.loader.chunk_size, fetch_decimals=True, requested_schema=schema
        ):
            table = pa.table(data_frame)
            if table.num_rows == 0:
                continue
            table = table.rename_columns([self._normalize_name(n) for n in table.column_names])
            for idx, name in enumerate(table.column_names):
                if name in utc_columns:
                    # SYS_EXTRACT_UTC in the query returns the instant as a plain timestamp
                    values = table.column(idx).cast(pa.timestamp("us", UTC_NAME))
                elif name in text_columns:
                    values = convert_number_text(table.column(idx))
                else:
                    continue
                table = table.set_column(idx, name, values)
            yield table


register_native_arrow_reader("oracle+oracledb", OracleArrowReader)
