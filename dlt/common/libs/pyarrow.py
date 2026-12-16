import base64
import gzip
import uuid
from binascii import hexlify
from datetime import time  # noqa: I251
from functools import lru_cache
from typing import (
    Any,
    Dict,
    Mapping,
    NamedTuple,
    Tuple,
    Optional,
    Union,
    Callable,
    Iterable,
    Iterator,
    Sequence,
    List,
    Literal,
)

from dlt import version
from dlt.common.exceptions import MissingDependencyException, DltException, TerminalException
from dlt.common.schema.typing import C_DLT_ID, C_DLT_LOAD_ID, TColumnSchema, TTableSchemaColumns
from dlt.common import logger
from dlt.common.json import json, custom_encode, map_nested_values_in_place
from dlt.common.arithmetics import resolve_decimal_precision
from dlt.common.destination.capabilities import DestinationCapabilitiesContext
from dlt.common.schema.typing import TColumnType
from dlt.common.schema.utils import is_nullable_column, dlt_load_id_column
from dlt.common.time import UTC_NAME, get_context_timezone_name, get_precision_from_datetime_unit
from dlt.common.typing import AnyType, StrStr, TFileOrPath, TDataItems
from dlt.common.normalizers.naming import NamingConvention

try:
    import pyarrow
    import pyarrow.parquet
    import pyarrow.compute
    from pyarrow.parquet import ParquetFile
    from pyarrow import Table
except ModuleNotFoundError:
    raise MissingDependencyException(
        "dlt pyarrow helpers",
        [f"{version.DLT_PKG_NAME}[parquet]"],
        "Install pyarrow to be allowed to load arrow tables, pandas DataFrames and to use parquet"
        " files.",
    )

import ctypes

TAnyArrowItem = Union[pyarrow.Table, pyarrow.RecordBatch]

ARROW_DECIMAL_MAX_PRECISION = 76
ARROW_UUID_EXTENSION_NAME = "arrow.uuid"

TArrowPromoteOptions = Literal["default", "permissive"]
"""How `pyarrow.unify_schemas` reconciles types that differ between schemas."""


class UnsupportedArrowTypeException(DltException):
    """Exception raised when Arrow type conversion failed.

    The setters are used to update the exception with more context
    such as the relevant field and tablea it is caught downstream.
    """

    def __init__(
        self,
        arrow_type: pyarrow.DataType,
        field_name: Optional[str] = None,
        table_name: Optional[str] = None,
    ) -> None:
        self.arrow_type = arrow_type
        self._field_name = field_name if field_name else ""
        self._table_name = table_name if table_name else ""

        msg = self.generate_message(self.arrow_type, self._field_name, self._table_name)
        super().__init__(msg)

    @staticmethod
    def generate_message(arrow_type: pyarrow.DataType, field_name: str, table_name: str) -> str:
        msg = f"Arrow type `{arrow_type}`"
        if field_name:
            msg += f" for field `{field_name}`"
        if table_name:
            msg += f" in table `{table_name}`"

        msg += (
            " is unsupported by dlt. See documentation:"
            " https://dlthub.com/docs/dlt-ecosystem/verified-sources/arrow-pandas#supported-arrow-data-types"
        )
        return msg

    def _update_message(self) -> None:
        """Modify the `Exception.args` tuple to update message."""
        msg = self.generate_message(self.arrow_type, self.field_name, self.table_name)
        self.args = (msg,)  # must be a tuple

    @property
    def field_name(self) -> str:
        return self._field_name

    @field_name.setter
    def field_name(self, value: str) -> None:
        self._field_name = value
        self._update_message()

    @property
    def table_name(self) -> str:
        return self._table_name

    @table_name.setter
    def table_name(self, value: str) -> None:
        self._table_name = value
        self._update_message()


class IncompatibleArrowFilesException(DltException, TerminalException):
    """Exception raised when schemas of local arrow files cannot be unified."""

    def __init__(self, file_paths: Sequence[str], reason: str) -> None:
        self.file_paths = file_paths
        self.reason = reason
        super().__init__(
            f"dlt cannot read files {list(file_paths)} as one dataset: {reason}. dlt does not"
            " coerce types of arrow data, yield the conflicting columns with the same type."
        )


class InvalidTimezoneException(DltException):
    """Exception raised when arrow cannot resolve a timezone name."""

    def __init__(self, tz: str, arrow_message: str) -> None:
        self.tz = tz
        super().__init__(
            f"dlt cannot resolve timezone `{tz}`: {arrow_message}. Use a canonical IANA name, for"
            " example `Europe/Berlin`. On Windows install `tzdata`, arrow ships no timezone"
            " database: https://arrow.apache.org/docs/cpp/build_system.html#runtime-dependencies"
        )


class PyToArrowConversionException(DltException):
    """Exception raised when converting data to Arrow based on a TableSchema"""

    def __init__(
        self,
        data_type: Optional[str],
        inferred_arrow_type: Optional[pyarrow.DataType] = None,
        field_name: Optional[str] = None,
        table_name: Optional[str] = None,
        details: Optional[str] = None,
    ) -> None:
        self.data_type = data_type
        self.inferred_arrow_type = inferred_arrow_type
        self._field_name = field_name if field_name else ""
        self._table_name = table_name if table_name else ""
        self._details = details if details else ""

        super().__init__()
        self._update_message()

    @staticmethod
    def generate_message(
        data_type: Optional[str],
        inferred_arrow_type: Optional[pyarrow.DataType],
        field_name: str,
        table_name: str,
        details: str,
    ) -> str:
        msg = "Conversion to arrow failed"
        if field_name:
            msg += f" for field `{field_name}`"
        if table_name:
            msg += f" in table `{table_name}`"

        msg += f" with dlt hint `{data_type=:}` and `{inferred_arrow_type=:}`"
        msg += " " + details
        return msg

    def _update_message(self) -> None:
        """Modify the `Exception.args` tuple to update message."""
        msg = self.generate_message(
            self.data_type,
            self.inferred_arrow_type,
            self.field_name,
            self.table_name,
            self._details,
        )
        self.args = (msg,)  # must be a tuple

    @property
    def field_name(self) -> str:
        return self._field_name

    @field_name.setter
    def field_name(self, value: str) -> None:
        self._field_name = value
        self._update_message()

    @property
    def table_name(self) -> str:
        return self._table_name

    @table_name.setter
    def table_name(self, value: str) -> None:
        self._table_name = value
        self._update_message()

    @property
    def details(self) -> str:
        return self._details

    @details.setter
    def details(self, value: str) -> None:
        self._details = value
        self._update_message()


class ArrowSchemaNormalizationResult(NamedTuple):
    """Named result of should_normalize_arrow_schema

    Fields:
    - should_normalize: whether any normalization is required
    - rename_mapping: mapping from original field names to normalized names
    - rev_mapping: reverse mapping from normalized names to original
    - nullable_updates: fields that require nullable flag updates (by normalized name)
    - columns: potentially filtered/adjusted TTableSchemaColumns
    """

    should_normalize: bool
    rename_mapping: StrStr
    rev_mapping: Dict[str, str]
    nullable_updates: Dict[str, bool]
    columns: TTableSchemaColumns


def get_column_timezone(
    column: TColumnType, tz: str, caps: DestinationCapabilitiesContext = None
) -> Optional[str]:
    """Timezone a timestamp column is stored in, `None` when the column is stored naive."""
    store_aware = column.get("timezone", True)
    if caps is not None:
        # a destination without tz support holds the context wall clock, like a `timezone=False`
        # column; one without naive support holds the instant, like a `timezone=True` column
        if not caps.supports_tz_aware_datetime:
            store_aware = False
        elif not caps.supports_naive_datetime:
            store_aware = True
    return tz if store_aware else None


def get_py_arrow_datatype(
    column: TColumnType,
    caps: DestinationCapabilitiesContext,
    tz: str,
) -> Any:
    column_type = column["data_type"]
    if column_type == "text":
        return pyarrow.string()
    elif column_type == "double":
        return pyarrow.float64()
    elif column_type == "bool":
        return pyarrow.bool_()
    elif column_type == "timestamp":
        timezone = get_column_timezone(column, tz, caps)
        precision = column.get("precision")
        if precision is None:
            precision = caps.timestamp_precision
        return get_py_arrow_timestamp(precision, timezone)
    elif column_type == "bigint":
        return get_pyarrow_int(column.get("precision"))
    elif column_type == "binary":
        # `precision` is the maximum length as in text, arrow has only a fixed width
        return pyarrow.binary()
    elif column_type == "json":
        if (nested_type := column.get("x-nested-type")) and caps.supports_nested_types:
            return deserialize_type(nested_type)  # type: ignore[arg-type]
        else:
            return pyarrow.string()
    elif column_type in ("decimal", "wei"):
        precision, scale = column.get("precision"), column.get("scale")
        default_precision = (
            caps.decimal_precision if column_type == "decimal" else caps.wei_precision
        )
        if precision is None and scale is not None:
            logger.warning(
                f"Received {column_type} column hint `scale={scale}`, but `precision` not set."
                " Will assume default destination capability `(precision, scale) ="
                f" {default_precision}`"
            )
        return get_py_arrow_numeric(resolve_decimal_precision(precision, scale, default_precision))
    elif column_type == "date":
        return pyarrow.date32()
    elif column_type == "time":
        precision = column.get("precision")
        if precision is None:
            precision = caps.timestamp_precision
        return get_py_arrow_time(precision)
    else:
        raise ValueError(column_type)


def get_py_arrow_timestamp(precision: int, tz: str) -> Any:
    tz = tz if tz else None
    if precision == 0:
        return pyarrow.timestamp("s", tz=tz)
    if precision <= 3:
        return pyarrow.timestamp("ms", tz=tz)
    if precision <= 6:
        return pyarrow.timestamp("us", tz=tz)
    return pyarrow.timestamp("ns", tz=tz)


def get_py_arrow_time(precision: int) -> Any:
    if precision == 0:
        return pyarrow.time32("s")
    elif precision <= 3:
        return pyarrow.time32("ms")
    elif precision <= 6:
        return pyarrow.time64("us")
    return pyarrow.time64("ns")


def get_py_arrow_numeric(precision: Tuple[int, int]) -> Any:
    if precision[0] <= 38:
        return pyarrow.decimal128(*precision)
    if precision[0] <= 76:
        return pyarrow.decimal256(*precision)
    # for higher precision use max precision and trim scale to leave the most significant part
    return pyarrow.decimal256(76, max(0, 76 - (precision[0] - precision[1])))


def get_pyarrow_int(precision: Optional[int]) -> Any:
    if precision is None:
        return pyarrow.int64()
    if precision <= 8:
        return pyarrow.int8()
    elif precision <= 16:
        return pyarrow.int16()
    elif precision <= 32:
        return pyarrow.int32()
    return pyarrow.int64()


def get_column_type_from_py_arrow(dtype: pyarrow.DataType) -> TColumnType:
    """Returns (data_type, precision, scale) tuple from pyarrow.DataType"""
    if pyarrow.types.is_string(dtype) or pyarrow.types.is_large_string(dtype):
        return dict(data_type="text")
    elif pyarrow.types.is_floating(dtype):
        return dict(data_type="double")
    elif pyarrow.types.is_boolean(dtype):
        return dict(data_type="bool")
    elif pyarrow.types.is_timestamp(dtype):
        precision = get_precision_from_datetime_unit(dtype.unit)
        timestamp_d: TColumnType = dict(data_type="timestamp", precision=precision)
        if dtype.tz is None:
            timestamp_d["timezone"] = False
        return timestamp_d
    elif pyarrow.types.is_date(dtype):
        return dict(data_type="date")
    elif pyarrow.types.is_time(dtype):
        # Time fields in schema are `DataType` instead of `Time64Type` or `Time32Type`
        precision = get_precision_from_datetime_unit(dtype.unit)
        return dict(data_type="time", precision=precision)
    elif pyarrow.types.is_integer(dtype):
        result: TColumnType = dict(data_type="bigint")
        if dtype.bit_width != 64:  # 64bit is a default bigint
            result["precision"] = dtype.bit_width
        return result
    elif pyarrow.types.is_fixed_size_binary(dtype):
        return dict(data_type="binary", precision=dtype.byte_width)
    elif pyarrow.types.is_binary(dtype) or pyarrow.types.is_large_binary(dtype):
        return dict(data_type="binary")
    elif pyarrow.types.is_decimal(dtype):
        return dict(data_type="decimal", precision=dtype.precision, scale=dtype.scale)
    elif pyarrow.types.is_nested(dtype):
        return get_nested_column_type_from_py_arrow(dtype)
    elif pyarrow.types.is_dictionary(dtype):
        # Dictionary types are essentially categorical encodings. The underlying value_type
        # dictates the "logical" type. We simply delegate to the underlying value_type.
        return get_column_type_from_py_arrow(dtype.value_type)
    elif pyarrow.types.is_null(dtype):
        return {}  # incomplete column, no data_type
    else:
        raise UnsupportedArrowTypeException(arrow_type=dtype)


def py_arrow_to_table_schema_columns(schema: pyarrow.Schema) -> TTableSchemaColumns:
    """Convert a PyArrow schema to a table schema columns dict.

    Args:
        schema (pyarrow.Schema): pyarrow schema

    Returns:
        TTableSchemaColumns: table schema columns
    """
    result: TTableSchemaColumns = {}
    for field in schema:
        try:
            converted_type = get_column_type_from_py_arrow(field.type)
        except UnsupportedArrowTypeException as e:
            # modify attributes inplace to add context instead of re-raising with `raise e`
            e.field_name = field.name
            raise

        result[field.name] = {
            "name": field.name,
            "nullable": field.nullable,
            **converted_type,
        }
    return result


def get_nested_column_type_from_py_arrow(dtype: pyarrow.DataType) -> TColumnType:
    """Creates `json` dlt data type with nested type structure in `x-nested-type` hint.
    Currently the only recognized nested type format is arrow-ipc
    """
    return {"data_type": "json", "x-nested-type": serialize_type(dtype)}  # type: ignore[typeddict-unknown-key]


def serialize_type(dtype: pyarrow.DataType) -> str:
    """Serializes arrow type via arrow ipc as base64 str"""
    schema = pyarrow.schema([pyarrow.field("c", dtype)])
    # mtime=0 keeps gzip deterministic
    compressed = gzip.compress(schema.serialize().to_pybytes(), mtime=0)
    return "arrow-ipc:" + base64.b64encode(compressed).decode("ascii")


def deserialize_type(type_str: str) -> pyarrow.DataType:
    if type_str.startswith("arrow-ipc:"):
        decompressed = gzip.decompress(base64.b64decode(type_str[10:]))
        schema = pyarrow.ipc.read_schema(pyarrow.BufferReader(decompressed))
        return schema.field(0).type
    else:
        raise TypeError("Cannot deserialize pyarrow type, only arrow-ipc is supported")


def remove_null_columns(item: TAnyArrowItem) -> TAnyArrowItem:
    """Remove all columns of datatype pyarrow.null() from the table or record batch.
    Stores removed column names in arrow schema metadata under 'dlt.null_columns' key.
    """
    null_col_names = [field.name for field in item.schema if pyarrow.types.is_null(field.type)]
    if not null_col_names:
        return item
    item = remove_columns(item, null_col_names)
    return add_arrow_metadata(item, {"dlt.null_columns": json.dumps(null_col_names)})


def remove_null_columns_from_schema(schema: pyarrow.Schema) -> Tuple[pyarrow.Schema, bool]:
    """Remove all columns of datatype pyarrow.null() from the schema"""
    fields: List[pyarrow.field] = []
    contains_null: bool = False
    for field in schema:
        if pyarrow.types.is_null(field.type):
            contains_null = True
        else:
            fields.append(field)
    return pyarrow.schema(fields), contains_null


def remove_columns(item: TAnyArrowItem, columns: Sequence[str]) -> TAnyArrowItem:
    """Remove `columns` from Arrow `item`"""
    if not columns:
        return item

    if isinstance(item, pyarrow.Table):
        return item.drop(columns)
    elif isinstance(item, pyarrow.RecordBatch):
        # NOTE: select is available in pyarrow 12 an up
        return item.select([n for n in item.schema.names if n not in columns])  # reverse selection
    else:
        raise ValueError(item)


def append_column(item: TAnyArrowItem, name: str, data: Any) -> TAnyArrowItem:
    """Appends new column to Table or RecordBatch"""
    if isinstance(item, pyarrow.Table):
        return item.append_column(name, data)
    elif isinstance(item, pyarrow.RecordBatch):
        new_field = pyarrow.field(name, data.type)
        return pyarrow.RecordBatch.from_arrays(
            item.columns + [data], schema=item.schema.append(new_field)
        )
    else:
        raise ValueError(item)


def rename_columns(item: TAnyArrowItem, new_column_names: Sequence[str]) -> TAnyArrowItem:
    """Rename arrow columns on Table or RecordBatch, returns same data but with renamed schema"""

    if list(item.schema.names) == list(new_column_names):
        # No need to rename
        return item

    if isinstance(item, pyarrow.Table):
        return item.rename_columns(new_column_names)
    elif isinstance(item, pyarrow.RecordBatch):
        new_fields = [
            field.with_name(new_name) for new_name, field in zip(new_column_names, item.schema)
        ]
        return pyarrow.RecordBatch.from_arrays(item.columns, schema=pyarrow.schema(new_fields))
    else:
        raise TypeError(f"Unsupported data item type: `{type(item)}`")


def fill_empty_source_column_values_with_placeholder(
    table: pyarrow.Table, source_columns: List[str], placeholder: str
) -> pyarrow.Table:
    """
    Replaces empty strings and null values in the specified source columns of an Arrow table with a placeholder string.

    Args:
        table (pa.Table): The input Arrow table.
        source_columns (List[str]): A list of column names to replace empty strings and null values in.
        placeholder (str): The placeholder string to use for replacement.

    Returns:
        pyarrow.Table: The modified Arrow table with empty strings and null values replaced in the specified columns.
    """
    for col_name in source_columns:
        column = table[col_name]
        filled_column = pyarrow.compute.fill_null(column, fill_value=placeholder)
        new_column = pyarrow.compute.replace_substring_regex(
            filled_column, pattern=r"^$", replacement=placeholder
        )
        table = table.set_column(table.column_names.index(col_name), col_name, new_column)
    return table


def should_normalize_arrow_schema(
    schema: pyarrow.Schema,
    columns: TTableSchemaColumns,
    naming: NamingConvention,
    caps: DestinationCapabilitiesContext = None,
    tz: str = None,
) -> ArrowSchemaNormalizationResult:
    """Figure out if any of the normalization steps must be executed. This prevents
    from rewriting arrow tables when no changes are needed. Refer to `normalize_py_arrow_item`
    for a list of normalizations. Note that `column` must be already normalized.
    """
    schema, contains_null_cols = remove_null_columns_from_schema(schema)

    rename_mapping = get_normalized_arrow_fields_mapping(schema, naming)
    # no clashes in rename ensured above
    rev_mapping = {v: k for k, v in rename_mapping.items()}
    nullable_mapping = {k: is_nullable_column(v) for k, v in columns.items()}

    # Key is the renamed column name
    nullable_updates: Dict[str, bool] = {}
    column_cast: Dict[str, bool] = {}
    for field in schema:
        norm_name = rename_mapping[field.name]
        # All fields from arrow schema that have nullable set to different value than in columns
        if norm_name in nullable_mapping and field.nullable != nullable_mapping[norm_name]:
            nullable_updates[norm_name] = nullable_mapping[norm_name]
        # Detect arrow columns that require to be normalized
        if norm_name in columns and should_normalize_py_arrow_item_column(
            columns[norm_name], field.type, tz, caps
        ):
            column_cast[norm_name] = True

    dlt_load_id_col = naming.normalize_identifier(C_DLT_LOAD_ID)
    dlt_id_col = naming.normalize_identifier(C_DLT_ID)
    dlt_columns = {dlt_load_id_col, dlt_id_col}

    # remove all columns that are dlt columns but are not present in arrow schema. we do not want to add such columns
    # that should happen in the normalizer
    columns = {
        name: column
        for name, column in columns.items()
        if name not in dlt_columns or name in rev_mapping
    }

    # check if nothing to rename
    skip_normalize = (
        (list(rename_mapping.keys()) == list(rename_mapping.values()) == list(columns.keys()))
        and not nullable_updates
        and not contains_null_cols
        and not column_cast
    )
    return ArrowSchemaNormalizationResult(
        not skip_normalize,
        rename_mapping,
        rev_mapping,
        nullable_updates,
        columns,
    )


def normalize_py_arrow_item(
    item: TAnyArrowItem,
    columns: TTableSchemaColumns,
    naming: NamingConvention,
    caps: DestinationCapabilitiesContext,
    tz: str = None,
) -> TAnyArrowItem:
    """Normalize arrow `item` schema according to the `columns`. Note that
    columns must be already normalized.

    0. columns with no data type will be dropped
    1. arrow schema field names will be normalized according to `naming`
    2. arrows columns will be reordered according to `columns`
    3. empty columns will be inserted if they are missing, types will be generated using `caps`
    4. arrow columns with different nullability than corresponding schema columns will be updated
    5. timestamps will be normalized according to timezone flag in dlt column schema

    NOTE: nullability is not enforced. it is up to destination to do that.
    """
    tz = tz or get_context_timezone_name()
    item = remove_null_columns(item)
    schema = item.schema
    should_normalize, rename_mapping, rev_mapping, nullable_updates, columns = (
        should_normalize_arrow_schema(schema, columns, naming, caps, tz)
    )
    if not should_normalize:
        return item

    new_fields = []
    new_columns = []

    for column_name, column in columns.items():
        # get original field name
        field_name = rev_mapping.pop(column_name, column_name)
        if field_name in rename_mapping:
            idx = schema.get_field_index(field_name)
            new_field = schema.field(idx).with_name(column_name)
            if column_name in nullable_updates:
                # Set field nullable to match column
                new_field = new_field.with_nullable(nullable_updates[column_name])

            # coerce type
            new_type, new_arrow_column = normalize_py_arrow_item_column(
                column, new_field.type, item.column(idx), tz, caps
            )

            # use renamed field
            new_fields.append(new_field.with_type(new_type))
            new_columns.append(new_arrow_column)
        else:
            # column does not exist in pyarrow. create empty field and column
            new_field = pyarrow.field(
                column_name,
                get_py_arrow_datatype(column, caps, tz),
                nullable=is_nullable_column(column),
            )
            new_fields.append(new_field)
            new_columns.append(pyarrow.nulls(item.num_rows, type=new_field.type))

    # add the remaining columns
    for column_name, field_name in rev_mapping.items():
        idx = schema.get_field_index(field_name)
        # use renamed field
        new_fields.append(schema.field(idx).with_name(column_name))
        new_columns.append(item.column(idx))

    # preserve schema metadata (e.g. dlt.null_columns) through normalization rebuild
    return item.__class__.from_arrays(
        new_columns, schema=pyarrow.schema(new_fields, metadata=item.schema.metadata)
    )


def assume_arrow_timezone(arrow_column: pyarrow.Array, tz: str) -> pyarrow.Array:
    """Labels a naive timestamp column with `tz` without shifting the values."""
    try:
        return pyarrow.compute.assume_timezone(
            arrow_column, tz, ambiguous="latest", nonexistent="latest"
        )
    except pyarrow.ArrowInvalid as inv_ex:
        if "timezone database" in str(inv_ex):
            raise InvalidTimezoneException(tz, str(inv_ex)) from inv_ex
        raise


@lru_cache(maxsize=None)
def validate_arrow_timezone(tz: str) -> None:
    """Checks that arrow can resolve `tz`, which `pyarrow.timestamp` never does."""
    assume_arrow_timezone(pyarrow.array([0], type=pyarrow.timestamp("s")), tz)


def should_normalize_py_arrow_item_column(
    column: TColumnSchema,
    arrow_type: pyarrow.DataType,
    tz: str = None,
    caps: DestinationCapabilitiesContext = None,
) -> bool:
    # Only handle timestamp columns
    if not pyarrow.types.is_timestamp(arrow_type):
        return False
    tz = tz or get_context_timezone_name()

    # normalize if tz different
    return arrow_type.tz != get_column_timezone(column, tz, caps)  # type: ignore[no-any-return]


def normalize_py_arrow_item_column(
    column: TColumnSchema,
    arrow_type: pyarrow.Field,
    arrow_column: pyarrow.Array,
    tz: str = None,
    caps: DestinationCapabilitiesContext = None,
) -> Tuple[pyarrow.DataType, pyarrow.Array]:
    """Normalize arrow timestamp column timezone according to dlt schema column convention.

    Args:
        column: dlt column schema with timezone hint
        arrow_type: actual PyArrow data type
        arrow_column: actual PyArrow column data
        tz: timezone tz-aware columns are labelled with
        caps: destination capabilities, a destination without tz support gets naive columns

    Returns:
        Tuple of (modified_type, modified_column) or (arrow_field, arrow_column) if no changes needed
    """
    tz = tz or get_context_timezone_name()
    if not should_normalize_py_arrow_item_column(column, arrow_type, tz, caps):
        return arrow_type, arrow_column

    unit = arrow_type.unit
    current_tz = arrow_type.tz
    target_tz = get_column_timezone(column, tz, caps)

    if target_tz is not None:
        # `cast` takes any string, so the name must be checked before it reaches a schema
        validate_arrow_timezone(target_tz)
        if current_tz is None:
            # a naive value is read in the target zone, as it is on the object path
            arrow_column = assume_arrow_timezone(arrow_column, target_tz)
        # metadata-only cast, the instant is preserved
        col = pyarrow.compute.cast(arrow_column, pyarrow.timestamp(unit, target_tz))
    else:
        # Need naive
        if current_tz is None:
            col = arrow_column  # already naive
        else:
            # the wall clock is taken in `tz`, as it is on the object path
            if current_tz != tz:
                arrow_column = pyarrow.compute.cast(arrow_column, pyarrow.timestamp(unit, tz))
            col = pyarrow.compute.local_timestamp(arrow_column)

    return pyarrow.timestamp(unit, target_tz), col


def add_dlt_load_id_column(
    item: TAnyArrowItem,
    columns: TTableSchemaColumns,
    caps: DestinationCapabilitiesContext,
    naming: NamingConvention,
    load_id: str,
) -> TAnyArrowItem:
    """
    Adds or replaces the `_dlt_load_id` column.
    """
    dlt_load_id_col_name = naming.normalize_identifier(C_DLT_LOAD_ID)

    idx = item.schema.get_field_index(dlt_load_id_col_name)
    # if the column already exists, get rid of it
    if idx != -1:
        item = remove_columns(item, [dlt_load_id_col_name])

    # get pyarrow.string() type
    pyarrow_string = get_py_arrow_datatype(
        # use already existing column definition or use the default
        # NOTE: the existence of the load id column is ensured by this time
        # since it is added in _compute_tables before files are written
        (
            columns[dlt_load_id_col_name]
            if dlt_load_id_col_name in columns
            else dlt_load_id_column()
        ),
        caps,
        "UTC",  # ts is irrelevant to get pyarrow string, but it's required...
    )

    # Check if destination supports dictionary encoding (default True if not specified)
    use_dictionary = True
    if caps.parquet_format is not None:
        use_dictionary = caps.parquet_format.supports_dictionary_encoding

    # add the column with the new value at previous index or append
    item = add_constant_column(
        item=item,
        name=dlt_load_id_col_name,
        data_type=pyarrow_string,
        value=load_id,
        nullable=(
            columns[dlt_load_id_col_name]["nullable"]
            if dlt_load_id_col_name in columns
            else dlt_load_id_column()["nullable"]
        ),
        index=idx,
        use_dictionary=use_dictionary,
    )

    return item


def get_normalized_arrow_fields_mapping(schema: pyarrow.Schema, naming: NamingConvention) -> StrStr:
    """Normalizes schema field names and returns mapping from original to normalized name. Raises on name collisions"""
    # use normalize_path to be compatible with how regular columns are normalized in dlt.Schema
    norm_f = naming.normalize_path
    name_mapping = {n.name: norm_f(n.name) for n in schema}
    # verify if names uniquely normalize
    normalized_names = set(name_mapping.values())
    if len(name_mapping) != len(normalized_names):
        raise NameNormalizationCollision(
            f"Arrow schema fields normalized from:\n{list(name_mapping.keys())}:\nto:\n"
            f" {list(normalized_names)}"
        )
    return name_mapping


def dlt_column_to_arrow_field(
    column: TColumnSchema,
    caps: DestinationCapabilitiesContext,
    timestamp_timezone: str,
) -> pyarrow.Field:
    """Convert a single dlt column schema to a PyArrow field.

    Args:
        column (TColumnSchema): dlt column schema with at least `name` and `data_type`.
        caps (DestinationCapabilitiesContext): Destination capabilities for type mapping.
        timestamp_timezone (str): Timezone for timestamp columns.

    Returns:
        pyarrow.Field: Corresponding PyArrow field.
    """
    return pyarrow.field(
        column["name"],
        get_py_arrow_datatype(column, caps, timestamp_timezone),
        nullable=column.get("nullable", True),
    )


def columns_to_arrow(
    columns: TTableSchemaColumns,
    caps: DestinationCapabilitiesContext,
    timestamp_timezone: str,
) -> pyarrow.Schema:
    """Convert a table schema columns dict to a pyarrow schema.

    Args:
        columns (TTableSchemaColumns): table schema columns

    Returns:
        pyarrow.Schema: pyarrow schema

    """
    caps = caps or DestinationCapabilitiesContext.generic_capabilities()
    return pyarrow.schema(
        [
            dlt_column_to_arrow_field(column, caps, timestamp_timezone)
            for column in columns.values()
            if column.get("data_type") is not None
        ]
    )


def open_local_arrow_dataset(
    file_paths: Sequence[str], promote_options: TArrowPromoteOptions = "permissive"
) -> Any:
    """Opens local parquet files as one `pyarrow.dataset.Dataset` with columns of all files.

    Args:
        file_paths (Sequence[str]): Paths of local parquet files.
        promote_options (TArrowPromoteOptions): Passed to `pyarrow.unify_schemas` to reconcile
            types that differ between files.

    Returns:
        Any: Dataset with the unified schema of all files, columns missing in any of the files
            are nullable.

    Raises:
        IncompatibleArrowFilesException: Schemas of the files cannot be unified.
    """
    # NOTE: import inline, pyarrow.dataset pulls heavy dependencies
    import pyarrow.dataset

    schemas = [pyarrow.parquet.read_schema(path) for path in file_paths]
    try:
        schema = pyarrow.unify_schemas(schemas, promote_options=promote_options)
    except (pyarrow.ArrowTypeError, pyarrow.ArrowInvalid) as ex:
        raise IncompatibleArrowFilesException(file_paths, str(ex)) from ex
    # rows from files without a column get nulls in it
    in_all_files = set.intersection(*(set(s.names) for s in schemas))
    schema = pyarrow.schema(
        [f if f.name in in_all_files else f.with_nullable(True) for f in schema],
        metadata=schema.metadata,
    )
    return pyarrow.dataset.dataset(file_paths, schema=schema)


def get_local_dataset_reader(
    file_paths: Sequence[str], promote_options: TArrowPromoteOptions = "permissive"
) -> pyarrow.RecordBatchReader:
    """Streams local parquet files with bounded readahead to limit memory use over throughput."""
    return (
        open_local_arrow_dataset(file_paths, promote_options)
        .scanner(batch_size=65536, batch_readahead=2, fragment_readahead=1)
        .to_reader()
    )


def get_parquet_metadata(parquet_file: TFileOrPath) -> Tuple[int, pyarrow.Schema]:
    """Gets parquet file metadata (including row count and schema)

    Args:
        parquet_file (str): path to parquet file

    Returns:
        FileMetaData: file metadata
    """
    with pyarrow.parquet.ParquetFile(parquet_file) as reader:
        return reader.metadata.num_rows, reader.schema_arrow


def is_arrow_item(item: Any) -> bool:
    return isinstance(item, (pyarrow.Table, pyarrow.RecordBatch))


def to_arrow_scalar(value: Any, arrow_type: pyarrow.DataType) -> Any:
    """Converts python value to an arrow compute friendly version"""
    return pyarrow.scalar(value, type=arrow_type)


def from_arrow_scalar(arrow_value: pyarrow.Scalar) -> Any:
    """Converts arrow scalar into Python type."""
    return arrow_value.as_py()


TNewColumns = Sequence[Tuple[int, pyarrow.Field, Callable[[pyarrow.Table], Iterable[Any]]]]
"""Sequence of tuples: (field index, field, generating function)"""


def add_constant_column(
    item: TAnyArrowItem,
    name: str,
    data_type: pyarrow.DataType,
    value: Any = None,
    nullable: bool = True,
    index: int = -1,
    use_dictionary: bool = True,
) -> TAnyArrowItem:
    """Add column with a single value to the table.

    Args:
        item: Arrow table or record batch
        name: The new column name
        data_type: The data type of the new column
        nullable: Whether the new column is nullable
        value: The value to fill the new column with
        index: The index at which to insert the new column. Defaults to -1 (append)
        use_dictionary: When True (default), creates a dictionary-encoded column which is
            memory-efficient for repeated values. Set to False for destinations that don't
            support dictionary types (e.g., ADBC drivers for MSSQL).
    Note:
        When use_dictionary=True, the column is created as a DictionaryArray with int8 indices.
        When use_dictionary=False, a regular array filled with the repeated value is created.
    """
    if use_dictionary:
        dictionary = pyarrow.array([value], type=data_type)
        zero_buffer = pyarrow.allocate_buffer(item.num_rows, resizable=False)
        ctypes.memset(zero_buffer.address, 0, item.num_rows)

        indices = pyarrow.Array.from_buffers(
            pyarrow.int8(),
            item.num_rows,
            [None, zero_buffer],  # None validity bitmap means arrow assumes all entries are valid
        )
        column_array = pyarrow.DictionaryArray.from_arrays(indices, dictionary)
    else:
        # Create a regular array filled with the repeated value
        column_array = pyarrow.repeat(pyarrow.scalar(value, type=data_type), item.num_rows)

    field = pyarrow.field(name, column_array.type, nullable=nullable)
    if index == -1:
        return item.append_column(field, column_array)
    return item.add_column(index, field, column_array)


def pq_stream_with_new_columns(
    parquet_file: TFileOrPath, columns: TNewColumns, row_groups_per_read: int = 1
) -> Iterator[pyarrow.Table]:
    """Add column(s) to the table in batches.

    The table is read from parquet `row_groups_per_read` row groups at a time

    Args:
        parquet_file: path or file object to parquet file
        columns: list of columns to add in the form of (insertion index, `pyarrow.Field`, column_value_callback)
            The callback should accept a `pyarrow.Table` and return an array of values for the column.
        row_groups_per_read: number of row groups to read at a time. Defaults to 1.

    Yields:
        `pyarrow.Table` objects with the new columns added.
    """
    with pyarrow.parquet.ParquetFile(parquet_file) as reader:
        n_groups = reader.num_row_groups
        # Iterate through n row groups at a time
        for i in range(0, n_groups, row_groups_per_read):
            tbl: pyarrow.Table = reader.read_row_groups(
                range(i, min(i + row_groups_per_read, n_groups))
            )
            for idx, field, gen_ in columns:
                if idx == -1:
                    tbl = tbl.append_column(field, gen_(tbl))
                else:
                    tbl = tbl.add_column(idx, field, gen_(tbl))
            yield tbl


def cast_arrow_schema_types(
    schema: pyarrow.Schema,
    type_map: Dict[Callable[[pyarrow.DataType], bool], Callable[..., pyarrow.DataType]],
) -> pyarrow.Schema:
    """Returns type-casted Arrow schema.

    Replaces data types for fields matching a type check in `type_map`.
    Type check functions in `type_map` are assumed to be mutually exclusive, i.e.
    a data type does not match more than one type check function.
    """
    for i, e in enumerate(schema.types):
        for type_check, cast_type in type_map.items():
            if type_check(e):
                if callable(cast_type):
                    cast_type = cast_type(e)
                adjusted_field = schema.field(i).with_type(cast_type)
                schema = schema.set(i, adjusted_field)
                break  # if type matches type check, do not do other type checks
    return schema


def concat_batches_and_tables_in_order(
    tables_or_batches: Iterable[Union[pyarrow.Table, pyarrow.RecordBatch]],
    promote_options: str = "none",
) -> pyarrow.Table:
    """Concatenate iterable of tables and batches into a single table, preserving row order.

    Each record batch is converted to a table individually - they are never grouped via
    `Table.from_batches` (which rejects differing nullability/schemas that `concat_tables` can
    otherwise reconcile). All reconciliation happens in `concat_tables` per `promote_options`.

    Args:
        promote_options: PyArrow concat_tables promote_options. "none" (default) requires identical
            schemas and enables zero-copy concat. "default" reconciles nullability and fills missing
            columns. "permissive" additionally promotes across type families (e.g. int64→double).
    """
    tables = []
    for item in tables_or_batches:
        if isinstance(item, pyarrow.Table):
            tables.append(item)
        elif isinstance(item, pyarrow.RecordBatch):
            tables.append(pyarrow.Table.from_batches([item]))
        else:
            raise ValueError(f"Unsupported type: `{type(item)}`")
    # "none" ensures 0 copy concat; "default"/"permissive" reconcile/promote
    return pyarrow.concat_tables(tables, promote_options=promote_options)


# errors raised when arrow schemas cannot be merged/promoted (ArrowTypeError is not an ArrowInvalid)
ARROW_SCHEMA_MERGE_ERRORS = (
    pyarrow.lib.ArrowInvalid,
    pyarrow.lib.ArrowTypeError,
    pyarrow.lib.ArrowNotImplementedError,
)


def reconcile_schema_and_cast(
    target_schema: pyarrow.Schema, table: pyarrow.Table, promote_options: str
) -> Optional[pyarrow.Table]:
    """Computes the unified schema of `target_schema` and `table` under `promote_options`. If a
    unified schema exists, casts `table` to `target_schema` (the first/locked schema) and returns
    it - the cast is unsafe for "permissive" and may lose data. Returns None when no unified schema
    exists, so the caller rotates to a new file. Column sets and order are assumed aligned."""
    safe_cast = promote_options != "permissive"
    try:
        # only validates compatibility (raises e.g. on timestamp vs int64, which a bare cast would
        # silently reinterpret); the unified type itself is not used - we always cast to the target
        pyarrow.unify_schemas(
            [target_schema.remove_metadata(), table.schema.remove_metadata()],
            promote_options=promote_options,
        )
        return table.cast(target_schema, safe=safe_cast)
    except ARROW_SCHEMA_MERGE_ERRORS:
        return None


def concat_and_group_in_compatible_schemas(
    tables_or_batches: Iterable[Union[pyarrow.Table, pyarrow.RecordBatch]],
    promote_options: str,
) -> List[pyarrow.Table]:
    """Groups items into tables. "permissive" locks group schema at
    its first item and unsafe-casts later items into it (accepting data loss) or starts a new table -
    "default" merges runs with safe symmetric concat."""
    tables: List[pyarrow.Table] = []
    current: Optional[pyarrow.Table] = None
    for item in tables_or_batches:
        table = pyarrow.table(item)
        if current is None:
            current = table
            continue
        if promote_options == "permissive":
            fitted = reconcile_schema_and_cast(current.schema, table, promote_options)
            merged = (
                None if fitted is None else concat_batches_and_tables_in_order([current, fitted])
            )
        else:
            try:
                merged = concat_batches_and_tables_in_order([current, table], promote_options)
            except ARROW_SCHEMA_MERGE_ERRORS:
                merged = None
        if merged is None:
            tables.append(current)
            current = table
        else:
            current = merged
    if current is not None:
        tables.append(current)
    return tables


def transpose_rows_to_columns(
    rows: TDataItems, column_names: Iterable[str]
) -> dict[str, Any]:  # dict[str, Sequence[Any]]
    """Transpose rows (data items) into columns. Returns a dictionary of {column_name: column_data}"""
    if not rows:
        return {column_name: () for column_name in column_names}
    # plain zip benchmarked faster than numpy/pandas object-array pivoting
    return dict(zip(column_names, zip(*rows)))


def _uuids_to_string(values: Sequence[Optional[uuid.UUID]]) -> Any:  # -> pyarrow.Array
    """Converts `uuid.UUID` values to a string array with the vectorized formatter."""
    return uuid_to_string(
        pyarrow.array([u.bytes if u is not None else None for u in values], type=pyarrow.binary(16))
    )


def uuid_to_string(arr: Any) -> Any:  # pyarrow.Array -> pyarrow.Array
    """Convert an array of UUIDs to canonical hyphenated lowercase string array.

    Accepts a `pa.uuid()` extension array or a `fixed_size_binary[16]`, also sliced or chunked.
    Nulls are preserved.
    """
    pa = pyarrow
    pc = pyarrow.compute
    if isinstance(arr, pa.ChunkedArray):
        return pa.chunked_array([uuid_to_string(chunk) for chunk in arr.chunks], type=pa.string())
    storage = arr.storage if hasattr(arr, "storage") else arr
    octets = storage.buffers()[1].slice(storage.offset * 16, len(storage) * 16)
    digits = pa.Array.from_buffers(
        pa.binary(32), len(storage), [None, pa.py_buffer(hexlify(octets))]
    )
    groups = [
        pc.binary_slice(digits, start, stop).cast(pa.string())
        for start, stop in ((0, 8), (8, 12), (12, 16), (16, 20), (20, 32))
    ]
    # a null separator makes the result null
    return pc.binary_join_element_wise(*groups, pc.if_else(storage.is_valid(), "-", None))


def _first_non_none_value(column_data: Any) -> Any:
    for value in column_data:
        if value is not None:
            return value
    return None


def _datetimes_to_arrow(
    column_data: Any,
    column_schema: TColumnSchema,
    arrow_type: Any,
    tz: str,
    caps: DestinationCapabilitiesContext = None,
) -> Any:  # pyarrow.Array
    """Converts datetimes to a timestamp array, reading naive values in `tz`, not in UTC."""
    # pyarrow reads a naive datetime as if it were UTC, so the array is built in the zone the
    # values carry and the timezone hint is applied after, exactly as on the object path
    aware = getattr(_first_non_none_value(column_data), "tzinfo", None) is not None
    source_type = pyarrow.timestamp(arrow_type.unit, UTC_NAME if aware else None)
    return normalize_py_arrow_item_column(
        column_schema, source_type, pyarrow.array(column_data, type=source_type), tz, caps
    )[1]


def convert_array_to_arrow(
    column_data: Any,  # 1-dimensional sequence of column values
    caps: DestinationCapabilitiesContext,
    column_schema: TColumnSchema,
    tz: str,
    safe_arrow_conversion: bool,
    arrow_type: Optional[Any] = None,
) -> Any:  # pyarrow.Array
    """Convert a sequence of column values to a pyarrow array.

    Args:
        column_data: column values
        caps: capabilities of the storage backend
        column_schema: dlt hints about the column (e.g., data type, nullable)
        tz: time zone identifier
        safe_arrow_conversion: if False, truncation and loss of precision is allowed
            ref: https://arrow.apache.org/docs/python/generated/pyarrow.compute.CastOptions.html#pyarrow.compute.CastOptions
        arrow_type: precomputed target arrow type, derived from `column_schema` when None

    Returns:
        an arrow Array
    """
    from dlt.common.libs.pyarrow import pyarrow as pa

    dlt_data_type = column_schema.get("data_type")
    inferred_arrow_type = (
        arrow_type
        if arrow_type is not None
        else (get_py_arrow_datatype(column_schema, caps, tz) if dlt_data_type is not None else None)
    )
    inferred_array = None

    def _first_non_none(types_: Sequence[AnyType]) -> bool:
        # the first non-null value guides the fallbacks
        return isinstance(_first_non_none_value(column_data), types_)  # type: ignore[arg-type]

    # nested values for a string column go straight to case 2: the base case always fails on them
    # and case 1 would infer one struct that adds the keys of all other values to each of them
    serialize_nested = (
        dlt_data_type in ("text", "json")
        and pa.types.is_string(inferred_arrow_type)
        and _first_non_none((list, dict))
    )
    # drivers may return `uuid.UUID` for a text column
    if dlt_data_type == "text" and _first_non_none((uuid.UUID,)):
        inferred_array = _uuids_to_string(column_data)

    # base case (0): allow pyarrow to infer type, or create array of dlt specified type
    if inferred_array is None and not serialize_nested:
        try:
            if (
                tz != UTC_NAME
                and inferred_arrow_type is not None
                and pa.types.is_timestamp(inferred_arrow_type)
            ):
                inferred_array = _datetimes_to_arrow(
                    column_data, column_schema, inferred_arrow_type, tz, caps
                )
            else:
                # type=None lets pyarrow infer the type from the data
                inferred_array = pa.array(column_data, type=inferred_arrow_type)
            # pyarrow >=24 infers UUIDs as the `arrow.uuid` extension; coerce to string
            # so destinations see canonical hyphenated text, matching pyarrow <24 behavior
            if inferred_array is not None and _is_arrow_uuid_extension(inferred_array.type):
                inferred_array = uuid_to_string(inferred_array)
        # detailed error handling should happen in fallback cases
        except (pa.ArrowInvalid, pyarrow.ArrowTypeError):
            logger.warning(
                f"Default conversion to `{inferred_arrow_type}` for `data_type={dlt_data_type}`"
                " failed. Using fallback strategies."
            )

    # case 1: pyarrow infers the type (e.g., float, string) THEN cast it to the dlt specified type; less constraints than the base case
    # for example, this handles when backends return decimals as floats or strings
    if inferred_array is None and dlt_data_type is not None and not serialize_nested:
        try:
            raw_array = pa.array(column_data)
            inferred_array = cast_arrow_array_as_column_schema(
                raw_array, caps, column_schema, tz, safe_arrow_conversion
            )
        except PyToArrowConversionException:
            raise
        except Exception as e:
            raise PyToArrowConversionException(
                data_type=dlt_data_type,
                inferred_arrow_type=inferred_arrow_type,
                details=f"This conversion is currently unsupported by dlt ({str(e)})",
            ) from e

    # case 2: encode Sequence and Mapping types (list, tuples, set, dict, etc.) to JSON strings
    # This logic needs to be before case 3, otherwise pyarrow might infer the deserialized JSON object as a `pyarrow.struct` instead of `pyarrow.string`
    if inferred_array is None and dlt_data_type in (
        "json",
        "text",
    ):
        # depending on the backend, JSON columns are inferred as data_type="text"
        json_serialized_values: list[Union[bytes, None]] = []
        for value in column_data:
            if value is None:
                json_serialized_values.append(None)
                continue
            try:
                json_serialized_values.append(json.dumpb(value))
            except TypeError as e:
                raise PyToArrowConversionException(
                    data_type=dlt_data_type,
                    inferred_arrow_type=inferred_arrow_type,
                    details="dlt failed to a JSON-serializable type.",
                ) from e

        inferred_array = pa.array(json_serialized_values).cast(pa.string())

    # case 3: encode Python types unsupported by Arrow. Simple types are converted to strings and complex types to common structures (dict, list)
    # This catches specialized SQL types like `Ranges`
    if inferred_array is None and dlt_data_type is None:
        try:
            inferred_array = pa.array(column_data)
        except (pa.ArrowInvalid, pyarrow.ArrowTypeError) as e:
            # UUID fast path — pyarrow <24 doesn't recognize `uuid.UUID` at
            # inference; build fixed_size_binary[16] from `.bytes` and use the
            # vectorized formatter instead of the slower per-row loop below.
            if _first_non_none((uuid.UUID,)):
                inferred_array = _uuids_to_string(column_data)
            else:
                logger.warning(
                    f"Type can't be inferred by `pyarrow` {e.args[0]}. Values will be encoded as"
                    " in a loop, slowing extraction."
                )
                encoded_values: list[Union[None, Mapping[Any, Any], Sequence[Any], str]] = []
                for value in column_data:
                    if value is None:
                        encoded_values.append(None)
                        continue
                    try:
                        # the 3 types match those supported by `map_nested_in_place()`
                        if isinstance(value, (tuple, dict, list)):
                            encoded_value = map_nested_values_in_place(custom_encode, value)
                        # convert set to list
                        elif isinstance(value, set):
                            encoded_value = map_nested_values_in_place(custom_encode, list(value))
                        # no nesting
                        else:
                            encoded_value = custom_encode(value)  # type: ignore[assignment]
                        encoded_values.append(encoded_value)
                    except TypeError as e:
                        raise PyToArrowConversionException(
                            data_type=dlt_data_type,
                            inferred_arrow_type=inferred_arrow_type,
                            details="dlt failed to encode values to an Arrow-compatible type.",
                        ) from e

                inferred_array = pa.array(encoded_values)

    return inferred_array


def cast_with_time_truncation(array: Any, arrow_type: Any) -> Any:
    """Casts `array`, dropping time digits below the target unit. Other data loss still fails."""
    units = {"s": "second", "ms": "millisecond", "us": "microsecond", "ns": "nanosecond"}
    if pyarrow.types.is_timestamp(array.type) and pyarrow.types.is_timestamp(arrow_type):
        from_unit, to_unit = array.type.unit, arrow_type.unit
        if list(units).index(from_unit) > list(units).index(to_unit):
            # the cast truncates towards zero, which moves timestamps before 1970 forward
            array = pyarrow.compute.floor_temporal(
                array.cast(pyarrow.timestamp(from_unit)), unit=units[to_unit]
            )
    return array.cast(
        options=pyarrow.compute.CastOptions(target_type=arrow_type, allow_time_truncate=True)
    )


def truncate_nanoseconds(table: pyarrow.Table) -> pyarrow.Table:
    """Casts nanosecond times and timestamps to microseconds, the precision of Python values."""
    for idx, field in enumerate(table.schema):
        if pyarrow.types.is_timestamp(field.type) and field.type.unit == "ns":
            arrow_type = pyarrow.timestamp("us", field.type.tz)
        elif pyarrow.types.is_time64(field.type) and field.type.unit == "ns":
            arrow_type = pyarrow.time64("us")
        else:
            continue
        table = table.set_column(
            idx,
            field.with_type(arrow_type),
            cast_with_time_truncation(table.column(idx), arrow_type),
        )
    return table


def convert_uuids_to_string(table: pyarrow.Table, exclude: Sequence[str] = ()) -> pyarrow.Table:
    """Converts `arrow.uuid` columns to text, the type that Python UUIDs are converted to."""
    for idx, field in enumerate(table.schema):
        if _is_arrow_uuid_extension(field.type) and field.name not in exclude:
            table = table.set_column(
                idx, field.with_type(pyarrow.string()), uuid_to_string(table.column(idx))
            )
    return table


DECIMAL_TEXT_PATTERN = (
    r"^[+-]?0*(?P<integer>\d*)(?:\.(?P<fraction>\d*))?(?:[eE]\+?(?P<exponent>-?\d+))?$"
)


def _check_decimal_text_fits(array: Any, scale: int) -> None:
    """Fails if a number text has over 76 digits in `scale`."""
    pc = pyarrow.compute
    parts = pc.extract_regex(array, DECIMAL_TEXT_PATTERN)
    integer_digits = pc.binary_length(pc.struct_field(parts, "integer"))
    all_digits = pc.add(integer_digits, pc.binary_length(pc.struct_field(parts, "fraction")))
    exponent = pc.struct_field(parts, "exponent")
    exponent = pc.if_else(pc.equal(exponent, ""), "0", exponent).cast(pyarrow.int64())
    scaled_digits = pc.add(pc.add(integer_digits, exponent), scale)
    if pc.any(pc.greater(pc.max_element_wise(scaled_digits, all_digits), 76)).as_py():
        raise pyarrow.ArrowInvalid("Decimal value does not fit in precision 76")


def cast_to_decimal(array: Any, arrow_type: Any, safe: bool = True) -> Any:
    """Casts decimals, integers or number texts, fails if a number does not fit `arrow_type`.

    With `safe=False` digits below the scale are dropped.
    """
    from_type = array.type
    integer_digits = arrow_type.precision - arrow_type.scale
    if pyarrow.types.is_decimal(from_type):
        if from_type.precision - from_type.scale > integer_digits:
            # arrow may return another number if it overflows in a new scale, so check in this one
            precision = max(integer_digits + from_type.scale, 1)
            array = array.cast(pyarrow.decimal256(precision, from_type.scale))
        return array.cast(arrow_type, safe=safe)
    # any 64 bit integer fits in 20 digits
    if not pyarrow.types.is_integer(from_type) or integer_digits < 20:
        if pyarrow.types.is_string(from_type) or pyarrow.types.is_large_string(from_type):
            _check_decimal_text_fits(array, arrow_type.scale)
        array = array.cast(pyarrow.decimal256(76, arrow_type.scale), safe=safe)
    return array.cast(arrow_type)


def cast_arrow_array_as_column_schema(
    raw_array: pyarrow.Array,
    caps: DestinationCapabilitiesContext,
    column_schema: TColumnSchema,
    tz: str,
    safe_arrow_conversion: bool,
    allow_time_truncate: bool = False,
) -> pyarrow.Array:
    from dlt.common.libs.pyarrow import pyarrow as pa

    def cast_to(arrow_type: Any) -> Any:
        if pa.types.is_decimal(arrow_type) and not pa.types.is_floating(raw_array.type):
            return cast_to_decimal(raw_array, arrow_type, safe_arrow_conversion)
        if safe_arrow_conversion and allow_time_truncate:
            return cast_with_time_truncation(raw_array, arrow_type)
        return raw_array.cast(arrow_type, safe=safe_arrow_conversion)

    dlt_data_type = column_schema.get("data_type")
    inferred_arrow_type = (
        get_py_arrow_datatype(column_schema, caps, tz) if dlt_data_type is not None else None
    )
    inferred_array = None
    try:
        if (
            tz != UTC_NAME
            and inferred_arrow_type is not None
            and pa.types.is_timestamp(inferred_arrow_type)
            and pa.types.is_timestamp(raw_array.type)
        ):
            # casting straight to the target reads a naive value as UTC, so only the unit is cast
            # here and the timezone hint is applied after
            unit_type = pyarrow.timestamp(inferred_arrow_type.unit, raw_array.type.tz)
            _, inferred_array = normalize_py_arrow_item_column(
                column_schema,
                unit_type,
                cast_to(unit_type),
                tz,
                caps,
            )
        else:
            inferred_array = cast_to(inferred_arrow_type)
    except (pa.ArrowInvalid, pyarrow.ArrowTypeError, pyarrow.ArrowNotImplementedError) as e:
        # TODO add specific error handling as we encounter them
        error_msg = e.args[0]
        is_data_loss = "would cause data loss" in error_msg
        if (
            (is_data_loss or "does not fit in precision" in error_msg)
            and dlt_data_type in ("decimal", "wei")
            and pa.types.is_decimal(inferred_arrow_type)
        ):
            if not is_data_loss:
                # arrow names the precision of an intermediate type
                error_msg = "A number has more digits than the type allows"
            # TODO provide user interface for safe_arrow_conversion=False and include in this error message
            raise PyToArrowConversionException(
                data_type=dlt_data_type,
                inferred_arrow_type=inferred_arrow_type,
                details=(
                    f"Insufficient decimal precision: {error_msg}. Consider setting `precision`"
                    " and `scale` hints:"
                    " https://dlthub.com/docs/general-usage/schema/#tables-and-columns"
                ),
            ) from e
        elif dlt_data_type == "timestamp" and "Failed to parse string" in error_msg:
            if "expected a zone offset" in error_msg:
                # expected tz-aware timestamps in column_data
                actual_type = pyarrow.timestamp(inferred_arrow_type.unit, None)

            elif "expected no zone offset" in error_msg:
                # expected naive timestamps in column_data
                actual_type = pyarrow.timestamp(inferred_arrow_type.unit, tz)
            else:
                raise PyToArrowConversionException(
                    data_type=dlt_data_type,
                    inferred_arrow_type=inferred_arrow_type,
                    details=f"Timestamp conversion unsupported by dlt ({error_msg})",
                ) from e
            # cast strings to date-times
            raw_array = raw_array.cast(actual_type)
            _, inferred_array = normalize_py_arrow_item_column(
                column_schema, actual_type, raw_array, tz, caps
            )
        elif dlt_data_type == "time" and "function cast_time" in error_msg:
            # also from large_string
            if "string to" in error_msg:
                n = len(raw_array)
                is_null = None
                is_null_b = None
                null_count = 0

                data_b = pyarrow.allocate_buffer(n * 8, resizable=False)
                data = memoryview(data_b).cast("q")

                def allocate_lazy_null_mask() -> None:
                    nonlocal is_null, is_null_b
                    if is_null is None:
                        nbytes = (n + 7) // 8
                        is_null_b = pa.allocate_buffer(nbytes, resizable=False)
                        ctypes.memset(is_null_b.address, 0xFF, nbytes)  # start all-valid
                        is_null = memoryview(is_null_b).cast("B")

                for i, scalar in enumerate(raw_array):
                    if not scalar.is_valid:
                        # mark null in bitmap
                        allocate_lazy_null_mask()
                        byte = i >> 3
                        bit = i & 7
                        is_null[byte] &= ~(1 << bit)
                        null_count += 1
                        continue

                    s = scalar.as_py()  # Python str
                    t = time.fromisoformat(s)  # HH:MM | HH:MM:SS | HH:MM:SS.ffffff

                    data[i] = (
                        (t.hour * 3600 + t.minute * 60 + t.second) * 1_000_000
                    ) + t.microsecond

                # Zero-copy build of Arrow int64 with mask; then logical view to time64[us]
                arr_i64 = pyarrow.Array.from_buffers(
                    pa.int64(), n, buffers=[is_null_b, data_b], null_count=null_count
                )  # data zero-copies from NumPy
                inferred_array = arr_i64.view(pa.time64("us"))  # zero-copy reinterpret
                # ts  = pyarrow.compute.strptime(raw_array, format="%H:%M:%S", unit="us")
                # inferred_array = pyarrow.compute.cast(ts, pa.time64("us"))

            elif "from duration" in error_msg:
                # duration and time (if wrapping is not needed) have the same representation
                inferred_array = raw_array.view(pa.time64(raw_array.type.unit))

            else:
                raise PyToArrowConversionException(
                    data_type=dlt_data_type,
                    inferred_arrow_type=inferred_arrow_type,
                    details=f"Time conversion unsupported by dlt ({error_msg})",
                ) from e
        # fallback: nested arrow -> json strings when casting to text/json
        elif (
            pa.types.is_nested(raw_array.type)
            and pa.types.is_string(inferred_arrow_type)
            and dlt_data_type in ("text", "json")
        ):
            # log a warning similar to numpy case 2, explaining serialization and destination caps
            logger.warning(
                "Received `data_type='%s'`, Arrow nested values require serialization to STRING."
                " They will be JSON-encoded, which may slow extraction. If your destination"
                " supports nested types, enable them (`supports_nested_types=True`) and provide a"
                " 'json' column with 'x-nested-type' hint to load nested values natively."
                " Otherwise, consider casting to STRING upstream (e.g., in a VIEW).",
                dlt_data_type,
            )
            try:
                # convert nested arrow values to python and json-encode. this mirrors the generic
                # json/text fallback (case 2) used for numpy inputs, but works on arrow arrays.
                py_values = raw_array.to_pylist()
                json_bytes = [None if v is None else json.dumpb(v) for v in py_values]
                inferred_array = pa.array(json_bytes).cast(pa.string())
            except TypeError as enc_err:
                raise PyToArrowConversionException(
                    data_type=dlt_data_type,
                    inferred_arrow_type=inferred_arrow_type,
                    details="dlt failed to encode nested values as JSON strings.",
                ) from enc_err
        else:
            raise PyToArrowConversionException(
                data_type=dlt_data_type,
                inferred_arrow_type=inferred_arrow_type,
                details=f"This conversion is currently unsupported by dlt ({error_msg})",
            ) from e
    assert inferred_array is not None
    return inferred_array


def cast_arrow_as_columns_schema(
    item: TAnyArrowItem,
    columns: TTableSchemaColumns,
    caps: DestinationCapabilitiesContext,
    tz: str,
    safe_arrow_conversion: bool = True,
    allow_time_truncate: bool = False,
) -> TAnyArrowItem:
    """Cast an Arrow item to match dlt column schema.

    Performs per-column casts using Arrow, with fallbacks equivalent to
    `cast_arrow_array_as_column_schema`. Timestamp timezone normalization is
    applied when required by the dlt schema. Columns without a `data_type` keep
    their type. The result preserves the input item's schema metadata and
    per-field metadata.

    Args:
        item: Arrow table or record batch to cast.
        columns: dlt table schema columns containing data type hints.
        caps: capabilities of the storage backend.
        tz: time zone identifier used to resolve timestamp hints.
        safe_arrow_conversion: if False, truncation and loss of precision is allowed.
        allow_time_truncate: if True, times and timestamps drop digits below the target unit.

    Returns:
        The same kind of Arrow object (Table or RecordBatch) with columns cast to
        the requested dlt types. Schema and field metadata are preserved.
    """
    from dlt.common.libs.pyarrow import pyarrow as pa

    schema = item.schema
    arrays_out = []
    fields_out = []

    for idx, fld in enumerate(schema):
        name = fld.name
        col_schema = columns[name]
        col_data = item.column(idx)

        # default: keep original
        out_array = col_data
        out_nullable = fld.nullable
        out_type = fld.type

        out_nullable = col_schema.get("nullable", fld.nullable)

        # final cast to the exact target type using fallbacks
        if col_schema.get("data_type") is not None:
            try:
                out_array = cast_arrow_array_as_column_schema(
                    out_array, caps, col_schema, tz, safe_arrow_conversion, allow_time_truncate
                )
            except PyToArrowConversionException as e:
                e.field_name = name
                raise
            out_type = out_array.type

        # build new field preserving metadata
        new_field = pa.field(name, out_type, nullable=out_nullable, metadata=fld.metadata)
        fields_out.append(new_field)
        arrays_out.append(out_array)

    # preserve schema-level metadata
    new_schema = pa.schema(fields_out, metadata=schema.metadata)

    return item.__class__.from_arrays(arrays_out, schema=new_schema)


def _struct_timestamp_types(
    rows: TDataItems, arrow_types: Dict[str, Optional[Any]]
) -> Dict[str, Optional[Any]]:
    """Struct field types holding the zone the values carry, which pyarrow reads as UTC otherwise."""
    by_name = isinstance(rows[0], dict)
    struct_types = dict(arrow_types)
    for index, (name, arrow_type) in enumerate(arrow_types.items()):
        if not pyarrow.types.is_timestamp(arrow_type):
            continue
        # a dict row may omit the key and a tuple row may be short, both meaning no value
        values = (
            (row.get(name) for row in rows)
            if by_name
            else (row[index] if index < len(row) else None for row in rows)
        )
        aware = getattr(_first_non_none_value(values), "tzinfo", None) is not None
        struct_types[name] = pyarrow.timestamp(arrow_type.unit, UTC_NAME if aware else None)
    return struct_types


def _row_tuples_to_arrow_struct(
    rows: TDataItems,
    columns: TTableSchemaColumns,
    arrow_types: Dict[str, Optional[Any]],
    tz: str,
    caps: DestinationCapabilitiesContext = None,
) -> Optional[Any]:  # Optional[pyarrow.Table]
    """Converts row tuples to an arrow table in a single pass via a `StructArray`."""
    from dlt.common.libs.pyarrow import pyarrow as pa

    # json values typically need serialization fallbacks which fail the whole struct
    if any(
        arrow_types[name] is None or column.get("data_type") == "json"
        for name, column in columns.items()
    ):
        return None

    # the struct labels timestamps with the target zone, which shifts a naive value. they are
    # built in the zone the values carry and the timezone hint is applied after the flatten
    normalize_timestamps = tz != UTC_NAME and bool(rows)
    try:
        struct_types = (
            _struct_timestamp_types(rows, arrow_types) if normalize_timestamps else arrow_types
        )
        struct_fields = [pa.field(name, struct_types[name]) for name in columns]
        arrays = pa.array(rows, type=pa.struct(struct_fields)).flatten()
    except Exception as e:
        logger.debug(
            "Single-pass arrow conversion not possible, using per-column fallbacks:"
            f" {type(e).__name__}: {e}"
        )
        return None
    if normalize_timestamps:
        arrays = [
            (
                normalize_py_arrow_item_column(columns[field.name], field.type, array, tz, caps)[1]
                if pa.types.is_timestamp(field.type)
                else array
            )
            for field, array in zip(struct_fields, arrays)
        ]
    schema = pa.schema(
        pa.field(name, arrow_types[name], nullable=columns[name].get("nullable", True))
        for name in columns
    )
    return pa.Table.from_arrays(arrays, schema=schema)


def row_tuples_to_arrow(
    rows: TDataItems,
    caps: DestinationCapabilitiesContext,
    columns: TTableSchemaColumns,
    tz: str,
    safe_arrow_conversion: bool = True,
) -> Any:  # pyarrow.Table
    """Converts the rows to an arrow table using the columns schema.
    1. Pivot rows into columns.
    2. Convert columns to pyarrow arrays; coerce type and nullability; exclude types unsupported by arrow
    3. Create table
    4. Remove columns full of null values

    Args:
        rows: data items
        caps: capabilities of the storage backend
        columns: dlt hints about the table columns (e.g., data type, nullabe)
        tz: time zone identifier
        safe_arrow_conversion: if False, truncation and loss of precision is allowed
            ref: https://arrow.apache.org/docs/python/generated/pyarrow.compute.CastOptions.html#pyarrow.compute.CastOptions

    Returns:
        an arrow Table
    """
    from dlt.common.libs.pyarrow import pyarrow as pa

    # pyarrow struct conversion accepts only tuples and dicts, and tuple iteration is
    # ~3x faster than driver row objects (e.g. sqlalchemy Row) in the transpose below
    if rows and not isinstance(rows[0], (tuple, dict)):
        rows = [tuple(row) for row in rows]

    # compute target arrow types once; None when the type must be inferred from data
    arrow_types: Dict[str, Optional[Any]] = {
        name: get_py_arrow_datatype(column, caps, tz) if column.get("data_type") else None
        for name, column in columns.items()
    }

    if (
        arrow_table := _row_tuples_to_arrow_struct(rows, columns, arrow_types, tz, caps)
    ) is not None:
        return arrow_table

    transposed_rows = transpose_rows_to_columns(rows, column_names=columns.keys())

    arrow_arrays = []
    arrow_fields = []
    for column_name, column_data in transposed_rows.items():
        column_schema = columns[column_name]

        try:
            arrow_array = convert_array_to_arrow(
                column_data,
                caps,
                column_schema,
                tz,
                safe_arrow_conversion,
                arrow_types[column_name],
            )
        # TODO if converting to arrow fail, should we raise or skip column?
        except PyToArrowConversionException as e:
            e.field_name = column_name
            raise

        field = pa.field(
            name=column_name, type=arrow_array.type, nullable=column_schema.get("nullable", True)
        )
        arrow_arrays.append(arrow_array)
        arrow_fields.append(field)

    # NOTE careful when casting, modifying types, or enforcing schemas in place. Arrow issues are common
    # This can corrupt the data when writing to Parquet
    # ref: https://github.com/apache/arrow/issues/43146
    # ref: https://github.com/apache/arrow/issues/41667
    arrow_table = pa.Table.from_arrays(arrow_arrays, schema=pa.schema(arrow_fields))
    return arrow_table


class NameNormalizationCollision(ValueError):
    def __init__(self, reason: str) -> None:
        msg = f"Arrow column name collision after input data normalization. {reason}"
        super().__init__(msg)


def add_arrow_metadata(
    item: Union[pyarrow.Table, pyarrow.RecordBatch], metadata: dict[str, Any]
) -> pyarrow.Table:
    # Get current metadata or initialize empty
    schema = item.schema
    current = schema.metadata or {}

    # Convert new metadata to bytes and merge
    update = {k.encode("utf-8"): v.encode("utf-8") for k, v in metadata.items()}
    merged = current.copy()
    merged.update(update)

    # Apply updated schema
    new_schema = schema.with_metadata(merged)

    # Rebuild the object with updated schema
    if isinstance(item, pyarrow.Table):
        return pyarrow.Table.from_arrays(item.columns, schema=new_schema)
    else:  # RecordBatch
        return pyarrow.RecordBatch.from_arrays(item.columns, schema=new_schema)


def set_plus0000_timezone_to_utc(tbl: pyarrow.Table) -> pyarrow.Table:
    """
    Convert any +00:00 timestamp columns to UTC.
    Returns the original table object if nothing needed fixing.
    """
    arrays, fields = [], []
    changed = False

    for col, fld in zip(tbl.columns, tbl.schema):
        if pyarrow.types.is_timestamp(fld.type) and fld.type.tz == "+00:00":
            changed = True
            new_type = pyarrow.timestamp(fld.type.unit, "UTC")
            arrays.append(pyarrow.compute.cast(col, new_type))
            fields.append(pyarrow.field(fld.name, new_type, fld.nullable, fld.metadata))
        else:
            arrays.append(col)
            fields.append(fld)

    if not changed:
        return tbl

    new_schema = pyarrow.schema(fields, metadata=tbl.schema.metadata)
    return pyarrow.Table.from_arrays(arrays, schema=new_schema)


def cast_connectorx_temporal_columns(tbl: pyarrow.Table, tz: Optional[str] = None) -> pyarrow.Table:
    """
    Normalize connectorx temporal columns to microsecond precision.

    connectorx returns timestamps as date64 (milliseconds) on older versions and as
    timestamp[ns] on newer ones (the `arrow_stream` return type), and times as time64[ns].
    dlt and its destinations use microseconds and no database connectorx reads from has
    sub-microsecond resolution, so casting to `us` is lossless. date64 is rescaled to
    timestamp[us]; nanosecond timestamp and time64 columns are truncated to `us` with the
    timezone preserved; other units (ms, s, us) and unrelated columns are left untouched.

    Args:
        tbl: Input Arrow table.
        tz: Optional timezone to annotate date64 columns with (date64 carries no timezone).
            Existing timestamp columns keep their own timezone.

    Returns:
        A new table with the temporal columns cast to microsecond precision, or the original
        table if there was nothing to cast.
    """
    for idx, field in enumerate(tbl.schema):
        if pyarrow.types.is_date64(field.type):
            # date64 is milliseconds since epoch; rescale to us and optionally annotate tz
            new_type = pyarrow.timestamp("us", tz)
            tbl = tbl.set_column(idx, field.with_type(new_type), tbl.column(idx).cast(new_type))
    return truncate_nanoseconds(tbl)


def _is_arrow_uuid_extension(arrow_type: Any) -> bool:
    return (
        isinstance(arrow_type, pyarrow.BaseExtensionType)
        and arrow_type.extension_name == ARROW_UUID_EXTENSION_NAME
    )
