import contextlib
import string
from datetime import datetime, timezone
from functools import partial
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple, cast

from dlt.common import logger
from dlt.common.configuration.inject import with_config
from dlt.common.destination.exceptions import (
    DestinationCapabilitiesException,
    IdentifierTooLongException,
)
from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.destination.exceptions import UnsupportedDataType
from dlt.common.destination.capabilities import DestinationCapabilitiesContext, LOADER_FILE_FORMATS
from dlt.common.schema import Schema
from dlt.common.schema.exceptions import (
    SchemaCorruptedException,
    SchemaIdentifierNormalizationCollision,
    TableNotFound,
)
from dlt.common.schema.typing import (
    C_DLT_LOAD_ID,
    TColumnSchema,
    TColumnType,
    TLoaderMergeStrategy,
    TLoaderReplaceStrategy,
    TSchemaTables,
    TTableSchema,
)
from dlt.common.schema.utils import (
    fill_hints_from_parent_and_clone_table,
    get_first_column_name_with_prop,
    get_merge_strategy,
    get_root_table,
    is_complete_column,
    is_nested_table,
    find_incomplete_columns,
)
from dlt.common.storages import ParsedLoadJobFileName
from dlt.common.storages.exceptions import CurrentLoadPackageStateNotAvailable
from dlt.common.storages.load_package import load_package_state
from dlt.common.time import (
    DATETIME_PLACEHOLDERS,
    datetime_to_placeholders,
    datetime_to_timestamp,
    datetime_to_timestamp_ms,
    ensure_datetime,
    ensure_datetime_in_tz,
    normalize_timezone,
    reduce_datetime_precision,
)
from dlt.common.typing import ConfigValue, DictStrStr, TAnyDateTime, TLoaderFileFormat

MERGE_CONDITION_PLACEHOLDERS = ("table", "staging_table")
"""Placeholders that expand to table identifiers."""
MERGE_CONDITION_VALUE_PLACEHOLDERS = (
    "load_id",
    "table_name",
    "load_package_timestamp",
    "load_package_timestamp_ms",
    "boundary_timestamp",
    "curr_date",
    *sorted(DATETIME_PLACEHOLDERS),
)
"""Placeholders that dlt fills from the load package. They expand to literals."""


def _get_condition_placeholders(hint_name: str, filter_: str) -> Set[str]:
    try:
        return {name for _, name, _, _ in string.Formatter().parse(filter_) if name is not None}
    except ValueError as format_ex:
        raise ValueError(
            f"dlt cannot parse `{hint_name}` `{filter_}`: {format_ex}. To write a literal brace,"
            " use `{{` or `}}`."
        ) from format_ex


def validate_merge_condition(
    hint_name: str, filter_: str, placeholders: Sequence[str] = MERGE_CONDITION_PLACEHOLDERS
) -> None:
    """Raises `ValueError` if the merge condition `filter_` is malformed or uses a placeholder
    not in `placeholders`.
    """
    used = _get_condition_placeholders(hint_name, filter_)
    if unknown := sorted(used.difference(placeholders)):
        if placeholders:
            available = ", ".join("`{" + name + "}`" for name in placeholders)
            allowed = f"It accepts only these placeholders: {available}."
        else:
            allowed = "It accepts no placeholders."
        raise ValueError(
            f"`{hint_name}` `{filter_}` uses unknown placeholders"
            f" {', '.join('`{' + name + '}`' for name in unknown)}. {allowed} To write a literal"
            " brace, use `{{` or `}}`."
        )


def get_merge_placeholder_values(table_name: str) -> Dict[str, Any]:
    """Returns the values of the value placeholders of `table_name` in the current load package.

    Returns an empty dict outside of a load package.
    """
    try:
        package = load_package_state()
    except CurrentLoadPackageStateNotAvailable:
        return {}
    state = package["state"]
    values = dict(state.get("placeholders", {}).get(table_name, {}))
    values.update(load_id=package["load_id"], table_name=table_name)
    if state.get("created_at"):
        created_at = ensure_datetime_in_tz(state["created_at"], timezone.utc)
        values.setdefault("boundary_timestamp", created_at)
        values["load_package_timestamp"] = datetime_to_timestamp(created_at)
        values["load_package_timestamp_ms"] = datetime_to_timestamp_ms(created_at)
        values["curr_date"] = created_at.date()
        for name, rendered in datetime_to_placeholders(created_at).items():
            if name in DATETIME_PLACEHOLDERS:
                # a SQL condition compares numbers to numbers, `{MM}` is 1, not '01'
                values[name] = int(rendered) if rendered.isdigit() else rendered
    return values


def to_literal_datetime(
    value: TAnyDateTime, supports_tz_aware_datetime: bool = True, precision: int = 6
) -> datetime:
    """Returns `value` as the destination stores a loaded timestamp: in the context timezone, as
    the naive wall clock on a destination without tz support, at `precision`. A naive value is
    read in the context timezone."""
    value = normalize_timezone(ensure_datetime(value), supports_tz_aware_datetime)
    return reduce_datetime_precision(value, precision)


def get_scd2_timestamps(
    root_table: TTableSchema, caps: DestinationCapabilitiesContext
) -> Tuple[datetime, Optional[datetime]]:
    """Returns the boundary and active record timestamps of an `scd2` table as literal values of
    the destination, see `to_literal_datetime`. The boundary comes from the load package."""
    # `x-boundary-timestamp` of older schemas is a stale value and is never read
    boundary = get_merge_placeholder_values(root_table["name"])["boundary_timestamp"]
    to_column = get_first_column_name_with_prop(root_table, "x-active-record-timestamp")
    active_record = root_table["columns"][to_column]["x-active-record-timestamp"]  # type: ignore[typeddict-item]
    # the literal is written to and compared with the validity columns, so it must not be finer
    to_literal = partial(
        to_literal_datetime,
        supports_tz_aware_datetime=caps.supports_tz_aware_datetime,
        precision=caps.timestamp_precision,
    )
    return to_literal(boundary), None if active_record is None else to_literal(active_record)


def expand_merge_condition(
    hint_name: str,
    filter_: str,
    identifiers: Dict[str, str],
    values: Dict[str, Any],
    escape_literal: Callable[[Any], Any],
    supports_tz_aware_datetime: bool = True,
    timestamp_precision: int = 6,
) -> str:
    """Expands identifier placeholders as they are and value placeholders as escaped literals.
    A `datetime` value is converted with `to_literal_datetime`. A list or tuple value expands
    to a list of literals for `IN`, an empty one to `(NULL)`.

    Raises `ValueError` if `filter_` uses a placeholder that has no identifier or value.
    """

    def _to_literal(value: Any) -> Any:
        if isinstance(value, datetime):
            value = to_literal_datetime(value, supports_tz_aware_datetime, timestamp_precision)
        return escape_literal(value)

    validate_merge_condition(hint_name, filter_, [*identifiers, *values])
    literals: Dict[str, Any] = {}
    for name in _get_condition_placeholders(hint_name, filter_):
        if name in identifiers:
            continue
        value = values[name]
        if isinstance(value, (list, tuple)):
            # `IN ()` is not valid SQL, `IN (NULL)` matches no rows
            literals[name] = f"({', '.join(map(str, map(_to_literal, value))) or 'NULL'})"
        else:
            literals[name] = _to_literal(value)
    # a trailing semicolon ends the statement, but more SQL can come after the condition
    return filter_.format(**identifiers, **literals).rstrip("; \t\r\n")


def get_merge_compare_columns(table: TTableSchema) -> List[str]:
    """Returns names of columns whose values decide whether a merged row changed.

    Returns only the row version column when the table has one. Otherwise excludes the key
    columns, the `hard_delete` column and `_dlt_load_id`.
    """
    if row_version := get_first_column_name_with_prop(table, "x-row-version"):
        return [row_version]
    key_props = ("primary_key", "row_key", "parent_key", "root_key", "hard_delete")
    # the load id changes on every load. The comparison ignores case, since a naming convention can
    # case-fold it
    return [
        name
        for name, column in table["columns"].items()
        # TODO: pass the naming convention here to compare the names correctly
        if name.lower() != C_DLT_LOAD_ID and not any(column.get(prop) for prop in key_props)
    ]


def get_merge_changed_cond(
    table: TTableSchema,
    source_alias: str,
    target_alias: str,
    escape_id: Callable[[str], str] = str,
) -> Optional[str]:
    """Returns a SQL condition that holds when a source row differs from its target row.

    Returns `None` when the table has no columns to compare.
    """
    compare_columns = get_merge_compare_columns(table)
    if not compare_columns:
        return None
    if get_first_column_name_with_prop(table, "x-row-version"):
        # the row version is not nullable, so a direct comparison is exact
        column = escape_id(compare_columns[0])
        return f"{source_alias}.{column} <> {target_alias}.{column}"
    return " OR ".join(
        f"({source_alias}.{c} IS DISTINCT FROM {target_alias}.{c})"
        for c in map(escape_id, compare_columns)
    )


def verify_schema_capabilities(
    schema: Schema,
    capabilities: DestinationCapabilitiesContext,
    destination_type: str,
    warnings: bool = True,
) -> List[Exception]:
    """Verifies `load_tables` that have all hints filled by job client before loading against capabilities.
    Returns a list of exceptions representing critical problems with the schema.
    It will log warnings by default. It is up to the caller to eventually raise exception

    * Checks all table and column name lengths against destination capabilities and raises on too long identifiers
    * Checks if schema has collisions due to case sensitivity of the identifiers
    """

    # collect all exceptions to show all problems in the schema
    exception_log: List[Exception] = []
    # combined casing function
    case_identifier = lambda ident: capabilities.casefold_identifier(
        (str if capabilities.has_case_sensitive_identifiers else str.casefold)(ident)
    )
    table_name_lookup: DictStrStr = {}
    # name collision explanation
    collision_msg = "Destination is case " + (
        "sensitive" if capabilities.has_case_sensitive_identifiers else "insensitive"
    )
    if capabilities.casefold_identifier is not str:
        collision_msg += (
            f" but it uses {capabilities.casefold_identifier} to generate case insensitive"
            " identifiers. You may try to change the destination capabilities by changing the"
            " `casefold_identifier` to `str`"
        )
    collision_msg += (
        ". Please clean up your data before loading so the entities have different name. You can"
        " also change to case insensitive naming convention. Note that in that case data from both"
        " columns will be merged into one."
    )

    # check for any table clashes
    for table in schema.data_tables():
        table_name = table["name"]
        # detect table name conflict
        cased_table_name = case_identifier(table_name)
        if cased_table_name in table_name_lookup:
            conflict_table_name = table_name_lookup[cased_table_name]
            exception_log.append(
                SchemaIdentifierNormalizationCollision(
                    schema.name,
                    table_name,
                    "table",
                    table_name,
                    conflict_table_name,
                    schema.naming.name(),
                    collision_msg,
                )
            )
        table_name_lookup[cased_table_name] = table_name
        if len(table_name) > capabilities.max_identifier_length:
            exception_log.append(
                IdentifierTooLongException(
                    destination_type,
                    "table",
                    table_name,
                    capabilities.max_identifier_length,
                )
            )

        column_name_lookup: DictStrStr = {}
        for column_name in dict(table["columns"]):
            # detect table name conflict
            cased_column_name = case_identifier(column_name)
            if cased_column_name in column_name_lookup:
                conflict_column_name = column_name_lookup[cased_column_name]
                exception_log.append(
                    SchemaIdentifierNormalizationCollision(
                        schema.name,
                        table_name,
                        "column",
                        column_name,
                        conflict_column_name,
                        schema.naming.name(),
                        collision_msg,
                    )
                )
            column_name_lookup[cased_column_name] = column_name
            if len(column_name) > capabilities.max_column_identifier_length:
                exception_log.append(
                    IdentifierTooLongException(
                        destination_type,
                        "column",
                        f"{table_name}.{column_name}",
                        capabilities.max_column_identifier_length,
                    )
                )
    return exception_log


def column_type_to_str(column: TColumnType) -> str:
    """Converts column type to db-like type string"""
    data_type: str = column["data_type"]
    precision = column.get("precision")
    scale = column.get("scale")
    if precision is not None and scale is not None:
        data_type += f"({precision},{scale})"
    elif precision is not None:
        data_type += f"({precision})"
    return data_type


def verify_supported_data_types(
    prepared_tables: Iterable[PreparedTableSchema],
    new_jobs: Iterable[ParsedLoadJobFileName],
    capabilities: DestinationCapabilitiesContext,
    destination_type: str,
    warnings: bool = True,
) -> List[Exception]:
    exception_log: List[Exception] = []
    # can't check types without type mapper
    if capabilities.type_mapper is None or not new_jobs:
        return exception_log

    type_mapper = capabilities.get_type_mapper()

    # index available file formats
    table_file_formats: Dict[str, Set[TLoaderFileFormat]] = {}
    for parsed_file in new_jobs:
        formats = table_file_formats.setdefault(parsed_file.table_name, set())
        if parsed_file.file_format in LOADER_FILE_FORMATS:
            formats.add(parsed_file.file_format)  # type: ignore[arg-type]
    # all file formats
    all_file_formats = set(capabilities.supported_loader_file_formats or []) | set(
        capabilities.supported_staging_file_formats or []
    )

    for table in prepared_tables:
        # map types
        for column in table["columns"].values():
            # do not verify incomplete columns, those won't be created
            if not is_complete_column(column):
                continue
            try:
                type_mapper.to_destination_type(column, table)
            except Exception as ex:
                # collect mapping exceptions
                exception_log.append(ex)
            # ensure if types can be loaded from file formats present in jobs
            for format_ in table_file_formats.get(table["name"], []):
                try:
                    type_mapper.ensure_supported_type(column, table, format_)
                except ValueError as err:
                    # figure out where data type is supported
                    available_in_formats: List[TLoaderFileFormat] = []
                    for candidate_format in all_file_formats - set([format_]):
                        with contextlib.suppress(Exception):
                            type_mapper.ensure_supported_type(column, table, candidate_format)
                            available_in_formats.append(candidate_format)
                    exception_log.append(
                        UnsupportedDataType(
                            destination_type,
                            table["name"],
                            column["name"],
                            column_type_to_str(column),
                            format_,
                            available_in_formats,
                            err.args[0],
                        )
                    )

    return exception_log


def verify_nested_write_disposition(
    schema: Schema,
    prepared_tables: Iterable[PreparedTableSchema],
    prepare_table: Callable[[str], PreparedTableSchema],
) -> List[Exception]:
    """Verifies that nested tables in `prepared_tables` have the write disposition of their root
    tables, prepared with `prepare_table` if not loaded. Returns a list of exceptions."""
    exception_log: List[Exception] = []
    prepared = {table["name"]: table for table in prepared_tables}
    for table in prepared.values():
        if not is_nested_table(table):
            continue
        root_name = get_root_table(schema.tables, table["name"])["name"]
        # destinations may change write dispositions ie. a staging filesystem appends
        root_table = prepared.get(root_name) or prepare_table(root_name)
        if table["write_disposition"] != root_table["write_disposition"]:
            exception_log.append(
                SchemaCorruptedException(
                    schema.name,
                    f"Nested table `{table['name']}` has `{table['write_disposition']}` write"
                    f" disposition and its root table `{root_name}` has"
                    f" `{root_table['write_disposition']}`. A nested table loads with the write"
                    " disposition of its root table. Set `primary_key` or `merge_key` on the"
                    " nested table to give it its own write disposition.",
                )
            )
    return exception_log


@with_config
def prepare_load_table(
    tables: TSchemaTables,
    table: TTableSchema,
    destination_capabilities: DestinationCapabilitiesContext = ConfigValue,
) -> PreparedTableSchema:
    """Prepares a table schema to be loaded by filling missing hints and doing other modifications required by given destination.

    `destination_capabilities` are injected from context if not explicitly passed.

    Returns: prepared table, note: `table` is cloned
    """
    table_name = table["name"]
    try:
        prep_table = fill_hints_from_parent_and_clone_table(tables, table)
        table_format = prep_table.get("table_format")
        # set table format if preferred
        if destination_capabilities.preferred_table_format and not table_format:
            prep_table["table_format"] = destination_capabilities.preferred_table_format
        # if table_format == "preferred":
        #     # NOTE: can also set None as table format
        #     prep_table["table_format"] = destination_capabilities.preferred_table_format
        if table_format == "native":
            # no special table format, use whatever is supported
            prep_table["table_format"] = None
        # remove incomplete columns
        for column, _ in find_incomplete_columns(table):
            prep_table["columns"].pop(column["name"])
        for column in prep_table["columns"].values():
            _drop_unsupported_precision_hints(column, destination_capabilities)
        return prep_table  # type: ignore[return-value]
    except KeyError:
        raise TableNotFound("<>", table_name)


def resolve_replace_strategy(
    table: PreparedTableSchema,
    required_strategy: Optional[TLoaderReplaceStrategy],
    destination_capabilities: Optional[DestinationCapabilitiesContext],
) -> Optional[TLoaderReplaceStrategy]:
    """Returns replace strategy for the supplied prepared table and destination capabilities.
    If `required_strategy` cannot be fulfilled or capabilities do not support replace, None is returned.
    """
    supported_replace_strategies = (
        destination_capabilities.replace_strategies_selector(
            destination_capabilities.supported_replace_strategies, table_schema=table
        )
        if destination_capabilities.replace_strategies_selector
        else destination_capabilities.supported_replace_strategies
    )
    if not supported_replace_strategies:
        return None

    if required_strategy and required_strategy not in supported_replace_strategies:
        return None

    return required_strategy or supported_replace_strategies[0]


@with_config
def resolve_merge_strategy(
    tables: TSchemaTables,
    table: TTableSchema,
    destination_capabilities: Optional[DestinationCapabilitiesContext] = ConfigValue,
    *,
    is_prepared: bool,
) -> Optional[TLoaderMergeStrategy]:
    """Resolve merge strategy for a table, possibly resolving the 'x-merge-strategy from a table chain. strategies selector in `destination_capabilities`
    is used if present. If `table` does not contain strategy hint, a default value will be used which is the first.

    `destination_capabilities` are injected from context if not explicitly passed. A table
    prepared by a job client (`is_prepared`) is used as it is, other tables are prepared from
    `tables`.

    Returns None if table write disposition is not merge
    """
    if table.get("write_disposition") == "merge":
        destination_capabilities = (
            destination_capabilities or DestinationCapabilitiesContext.generic_capabilities()
        )
        supported_strategies = destination_capabilities.supported_merge_strategies
        if not is_prepared:
            table = prepare_load_table(tables, table, destination_capabilities)

        table_name = table["name"]
        if destination_capabilities.merge_strategies_selector:
            supported_strategies = destination_capabilities.merge_strategies_selector(
                supported_strategies, table_schema=table
            )
        if not supported_strategies:
            return None
        merge_strategy = cast(
            Optional[TLoaderMergeStrategy],
            (
                table.get("x-merge-strategy")
                if is_prepared
                else get_merge_strategy(tables, table_name)
            ),
        )
        # use first merge strategy as default
        if merge_strategy is None and supported_strategies:
            merge_strategy = supported_strategies[0]
        if merge_strategy not in supported_strategies:
            raise DestinationCapabilitiesException(
                f"`{merge_strategy}` merge strategy not supported for table `{table_name}`. "
                f"Available strategies: {supported_strategies}"
            )
        return merge_strategy
    return None


def _drop_unsupported_precision_hints(
    column: TColumnSchema, destination_capabilities: DestinationCapabilitiesContext
) -> None:
    if "precision" not in column:
        return

    if (
        column["data_type"] == "timestamp"
        and not destination_capabilities.supports_timestamp_precision_configuration
    ):
        column.pop("precision", None)
    elif (
        column["data_type"] == "binary"
        and not destination_capabilities.supports_binary_precision_configuration
    ):
        column.pop("precision", None)
