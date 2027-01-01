"""Checks the columns of relations that resources yield against the columns of their tables."""

from typing import Dict, TYPE_CHECKING

from dlt.common.schema import Schema
from dlt.common.schema.exceptions import SchemaIdentifierNormalizationCollision
from dlt.common.schema.typing import C_DLT_ID, C_DLT_LOAD_ID, TTableSchema
from dlt.common.schema.utils import is_complete_column

from dlt.dataset.exceptions import UNRESOLVED_COLUMN_REASONS, LineageFailedException
from dlt.extract.exceptions import ModelColumnsWithoutDataType

if TYPE_CHECKING:
    from dlt.dataset.relation import Relation


def ensure_complete_lineage(relation: "Relation") -> "Relation":
    """Returns `relation`, or its copy with partial lineage if it selects columns that are not in
    the dlt schema. Hints can set the data types of such columns."""
    if relation._execute_raw_query:
        # BREAKING: a raw query with hints for its columns was loaded
        raise LineageFailedException(
            "A raw query runs as written, so dlt does not know its columns and cannot load it."
            " Create the relation without `_execute_raw_query=True`.",
            reason="raw_query",
        )
    try:
        relation.columns_schema
        return relation
    except LineageFailedException as ex:
        if ex.reason in UNRESOLVED_COLUMN_REASONS:
            partial = relation.with_partial_lineage()
            if not all(is_complete_column(col) for col in partial.columns_schema.values()):
                return partial
        # the error is in another part of the query, for example a filter
        raise


def verify_column_names(relation: "Relation", table_name: str, schema: Schema) -> None:
    """Raises `SchemaIdentifierNormalizationCollision` if two columns that `relation` selects have
    the same normalized name."""
    originals: Dict[str, str] = {}
    # `columns_schema` has equal names only once
    for select in relation._lineage().qualified_query.selects:
        name = select.output_name
        normalized_name = schema.naming.normalize_path(name)
        if normalized_name in originals:
            # BREAKING: one of the columns was lost or the load job failed
            raise SchemaIdentifierNormalizationCollision(
                schema.name,
                table_name,
                "column",
                name,
                originals[normalized_name],
                schema.naming.name(),
                "Give the columns different names in the query.",
            )
        originals[normalized_name] = name


def set_dlt_column_hints(table: TTableSchema, schema: Schema) -> None:
    """Makes `_dlt_id` and `_dlt_load_id` nullable `text` columns if `table` has them."""
    for name in (C_DLT_ID, C_DLT_LOAD_ID):
        column = table["columns"].get(schema.naming.normalize_path(name))
        if column is not None:
            column.setdefault("data_type", "text")
            # a NOT NULL column cannot be added to a table with rows
            if not column.get("primary_key"):
                column.pop("nullable", None)


def verify_data_types(
    relation: "Relation",
    resolved: "Relation",
    table: TTableSchema,
    schema: Schema,
    resource_name: str,
) -> None:
    """Raises if a selected column has a data type neither in `table`, computed from the hints, nor
    in the existing table in `schema`.

    Args:
        relation: The relation that the resource yielded.
        resolved: The relation that `ensure_complete_lineage` returned for it.
        table: Table computed from the hints of the resource.
        schema: Schema with the existing table.
        resource_name: Name of the resource.

    Raises:
        LineageFailedException: If dlt cannot resolve a column of `relation`.
        ModelColumnsWithoutDataType: If dlt resolves all columns.
    """
    typed = {name for name, col in table["columns"].items() if is_complete_column(col)}
    # a column that dlt does not find can be a typo, also when the existing table has it
    if resolved is relation and table["name"] in schema.tables:
        typed.update(schema.get_table_columns(table["name"]))
    # hints can have more columns than the query selects
    untyped = [
        name for name in resolved.columns_schema if schema.naming.normalize_path(name) not in typed
    ]
    if not untyped:
        return
    try:
        relation.columns_schema
    except LineageFailedException as ex:
        ex.notes.append(
            f"If the query is correct, set the data type of columns {untyped} with the `columns`"
            " hint."
        )
        raise
    # BREAKING: these columns were dropped with a warning
    raise ModelColumnsWithoutDataType(
        resource_name,
        table["name"],
        untyped,
        relation.to_sql(_raw_query=True),
        relation._describe_unknown_tables(),
    )
