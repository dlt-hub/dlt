from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple, cast

import sqlglot.expressions as sge

from sqlglot.errors import OptimizeError, SchemaError
from sqlglot.schema import Schema as SQLGlotSchema, ensure_schema
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import traverse_scope

import dlt
from dlt.common.libs.sqlglot import (
    to_sqlglot_type,
    from_sqlglot_type,
    set_metadata,
    get_metadata,
    TSqlGlotDialect,
)
from dlt.common.schema.typing import (
    TTableSchemaColumns,
    TColumnSchema,
)

from dlt.dataset.exceptions import LineageFailedException, join_names
from dlt.dataset.lineage_errors import (
    LineageFailure,
    explain_ambiguous_table,
    explain_failure,
    explain_unresolved_star,
    suggest_names,
)


def _get_qualify_dialect(dialect: TSqlGlotDialect) -> Optional[str]:
    """Dialect string for `qualify` that keeps the case of dlt-normalized identifiers."""
    return f"{dialect}, normalization_strategy=case_sensitive" if dialect else None


def create_sqlglot_schema(
    schema_map: Mapping[str, Sequence[dlt.Schema]],
    dialect: TSqlGlotDialect,
) -> SQLGlotSchema:
    """Create an SQLGlot schema from multiple dlt schemas grouped by dataset name.

    Each key in `schema_map` becomes a top-level qualifier (SQL schema /
    catalog) that scopes all tables underneath it. Tables from multiple dlt
    schemas that share a dataset name are merged via `Schema.unify_schemas`;
    the first schema in each sequence is treated as the default and wins on
    column-level collisions.

    Args:
        schema_map: Mapping of dataset_name to a list of dlt schemas. The dataset name
            is used as the qualifying namespace in the generated SQLGlot
            schema.
        dialect: SQLGlot dialect for the target destination.
    """
    nested_schema: Dict[str, Dict[str, Any]] = {}

    for dataset_name, schemas in schema_map.items():
        if len(schemas) > 1:
            unified_schema = schemas[0].unify_schemas(list(schemas[1:]))
        elif schemas:
            unified_schema = schemas[0]
        else:
            continue

        sqlglot_tables: Dict[str, Any] = {}

        for table_name in unified_schema.tables.keys():
            column_mapping = {}

            for column_name, column in unified_schema.get_table_columns(
                table_name, include_incomplete=False
            ).items():
                sqlglot_type = to_sqlglot_type(
                    dlt_type=column["data_type"],
                    nullable=column.get("nullable"),
                    precision=column.get("precision"),
                    scale=column.get("scale"),
                    timezone=column.get("timezone"),
                )
                column_mapping[column_name] = set_metadata(sqlglot_type, column)

            if column_mapping:
                sqlglot_tables[table_name] = column_mapping

        nested_schema[dataset_name] = sqlglot_tables

    # keep case-sensitive so star-expansion doesn't re-fold already-normalized identifiers
    return ensure_schema(nested_schema, dialect=_get_qualify_dialect(dialect), normalize=False)


def _qualify(
    expression: sge.Query, sqlglot_schema: SQLGlotSchema, dialect: TSqlGlotDialect, lenient: bool
) -> sge.Query:
    """Qualifies a copy of `expression`. If `lenient`, keeps columns that sqlglot cannot resolve."""
    # make sure we don't modify the original expression
    expression = expression.copy()
    # prevent normalization
    expression.meta["case_sensitive"] = True
    return cast(
        sge.Query,
        qualify(
            expression,
            schema=sqlglot_schema,
            dialect=_get_qualify_dialect(dialect),
            quote_identifiers=False,
            expand_stars=True,
            # keeps columns that cannot be tied to a table instead of raising
            validate_qualify_columns=not lenient,
            # tolerates `t.unknown` on a known table like an unqualified unknown column
            allow_partial_qualification=lenient,
        ),
    )


def _find_untyped_outputs(query: sge.Query) -> Set[str]:
    """Finds the output columns that read a column without a data type, also in CTEs and subqueries."""
    by_scope: Dict[int, Set[str]] = {}
    outputs: Set[str] = set()
    # a CTE or a subquery comes before the query that reads it
    for scope in traverse_scope(query):
        for column in scope.columns:
            if column.name in by_scope.get(id(scope.sources.get(column.table)), ()):
                column.type = sge.DataType.Type.UNKNOWN
        outputs = by_scope[id(scope)] = {
            select.output_name
            for select in scope.expression.selects
            if any(col.is_type(sge.DataType.Type.UNKNOWN) for col in select.find_all(sge.Column))
        }
    return outputs


def _explain(
    error: Exception, expression: sge.Query, sqlglot_schema: SQLGlotSchema, dialect: TSqlGlotDialect
) -> LineageFailure:
    """Explains why sqlglot raised `error`."""
    try:
        failure = explain_ambiguous_table(expression, sqlglot_schema)
        if not failure:
            qualified_query = _qualify(expression, sqlglot_schema, dialect, lenient=True)
            failure = explain_failure(error, expression, qualified_query, sqlglot_schema)
        return failure
    except Exception:
        # the explanation must not hide what sqlglot raised
        return LineageFailure(str(error))


def describe_unknown_tables(
    expression: sge.Query, schema_map: Mapping[str, Sequence[dlt.Schema]], default_dataset: str
) -> List[str]:
    """Explains why the schemas in `schema_map` have no columns for the tables of `expression`."""
    notes: List[str] = []
    cte_names = {cte.alias_or_name for cte in expression.find_all(sge.CTE)}
    for table in expression.find_all(sge.Table):
        # a table function has no name
        if not table.name or table.name in cte_names:
            continue
        dataset_name = table.db or default_dataset
        schemas = schema_map.get(dataset_name)
        if schemas is None:
            notes.append(
                f"Table `{table.name}` refers to dataset `{dataset_name}`, which is not a dataset"
                f" of this relation. Known datasets: {join_names(list(schema_map))}."
            )
        elif not any(table.name in schema.tables for schema in schemas):
            known = sorted(
                {name for s in schemas for name in s.data_table_names(include_incomplete=True)}
            )
            hint = suggest_names(table.name, known)
            if not hint and known:
                hint = f" Known tables: {join_names(known)}."
            elif not hint:
                hint = " The schema has no data tables."
            notes.append(
                f"Table `{table.name}` is not in the schema of dataset `{dataset_name}`.{hint}"
            )
        elif not any(s.get_table_columns(table.name) for s in schemas if table.name in s.tables):
            notes.append(
                f"Table `{table.name}` exists in dataset `{dataset_name}` but none of its columns"
                " has a data type. dlt cannot compute lineage for such a table. Load data into the"
                " table or declare `columns` with data types."
            )
    return notes


def compute_columns_schema(
    expression: sge.Expression,
    sqlglot_schema: SQLGlotSchema,
    dialect: TSqlGlotDialect,
    allow_partial: bool = False,
    keep_expression_types: bool = False,
) -> Tuple[TTableSchemaColumns, sge.Query]:
    """Compute the dlt columns schema of the output of an SQL SELECT query. No case-folding or
    quoting is performed on the query.

    Columns that come from tables unknown to `sqlglot_schema`, or whose type sqlglot cannot derive,
    have no `data_type`.

    Args:
        expression (sge.Expression): Parsed SQL query, with identifiers in the dlt schema
            namespace. It is not modified.
        sqlglot_schema (SQLGlotSchema): Schema of the tables the query reads, as created by
            `create_sqlglot_schema`. Provides column types and dlt column hints.
        dialect (TSqlGlotDialect): SQLGlot dialect used to qualify the query.
        allow_partial (bool): If True, columns that cannot be resolved and expressions that read
            them have no `data_type`, and a `*` over a table unknown to `sqlglot_schema` is skipped.
        keep_expression_types (bool): If True, such expressions keep the type that sqlglot derives,
            for example text for `UPPER(unknown)`.

    Returns:
        Tuple[TTableSchemaColumns, sge.Query]: The dlt columns schema of the query output, keyed
            by output column name, and the qualified query with every column tied to its table,
            stars expanded and every projection aliased.

    Raises:
        LineageFailedException: If the query is not a SELECT or, unless `allow_partial` is set,
            a column cannot be resolved or a `*` selects from a table unknown to `sqlglot_schema`.
    """
    if not isinstance(expression, sge.Query):
        raise LineageFailedException(
            "The SQL query is not a SELECT statement. dlt received an SQL expression of type"
            f" {type(expression).__name__}.",
            reason="not_select",
        )

    is_partial = False
    try:
        try:
            select_expression = _qualify(expression, sqlglot_schema, dialect, lenient=False)
        except (OptimizeError, SchemaError):
            if not allow_partial:
                raise
            select_expression = _qualify(expression, sqlglot_schema, dialect, lenient=True)
            is_partial = True
    except (OptimizeError, SchemaError) as e:
        failure = _explain(e, expression, sqlglot_schema, dialect)
        raise LineageFailedException(**failure._asdict()) from e

    select_expression = annotate_types(select_expression, schema=sqlglot_schema)
    untyped: Set[str] = set()
    if is_partial and not keep_expression_types:
        untyped = _find_untyped_outputs(select_expression)

    dlt_table_schema: dict[str, TColumnSchema] = {}
    for col in select_expression.selects:
        if col.output_name == "*":
            if allow_partial:
                continue
            failure = explain_unresolved_star(expression, select_expression, sqlglot_schema)
            raise LineageFailedException(**failure._asdict())
        if col.output_name in untyped:
            dlt_table_schema[col.output_name] = {"name": col.output_name}
            continue

        data_type_hints = from_sqlglot_type(sqlglot_type=col.type)
        additional_hints = get_metadata(sqlglot_type=col.type)
        # get original name for queries that aliased the source dlt column
        propagated_name = additional_hints.pop("name", None)
        # NOTE dictionary unpacking order matters; unpacking `data_type_hints` last ensures precedence.
        dlt_table_schema[col.output_name] = {
            "name": col.output_name,
            **additional_hints,
            **data_type_hints,
        }
        if propagated_name and col.output_name != propagated_name:
            dlt_table_schema[col.output_name]["x-original-name"] = propagated_name  # type: ignore[typeddict-unknown-key]

    return dlt_table_schema, select_expression
