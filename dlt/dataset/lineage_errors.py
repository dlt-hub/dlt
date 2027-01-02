"""Finds out why sqlglot cannot compute the lineage of a query and explains it to the user."""

import difflib
from typing import Any, Dict, List, NamedTuple, Optional, Sequence, Tuple, Type

import sqlglot.expressions as sge
from sqlglot.errors import OptimizeError, SchemaError
from sqlglot.optimizer.qualify_columns import Resolver
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlglot.schema import Schema as SQLGlotSchema

from dlt.dataset.exceptions import UNRESOLVED_COLUMN_REASONS, TLineageFailureReason, join_names

TLineageSource = Tuple[str, List[str]]
"""Label of a query source, for example table `ds.jobs` (alias `j`), and its columns.
The columns are empty when unknown."""

SOURCE_KINDS: Dict[Type[sge.Expression], str] = {
    sge.Table: "table",
    sge.Subquery: "subquery",
    sge.Unnest: "UNNEST",
    sge.Values: "VALUES",
    sge.Lateral: "LATERAL",
}
"""Query nodes that the query text can alias"""


class LineageFailure(NamedTuple):
    msg: str
    reason: TLineageFailureReason = "other"
    column: Optional[str] = None


def suggest_names(name: str, known: Sequence[str]) -> str:
    """Sentence with the names in `known` that are similar to `name`, empty if there are none."""
    close = ", ".join(f"`{match}`" for match in difflib.get_close_matches(name, known))
    return f" Did you mean: {close}?" if close else ""


def _describe_sources(
    scope: Scope, sqlglot_schema: SQLGlotSchema, alias_kinds: Dict[str, str]
) -> Dict[str, TLineageSource]:
    """Labels the sources of `scope` and lists their columns."""
    resolver = Resolver(scope, sqlglot_schema)
    sources: Dict[str, TLineageSource] = {}
    for alias, source in scope.sources.items():
        # sqlglot names sources without an alias. such a name is not in `alias_kinds`
        if isinstance(source, sge.Table):
            if isinstance(source.this, sge.Identifier):
                label = f"table `{sge.table_name(source)}`"
            else:
                label = f"table function `{source.this.sql()}`"
            if alias in alias_kinds and alias != source.name:
                label += f" (alias `{alias}`)"
        elif source.is_cte:
            label = f"CTE `{alias}`"
        elif alias in alias_kinds:
            label = f"{alias_kinds[alias]} `{alias}`"
        else:
            label = "unaliased subquery"
        try:
            columns = list(resolver.get_source_columns(alias))
        except (OptimizeError, SchemaError):
            columns = []
        sources[alias] = (label, [] if "*" in columns else columns)
    return sources


def _describe_scopes(
    expression: sge.Query, qualified_query: sge.Query, sqlglot_schema: SQLGlotSchema
) -> List[Tuple[Scope, Dict[str, TLineageSource]]]:
    """The sources of each SELECT in `qualified_query`, labeled as in `expression`."""
    alias_kinds = {
        node.alias: kind
        for node_type, kind in SOURCE_KINDS.items()
        for node in expression.find_all(node_type)
        if node.alias
    }
    return [
        (scope, _describe_sources(scope, sqlglot_schema, alias_kinds))
        for scope in traverse_scope(qualified_query)
        if isinstance(scope.expression, sge.Select)
    ]


def _find_source(
    scope: Optional[Scope], alias: str, by_scope: Dict[int, Dict[str, TLineageSource]]
) -> Optional[TLineageSource]:
    """Finds `alias` in `scope` and, for correlated subqueries, in the enclosing scopes."""
    while scope is not None:
        sources = by_scope.get(id(scope), {})
        if alias in sources or not scope.can_be_correlated:
            return sources.get(alias)
        scope = scope.parent
    return None


def _explain_column(
    column: sge.Column, scope: Scope, by_scope: Dict[int, Dict[str, TLineageSource]]
) -> Optional[LineageFailure]:
    """Explains why dlt does not find `column`, `None` if it does."""
    name = column.name
    sources = by_scope[id(scope)]
    labels = ", ".join(label for label, _ in sources.values())
    query_sources = f" Query sources: {labels}." if labels else ""
    reason: TLineageFailureReason
    if column.table:
        source = _find_source(scope, column.table, by_scope)
        if source is None:
            msg = (
                f"`{column.table}.{name}` refers to `{column.table}`. The query has no table, alias"
                f" or CTE `{column.table}`.{query_sources}"
                f"{suggest_names(column.table, list(sources))}"
            )
            return LineageFailure(msg, "unknown_qualifier", name)
        label, columns = source
        # sqlglot accepts qualified columns of tables it does not know
        if not columns or name in columns:
            return None
        reason = "unknown_column"
        # labels are lowercase because they also render inside sentences
        msg = f"{label[:1].upper()}{label[1:]} has no column `{name}`."
        sources = {column.table: source}
    else:
        owners = {alias: source for alias, source in sources.items() if name in source[1]}
        unknown = {alias: label for alias, (label, columns) in sources.items() if not columns}
        if len(owners) == 1:
            return None
        if owners:
            reason = "ambiguous_column"
            msg = (
                f"Column `{name}` is ambiguous: it exists in"
                f" {', '.join(label for label, _ in owners.values())}. Qualify it with the table"
                " alias."
            )
            sources = owners
        elif unknown:
            reason = "unknown_table"
            msg = (
                f"Column `{name}` has no known source: dlt does not know the columns of"
                f" {', '.join(unknown.values())}."
            )
            # a name that sqlglot made up is not in the label
            aliases = [alias for alias, label in unknown.items() if f"{alias}`" in label]
            if aliases:
                msg += f" Add the table name to the column, for example `{aliases[0]}.{name}`."
        else:
            reason = "column_not_found"
            msg = f"No source of the query has column `{name}`.{query_sources}"
    known = sorted({known_name for _, columns in sources.values() for known_name in columns})
    if reason != "ambiguous_column":
        msg += suggest_names(name, known)
    for label, columns in sources.values():
        if columns:
            msg += f"\nKnown columns of {label}, {len(columns)} in total: {join_names(columns)}"
    return LineageFailure(msg, reason, name)


def explain_failure(
    error: Exception,
    expression: sge.Query,
    qualified_query: sge.Query,
    sqlglot_schema: SQLGlotSchema,
) -> LineageFailure:
    """Names the column of `expression` that made sqlglot raise `error`."""
    scopes = _describe_scopes(expression, qualified_query, sqlglot_schema)
    by_scope = {id(scope): sources for scope, sources in scopes}
    columns = [(column, scope) for scope, _ in scopes for column in scope.columns]
    failures = [_explain_column(column, scope, by_scope) for column, scope in columns]
    if qualified_query.is_star:
        failures.append(explain_unresolved_star(expression, qualified_query, sqlglot_schema))
    # a data type hint can repair the other reasons
    failures.sort(key=lambda f: f is None or f.reason in UNRESOLVED_COLUMN_REASONS)
    return next(filter(None, failures), LineageFailure(str(error)))


def explain_ambiguous_table(
    expression: sge.Query, sqlglot_schema: SQLGlotSchema
) -> Optional[LineageFailure]:
    """Finds an unqualified table that exists in more than one dataset of `sqlglot_schema`."""
    mapping: Dict[str, Dict[str, Any]] = getattr(sqlglot_schema, "mapping", {})
    cte_names = {cte.alias_or_name for cte in expression.find_all(sge.CTE)}
    for table in expression.find_all(sge.Table):
        if table.db or table.name in cte_names:
            continue
        datasets = [f"`{name}`" for name, tables in mapping.items() if table.name in tables]
        if len(datasets) > 1:
            msg = (
                f"Table `{table.name}` exists in several datasets: {', '.join(datasets)}. Qualify"
                " it with the dataset name."
            )
            return LineageFailure(msg, "ambiguous_table")
    return None


def explain_unresolved_star(
    expression: sge.Query, qualified_query: sge.Query, sqlglot_schema: SQLGlotSchema
) -> LineageFailure:
    """Names the tables of `expression` that stop dlt from expanding `*`."""
    scopes = _describe_scopes(expression, qualified_query, sqlglot_schema)
    all_sources = [source for _, sources in scopes for source in sources.values()]
    labels = [label for label, columns in all_sources if not columns]
    # sqlglot 30 does not expand `*` over equal names
    equal = [label for label, columns in all_sources if len(set(columns)) < len(columns)]
    if equal and not labels:
        msg = (
            f"dlt cannot expand `*` because several columns of {', '.join(equal)} have the same"
            " name. Give them different aliases."
        )
        return LineageFailure(msg, "unresolved_star")
    msg = (
        f"dlt cannot expand `*` because it does not know the columns of {', '.join(labels)}. Select"
        " the columns explicitly or limit `*` to known tables, for example `known_table.*`."
    )
    return LineageFailure(msg, "unresolved_star")
