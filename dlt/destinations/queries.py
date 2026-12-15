from typing import List, Optional

import sqlglot.expressions as sge

from dlt.common.libs.sqlglot import wrap_as_derived_table


def build_row_counts_expr(
    table_name: str,
    quoted_identifiers: bool = True,
    dlt_load_id_col: str = None,
    load_id: str = None,
    from_expr: Optional[sge.Expression] = None,
) -> sge.Select:
    """Builds a SQL expression to count rows in a table, optionally filtering by a load ID.
    Counts rows of `from_expr` instead of the table when given."""

    if bool(load_id) ^ bool(dlt_load_id_col):
        raise ValueError("Both `load_id` and `dlt_load_id_col` must be provided together.")

    if from_expr is None:
        from_expr = sge.Table(this=sge.to_identifier(table_name, quoted=quoted_identifiers))

    select_expr = sge.Select(
        expressions=[
            sge.Alias(
                this=sge.Literal.string(table_name),
                alias=sge.to_identifier("table_name"),
            ),
            sge.Alias(
                this=sge.Count(this=sge.Star()),
                alias=sge.to_identifier("row_count"),
            ),
        ]
    ).from_(from_expr)

    if load_id:
        where_condition = sge.EQ(
            this=sge.to_identifier(dlt_load_id_col, quoted=quoted_identifiers),
            expression=sge.Literal.string(load_id),
        )
        select_expr = select_expr.where(where_condition)

    return select_expr


def build_empty_row_counts_expr() -> sge.Select:
    """Builds a SQL expression with the columns of `build_row_counts_expr` and no rows."""
    row = sge.Select(
        expressions=[
            sge.Alias(this=sge.Literal.string(""), alias=sge.to_identifier("table_name")),
            sge.Alias(
                this=sge.Cast(this=sge.Literal.number(0), to=sge.DataType.build("bigint")),
                alias=sge.to_identifier("row_count"),
            ),
        ]
    )
    # bigquery and dremio refuse WHERE without FROM. a false condition, unlike LIMIT 0, survives
    # a limit added to the relation later
    return wrap_as_derived_table(row, "_dlt_empty").where(
        sge.EQ(this=sge.Literal.number(1), expression=sge.Literal.number(0))
    )


def build_select_expr(
    table_name: str,
    selected_columns: List[str] = None,
    quoted_identifiers: bool = True,
) -> sge.Select:
    """Builds a SQL expression to select all or selected rows from a table."""

    if selected_columns is None:
        selected_columns = ["*"]

    table_expr = sge.Table(this=sge.to_identifier(table_name, quoted=quoted_identifiers))

    columns_expr = [
        (
            sge.Star()
            if col == "*"
            else sge.Column(this=sge.to_identifier(col, quoted=quoted_identifiers))
        )
        for col in selected_columns
    ]

    select_expr = sge.Select(expressions=columns_expr).from_(table_expr)

    return select_expr
