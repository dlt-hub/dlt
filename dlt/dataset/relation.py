from __future__ import annotations
from collections.abc import Collection, Sequence
from typing import (
    overload,
    Union,
    Any,
    Dict,
    FrozenSet,
    Generator,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    Type,
    TYPE_CHECKING,
    Literal,
    cast,
    get_args,
)
from textwrap import indent
from contextlib import closing, contextmanager, suppress
from dlt.common.utils import simple_repr, without_none

from sqlglot import maybe_parse
from sqlglot.optimizer.merge_subqueries import merge_subqueries
from sqlglot.expressions import ExpOrStr as SqlglotExprOrStr
from sqlglot.schema import Schema as SQLGlotSchema

import sqlglot.expressions as sge

import dlt
from dlt.common.destination.client import (
    DestinationClientConfiguration,
    SqlModel,
    WithAttachableEngine,
)
from dlt.common.destination.dataset import TFilterOperation
from dlt.common.libs.sqlglot import (
    build_column_literal,
    build_literal_sqlglot_type,
    migrate_order_and_limit,
    bind_query,
    IdentifiersBinding,
    TPhysicalDatasetRef,
    DLT_SUBQUERY_NAME,
    TSqlGlotDialect,
    TSqlGlotExpr,
    get_left_source_qualifier,
    has_pure_column_projection,
    where_on_output,
)
from dlt.common.libs import is_instance_lib
from dlt.common.schema.typing import (
    TTableSchema,
    TTableSchemaColumns,
    C_DLT_LOAD_ID,
)
from dlt.common.schema import utils as schema_utils
from dlt.common.typing import Self, TSortOrder, TypedDict
from dlt.common.exceptions import ValueErrorWithKnownValues
from dlt.dataset import lineage
from dlt.dataset.exceptions import LineageFailedException
from dlt.dataset.utils import find_table_schema
from dlt.destinations.sql_client import (
    SqlClientBase,
    TAttachInfo,
    TAttachType,
    WithAttach,
    WithSqlClient,
    merge_attach,
)
from dlt.destinations.queries import build_select_expr
from dlt.common.destination.dataset import SupportsDataAccess
from dlt.dataset._incremental import (
    apply_incremental,
    _build_incremental_aggregate,
    parse_incremental_cursor_path,
    raise_incomplete_cursor_column,
    _RelationIncrementalContext,
)
from dlt.dataset._join import (
    _apply_join,
    _apply_explicit_join,
    _extract_joined_table_aliases,
    _JoinTarget,
    _qualify_unscoped_tables_with_dataset,
)


if TYPE_CHECKING:
    from dlt.common.libs.ibis import ir
    from dlt.common.libs.pandas import pandas as pd
    from dlt.extract.incremental import Incremental
    from dlt.common.libs.pyarrow import pyarrow as pa
    from dlt.helpers.ibis import Expr as IbisExpr


_FILTER_OP_MAP = {
    "eq": sge.EQ,
    "ne": sge.NEQ,
    "gt": sge.GT,
    "lt": sge.LT,
    "gte": sge.GTE,
    "lte": sge.LTE,
    "in": sge.In,
    "not_in": sge.Not,
}


TJoinType = Literal["left", "right", "inner", "full"]

UNNAMED_DATASET = "_dlt_unnamed_dataset"
"""Stands for a dataset without a name from lineage to `bind_query`, never visible to the user"""

RAW_QUERY_COLUMNS_MESSAGE = (
    "A raw query runs as written, so dlt does not know its columns. Create the relation without"
    " `_execute_raw_query=True`."
)


def _location_display(config: DestinationClientConfiguration) -> str:
    """Identifies the data location of `config`. Uses the display text of `config` instead, when
    the location is empty or cannot be computed."""
    try:
        return config.data_location() or str(config)
    except ValueError:
        return str(config)


class _ForeignDataset(NamedTuple):
    """A dataset outside the dataset of a relation. This tuple also tells how the relation
    accesses the data of that dataset."""

    dataset: "dlt.Dataset"
    alias: Optional[str]
    """`ATTACH` catalog alias. It is `None` when the query engine accesses the data with no
    `ATTACH` statement."""
    attach_type: Optional[TAttachType] = None
    """Engine type that can run the attach info later. It is `None` when `alias` is `None`."""
    attach_tables: Optional[FrozenSet[str]] = None
    """The tables that `attach_info` covers."""
    attach_info: Optional[TAttachInfo] = None
    """The attach info, which this relation builds on first use. It is always `None` when
    `alias` is `None`."""


class _RelationLineage(NamedTuple):
    """Lineage of a relation, computed against one version of the schemas of its datasets."""

    sqlglot_schema: SQLGlotSchema
    """The schema that the lineage was computed against. The dataset replaces it when a schema
    changes."""
    columns: TTableSchemaColumns
    qualified_query: sge.Query


class Relation(WithSqlClient):
    @overload
    def __init__(
        self,
        *,
        dataset: dlt.Dataset,
        query: Union[str, sge.Query],
        query_dialect: Optional[str] = None,
        _execute_raw_query: bool = False,
        _allow_partial_lineage: bool = False,
        _foreign_datasets: Optional[Dict[str, _ForeignDataset]] = None,
    ) -> None: ...

    @overload
    def __init__(
        self,
        *,
        dataset: dlt.Dataset,
        table_name: str,
    ) -> None: ...

    def __init__(
        self,
        *,
        dataset: dlt.Dataset,
        query: Optional[Union[str, sge.Query, IbisExpr]] = None,
        query_dialect: Optional[str] = None,
        table_name: Optional[str] = None,
        _execute_raw_query: bool = False,
        _allow_partial_lineage: bool = False,
        _foreign_datasets: Optional[Dict[str, _ForeignDataset]] = None,
    ) -> None:
        """Create a lazy evaluated relation for the dataset of a destination"""
        if table_name is None and query is None:
            raise ValueError(
                "`dlt.Relation` needs to receive minimally `table_name` or `query` at"
                " initialization."
            )

        self._dataset = dataset
        self._query = query
        self._query_dialect = query_dialect
        self._table_name = table_name
        self._execute_raw_query: bool = _execute_raw_query
        self._allow_partial_lineage: bool = _allow_partial_lineage

        self._opened_sql_client: SqlClientBase[Any] = None
        self._sqlglot_expression: sge.Query = None
        self._lineage_cache: Optional[_RelationLineage] = None
        self._incremental_ctx: Optional[_RelationIncrementalContext] = None
        self._foreign_datasets: Dict[str, _ForeignDataset] = {}
        """Datasets outside the dataset of this relation, keyed by the logical dataset name."""
        if _foreign_datasets is not None:
            # a derived relation keeps the foreign datasets of the relation that it derives from
            self._foreign_datasets = dict(_foreign_datasets)
        else:
            dataset._resolve_pending_foreign_datasets()
            for foreign_dataset in dataset._foreign_datasets:
                self._register_foreign_dataset(self._foreign_datasets, foreign_dataset)

    def df(self, *args: Any, **kwargs: Any) -> pd.DataFrame | None:
        with self._cursor() as cursor:
            return cursor.df(*args, **kwargs)

    def arrow(self, chunk_size: Optional[int] = None, **kwargs: Any) -> pa.Table | None:
        with closing(self.iter_arrow(chunk_size)) as tables:
            return next(tables, None)

    def fetchall(self, *args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
        with self._cursor() as cursor:
            return cursor.fetchall(*args, **kwargs)

    def fetchmany(self, *args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
        with self._cursor() as cursor:
            return cursor.fetchmany(*args, **kwargs)

    def fetchone(self, *args: Any, **kwargs: Any) -> tuple[Any, ...] | None:
        with self._cursor() as cursor:
            return cursor.fetchone(*args, **kwargs)

    def iter_df(self, *args: Any, **kwargs: Any) -> Generator[pd.DataFrame, None, None]:
        with self._cursor() as cursor:
            yield from cursor.iter_df(*args, **kwargs)

    # TODO maybe it should return record batches
    def iter_arrow(self, chunk_size: Optional[int] = None) -> Generator[pa.Table, None, None]:
        with self._query_client() as (client, query, columns_schema):
            yield from client.iter_arrow_query(query, chunk_size, columns_schema)

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        """Export relation results via the Arrow PyCapsule stream interface."""
        import itertools
        from dlt.common.libs.pyarrow import pyarrow as pa

        tables = self.iter_arrow()
        first = next(tables, None)
        if first is not None:
            schema = first.schema
            batches = itertools.chain(
                first.to_batches(),
                (batch for table in tables for batch in table.to_batches()),
            )
        else:
            schema = self.arrow().schema
            batches = iter(())
        reader = pa.RecordBatchReader.from_batches(schema, batches)
        return reader.__arrow_c_stream__(requested_schema)

    def iter_fetch(self, *args: Any, **kwargs: Any) -> Generator[list[tuple[Any, ...]], None, None]:
        with self._cursor() as cursor:
            yield from cursor.iter_fetch(*args, **kwargs)

    @property
    def dataset(self) -> dlt.Dataset:
        """Dataset of this relation"""
        return self._dataset

    @property
    def columns_schema(self) -> TTableSchemaColumns:
        """dlt columns schema. Convenience method for `dlt.schema["columns"]`"""
        return self.schema.get("columns", {})

    @property
    def schema(self) -> TTableSchema:
        """dlt table schema associated with the relation.

        This infers the schema from the relation's content. It's likely to include less
        information than retrieving the schema from the pipeline or the dataset if the table
        already exists.

        Raises:
            LineageFailedException: If the relation is not a SELECT statement or, unless lineage
                may be partial, a column cannot be resolved against the schemas of its datasets.
        """
        # TODO use lineage features to propagate table-level dlt annotations
        # BREAKING: a raw query runs as written, without lineage, so its columns are not known
        return {"columns": {} if self._execute_raw_query else self._lineage().columns}

    @schema.setter
    def schema(self, new_value: Any) -> None:
        """Disable schema setter."""
        raise NotImplementedError("Schema may not be set")

    @property
    def columns(self) -> list[str]:
        """List of column names found on the table."""
        return list(self.columns_schema.keys())

    def _ipython_key_completions_(self) -> list[str]:
        """Provide column names as completion suggestion in interactive environments."""
        return self.columns

    # TODO can we narrow type from `sge.Query` to `sge.Select`?
    @property
    def sqlglot_expression(self) -> sge.Query:
        """SQLGlot expression"""
        if isinstance(self._sqlglot_expression, sge.Query):
            return self._sqlglot_expression

        if isinstance(self._query, (str, sge.Query)):
            expression = maybe_parse(
                self._query, dialect=self._query_dialect or self.destination_dialect
            )
        elif isinstance(self._table_name, str):
            expression = build_select_expr(table_name=self._table_name)
        elif is_instance_lib(self._query, class_ref="ibis.Expr"):
            from dlt.helpers.ibis import ibis

            assert isinstance(self._query, ibis.Expr)

            from dlt.helpers.ibis import compile_ibis_to_sqlglot

            expression = compile_ibis_to_sqlglot(self._query, self.destination_dialect)
        else:
            raise RuntimeError(
                "`dlt.Relation` is missing `table_name` and `query` to resolve the SQLGlot"
                " expression. This is an unexpected error."
            )

        self._sqlglot_expression = expression
        return self._sqlglot_expression

    @property
    def sql_client(self) -> SqlClientBase[Any]:
        return self._dataset.sql_client

    @property
    def sql_client_class(self) -> Type[SqlClientBase[Any]]:
        return self._dataset.sql_client_class

    @contextmanager
    def _query_client(
        self,
    ) -> Generator[Tuple[SqlClientBase[Any], str, TTableSchemaColumns], Any, Any]:
        """Opens the sql client with foreign datasets attached, with the query and its columns"""
        try:
            client = self._opened_sql_client = self.sql_client
            columns_schema = self.columns_schema
            # the columns schema and the SQL need no open connection, so both run before this
            # relation borrows a connection
            query = self.to_sql()

            # case 1: client is already opened and managed from outside
            if client.native_connection:
                self._attach_foreign_datasets(client)
                yield client, query, columns_schema
            # case 2: client is not opened, we need to manage it
            else:
                with client:
                    # this relation attaches on the open connection, so the statements run here
                    # and any error appears here
                    self._attach_foreign_datasets(client)
                    yield client, query, columns_schema
        finally:
            self._opened_sql_client = None

    @contextmanager
    def _cursor(self) -> Generator[SupportsDataAccess, Any, Any]:
        """Gets a DBApiCursor for the current relation"""
        with self._query_client() as (client, query, columns_schema):
            with client.execute_query(query) as cursor:
                if columns_schema:
                    cursor.columns_schema = columns_schema
                yield cursor

    def to_sql(self, pretty: bool = False, *, _raw_query: bool = False) -> str:
        """Get the query string in the destination dialect. `pretty` flattens subqueries and formats the SQL."""

        if self._execute_raw_query or _raw_query:
            query = self.sqlglot_expression
        else:
            relation_lineage = self._lineage()
            _qualified_query = relation_lineage.qualified_query
            if pretty:
                # optimize only for readable output; executed SQL stays as constructed.
                # the optimizer works in place and the qualified query is cached
                _qualified_query = _optimize_query(_qualified_query.copy())
            bindings, default_binding = self._compute_identifier_bindings()
            query = bind_query(
                qualified_query=_qualified_query,
                sqlglot_schema=relation_lineage.sqlglot_schema,
                bindings=bindings,
                default_binding=default_binding,
            )

        if not isinstance(query, sge.Query):
            raise ValueError(
                f"Query `{query}` received for `{self.__class__.__name__}`. "
                "Must be an SQL SELECT statement."
            )

        return query.sql(dialect=self.destination_dialect, pretty=pretty)

    # TODO this method needs to have the same name as `dlt.extract.hints::SqlModel.query_dialect`;
    # the current implementation doesn't disambiguate "query dialect" and "destination dialect",
    # i.e., the input and output the SQL transpilation
    # These methods are called in `dlt.normalize.items_normalizers::ModelItemsNormalizer.__call__()`
    # and should be fixed; then remove this property
    @property
    def query_dialect(self) -> TSqlGlotDialect:
        return self.destination_dialect

    @property
    def destination_dialect(self) -> TSqlGlotDialect:
        """SQLGlot dialect used by the destination.

        This is the target dialect when transpiling SQL queries.
        """
        return self._dataset.destination_dialect

    def to_ibis(self) -> ir.Table:
        """Create an `ibis.Table` expression from the current relation.

        If the `dlt.Relation` was initialized with a `table_name`, it will return an
        `ibis.Table` directly. If the `dlt.Relation` was transformed via `.where()`, `.select()`,
        etc., it will apply the operations in a single step as an opaque SQLQuery Ibis operation.
        """
        from dlt.common.libs.ibis import _DltBackend

        backend = _DltBackend.from_dataset(self._dataset)

        if self._table_name and self._query is None:
            ibis_table = backend.table(self._table_name)
        else:
            # pass raw query before any identifiers are expanded, quoted or normalized
            ibis_table = backend.sql(self.sqlglot_expression.sql(dialect=self.destination_dialect))

        return ibis_table

    def limit(self, limit: int) -> Self:
        """Create a `Relation` using a `LIMIT` clause."""
        rel = self.__copy__()
        rel._sqlglot_expression = rel.sqlglot_expression.limit(limit)
        return rel

    def head(self, limit: int = 5) -> Self:
        """Create a `Relation` using a `LIMIT` clause. Defaults to `limit=5`

        This proxies `Relation.limit()`.
        """
        return self.limit(limit)

    def select(self, *columns: str) -> Self:
        """Create a `Relation` with the selected columns using a `SELECT` clause."""
        proj = [sge.Column(this=sge.to_identifier(col, quoted=True)) for col in columns]
        rel = self.__copy__()
        if has_pure_column_projection(self.sqlglot_expression):
            expr = self.sqlglot_expression.copy()
            expr.set("expressions", proj)
            rel._sqlglot_expression = expr
            return rel
        # a defining projection (aliases, expressions, distinct, group) must become a derived table
        qualifier = get_left_source_qualifier(self.sqlglot_expression) or DLT_SUBQUERY_NAME
        subquery = self.sqlglot_expression.subquery(qualifier)
        new_expr = sge.select(*proj).from_(subquery)
        migrate_order_and_limit(subquery.this, new_expr, qualifier)
        rel._sqlglot_expression = new_expr
        return rel

    def order_by(self, column_name: str, direction: TSortOrder = "asc") -> Self:
        """Create a `Relation` ordering results using a `ORDER BY` clause.

        Args:
            column_name (str): The column to order by.
            direction (TSortOrder, optional): The direction to order by: "asc"/"desc". Defaults to "asc".

        Returns:
            Self: A new Relation with the `ORDER BY` clause applied.
        """
        if direction not in ["asc", "desc"]:
            raise ValueError(
                f"`{direction}` is an invalid sort order, allowed values are: `asc` and `desc`"
            )
        order_expr = sge.Ordered(
            this=sge.Column(this=sge.to_identifier(column_name, quoted=True)),
            desc=(direction == "desc"),
        )
        rel = self.__copy__()
        rel._sqlglot_expression = rel.sqlglot_expression.order_by(order_expr)
        return rel

    @overload
    def join(
        self,
        other: str | Self,
        *,
        kind: TJoinType = "inner",
        alias: Optional[str] = None,
    ) -> Self: ...

    @overload
    def join(
        self,
        other: str | Self,
        on: str | TSqlGlotExpr,
        *,
        kind: TJoinType = "inner",
        alias: Optional[str] = None,
    ) -> Self: ...

    def join(
        self,
        other: str | Self,
        on: str | TSqlGlotExpr | None = None,
        *,
        kind: TJoinType = "inner",
        alias: Optional[str] = None,
    ) -> Self:
        """Join this relation to another table.

        Without `on`, join conditions are discovered automatically from the
        schema's reference chain (parent/child/root relationships created by
        dlt during loading). With `on`, an explicit join predicate is used
        instead — this also enables cross-dataset joins.

        Args:
            other: Table name or Relation to join. For cross-dataset joins,
                pass a Relation from a different `dlt.Dataset`.
            on: Explicit join condition as an SQL string or sqlglot expression.
                Required for cross-dataset joins and joins between tables
                without dlt schema references. Column and table names in the
                predicate must use their dlt schema (normalized) names.
            kind: Type of SQL join: ``"inner"``, ``"left"``, ``"right"``,
                or ``"full"``.
            alias: Projection prefix for the joined table's columns. Columns
                from ``other`` appear as ``{alias}__{column}``. Defaults to
                the target table name.

        Returns:
            A new relation with the join applied and the target table's
            columns appended to the projection.

        Raises:
            ValueError: If the join cannot be resolved.

        Example:
            >>> # auto join (schema references)
            >>> dataset["orders"].join("users")

            >>> # explicit ON
            >>> dataset["orders"].join("users", on="orders._dlt_parent_id = users._dlt_id")

            >>> # cross-dataset join
            >>> local["orders"].join(
            ...     foreign["products"],
            ...     on="orders.product_id = products.id",
            ... )
        """
        if alias == "":
            raise ValueError("`alias` must be a non-empty string when provided.")

        if kind not in get_args(TJoinType):
            raise ValueErrorWithKnownValues(
                key="kind", value_received=kind, valid_values=list(get_args(TJoinType))
            )

        if isinstance(on, str) and not on.strip():
            raise ValueError("`on` must be a non-empty SQL expression.")

        target = self._resolve_join_target(other, on=on)
        target_is_foreign = target.dataset_name != self._dataset.dataset_name

        projection_prefix = alias or target.table_name

        if on is None:
            if not self._table_name:
                raise ValueError("This relation has no base table to resolve references.")
            if target_is_foreign:
                raise ValueError("`on` is required when joining relations from different datasets.")
            # references are resolved in the schema of the base table
            schema = self._dataset.find_table_schema(self._table_name)
            if target.table_name not in schema.tables:
                raise ValueError(f"Table `{target.table_name}` not found in dataset schema")
            query = _apply_join(
                self.sqlglot_expression,
                schema=schema,
                left_table=self._table_name,
                right_table=target.table_name,
                projection_prefix=projection_prefix,
                kind=kind,
                dataset_name=self._dataset.dataset_name,
            )
        else:
            query = _apply_explicit_join(
                self.sqlglot_expression,
                target,
                on=on,
                projection_prefix=projection_prefix,
                kind=kind,
                left_dataset=self._dataset,
            )

        _qualify_unscoped_tables_with_dataset(query, self._dataset)

        # this join resolves each foreign dataset against this primary, so it never reuses a
        # carried foreign dataset without change. it resolves before the copy, so a rejected
        # join leaves no half-built relation
        foreign_datasets = dict(self._foreign_datasets)
        if isinstance(other, dlt.Relation):
            for ds_name, fds in other._foreign_datasets.items():
                if ds_name != self._dataset.dataset_name:
                    foreign_datasets = self._register_foreign_dataset(foreign_datasets, fds.dataset)
            if target_is_foreign:
                foreign_datasets = self._register_foreign_dataset(foreign_datasets, other._dataset)

        rel = self.__copy__()
        rel._sqlglot_expression = query
        rel._foreign_datasets = foreign_datasets

        return rel

    def _register_foreign_dataset(
        self, foreign_datasets: Dict[str, _ForeignDataset], foreign_dataset: "dlt.Dataset"
    ) -> Dict[str, _ForeignDataset]:
        """Resolves `foreign_dataset` into `foreign_datasets`, under the key of its dataset name.

        Raises:
            ValueError: When another dataset with different data already holds the name or the
                attach alias.
        """
        self._dataset._check_foreign_dataset(foreign_dataset)
        ds_name = foreign_dataset.dataset_name
        registered = foreign_datasets.get(ds_name)
        if registered is not None and not registered.dataset.is_same_dataset(foreign_dataset):
            raise ValueError(
                f"dlt cannot join dataset '{ds_name}' at data location"
                f" '{_location_display(foreign_dataset.destination_client.config)}'."
                f" This relation already contains a different dataset '{ds_name}' at data"
                f" location '{_location_display(registered.dataset.destination_client.config)}'."
                " dlt qualifies tables by dataset name, so dlt cannot separate the two datasets."
                " Materialize one of the datasets into a dataset with another name. As an"
                " alternative, join the two datasets in separate relations."
            )
        resolved = self._resolve_foreign_dataset(foreign_dataset)
        foreign_config = foreign_dataset.destination_client.config
        for other_name, other in foreign_datasets.items():
            # names that differ only by normalization share the attach alias of their physical name
            if (
                resolved.alias
                and other_name != ds_name
                and other.alias == resolved.alias
                and not other.dataset.destination_client.config.is_same_location(foreign_config)
            ):
                raise ValueError(
                    f"dlt cannot attach dataset '{ds_name}' at data location"
                    f" '{_location_display(foreign_config)}' as `{resolved.alias}`. This relation"
                    f" already attaches dataset '{other_name}' at data location"
                    f" '{_location_display(other.dataset.destination_client.config)}' under that"
                    " name, because both dataset names normalize to the same name. Rename one of"
                    " the datasets. As an alternative, join the two datasets in separate"
                    " relations."
                )
        foreign_datasets[ds_name] = resolved
        return foreign_datasets

    def _resolve_foreign_dataset(self, foreign_dataset: "dlt.Dataset") -> _ForeignDataset:
        """Tells how this relation accesses the data of `foreign_dataset`. It attaches that
        dataset when the query engine cannot access the data directly.

        Raises:
            ValueError: When the query engine cannot access the data and cannot attach it.
        """
        primary_config = self._dataset.destination_client.config
        foreign_config = foreign_dataset.destination_client.config
        if not primary_config.can_read_from(foreign_config):
            primary_name = self._dataset._destination.destination_name
            foreign_name = foreign_dataset._destination.destination_name
            if foreign_config.can_read_from(primary_config):
                # the other engine accesses this one, so the same two datasets join when the
                # query runs there. this is the only remedy other than to materialize the data
                remedy = (
                    f" Destination `{foreign_name}` can join `{primary_name}`. Run the query on"
                    f" dataset '{foreign_dataset.dataset_name}'. Then join this dataset into that"
                    " query."
                )
            else:
                remedy = (
                    " Materialize the dataset eagerly that you want to join into an accessible data"
                    " location."
                )
            raise ValueError(
                f"dlt cannot join dataset '{self._dataset.dataset_name}' with dataset"
                f" '{foreign_dataset.dataset_name}'. The query engine of destination"
                f" `{primary_name}` accesses data location"
                f" '{_location_display(primary_config)}'. This engine cannot access the data of"
                f" destination `{foreign_name}` at data location"
                f" '{_location_display(foreign_config)}'.{remedy}"
            )

        # data that the query engine already accesses needs no statements. dlt attaches a
        # configuration that gives no answer, because that always works. a destination that
        # predates the mixin therefore stays attached, and no query runs through a catalog
        # that nobody attached
        needs_attach = (
            primary_config.needs_attach(foreign_config)
            if isinstance(primary_config, WithAttachableEngine)
            else True
        )
        # both sides must support attach statements. `can_read_from` already tested this support
        primary = self.sql_client
        foreign = foreign_dataset.sql_client
        if needs_attach and isinstance(primary, WithAttach) and isinstance(foreign, WithAttach):
            return _ForeignDataset(
                foreign_dataset, self._attach_alias(foreign.dataset_name), foreign.attach_type
            )
        return _ForeignDataset(foreign_dataset, None)

    def _resolve_join_target(
        self,
        other: Union[str, Self],
        *,
        on: Union[str, TSqlGlotExpr, None] = None,
    ) -> _JoinTarget:
        """Resolve the right-hand side of a join into a `_JoinTarget`."""
        if isinstance(other, dlt.Relation):
            if other._execute_raw_query:
                raise ValueError(
                    "Cannot join a relation created with `_execute_raw_query=True`. dlt runs its"
                    " query as written and does not know its columns."
                )
            primary_dataset = self._dataset
            foreign_dataset = other._dataset
            this_config = primary_dataset.destination_client.config
            target_config = foreign_dataset.destination_client.config

            # `_resolve_foreign_dataset` decides how this relation accesses the data, and this
            # guard runs before it. that method keys a foreign dataset on the dataset name, so
            # two datasets with the same name never reach it
            if primary_dataset.dataset_name == foreign_dataset.dataset_name and not (
                this_config.is_same_location(target_config)
            ):
                raise ValueError(
                    "Cannot join datasets with the same name located on two different destinations"
                )

            target_table = other._table_name
            is_transformed = other._query is not None
            if target_table and not is_transformed:
                # pristine base-table Relation: look up columns from schema
                target_columns = find_table_schema(
                    foreign_dataset.schemas, target_table
                ).get_table_columns(target_table)
            elif target_table and is_transformed:
                # transformed Relation that still tracks its origin table
                # (e.g., .where(), .select()); use its actual output columns
                target_columns = other.columns_schema
            else:
                # no base table at all (e.g., from .query())
                if on is None:
                    raise ValueError(f"Relation `{other}` has no base table to resolve references.")
                target_table = get_left_source_qualifier(other.sqlglot_expression) or "subquery"
                target_columns = other.columns_schema
            subquery: Optional[sge.Query] = None
            if is_transformed:
                subquery = other.sqlglot_expression.copy()
                _qualify_unscoped_tables_with_dataset(subquery, foreign_dataset)
            return _JoinTarget(
                dataset_name=foreign_dataset.dataset_name,
                table_name=target_table,
                columns=target_columns,
                subquery=subquery,
            )

        if isinstance(other, str):
            if "." in other:
                ds_name, tbl_name = other.split(".", 1)
            else:
                ds_name, tbl_name = self._dataset.dataset_name, other

            if ds_name == self._dataset.dataset_name:
                return _JoinTarget(
                    dataset_name=ds_name,
                    table_name=tbl_name,
                    columns=find_table_schema(self._dataset.schemas, tbl_name).get_table_columns(
                        tbl_name
                    ),
                )
            if ds_name in self._foreign_datasets:
                return _JoinTarget(
                    dataset_name=ds_name,
                    table_name=tbl_name,
                    columns=find_table_schema(
                        self._foreign_datasets[ds_name].dataset.schemas, tbl_name
                    ).get_table_columns(tbl_name),
                )
            raise ValueError(
                f"Dataset `{ds_name}` is not registered. Pass a Relation from the "
                "foreign dataset to automatically register its schema, or pass the foreign "
                "dataset in `foreign_datasets` of `dlt.dataset`."
            )

        raise ValueError(
            f"`other` must be a table name or a `dlt.Relation`, got `{type(other).__name__}`."
        )

    def incremental(self, incremental: Incremental[Any], *, advance: bool = True) -> Self:
        """Filter this relation to a cursor range using an Incremental.

        Translates the `Incremental` range (`initial_value`/`end_value`, `range_start`/
        `range_end`, `last_value_func`) into a SQL `WHERE` clause. When the cursor
        path is `table.column`, joins the referenced table via the dataset schema
        without adding its columns to the projection, then filters on the joined
        column. If the target is already joined, the existing JOIN is reused.

        Args:
            incremental (Incremental[Any]): The incremental whose cursor path and
                range define the filter. `last_value_func` must be `min` or `max`.
            advance (bool): Advance the cursor state of a bound `incremental` and pin the
                range end to `end_value`, or to `MAX`/`MIN(cursor)` when it is unset.
                No effect on an unbound `incremental`.

        Returns:
            Self: A new relation with the incremental filter applied.
        """
        table_name, column_name = parse_incremental_cursor_path(incremental.cursor_path)
        naming = self._dataset.schema.naming
        column_name = naming.normalize_identifier(column_name)

        if table_name is None:
            # only the cursor matters here, strict lineage runs when the query is read or loaded
            relation_columns = self.with_partial_lineage().columns_schema
            if column_name not in relation_columns:
                if self._execute_raw_query:
                    raise ValueError(
                        f"Cannot use incremental cursor `{incremental.cursor_path}`."
                        f" {RAW_QUERY_COLUMNS_MESSAGE}"
                    )
                raise_incomplete_cursor_column(incremental.cursor_path, "this relation")
            return self._apply_incremental(
                incremental=incremental,
                target_query=self.sqlglot_expression,
                column_ref=sge.Column(this=sge.to_identifier(column_name, quoted=True)),
                column_lookup_columns=relation_columns,
                advance=advance,
            )

        if not self._table_name:
            raise ValueError(
                f"Incremental cursor `{incremental.cursor_path}` references table "
                f"`{table_name}` but the relation has no base table to resolve joins. "
                "Call `.incremental()` on `dataset.table(...)`, not on a `.query(...)`."
            )
        table_name = naming.normalize_table_identifier(table_name)
        if table_name not in self._dataset.schema.tables:
            raise ValueError(
                f"Incremental cursor target table `{table_name}` not found in dataset schema."
            )
        target_columns = self._dataset.schema.get_table_columns(table_name)
        if column_name not in target_columns:
            raise_incomplete_cursor_column(incremental.cursor_path, f"table `{table_name}`")
        if self._table_name not in _extract_joined_table_aliases(
            self.sqlglot_expression, self._dataset.dataset_name
        ):
            raise ValueError(
                f"Incremental cursor `{incremental.cursor_path}` requires base table "
                f"`{self._table_name}` to stay directly in the FROM clause to resolve the join "
                f"to `{table_name}`, but this relation embeds it in a subquery (e.g. a projection "
                "with aliases or aggregates, or a raw `dataset(query)` relation). Use a cursor on "
                f"a column of `{self._table_name}` instead, or apply `.incremental()` before the "
                "step that wrapped the base table."
            )

        query = _apply_join(
            self.sqlglot_expression,
            schema=self._dataset.schema,
            left_table=self._table_name,
            right_table=table_name,
            projection_prefix=table_name,
            kind="inner",
            project=False,
            dataset_name=self._dataset.dataset_name,
        )
        target_qualifier = _extract_joined_table_aliases(query, self._dataset.dataset_name)[
            table_name
        ]
        return self._apply_incremental(
            incremental=incremental,
            target_query=query,
            column_ref=sge.Column(
                this=sge.to_identifier(column_name, quoted=True),
                table=sge.to_identifier(target_qualifier, quoted=False),
            ),
            column_lookup_columns=target_columns,
            advance=advance,
        )

    def _apply_incremental(
        self,
        *,
        incremental: Incremental[Any],
        target_query: sge.Query,
        column_ref: sge.Column,
        column_lookup_columns: TTableSchemaColumns,
        advance: bool = False,
    ) -> Self:
        def _fetch_agg(agg_query: sge.Query) -> Any:
            agg_rel = self.with_partial_lineage()
            agg_rel._sqlglot_expression = agg_query
            agg_rel._incremental_ctx = None
            return agg_rel.fetchscalar()

        final_query, ctx = apply_incremental(
            incremental=incremental,
            target_query=target_query,
            column_ref=column_ref,
            column_lookup_columns=column_lookup_columns,
            destination_capabilities=self.sql_client.capabilities,
            advance=advance,
            fetch_aggregate_scalar=_fetch_agg,
        )
        rel = self.__copy__()
        rel._sqlglot_expression = final_query
        rel._incremental_ctx = ctx
        return rel

    @property
    def is_incremental(self) -> bool:
        """True if any clause on this relation was produced by `.incremental()`."""
        return self._incremental_ctx is not None

    def _incremental_aggregate_relation(
        self, incremental: Optional[Incremental[Any]] = None
    ) -> Optional[Self]:
        """Return a relation computing `<last_value_func>(cursor)` for `incremental`
        or this relation's incremental ctx. When `incremental` is given, the cursor
        is applied first (adding the join + filter) so the aggregate runs over the
        filtered relation."""
        if incremental is not None:
            # apply the incremental — adds join for qualified cursors, WHERE for the range.
            # existing joins/ctx are reused via _extract_joined_table_aliases.
            return self.incremental(incremental, advance=False)._incremental_aggregate_relation()
        if self._incremental_ctx is None:
            return None
        agg_query = _build_incremental_aggregate(
            self.sqlglot_expression,
            self._incremental_ctx.incremental,
            self._incremental_ctx.cursor_column,
            destination_capabilities=self.sql_client.capabilities,
        )
        rel = self.__copy__()
        rel._sqlglot_expression = agg_query
        # derived relation — do not re-advance state from the aggregate itself.
        rel._incremental_ctx = None
        return rel

    # NOTE we currently force to have one column selected; we could be more flexible
    # and rewrite the query to compute the AGG of all selected columns
    # `SELECT AGG(col1), AGG(col2), ... FROM table``
    def _apply_agg(self, agg_cls: type[sge.AggFunc]) -> Self:
        """Create a `Relation` with the aggregate function applied.

        Exactly one column must be selected.
        """
        if len(self.sqlglot_expression.selects) != 1:
            raise ValueError(
                f"{agg_cls.__name__.lower()}() requires a query with exactly one select expression."
                " Consider selecting the column you want to aggregate."
            )
        # `__copy__` shares the expression, aggregate a copy to leave this relation intact
        query = self.sqlglot_expression.copy()
        selected_col = query.selects[0]
        expr = agg_cls(this=selected_col.this if hasattr(selected_col, "this") else selected_col)
        query.set("expressions", [expr])
        rel = self.__copy__()
        rel._sqlglot_expression = query
        return rel

    def max(self) -> Self:  # noqa: A003
        """Create a `Relation` with the `MAX` aggregate applied.

        Exactly one column must be selected.
        """
        return self._apply_agg(sge.Max)

    def min(self) -> Self:  # noqa: A003
        """Create a `Relation` with the `MIN` aggregate applied.

        Exactly one column must be selected.
        """
        return self._apply_agg(sge.Min)

    @overload
    def where(self, column_or_expr: SqlglotExprOrStr) -> Self: ...

    @overload
    def where(
        self,
        column_or_expr: str,
        operator: TFilterOperation,
        value: Any,
    ) -> Self: ...

    def where(
        self,
        column_or_expr: SqlglotExprOrStr,
        operator: Optional[TFilterOperation] = None,
        value: Optional[Any] = None,
    ) -> Self:
        """Create a `Relation` filtering results using a `WHERE` clause.

        This is identical to `Relation.filter()`.

        Args:
            column_name (str): The column to filter on.
            operator (TFilterOperation): The operator to use. Available operations are: eq, ne, gt, lt, gte, lte, in, not_in
            value (Any): The value to filter on.

        Returns:
            Self: A new Relation with the WHERE clause applied.
        """
        rel = self.__copy__()

        if not isinstance(rel.sqlglot_expression, sge.Select):
            raise ValueError(
                f"Query `{rel.sqlglot_expression}` received for `{rel.__class__.__name__}`. "
                "Must be an SQL SELECT statement."
            )

        if not operator and not value:
            predicate = sge.condition(column_or_expr, dialect=self.destination_dialect)
            rel._sqlglot_expression = where_on_output(rel.sqlglot_expression, predicate)
            return rel

        assert isinstance(column_or_expr, str)
        column_name = column_or_expr

        if isinstance(operator, str):
            try:
                condition_cls = _FILTER_OP_MAP[operator]
            except KeyError:
                raise ValueErrorWithKnownValues(
                    key="operator",
                    value_received=operator,
                    valid_values=list(_FILTER_OP_MAP.keys()),
                )

        columns_schema = self.columns_schema
        if column_name not in columns_schema:
            if self._execute_raw_query:
                raise KeyError(
                    f"Cannot filter on column `{column_name}`. {RAW_QUERY_COLUMNS_MESSAGE}"
                    f' Or write the filter as SQL: `where("{column_name} = ...")`.'
                )
            raise KeyError(
                f"Column `{column_name}` not found on relation. Available columns:"
                f" {list(columns_schema)}"
            )
        # a column without data type (ie. unknown function result) compares to an uncast literal
        caps = self.sql_client.capabilities
        value_expr = build_column_literal(
            value, build_literal_sqlglot_type(columns_schema[column_name], caps), caps
        )

        column = sge.Column(this=sge.to_identifier(column_name, quoted=True))

        condition: TSqlGlotExpr = None
        if operator == "in":
            exprs = value_expr.expressions if isinstance(value_expr, sge.Tuple) else [value_expr]
            condition = sge.In(this=column, expressions=exprs)
        elif operator == "not_in":
            exprs = value_expr.expressions if isinstance(value_expr, sge.Tuple) else [value_expr]
            condition = sge.Not(this=sge.In(this=column, expressions=exprs))
        else:
            condition = condition_cls(this=column, expression=value_expr)

        rel._sqlglot_expression = where_on_output(rel.sqlglot_expression, condition)
        return rel

    @overload
    def filter(self, column_or_expr: SqlglotExprOrStr) -> Self: ...  # noqa: A003

    @overload
    def filter(  # noqa: A003
        self,
        column_or_expr: str,
        operator: TFilterOperation,
        value: Any,
    ) -> Self: ...

    def filter(  # noqa: A003
        self,
        column_or_expr: SqlglotExprOrStr,
        operator: Optional[TFilterOperation] = None,
        value: Optional[Any] = None,
    ) -> Self:
        """Create a `Relation` filtering results using a `WHERE` clause.

        This is identical to `Relation.where()`.

        Args:
            column_name (str): The column to filter on.
            operator (TFilterOperation): The operator to use. Available operations are: eq, ne, gt, lt, gte, lte, in, not_in
            value (Any): The value to filter on.

        Returns:
            Self: A new Relation with the WHERE clause applied.
        """
        if not operator and not value:
            return self.where(column_or_expr=column_or_expr)
        assert isinstance(column_or_expr, str)
        return self.where(column_or_expr=column_or_expr, operator=operator, value=value)

    # TODO could be refactored to join any column from `_dlt_loads` table
    def with_load_id_col(self) -> dlt.Relation:
        """Return the relation with the `_dlt_load_id` included.

        This only works on relations created via `.table()`.

        If the relation already includes `_dlt_load_id`, it is returned unchanged.
        Otherwise, the root table is joined to add the column to the current relation.

        Raises:
            ValueError: If called on a non-table relation, a root table without
                `_dlt_load_id`, or a relation whose root load ID column cannot be located.
        """
        if not self._table_name or self._query is not None:
            raise ValueError(
                "`with_load_id_col()` only works on relations created via .table()."
                " It can't be applied to arbitrary relation."
            )

        schema = self._dataset.find_table_schema(self._table_name)
        normalized_load_id = schema.naming.normalize_identifier(C_DLT_LOAD_ID)

        if normalized_load_id in self.columns:
            return self

        root_table_name = schema_utils.get_root_table(schema.tables, self._table_name)["name"]
        if root_table_name == self._table_name:
            raise ValueError(
                f"{root_table_name} is a root table, but load id column is not present."
            )

        join_alias = "_dlt_root"
        joined = self.join(root_table_name, alias=join_alias)
        joined_expression = joined.sqlglot_expression.copy()
        left_projection = joined_expression.selects[: len(self.sqlglot_expression.selects)]
        load_id_output_name = f"{join_alias}__{normalized_load_id}"
        load_id_expr = next(
            (expr for expr in joined_expression.selects if expr.output_name == load_id_output_name),
            None,
        )
        if load_id_expr is None:
            raise ValueError(f"Could not locate column {normalized_load_id}")

        joined_expression.set("expressions", [*left_projection, load_id_expr.this.copy()])

        rel = self.__copy__()
        rel._sqlglot_expression = joined_expression
        return rel

    def from_loads(
        self,
        load_ids: Collection[str],
        add_load_id_column: bool = False,
    ) -> dlt.Relation:
        """Filter the table to rows associated with `load_ids`.

        This resolves the `_dlt_load_id` column then filters rows of the
        current relation. `include_load_id` allows to keep the `_dlt_load_id` column
        or exclude it after filtering.
        """
        if not self._table_name or self._query is not None:
            raise ValueError(
                "`from_loads()` only works on relations created via .table()."
                " It can't be applied to arbitrary relation."
            )

        initial_columns = self.columns
        schema = self._dataset.find_table_schema(self._table_name)
        normalized_load_id = schema.naming.normalize_identifier(C_DLT_LOAD_ID)
        filtered_rel_with_load_id = self.with_load_id_col().where(
            normalized_load_id, "in", load_ids
        )
        return (
            filtered_rel_with_load_id
            if add_load_id_column
            else filtered_rel_with_load_id.select(*initial_columns)
        )

    # TODO move this to the WithSqlClient / data accessor mixin.
    def fetchscalar(self) -> Any:
        """Execute the relation and return the first value of first column as a Python primitive"""
        row = self.fetchmany(2)
        if not row:
            return None
        if len(row) != 1:
            raise ValueError(
                "Expected scalar result (single row, single column), got more than one row"
            )
        if len(row[0]) != 1:
            raise ValueError(
                "Expected scalar result (single row, single column), got 1 row with"
                f" {len(row[0])} columns"
            )
        return row[0][0]

    def __getitem__(self, columns: Sequence[str]) -> Self:
        """Create a new Relation with the specified columns selected.

        This proxies `Relation.select()`.
        """
        # NOTE remember that `issubclass(str, Sequence) is True`
        if isinstance(columns, str):
            columns = [columns]
        elif not isinstance(columns, Sequence):
            raise TypeError(
                f"Received value `{columns=:}` of type `{type(columns).__name__}`."
                " Valid types are: `[Sequence[str]]`"
            )

        unknown_columns = [col for col in columns if col not in self.columns]
        if unknown_columns:
            if self._execute_raw_query:
                raise KeyError(
                    f"Cannot look up columns `{unknown_columns}`. {RAW_QUERY_COLUMNS_MESSAGE}"
                    " Or use `select()`, which does not check the names."
                )
            raise KeyError(
                f"Columns `{unknown_columns}` not found on dataset. Available columns:"
                f" {self.columns}"
            )

        return self.select(*columns)

    def __str__(self) -> str:
        # TODO: merge detection of "simple" transformation that preserve table schema
        msg = f"Relation query:\n{indent(self.to_sql(pretty=True), prefix='  ')}\n"
        if self._execute_raw_query:
            return msg
        msg += "Columns:\n"
        for column in self.columns_schema.values():
            # TODO: show x-annotation hints
            data_type = column.get("data_type", "unknown")
            msg += f"{indent(column['name'], prefix='  ')} {data_type}\n"
        return msg

    def __repr__(self) -> str:
        # schema may not be set
        kwargs = {
            "dataset": repr(self._dataset),
            "query": self.to_sql(pretty=True),
        }
        return simple_repr("dlt.Relation", **without_none(kwargs))

    def __copy__(self) -> Self:
        rel = self.__class__(
            dataset=self._dataset,
            query=self.sqlglot_expression,
            _execute_raw_query=self._execute_raw_query,
            _allow_partial_lineage=self._allow_partial_lineage,
            _foreign_datasets=self._foreign_datasets,
        )
        rel._table_name = self._table_name
        rel._incremental_ctx = self._incremental_ctx
        return rel

    def with_partial_lineage(self) -> Self:
        """Returns a copy of the relation that can read columns that are not in the dlt schema.

        In `columns_schema` of the copy, such columns and expressions that read them have no
        `data_type`. The query must name these columns: `*` over an unknown table still raises.
        """
        rel = self.__copy__()
        rel._allow_partial_lineage = True
        return rel

    def _describe_unknown_tables(self) -> List[str]:
        """Explains why dlt does not know the columns of the tables in the query."""
        return lineage.describe_unknown_tables(
            self.sqlglot_expression, self._all_schemas(), self._dataset.dataset_name
        )

    def _all_schemas(self) -> dict[str, list[dlt.Schema]]:
        """Schemas the relation resolves against, keyed by dataset name.

        Relation primary dataset goes first, first schema is the default schema.
        """
        return {
            self._dataset.dataset_name: list(self._dataset.schemas),
            **{
                ds_name: list(fds.dataset.schemas)
                for ds_name, fds in self._foreign_datasets.items()
            },
        }

    def _lineage(self) -> _RelationLineage:
        """Returns the lineage of the relation against the current schemas of its datasets."""
        all_schemas = {name or UNNAMED_DATASET: s for name, s in self._all_schemas().items()}
        # the dataset schemas can evolve while the relation lives, the sqlglot schema is then new
        sqlglot_schema = self._dataset._get_sqlglot_schema(all_schemas)
        if self._lineage_cache is None or self._lineage_cache.sqlglot_schema is not sqlglot_schema:
            # a table without dataset name is a table of the primary dataset, also when dlt does not
            # know it: the load job runs in the output dataset and would look for it there
            expression = self.sqlglot_expression.copy()
            _qualify_unscoped_tables_with_dataset(expression, self._dataset, UNNAMED_DATASET)
            try:
                columns, qualified_query = lineage.compute_columns_schema(
                    # use dlt schema compliant query so lineage works on non case folded identifiers
                    expression,
                    sqlglot_schema,
                    dialect=self.destination_dialect,
                    allow_partial=self._allow_partial_lineage,
                )
            except LineageFailedException as ex:
                # `to_sql` and `__str__` compute lineage again, so the notes read the raw expression
                ex.dataset_name = self._dataset.dataset_name
                ex.query = expression.sql(dialect=self.destination_dialect)
                ex.dialect = self.destination_dialect
                if not self._dataset.dataset_name:
                    ex.query = ex.query.replace(f"{UNNAMED_DATASET}.", "")
                    ex.msg = ex.msg.replace(f"{UNNAMED_DATASET}.", "")
                # the notes must not hide the lineage error that they explain
                with suppress(Exception):
                    if ex.reason != "not_select":
                        ex.notes = self._describe_unknown_tables()
                raise
            self._lineage_cache = _RelationLineage(sqlglot_schema, columns, qualified_query)
        return self._lineage_cache

    def _compute_identifier_bindings(
        self,
    ) -> tuple[dict[str, IdentifiersBinding], IdentifiersBinding]:
        """Computes the identifier resolution rules of every dataset in the query.

        Returns:
            One binding for each logical dataset name, and the binding of the primary dataset.
            `bind_query` applies the primary binding to identifiers that no known dataset owns.
        """

        def _binding(
            client: SqlClientBase[Any], physical: TPhysicalDatasetRef
        ) -> IdentifiersBinding:
            return IdentifiersBinding(
                physical,
                client.make_qualified_table_name_path,
                client.capabilities.casefold_identifier,
            )

        default_binding = _binding(self.sql_client, (None, self.sql_client.dataset_name))
        bindings: Dict[str, IdentifiersBinding] = {
            self._dataset.dataset_name or UNNAMED_DATASET: default_binding
        }
        for ds_name, fds in self._foreign_datasets.items():
            # this binding uses the foreign client, so the paths and the casefolding match that
            # destination. the query engine accesses an attached dataset under its catalog
            # alias, not by schema alone
            client = fds.dataset.sql_client
            bindings[ds_name] = _binding(client, (fds.alias, client.dataset_name))
        return bindings, default_binding

    @staticmethod
    def _attach_alias(physical_dataset_name: str) -> str:
        return f"attach_{physical_dataset_name}"

    def _attach_foreign_datasets(self, client: SqlClientBase[Any]) -> None:
        """Attaches the foreign datasets of this relation into `client`."""
        if not self._foreign_datasets or not isinstance(client, WithAttach):
            return
        for info in self._attach_infos():
            client.attach(info["alias"], info["statements"])

    def _foreign_query_tables(self) -> Dict[str, FrozenSet[str]]:
        """The dlt table names that the query reads, keyed by the foreign dataset name."""

        tables: Dict[str, Set[str]] = {}
        # the query before the bind step gives the table names
        for table in self.sqlglot_expression.find_all(sge.Table):
            if table.db in self._foreign_datasets:
                tables.setdefault(table.db, set()).add(table.name)
        return {ds_name: frozenset(names) for ds_name, names in tables.items()}

    def _attach_infos(self) -> List[TAttachInfo]:
        """Attach info for every foreign dataset in the query that requires an `ATTACH`
        statement."""
        infos: List[TAttachInfo] = []
        query_tables = self._foreign_query_tables()
        for ds_name, fds in self._foreign_datasets.items():
            # a foreign dataset of the `dlt.Dataset` stays detached until a query reads it
            if not fds.alias or ds_name not in query_tables:
                continue
            needed = query_tables[ds_name]
            info, covered = fds.attach_info, fds.attach_tables
            if info is None or not needed <= covered:
                foreign = cast(WithAttach, fds.dataset.sql_client)
                # dlt must list the data location to describe a table. this method therefore asks
                # only for the missing tables, and keeps the attach info cumulative. a persisted
                # model has no prior state
                missing = needed if covered is None else needed - covered
                delta = TAttachInfo(
                    attach_type=fds.attach_type,
                    alias=fds.alias,
                    statements=foreign.attach_statements(alias=fds.alias, tables=missing),
                )
                info = delta if info is None else merge_attach(info, delta)
                covered = needed if covered is None else covered | needed
                self._foreign_datasets[ds_name] = fds._replace(
                    attach_tables=covered, attach_info=info
                )
            infos.append(info)
        return infos

    def to_model(self) -> SqlModel:
        """Serializes this relation to a `SqlModel`. The model holds the query and the context
        that the destination needs to run it

        Raises:
            ValueError: If the query is not a single `SELECT` statement, for example a `UNION`.
        """
        if not isinstance(self.sqlglot_expression, sge.Select):
            raise ValueError(
                f"Query `{self.to_sql(_raw_query=True)}` is not a single `SELECT` statement, so dlt"
                " cannot load it. Put it in a subquery: `SELECT * FROM (...) AS t`."
            )
        return SqlModel(self.to_sql(), self.query_dialect, self._attach_infos())


def _optimize_query(qualified_query: sge.Query) -> sge.Query:
    """Flatten a qualified query for readable SQL output."""
    return merge_subqueries(qualified_query)
