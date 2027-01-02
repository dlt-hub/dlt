from __future__ import annotations

import os
from contextlib import nullcontext
from types import TracebackType
from typing import (
    Any,
    Collection,
    ContextManager,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Type,
    Tuple,
    Union,
    TYPE_CHECKING,
    Literal,
    overload,
)

from sqlglot.schema import Schema as SQLGlotSchema
import sqlglot.expressions as sge

import dlt
from dlt.common.configuration import inject_section
from dlt.common.configuration.specs import ConfigSectionContext
from dlt.common.destination.exceptions import OpenTableClientNotAvailable
from dlt.common.libs.sqlglot import TSqlGlotDialect, aliased_subquery
from dlt.common.json import json
from dlt.common.versioned_state import decompress_state
from dlt.common.destination.reference import AnyDestination, TDestinationReferenceArg, Destination
from dlt.common.destination.client import JobClientBase, SupportsOpenTables, WithStateSync
from dlt.common.runtime.run_context import active
from dlt.common.schema import Schema
from dlt.common.schema.utils import get_root_table
from dlt.common.storages.configuration import WithLocalFiles
from dlt.common.typing import DictStrAny, Self
from dlt.common.schema.typing import (
    C_DLT_LOAD_ID,
    C_DLT_LOADS_TABLE_LOAD_ID,
    LOADS_TABLE_NAME,
)
from dlt.common.utils import extend_list_deduplicated, simple_repr, without_none
from dlt.common.exceptions import ValueErrorWithKnownValues
from dlt.destinations.sql_client import SqlClientBase, WithSqlClient, WithSchemas
from dlt.dataset import lineage
from dlt.dataset.utils import (
    TDatasetSchemaArg,
    find_table_schema,
    get_destination_clients,
    get_destination_for_schemas,
    get_schema_locations,
    get_schema_name,
    schema_arg_as_list,
)
from dlt.destinations.queries import build_empty_row_counts_expr, build_row_counts_expr
from dlt.common.destination.exceptions import (
    DestinationUndefinedEntity,
    SqlClientNotAvailable,
)

if TYPE_CHECKING:
    from dlt.common.libs.ibis import ir
    from dlt.common.libs.ibis import BaseBackend as IbisBackend
    from dlt.extract.incremental import Incremental


TEMP_SCHEMA_NAME = "temp"
"""Schema of a client that reads the dlt tables before the schemas of the dataset are known"""


class Dataset:
    """Access to dataframes and arrow tables in the destination dataset via dbapi"""

    def __init__(
        self,
        destination: TDestinationReferenceArg,
        dataset_name: str,
        schema: TDatasetSchemaArg = None,
        *,
        foreign_datasets: Optional[Sequence[dlt.Dataset]] = None,
        _pipeline_name: Optional[str] = None,
        _use_single_dataset: bool = True,
        _default_schema_name: Optional[str] = None,
        _schema_dataset_names: Optional[Dict[str, str]] = None,
    ) -> None:
        """Creates a dataset that reads `dataset_name` at `destination`.

        Args:
            destination (TDestinationReferenceArg): Destination that holds the dataset.
            dataset_name (str): Name of the dataset.
            schema (TDatasetSchemaArg): dlt schema or schemas of the dataset, or the names of
                schemas stored in the destination. If not set, the schemas are fetched from the
                destination.
            foreign_datasets (Optional[Sequence[dlt.Dataset]]): Other datasets that every
                relation of this dataset can read, see `add_foreign_dataset`.
        """
        self._destination_reference = destination
        self._destination: AnyDestination = Destination.from_reference(destination)
        self._bind_local_files()
        self._dataset_name = dataset_name
        self._schema_arg: TDatasetSchemaArg = schema
        self._pipeline_name: Optional[str] = _pipeline_name
        """Pipeline of the dataset: its clients resolve their config in the section of the
        pipeline, and its stored state has the values of the arguments that are None"""
        self._use_single_dataset: bool = _use_single_dataset
        """When False, the default schema is stored in `dataset_name` and any other schema in a
        dataset of its own"""
        self._default_schema_name: Optional[str] = _default_schema_name
        """Schema stored in `dataset_name`, the first one in `schema` when neither the argument
        nor the pipeline state names it"""
        self._schema_dataset_names: Optional[Dict[str, str]] = _schema_dataset_names
        """Names of datasets of schemas, any other schema is stored in `dataset_name`. Replaces
        `_use_single_dataset`"""

        self._foreign_datasets: List[dlt.Dataset] = []
        """Datasets that every relation of this dataset starts with as foreign datasets."""
        self._pending_foreign_datasets: List[dlt.Dataset] = []
        """Datasets that become foreign datasets when the first relation of this dataset finds
        that its query engine can read them"""
        self._own_schemas: Sequence[Union[Schema, str]] = ()
        """Schemas stored in this dataset, those to load by name"""
        self._needs_pipeline_state: bool = _pipeline_name is not None and (
            schema is None
            or _default_schema_name is None
            and (
                not _use_single_dataset
                or _schema_dataset_names is not None
                # schema instances in a single dataset need no connection
                or any(isinstance(s, str) for s in schema_arg_as_list(schema))
            )
        )
        """The first read finds the schemas or their datasets in the stored state of the pipeline"""

        self._schemas: Dict[str, dlt.Schema] = {}
        self._resolved: bool = False
        self._sqlglot_schemas: Dict[
            Tuple[str, ...], Tuple[Tuple[Optional[str], ...], SQLGlotSchema]
        ] = {}
        """SQLGlot schemas by dataset names, with the schema versions they were built from."""

        self._sql_client: SqlClientBase[Any] = None
        self._opened_sql_client: SqlClientBase[Any] = None
        self._open_count = 0
        """Number of `with` blocks that keep `_opened_sql_client` open"""
        self._destination_client: JobClientBase = None

        if not self._needs_pipeline_state:
            self._locate_schemas(
                schema_arg_as_list(schema), self._default_schema_name, self._schema_dataset_names
            )
        for foreign_dataset in foreign_datasets or ():
            self.add_foreign_dataset(foreign_dataset)

    def add_foreign_dataset(self, foreign_dataset: dlt.Dataset) -> None:
        """Lets the relations of this dataset created afterwards read `foreign_dataset`. Queries
        refer to its tables by its dataset name, ie. `other_dataset.table`.

        Args:
            foreign_dataset (dlt.Dataset): The dataset to read.

        Raises:
            TypeError: If `foreign_dataset` is not a `dlt.Dataset`.
            ValueError: If `foreign_dataset` has the name of this dataset.
        """
        self._check_foreign_dataset(foreign_dataset)
        self._foreign_datasets.append(foreign_dataset)

    def _resolve_pending_foreign_datasets(self) -> None:
        """Makes the pending foreign datasets that the query engine can read foreign datasets and
        drops the others."""
        if self._needs_pipeline_state:
            self._resolve_schemas()
        if not self._pending_foreign_datasets:
            return
        config = self.destination_client.config
        readable = [
            foreign_dataset
            for foreign_dataset in self._pending_foreign_datasets
            if config.can_read_from(foreign_dataset.destination_client.config)
        ]
        self._foreign_datasets.extend(readable)
        self._pending_foreign_datasets = []

    def _check_foreign_dataset(self, foreign_dataset: Any) -> None:
        """Checks that the relations of this dataset can read `foreign_dataset`. A relation checks
        a clash with another foreign dataset of the same name when it starts."""
        if not isinstance(foreign_dataset, Dataset):
            raise TypeError(
                "A foreign dataset must be a `dlt.Dataset`, got"
                f" `{type(foreign_dataset).__name__}`."
            )
        if foreign_dataset.dataset_name == self.dataset_name:
            raise ValueError(
                f"Foreign dataset '{self.dataset_name}' has the name of the dataset that reads it."
                " dlt qualifies tables by dataset name, so dlt cannot separate the two datasets."
            )

    def _locate_schemas(
        self,
        schemas: Sequence[Union[Schema, str]],
        default_schema_name: Optional[str],
        schema_dataset_names: Optional[Dict[str, str]],
    ) -> None:
        """Makes this dataset the one that stores the first of `schemas`. Schemas stored in other
        datasets become pending foreign datasets."""
        if not schemas:
            return
        schemas_by_name = {get_schema_name(schema): schema for schema in schemas}
        locations = get_schema_locations(
            self._destination,
            self._dataset_name,
            schemas_by_name,
            default_schema_name or get_schema_name(schemas[0]),
            schema_dataset_names,
            self._use_single_dataset,
        )
        names_by_dataset: Dict[str, List[str]] = {}
        for schema_name, dataset_name in locations.items():
            names_by_dataset.setdefault(dataset_name, []).append(schema_name)

        datasets = [
            (
                (
                    self._destination
                    if dataset_name == self._dataset_name
                    else get_destination_for_schemas(self._destination, names, schema_dataset_names)
                ),
                dataset_name,
                [schemas_by_name[name] for name in names],
            )
            for dataset_name, names in names_by_dataset.items()
        ]
        (self._destination, self._dataset_name, self._own_schemas), *others = datasets
        self._pending_foreign_datasets = [
            Dataset(
                destination,
                dataset_name,
                own_schemas,
                _pipeline_name=self._pipeline_name,
                # the schemas are located already
                _default_schema_name=get_schema_name(own_schemas[0]),
            )
            for destination, dataset_name, own_schemas in others
        ]

    def _locate_schemas_in_state(self) -> None:
        """Locates the schemas with the stored state of the pipeline. The state has the values of
        the arguments that are None."""
        with self._create_destination_client(dlt.Schema(TEMP_SCHEMA_NAME)) as client:
            state = _load_pipeline_state(client, self._pipeline_name) or {}
        default_schema_name = self._default_schema_name or state.get("default_schema_name")
        schema_dataset_names = self._schema_dataset_names
        if schema_dataset_names is None:
            schema_dataset_names = state.get("schema_dataset_names")

        schemas = self._schema_arg
        if schemas is None:
            schemas = _list_schema_names_in_state(state, default_schema_name)
        self._locate_schemas(schema_arg_as_list(schemas), default_schema_name, schema_dataset_names)
        self._needs_pipeline_state = False

    def ibis(self, read_only: bool = False) -> IbisBackend:
        """Get an ibis backend for the dataset.

        This creates a connection to the destination.

        The `read_only` flag is currently only supported for duckdb destination.
        """
        from dlt.helpers.ibis import create_ibis_backend

        return create_ibis_backend(
            destination=self.destination,
            # the backend owns the client: it takes the connection and mutates the config, so
            # the backend must not receive the shared client
            client=self._create_destination_client(),
            read_only=read_only,
            schemas=self.schemas,
        )

    def _resolve_schemas(self) -> None:
        """Resolve all schemas on first access."""
        if self._resolved:
            return
        if isinstance(self._schema_arg, Sequence) and not self._schema_arg:
            raise ValueError("schema sequence must not be empty")

        if self._needs_pipeline_state:
            self._locate_schemas_in_state()

        schemas = [s for s in self._own_schemas if isinstance(s, dlt.Schema)]
        if not schemas or len(schemas) < len(self._own_schemas):
            schemas = self._load_schemas()
        self._schemas = {s.name: s for s in schemas}
        self._resolved = True

    def _load_schemas(self) -> List[dlt.Schema]:
        """Loads the schemas given by name from `dataset_name`, which stores all `_own_schemas`, or
        the newest schema there when no schema is known."""
        # the naming convention can be configured per schema name
        first_name = get_schema_name(self._own_schemas[0]) if self._own_schemas else None
        schemas: List[dlt.Schema] = []
        with self._create_destination_client(dlt.Schema(first_name or TEMP_SCHEMA_NAME)) as client:
            for schema in self._own_schemas:
                if isinstance(schema, str):
                    stored_schema = _load_stored_schema(client, schema)
                    # the state can name schemas that were never loaded
                    if not stored_schema and self._schema_arg is None:
                        continue
                    schema = stored_schema or dlt.Schema(schema)
                schemas.append(schema)
            return schemas or [_load_stored_schema(client) or dlt.Schema(self._dataset_name)]

    @property
    def schema(self) -> dlt.Schema:
        """Default dlt schema associated with the dataset.

        If not provided at dataset initialization, it is fetched from the destination.
        Falls back to local dlt pipeline metadata.
        """
        self._resolve_schemas()
        return next(iter(self._schemas.values()))

    @property
    def schemas(self) -> Tuple[dlt.Schema, ...]:
        """All local schemas in this dataset, default schema first."""
        self._resolve_schemas()
        return tuple(self._schemas.values())

    @property
    def tables(self) -> list[str]:
        """List of table names found in the dataset.

        This only includes "completed tables". In other words, during the lifetime of a `pipeline.run()`
        execution, tables may exist on the destination, but will only appear on the dataset once
        `pipeline.run()` is done.
        """
        result: list[str] = []
        for schema in self.schemas:
            extend_list_deduplicated(result, schema.data_table_names() + schema.dlt_table_names())
        return result

    def find_table_schema(self, table_name: str) -> dlt.Schema:
        """Find the schema of this dataset that has `table_name`, the default schema first.

        Args:
            table_name (str): Normalized name of the table.

        Returns:
            dlt.Schema: The first schema with the table.

        Raises:
            ValueError: If no schema of the dataset has the table.
        """
        return find_table_schema(self.schemas, table_name)

    def _ipython_key_completions_(self) -> list[str]:
        """Provide table names as completion suggestion in interactive environments."""
        return self.tables

    def is_same_dataset(self, other: dlt.Dataset) -> bool:
        """Checks if `other` holds the same data as this dataset.

        Two datasets are the same when they carry the same name at the same data location.
        A query can then read either one in place of the other.

        Args:
            other (dlt.Dataset): The dataset to compare with this dataset.

        Returns:
            bool: True when both datasets name the same data. False when dlt cannot determine a
                data location, because such a location identifies nothing and matches nothing.
        """
        # TODO: once hardened, consider implementing __eq__ based on this method
        if self is other:
            return True
        if self.dataset_name != other.dataset_name:
            return False
        try:
            return self.destination_client.config.is_same_location(other.destination_client.config)
        except ValueError:
            return False

    @property
    def sqlglot_schema(self) -> SQLGlotSchema:
        """SQLGlot schema of the dataset derived from all dlt schemas. dlt builds it again when a
        schema gets a new stored version: a schema changed in memory needs a version bump."""
        return self._get_sqlglot_schema({self.dataset_name: list(self.schemas)})

    def _get_sqlglot_schema(self, schema_map: Mapping[str, Sequence[dlt.Schema]]) -> SQLGlotSchema:
        """Gets the SQLGlot schema of the datasets in `schema_map`."""
        datasets = tuple(schema_map)
        # a pipeline run stores a new version of the schemas that it shares with the dataset.
        # the content hash serializes every schema on each call
        versions = tuple(s.stored_version_hash for schemas in schema_map.values() for s in schemas)
        cached = self._sqlglot_schemas.get(datasets)
        if cached is None or cached[0] != versions:
            # versions and schema are stored as one tuple: threads can build twice, never mix them
            cached = self._sqlglot_schemas[datasets] = (
                versions,
                lineage.create_sqlglot_schema(schema_map, dialect=self.destination_dialect),
            )
        return cached[1]

    @property
    def destination_dialect(self) -> TSqlGlotDialect:
        """SQLGlot dialect of the dataset destination.

        This is the target dialect when transpiling SQL queries.
        """
        return self.sql_client.capabilities.sqlglot_dialect

    @property
    def dataset_name(self) -> str:
        """Name of the dataset"""
        # the default schema is always in the main dataset, any other can be in another one
        if self._needs_pipeline_state and self._schema_arg is not None:
            self._resolve_schemas()
        return self._dataset_name

    @property
    def sql_client(self) -> SqlClientBase[Any]:
        """The sql client of the job client of this dataset. When the dataset runs as a context
        manager, this property returns the sql client that owns the connection from `__enter__`."""
        if self._opened_sql_client:
            return self._opened_sql_client
        if not self._sql_client:
            self._sql_client = self._get_sql_client(self.destination_client)
        return self._sql_client

    # TODO remove this; this seems only implemented to pass to `Relation` for it
    # to respect the ABC requirements of `WithSqlClient` mixin
    # also, it's odd that we need to instantiate an SQL client to get its class
    @property
    def sql_client_class(self) -> Type[SqlClientBase[Any]]:
        return self.sql_client.__class__

    @property
    def destination_client(self) -> JobClientBase:
        """The job client that this dataset shares. dlt caches the client, because each new
        client resolves the configuration again.

        NOTE: a caller that owns the client, and moves its connection or mutates its config,
        must use `_create_destination_client`. This property is not thread safe, because a
        shared client has one connection.
        """
        if not self._destination_client:
            self._destination_client = self._create_destination_client()
        return self._destination_client

    @property
    def destination(self) -> AnyDestination:
        """Destination of this dataset. A pipeline created with it writes where this dataset reads."""
        if self._needs_pipeline_state and self._schema_arg is not None:
            self._resolve_schemas()
        return self._destination

    def _bind_local_files(self) -> None:
        """Binds local files info to the destination like a pipeline does."""
        if not issubclass(self._destination.spec, WithLocalFiles):
            return
        local_files = WithLocalFiles()
        local_files.local_dir = os.path.abspath(active().local_dir)
        # the name the default location falls back to, ie. `duckdb.duckdb`
        local_files.pipeline_name = self._destination.destination_name
        local_files.bind_destination_params(self._destination.config_params)

    def _create_destination_client(self, schema: Optional[dlt.Schema] = None) -> JobClientBase:
        """Creates a new job client for a caller that owns the client. `schema` replaces the
        schema of this dataset while that one is not known."""
        schema = schema or self.schema
        section: ContextManager[Any] = nullcontext()
        if self._pipeline_name:
            # like the pipeline resolves its own clients
            section = inject_section(
                ConfigSectionContext(
                    pipeline_name=self._pipeline_name,
                    sections=(),
                    merge_style=ConfigSectionContext.prefer_existing,
                )
            )
        with section:
            return get_destination_clients(
                schema=schema,
                destination=self._destination,
                destination_dataset_name=self._dataset_name,
            )[0]

    def _get_sql_client(self, client: JobClientBase) -> SqlClientBase[Any]:
        """Returns the sql client of `client` and binds the schemas of this dataset to it."""
        if not isinstance(client, WithSqlClient):
            raise SqlClientNotAvailable(
                "dataset", self.dataset_name, client.config.destination_type
            )
        sql_client = client.sql_client
        if isinstance(sql_client, WithSchemas):
            sql_client.set_schemas(self.schemas)
        return sql_client

    # TODO should this be public? This should only be accessed via `.__open__()`
    @property
    def open_table_client(self) -> SupportsOpenTables:
        client = self.destination_client
        if not isinstance(client, SupportsOpenTables):
            raise OpenTableClientNotAvailable(self.dataset_name, self._destination.destination_name)
        return client

    def query(
        self,
        query: Union[str, sge.Select, ir.Expr],
        query_dialect: Optional[TSqlGlotDialect] = None,
        *,
        _execute_raw_query: bool = False,
        _allow_partial_lineage: bool = False,
    ) -> dlt.Relation:
        """Create a `dlt.Relation` from an SQL query, SQLGlot expression or Ibis expression.

        Args:
            query (Union[str, sge.Select, ir.Expr]): The query that defines the relation.
            query_dialect (Optional[TSqlGlotDialect]): The dialect of the query. If specified, it will be used to transpile the query
                to the destination's dialect. Otherwise, the query is assumed to be the destination's dialect (accessible via `Dataset.sqlglot_dialect`)

        Returns:
            dlt.Relation: The relation for the query
        """
        return dlt.Relation(
            dataset=self,
            query=query,
            query_dialect=query_dialect,
            _execute_raw_query=_execute_raw_query,
            _allow_partial_lineage=_allow_partial_lineage,
        )

    # NOTE could simply accept `*args, **kwargs` and pass to `.query()` but would decrease readability
    #
    def __call__(
        self,
        query: Union[str, sge.Select, ir.Expr],
        query_dialect: Optional[TSqlGlotDialect] = None,
        *,
        _execute_raw_query: bool = False,
        _allow_partial_lineage: bool = False,
    ) -> dlt.Relation:
        """Convenience method to proxy `Dataset.query()`. See this method for details."""
        return self.query(
            query,
            query_dialect,
            _execute_raw_query=_execute_raw_query,
            _allow_partial_lineage=_allow_partial_lineage,
        )

    def table(
        self,
        table_name: str,
        *,
        load_ids: Optional[Collection[str]] = None,
        incremental: Optional[Incremental[Any]] = None,
        **kwargs: Any,
    ) -> dlt.Relation:
        """Get a `dlt.Relation` associated with a table from the dataset.

        Args:
            table_name (str): Name of the table in the dataset schema.
            load_ids (Optional[Collection[str]]): If provided, restrict rows to the
                given load ids via `Relation.from_loads()`.
            incremental (Optional[Incremental[Any]]): If provided, apply the cursor
                range as a `WHERE` clause via `Relation.incremental()`.
        """
        if table_name not in self.tables:
            # TODO: raise TableNotFound
            raise ValueError(f"Table `{table_name}` not found. Available table(s): {self.tables}")

        # TODO remove in due time;
        if kwargs.get("table_type") == "ibis":
            raise DeprecationWarning(
                "Calling `.table(..., table_type='ibis') is deprecated. Instead, call"
                " `.table('foo').to_ibis()` to create a `dlt.Relation` and then retrieve the"
                " Ibis Table."
            )

        relation = dlt.Relation(dataset=self, table_name=table_name)
        if load_ids:
            relation = relation.from_loads(load_ids)
        if incremental is not None:
            relation = relation.incremental(incremental)
        return relation

    def loads_table(self) -> dlt.Relation:
        """Get `_dlt_loads` table from the dataset."""
        return dlt.Relation(dataset=self, table_name=self.schema.loads_table_name)

    def load_ids(self, schema_name: Optional[str] = None) -> list[str]:
        """Retrieved the list of load ids for this dataset.

        Args:
            schema_name: Filter by this schema. Defaults to the default schema.
        """
        return _get_load_ids(self, schema_name=schema_name)

    def latest_load_id(self, schema_name: Optional[str] = None) -> Optional[str]:
        """Retrieved the latest load id for this dataset.

        Args:
            schema_name: Filter by this schema. Defaults to the default schema.
        """
        return _get_latest_load_id(self, schema_name=schema_name)

    def row_counts(
        self,
        *,
        data_tables: bool = True,
        dlt_tables: bool = False,
        table_names: Optional[list[str]] = None,
        load_id: Optional[str] = None,
    ) -> dlt.Relation:
        """Create a `dlt.Relation` with the query to get the row counts of all tables in the dataset.

        Args:
            data_tables (bool): Whether to include data tables. Defaults to True.
            dlt_tables (bool): Whether to include dlt tables. Defaults to False.
            table_names (Optional[list[str]]): The names of the tables to include. Defaults to None. Will override data_tables and dlt_tables if set
            load_id (Optional[str]): If set, only count rows associated with a given load id. Rows of nested tables are associated by the load id of their root rows. Will exclude tables that do not have a load id.
        Returns:
            dlt.Relation: Relation for the query that computes the requested row count. It has
                no rows when no table is selected, e.g. when no table has data yet.
        """

        selected_tables = table_names or []
        if not selected_tables:
            if data_tables:
                for schema in self.schemas:
                    extend_list_deduplicated(
                        selected_tables, schema.data_table_names(seen_data_only=True)
                    )
            if dlt_tables:
                for schema in self.schemas:
                    extend_list_deduplicated(selected_tables, schema.dlt_table_names())

        # filter tables so only ones with dlt_load_id column or a root table with it are included
        # normalize per-schema since naming conventions may differ
        load_id_cols: Dict[str, str] = {}
        nested_tables: List[str] = []
        if load_id:
            for schema in self.schemas:
                dlt_load_id_col = schema.naming.normalize_identifier(C_DLT_LOAD_ID)
                for t_name, t_schema in schema.tables.items():
                    if dlt_load_id_col in t_schema.get("columns", {}):
                        load_id_cols[t_name] = dlt_load_id_col
                    elif dlt_load_id_col in get_root_table(schema.tables, t_name)["columns"]:
                        nested_tables.append(t_name)
            selected_tables = [
                t for t in selected_tables if t in load_id_cols or t in nested_tables
            ]

        union_all_expr: Optional[sge.Query] = None

        for table_name in selected_tables:
            if table_name in nested_tables:
                # nested rows are filtered by the load id of their root rows
                rows = self.table(table_name, load_ids=[load_id])
                counts_expr = build_row_counts_expr(
                    table_name=table_name,
                    from_expr=aliased_subquery(rows.sqlglot_expression.copy(), "_dlt_rows"),
                )
            else:
                counts_expr = build_row_counts_expr(
                    table_name=table_name,
                    dlt_load_id_col=load_id_cols.get(table_name),
                    load_id=load_id,
                )
            if union_all_expr is None:
                union_all_expr = counts_expr
            else:
                # a copy of the union so far for every table makes the build quadratic
                union_all_expr = union_all_expr.union(counts_expr, distinct=False, copy=False)

        if union_all_expr is None:
            union_all_expr = build_empty_row_counts_expr()
        return self.query(query=union_all_expr)

    def __getitem__(self, table_name: str) -> dlt.Relation:
        """Get a `dlt.Relation` for a table via dictionary notation.

        This proxies `Dataset.table()`.
        """
        if table_name not in self.tables:
            raise KeyError(
                f"Table `{table_name}` not found on dataset. Available tables: `{self.tables}`"
            )
        try:
            return self.table(table_name)
        # TODO: expect TableNotFound in the future
        except ValueError as exc:
            raise KeyError(table_name, str(exc))

    # TODO this creates all sorts of bugs in dynamic scenarios where `getattr()` is used
    # Table names that collide with `Dataset` methods will shadow attributes.
    # You get much weaker IDE autocompletion than `.__getitem__()` or `.table()`
    # Potential fix:
    # super().__getattr__(name); if None: or try/except: return self.table()
    def __getattr__(self, name: str) -> Any:
        """Get a `dlt.Relation` for a table via dictionary notation.

        This proxies `Dataset.table()`.
        """
        # do not intercept dunder attributes (needed for copy/pickle/deepcopy)
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        try:
            return self.table(name)
        # TODO: expect TableNotFound in the future
        except ValueError as exc:
            raise AttributeError(name, str(exc))

    def __enter__(self) -> Self:
        """Context manager to keep the connection to the destination open between queries. A
        nested `with` block uses the open connection."""
        if self._open_count == 0:
            # this connection outlives a single query, unlike the connection of the shared client
            client = self._get_sql_client(self._create_destination_client())
            # the dataset owns this connection, so a caller that borrows the client must not
            # close it on `__exit__`
            client.owns_connection = False
            client.open_connection()
            self._opened_sql_client = client
        self._open_count += 1
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> None:
        """Closes the connection when the outermost `with` block exits"""
        self._open_count -= 1
        if self._open_count == 0:
            self._opened_sql_client.close_connection()
            self._opened_sql_client = None

    def __repr__(self) -> str:
        # schema may not be set
        kwargs = {
            "dataset_name": self.dataset_name,
            "destination": repr(self._destination),
            "schema": repr(self.schema) if self.schema else None,
        }
        return simple_repr("dlt.dataset", **without_none(kwargs))

    def __str__(self) -> str:
        _client = self.destination_client
        destination_info = f"{self._destination.destination_name}[{str(_client.config)}]"
        header = f"Dataset `{self.dataset_name}` at `{destination_info}` "

        if self.schema.is_new:
            return header + "\nDataset is not available at the destination.\n"

        schemas = self.schemas
        if len(schemas) == 1:
            lines = [header + f"with schema `{schemas[0].name}`:"]
        else:
            lines = [header + "with schemas:"]
        for s in schemas:
            tables = ", ".join(s.data_table_names()) or "No data tables found."
            prefix = f"  {s.name}: " if len(schemas) > 1 else "  "
            lines.append(prefix + tables)
        return "\n".join(lines)


def dataset(
    destination: TDestinationReferenceArg,
    dataset_name: str,
    schema: TDatasetSchemaArg = None,
    *,
    foreign_datasets: Optional[Sequence[Dataset]] = None,
    _pipeline_name: Optional[str] = None,
    _use_single_dataset: bool = True,
    _default_schema_name: Optional[str] = None,
    _schema_dataset_names: Optional[Dict[str, str]] = None,
) -> Dataset:
    """Creates a dataset that reads `dataset_name` at `destination`. See `Dataset` for the
    arguments."""
    return Dataset(
        destination,
        dataset_name,
        schema,
        foreign_datasets=foreign_datasets,
        _pipeline_name=_pipeline_name,
        _use_single_dataset=_use_single_dataset,
        _default_schema_name=_default_schema_name,
        _schema_dataset_names=_schema_dataset_names,
    )


def get_dataset_destination_client(dataset: dlt.Dataset) -> JobClientBase:
    return dataset._create_destination_client()


def _load_stored_schema(
    client: JobClientBase, schema_name: Optional[str] = None
) -> Optional[dlt.Schema]:
    """Loads the schema `schema_name`, or the newest schema when the name is not given."""
    if not isinstance(client, WithStateSync):
        return None
    stored_schema = client.get_stored_schema(schema_name)
    if not stored_schema:
        return None
    return dlt.Schema.from_dict(json.loads(stored_schema.schema), validate_schema=False)


def _load_pipeline_state(client: JobClientBase, pipeline_name: str) -> Optional[DictStrAny]:
    """Reads the newest state of `pipeline_name`. Returns None when the pipeline never ran."""
    if not isinstance(client, WithStateSync):
        return None
    try:
        stored_state = client.get_stored_state(pipeline_name)
    except DestinationUndefinedEntity:
        return None
    return decompress_state(stored_state.state) if stored_state else None


def _list_schema_names_in_state(state: DictStrAny, default_schema_name: Optional[str]) -> List[str]:
    """Lists the names of all schemas in the pipeline `state`, the default schema first."""
    schema_names: List[str] = state.get("schema_names") or []
    if default_schema_name and (default_schema_name in schema_names or not schema_names):
        return list(dict.fromkeys([default_schema_name, *schema_names]))
    return schema_names


def _get_load_ids(dataset: dlt.Dataset, schema_name: Optional[str] = None) -> list[str]:
    """Get a list of load ids for a single schema.

    Args:
        schema_name: Filter by this schema. Defaults to the default schema.
    """
    loads_table = dataset.loads_table()
    name = schema_name or dataset.schema.name
    normalized_schema_col = dataset.schema.naming.normalize_identifier("schema_name")
    normalized_load_id_col = dataset.schema.naming.normalize_identifier(C_DLT_LOADS_TABLE_LOAD_ID)
    query = (
        loads_table.where(normalized_schema_col, "eq", name)
        .select(normalized_load_id_col)
        .order_by(normalized_load_id_col, "asc")
    )
    load_ids: list[str] = [load_id[0] for load_id in query.fetchall()]
    return load_ids


def _get_latest_load_id(dataset: dlt.Dataset, schema_name: Optional[str] = None) -> Optional[str]:
    """Get the latest load id for a single schema.

    Args:
        schema_name: Filter by this schema. Defaults to the default schema.
    """
    loads_table = dataset.loads_table()
    name = schema_name or dataset.schema.name
    normalized_schema_col = dataset.schema.naming.normalize_identifier("schema_name")
    normalized_load_id_col = dataset.schema.naming.normalize_identifier(C_DLT_LOADS_TABLE_LOAD_ID)
    query = (
        loads_table.where(normalized_schema_col, "eq", name).select(normalized_load_id_col).max()
    )
    load_id = query.fetchone()
    return load_id[0] if load_id else None  # type: ignore[no-any-return]
