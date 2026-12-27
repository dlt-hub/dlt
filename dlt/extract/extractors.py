from contextlib import suppress
from copy import copy
from functools import lru_cache, partial
from typing import Set, Dict, Any, Optional, List, Tuple, Union, TYPE_CHECKING

from dlt.common.configuration import known_sections, resolve_configuration, with_config
from dlt.common import logger, json
from dlt.common.configuration.specs import BaseConfiguration, configspec
from dlt.common.destination.capabilities import (
    DestinationCapabilitiesContext,
    adjust_schema_to_capabilities,
)
from dlt.common.libs import is_pandas_frame, is_polars_frame
from dlt.common.metrics import DataWriterMetrics
from dlt.common.runtime.collector import Collector, NULL_COLLECTOR
from dlt.common.typing import TDataItems, TDataItem, TLoaderFileFormat
from dlt.common.schema import Schema, utils
from dlt.common.schema.typing import (
    C_DLT_ID,
    C_DLT_LOAD_ID,
    TSchemaContractDict,
    TSchemaEvolutionMode,
    TTableSchema,
    TTableSchemaColumns,
    TPartialTableSchema,
)
from dlt.common.normalizers.json import helpers as normalize_helpers

from dlt.dataset.exceptions import UNRESOLVED_COLUMN_REASONS, LineageFailedException
from dlt.extract.exceptions import ModelColumnsWithoutDataType
from dlt.extract.hints import TResourceHints
from dlt.extract.resource import DltResource
from dlt.extract.items import DataItemWithMeta, HintsMeta, TableNameMeta
from dlt.extract.storage import ExtractorItemStorage
from dlt.extract.utils import get_arrow_fields
from dlt.normalize.configuration import ItemsNormalizerConfiguration

if TYPE_CHECKING:
    from dlt.common.libs.pyarrow import pyarrow as pa, TAnyArrowItem
    from dlt.dataset.relation import Relation


def _set_exception_context(ex: BaseException, **context: Optional[str]) -> None:
    """Sets `context` attributes on `ex` when it declares them but has no value for them."""
    for name, value in context.items():
        if value and hasattr(ex, name) and not getattr(ex, name):
            with suppress(Exception):
                setattr(ex, name, value)


def _to_arrow_table(item: Any) -> Any:
    """Convert a pandas or polars frame to a pyarrow Table; pass arrow items through."""
    if is_pandas_frame(item):
        from dlt.common.libs.pandas import pandas_to_arrow

        return pandas_to_arrow(item)
    if is_polars_frame(item):
        from dlt.common.libs.polars import polars_to_arrow

        return polars_to_arrow(item)
    return item


class MaterializedEmptyList(List[Any]):
    """A list variant that will materialize tables even if empty list was yielded"""

    pass


def materialize_schema_item() -> MaterializedEmptyList:
    """Yield this to materialize schema in the destination, even if there's no data."""
    return MaterializedEmptyList()


class ImportFileMeta(HintsMeta):
    __slots__ = ("file_path", "metrics", "file_format")

    def __init__(
        self,
        file_path: str,
        metrics: DataWriterMetrics,
        file_format: TLoaderFileFormat = None,
        hints: TResourceHints = None,
        create_table_variant: bool = None,
    ) -> None:
        super().__init__(hints=hints, create_table_variant=create_table_variant)
        self.file_path = file_path
        self.metrics = metrics
        self.file_format = file_format


def with_file_import(
    file_path: str,
    file_format: TLoaderFileFormat,
    items_count: int = 0,
    hints: Union[TResourceHints, TDataItem] = None,
) -> DataItemWithMeta:
    """Marks file under `file_path` to be associated with current resource and imported into the load package as a file of
    type `file_format`.

    You can provide optional `hints` that will be applied to the current resource. Note that you should avoid schema inference at
    runtime if possible and if that is not possible - to do that only once per extract process. Use `make_hints` in `mark` module
    to create hints. You can also pass Arrow table or Pandas data frame form which schema will be taken (but content discarded).
    Create `TResourceHints` with `make_hints`.

    If number of records in `file_path` is known, pass it in `items_count` so `dlt` can generate correct extract metrics.

    Note that `dlt` does not sniff schemas from data and will not guess right file format for you.
    """
    metrics = DataWriterMetrics(file_path, items_count, 0, 0, 0)
    item: TDataItem = None
    # if hints are dict assume that this is dlt schema, if not - that it is arrow table
    resource_hints: Optional[TResourceHints] = hints
    if not isinstance(hints, dict):
        item = hints
        resource_hints = None
    return DataItemWithMeta(
        ImportFileMeta(file_path, metrics, file_format, resource_hints, False), item
    )


class Extractor:
    @configspec
    class ExtractorConfiguration(BaseConfiguration):
        _caps: Optional[DestinationCapabilitiesContext] = None

    @with_config(spec=ExtractorConfiguration)
    def __init__(
        self,
        load_id: str,
        item_storage: ExtractorItemStorage,
        schema: Schema,
        collector: Collector = NULL_COLLECTOR,
        *,
        _caps: DestinationCapabilitiesContext = None,
    ) -> None:
        self.schema = schema
        self.naming = schema.naming
        self.collector = collector
        self.computed_tables: Set[str] = set()
        """Tables computed from data and merged into the schema"""
        self.tables_with_items: Set[str] = set()
        """Tracks tables that received items"""
        self.tables_with_empty: Set[str] = set()
        """Tracks tables that received empty materialized list"""
        self.load_id = load_id
        self.item_storage = item_storage
        self._table_contracts: Dict[str, TSchemaContractDict] = {}
        self._filtered_tables: Set[str] = set()
        self._filtered_columns: Dict[str, Dict[str, TSchemaEvolutionMode]] = {}
        self._caps = _caps or DestinationCapabilitiesContext.generic_capabilities()
        self._normalize_table_identifier = lru_cache(maxsize=None)(
            partial(normalize_helpers.normalize_table_identifier, self.schema, self.naming)
        )

    def write_items(self, resource: DltResource, items: TDataItems, meta: Any) -> None:
        """Write `items` to `resource` optionally computing table schemas and revalidating/filtering data"""

        if isinstance(meta, TableNameMeta) and resource._ignores_table_name_marks:
            meta = None
        if isinstance(meta, HintsMeta) and meta.hints:
            # update the resource with new hints, remove all caches so schema is recomputed
            # and contracts re-applied
            resource.merge_hints(meta.hints, meta.create_table_variant)
            # convert to table meta if created table variant so item is assigned to this table
            if meta.create_table_variant:
                # name in hints meta must be a string, otherwise merge_hints would fail
                meta = TableNameMeta(meta.hints["table_name"])  # type: ignore[arg-type]
            self._reset_contracts_cache()

        table_name: Optional[str] = None
        try:
            if resource.has_dynamic_table_name:
                # table has name or other hints depending on data items
                self._write_to_dynamic_table(resource, items, meta)
            else:
                # write item belonging to table with static name
                table_name = self._get_static_table_name(resource, meta)
                self._write_to_static_table(resource, table_name, items, meta)
        except Exception as ex:
            _set_exception_context(ex, resource_name=resource.name, table_name=table_name)
            raise

    def write_empty_items_file(self, table_name: str) -> None:
        table_name = self._normalize_table_identifier(table_name)
        self.item_storage.write_empty_items_file(self.load_id, self.schema.name, table_name, None)

    def _get_static_table_name(self, resource: DltResource, meta: Any) -> str:
        if isinstance(meta, TableNameMeta):
            table_name = meta.table_name
        else:
            table_name = resource.table_name  # type: ignore[assignment]
        return self._normalize_table_identifier(table_name)

    def _get_dynamic_table_name(self, resource: DltResource, item: TDataItem, meta: Any) -> str:
        # a `with_table_name` mark routes the item over the `table_name` function
        if resource._table_name_hint_fun and not isinstance(meta, TableNameMeta):
            return self._normalize_table_identifier(resource._table_name_hint_fun(item))
        return self._get_static_table_name(resource, meta)

    def _write_item(
        self,
        table_name: str,
        resource_name: str,
        items: TDataItems,
        columns: TTableSchemaColumns = None,
    ) -> None:
        new_rows_count = self.item_storage.write_data_item(
            self.load_id, self.schema.name, table_name, items, columns
        )
        self.collector.update(table_name, inc=new_rows_count)
        # if there were rows or item was empty arrow table
        if new_rows_count > 0 or self.__class__ is ArrowExtractor:
            self.tables_with_items.add(table_name)
        else:
            if isinstance(items, MaterializedEmptyList):
                self.tables_with_empty.add(table_name)

    def _import_item(
        self,
        table_name: str,
        resource_name: str,
        meta: ImportFileMeta,
    ) -> None:
        metrics = self.item_storage.import_items_file(
            self.load_id,
            self.schema.name,
            table_name,
            meta.file_path,
            meta.metrics,
            meta.file_format,
        )
        self.collector.update(table_name, inc=metrics.items_count)
        self.tables_with_items.add(table_name)

    def _write_to_dynamic_table(self, resource: DltResource, items: TDataItems, meta: Any) -> None:
        if not isinstance(items, list):
            items = [items]

        for item in items:
            table_name = self._get_dynamic_table_name(resource, item, meta)
            # don't write table if contract says so
            if table_name in self._filtered_tables:
                continue
            # allow to cache dynamic table hints if only table name is dynamic
            if resource.has_other_dynamic_hints or not self._is_table_cached(
                resource, table_name, item
            ):
                # a mark keeps its name as declared, table variants are stored under that name
                table_meta = meta if isinstance(meta, TableNameMeta) else TableNameMeta(table_name)
                item = self._compute_and_update_tables(resource, table_name, item, table_meta)
            # write to storage with inferred table name
            if table_name not in self._filtered_tables:
                if isinstance(meta, ImportFileMeta):
                    self._import_item(table_name, resource.name, meta)
                else:
                    self._write_item(table_name, resource.name, item)

    def _write_to_static_table(
        self, resource: DltResource, table_name: str, items: TDataItems, meta: Any
    ) -> None:
        if not self._is_table_cached(resource, table_name, items):
            items = self._compute_and_update_tables(resource, table_name, items, meta)
        if table_name not in self._filtered_tables:
            if isinstance(meta, ImportFileMeta):
                self._import_item(table_name, resource.name, meta)
            else:
                self._write_item(table_name, resource.name, items)

    def _is_table_cached(self, resource: DltResource, table_name: str, items: TDataItems) -> bool:
        """Tells if `table_name` was computed and `items` may be written without computing it"""
        return table_name in self._table_contracts

    def _compute_tables(
        self, resource: DltResource, items: TDataItems, meta: Any
    ) -> List[TTableSchema]:
        """Computes a schema for a new or dynamic table and normalizes identifiers"""
        root_table_schema = resource.compute_table_schema(items, meta)
        nested_tables_schema = resource.compute_nested_table_schemas(
            root_table_schema["name"], self.naming, items, meta
        )
        # we need to re-normalize name to support legacy normalization mode which we will
        # drop in next major version
        # TODO: drop in 2.0 also drop SCHEMA__USE_BREAK_PATH_ON_NORMALIZE
        root_table_schema["name"] = self._normalize_table_identifier(root_table_schema["name"])
        return [
            utils.normalize_table_identifiers(table_schema, self.naming)
            for table_schema in (root_table_schema, *nested_tables_schema)
        ]

    def _compute_and_update_tables(
        self, resource: DltResource, root_table_name: str, items: TDataItems, meta: Any
    ) -> TDataItems:
        """
        Computes new table and does contract checks, if false is returned, the table may not be created and no items should be written
        """
        computed_tables = self._compute_tables(resource, items, meta)
        # pre-merge authoritative schema from validator into self.schema
        # so authoritative columns bypass contract checks via diff
        if resource.validator:
            auth_schema = resource.validator.compute_table_schema(items, meta)
            if auth_schema:
                self.schema.update_table(
                    auth_schema, normalize_identifiers=True, merge_compound_props=False
                )
        for computed_table in computed_tables:
            table_name = computed_table["name"]
            # get or compute contract
            schema_contract = self._table_contracts.setdefault(
                table_name,
                self.schema.resolve_contract_settings_for_table(table_name, computed_table),
            )

            # this is a new table so allow evolve once
            if schema_contract["columns"] != "evolve" and self.schema.is_new_table(table_name):
                computed_table["x-normalizer"] = {"evolve-columns-once": True}

            # apply contracts
            computed_table, filters = self.schema.apply_schema_contract(
                schema_contract, computed_table, data_item=items
            )

            # merge with schema table
            if computed_table:
                # computed table identifiers already normalized
                self.schema.update_table(
                    computed_table,
                    normalize_identifiers=False,
                    merge_compound_props=False,
                )
                self.computed_tables.add(table_name)

            # process filters
            if filters:
                for entity, name, mode in filters:
                    if entity == "tables":
                        self._filtered_tables.add(name)
                    elif entity == "columns":
                        filtered_columns = self._filtered_columns.setdefault(table_name, {})
                        filtered_columns[name] = mode
        return items

    def _reset_contracts_cache(self) -> None:
        """Removes all cached contracts, filtered columns and tables"""
        self._table_contracts.clear()
        self._filtered_tables.clear()
        self._filtered_columns.clear()


class ObjectExtractor(Extractor):
    """Extracts Python object data items into typed jsonl"""

    pass


class ModelExtractor(Extractor):
    """Extracts model items (SQL Relations). Applies the contract to each relation and checks that
    dlt has a data type for all its columns."""

    def _is_table_cached(self, resource: DltResource, table_name: str, items: TDataItems) -> bool:
        # each relation selects its own columns
        return False

    def _compute_and_update_tables(
        self, resource: DltResource, root_table_name: str, items: TDataItems, meta: Any
    ) -> TDataItems:
        items = super()._compute_and_update_tables(resource, root_table_name, items, meta)
        return self._apply_contract_filters(items.lenient(), root_table_name)  # type: ignore[union-attr]

    def _compute_tables(
        self, resource: DltResource, items: TDataItems, meta: Any
    ) -> List[TTableSchema]:
        # a hint can set the data type of a column that is not in the dlt schema
        tables = super()._compute_tables(resource, items.lenient(), meta)  # type: ignore[union-attr]
        self._check_data_types(resource, items, tables[0], meta)  # type: ignore[arg-type]
        return tables

    def _check_data_types(
        self, resource: DltResource, relation: "Relation", table: TTableSchema, meta: Any
    ) -> None:
        """Raises if `relation` selects a column that has no data type in `table`, which is computed
        from the hints, or in the existing table."""
        table_name = table["name"]
        columns = relation.lenient().columns_schema
        typed = {name for name, col in table["columns"].items() if utils.is_complete_column(col)}
        untyped = [name for name, col in columns.items() if not utils.is_complete_column(col)]
        without_hint = [name for name in untyped if self.naming.normalize_path(name) not in typed]
        try:
            relation.columns_schema
        except LineageFailedException as ex:
            # a hint does not repair other errors in the query
            if not untyped or ex.reason not in UNRESOLVED_COLUMN_REASONS:
                raise
            if without_hint:
                ex.notes.append(
                    f"If the query is correct, set the data type of columns {without_hint} with"
                    " the `columns` hint."
                )
                raise

        typed.update(self.naming.normalize_path(name) for name in (C_DLT_ID, C_DLT_LOAD_ID))
        if table_name in self.schema.tables:
            typed.update(self.schema.get_table_columns(table_name))
        missing = [name for name in columns if self.naming.normalize_path(name) not in typed]
        template = resource._get_root_table_template(meta)[0] or {}
        # a Pydantic model or a function selects the columns to load
        if missing and not callable(template.get("original_columns")):
            query, notes = relation.to_sql(_raw_query=True), relation._describe_unknown_tables()
            # BREAKING: these columns were dropped with a warning
            raise ModelColumnsWithoutDataType(resource.name, table_name, missing, query, notes)

    def _apply_contract_filters(self, relation: "Relation", table_name: str) -> "Relation":
        """Applies the contract to the columns that `relation` selects."""
        filtered_columns = self._filtered_columns.get(table_name, {})
        modes = {
            name: filtered_columns.get(self.naming.normalize_path(name))
            for name in relation.columns_schema
        }
        if "discard_row" in modes.values():
            return relation.limit(0)
        if "discard_value" in modes.values():
            return relation.select(*(name for name, mode in modes.items() if not mode))
        return relation


class ArrowExtractor(Extractor):
    """Extracts arrow data items into parquet. Normalizes arrow items column names.
    Compares the arrow schema to actual dlt table schema to reorder the columns and to
    insert missing columns (without data). Adds _dlt_load_id column to the table if
    `add_dlt_load_id` is set to True in normalizer config.

    We do things that normalizer should do here so we do not need to load and save parquet
    files again later.

    Handles the following types:
    - `pyarrow.Table`
    - `pyarrow.RecordBatch`
    - `pandas.DataFrame` (is converted to arrow `Table` before processing)
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._normalize_config = self._retrieve_normalize_config()
        self._computed_arrow_fields: Dict[str, Tuple[str, Dict[str, "pa.Field"]]] = {}
        """Resource name and arrow fields of items that last computed each table"""

    def _retrieve_normalize_config(self) -> ItemsNormalizerConfiguration:
        """Get normalizer settings that are used here"""
        return resolve_configuration(
            ItemsNormalizerConfiguration(),
            sections=(known_sections.NORMALIZE, "parquet_normalizer"),
        )

    def write_items(self, resource: DltResource, items: TDataItems, meta: Any) -> None:
        items_list = items if isinstance(items, list) else [items]
        super().write_items(resource, [_to_arrow_table(item) for item in items_list], meta)

    def _is_table_cached(self, resource: DltResource, table_name: str, items: TDataItems) -> bool:
        if not super()._is_table_cached(resource, table_name, items):
            return False
        computed = self._computed_arrow_fields.get(table_name)
        if computed is None or computed[0] != resource.name:
            return False
        # columns come from arrow fields so items with fields outside of them compute the table again
        for name, field in get_arrow_fields(items).items():
            computed_field = computed[1].get(name)
            if computed_field is None or not computed_field.equals(field):
                return False
        return True

    def _apply_contract_filters(self, item: "TAnyArrowItem", table_name: str) -> "TAnyArrowItem":
        """Removes the columns (discard value) or rows (discard rows) as indicated by contract filters."""
        from dlt.common.libs import pyarrow

        filtered_columns = self._filtered_columns.get(table_name)
        if filtered_columns:
            # convert arrow schema names into normalized names
            rename_mapping = pyarrow.get_normalized_arrow_fields_mapping(item.schema, self.naming)
            # remove rows where columns have non null values
            # create a mask where rows will be False if any of the specified columns are non-null
            mask = None
            rev_mapping = {v: k for k, v in rename_mapping.items()}
            # skip columns that were filtered for earlier items but are not in this one
            for column in [
                name
                for name, mode in filtered_columns.items()
                if mode == "discard_row" and name in rev_mapping
            ]:
                is_null = pyarrow.pyarrow.compute.is_null(item[rev_mapping[column]])
                mask = is_null if mask is None else pyarrow.pyarrow.compute.and_(mask, is_null)
            # filter the table using the mask
            if mask is not None:
                item = item.filter(mask)

            # remove value actually removes the whole columns from the table
            # NOTE: filtered columns has normalized column names so we need to go through mapping
            removed_columns = [
                name
                for name in rename_mapping
                if filtered_columns.get(rename_mapping[name]) is not None
            ]
            if removed_columns:
                item = pyarrow.remove_columns(item, removed_columns)

        return item

    def _write_item(
        self,
        table_name: str,
        resource_name: str,
        items: TDataItems,
        columns: TTableSchemaColumns = None,
    ) -> None:
        from dlt.common.libs import pyarrow

        columns = columns or self.schema.get_table_columns(table_name)
        # tables with dynamic names receive a single item
        items_list = items if isinstance(items, list) else [items]
        # added before normalization which puts the column in the schema order
        if self._normalize_config.add_dlt_load_id:
            items_list = [
                pyarrow.add_dlt_load_id_column(
                    item,
                    columns,
                    self._caps,
                    self.naming,
                    self.load_id,
                )
                for item in items_list
            ]
        items = [
            pyarrow.normalize_py_arrow_item(
                # contract filters are known after the table was computed
                self._apply_contract_filters(item, table_name),
                columns,
                self.naming,
                self._caps,
            )
            for item in items_list
        ]

        # write items one by one
        super()._write_item(table_name, resource_name, items, columns)

    def _compute_tables(
        self, resource: DltResource, items: TDataItems, meta: Any
    ) -> List[TPartialTableSchema]:
        from dlt.common.libs import pyarrow

        arrow_tables: Dict[str, TTableSchema] = {}

        if isinstance(items, list):
            items = reversed(items)
        else:
            items = [items]

        # several arrow tables will update the pipeline schema and we want that earlier
        # arrow tables override the latter so the resultant schema is the same as if
        # they are sent separately
        for item in items:
            computed_tables = super()._compute_tables(resource, item, meta)
            for computed_table in computed_tables:
                arrow_table = arrow_tables.get(computed_table["name"])
                # Merge the columns to include primary_key and other hints that may be set on the resource
                if arrow_table:
                    utils.merge_table(self.schema.name, computed_table, arrow_table)
                else:
                    arrow_table = copy(computed_table)
                try:
                    # generate dlt schema from arrow schema and adjust to capabilities
                    # drop timezones and honor only explicit settings like the regular normalizer
                    arrow_table["columns"] = adjust_schema_to_capabilities(
                        pyarrow.py_arrow_to_table_schema_columns(item.schema),
                        self._caps,
                    )
                    # drop incomplete columns inferred from pa.null() arrow fields
                    arrow_table["columns"] = {
                        k: v
                        for k, v in arrow_table["columns"].items()
                        if utils.is_complete_column(v)
                    }
                except pyarrow.UnsupportedArrowTypeException as e:
                    e.table_name = str(arrow_table.get("name"))
                    raise

                # normalize arrow table before merging
                arrow_table = utils.normalize_table_identifiers(arrow_table, self.schema.naming)

                # Add load_id column if needed
                dlt_load_id = self.naming.normalize_identifier(C_DLT_LOAD_ID)
                if (
                    self._normalize_config.add_dlt_load_id
                    and dlt_load_id not in arrow_table["columns"]
                ):
                    # will be normalized line below
                    logger.debug(
                        f"Arrow Extractor added `{dlt_load_id}` to table `{arrow_table['name']}`"
                        " due to parquet normalizer config"
                    )
                    arrow_table["columns"][dlt_load_id] = utils.dlt_load_id_column()

                # issue warnings when overriding computed with arrow
                override_warn: bool = False
                for col_name, column in arrow_table["columns"].items():
                    if src_column := computed_table["columns"].get(col_name):
                        for hint_name, hint in column.items():
                            if (src_hint := src_column.get(hint_name)) is not None:
                                if src_hint != hint:
                                    override_warn = True
                                    logger.info(
                                        f"In resource: {resource.name}, when merging arrow schema"
                                        f" on column {col_name}. The hint {hint_name} value"
                                        f" {src_hint} defined in resource will overwrite arrow hint"
                                        f" with value {hint}."
                                    )
                if override_warn:
                    logger.warning(
                        f"In resource: {resource.name}, when merging arrow schema with dlt schema,"
                        " several column hints were different. dlt schema hints were kept and arrow"
                        " schema and data were unmodified. It is up to destination to coerce the"
                        " differences when loading. Change log level to INFO for more details."
                    )
                utils.merge_columns(arrow_table["columns"], computed_table["columns"])
                arrow_tables[computed_table["name"]] = arrow_table

        return list(arrow_tables.values())

    def _compute_and_update_tables(
        self, resource: DltResource, root_table_name: str, items: TDataItems, meta: Any
    ) -> TDataItems:
        # contract filters are computed again for `items`
        self._filtered_columns.pop(root_table_name, None)
        items = super()._compute_and_update_tables(resource, root_table_name, items, meta)
        self._computed_arrow_fields[root_table_name] = (resource.name, get_arrow_fields(items))
        return items
