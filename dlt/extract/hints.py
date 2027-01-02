from typing import (
    Iterator,
    Tuple,
    cast,
    Any,
    Optional,
    Dict,
    Sequence,
    Mapping,
    List,
)
from typing_extensions import Self

from dlt.common import logger
from dlt.common.schema.typing import (
    C_DLT_ID,
    TColumnProp,
    TFileFormat,
    TPartialTableSchema,
    TTableSchema,
    TTableSchemaColumns,
    TWriteDisposition,
    TWriteDispositionConfig,
    TAnySchemaColumns,
    TTableFormat,
    TSchemaContract,
    DEFAULT_VALIDITY_COLUMN_NAMES,
    MERGE_STRATEGIES,
    MERGE_STRATEGY_OPTIONS,
    MERGE_DISPOSITION_HINTS,
    SCD2_ROW_VERSION_TYPES,
    TTableReferenceParam,
)
from dlt.common.exceptions import ValueErrorWithKnownValues
from dlt.common.typing import TTableNames, TypedDict, Unpack
from dlt.common.schema.utils import (
    DEFAULT_WRITE_DISPOSITION,
    is_nested_table,
    may_be_nested,
    merge_column,
    merge_columns,
    migrate_complex_types,
    new_column,
    new_table,
    normalize_table_identifiers,
    remove_compound_props,
)
from dlt.common.destination.utils import (
    MERGE_CONDITION_PLACEHOLDERS,
    MERGE_CONDITION_VALUE_PLACEHOLDERS,
    validate_merge_condition,
)
from dlt.common.typing import TAny, TDataItem, TColumnNames
from dlt.common.time import ensure_datetime
from dlt.common.utils import clone_dict_nested
from dlt.common.normalizers.naming import NamingConvention
from dlt.common.validation import validate_dict_ignoring_xkeys
from dlt.extract.exceptions import (
    DataItemRequiredForDynamicTableHints,
    InconsistentTableTemplate,
)
from dlt.extract.incremental import Incremental, TIncrementalConfig
from dlt.extract.items import TFunHintTemplate, TTableHintTemplate, TableNameMeta

# moved to `dlt.extract.items`, imported for backward compatibility
from dlt.extract.items import HintsMeta
from dlt.extract.items_transform import ValidateItem
from dlt.extract.utils import ensure_table_schema_columns, ensure_table_schema_columns_hint
from dlt.extract.validation import create_item_validator

import sqlglot


DLT_HINTS_METADATA_KEY = "dlt_resource_hints"


class TResourceNestedHints(TypedDict, total=False):
    # used to force a parent for rare cases where normalizer skips intermediate tables that
    # do not receive data
    parent_table_name: Optional[TTableHintTemplate[str]]
    write_disposition: Optional[TTableHintTemplate[TWriteDispositionConfig]]
    primary_key: Optional[TTableHintTemplate[TColumnNames]]
    columns: Optional[TTableHintTemplate[TAnySchemaColumns]]
    schema_contract: Optional[TTableHintTemplate[TSchemaContract]]
    table_format: Optional[TTableHintTemplate[TTableFormat]]
    file_format: Optional[TTableHintTemplate[TFileFormat]]
    merge_key: Optional[TTableHintTemplate[TColumnNames]]
    references: Optional[TTableHintTemplate[TTableReferenceParam]]


class TResourceHintsBase(TResourceNestedHints, total=False):
    table_name: Optional[TTableHintTemplate[str]]
    nested_hints: Optional[TTableHintTemplate[Dict[TTableNames, TResourceNestedHints]]]


class TResourceHints(TResourceHintsBase, total=False):
    # description: TTableHintTemplate[str]
    incremental: Optional[Incremental[Any]]
    validator: ValidateItem
    original_columns: Optional[TTableHintTemplate[TAnySchemaColumns]]
    additional_table_hints: Optional[Dict[str, TTableHintTemplate[Any]]]


NATURAL_CALLABLES = ["incremental", "validator", "original_columns"]


def table_schema_to_hints(table: TTableSchema) -> TResourceHints:
    """Converts table schema into resource hints in place. Does not attempt to extract primary keys,
    additional table properties etc. into respective TResourceHints fields. Suitable only
    to be used for a result of utils.new_table.
    """
    template: TResourceHints = table  # type: ignore[assignment]
    # parent and name are different in table schema vs. resource hints so we need to rename
    template["table_name"] = table.pop("name")
    if "parent" in table:
        template["parent_table_name"] = table.pop("parent")
    # always remove resource
    table.pop("resource", None)
    return template


def make_nested_hints(**hints: Unpack[TResourceNestedHints]) -> TResourceNestedHints:
    return make_hints(**hints)


def make_hints(
    table_name: Optional[TTableHintTemplate[str]] = None,
    parent_table_name: Optional[TTableHintTemplate[str]] = None,
    write_disposition: Optional[TTableHintTemplate[TWriteDispositionConfig]] = None,
    columns: Optional[TTableHintTemplate[TAnySchemaColumns]] = None,
    primary_key: Optional[TTableHintTemplate[TColumnNames]] = None,
    merge_key: Optional[TTableHintTemplate[TColumnNames]] = None,
    schema_contract: Optional[TTableHintTemplate[TSchemaContract]] = None,
    table_format: Optional[TTableHintTemplate[TTableFormat]] = None,
    file_format: Optional[TTableHintTemplate[TFileFormat]] = None,
    additional_table_hints: Optional[Dict[str, TTableHintTemplate[Any]]] = None,
    references: Optional[TTableHintTemplate[TTableReferenceParam]] = None,
    incremental: Optional[TIncrementalConfig] = None,
    nested_hints: Optional[TTableHintTemplate[Dict[TTableNames, TResourceNestedHints]]] = None,
) -> TResourceHints:
    """A convenience function to create resource hints. Accepts both static and dynamic hints based on data.

    This method accepts the same table hints arguments as `dlt.resource` decorator.
    """

    validator, schema_contract = create_item_validator(columns, schema_contract)
    # create a table schema template where hints can be functions taking TDataItem
    new_template = table_schema_to_hints(
        new_table(
            table_name,  # type: ignore
            parent_table_name,  # type: ignore
            write_disposition=write_disposition,  # type: ignore
            schema_contract=schema_contract,  # type: ignore
            table_format=table_format,  # type: ignore
            file_format=file_format,  # type: ignore
            references=references,  # type: ignore
        )
    )
    if not table_name:
        del new_template["table_name"]
    if not write_disposition and "write_disposition" in new_template:
        new_template.pop("write_disposition")
    # remember original columns and set template columns
    if columns is not None:
        new_template["original_columns"] = columns
        new_template["columns"] = ensure_table_schema_columns_hint(columns)

    if primary_key is not None:
        new_template["primary_key"] = primary_key
    if merge_key is not None:
        new_template["merge_key"] = merge_key
    if validator:
        new_template["validator"] = validator
    if nested_hints is not None:
        new_template["nested_hints"] = nested_hints
    if additional_table_hints is not None:
        new_template["additional_table_hints"] = additional_table_hints
    DltResourceHints.validate_dynamic_hints(new_template)
    if incremental is not None:  # TODO: Validate
        new_template["incremental"] = Incremental.ensure_instance(incremental)
    return new_template


class DltResourceHints:
    def __init__(self, table_schema_template: Optional[TResourceHints] = None):
        self.__qualname__ = self.__name__ = self.name
        self._table_name_hint_fun: Optional[TFunHintTemplate[str]] = None
        self._table_has_other_dynamic_hints: bool = False
        self._hints: Optional[TResourceHints] = None
        """Hints for the resource"""
        self._hints_variants: Dict[str, TResourceHints] = {}
        """Hints for tables emitted from resources"""
        if table_schema_template:
            self._set_hints(table_schema_template)

    @property
    def name(self) -> str:
        pass

    @property
    def table_name(self) -> TTableHintTemplate[str]:
        """Get table name to which resource loads data. May return a callable."""
        if self._table_name_hint_fun:
            return self._table_name_hint_fun
        # get table name or default name
        return self._hints.get("table_name") or self.name if self._hints else self.name

    @table_name.setter
    def table_name(self, value: TTableHintTemplate[str]) -> None:
        self.apply_hints(table_name=value)

    @property
    def has_dynamic_table_name(self) -> bool:
        """Tells the extractor whether computed table name may change based on individual data items"""
        return self._table_name_hint_fun is not None

    @property
    def has_other_dynamic_hints(self) -> bool:
        """Tells the extractor whether computed hints may change based on individual data items"""
        return self._table_has_other_dynamic_hints

    @property
    def write_disposition(self) -> TTableHintTemplate[TWriteDispositionConfig]:
        value = (self._hints or {}).get("write_disposition")
        return value if value is not None else DEFAULT_WRITE_DISPOSITION

    @write_disposition.setter
    def write_disposition(self, value: TTableHintTemplate[TWriteDispositionConfig]) -> None:
        self.apply_hints(write_disposition=value)

    @property
    def write_disposition_shorthand(self) -> Optional[TWriteDisposition]:
        """Write disposition shorthand, `None` when the hint is dynamic (callable)."""
        return DltResourceHints._write_disposition_shorthand(self.write_disposition)

    @staticmethod
    def _write_disposition_shorthand(
        write_disposition: Optional[TTableHintTemplate[TWriteDispositionConfig]],
    ) -> Optional[TWriteDisposition]:
        if write_disposition is None or callable(write_disposition):
            return None
        if isinstance(write_disposition, dict):
            return write_disposition["disposition"]
        return write_disposition

    @property
    def columns(self) -> TTableHintTemplate[TTableSchemaColumns]:
        """Gets columns' schema that can be modified in place"""
        return None if self._hints is None else self._hints.get("columns")  # type: ignore[return-value]

    @property
    def nested_hints(self) -> Optional[TTableHintTemplate[Dict[TTableNames, TResourceNestedHints]]]:
        return (
            None
            if self._hints is None or self._hints.get("nested_hints") is None
            else self._hints["nested_hints"]
        )

    @property
    def schema_contract(self) -> Optional[TTableHintTemplate[TSchemaContract]]:
        return None if self._hints is None else self._hints.get("schema_contract")

    @property
    def table_format(self) -> Optional[TTableHintTemplate[TTableFormat]]:
        return None if self._hints is None else self._hints.get("table_format")

    @property
    def parent_table_name(self) -> Optional[TTableHintTemplate[str]]:
        return None if self._hints is None else self._hints.get("parent_table_name")

    def _get_root_table_template(self, meta: Any = None) -> Tuple[TResourceHints, str, str]:
        if isinstance(meta, TableNameMeta):
            # look for variant
            default_table_name = meta.table_name
            root_table_template = self._hints_variants.get(meta.table_name, self._hints)
            variant_name = meta.table_name if meta.table_name in self._hints_variants else None
        else:
            root_table_template = self._hints
            variant_name = None
            default_table_name = self.name
        return root_table_template, variant_name, default_table_name

    def _get_table_resource_name(self, meta: Any = None) -> str:
        """Resource stored with a table computed for `meta`: set by a `with_table_name` mark or
        this resource"""
        if isinstance(meta, TableNameMeta) and meta.resource_name:
            return meta.resource_name
        return self.name

    def compute_table_schema(self, item: TDataItem = None, meta: Any = None) -> TTableSchema:
        """Computes the table schema based on hints and column definitions passed during resource creation.
        `item` parameter is used to resolve table hints based on data.
        `meta` parameter is taken from Pipe and may further specify table name if variant is to be used
        """
        root_table_template, variant_name, default_table_name = self._get_root_table_template(meta)

        if not root_table_template:
            return new_table(default_table_name, resource=self._get_table_resource_name(meta))

        # resolve a copy of a held template
        root_table_template = self._clone_hints(root_table_template)
        # a `with_table_name` mark names the table over the `table_name` hint of the resource
        if isinstance(meta, TableNameMeta) or "table_name" not in root_table_template:
            root_table_template["table_name"] = default_table_name

        # if table template present and has dynamic hints, the data item must be provided.
        if self._table_name_hint_fun and item is None:
            raise DataItemRequiredForDynamicTableHints(self.name, "name")

        # resolve
        resolved_template: TResourceHints = {
            k: self._resolve_hint(k, item, v)
            for k, v in root_table_template.items()
            if k not in NATURAL_CALLABLES
        }  # type: ignore

        if "incremental" in root_table_template:
            incremental = root_table_template["incremental"]
            if isinstance(incremental, Incremental) and incremental is not Incremental.EMPTY:
                resolved_template["incremental"] = incremental

        table_schema = self._hints_to_table_schema(resolved_template)
        if not is_nested_table(table_schema):
            table_schema["resource"] = self._get_table_resource_name(meta)
        if variant_name:
            table_schema["variant_name"] = variant_name
        migrate_complex_types(table_schema, warn=True)
        validate_dict_ignoring_xkeys(
            spec=TTableSchema,
            doc=table_schema,
            path=f"new_table/{self.name}",
        )

        return table_schema

    def get_nested_hints(
        self,
        root_table_name: str,
        naming: NamingConvention,
        item: TDataItem = None,
        meta: Any = None,
    ) -> Iterator[Tuple[str, str, TResourceNestedHints]]:
        # allow for nested hints to be a part of a table variant
        root_table_template, _, _ = self._get_root_table_template(meta)

        # no nested hints if no table template
        if root_table_template is None:
            return

        nested_hints = root_table_template.get("nested_hints")
        if not nested_hints:
            return
        # resolve dynamic hint with actual data item
        nested_hints = self._resolve_hint("nested_hints", item, nested_hints)

        # make sure shorter paths go first
        sorted_items = sorted(
            nested_hints.items(), key=lambda item: len(item[0]) if isinstance(item[0], tuple) else 1
        )
        for sub_path, hints in sorted_items:
            # both str and sequence is supported
            full_path = list(
                map(
                    naming.normalize_table_identifier,
                    (
                        (root_table_name, sub_path)
                        if isinstance(sub_path, str)
                        else (root_table_name, *sub_path)
                    ),
                )
            )
            yield (
                naming.shorten_fragments(*full_path),
                naming.shorten_fragments(*full_path[:-1]),
                hints,
            )

    def get_extra_placeholders(
        self, root_table_name: str, naming: NamingConvention, meta: Any = None
    ) -> Dict[str, Dict[str, Any]]:
        """Returns `extra_placeholders` and the `scd2` `boundary_timestamp` of the merge write
        dispositions of the root table and its nested tables, by table name as in
        `compute_nested_table_schemas`. Skips dynamic hints.
        """
        root_table_template, _, _ = self._get_root_table_template(meta)
        if not root_table_template:
            return {}
        templates: List[Tuple[str, Any]] = [(root_table_name, root_table_template)]
        # only static hints were validated when declared
        if not callable(root_table_template.get("nested_hints")):
            templates.extend(
                (table_name, hints)
                for table_name, _, hints in self.get_nested_hints(
                    root_table_name, naming, meta=meta
                )
            )
        extra_placeholders: Dict[str, Dict[str, Any]] = {}
        for table_name, template in templates:
            write_disposition = template.get("write_disposition")
            if not isinstance(write_disposition, dict):
                continue
            placeholders = dict(write_disposition.get("extra_placeholders") or {})
            if write_disposition.get("strategy") == "scd2" and (
                boundary := write_disposition.get("boundary_timestamp")
            ):
                placeholders["boundary_timestamp"] = boundary
            if placeholders:
                extra_placeholders[table_name] = placeholders
        return extra_placeholders

    def compute_nested_table_schemas(
        self,
        root_table_name: str,
        naming: NamingConvention,
        item: TDataItem = None,
        meta: Any = None,
    ) -> List[TTableSchema]:
        """Compute the table schema based on the current and all nested hints.
        Nested hints are resolved recursively.
        """
        nested_table_schemas = []
        for table_name, parent_table, hints in self.get_nested_hints(
            root_table_name, naming, item, meta
        ):
            nested_table_template = self._clone_hints(hints)

            resolved_template: TResourceHints = {
                k: self._resolve_hint(k, item, v)
                for k, v in nested_table_template.items()
                if k not in NATURAL_CALLABLES
            }  # type: ignore

            nested_table_schema = self._hints_to_table_schema(resolved_template)
            # table_name is not a part of TResourceNestedHints but in the future we may allow those tables
            # to be renamed. that will require a bigger refactor in the relational normalizer
            nested_table_schema["name"] = table_name
            migrate_complex_types(nested_table_schema, warn=True)

            # in very rare cases parent may be explicitly defined for a nested table
            if "parent" not in nested_table_schema and may_be_nested(nested_table_schema):
                # we add default parent linking if table is eligible
                nested_table_schema["parent"] = parent_table

            if not is_nested_table(nested_table_schema):
                nested_table_schema["resource"] = self._get_table_resource_name(meta)
            elif nested_write_disposition := nested_table_schema.get("write_disposition"):
                root_table_template, _, _ = self._get_root_table_template(meta)
                write_disposition = DltResourceHints._write_disposition_shorthand(
                    root_table_template.get("write_disposition")
                )
                # dlt cannot compare a dynamic root disposition here, the load step verifies it
                if write_disposition and nested_write_disposition != write_disposition:
                    raise InconsistentTableTemplate(
                        f"nested table `{table_name}` has `{nested_write_disposition}` write"
                        f" disposition and its root table `{root_table_name}` has"
                        f" `{write_disposition}`. A nested table loads with the write disposition"
                        " of its root table. Set `primary_key` or `merge_key` on the nested table"
                        " to give it its own write disposition."
                    )

            validate_dict_ignoring_xkeys(
                spec=TTableSchema,
                doc=nested_table_schema,
                path=f"new_table/{table_name}",
            )
            nested_table_schemas.append(nested_table_schema)
        # TODO: restore this implicit table creation but initially I'd push it to
        # the user to create intermediate tables
        # NOTE we insert missing parents at the beginning to ensure that `schema.update_table()` is later called
        # in an an order that respect parent-child relationships
        # for table_name in tables_to_create:
        #     # TODO need to clean up the path from args -> hints -> schema
        #     placeholder_table_template = new_table(table_name=table_name)
        #     placeholder_table_schema = self._create_table_schema(placeholder_table_template, self.name)
        #     nested_table_schemas.insert(0, placeholder_table_schema)

        return nested_table_schemas

    def compute_tables(
        self, naming: NamingConvention, item: TDataItem = None, meta: Any = None
    ) -> List[TTableSchema]:
        """Computes normalized root and nested table schemas for this resource.

        Raises `DataItemRequiredForDynamicTableHints` when the table name is dynamic and `item` is
        not provided.
        """
        root_table_schema = self.compute_table_schema(item, meta)
        nested_tables_schema = self.compute_nested_table_schemas(
            root_table_schema["name"], naming, item, meta
        )
        return [
            normalize_table_identifiers(table_schema, naming)
            for table_schema in (root_table_schema, *nested_tables_schema)
        ]

    def apply_hints(
        self,
        table_name: Optional[TTableHintTemplate[str]] = None,
        parent_table_name: Optional[TTableHintTemplate[str]] = None,
        write_disposition: Optional[TTableHintTemplate[TWriteDispositionConfig]] = None,
        columns: Optional[TTableHintTemplate[TAnySchemaColumns]] = None,
        primary_key: Optional[TTableHintTemplate[TColumnNames]] = None,
        merge_key: Optional[TTableHintTemplate[TColumnNames]] = None,
        incremental: Optional[TIncrementalConfig] = None,
        schema_contract: Optional[TTableHintTemplate[TSchemaContract]] = None,
        additional_table_hints: Optional[Dict[str, TTableHintTemplate[Any]]] = None,
        table_format: Optional[TTableHintTemplate[TTableFormat]] = None,
        file_format: Optional[TTableHintTemplate[TFileFormat]] = None,
        references: Optional[TTableHintTemplate[TTableReferenceParam]] = None,
        create_table_variant: bool = False,
        nested_hints: Optional[TTableHintTemplate[Dict[TTableNames, TResourceNestedHints]]] = None,
    ) -> Self:
        """Creates or modifies existing table schema by setting provided hints. Accepts both static and dynamic hints based on data.

        If `create_table_variant` is specified, the `table_name` must be a string and hints will be used to create a separate set of hints
        for a particular `table_name`. Such hints may be retrieved via compute_table_schema(meta=TableNameMeta(table_name)).
        Table variant hints may not contain dynamic hints.

        This method accepts the same table hints arguments as `dlt.resource` decorator with the following additions.
        Skip the argument or pass None to leave the existing hint.
        Pass empty value (for a particular type i.e. "" for a string) to remove a hint.

        Args:
            table_name (TTableHintTemplate[str]): name of the table which resource will generate

            parent_table_name (str, optional): A name of parent table if you want the resource to generate nested table. Please note that if you use merge, you must define `root_key` columns explicitly

            incremental (Incremental, optional): Enables the incremental loading for a resource.

        Please note that for efficient incremental loading, the resource must be aware of the Incremental by accepting it as one if its arguments and then using are to skip already loaded data.
        In non-aware resources, `dlt` will filter out the loaded values, however, the resource will yield all the values again.

        Returns: self for chaining
        """
        if create_table_variant:
            if not isinstance(table_name, str):
                raise ValueError(
                    "Please provide `str` table name if you want to create a table variant of hints"
                )
            # select hints variant
            t = self._hints_variants.get(table_name, None)
            if t is None:
                # use resource hints as starting point
                if self._hints:
                    t = self._clone_hints(self._hints)
                    # but remove callables
                    t = {n: h for n, h in t.items() if not callable(h)}  # type: ignore[assignment]
        else:
            t = self._hints

        if t is None:
            # if there is no template yet, create and set a new one.
            default_wd = None if parent_table_name else DEFAULT_WRITE_DISPOSITION
            t = make_hints(
                table_name=table_name,
                parent_table_name=parent_table_name,
                write_disposition=write_disposition or default_wd,
                columns=columns,
                primary_key=primary_key,
                merge_key=merge_key,
                schema_contract=schema_contract,
                table_format=table_format,
                file_format=file_format,
                references=references,
                nested_hints=nested_hints,
            )
        else:
            t = self._clone_hints(t)
            if table_name is not None:
                if table_name:
                    t["table_name"] = table_name
                else:
                    t.pop("table_name", None)
            if parent_table_name is not None:
                if parent_table_name:
                    t["parent_table_name"] = parent_table_name
                else:
                    t.pop("parent_table_name", None)
            if write_disposition:
                t["write_disposition"] = write_disposition
            if columns is not None:
                # keep original columns: i.e. in case it is a Pydantic model.
                t["original_columns"] = columns
                # if callable then override existing
                if callable(columns) or callable(t["columns"]):
                    t["columns"] = ensure_table_schema_columns_hint(columns)
                elif columns:
                    # normalize columns
                    columns = ensure_table_schema_columns(columns)
                    # this updates all columns with defaults
                    assert isinstance(t["columns"], dict)
                    t["columns"] = merge_columns(t["columns"], columns)
                else:
                    # set to empty columns
                    t["columns"] = ensure_table_schema_columns(columns)
            if primary_key is not None:
                if not primary_key:
                    DltResourceHints._clear_key_hint_in_template(
                        "primary_key", t.get("primary_key"), t
                    )
                t["primary_key"] = primary_key
            if merge_key is not None:
                if not merge_key:
                    DltResourceHints._clear_key_hint_in_template("merge_key", t.get("merge_key"), t)
                t["merge_key"] = merge_key
            if schema_contract is not None:
                if schema_contract:
                    t["schema_contract"] = schema_contract
                else:
                    t.pop("schema_contract", None)
            if additional_table_hints is not None:
                if additional_table_hints:
                    if t.get("additional_table_hints") is not None:
                        for k, v in additional_table_hints.items():
                            t["additional_table_hints"][k] = v
                    else:
                        t["additional_table_hints"] = additional_table_hints
                else:
                    t.pop("additional_table_hints", None)

            # recreate validator if column definition or contract changed
            if schema_contract is not None or columns is not None:
                t["validator"], schema_contract = create_item_validator(
                    t.get("original_columns"), t.get("schema_contract")
                )
            if schema_contract is not None:
                t["schema_contract"] = schema_contract
            if table_format is not None:
                if table_format:
                    t["table_format"] = table_format
                else:
                    t.pop("table_format", None)
            if file_format is not None:
                if file_format:
                    t["file_format"] = file_format
                else:
                    t.pop("file_format", None)
            if references is not None:
                if callable(references) or callable(t.get("references")):
                    t["references"] = references
                else:
                    # Replace existing refs for same table
                    new_references = t.get("references") or []
                    ref_dict = {r["referenced_table"]: r for r in new_references}  # type: ignore[union-attr]
                    for ref in references:
                        ref_dict[ref["referenced_table"]] = ref
                    t["references"] = list(ref_dict.values())
            # NOTE: here we just replace nested hints fully (or drop them). what we could do instead
            #   is to re-use the code above (ie special handling of references or columns) for each nested hint
            #   for now we are good
            if nested_hints is not None:
                if nested_hints:
                    t["nested_hints"] = nested_hints
                else:
                    t.pop("nested_hints", None)

        # set properties that can't be passed to make_hints
        if incremental is not None:
            t["incremental"] = Incremental.ensure_instance(incremental)

        self._set_hints(t, create_table_variant)
        return self

    def _set_hints(
        self, hints_template: TResourceHints, create_table_variant: bool = False
    ) -> None:
        DltResourceHints.validate_dynamic_hints(hints_template)
        DltResourceHints.validate_write_disposition_hint(hints_template)
        nested_hints = hints_template.get("nested_hints")
        if isinstance(nested_hints, dict):
            # nested tables use the placeholder values of the root table
            root_wd = hints_template.get("write_disposition")
            root_placeholders = (
                list(cast(Dict[str, Any], root_wd).get("extra_placeholders") or {})
                if isinstance(root_wd, dict)
                else []
            )
            for nested_hint in nested_hints.values():
                DltResourceHints.validate_write_disposition_hint(
                    cast(TResourceHints, nested_hint), inherited_placeholders=root_placeholders
                )
        DltResourceHints.validate_reference_hint(hints_template)
        if create_table_variant:
            # for table variants, table name must be a str
            table_name: str = hints_template["table_name"]  # type: ignore[assignment]
            # incremental cannot be specified in variant
            if hints_template.get("incremental"):
                raise InconsistentTableTemplate(
                    f"You can specify `incremental` only for the resource `{self.name}` hints, not"
                    f" in table `{table_name}` variant-"
                )
            if hints_template.get("validator"):
                logger.warning(
                    f"A data item validator was created from column schema in `{self.name}` for a"
                    f" table `{table_name}` variant. Currently such validator is ignored."
                )
            # dynamic hints will be ignored
            for name, hint in hints_template.items():
                if callable(hint) and name not in NATURAL_CALLABLES:
                    raise InconsistentTableTemplate(
                        f"Table `{table_name}` variant hint is resource `{self.name}` can't have"
                        f" dynamic hint but `{name}` does."
                    )
            self._hints_variants[table_name] = hints_template
        else:
            # if "name" is callable in the template, then the table schema requires data item to be inferred.
            name_hint = hints_template.get("table_name")
            self._table_name_hint_fun = name_hint if callable(name_hint) else None
            # check if any other hints in the table template should be inferred from data.
            self._table_has_other_dynamic_hints = any(
                callable(v) for k, v in hints_template.items() if k != "table_name"
            )
            self._hints = hints_template

    def merge_hints(
        self, hints_template: TResourceHints, create_table_variant: bool = False
    ) -> None:
        self.apply_hints(
            table_name=hints_template.get("table_name"),
            parent_table_name=hints_template.get("parent_table_name"),
            write_disposition=hints_template.get("write_disposition"),
            columns=hints_template.get("original_columns"),
            primary_key=hints_template.get("primary_key"),
            merge_key=hints_template.get("merge_key"),
            incremental=hints_template.get("incremental"),
            schema_contract=hints_template.get("schema_contract"),
            table_format=hints_template.get("table_format"),
            file_format=hints_template.get("file_format"),
            additional_table_hints=hints_template.get("additional_table_hints"),
            references=hints_template.get("references"),
            create_table_variant=create_table_variant,
            nested_hints=hints_template.get("nested_hints"),
        )

    @staticmethod
    def _clone_hints(hints_template: TAny) -> TAny:
        if hints_template is None:
            return None
        # creates a deep copy of dict structure without actually copying the objects
        return clone_dict_nested(hints_template)

    def _resolve_hint(
        self, hint_name: str, item: TDataItem, hint: TTableHintTemplate[TAny]
    ) -> TAny:
        """Calls each dynamic hint passing a data item"""
        if callable(hint):
            if item is None:
                raise DataItemRequiredForDynamicTableHints(self.name, hint_name)
            return hint(item)  # type: ignore[no-any-return]
        return hint

    @staticmethod
    def _merge_key(hint: TColumnProp, keys: TColumnNames, partial: TPartialTableSchema) -> None:
        if not keys:
            for column in partial["columns"].values():
                if column.get(hint):
                    column[hint] = False
            return
        remove_compound_props(partial["columns"], {hint})
        if isinstance(keys, str):
            keys = [keys]
        for key in keys:
            if key in partial["columns"]:
                # set nullable to False if not set
                nullable = partial["columns"][key].get("nullable", False)
                merge_column(partial["columns"][key], {hint: True, "nullable": nullable})  # type: ignore
            else:
                partial["columns"][key] = new_column(key, nullable=False)
                partial["columns"][key][hint] = True

    @staticmethod
    def _clear_key_hint_in_template(
        hint: TColumnProp,
        keys: Optional[TTableHintTemplate[TColumnNames]],
        template: TResourceHints,
    ) -> None:
        if callable(keys) or not keys:
            return
        if isinstance(keys, str):
            keys = [keys]
        columns_hint = template.get("columns")
        if callable(columns_hint) or columns_hint is None:
            columns: TTableSchemaColumns = {}
            template["columns"] = columns
        else:
            columns = cast(TTableSchemaColumns, columns_hint)
        for key in keys:
            column = columns.get(key) or new_column(key)
            column[hint] = False
            columns[key] = column

    @staticmethod
    def _merge_keys(dict_: TResourceHints) -> None:
        """Applies primary_key and merge_key hints to columns. Table-level hints override column-level settings."""

        if "primary_key" in dict_:
            DltResourceHints._merge_key("primary_key", dict_.pop("primary_key"), dict_)  # type: ignore
        if "merge_key" in dict_:
            DltResourceHints._merge_key("merge_key", dict_.pop("merge_key"), dict_)  # type: ignore

    @staticmethod
    def _merge_write_disposition_dict(dict_: Dict[str, Any]) -> None:
        """Merges write disposition dictionary into write disposition shorthand and x-hints in place."""

        write_disposition = dict_["write_disposition"]["disposition"]
        if write_disposition == "merge":
            DltResourceHints._merge_merge_disposition_dict(dict_)
        # reduce merge disposition from dict to shorthand
        dict_["write_disposition"] = write_disposition

    @staticmethod
    def _merge_merge_disposition_dict(dict_: Dict[str, Any]) -> None:
        """Merges merge disposition dict into x-hints in place."""

        # the keys depend on the strategy, as `TWriteDispositionConfig` defines
        md_dict: Dict[str, Any] = dict_.pop("write_disposition")
        for key, hint in MERGE_DISPOSITION_HINTS.items():
            if value := md_dict.get(key):
                dict_[hint] = value
        merge_strategy = md_dict.get("strategy")
        # the merge compares the row version only if `skip_unchanged_rows` is `True`
        row_version = md_dict.get("row_version_column_name")
        if merge_strategy != "scd2" and row_version and md_dict.get("skip_unchanged_rows"):
            # `upsert` and `cdc` identify records by primary key, so `_dlt_id` keeps its hints
            dict_["columns"][row_version] = {
                **dict_["columns"].get(row_version, {}),
                "name": row_version,
                "nullable": False,
                "x-row-version": True,
            }

        if merge_strategy == "scd2":
            # the load package holds `boundary_timestamp`, so the schema does not change per load
            if md_dict.get("validity_column_names") is None:
                from_, to = DEFAULT_VALIDITY_COLUMN_NAMES
            else:
                from_, to = md_dict["validity_column_names"]
            dict_["columns"][from_] = {
                "name": from_,
                "data_type": "timestamp",
                "nullable": True,  # validity columns are empty when first loaded into staging table
                "x-valid-from": True,
            }
            dict_["columns"][to] = {
                "name": to,
                "data_type": "timestamp",
                "nullable": True,
                "x-valid-to": True,
                "x-active-record-timestamp": md_dict.get("active_record_timestamp"),
            }
            # unique constraint is dropped for C_DLT_ID when used to store
            # SCD2 row hash (only applies to root table)
            hash_ = md_dict.get("row_version_column_name", C_DLT_ID)
            is_version = md_dict.get("row_version_type") == "version"
            # hints are additive, so `None` resets the options of a previous load
            dict_["x-scd2-row-version-type"] = "version" if is_version else None
            for key in ("honor_hard_delete", "deduplicated"):
                dict_[MERGE_DISPOSITION_HINTS[key]] = False if md_dict.get(key) is False else None
            remove_compound_props(dict_["columns"], {"x-row-version"})
            dict_["columns"][hash_] = {
                # `row-hash` always ignored the other hints of the column
                **(dict_["columns"].get(hash_, {}) if is_version else {}),
                "name": hash_,
                "nullable": False,
                "x-row-version": True,
                # duplicate value in row hash column is possible in case
                # of insert-delete-reinsert pattern
                "unique": False,
                # nested tables refer to `_dlt_id` also when it holds the row hash
                "row_key": hash_ == C_DLT_ID,
            }

    @staticmethod
    def _merge_incremental_column_hint(dict_: Dict[str, Any]) -> None:
        incremental = dict_.pop("incremental")
        if incremental is None:
            return
        col_name = incremental.get_cursor_column_name()
        if not col_name:
            # cursor cannot resolve to a single column, no hint added
            return
        incremental_col = dict_["columns"].get(col_name)
        if not incremental_col:
            incremental_col = {"name": col_name}

        incremental_col["incremental"] = True
        dict_["columns"][col_name] = incremental_col

    @staticmethod
    def _hints_to_table_schema(resolved_hints: TResourceHints) -> TTableSchema:
        """Creates table schema from resource hints in place. Resource hints must be resolved
        (cannot contain callables).
        """
        resolved_hints.pop("nested_hints", None)
        resolved_hints["columns"] = resolved_hints.get("columns", {})
        DltResourceHints._merge_keys(resolved_hints)
        if "write_disposition" in resolved_hints:
            if isinstance(resolved_hints["write_disposition"], str):
                resolved_hints["write_disposition"] = {
                    "disposition": resolved_hints["write_disposition"]
                }  # wrap in dict
            DltResourceHints._merge_write_disposition_dict(resolved_hints)  # type: ignore[arg-type]
        if "incremental" in resolved_hints:
            DltResourceHints._merge_incremental_column_hint(resolved_hints)  # type: ignore[arg-type]
        table = cast(TTableSchema, resolved_hints)
        # rename two props that differ
        if "table_name" in resolved_hints:
            table["name"] = resolved_hints.pop("table_name")  # type: ignore[typeddict-item]
        if "parent_table_name" in resolved_hints:
            table["parent"] = resolved_hints.pop("parent_table_name")  # type: ignore[typeddict-item]
        # apply table hints
        if additional_table_hints := resolved_hints.get("additional_table_hints"):
            for k, v in additional_table_hints.items():
                table[k] = v  # type: ignore[literal-required]
        resolved_hints.pop("additional_table_hints", None)
        return table

    @staticmethod
    def validate_dynamic_hints(template: TResourceHints) -> None:
        table_name = template.get("table_name")
        # if any of the hints is a function, then name must be as well.
        if any(
            callable(v) for k, v in template.items() if k not in ["table_name", *NATURAL_CALLABLES]
        ) and not callable(table_name):
            raise InconsistentTableTemplate(
                f"Table name `{table_name}` must be a function if any other table hint is a"
                " function"
            )

    @staticmethod
    def validate_write_disposition_hint(
        template: TResourceHints, *, inherited_placeholders: Sequence[str] = ()
    ) -> None:
        """Validates the merge options of `template`. Merge conditions may also use
        `inherited_placeholders`, ie. the root `extra_placeholders` in nested hints."""
        wd = template.get("write_disposition")
        if (
            isinstance(wd, dict)
            and "exclude_resource_state" in wd
            and wd["disposition"] != "replace"
        ):
            raise ValueError(
                "dlt supports `exclude_resource_state` only with the `replace` write disposition."
            )
        if isinstance(wd, dict) and wd["disposition"] == "merge":
            # the keys depend on the strategy, as `TWriteDispositionConfig` defines
            md = cast(Dict[str, Any], wd)
            strategy = md.get("strategy")
            if "strategy" in md and strategy not in MERGE_STRATEGIES:
                raise ValueErrorWithKnownValues(
                    "write_disposition['strategy']", strategy, MERGE_STRATEGIES
                )

            extra_placeholders = md.get("extra_placeholders") or {}
            if not isinstance(extra_placeholders, dict):
                raise ValueError(
                    "`write_disposition['extra_placeholders']` must be a dict of placeholder names"
                    f" and values, not `{type(extra_placeholders).__name__}`."
                )
            reserved = (*MERGE_CONDITION_PLACEHOLDERS, *MERGE_CONDITION_VALUE_PLACEHOLDERS)
            if clashing := sorted(set(extra_placeholders).intersection(reserved)):
                raise ValueError(
                    "`write_disposition['extra_placeholders']` redefines the placeholders"
                    f" {', '.join('`' + name + '`' for name in clashing)}. dlt fills them. Rename"
                    " these placeholders."
                )
            # merge conditions are the only consumers of `extra_placeholders`
            if (
                extra_placeholders
                and strategy
                and strategy not in MERGE_STRATEGY_OPTIONS["source_filter"]
            ):
                raise ValueError(
                    "dlt supports `extra_placeholders` only with the `delete-insert`, `scd2`,"
                    f" `upsert`, `cdc` merge strategies, not with `{strategy}`. Use one of these"
                    " strategies or remove `extra_placeholders`."
                )
            placeholders = [*reserved, *extra_placeholders, *inherited_placeholders]
            for hint_name in ("source_filter", "destination_scope"):
                if filter_ := md.get(hint_name):
                    validate_merge_condition(hint_name, cast(str, filter_), placeholders)
            for option, strategies in MERGE_STRATEGY_OPTIONS.items():
                # the destination checks the options of its default strategy, which is never `scd2`
                if strategy in strategies or (not strategy and strategies != ("scd2",)):
                    continue
                # `honor_hard_delete` defaults to `True`, so `False` is also an explicit value
                if md.get(option) or (option == "honor_hard_delete" and md.get(option) is False):
                    supported = ", ".join(f"`{s}`" for s in strategies)
                    raise ValueError(
                        f"dlt supports `{option}` only with the {supported} merge"
                        f" {'strategies' if len(strategies) > 1 else 'strategy'}, not with"
                        f" `{strategy or 'default'}`. Change the strategy or remove `{option}`."
                    )
            # `scd2` always uses the row version, the others only with `skip_unchanged_rows`
            if (
                strategy != "scd2"
                and md.get("row_version_column_name")
                and not md.get("skip_unchanged_rows")
            ):
                logger.warning(
                    f"dlt ignores `row_version_column_name` with the `{strategy or 'default'}`"
                    " merge strategy, because `skip_unchanged_rows` is not `True`. To compare the"
                    " row version, set `skip_unchanged_rows` to `True`."
                )

            if strategy == "scd2":
                row_version_type = md.get("row_version_type")
                if row_version_type and row_version_type not in SCD2_ROW_VERSION_TYPES:
                    raise ValueErrorWithKnownValues(
                        "write_disposition['row_version_type']",
                        row_version_type,
                        SCD2_ROW_VERSION_TYPES,
                    )
                if row_version_type == "version" and not md.get("row_version_column_name"):
                    raise ValueError(
                        "`row_version_type` `version` needs `row_version_column_name`. Set"
                        " `row_version_column_name` to the column that changes when a record"
                        " changes."
                    )
                for ts in ("active_record_timestamp", "boundary_timestamp"):
                    if (
                        ts == "active_record_timestamp"
                        and md.get("active_record_timestamp") is None
                    ):
                        continue  # None is allowed for active_record_timestamp
                    if ts in md:
                        if md[ts] is None:
                            continue
                        try:
                            ensure_datetime(md[ts])
                        except Exception:
                            raise ValueError(f"could not parse `{ts}` value `{md[ts]}`")

    @staticmethod
    def validate_reference_hint(template: TResourceHints) -> None:
        ref = template.get("reference")
        if ref is None:
            return
        if not isinstance(ref, Sequence):
            raise ValueError("Reference hint must be a sequence of table references.")
        for r in ref:
            if not isinstance(r, Mapping):
                raise ValueError("Table reference must be a dictionary.")
            columns = r.get("columns")
            referenced_columns = r.get("referenced_columns")
            table = r.get("referenced_table")
            if not table:
                raise ValueError("Referenced table must be specified.")
            if not columns or not referenced_columns:
                raise ValueError("Both columns and referenced_columns must be specified.")
            if len(columns) != len(referenced_columns):
                raise ValueError("Columns and referenced_columns must have the same length.")
