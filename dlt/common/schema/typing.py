from typing import (
    Any,
    Callable,
    Dict,
    List,
    Literal,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
    Type,
    NewType,
    TYPE_CHECKING,
    Union,
)

from dlt.common.data_types import TDataType
from dlt.common.normalizers.typing import TNormalizersConfig
from dlt.common.typing import (
    TSortOrder,
    TAnyDateTime,
    TLoaderFileFormat,
    TColumnNames,
    TypedDict,
    get_args,
    NotRequired,
)

if TYPE_CHECKING:
    from pydantic import BaseModel as _PydanticBaseModel
else:
    _PydanticBaseModel = Any


# current version of schema engine
SCHEMA_ENGINE_VERSION = 11

# dlt tables
VERSION_TABLE_NAME = "_dlt_version"
LOADS_TABLE_NAME = "_dlt_loads"
PIPELINE_STATE_TABLE_NAME = "_dlt_pipeline_state"
DLT_NAME_PREFIX = "_dlt"

# default dlt columns
C_DLT_ID = "_dlt_id"
"""unique id of current row"""
C_DLT_LOAD_ID = "_dlt_load_id"
"""load id to identify records loaded in a single load package"""
# NOTE C_DLT_LOAD_ID != C_DLT_LOADS_TABLE_LOAD_ID but they refer to the exact same entity / value.
# They differ for backwards compatibility reasons
# TODO add schema migration to use `_dlt_load_id` in `_dlt_loads` table
C_DLT_LOADS_TABLE_LOAD_ID = "load_id"
"""load id column in the table {LOADS_TABLE_NAME}. Meant to be joined with {C_DLT_LOAD_ID} of data tables"""
C_CHILD_PARENT_REF_LABEL = "_dlt_parent"
"""Label of the implicit `TTableReference` between a child table and its parent table"""
C_DESCENDANT_ROOT_REF_LABEL = "_dlt_root"
"""Label of the implicit `TTableReference` between a descendant table and its root table"""
C_ROOT_LOAD_REF_LABEL = "_dlt_load"
"""Label of the implicit `TTableReference` between a root table and the _dlt_loads table"""
C_VERSION_SCHEMA_VERSION_LABEL = "_dlt_schema_version"
"""Label of the implicit TTableReference between {LOAD_TABLE_NAME} and {VERSION_TABLE_NAME} for schema version."""
C_VERSION_SCHEMA_NAME_LABEL = "_dlt_schema_name"
"""Label of the implicit TTableReference between {LOAD_TABLE_NAME} and {VERSION_TABLE_NAME} for schema name."""

TColumnProp = Literal[
    "name",
    # data type
    "data_type",
    "precision",
    "scale",
    "timezone",
    "nullable",
    "variant",
    # hints
    "partition",
    "cluster",
    "primary_key",
    "sort",
    "unique",
    "merge_key",
    "row_key",
    "parent_key",
    "root_key",
    "hard_delete",
    "dedup_sort",
]
"""All known properties of the column, including name, data type info and hints"""
COLUMN_PROPS: Set[TColumnProp] = set(get_args(TColumnProp))

TColumnHint = Literal[
    "nullable",
    "partition",
    "cluster",
    "primary_key",
    "sort",
    "unique",
    "merge_key",
    "row_key",
    "parent_key",
    "root_key",
    "hard_delete",
    "dedup_sort",
]
"""Known hints of a column"""
COLUMN_HINTS: Set[TColumnHint] = set(get_args(TColumnHint))


class TColumnPropInfo(NamedTuple):
    name: Union[TColumnProp, str]
    defaults: Tuple[Any, ...] = (None,)
    is_hint: bool = False
    compound: bool = False
    type_modifier: bool = False


_ColumnPropInfos = [
    TColumnPropInfo("name"),
    TColumnPropInfo("data_type"),
    TColumnPropInfo("precision", type_modifier=True),
    TColumnPropInfo("scale", type_modifier=True),
    TColumnPropInfo("timezone", (True, None), type_modifier=True),
    TColumnPropInfo("nullable", (True, None)),
    TColumnPropInfo("variant", (False, None)),
    TColumnPropInfo("partition", (False, None), False, True),
    TColumnPropInfo("cluster", (False, None), False, True),
    TColumnPropInfo("primary_key", (False, None), False, True),
    TColumnPropInfo("sort", (False, None)),
    TColumnPropInfo("unique", (False, None)),
    TColumnPropInfo("merge_key", (False, None), False, True),
    TColumnPropInfo("row_key", (False, None)),
    TColumnPropInfo("parent_key", (False, None)),
    TColumnPropInfo("root_key", (False, None)),
    TColumnPropInfo("hard_delete", (False, None)),
    TColumnPropInfo("dedup_sort", (False, None)),
    TColumnPropInfo("incremental", (False, None), False, True),
    # any x- hint with special settings ie. defaults
    TColumnPropInfo("x-active-record-timestamp", (), is_hint=True),  # no default values
    TColumnPropInfo("x-row-version", (False, None), is_hint=True, compound=True),
    TColumnPropInfo("x-nested-type", type_modifier=True),
]

ColumnPropInfos: Dict[Union[TColumnProp, str], TColumnPropInfo] = {
    info.name: info for info in _ColumnPropInfos
}
# verify column props and column hints infos
for hint in COLUMN_HINTS:
    assert hint in COLUMN_PROPS, f"Hint {hint} must be a column prop"

for prop in COLUMN_PROPS:
    assert prop in ColumnPropInfos, f"Column {prop} has no info, please define"
    if prop in COLUMN_HINTS:
        ColumnPropInfos[prop] = ColumnPropInfos[prop]._replace(is_hint=True)

TTableFormat = Literal["iceberg", "delta", "hive", "native"]
TFileFormat = Literal[Literal["preferred"], TLoaderFileFormat]
TTypeDetections = Literal[
    "timestamp", "iso_timestamp", "iso_date", "large_integer", "hexbytes_to_text", "wei_to_double"
]
TTypeDetectionFunc = Callable[[Type[Any], Any], Optional[TDataType]]


class TColumnType(TypedDict, total=False):
    data_type: Optional[TDataType]
    nullable: Optional[bool]
    precision: Optional[int]
    scale: Optional[int]
    timezone: Optional[bool]


# Part of Column containing processing hints added by the normalize stage
TColumnProcessingHints = TypedDict(
    "TColumnProcessingHints",
    {
        "x-normalizer": Optional[Dict[str, Any]],
    },
    total=False,
)


class TColumnSchemaBase(TColumnType, TColumnProcessingHints, total=False):
    """TypedDict that defines basic properties of a column: name, data type and nullable"""

    name: Optional[str]


class TColumnSchema(TColumnSchemaBase, total=False):
    """TypedDict that defines additional column hints"""

    description: Optional[str]
    partition: Optional[bool]
    cluster: Optional[bool]
    unique: Optional[bool]
    sort: Optional[bool]
    primary_key: Optional[bool]
    row_key: Optional[bool]
    parent_key: Optional[bool]
    root_key: Optional[bool]
    merge_key: Optional[bool]
    variant: Optional[bool]
    hard_delete: Optional[bool]
    dedup_sort: Optional[TSortOrder]
    incremental: Optional[bool]


TTableSchemaColumns = Dict[str, TColumnSchema]
"""A mapping from column name to column schema, typically part of a table schema"""


TAnySchemaColumns = Union[
    TTableSchemaColumns, Sequence[TColumnSchema], _PydanticBaseModel, Type[_PydanticBaseModel]
]

TSimpleRegex = NewType("TSimpleRegex", str)
TColumnName = NewType("TColumnName", str)
SIMPLE_REGEX_PREFIX = "re:"

TSchemaEvolutionMode = Literal["evolve", "discard_value", "freeze", "discard_row"]
TSchemaContractEntities = Literal["tables", "columns", "data_type"]


class TSchemaContractDict(TypedDict, total=False):
    """TypedDict defining the schema update settings"""

    tables: Optional[TSchemaEvolutionMode]
    columns: Optional[TSchemaEvolutionMode]
    data_type: Optional[TSchemaEvolutionMode]


TSchemaContract = Union[TSchemaEvolutionMode, TSchemaContractDict]


class TRowFilters(TypedDict, total=True):
    excludes: Optional[List[TSimpleRegex]]
    includes: Optional[List[TSimpleRegex]]


class NormalizerInfo(TypedDict, total=True):
    new_table: bool


# Part of Table containing processing hints added by pipeline stages
TTableProcessingHints = TypedDict(
    "TTableProcessingHints",
    {
        "x-normalizer": Optional[Dict[str, Any]],
        "x-loader": Optional[Dict[str, Any]],
        "x-extractor": Optional[Dict[str, Any]],
    },
    total=False,
)


TWriteDisposition = Literal["skip", "append", "replace", "merge"]
TLoaderMergeStrategy = Literal["delete-insert", "scd2", "upsert", "insert-only", "cdc"]
TLoaderReplaceStrategy = Literal["truncate-and-insert", "insert-from-staging", "staging-optimized"]
TScd2RowVersionType = Literal["row-hash", "version"]
"""What identifies a record version in the `scd2` merge strategy: the row version alone
(`row-hash`) or `primary_key` and the row version (`version`)."""


WRITE_DISPOSITIONS: Sequence[TWriteDisposition] = sorted(get_args(TWriteDisposition))
MERGE_STRATEGIES: Sequence[TLoaderMergeStrategy] = sorted(get_args(TLoaderMergeStrategy))
UPSERT_MERGE_STRATEGIES: Sequence[TLoaderMergeStrategy] = ("upsert", "cdc")
"""Strategies that merge by primary key and share the `upsert` options."""
MERGE_STRATEGY_OPTIONS: Dict[str, Sequence[TLoaderMergeStrategy]] = {
    "source_filter": ("delete-insert", "scd2", "upsert", "cdc"),
    # only strategies that delete or retire absent destination records have a destination scope
    "destination_scope": ("delete-insert", "scd2", "cdc"),
    "skip_unchanged_rows": UPSERT_MERGE_STRATEGIES,
    "row_version_column_name": ("scd2", "upsert", "cdc"),
    "row_version_type": ("scd2",),
    "honor_hard_delete": ("scd2",),
}
"""Merge strategy options and the strategies that support them."""
MERGE_DISPOSITION_HINTS: Dict[str, str] = {
    "strategy": "x-merge-strategy",
    "deduplicated": "x-stage-data-deduplicated",
    "source_filter": "x-merge-source-filter",
    "destination_scope": "x-merge-destination-scope",
    "skip_unchanged_rows": "x-merge-skip-unchanged-rows",
    "row_version_type": "x-scd2-row-version-type",
    "honor_hard_delete": "x-scd2-honor-hard-delete",
}
"""Table hints that store the keys of the merge write disposition dict. The column names in the
dict, like `row_version_column_name`, mark their columns with column hints instead."""
REPLACE_STRATEGIES: Sequence[TLoaderReplaceStrategy] = sorted(get_args(TLoaderReplaceStrategy))

SCD2_ROW_VERSION_TYPES: Sequence[TScd2RowVersionType] = sorted(get_args(TScd2RowVersionType))

DEFAULT_VALIDITY_COLUMN_NAMES = ["_dlt_valid_from", "_dlt_valid_to"]
"""Default values for validity column names used in `scd2` merge strategy."""


class TWriteDispositionDict(TypedDict):
    disposition: TWriteDisposition


class TMergeDispositionDict(TWriteDispositionDict):
    strategy: NotRequired[TLoaderMergeStrategy]
    """The destination picks its default strategy when not set."""


class TReplaceDispositionDict(TWriteDispositionDict):
    exclude_resource_state: NotRequired[bool]
    """If `True`, dlt keeps the resource state, including incremental cursors, when it replaces
    the table. Defaults to `True`, unlike the `replace` shorthand that resets the state."""


class TSourceFilterDict(TypedDict):
    source_filter: NotRequired[str]
    """SQL condition that selects the merge source from the loaded rows. dlt discards the other
    loaded rows."""


class TDestinationScopeDict(TypedDict):
    destination_scope: NotRequired[str]
    """SQL condition that selects the destination rows that the merge can delete or retire."""


class TMergeConditionPlaceholdersDict(TypedDict):
    extra_placeholders: NotRequired[Dict[str, Union[Any, Callable[[Any, str], Any]]]]
    """Values of the merge condition placeholders. A callable gets the resource and table name."""


class TDeleteInsertStrategyDict(
    TWriteDispositionDict, TSourceFilterDict, TDestinationScopeDict, TMergeConditionPlaceholdersDict
):
    strategy: Literal["delete-insert"]
    deduplicated: NotRequired[bool]


class TScd2StrategyDict(
    TWriteDispositionDict, TSourceFilterDict, TDestinationScopeDict, TMergeConditionPlaceholdersDict
):
    strategy: Literal["scd2"]
    validity_column_names: NotRequired[List[str]]
    active_record_timestamp: NotRequired[Optional[TAnyDateTime]]
    """`None` marks active records with `NULL`."""
    boundary_timestamp: NotRequired[Optional[TAnyDateTime]]
    """`None` resets the boundary to the load package creation time."""
    row_version_column_name: NotRequired[str]
    """Column that changes when a record changes. Defaults to the row hash in `_dlt_id`."""
    row_version_type: NotRequired[TScd2RowVersionType]
    """With `version`, dlt finds the record by `primary_key` and retires it when the row version is
    different. With `row-hash`, the row version alone identifies the record, so two records must not
    share it. Defaults to `row-hash`."""
    honor_hard_delete: NotRequired[bool]
    """If `True`, dlt retires records that the `hard_delete` column marks as deleted. If `False`,
    dlt inserts them like other records. Defaults to `True`."""
    deduplicated: NotRequired[bool]
    """If `False`, one load can contain several versions of a record. dlt inserts all of them and
    only the last one is active. `False` needs `row_version_type` `version`. Defaults to `True`."""


class TUpsertOptionsDict(TypedDict):
    skip_unchanged_rows: NotRequired[bool]
    """If `True`, dlt does not update destination records that equal their loaded record.
    Defaults to `False`."""
    row_version_column_name: NotRequired[str]
    """Column that changes when a record changes. With `skip_unchanged_rows`, dlt compares only
    this column to detect changed records."""


class TUpsertStrategyDict(
    TWriteDispositionDict, TSourceFilterDict, TMergeConditionPlaceholdersDict, TUpsertOptionsDict
):
    strategy: Literal["upsert"]


class TCdcStrategyDict(
    TWriteDispositionDict,
    TSourceFilterDict,
    TDestinationScopeDict,
    TMergeConditionPlaceholdersDict,
    TUpsertOptionsDict,
):
    strategy: Literal["cdc"]


TWriteDispositionConfig = Union[
    TWriteDisposition,
    TWriteDispositionDict,
    TReplaceDispositionDict,
    TMergeDispositionDict,
    TScd2StrategyDict,
    TUpsertStrategyDict,
    TCdcStrategyDict,
    TDeleteInsertStrategyDict,
]


TReferenceCardinality = Literal[
    "zero_to_one",
    "one_to_zero",
    "zero_to_many",
    "many_to_zero",
    "one_to_many",
    "many_to_one",
    "one_to_one",
    "many_to_many",
]
"""Represents cardinality between `column` (left) and `referenced_column` (right)

Note that cardinality is not symmetric. For example:
- `Author, 0 to many, Book` an author can have 0 to many book
- `Book, 1 to 1, Author` a book must have exactly 1 author

The statement (Author, 0 to many, Book) doesn't imply (Book, many to 0, Author).
"""


class _TTableReferenceBase(TypedDict, total=False):
    """Describes a reference to another table's columns.
    `columns` corresponds to the `referenced_columns` in the referenced table and their order should match.
    """

    label: Optional[str]
    """Text providing semantic information about the reference.

    For example, the label "liked" describe the relationship between `user` and `post` (user.id, "liked", post.id)
    """

    cardinality: Optional[TReferenceCardinality]
    """Cardinality of the relationship between `table.column` (left) and `referenced_table.referenced_column` (right)."""

    columns: Sequence[str]
    """Name of the column(s) from `table`"""

    referenced_table: str
    """Name of the referenced table"""

    referenced_columns: Sequence[str]
    """Name of the columns(s) from `referenced_table`"""


class TTableReferenceInline(_TTableReferenceBase, TypedDict, total=False):
    table: Optional[str]
    """Name of the table.
    When `TTableReference` is defined on a `TTableSchema` (i.e., "inline reference"), the `table`
    value is determined by `TTableSchema["name"]`
    """


# Keep for backwards compatibility
TTableReference = TTableReferenceInline


# Compared to `TTableReference` or `TInlineTableReference`, `table` is required
class TTableReferenceStandalone(_TTableReferenceBase, TypedDict, total=False):
    table: str
    """Name of the table.
    When `TTableReference` is defined on a `TTableSchema` (i.e., "inline reference"), the `table`
    value is determined by `TTableSchema["name"]`
    """


TTableReferenceParam = Sequence[TTableReference]


class _TTableSchemaBase(TTableProcessingHints, total=False):
    name: Optional[str]
    description: Optional[str]
    schema_contract: Optional[TSchemaContract]
    table_sealed: Optional[bool]
    parent: Optional[str]
    filters: Optional[TRowFilters]
    columns: TTableSchemaColumns
    resource: Optional[str]
    table_format: Optional[TTableFormat]
    file_format: Optional[TFileFormat]
    variant_name: NotRequired[str]


class TTableSchema(_TTableSchemaBase, total=False):
    """TypedDict that defines properties of a table"""

    write_disposition: Optional[TWriteDisposition]
    references: Optional[TTableReferenceParam]


class TPartialTableSchema(TTableSchema):
    pass


TSchemaTables = Dict[str, TTableSchema]
TSchemaUpdate = Dict[str, List[TPartialTableSchema]]
TColumnDefaultHint = Literal["not_null", TColumnHint]
"""Allows using not_null in default hints setting section"""


class TSchemaSettings(TypedDict, total=False):
    schema_contract: Optional[TSchemaContract]
    detections: Optional[List[TTypeDetections]]
    default_hints: Optional[Dict[TColumnDefaultHint, List[TSimpleRegex]]]
    preferred_types: Optional[Dict[TSimpleRegex, TDataType]]


class TStoredSchema(TypedDict, total=False):
    """TypeDict defining the schema representation in storage"""

    version: int
    version_hash: str
    previous_hashes: List[str]
    imported_version_hash: Optional[str]
    engine_version: int
    name: str
    description: Optional[str]
    settings: Optional[TSchemaSettings]
    tables: TSchemaTables
    normalizers: TNormalizersConfig
