from typing import Dict, Optional

from dlt.common.schema.typing import (
    TAnySchemaColumns,
    TFileFormat,
    TSchemaContract,
    TTableFormat,
    TTableReferenceParam,
    TWriteDispositionConfig,
)
from dlt.common.typing import TColumnNames, TTableHintTemplate, TTableNames, TypedDict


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
