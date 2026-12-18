from typing import TYPE_CHECKING

from dlt.common.schema.typing import (
    TSchemaContractDict,
    TSchemaUpdate,
    TSchemaTables,
    TTableSchema,
    TStoredSchema,
    TTableSchemaColumns,
    TColumnHint,
    TColumnSchema,
    TColumnSchemaBase,
)
from dlt.common.schema.typing import COLUMN_HINTS
from dlt.common.schema.exceptions import DataValidationError
from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.schema.schema import Schema, DEFAULT_SCHEMA_CONTRACT_MODE
    from dlt.common.schema.utils import verify_schema_hash

# `schema` and `utils` load the configuration system and yaml, import them only when used
_LAZY_NAMES: TLazyNames = {
    "Schema": ("dlt.common.schema.schema", "Schema"),
    "DEFAULT_SCHEMA_CONTRACT_MODE": ("dlt.common.schema.schema", "DEFAULT_SCHEMA_CONTRACT_MODE"),
    "verify_schema_hash": ("dlt.common.schema.utils", "verify_schema_hash"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


__all__ = [
    "TSchemaUpdate",
    "TSchemaTables",
    "TTableSchema",
    "TStoredSchema",
    "TTableSchemaColumns",
    "TColumnHint",
    "TColumnSchema",
    "TColumnSchemaBase",
    "COLUMN_HINTS",
    "Schema",
    "verify_schema_hash",
    "TSchemaContractDict",
    "DEFAULT_SCHEMA_CONTRACT_MODE",
    "DataValidationError",
]
