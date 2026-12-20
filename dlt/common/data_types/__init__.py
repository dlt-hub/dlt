from typing import TYPE_CHECKING

from dlt.common.data_types.typing import TDataType, DATA_TYPES
from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.data_types.type_helpers import coerce_value, py_type_to_sc_type

_LAZY_NAMES: TLazyNames = {
    "coerce_value": ("dlt.common.data_types.type_helpers", "coerce_value"),
    "py_type_to_sc_type": ("dlt.common.data_types.type_helpers", "py_type_to_sc_type"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)

__all__ = ["coerce_value", "py_type_to_sc_type", "TDataType", "DATA_TYPES"]
