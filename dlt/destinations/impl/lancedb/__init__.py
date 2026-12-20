from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.destinations.impl.lancedb.lancedb_adapter import lancedb_adapter

_LAZY_NAMES: TLazyNames = {
    "lancedb_adapter": ("dlt.destinations.impl.lancedb.lancedb_adapter", "lancedb_adapter"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)
