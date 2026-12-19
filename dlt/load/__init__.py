from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.load.load import Load

_LAZY_NAMES: TLazyNames = {
    "Load": ("dlt.load.load", "Load"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)

__all__ = ["Load"]
