from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.normalize.normalize import Normalize

_LAZY_NAMES: TLazyNames = {
    "Normalize": ("dlt.normalize.normalize", "Normalize"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)

__all__ = ["Normalize"]
