from typing import TYPE_CHECKING

from dlt.common.utils import make_lazy_getattr

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, {})
