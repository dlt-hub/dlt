from typing import TYPE_CHECKING

from dlt.common.normalizers.typing import TJSONNormalizer, TNormalizersConfig
from dlt.common.normalizers.naming import NamingConvention
from dlt.common.utils import make_lazy_getattr


__all__ = [
    "NamingConvention",
    "TJSONNormalizer",
    "TNormalizersConfig",
]

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, {})
