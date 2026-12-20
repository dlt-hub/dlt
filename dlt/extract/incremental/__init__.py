from typing import TYPE_CHECKING

from dlt.common.incremental.typing import IncrementalColumnState, LastValueFunc, TCursorValue
from dlt.common.utils import TLazyNames, make_lazy_getattr
from dlt.extract.exceptions import IncrementalUnboundError
from dlt.extract.incremental.exceptions import (
    IncrementalCursorPathMissing,
    IncrementalPrimaryKeyMissing,
)

if TYPE_CHECKING:
    from dlt.extract.incremental.incremental import (
        ARGS_WITH_DEFAULTS,
        Incremental,
        IncrementalCustomMetrics,
        IncrementalMetricsRow,
        IncrementalResourceWrapper,
        TIncrementalConfig,
        incremental_config_to_instance,
    )

_LAZY_NAMES: TLazyNames = {
    "ARGS_WITH_DEFAULTS": ("dlt.extract.incremental.incremental", "ARGS_WITH_DEFAULTS"),
    "Incremental": ("dlt.extract.incremental.incremental", "Incremental"),
    "IncrementalCustomMetrics": (
        "dlt.extract.incremental.incremental",
        "IncrementalCustomMetrics",
    ),
    "IncrementalMetricsRow": ("dlt.extract.incremental.incremental", "IncrementalMetricsRow"),
    "IncrementalResourceWrapper": (
        "dlt.extract.incremental.incremental",
        "IncrementalResourceWrapper",
    ),
    "TIncrementalConfig": ("dlt.extract.incremental.incremental", "TIncrementalConfig"),
    "incremental_config_to_instance": (
        "dlt.extract.incremental.incremental",
        "incremental_config_to_instance",
    ),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(
        __name__, _LAZY_NAMES, moved_to="dlt.extract.incremental.incremental"
    )

__all__ = [
    "ARGS_WITH_DEFAULTS",
    "Incremental",
    "IncrementalCustomMetrics",
    "IncrementalMetricsRow",
    "IncrementalResourceWrapper",
    "IncrementalColumnState",
    "IncrementalCursorPathMissing",
    "IncrementalPrimaryKeyMissing",
    "IncrementalUnboundError",
    "TIncrementalConfig",
    "LastValueFunc",
    "TCursorValue",
    "incremental_config_to_instance",
]
