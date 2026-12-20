from typing import TYPE_CHECKING

from dlt.common.runners.typing import TRunMetrics
from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.runners.pool_runner import run_pool, create_thread_pool, NullExecutor
    from dlt.common.runners.runnable import Runnable, workermethod, TExecutor
    from dlt.common.runners.venv import Venv, VenvNotFound

_LAZY_NAMES: TLazyNames = {
    "run_pool": ("dlt.common.runners.pool_runner", "run_pool"),
    "create_thread_pool": ("dlt.common.runners.pool_runner", "create_thread_pool"),
    "NullExecutor": ("dlt.common.runners.pool_runner", "NullExecutor"),
    "Runnable": ("dlt.common.runners.runnable", "Runnable"),
    "workermethod": ("dlt.common.runners.runnable", "workermethod"),
    "TExecutor": ("dlt.common.runners.runnable", "TExecutor"),
    "Venv": ("dlt.common.runners.venv", "Venv"),
    "VenvNotFound": ("dlt.common.runners.venv", "VenvNotFound"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


__all__ = [
    "run_pool",
    "create_thread_pool",
    "NullExecutor",
    "Runnable",
    "workermethod",
    "TExecutor",
    "TRunMetrics",
    "Venv",
    "VenvNotFound",
]
