import threading as _threading
from typing import TYPE_CHECKING as _TYPE_CHECKING

from dlt.common import logger
from dlt.common.arithmetics import Decimal
from dlt.common.wei import Wei
from dlt.common.pendulum import pendulum
from dlt.common.json import json
from dlt.common.runtime.signals import sleep
from dlt.common.utils import make_lazy_getattr as _make_lazy_getattr

IMPORT_THREAD_ID = _threading.get_ident()
"""The thread that imported dlt, the injection container treats it as the main thread"""

__all__ = ["Decimal", "Wei", "pendulum", "json", "sleep", "logger"]

if not _TYPE_CHECKING:
    __getattr__, __dir__ = _make_lazy_getattr(__name__, {})
