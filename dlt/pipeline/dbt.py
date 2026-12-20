"""Moved to `dlt.helpers.dbt.pipeline`. Use `dlt.dbt`."""

from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.helpers.dbt.pipeline import (
        get_venv,
        package,
    )

_LAZY_NAMES: TLazyNames = {
    "get_venv": ("dlt.helpers.dbt.pipeline", "get_venv"),
    "package": ("dlt.helpers.dbt.pipeline", "package"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(
        __name__, _LAZY_NAMES, moved_to="dlt.helpers.dbt.pipeline"
    )
