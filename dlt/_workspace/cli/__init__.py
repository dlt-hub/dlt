from typing import TYPE_CHECKING

from dlt._workspace.cli.exceptions import CliCommandException
from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.configuration.plugins import SupportsCliCommand

_LAZY_NAMES: TLazyNames = {
    "SupportsCliCommand": ("dlt.common.configuration.plugins", "SupportsCliCommand"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)

DEFAULT_VERIFIED_SOURCES_REPO = "https://github.com/dlt-hub/verified-sources.git"


__all__ = [
    "SupportsCliCommand",
    "CliCommandException",
    "DEFAULT_VERIFIED_SOURCES_REPO",
]
