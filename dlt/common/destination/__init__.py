from typing import TYPE_CHECKING

from dlt.common.destination.typing import PreparedTableSchema, TDestinationReferenceArg
from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.destination.capabilities import (
        DestinationCapabilitiesContext,
        merge_caps_file_formats,
        TLoaderFileFormat,
        LOADER_FILE_FORMATS,
    )
    from dlt.common.destination.reference import (
        Destination,
        AnyDestination,
        DestinationReference,
    )

_LAZY_NAMES: TLazyNames = {
    "DestinationCapabilitiesContext": (
        "dlt.common.destination.capabilities",
        "DestinationCapabilitiesContext",
    ),
    "merge_caps_file_formats": ("dlt.common.destination.capabilities", "merge_caps_file_formats"),
    "TLoaderFileFormat": ("dlt.common.destination.capabilities", "TLoaderFileFormat"),
    "LOADER_FILE_FORMATS": ("dlt.common.destination.capabilities", "LOADER_FILE_FORMATS"),
    "Destination": ("dlt.common.destination.reference", "Destination"),
    "AnyDestination": ("dlt.common.destination.reference", "AnyDestination"),
    "DestinationReference": ("dlt.common.destination.reference", "DestinationReference"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


__all__ = [
    "DestinationCapabilitiesContext",
    "merge_caps_file_formats",
    "TLoaderFileFormat",
    "LOADER_FILE_FORMATS",
    "PreparedTableSchema",
    "TDestinationReferenceArg",
    "Destination",
    "AnyDestination",
    "DestinationReference",
]
