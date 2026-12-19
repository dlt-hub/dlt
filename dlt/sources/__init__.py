"""Module with built in sources and source building blocks"""
from typing import TYPE_CHECKING

from dlt.common.typing import TDataItem, TDataItems
from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.extract.source import DltSource
    from dlt.extract.resource import DltResource
    from dlt.extract.incremental import Incremental as incremental
    from dlt.extract.reference import AnySourceFactory, SourceReference, UnknownSourceReference

_LAZY_NAMES: TLazyNames = {
    "DltSource": ("dlt.extract.source", "DltSource"),
    "DltResource": ("dlt.extract.resource", "DltResource"),
    "incremental": ("dlt.extract.incremental", "Incremental"),
    "AnySourceFactory": ("dlt.extract.reference", "AnySourceFactory"),
    "SourceReference": ("dlt.extract.reference", "SourceReference"),
    "UnknownSourceReference": ("dlt.extract.reference", "UnknownSourceReference"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


__all__ = [
    "DltSource",
    "DltResource",
    "SourceReference",
    "UnknownSourceReference",
    "AnySourceFactory",
    "TDataItem",
    "TDataItems",
    "incremental",
    "credentials",
    "config",
]
