from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.extract.resource import DltResource, with_table_name, with_hints
    from dlt.extract.hints import make_hints, make_nested_hints
    from dlt.extract.source import DltSource
    from dlt.extract.reference import SourceFactory, SourceReference
    from dlt.extract.decorators import source, resource, transformer, defer
    from dlt.extract.incremental import Incremental
    from dlt.extract.wrappers import wrap_additional_type
    from dlt.extract.extractors import materialize_schema_item, with_file_import

_LAZY_NAMES: TLazyNames = {
    "DltResource": ("dlt.extract.resource", "DltResource"),
    "with_table_name": ("dlt.extract.resource", "with_table_name"),
    "with_hints": ("dlt.extract.resource", "with_hints"),
    "make_hints": ("dlt.extract.hints", "make_hints"),
    "make_nested_hints": ("dlt.extract.hints", "make_nested_hints"),
    "DltSource": ("dlt.extract.source", "DltSource"),
    "SourceFactory": ("dlt.extract.reference", "SourceFactory"),
    "SourceReference": ("dlt.extract.reference", "SourceReference"),
    "source": ("dlt.extract.decorators", "source"),
    "resource": ("dlt.extract.decorators", "resource"),
    "transformer": ("dlt.extract.decorators", "transformer"),
    "defer": ("dlt.extract.decorators", "defer"),
    "Incremental": ("dlt.extract.incremental", "Incremental"),
    "wrap_additional_type": ("dlt.extract.wrappers", "wrap_additional_type"),
    "materialize_schema_item": ("dlt.extract.extractors", "materialize_schema_item"),
    "with_file_import": ("dlt.extract.extractors", "with_file_import"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)

__all__ = [
    "DltResource",
    "DltSource",
    "SourceFactory",
    "SourceReference",
    "with_table_name",
    "with_hints",
    "with_file_import",
    "make_hints",
    "make_nested_hints",
    "source",
    "resource",
    "transformer",
    "defer",
    "Incremental",
    "wrap_additional_type",
    "materialize_schema_item",
]
