from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.dataset.dataset import dataset, Dataset
    from dlt.dataset.relation import Relation

_LAZY_NAMES: TLazyNames = {
    "dataset": ("dlt.dataset.dataset", "dataset"),
    "Dataset": ("dlt.dataset.dataset", "Dataset"),
    "Relation": ("dlt.dataset.relation", "Relation"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


__all__ = (
    "dataset",
    "Dataset",
    "Relation",
)
