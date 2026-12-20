from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.pipeline.factory import TPipeline, attach, pipeline, run
    from dlt.pipeline.pipeline import Pipeline
    from dlt.pipeline.progress import TCollectorArg

_LAZY_NAMES: TLazyNames = {
    "TPipeline": ("dlt.pipeline.factory", "TPipeline"),
    "attach": ("dlt.pipeline.factory", "attach"),
    "pipeline": ("dlt.pipeline.factory", "pipeline"),
    "run": ("dlt.pipeline.factory", "run"),
    "Pipeline": ("dlt.pipeline.pipeline", "Pipeline"),
    "TCollectorArg": ("dlt.pipeline.progress", "TCollectorArg"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES, moved_to="dlt.pipeline.factory")
