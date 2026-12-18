from typing import TYPE_CHECKING, Any

from dlt.common.exceptions import MissingDependencyException
from dlt._workspace.deployment.decorators import (
    agent,
    interactive,
    job,
    pipeline_run as pipeline,
)
from dlt._workspace.deployment import TJobRunContext, TRetryContext
from dlt._workspace.deployment import trigger
from dlt._workspace.deployment.exceptions import JobAbortedException, RetryableError
from dlt._workspace.deployment.job_result import job_result as result
from dlt._workspace.deployment.reflection import Entity
from dlt._workspace.deployment.agent.typing import TAgentJobResult, TAgentOutput, TAgentSpec
from dlt._workspace.deployment.typing import THubEntity, THubEntityType
from dlt.common.typing import Doc

__all__ = [
    "agent",
    "Doc",
    "Entity",
    "job",
    "pipeline",
    "interactive",
    "result",
    "trigger",
    "TJobRunContext",
    "TRetryContext",
    "THubEntity",
    "THubEntityType",
    "TAgentSpec",
    "TAgentOutput",
    "TAgentJobResult",
    "JobAbortedException",
    "RetryableError",
]

# `dbt` stays out of `__all__`: a star import would fail without `dlthub`
if TYPE_CHECKING:
    from dlthub.dbt import dbt
else:

    def __getattr__(name: str) -> Any:
        if name != "dbt":
            raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
        try:
            from dlthub.dbt import dbt
        except MissingDependencyException:
            # dlthub names what it misses itself
            raise
        except ImportError as import_exc:
            raise MissingDependencyException(
                "dlt.hub.run.dbt",
                ["dlt[hub]"],
                f"`run.dbt` comes with the `dlthub` package.\nfrom:\n({import_exc})",
            ) from import_exc
        return dbt
