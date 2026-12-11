from dlt._workspace.deployment.decorators import (
    agent,
    interactive,
    job,
    pipeline_run as pipeline,
)
from dlt._workspace.deployment import TJobRunContext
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
    "THubEntity",
    "THubEntityType",
    "TAgentSpec",
    "TAgentOutput",
    "TAgentJobResult",
    "JobAbortedException",
    "RetryableError",
]

try:
    # declares a dbt project as a pipeline job, in dlthub versions that have it
    from dlthub.dbt import job as dbt

    if callable(dbt):
        __all__.append("dbt")
    else:
        # in dlthub before the declared job, `dlthub.dbt.job` is a module
        del dbt
except ImportError:
    pass
