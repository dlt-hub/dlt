# public interface of `dlt` for type checkers, `__init__.py` imports these names on first access
from dlt.version import __version__ as __version__
from dlt.common.configuration.accessors import config as config, secrets as secrets
from dlt.common.typing import TSecretValue as TSecretValue, TSecretStrValue as TSecretStrValue
from dlt.common.configuration.specs import CredentialsConfiguration as _CredentialsConfiguration
from dlt.common.schema import Schema as Schema

from dlt import sources as sources
from dlt.extract.decorators import (
    source as source,
    resource as resource,
    transformer as transformer,
    defer as defer,
)
from dlt.destinations.decorators import destination as destination
from dlt.dataset import dataset as dataset, Relation as Relation, Dataset as Dataset

from dlt.pipeline import (
    pipeline as _pipeline,
    run as run,
    attach as attach,
    Pipeline as Pipeline,
    dbt as dbt,
    current as current,
    mark as mark,
)
from dlt.pipeline import progress as progress
from dlt import destinations as destinations
from dlt import hub as hub

pipeline = _pipeline
TCredentials = _CredentialsConfiguration
"""When typing source/resource function arguments it indicates that a given argument represents credentials and should be taken from dlt.secrets. Credentials may be a string, dictionary or any other type."""

__all__ = [
    "__version__",
    "config",
    "secrets",
    "Schema",
    "source",
    "resource",
    "transformer",
    "defer",
    "destination",
    "pipeline",
    "run",
    "attach",
    "Pipeline",
    "dbt",
    "hub",
    "progress",
    "current",
    "mark",
    "TSecretValue",
    "TSecretStrValue",
    "TCredentials",
    "sources",
    "destinations",
    "dataset",
    "Relation",
    "Dataset",
]
