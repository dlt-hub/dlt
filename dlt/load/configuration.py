from typing import Optional

from dlt.common.configuration import configspec
from dlt.common.destination.capabilities import TLoaderParallelismStrategy
from dlt.common.storages import LoadStorageConfiguration, NormalizeStorageConfiguration
from dlt.common.runners.configuration import PoolRunnerConfiguration, TPoolType


@configspec
class LoaderConfiguration(PoolRunnerConfiguration):
    workers: int = 20
    """how many parallel loads can be executed"""
    parallelism_strategy: Optional[TLoaderParallelismStrategy] = None
    """Which parallelism strategy to use at load time"""
    pool_type: TPoolType = "thread"  # mostly i/o (upload) so may be thread pool
    raise_on_failed_jobs: bool = True
    """when True, raises on terminally failed jobs immediately"""
    raise_on_max_retries: int = 5
    """When gt 0 will raise when job reaches raise_on_max_retries"""
    _load_storage_config: LoadStorageConfiguration = None
    _normalize_storage_config: Optional[NormalizeStorageConfiguration] = None
    """Lets a package abort delete extracted packages too"""
    truncate_staging_dataset: bool = False
    """If set to `True`, the staging dataset will be truncated after loading the data"""
    truncate_staging_merge_tables_before_load: bool = True
    """If `False`, dlt keeps the staging tables of `merge` tables when the load begins. Other
    dispositions copy the whole staging table and always load from a truncated one"""
    start_new_jobs_on_signal: bool = False
    """If set to False: will attempt to drain load pool on signal, if True: will continue loading new job"""
    auto_abort_on_terminal_error: bool = False
    """If True, a terminal job failure aborts the package like `Pipeline.abort_packages`: pending packages are deleted and pipeline state is restored"""

    def on_resolved(self) -> None:
        self.pool_type = (
            "none" if (self.workers == 1 or self.parallelism_strategy == "sequential") else "thread"
        )
