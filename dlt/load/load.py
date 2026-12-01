import contextlib
import time
from functools import reduce
from threading import BoundedSemaphore
from typing import Callable, Dict, List, NoReturn, Optional, Set, Tuple, Iterator, Sequence
from concurrent.futures import Executor

from dlt.common import logger, pendulum
from dlt.common.exceptions import TerminalException
from dlt.common.metrics import LoadJobMetrics, TDatasetDataLocation
from dlt.common.runtime.signals import sleep
from dlt.common.configuration import with_config, known_sections
from dlt.common.configuration.accessors import config
from dlt.common.pipeline import LoadInfo, LoadMetrics, SupportsPipeline, WithStepInfo
from dlt.common.schema.utils import get_root_table, group_tables_by_resource
from dlt.common.storages.load_storage import (
    LoadJobInfo,
    LoadPackageInfo,
    ParsedLoadJobFileName,
)
from dlt.common.storages.load_package import (
    LoadPackageStateInjectableContext,
    PackageStorage,
    TLoadPackageStatus,
    commit_load_package_state,
    load_package_state as current_load_package,
)
from dlt.common.runners import TRunMetrics, Runnable, workermethod, NullExecutor
from dlt.common.runtime.collector import Collector, NULL_COLLECTOR
from dlt.common.logger import pretty_format_exception
from dlt.common.configuration.container import Container
from dlt.common.schema import Schema
from dlt.common.storages import LoadStorage, NormalizeStorage
from dlt.common.storages.file_storage import FileStorage
from dlt.common.destination import DestinationReference, AnyDestination, Destination
from dlt.common.destination.capabilities import DestinationCapabilitiesContext
from dlt.common.destination.reference import describe_dataset_location
from dlt.common.destination.client import (
    DestinationClientDwhConfiguration,
    HasFollowupJobs,
    JobClientBase,
    WithStagingDataset,
    RunnableLoadJob,
    LoadJob,
    FollowupJobRequest,
    TLoadJobState,
    DestinationClientConfiguration,
    SupportsStagingDestination,
)
from dlt.common.destination.exceptions import (
    DestinationTerminalException,
)
from dlt.common.runtime import signals

from dlt.destinations.job_impl import FinalizedLoadJobWithFollowupJobs

from dlt.load.abort import TPipelineStateSnapshot, execute_abort_plan, prepare_abort_packages
from dlt.load.configuration import LoaderConfiguration
from dlt.load.exceptions import (
    LoadClientJobFailed,
    LoadClientJobTerminalRetry,
    LoadClientJobRetry,
    LoadPackageAborted,
    LoadClientUnsupportedWriteDisposition,
    LoadClientUnsupportedFileFormats,
    LoadClientJobException,
    FollowupJobCreationFailedException,
    TableChainFollowupJobCreationFailedException,
)
from dlt.load.utils import (
    _extend_tables_with_table_chain,
    get_completed_table_chain,
    init_client,
    filter_new_jobs,
    get_available_worker_slots,
)


def _keep_terminal_over_transient(
    kept: Optional[LoadClientJobException], candidate: Optional[LoadClientJobException]
) -> Optional[LoadClientJobException]:
    """Chooses the job failure to report when several jobs fail.

    A terminal failure already kept stands. With nothing kept, the candidate
    is reported whether or not it is terminal.
    """
    if isinstance(kept, TerminalException):
        return kept
    if kept is None:
        return candidate
    if isinstance(candidate, TerminalException):
        return candidate
    return kept


class Load(Runnable[Executor], WithStepInfo[LoadMetrics, LoadInfo]):
    pool: Executor

    @with_config(spec=LoaderConfiguration, sections=(known_sections.LOAD,))
    def __init__(
        self,
        destination: AnyDestination,
        staging_destination: AnyDestination = None,
        collector: Collector = NULL_COLLECTOR,
        is_storage_owner: bool = False,
        config: LoaderConfiguration = config.value,
        initial_client_config: DestinationClientConfiguration = config.value,
        initial_staging_client_config: DestinationClientConfiguration = config.value,
        on_abort_restore: Optional[Callable[[str, Optional[TPipelineStateSnapshot]], None]] = None,
        aborted_load_id: Optional[str] = None,
    ) -> None:
        self.config = config
        self.collector = collector
        self.on_abort_restore = on_abort_restore
        """Restores pipeline state from the snapshot of a package being aborted"""
        self.aborted_load_id = aborted_load_id
        """Package whose abort cleanup and state restore are done and that only needs archiving"""
        self.initial_client_config = initial_client_config
        self.initial_staging_client_config = initial_staging_client_config
        self.destination = destination
        self.staging_destination = staging_destination
        self.pool = NullExecutor()
        self.load_storage: LoadStorage = self.create_storage(is_storage_owner)
        self._loaded_packages: List[LoadPackageInfo] = []
        self._job_metrics: Dict[str, LoadJobMetrics] = {}
        # job completed signalling event (start blocking)
        self._done_event = BoundedSemaphore()
        self._done_event.acquire()
        self._run_loop_sleep_duration: float = (
            1.0  # amount of time to sleep between querying completed jobs
        )
        # monotonic time before which a retried job, by job id, is not started again
        self._retry_not_before: Dict[str, float] = {}
        super().__init__()

    def create_storage(self, is_storage_owner: bool) -> LoadStorage:
        supported_file_formats = self.destination.capabilities().supported_loader_file_formats
        if self.staging_destination:
            supported_file_formats = (
                self.staging_destination.capabilities().supported_loader_file_formats
            )
        load_storage = LoadStorage(
            is_storage_owner,
            supported_file_formats,
            config=self.config._load_storage_config,
        )
        # add internal job formats
        if issubclass(self.destination.client_class, WithStagingDataset):
            load_storage.supported_job_file_formats += ["sql"]
        if self.staging_destination:
            load_storage.supported_job_file_formats += ["reference"]

        return load_storage

    def get_destination_client(self, schema: Schema) -> JobClientBase:
        return self.destination.client(schema, self.initial_client_config)

    def get_staging_destination_client(self, schema: Schema) -> JobClientBase:
        return self.staging_destination.client(schema, self.initial_staging_client_config)

    def is_staging_destination_job(self, file_path: str) -> bool:
        job_info = ParsedLoadJobFileName.parse(file_path)
        file_type = job_info.file_format
        # for now we know that reference and model jobs always go do the main destination
        if file_type in ["reference", "model"]:
            return False
        return (
            self.staging_destination is not None
            and file_type in self.staging_destination.capabilities().supported_loader_file_formats
        )

    @contextlib.contextmanager
    def maybe_with_staging_dataset(
        self, job_client: JobClientBase, use_staging: bool
    ) -> Iterator[None]:
        """Executes job client methods in context of staging dataset if `table` has `write_disposition` that requires it"""
        if isinstance(job_client, WithStagingDataset) and use_staging:
            with job_client.with_staging_dataset():
                yield
        else:
            yield

    def _create_job(
        self, file_path: str, load_id: str, schema: Schema, restore: bool = False
    ) -> Tuple[LoadJob, bool, bool]:
        """Creates a load job from a file path without starting it.

        Returns the job, whether it targets the staging destination, and whether
        it should be loaded into the staging dataset.
        """
        job: LoadJob = None
        use_staging_dataset = False

        is_staging_destination_job = self.is_staging_destination_job(file_path)
        job_client = self.get_destination_client(schema)

        # if we have a staging destination and the file is not a reference, send to staging
        active_job_client = (
            self.get_staging_destination_client(schema)
            if is_staging_destination_job
            else job_client
        )

        started_at = pendulum.now()
        try:
            # check file format
            job_info = ParsedLoadJobFileName.parse(file_path)
            if job_info.file_format not in self.load_storage.supported_job_file_formats:
                raise LoadClientUnsupportedFileFormats(
                    job_info.file_format,
                    self.destination.capabilities().supported_loader_file_formats,
                    file_path,
                )
            logger.info(f"Will load file {file_path} with table name {job_info.table_name}")

            # determine which dataset to use
            if is_staging_destination_job:
                use_staging_dataset = isinstance(
                    job_client, SupportsStagingDestination
                ) and job_client.should_load_data_to_staging_dataset_on_staging_destination(
                    job_info.table_name
                )
            else:
                use_staging_dataset = isinstance(
                    job_client, WithStagingDataset
                ) and job_client.should_load_data_to_staging_dataset(job_info.table_name)

            # prepare table to be loaded
            load_table = active_job_client.prepare_load_table(job_info.table_name)
            if load_table["write_disposition"] not in ["append", "replace", "merge"]:
                raise LoadClientUnsupportedWriteDisposition(
                    job_info.table_name, load_table["write_disposition"], file_path
                )
            job = active_job_client.create_load_job(
                load_table,
                self.load_storage.normalized_packages.storage.make_full_path(file_path),
                load_id,
                restore=restore,
            )
            if job is None:
                raise DestinationTerminalException(
                    f"Destination could not create a job for file {file_path}. Typically the file"
                    " extension could not be associated with job type and that indicates an error"
                    " in the code."
                )
            if isinstance(job, RunnableLoadJob):
                _packages = self.load_storage.normalized_packages
                _file_name = job.file_name()
                job.set_run_vars(
                    load_id=load_id,
                    schema=schema,
                    load_table=load_table,
                    on_completed=lambda state, msg: _packages.save_pending_transition(
                        load_id, _file_name, state, msg
                    ),
                )
                # set closed job client: note that it will be replaced
                # by a client created in the worker thread after submit
                job._job_client = active_job_client
        except (TerminalException, AssertionError) as term_ex:
            job = FinalizedLoadJobWithFollowupJobs.from_file_path(
                file_path,
                started_at=started_at,
                status="failed",
                message=pretty_format_exception(),
                exception=term_ex,
            )
        except Exception as retry_ex:
            job = FinalizedLoadJobWithFollowupJobs.from_file_path(
                file_path,
                started_at=started_at,
                status="retry",
                message=pretty_format_exception(),
                exception=retry_ex,
            )

        return job, is_staging_destination_job, use_staging_dataset

    def submit_job(
        self,
        file_path: str,
        load_id: str,
        schema: Schema,
        restore: bool = False,
    ) -> LoadJob:
        job, is_staging_destination_job, use_staging_dataset = self._create_job(
            file_path, load_id, schema, restore=restore
        )

        # move to started jobs in case this is not a restored job
        if not restore:
            job._file_path = self.load_storage.normalized_packages.start_job(
                load_id, job.file_name()
            )

        # only start a thread if this job is runnable
        if isinstance(job, RunnableLoadJob):
            # submit to pool
            self.pool.submit(Load.w_run_job, *(id(self), job, is_staging_destination_job, use_staging_dataset, schema))  # type: ignore
        else:
            # sanity check: otherwise a job in an actionable state is expected
            assert job.state() in ("completed", "failed", "retry")

        return job

    @staticmethod
    @workermethod
    def w_run_job(
        self: "Load",
        job: RunnableLoadJob,
        use_staging_client: bool,
        use_staging_dataset: bool,
        schema: Schema,
    ) -> None:
        """
        Start a load job in a separate thread
        """
        active_job_client = (
            self.get_staging_destination_client(schema)
            if use_staging_client
            else self.get_destination_client(schema)
        )
        try:
            with self.maybe_with_staging_dataset(active_job_client, use_staging_dataset):
                job.run_managed(active_job_client, self._done_event)
        except Exception as e:
            logger.exception(f"worker {job.__class__} died in uncontrollable manner")
            # release only if job is still running - if this exception comes from _release()
            # itself - job._state will be already set
            if job._state == "running":
                job._exception = e
                job._release("retry")

    def start_new_jobs(
        self, load_id: str, schema: Schema, running_jobs: Sequence[LoadJob]
    ) -> Sequence[LoadJob]:
        """
        will retrieve jobs from the new_jobs folder and start as many as there are slots available
        """
        caps = self._destination_capabilities()

        # early exit if no slots available
        available_slots = get_available_worker_slots(self.config, caps, running_jobs)
        if available_slots <= 0:
            return []
        logger.debug(f"Free worker slots: {available_slots}")

        new_jobs = self.load_storage.list_new_jobs(load_id)
        if new_jobs and PackageStorage.is_last_job(new_jobs[0]):
            # all other jobs completed: a job that runs last runs alone
            new_jobs = [] if running_jobs else new_jobs[:1]
        else:
            new_jobs = [job for job in new_jobs if not PackageStorage.is_last_job(job)]
            if self._retry_not_before:
                new_jobs = [job for job in new_jobs if self._seconds_to_retry(job) == 0]
        # get a list of jobs eligible to be started
        load_files = filter_new_jobs(
            new_jobs,
            caps,
            self.config,
            running_jobs,
            available_slots,
        )

        logger.info(f"Will load additional {len(load_files)}, creating jobs")
        started_jobs: List[LoadJob] = []
        for file in load_files:
            job = self.submit_job(file, load_id, schema)
            self._retry_not_before.pop(job.job_id(), None)
            started_jobs.append(job)

        return started_jobs

    def resume_started_jobs(self, load_id: str, schema: Schema) -> List[LoadJob]:
        """Checks jobs in the started folder and resumes them.

        If a job has a pending transition marker (written by the worker thread
        after the destination committed), a fresh job instance is created via the
        client and placed into the target terminal state without re-execution.
        """
        jobs: List[LoadJob] = []

        # list all files that were started but not yet completed
        started_jobs = self.load_storage.normalized_packages.list_started_jobs(load_id)

        logger.info(f"{len(started_jobs)} started jobs found, which should be continued")
        if len(started_jobs) == 0:
            return jobs

        # collect pending transitions keyed by job file name
        packages = self.load_storage.normalized_packages
        started_names = set(FileStorage.get_file_name_from_file_path(f) for f in started_jobs)
        # every pending transition must correspond to a started job
        for pending_name in packages.list_pending_transitions(load_id):
            if pending_name not in started_names:
                logger.error(
                    f"Pending transition for {pending_name} has no matching started"
                    f" job in load {load_id}"
                )

        for file_path in started_jobs:
            file_name = FileStorage.get_file_name_from_file_path(file_path)
            pending = packages.load_pending_transition(load_id, file_name)
            if pending is not None:
                pending_state: TLoadJobState = pending[0]  # type: ignore[assignment]
                failed_message = pending[1]
                # create a real job via the client and set it into the
                # recorded terminal state without running
                job, _, _ = self._create_job(file_path, load_id, schema, restore=True)
                job.set_final_state(pending_state, failed_message)
                jobs.append(job)
                logger.info(
                    f"Job {file_name} has pending transition to {pending_state},"
                    " creating surrogate job"
                )
                continue
            job = self.submit_job(file_path, load_id, schema, restore=True)
            jobs.append(job)

        return jobs

    def _destination_capabilities(self) -> DestinationCapabilitiesContext:
        return self.destination.capabilities(
            self.destination.configuration(self.initial_client_config)
        )

    def _seconds_to_retry(self, file_name: str) -> float:
        """Seconds until a retried job in `file_name` may start, 0 if it may start now"""
        job_id = ParsedLoadJobFileName.parse(file_name).job_id()
        return max(0.0, self._retry_not_before.get(job_id, 0.0) - time.monotonic())

    def _seconds_to_next_retry(self, load_id: str) -> Optional[float]:
        """Seconds until the first retried job of package `load_id` may start, None if no job
        waits"""
        if not self._retry_not_before:
            return None
        waits = [
            wait
            for file in self.load_storage.list_new_jobs(load_id)
            if (wait := self._seconds_to_retry(file)) > 0
        ]
        return min(waits) if waits else None

    def get_new_jobs_info(self, load_id: str) -> List[ParsedLoadJobFileName]:
        return [
            ParsedLoadJobFileName.parse(job_file)
            for job_file in self.load_storage.list_new_jobs(load_id)
        ]

    def create_followup_jobs(
        self, load_id: str, state: TLoadJobState, starting_job: LoadJob, schema: Schema
    ) -> Tuple[List[str], List[str], List[str]]:
        """Creates followup jobs for a finalized job and imports them into the new_jobs folder.

        Returns:
            Tuple of (job_followup_ids, chain_followup_ids, chain_job_ids) where:
            - job_followup_ids: IDs of followup jobs created by the starting job itself
            - chain_followup_ids: IDs of followup jobs created for a completed table chain
            - chain_job_ids: IDs of all jobs participating in the completed table chain
        """

        table_chain_jobs: List[LoadJobInfo] = []
        table_chain_follow_up_jobs: List[FollowupJobRequest] = []
        per_job_followups: List[FollowupJobRequest] = []

        if isinstance(starting_job, HasFollowupJobs):
            # check for merge jobs only for jobs executing on the destination, the staging destination jobs must be excluded
            # NOTE: we may move that logic to the interface
            starting_job_file_name = starting_job.file_name()
            if state == "completed" and not self.is_staging_destination_job(starting_job_file_name):
                client = self.destination.client(schema, self.initial_client_config)
                root_job_table = get_root_table(
                    schema.tables, starting_job.job_file_info().table_name
                )
                # if all tables of chain completed, create follow up jobs
                all_jobs_states = self.load_storage.normalized_packages.list_all_jobs_with_states(
                    load_id
                )
                if table_chain := get_completed_table_chain(
                    schema, all_jobs_states, root_job_table, starting_job.job_file_info().job_id()
                ):
                    table_chain_names = [table["name"] for table in table_chain]
                    # all tables will be prepared for main dataset
                    prep_table_chain = [
                        client.prepare_load_table(table_name) for table_name in table_chain_names
                    ]
                    table_chain_jobs = [
                        # we mark all jobs as completed, as by the time the followup job runs the starting job will be in this
                        # folder too
                        self.load_storage.normalized_packages.job_to_job_info(
                            load_id, "completed_jobs", job_state[1]
                        )
                        for job_state in all_jobs_states
                        if job_state[1].table_name in table_chain_names
                        # job being completed is still in started_jobs
                        and job_state[0] in ("completed_jobs", "started_jobs")
                    ]
                    try:
                        table_chain_follow_up_jobs = (
                            client.create_table_chain_completed_followup_jobs(
                                prep_table_chain, table_chain_jobs
                            )
                            or []
                        )
                    except Exception as e:
                        raise TableChainFollowupJobCreationFailedException(
                            root_table_name=prep_table_chain[0]["name"], details=str(e)
                        ) from e

            try:
                per_job_followups = starting_job.create_followup_jobs(state)
            except Exception as e:
                raise FollowupJobCreationFailedException(job_id=starting_job.job_id()) from e

        # import all followup jobs to the new jobs folder
        jobs = table_chain_follow_up_jobs + per_job_followups
        self.load_storage.normalized_packages.import_jobs(
            load_id,
            [job.new_file_path() for job in jobs if not job.should_run_last],
            [job.new_file_path() for job in jobs if job.should_run_last],
        )
        for followup_job in jobs:
            logger.info(
                f"Job {starting_job.job_id()} CREATED a new FOLLOWUP JOB"
                f" {followup_job.new_file_path()} placed in new_jobs"
            )
        self.collector.update("Jobs", inc=0, inc_total=len(jobs))
        return (
            [ParsedLoadJobFileName.parse(j.new_file_path()).job_id() for j in per_job_followups],
            [
                ParsedLoadJobFileName.parse(j.new_file_path()).job_id()
                for j in table_chain_follow_up_jobs
            ],
            [j.job_file_info.job_id() for j in table_chain_jobs],
        )

    def complete_jobs(
        self, load_id: str, jobs: Sequence[LoadJob], schema: Schema
    ) -> Tuple[List[LoadJob], List[LoadJob], Optional[LoadClientJobException]]:
        """Run periodically in the main thread to collect job execution statuses.

        After detecting change of status, it commits the job state by moving it to the right folder.
        May create one or more follow-up jobs that get scheduled as new jobs. New jobs are created
        only from jobs in terminal states (completed / failed).

        Args:
            load_id (str): Identifier of the load package to which the jobs belong.
            jobs (Sequence[LoadJob]): Jobs to check and possibly finalize (eg. still running or just finished).
            schema (Schema): Active schema used to resolve clients and create follow-up jobs.

        Returns:
            Tuple[List[LoadJob], List[LoadJob], Optional[LoadClientJobException]]:
                A 3-tuple containing:
                - remaining_jobs: List of jobs still in a non-terminal state ("ready" or "running")
                  that should be checked again in the next loop iteration.
                - finalized_jobs: List of jobs that reached a terminal state during this call
                  ("completed" or "failed") and were moved to the appropriate storage folder.
                - pending_exception: If configured, an exception to be raised by the caller after
                  draining the pool. Set when:
                    * a job failed and `raise_on_failed_jobs` is True -> LoadClientJobFailed
                    * a job hit the retry threshold and `raise_on_max_retries` is set -> LoadClientJobRetry
                  A terminal failure is kept when a transient one is also pending.
                  Otherwise None.

        Side Effects:
            - Moves job files between normalized package folders (eg. start -> completed/retry/failed).
            - Caches per-job LoadJobMetrics in `self._job_metrics` for this process.
            - Updates Collector counters (and "Failed" label when a job fails).
            - May import follow-up jobs into the "new_jobs" folder via `create_followup_jobs`.
        """
        # list of jobs still running
        remaining_jobs: List[LoadJob] = []
        # list of jobs in final state
        finalized_jobs: List[LoadJob] = []
        # if an exception condition was met, return it to the main runner
        pending_exception: Optional[LoadClientJobException] = None

        logger.info(f"Will complete {len(jobs)} for {load_id}")
        for ii in range(len(jobs)):
            job = jobs[ii]
            logger.debug(f"Checking state for job {job.job_id()}")
            state: TLoadJobState = job.state()
            if state in ("ready", "running"):
                # ask again
                logger.debug(f"job {job.job_id()} still running")
                remaining_jobs.append(job)
            elif state == "failed":
                # create followup jobs
                job_fups, chain_fups, chain_ids = self.create_followup_jobs(
                    load_id, state, job, schema
                )
                # try to get exception message from job
                failed_message = job.failed_message()
                logger.error(
                    f"Job for {job.job_id()} failed terminally in load {load_id} with message"
                    f" {failed_message}"
                )
                if self.config.auto_abort_on_terminal_error:
                    # persist abort intent before moving the job so a crash resumes the abort
                    current_load_package()["state"]["abort_requested"] = True
                    commit_load_package_state()
                    self.load_storage.normalized_packages.retry_job(
                        load_id, job.file_name(), failed_message, "terminal"
                    )
                    pending_exception = _keep_terminal_over_transient(
                        pending_exception,
                        LoadClientJobFailed(
                            load_id,
                            job.job_file_info().job_id(),
                            failed_message,
                            job.exception(),
                        ),
                    )
                elif not self.config.raise_on_failed_jobs:
                    # complete the package as loaded with the failed job recorded, no exception
                    self.load_storage.normalized_packages.fail_job(
                        load_id, job.file_name(), failed_message
                    )
                else:
                    self.load_storage.normalized_packages.retry_job(
                        load_id, job.file_name(), failed_message, "terminal"
                    )
                    pending_exception = _keep_terminal_over_transient(
                        pending_exception,
                        LoadClientJobTerminalRetry(
                            load_id,
                            job.job_file_info().job_id(),
                            failed_message,
                            job.exception(),
                        ),
                    )
                # consume pending transition only after successful file move
                self.load_storage.normalized_packages.clear_pending_transition(
                    load_id, job.file_name()
                )
                finalized_jobs.append(job)
            elif state == "retry":
                # try to get exception message from job
                retry_message = job.failed_message()
                # move back to new folder to try again
                self.load_storage.normalized_packages.retry_job(
                    load_id,
                    job.file_name(),
                    failed_message=retry_message,
                    exception_type="transient",
                )
                logger.warning(
                    f"Job for {job.job_id()} retried in load {load_id} with message {retry_message}"
                )
                retry_delay = self._destination_capabilities().load_job_retry_delay
                if retry_delay:
                    self._retry_not_before[job.job_id()] = time.monotonic() + retry_delay
                # possibly schedule exception on too many retries
                if self.config.raise_on_max_retries:
                    r_c = job.job_file_info().retry_count + 1
                    if r_c > 0 and r_c % self.config.raise_on_max_retries == 0:
                        pending_exception = _keep_terminal_over_transient(
                            pending_exception,
                            LoadClientJobRetry(
                                load_id,
                                job.job_id(),
                                r_c,
                                self.config.raise_on_max_retries,
                                failed_message=retry_message,
                                exception=job.exception(),
                            ),
                        )
            elif state == "completed":
                # create followup jobs
                job_fups, chain_fups, chain_ids = self.create_followup_jobs(
                    load_id, state, job, schema
                )
                # move to completed folder after followup jobs are created
                # in case of exception when creating followup job, the loader will retry operation and try to complete again
                self.load_storage.normalized_packages.complete_job(load_id, job.file_name())
                # consume pending transition only after successful file move
                self.load_storage.normalized_packages.clear_pending_transition(
                    load_id, job.file_name()
                )
                logger.info(f"Job for {job.job_id()} completed in load {load_id}")
                finalized_jobs.append(job)
            else:
                raise Exception("Incorrect job state")

            metrics = job.metrics()
            if metrics:
                if state in ("failed", "completed"):
                    # attach per-job and chain followup ids
                    all_fups = job_fups + chain_fups if job_fups or chain_fups else None
                    if all_fups:
                        metrics = metrics._replace(followup_jobs=all_fups)
                    # chain followups depend on all chain participants — propagate
                    if chain_fups:
                        for cid in chain_ids:
                            if cid != job.job_id() and cid in self._job_metrics:
                                prev = self._job_metrics[cid]
                                existing = prev.followup_jobs or []
                                self._job_metrics[cid] = prev._replace(
                                    followup_jobs=list(existing) + chain_fups
                                )
                self._job_metrics[job.job_id()] = metrics

            if state in ["failed", "completed"]:
                self.collector.update("Jobs")
                if state == "failed":
                    self.collector.update(
                        "Jobs", 1, message="WARNING: Some of the jobs failed!", label="Failed"
                    )

        if finalized_jobs:
            self._persist_job_metrics_to_state()

        return remaining_jobs, finalized_jobs, pending_exception

    def complete_package(self, load_id: str, schema: Schema, aborted: bool = False) -> None:
        # do not commit load id for aborted packages
        if not aborted:
            with self.get_destination_client(schema) as job_client:
                with Container().injectable_context(
                    LoadPackageStateInjectableContext(
                        storage=self.load_storage.normalized_packages,
                        load_id=load_id,
                    )
                ):
                    job_client.complete_load(load_id)
                    self._maybe_truncate_staging_dataset(schema, job_client)

        self.load_storage.complete_load_package(load_id, aborted)
        self.gather_metrics(load_id, schema, "aborted" if aborted else "loaded")
        # delete jobs only after metrics collected
        self.load_storage.maybe_remove_completed_jobs(load_id)
        logger.info(
            f"All jobs completed, archiving package {load_id} with aborted set to {aborted}"
        )

    def gather_metrics(self, load_id: str, schema: Schema, state: TLoadPackageStatus) -> None:
        # collect package info
        package_info = self.load_storage.get_load_package_info(load_id)
        self._loaded_packages.append(package_info)
        if state == "loaded":
            metrics = self._step_info_metrics(load_id)[0]
            # `dataset_name` was normalized when the metrics were first recorded
            metrics["outputs"] = self._compute_outputs(
                schema, *self._output_context(schema), metrics["dataset_name"]
            )
        self._step_info_complete_load_id(load_id, finished=state in ("aborted", "loaded"))

    def initialize_package(
        self, load_id: str, schema: Schema, new_jobs: List[ParsedLoadJobFileName]
    ) -> List[LoadJob]:
        # get dropped and truncated tables that were added in the extract step if refresh was requested
        # NOTE: if naming convention was updated those names correspond to the old naming convention
        # and they must be like that in order to drop existing tables
        package_state = self.load_storage.normalized_packages.get_load_package_state(load_id)
        dropped_tables = package_state.get("dropped_tables", [])
        truncated_tables = package_state.get("truncated_tables", [])

        # initialize analytical storage ie. create dataset required by passed schema
        with self.get_destination_client(schema) as job_client:
            if (expected_update := self.load_storage.begin_schema_update(load_id)) is not None:
                # init job client
                applied_update, applied_dropped, applied_truncated = init_client(
                    job_client,
                    schema,
                    new_jobs,
                    expected_update,
                    job_client.should_truncate_table_before_load,
                    (
                        job_client.should_load_data_to_staging_dataset
                        if isinstance(job_client, WithStagingDataset)
                        else None
                    ),
                    lambda table_name: True,  # drop all passed tables
                    drop_tables=dropped_tables,
                    truncate_tables=truncated_tables,
                    truncate_staging_merge_tables=(
                        self.config.truncate_staging_merge_tables_before_load
                    ),
                )

                # init staging client
                if self.staging_destination:
                    assert isinstance(job_client, SupportsStagingDestination), (
                        f"Job client for destination {self.destination.destination_type} does not"
                        " implement SupportsStagingDestination"
                    )

                    with self.get_staging_destination_client(schema) as staging_client:
                        init_client(
                            staging_client,
                            schema,
                            new_jobs,
                            expected_update,
                            # should_truncate_staging,
                            job_client.should_truncate_table_before_load_on_staging_destination,
                            job_client.should_load_data_to_staging_dataset_on_staging_destination,
                            # should we drop tables also on staging destination
                            job_client.should_drop_table_on_staging_destination,
                            drop_tables=dropped_tables,
                            truncate_tables=truncated_tables,
                        )
                self.load_storage.commit_schema_update(load_id, applied_update)
                # record tables actually dropped and truncated in the destination dataset,
                # like the applied schema update above this happens exactly once per package
                if applied_dropped or applied_truncated:
                    state = current_load_package()["state"]
                    if applied_dropped:
                        state["applied_dropped_tables"] = sorted(applied_dropped)
                    if applied_truncated:
                        state["applied_truncated_tables"] = sorted(applied_truncated)
                    commit_load_package_state()

            # collect all unfinished jobs
            return self.resume_started_jobs(load_id, schema)

    def init_jobs_counter(self, load_id: str) -> None:
        # update counter we only care about the jobs that are scheduled to be loaded
        package_jobs = self.load_storage.normalized_packages.get_load_package_jobs(load_id)
        total_jobs = reduce(lambda p, c: p + len(c), package_jobs.values(), 0)
        no_failed_jobs = len(package_jobs["failed_jobs"])
        no_completed_jobs = len(package_jobs["completed_jobs"]) + no_failed_jobs
        self.collector.update("Jobs", no_completed_jobs, total_jobs)
        if no_failed_jobs > 0:
            self.collector.update(
                "Jobs", no_failed_jobs, message="WARNING: Some of the jobs failed!", label="Failed"
            )

    def load_single_package(self, load_id: str, schema: Schema) -> None:
        self.load_storage.normalized_packages.complete_job_imports(load_id)
        if self.load_storage.normalized_packages.has_abort_flag(load_id):
            # aborts package - always raises
            self._raise_package_abort(load_id, schema)
        self._retry_not_before.clear()
        new_jobs = self.get_new_jobs_info(load_id)
        self.init_jobs_counter(load_id)
        running_jobs = self.initialize_package(load_id, schema, new_jobs)
        dataset_name: Optional[str] = None
        if isinstance(self.initial_client_config, DestinationClientDwhConfiguration):
            dataset_name = self.initial_client_config.normalize_dataset_name(schema)
        # loop until all jobs are processed
        pending_exception: Optional[LoadClientJobException] = None
        while True:
            # we continuously spool new jobs and complete finished ones
            running_jobs, finalized_jobs, new_pending_exception = self.complete_jobs(
                load_id, running_jobs, schema
            )
            pending_exception = _keep_terminal_over_transient(
                pending_exception, new_pending_exception
            )
            # a draining load does not wait for retried jobs
            retry_wait: Optional[float] = None

            # stop spooling new jobs on a signal or a pending exception; a terminal failure
            # without raise_on_failed_jobs sets no exception, so the package keeps loading
            # we inform the users how many jobs remain when shutting down, but only if the count of running jobs
            # has changed (as determined by finalized jobs)
            if signals.was_signal_received() and not self.config.start_new_jobs_on_signal:
                if finalized_jobs:
                    logger.info(
                        f"Signal received, draining running jobs. {len(running_jobs)} to go."
                    )
            elif pending_exception:
                if finalized_jobs:
                    logger.info(
                        f"Exception for job {pending_exception.job_id} received, draining"
                        f" running jobs. {len(running_jobs)} to go."
                    )
            else:
                running_jobs += self.start_new_jobs(load_id, schema, running_jobs)
                retry_wait = self._seconds_to_next_retry(load_id)

            # update metrics on each run so they are available even in exception
            self._step_info_update_metrics(load_id, self._package_metrics(dataset_name))

            if len(running_jobs) > 0 or retry_wait is not None:
                # wakes when managed job enters terminal state (in the pool)
                acquired = self._done_event.acquire(
                    timeout=min(self._run_loop_sleep_duration, retry_wait or float("inf"))
                )
                logger.debug(f"Sleep on package: {load_id} acquired: {acquired}")
            else:
                break

        remaining_jobs = self.load_storage.list_new_jobs(load_id)
        # if a pending exception was discovered during completion of jobs
        # we can raise it now
        if pending_exception:
            if isinstance(pending_exception, LoadClientJobFailed):
                # only set under auto abort; always aborts the package (never returns)
                self._raise_package_abort(
                    load_id,
                    schema,
                    job_exception=(pending_exception if self.config.raise_on_failed_jobs else None),
                )
            elif isinstance(pending_exception, LoadClientJobTerminalRetry):
                # created only with raise_on_failed_jobs set, package stays pending.
                # gather package info so retried jobs and their exceptions reach the trace
                self.gather_metrics(load_id, schema, state="normalized")
                raise pending_exception from pending_exception.client_exception
            else:
                self.gather_metrics(load_id, schema, state="normalized")
                logger.warning(
                    f"Package {load_id} was not fully loaded. Load job pool is successfully drained"
                    f" but {len(remaining_jobs)} new jobs are left in the package."
                )
                # raise exception with continuous backtrace into client exception
                raise pending_exception from pending_exception.client_exception

        # pool is drained
        if not remaining_jobs:
            self.complete_package(load_id, schema, aborted=False)
        else:
            self.gather_metrics(load_id, schema, state="normalized")
            logger.warning(
                f"Package {load_id} was not fully loaded. Load job pool is successfully drained but"
                f" {len(remaining_jobs)} new jobs are left in the package."
            )

    def _raise_package_abort(
        self, load_id: str, schema: Schema, job_exception: Optional[LoadClientJobFailed] = None
    ) -> NoReturn:
        """Aborts a drained package: deletes the pending packages newer than it, passes its
        restore snapshot to `on_abort_restore`, archives it and raises `LoadPackageAborted`.
        `aborted_load_id` was cleaned up by an interrupted abort and is only archived.
        `job_exception` is carried over to be re-raised."""
        if load_id == self.aborted_load_id:
            logger.info(f"Archiving package {load_id} of an interrupted abort")
        else:
            logger.info(f"Aborting package {load_id} as requested")
            self._clean_up_aborted_package(load_id)
        # archive last: until then the abort flag on the normalized package resumes the abort
        dataset_name: Optional[str] = None
        if isinstance(self.initial_client_config, DestinationClientDwhConfiguration):
            dataset_name = self.initial_client_config.normalize_dataset_name(schema)
        self._step_info_update_metrics(load_id, self._package_metrics(dataset_name))
        self.complete_package(load_id, schema, aborted=True)
        logger.info(f"Package {load_id} aborted successfully")
        raise LoadPackageAborted(load_id, job_exception)

    def _clean_up_aborted_package(self, load_id: str) -> None:
        """Replays started jobs and fails retried ones, deletes the pending packages newer than
        `load_id` and passes its restore snapshot to `on_abort_restore`."""
        packages = self.load_storage.normalized_packages
        # replay started jobs with file moves only - no destination client is created
        # so abort works also when the destination is unreachable. a pending transition
        # means the destination already committed the job, so it moves to its recorded
        # terminal state without followup jobs
        for file_path in packages.list_started_jobs(load_id):
            file_name = FileStorage.get_file_name_from_file_path(file_path)
            pending = packages.load_pending_transition(load_id, file_name)
            if pending is None:
                # never committed, queue as retried so abort fails it below
                packages.retry_job(
                    load_id, file_name, "job interrupted by package abort", "terminal"
                )
            else:
                pending_state, failed_message = pending
                if pending_state == "failed":
                    packages.fail_job(load_id, file_name, failed_message)
                elif pending_state == "completed":
                    packages.complete_job(load_id, file_name)
                else:
                    packages.retry_job(
                        load_id, file_name, failed_message or "job retry", "transient"
                    )
                packages.clear_pending_transition(load_id, file_name)
        # move retried jobs to failed_jobs
        packages.abort_package(load_id)
        normalize_storage: Optional[NormalizeStorage] = None
        if self.config._normalize_storage_config:
            normalize_storage = NormalizeStorage(False, self.config._normalize_storage_config)
        plan = prepare_abort_packages(self.load_storage, normalize_storage, load_id)
        # the package being aborted is the restore anchor, so the plan is never empty
        assert plan is not None
        snapshot = execute_abort_plan(self.load_storage, normalize_storage, plan)
        if self.on_abort_restore:
            self.on_abort_restore(load_id, snapshot)

    def run(self, pool: Optional[Executor]) -> TRunMetrics:
        # store pool
        self.pool = pool or NullExecutor()

        logger.info("Running file loading")
        # get list of loads and order by name ASC to execute schema updates
        loads = self.load_storage.list_normalized_packages()
        logger.info(f"Found {len(loads)} load packages")
        if len(loads) == 0:
            return TRunMetrics(True, 0)

        # load the schema from the package
        load_id = loads[0]
        logger.info(f"Loading schema from load package in {load_id}")
        schema = self.load_storage.normalized_packages.load_schema(load_id)
        logger.info(f"Loaded schema name {schema.name} and version {schema.stored_version}")

        # get top load id and mark as being processed
        with self.collector(f"Load {schema.name} in {load_id}"):
            with Container().injectable_context(
                LoadPackageStateInjectableContext(
                    storage=self.load_storage.normalized_packages,
                    load_id=load_id,
                )
            ):
                # the same load id may be processed across multiple runs
                if self.current_load_id is None:
                    self._job_metrics = {}
                    self._restore_job_metrics_from_state()
                    self._step_info_start_load_id(load_id)
                self.load_single_package(load_id, schema)

        return TRunMetrics(False, len(self.load_storage.list_normalized_packages()))

    def _persist_job_metrics_to_state(self) -> None:
        """Write all collected job metrics into the load package state."""

        state = current_load_package()["state"]
        state["load_metrics"] = {job_id: m._asdict() for job_id, m in self._job_metrics.items()}
        commit_load_package_state()

    def _restore_job_metrics_from_state(self) -> None:
        """Restore previously persisted job metrics from load package state."""

        state = current_load_package()["state"]
        try:
            for job_id, m in state.get("load_metrics", {}).items():
                self._job_metrics[job_id] = LoadJobMetrics(**m)
        except Exception as ex:
            logger.warning(f"Metrics could not be restored from state: {ex}")

    def _package_metrics(
        self, dataset_name: Optional[str], outputs: List[TDatasetDataLocation] = None
    ) -> LoadMetrics:
        return {
            "started_at": None,
            "finished_at": None,
            "job_metrics": self._job_metrics,
            "dataset_name": dataset_name,
            "outputs": outputs or [],
        }

    def _output_context(
        self, schema: Schema
    ) -> Tuple[DestinationCapabilitiesContext, Dict[str, Set[str]]]:
        """Capabilities and table ownership of a package, constant while it loads."""
        # nested tables are owned by the resource of their root table
        tables_by_resource = {
            resource_name: {table["name"] for table in tables}
            for resource_name, tables in group_tables_by_resource(schema.tables).items()
        }
        return (
            self.destination.capabilities(self.initial_client_config, schema.naming),
            tables_by_resource,
        )

    def _compute_outputs(
        self,
        schema: Schema,
        caps: DestinationCapabilitiesContext,
        tables_by_resource: Dict[str, Set[str]],
        physical_dataset_name: Optional[str],
    ) -> List[TDatasetDataLocation]:
        """Describes the dataset per resource that owns tables written by the package.

        `physical_dataset_name` is passed in already normalized so the normalization warning is not
        emitted again.
        """
        # a failed job wrote nothing, and a table written in several files is listed once
        written_tables = {
            job.table_name for job in self._job_metrics.values() if job.state == "completed"
        }
        outputs: List[TDatasetDataLocation] = []
        for resource_name, tables in tables_by_resource.items():
            resource_tables = sorted(tables & written_tables)
            if resource_tables:
                outputs.append(
                    describe_dataset_location(
                        self.initial_client_config,
                        caps,
                        [schema],
                        resource_name,
                        resource_tables,
                        physical_dataset_name,
                    )
                )
        return outputs

    def _maybe_truncate_staging_dataset(self, schema: Schema, job_client: JobClientBase) -> None:
        """
        Truncate the staging dataset if one used,
        and configuration requests truncation.

        Args:
            schema (Schema): Schema to use for the staging dataset.
            job_client (JobClientBase):
                Job client to use for the staging dataset.
        """
        if not (
            isinstance(job_client, WithStagingDataset) and self.config.truncate_staging_dataset
        ):
            return

        data_tables = schema.data_table_names()
        tables = _extend_tables_with_table_chain(
            schema, data_tables, data_tables, job_client.should_load_data_to_staging_dataset
        )

        try:
            with job_client.with_staging_dataset() as staging_client:
                staging_client.initialize_storage(truncate_tables=tables)

        except Exception as exc:
            logger.warn(
                f"Staging dataset truncate failed due to the following error: {exc}"
                " However, it didn't affect the data integrity."
            )

    def get_step_info(
        self,
        pipeline: SupportsPipeline,
    ) -> LoadInfo:
        load_ids = list(self._load_id_metrics.keys())
        metrics: Dict[str, List[LoadMetrics]] = {}
        _dataset_name: str = None
        for load_id in load_ids:
            # find package in load packages
            package_info = next((p for p in self._loaded_packages if p.load_id == load_id), None)
            # in rare cases (ie CTRL-C unhandled) package may be not present upfront
            if package_info is None:
                package_info = self.load_storage.get_load_package_info(load_id)
                self._loaded_packages.append(package_info)
            metrics[load_id] = self._step_info_metrics(load_id)
            # dataset_name is computed per load_id in load_single_package and stored in metrics
            if metrics[load_id]:
                _dataset_name = metrics[load_id][0].get("dataset_name")

        return LoadInfo(
            pipeline,
            metrics,
            DestinationReference.normalize_type(self.initial_client_config.destination_type),
            str(self.initial_client_config),
            self.initial_client_config.destination_name
            or Destination.to_name(self.initial_client_config.destination_type),
            self.initial_client_config.environment,
            (
                DestinationReference.normalize_type(
                    self.initial_staging_client_config.destination_type
                )
                if self.initial_staging_client_config
                else None
            ),
            (
                self.initial_staging_client_config.destination_name
                or Destination.to_name(self.initial_staging_client_config.destination_type)
                if self.initial_staging_client_config
                else None
            ),
            str(self.initial_staging_client_config) if self.initial_staging_client_config else None,
            self.initial_client_config.fingerprint(),
            _dataset_name,
            list(load_ids),
            self._loaded_packages,
            pipeline.first_run,
        )
