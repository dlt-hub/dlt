from copy import deepcopy
from typing import (
    Callable,
    Sequence,
    Set,
    Iterable,
    Optional,
    Union,
    TYPE_CHECKING,
)

from dlt.common.jsonpath import TAnyJsonPath
from dlt.common.exceptions import TerminalException
from dlt.common.destination.exceptions import SchemaUpdateError
from dlt.common.schema import Schema
from dlt.common.schema.typing import TSimpleRegex
from dlt.common.schema.utils import get_nested_tables, is_nested_table
from dlt.common.pipeline import pipeline_state as current_pipeline_state, TRefreshMode
from dlt.common.storages.load_package import TLoadPackageDropTablesState
from dlt.common.utils import clone_dict_nested
from dlt.pipeline.exceptions import (
    PipelineNeverRan,
    PipelineStepFailed,
    PipelineHasPendingDataException,
)
from dlt.pipeline.state_sync import force_state_extract
from dlt.pipeline.typing import TPipelineStep
from dlt.pipeline.drop import prepare_drop_resources
from dlt.extract import DltSource

if TYPE_CHECKING:
    from dlt.pipeline import Pipeline


def retry_load(
    retry_on_pipeline_steps: Sequence[TPipelineStep] = ("load",)
) -> Callable[[BaseException], bool]:
    """A retry strategy for Tenacity that, with default setting, will repeat `load` step for all exceptions that are not terminal

    Use this condition with tenacity `retry_if_exception`. Terminal exceptions are exceptions that will not go away when operations is repeated.
    Examples: missing configuration values, Authentication Errors, terminally failed jobs exceptions etc.

    >>> data = source(...)
    >>> for attempt in Retrying(stop=stop_after_attempt(3), retry=retry_if_exception(retry_load(())), reraise=True):
    >>>     with attempt:
    >>>         p.run(data)

    Args:
        retry_on_pipeline_steps (Tuple[TPipelineStep, ...], optional): which pipeline steps are allowed to be repeated. Default: "load"

    """

    def _retry_load(ex: BaseException) -> bool:
        # do not retry in normalize or extract stages
        if isinstance(ex, PipelineStepFailed) and ex.step not in retry_on_pipeline_steps:
            return False
        # a job failure re-raised after a package abort is only in `__cause__`
        return not any(isinstance(e, TerminalException) for e in (ex, ex.__cause__, ex.__context__))

    return _retry_load


def retry_schema_update() -> Callable[[BaseException], bool]:
    """A retry strategy for Tenacity that repeats the `load` step when a schema update fails.

    Schema update errors typically happen when several pipelines run in parallel and race to create the
    same table or add the same column. Retrying is safe: `dlt` re-reads the destination and applies only
    the changes that are still missing. Compose with `retry_load` to also retry other load failures.

    >>> from tenacity import Retrying, stop_after_attempt, retry_if_exception
    >>> from dlt.pipeline.helpers import retry_load, retry_schema_update
    >>> should_retry = retry_if_exception(retry_schema_update()) | retry_if_exception(retry_load(("load", "extract")))
    >>> for attempt in Retrying(stop=stop_after_attempt(5), retry=should_retry, reraise=True):
    >>>     with attempt:
    >>>         pipeline.run(data)
    """

    def _retry_schema_update(ex: BaseException) -> bool:
        # only the load step raises it, as the context of PipelineStepFailed
        return isinstance(ex, SchemaUpdateError) or isinstance(ex.__context__, SchemaUpdateError)

    return _retry_schema_update


class pipeline_drop:
    def __init__(
        self,
        pipeline: "Pipeline",
        resources: Union[Iterable[Union[str, TSimpleRegex]], Union[str, TSimpleRegex]] = (),
        schema_name: Optional[str] = None,
        state_paths: TAnyJsonPath = (),
        drop_all: bool = False,
        state_only: bool = False,
    ) -> None:
        """
        Prepares pipeline drop for a particular source/schema and executes it when called. You can inspect a preview of the
        modifications based on local state via the `info` property; calling this object syncs with the destination and
        recomputes the plan (and `info`) before applying the drop.
        Drop operation is a special pipeline run with attached commands to drop tables corresponding to resources,
        associated pipeline state and to replace schema versions in the destination.

        Args:
            pipeline: Pipeline to drop tables and state from
            resources: List of resources to drop. If empty, no resources are dropped unless `drop_all` is True
            schema_name: Name of the schema to drop tables from. If not specified, the default schema is used
            state_paths: JSON path(s) relative to the source state to drop
            drop_all: Drop all resources and tables in the schema (supersedes `resources` list)
            state_only: Drop only state, not tables
        """
        self.pipeline = pipeline
        self._resources = [resources] if isinstance(resources, str) else list(resources)
        self._schema_name = schema_name
        self._state_paths: TAnyJsonPath = (
            [state_paths]
            if isinstance(state_paths, str) or not isinstance(state_paths, Iterable)
            else list(state_paths)
        )
        self._drop_all = drop_all
        self._state_only = state_only

        self._prepare()

    def _prepare(self) -> None:
        if not self.pipeline.default_schema_name:
            raise PipelineNeverRan(self.pipeline.pipeline_name, self.pipeline.pipelines_dir)
        # clone schema to keep it as original in case we need to restore pipeline schema
        self.schema = self.pipeline.schemas[
            self._schema_name or self.pipeline.default_schema_name
        ].clone()

        drop_result = prepare_drop_resources(
            # create clones to have separate schemas and state
            self.schema.clone(),
            deepcopy(self.pipeline.state),
            self._resources,
            self._state_paths,
            self._drop_all,
            self._state_only,
        )
        # get modified schema and state
        self._new_state = drop_result.state
        self._new_schema = drop_result.schema
        self.info = drop_result.info
        self._modified_tables = drop_result.modified_tables
        self.drop_tables = not self._state_only and bool(self._modified_tables)
        self.drop_state = bool(self._drop_all or self._resources or self._state_paths)

    @property
    def is_empty(self) -> bool:
        return (
            len(self.info["tables"]) == 0
            and len(self.info["state_paths"]) == 0
            and len(self.info["resource_states"]) == 0
        )

    def __call__(self) -> None:
        if (
            self.pipeline.has_pending_data
        ):  # Raise when there are pending extracted/load files to prevent conflicts
            raise PipelineHasPendingDataException(
                self.pipeline.pipeline_name, self.pipeline.pipelines_dir
            )
        # a missing dataset means nothing can be dropped, never reset the pipeline here
        self.pipeline._sync_destination(wipe_missing_dataset=False)

        if not self.pipeline.default_schema_name:
            return  # Destination dataset was wiped; nothing to drop

        # recompute drop plan from the synced state and schema so newer destination state
        # and schema updates are not overwritten by stale local copies
        self._prepare()

        if not self.drop_state and not self.drop_tables:
            return  # Nothing to drop

        self._new_schema._bump_version()
        new_state = deepcopy(self._new_state)
        force_state_extract(new_state)

        self.pipeline._save_and_extract_state_and_schema(
            new_state,
            schema=self._new_schema,
            load_package_state_update=(
                {"dropped_tables": self._modified_tables} if self.drop_tables else None
            ),
        )

        self.pipeline.normalize()
        try:
            self.pipeline.load()
        except Exception:
            # delete pending packages so the command can run again; state and schema are
            # restored below, so a full abort (which also re-loads) must not run here
            self.pipeline._delete_pending_packages()
            with self.pipeline.managed_state() as state:
                force_state_extract(state)
            # Restore original schema file so all tables are known on next run
            self.pipeline.schemas.save_schema(self.schema)
            raise


def prepare_refresh_source(
    pipeline: "Pipeline",
    source: DltSource,
    refresh: TRefreshMode,
    sources: Sequence[DltSource] = (),
) -> TLoadPackageDropTablesState:
    """Prepare refresh mode on the given source, updating the provided `schema` and pipeline state
       to reflect tables being dropped/truncated and associated resources state. Refreshes also those
       of `sources` that share the schema with `source`.

       Behavior depends in `refresh` mode:
       * `drop_sources` - all tables generated by resources in `source` will be dropped, source state will be wiped.
       * `drop_resources` - tables generated by resources that are actually selected in `source` will be dropped and associated resources stare will be wiped.
       * `drop_data` - tables generated by resources that are actually selected in `source` will be truncated and associated resources stare will be wiped.

    Returns:
        The new load package state containing tables that need to be dropped/truncated.
    """
    pipeline_state, _ = current_pipeline_state(pipeline._container)
    _resources_to_drop: Set[str] = set()
    if refresh != "drop_sources":
        _resources_to_drop = {
            r.name
            for s in (source, *sources)
            if s.schema.name == source.schema.name
            for r in s.resources.extracted
        }
    only_truncate = refresh == "drop_data"

    drop_result = prepare_drop_resources(
        # do not clone the schema, change in place
        source.schema,
        # do not clone the state, change in place
        pipeline_state,
        resources=_resources_to_drop,
        drop_all=refresh == "drop_sources",
        state_paths="*" if refresh == "drop_sources" else [],
        state_only=only_truncate,
    )
    if refresh == "drop_resources" and drop_result.info["tables"]:
        # like on the first run, dropped tables start from their import schema definition
        import_schema = pipeline._schema_storage.load_import_schema(source.schema.name)
        if import_schema:
            add_import_tables(source.schema, import_schema, drop_result.info["tables"])
    load_package_state: TLoadPackageDropTablesState = {"refresh": refresh}
    if drop_result.modified_tables:
        if only_truncate:
            load_package_state["truncated_tables"] = drop_result.modified_tables
        else:
            load_package_state["dropped_tables"] = drop_result.modified_tables
            # if any tables should be dropped, we force state to extract
            force_state_extract(pipeline_state)
    return load_package_state


def add_import_tables(schema: Schema, import_schema: Schema, table_names: Sequence[str]) -> None:
    """Adds tables `table_names` of `import_schema` to `schema`, parents before nested tables."""
    for table in import_schema.data_tables(include_incomplete=True):
        if is_nested_table(table):
            continue
        for chain_table in get_nested_tables(import_schema.tables, table["name"]):
            if chain_table["name"] in table_names:
                schema.update_table(clone_dict_nested(chain_table))  # type: ignore[type-var]
