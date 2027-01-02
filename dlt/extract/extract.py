import contextlib
from collections.abc import Sequence as C_Sequence
from copy import copy
from itertools import chain
from typing import Iterator, List, Dict, Any, Mapping, Optional, Sequence, Tuple, cast
import yaml

from dlt.common import logger
from dlt.common.configuration.container import Container
from dlt.common.configuration.exceptions import ConfigurationException
from dlt.common.configuration.resolve import inject_section, resolve_configuration
from dlt.common.configuration.specs import ConfigSectionContext, known_sections
from dlt.common.data_writers.writers import TDataItemFormat
from dlt.common.metrics import (
    EMPTY_DATA_WRITER_METRICS,
    DataWriterAndCustomMetrics,
    TDataLocation,
    aggregate_job_metrics,
)
from dlt.common.pipeline import (
    ExtractDataInfo,
    ExtractInfo,
    ExtractMetrics,
    SupportsPipeline,
    WithStepInfo,
)
from dlt.common.normalizers.json import helpers as normalize_helpers
from dlt.common.typing import TColumnNames, TLoaderFileFormat, TTableHintTemplate
from dlt.common.runners.configuration import PoolRunnerConfiguration
from dlt.common.runtime import signals
from dlt.common.runtime.collector import Collector, NULL_COLLECTOR
from dlt.common.schema import Schema, utils
from dlt.common.schema.typing import (
    TAnySchemaColumns,
    TPartialTableSchema,
    TSchemaContract,
    TTableFormat,
    TTableSchema,
    TWriteDispositionConfig,
)
from dlt.common.storages import NormalizeStorageConfiguration, LoadPackageInfo, SchemaStorage
from dlt.common.storages.job_metrics import merge_metrics, metrics_by_job, metrics_by_table
from dlt.common.storages.load_package import (
    LoadPackageStateInjectableContext,
    TLoadPackageState,
    commit_load_package_state,
)
from dlt.common.utils import (
    get_callable_name,
    get_full_obj_class_name,
    group_dict_of_lists,
    is_interactive,
    update_dict_nested,
)

from dlt.extract.decorators import (
    _DltSingleSource,
    SourceInjectableContext,
    SourceSchemaInjectableContext,
)
from dlt.extract.exceptions import (
    DataItemRequiredForDynamicTableHints,
    ExtraPlaceholderError,
    ResourcesNotFoundError,
    UnknownSourceReference,
)
from dlt.extract.incremental import IncrementalResourceWrapper
from dlt.extract.items import TableNameMeta
from dlt.extract.items_transform import ItemTransform
from dlt.extract.pipe_iterator import PipeIterator
from dlt.extract.source import DltSource
from dlt.extract.reference import SourceReference, SourceFactory
from dlt.extract.resource import DltResource
from dlt.extract.storage import ExtractStorage
from dlt.extract.extractors import ObjectExtractor, ArrowExtractor, Extractor, ModelExtractor
from dlt.extract.state import reset_resource_state
from dlt.extract.utils import (
    get_data_item_format,
    get_unbalanced_files_warning,
    make_schema_with_default_name,
)


def select_schema(pipeline: SupportsPipeline, sources: Sequence[DltSource] = ()) -> Schema:
    """Selects the default schema of `pipeline`. In a new pipeline the first of `sources` gives it.

    Use a clone that will get discarded if extraction fails
    """
    # take pipeline schema to make newest version visible to the resources
    if pipeline.default_schema_name:
        default_schema = pipeline.schemas[pipeline.default_schema_name]
    elif sources:
        default_schema = sources[0].schema
    else:
        return Schema(make_schema_with_default_name(pipeline.pipeline_name))
    # clones with name which will drop previous hashes
    schema_ = default_schema.clone(with_name=default_schema.name)
    # delete data tables
    schema_.drop_tables(schema_.data_table_names(include_incomplete=True))
    return schema_


def data_to_sources(
    data: Any,
    pipeline: SupportsPipeline,
    *,
    schema: Schema = None,
    table_name: str = None,
    parent_table_name: str = None,
    write_disposition: TWriteDispositionConfig = None,
    columns: TAnySchemaColumns = None,
    primary_key: TColumnNames = None,
    table_format: TTableFormat = None,
    schema_contract: TSchemaContract = None,
    loader_file_format: TLoaderFileFormat = None,
) -> List[DltSource]:
    """Creates a list of sources for data items present in `data` and applies specified hints to all resources.

    `data` may be a DltSource, DltResource, a list of those or any other data type accepted by pipeline.run

    The returned list keeps the order of `data`, with sources of the same schema next to each other.
    """

    def apply_hint_args(resource: DltResource) -> None:
        resource.apply_hints(
            table_name=table_name,
            parent_table_name=parent_table_name,
            write_disposition=write_disposition,
            columns=columns,
            primary_key=primary_key,
            schema_contract=schema_contract,
            table_format=table_format,
            file_format=loader_file_format,
        )

    def apply_settings(source_: DltSource) -> None:
        # apply schema contract settings
        if schema_contract:
            source_.schema_contract = schema_contract

    # a list of sources or a list of resources may be passed as data
    sources: List[DltSource] = []
    resources: Dict[str, List[DltResource]] = {}
    data_resources: List[DltResource] = []

    def append_data(data_item: Any) -> None:
        if isinstance(data_item, DltSource):
            # if schema is explicit then override source schema
            if schema:
                data_item.schema = schema
            sources.append(data_item)
        elif isinstance(data_item, DltResource):
            # many resources with the same name may be present
            r_ = resources.setdefault(data_item.name, [])
            r_.append(data_item)
        elif isinstance(data_item, SourceFactory):
            source = data_item()
            if schema:
                source.schema = schema
            sources.append(source)
        else:
            # iterator/iterable/generator
            # create resource first without table template
            data_resources.append(
                DltResource.from_data(data_item, name=table_name, section=pipeline.pipeline_name)
            )

    if isinstance(data, C_Sequence) and len(data) > 0:
        # if first element is source or resource
        if isinstance(data[0], (DltResource, DltSource)):
            for item in data:
                append_data(item)
        else:
            append_data(data)
    elif isinstance(data, str):
        # TODO: also recognize typical uris like file:// or postgresql://
        # resolve as source reference
        try:
            # get factory and obtain instance of DltSource
            data = SourceReference.from_reference(data)
        except UnknownSourceReference:
            logger.warning(
                "The string you passed as data could not be parsed as valid source reference (ie."
                " `sql_database`)"
            )
        append_data(data)
    else:
        append_data(data)

    # add all appended resource instances in one source
    if resources:
        # decompose into groups so at most single resource with a given name belongs to a group
        for r_ in group_dict_of_lists(resources):
            # wrap into resources with following rules
            # 1. single resource carries its section into source
            # 2. group of resources in the same section carry the section into source
            # 3. resources from different sections: section is pipeline name
            # 4. resources always join default pipeline schema

            r_s = list(r_.values())
            sections = set([r.section for r in r_s])
            section: str = None
            if len(sections) == 1:
                section = iter(sections).__next__()
            section = section or pipeline.pipeline_name
            if len(r_s) == 1:
                # single resource source
                sources.append(
                    _DltSingleSource(schema or select_schema(pipeline, sources), section, r_s)
                )
            else:
                sources.append(DltSource(schema or select_schema(pipeline, sources), section, r_s))

    # add all the appended data-like items in one source
    if data_resources:
        sources.append(
            DltSource(
                schema or select_schema(pipeline, sources), pipeline.pipeline_name, data_resources
            )
        )

    # apply hints and settings
    for source in sources:
        apply_settings(source)
        for resource in source.resources.extracted:
            apply_hint_args(resource)

    # sources that share a schema share a load package so they must extract one after another
    schema_sources: Dict[str, List[DltSource]] = {}
    for source in sources:
        schema_sources.setdefault(source.schema.name, []).append(source)
    return list(chain.from_iterable(schema_sources.values()))


def describe_extract_data(data: Any) -> List[ExtractDataInfo]:
    """Extract source and resource names from data passed to extract"""
    data_info: List[ExtractDataInfo] = []

    def add_item(item: Any) -> bool:
        if isinstance(item, (DltResource, DltSource)):
            # record names of sources/resources
            data_info.append(
                {
                    "name": item.name,
                    "data_type": "resource" if isinstance(item, DltResource) else "source",
                }
            )
            return False
        else:
            # skip None
            if data is not None:
                # any other data type does not have a name - just type
                data_info.append({"name": "", "data_type": type(item).__name__})
            return True

    item: Any = data
    if isinstance(data, C_Sequence) and len(data) > 0:
        for item in data:
            # add_item returns True if non named item was returned. in that case we break
            if add_item(item):
                break
        return data_info

    add_item(item)
    return data_info


def get_variant_name(schema: Schema, resource: DltResource, table_name: str) -> Optional[str]:
    """Returns the raw name of a variant declared on `resource` that generates `table_name`,
    matched by normalized name."""
    for variant_name in resource._hints_variants:
        if (
            normalize_helpers.normalize_table_identifier(schema, schema.naming, variant_name)
            == table_name
        ):
            return variant_name
    return None


def get_fresh_write_disposition(
    schema: Schema, resource: DltResource, table: TTableSchema
) -> Optional[TWriteDispositionConfig]:
    """Computes updated write disposition based on write disposition hint in resource and actual table definition."""

    # NOTE: this could be converted into a full schema update for tables that didn't receive data but several
    # improvements should be made. ie. all variant tables must be defined upfront and not come with the data
    # this is not checked by compute_tables and not checked when schema is merged

    wd_config: TTableHintTemplate[TWriteDispositionConfig] = None
    table_path = schema.naming.break_path(table["name"])
    # recognize variants by the `variant_name` hint or by normalized name lookup (schemas
    # created before the hint was introduced)
    if variant_name := (
        table.get("variant_name") or get_variant_name(schema, resource, table["name"])
    ):
        # variant table: take the write disposition declared on the variant hints. a variant
        # that is not re-declared keeps the stored disposition
        wd_config = (resource._hints_variants.get(variant_name) or {}).get("write_disposition")
    elif len(table_path) > 1:
        # pseudo-root (nested table broken out by a primary key): recompute the schema
        root_table_name = table_path[0]
        if root_table_schema := schema.tables.get(root_table_name):
            variant_name = root_table_schema.get("variant_name") or get_variant_name(
                schema, resource, root_table_name
            )
            # if root table is a variant it must be re-declared
            if variant_name and variant_name not in resource._hints_variants:
                # correct computation won't be possible
                return None
            with contextlib.suppress(DataItemRequiredForDynamicTableHints):
                for table_name, _, hints in resource.get_nested_hints(
                    root_table_name,
                    schema.naming,
                    item=None,
                    meta=TableNameMeta(variant_name) if variant_name else None,
                ):
                    if table_name == table["name"]:
                        wd_config = hints.get("write_disposition")
                        break
    else:
        # static table definition
        wd_config = resource.write_disposition

    if wd_config is not None:
        if callable(wd_config):
            wd_config = None
        elif isinstance(wd_config, str):
            wd_config = {"disposition": wd_config}
    return wd_config


def _replace_callables_with_names(value: Any) -> Any:
    """Returns a copy of nested dicts and lists of `value` with callables replaced by their
    names."""
    if callable(value):
        return get_callable_name(value)
    if isinstance(value, dict):
        return {k: _replace_callables_with_names(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_replace_callables_with_names(v) for v in value]
    return value


def _hints_for_trace(hints: Mapping[str, Any]) -> Dict[str, Any]:
    """Returns `hints` of a resource or a nested table in a form that the trace can pickle and
    dump to JSON."""
    trace_hints: Dict[str, Any] = {}
    for name, hint in hints.items():
        if hint is None or name == "validator":
            continue
        if name == "incremental":
            # represent incremental as dictionary (it derives from BaseConfiguration)
            if isinstance(hint, IncrementalResourceWrapper):
                hint = hint.incremental
            # sometimes internal incremental is not bound
            if hint:
                trace_hints[name] = dict(hint)
        elif name == "original_columns":
            # this is original type of the columns ie. Pydantic model
            trace_hints[name] = get_full_obj_class_name(hint)
        elif callable(hint):
            trace_hints[name] = get_callable_name(hint)
        elif name == "columns":
            if hint:
                trace_hints[name] = yaml.dump(
                    hint, allow_unicode=True, default_flow_style=False, sort_keys=False
                )
        elif name == "write_disposition" and isinstance(hint, dict):
            trace_hints[name] = _replace_callables_with_names(hint)
            # a user named placeholder would add a trace column, an entry adds a row
            if placeholders := trace_hints[name].get("extra_placeholders"):
                trace_hints[name]["extra_placeholders"] = [
                    {"name": k, "value": v} for k, v in placeholders.items()
                ]
        elif name == "nested_hints":
            # a path is a tuple of identifiers and JSON keys are strings, so the trace lists them
            trace_hints[name] = [
                {"path": [path] if isinstance(path, str) else list(path), **_hints_for_trace(h)}
                for path, h in hint.items()
            ]
        else:
            # ie. `extra_placeholders` in write dispositions
            trace_hints[name] = _replace_callables_with_names(hint)
    return trace_hints


class Extract(WithStepInfo[ExtractMetrics, ExtractInfo]):
    original_data: Any
    """Original data from which the extracted DltSource was created. Will be used to describe in extract info"""

    _last_extractors: Dict[TDataItemFormat, Extractor] = None
    """Most recently used extractors"""

    def __init__(
        self,
        schema_storage: SchemaStorage,
        normalize_storage_config: NormalizeStorageConfiguration,
        collector: Collector = NULL_COLLECTOR,
        original_data: Any = None,
    ) -> None:
        """optionally saves originally extracted `original_data` to generate extract info"""
        self.collector = collector
        self.schema_storage = schema_storage
        self.extract_storage = ExtractStorage(normalize_storage_config)
        # TODO: this should be passed together with DltSource to extract()
        self.original_data: Any = original_data
        super().__init__()

    def _compute_metrics(self, load_id: str, source: DltSource) -> ExtractMetrics:
        job_metrics = metrics_by_job(self.extract_storage.closed_files(load_id))
        table_metrics = metrics_by_table(job_metrics)

        # aggregate by resource name
        def _get_all_resource_custom_metrics(resource_name: str) -> Dict[str, Any]:
            all_custom_metrics = source.resources[resource_name].custom_metrics
            for step in source.resources[resource_name]._pipe.steps:
                if isinstance(step, ItemTransform):
                    all_custom_metrics = update_dict_nested(all_custom_metrics, step.custom_metrics)
            return all_custom_metrics

        resource_agg = aggregate_job_metrics(
            table_metrics,
            lambda table_name: source.schema.get_table(table_name)["resource"],
        )
        # a `with_table_name` mark may store another resource with the table
        if missing_resources := set(resource_agg).difference(source.resources.keys()):
            raise ResourcesNotFoundError(
                source.name, set(source.resources.keys()), missing_resources
            )
        resource_metrics = {
            resource_name: DataWriterAndCustomMetrics(
                *metrics,
                custom_metrics=_get_all_resource_custom_metrics(resource_name),
            )
            for resource_name, metrics in resource_agg.items()
        }
        # backfill resources that produced no writer output but carry custom metrics
        # (e.g. every item was filtered out) so `add_metrics` /
        # `dlt.current.resource_metrics()` counters are not silently dropped
        for resource_name in source.selected_resources:
            if resource_name in resource_metrics:
                continue
            custom = _get_all_resource_custom_metrics(resource_name)
            if custom:
                resource_metrics[resource_name] = DataWriterAndCustomMetrics(
                    *EMPTY_DATA_WRITER_METRICS,
                    custom_metrics=custom,
                )
        # collect resource hints
        clean_hints: Dict[str, Dict[str, Any]] = {}
        for resource in source.selected_resources.values():
            resource_hints = copy(resource._hints) or resource.compute_table_schema()
            if resource.incremental and "incremental" not in resource_hints:
                resource_hints["incremental"] = resource.incremental  # type: ignore
            clean_hints[resource.name] = _hints_for_trace(resource_hints)

        inputs: List[TDataLocation] = []
        source_ref = source._factory.ref.ref if source._factory and source._factory.ref else None
        for resource in {r._pipe.instance_id: r for r in source.resources.extracted}.values():
            if resource.inputs:
                inputs.extend(
                    {**location, "resource_name": resource.name} for location in resource.inputs
                )
            # a transformer reads from its parent, which is an edge in the dag, not a location
            elif not resource.is_transformer and (code_ref := source_ref or resource._code_ref):
                inputs.append(
                    {"kind": "code", "location": code_ref, "resource_name": resource.name}
                )

        return {
            "started_at": None,
            "finished_at": None,
            "schema_name": source.schema.name,
            "job_metrics": {job.job_id(): metrics for job, metrics in job_metrics.items()},
            "table_metrics": table_metrics,
            "resource_metrics": resource_metrics,
            "dag": source.resources.selected_dag,
            "hints": clean_hints,
            "inputs": inputs,
        }

    def _handle_empty_tables(
        self, source: DltSource, extractors: Dict[TDataItemFormat, Extractor]
    ) -> None:
        """Tables that are present in schema and in extracted resources but without data items require special handling"""
        schema = source.schema
        json_extractor = extractors["object"]
        tables_with_items = set().union(*[e.tables_with_items for e in extractors.values()])
        computed_tables = set().union(*[e.computed_tables for e in extractors.values()])
        # find REPLACE resources that yielded no data and register their tables for truncation;
        # tables that never saw data are excluded (nothing to truncate)
        data_tables = {t["name"]: t for t in schema.data_tables(seen_data_only=True)}
        tables_by_resources = utils.group_tables_by_resource(data_tables)
        for resource in source.resources.selected.values():
            if resource.name not in tables_by_resources:
                continue
            # dynamic write dispositions can't be handled here
            resource_write_disposition = resource.write_disposition_shorthand
            if resource_write_disposition is None:
                continue
            for table in tables_by_resources[resource.name]:
                table_name = table["name"]
                # we only need to handle root tables
                if utils.is_nested_table(table) or table_name in tables_with_items:
                    continue

                # truncate tables only for resources marked as "replace"
                if resource_write_disposition != "replace":
                    continue

                # compute the current write disposition in memory
                if table_name not in computed_tables:
                    wd_config = get_fresh_write_disposition(schema, resource, table)
                    disposition = (
                        wd_config["disposition"]
                        if isinstance(wd_config, dict)
                        # fall back to the stored disposition when it can't be re-derived
                        else (wd_config or table.get("write_disposition"))
                    )
                    # apply the fresh disposition so the load package schema replaces the table
                    if disposition == "replace" and table.get("write_disposition") != "replace":
                        partial_table: Dict[str, Any] = {
                            "name": table_name,
                            "columns": {},
                            "write_disposition": wd_config,
                        }
                        resource._merge_write_disposition_dict(partial_table)
                        schema.update_table(cast(TPartialTableSchema, partial_table))
                else:
                    disposition = table.get("write_disposition")

                # table itself must accept replace
                if disposition == "replace":
                    # write empty file so a replace root is truncated even though it received no data
                    json_extractor.write_empty_items_file(table_name)

        # collect tables that received empty materialized lists and had no items
        tables_with_empty = (
            set()
            .union(*[e.tables_with_empty for e in extractors.values()])
            .difference(tables_with_items)
        )
        for table_name in tables_with_empty:
            json_extractor.write_empty_items_file(table_name)

    def _resolve_extra_placeholders(
        self,
        source: DltSource,
        extractors: Dict[TDataItemFormat, Extractor],
        state: TLoadPackageState,
    ) -> None:
        """Stores the values of `extra_placeholders` and the `scd2` boundary of the merge write
        dispositions in the load package, by root table and pseudo-root. Callable values receive
        the resource and the table name.
        """
        schema = source.schema
        # an empty materialized table also gets a job, so its merge needs the values too
        tables_with_jobs = set().union(
            *[e.tables_with_items | e.tables_with_empty for e in extractors.values()]
        )
        for root_table_name in tables_with_jobs:
            root_table = schema.tables.get(root_table_name)
            if root_table is None or utils.is_nested_table(root_table):
                continue
            resource = source.resources.get(root_table.get("resource"))
            if resource is None:
                continue
            # a variant that is not declared anymore falls back to the resource hints
            variant_name = root_table.get("variant_name")
            placeholders = resource.get_extra_placeholders(
                root_table_name,
                schema.naming,
                TableNameMeta(variant_name) if variant_name else None,
            )
            for table_name, extra_placeholders in placeholders.items():
                table = schema.tables.get(table_name)
                # a pseudo-root (nested table broken out by a key) merges on its own
                if table is None or utils.is_nested_table(table):
                    continue
                values: Dict[str, Any] = {}
                for name, value in extra_placeholders.items():
                    if callable(value):
                        try:
                            value = value(resource, table_name)
                        except Exception as ex:
                            raise ExtraPlaceholderError(resource.name, table_name, name, ex) from ex
                    values[name] = value
                state.setdefault("placeholders", {})[table_name] = values

    def _extract_single_source(
        self,
        load_id: str,
        source: DltSource,
        *,
        max_parallel_items: int,
        workers: int,
        package_state: TLoadPackageState,
    ) -> None:
        schema = source.schema
        collector = self.collector
        extractors: Dict[TDataItemFormat, Extractor] = {
            "object": ObjectExtractor(
                load_id, self.extract_storage.item_storages["object"], schema, collector=collector
            ),
            "arrow": ArrowExtractor(
                load_id, self.extract_storage.item_storages["arrow"], schema, collector=collector
            ),
            "model": ModelExtractor(
                load_id, self.extract_storage.item_storages["model"], schema, collector=collector
            ),
        }
        # make sure we close storage on exception
        with collector(f"Extract {source.name}"):
            with self.manage_writers(load_id, source):
                # yield from all selected pipes
                with PipeIterator.from_pipes(
                    source.resources.selected_pipes,
                    max_parallel_items=max_parallel_items,
                    workers=workers,
                ) as pipes:
                    left_gens = total_gens = len(pipes._sources)
                    collector.update("Resources", 0, total_gens)
                    for pipe_item in pipes:
                        curr_gens = len(pipes._sources)
                        if left_gens > curr_gens:
                            delta = left_gens - curr_gens
                            left_gens -= delta
                            collector.update("Resources", delta)

                        # kill extraction if signalled
                        signals.raise_if_signalled()

                        resource = source.resources.with_pipe(pipe_item.pipe)
                        item_format = get_data_item_format(pipe_item.item)
                        extractors[item_format].write_items(
                            resource, pipe_item.item, pipe_item.meta
                        )

                    self._handle_empty_tables(source, extractors)
                    self._resolve_extra_placeholders(source, extractors, package_state)
                    self._last_extractors = extractors
                    if left_gens > 0:
                        # go to 100%
                        collector.update("Resources", left_gens)

    @contextlib.contextmanager
    def manage_writers(self, load_id: str, source: DltSource) -> Iterator[ExtractStorage]:
        self._step_info_start_load_id(load_id)
        # self.current_source = source
        try:
            yield self.extract_storage
        except Exception:
            # kill writers without flushing the content
            self.extract_storage.close_writers(load_id, skip_flush=True)
            raise
        else:
            self.extract_storage.close_writers(load_id)
        finally:
            # gather metrics when storage is closed
            self.gather_metrics(load_id, source)

    def gather_metrics(self, load_id: str, source: DltSource) -> None:
        # NOTE: there may be more than one extract run per load id: ie. the resource and then dlt state
        # so metrics are immutable here and will be appended
        self._step_info_update_metrics(
            load_id, self._compute_metrics(load_id, source), immutable=True
        )
        self._step_info_complete_load_id(load_id)
        # remove the metrics of files processed in this extract run
        self.extract_storage.remove_closed_files(load_id)

    def extract(
        self,
        source: DltSource,
        max_parallel_items: int,
        workers: int,
        load_package_state_update: Optional[TLoadPackageState] = None,
    ) -> str:
        # generate load package to be able to commit all the sources together later
        load_id = self.extract_storage.create_load_package(
            source.schema, reuse_exiting_package=True
        )
        with (
            Container().injectable_context(SourceSchemaInjectableContext(source.schema)),
            Container().injectable_context(SourceInjectableContext(source)),
            Container().injectable_context(
                LoadPackageStateInjectableContext(
                    load_id=load_id, storage=self.extract_storage.new_packages
                )
            ) as load_package,
        ):
            # inject the config section with the current source name
            with inject_section(
                ConfigSectionContext(
                    sections=(known_sections.SOURCES, source.section, source.name),
                    source_state_key=source.name,
                )
            ):
                if load_package_state_update:
                    load_package.state.update(load_package_state_update)

                # reset resource states, the `extracted` list contains all the explicit resources and all their parents
                for resource in source.resources.extracted:
                    if resource.write_disposition_shorthand != "replace":
                        continue
                    write_disposition = resource.write_disposition
                    # the dict form keeps the state unless exclude_resource_state is False
                    if isinstance(write_disposition, dict) and write_disposition.get(
                        "exclude_resource_state", True
                    ):
                        continue
                    reset_resource_state(resource.name)

                self._extract_single_source(
                    load_id,
                    source,
                    max_parallel_items=max_parallel_items,
                    workers=workers,
                    package_state=load_package.state,
                )
                commit_load_package_state()
        return load_id

    def commit_packages(self) -> None:
        """Commits all extracted packages to normalize storage"""
        # commit load packages
        for load_id, metrics in self._load_id_metrics.items():
            self.extract_storage.commit_new_load_package(
                load_id, self.schema_storage[metrics[0]["schema_name"]]
            )
        # all load ids got processed, cleanup empty folder
        self.extract_storage.delete_empty_extract_folder()

    def warn_on_unbalanced_files(self, pipeline_name: str) -> None:
        """Warns for each extracted load package whose files leave normalize workers mostly idle"""
        try:
            self._warn_on_unbalanced_files(pipeline_name)
        except Exception as ex:
            # a diagnostic must not fail the extract step
            logger.warning(f"Could not check the balance of extracted files: {ex}")

    def _warn_on_unbalanced_files(self, pipeline_name: str) -> None:
        # `Pipeline.normalize` runs a single worker in interactive sessions
        if is_interactive():
            return
        try:
            # resolve only the workers of the normalize pool, other fields belong to normalize
            normalize_workers = resolve_configuration(
                PoolRunnerConfiguration(workers=1),
                sections=(known_sections.NORMALIZE,),
                accept_partial=True,
            ).workers
        except ConfigurationException:
            return
        if not normalize_workers:
            return
        object_storage = self.extract_storage.item_storages["object"]
        for load_id, metrics in self._load_id_metrics.items():
            schema = self.schema_storage[metrics[0]["schema_name"]]
            files = [m for step in metrics for m in step["job_metrics"].values()]
            file_limits: Dict[str, Tuple[Optional[int], Optional[int]]] = {}
            for table_name in merge_metrics(step["table_metrics"] for step in metrics):
                _, writer = object_storage.get_active_writer(load_id, schema.name, table_name)
                if writer:
                    file_limits[table_name] = (writer.file_max_items, writer.file_max_bytes)
            message = get_unbalanced_files_warning(
                pipeline_name,
                load_id,
                files,
                file_limits,
                schema.dlt_table_names(),
                normalize_workers,
            )
            if message:
                logger.warning(message)

    def get_step_info(self, pipeline: SupportsPipeline) -> ExtractInfo:
        load_ids = list(self._load_id_metrics.keys())
        load_packages: List[LoadPackageInfo] = []
        metrics: Dict[str, List[ExtractMetrics]] = {}
        for load_id in self._load_id_metrics.keys():
            load_package = self.extract_storage.get_load_package_info(load_id)
            load_packages.append(load_package)
            metrics[load_id] = self._step_info_metrics(load_id)
        return ExtractInfo(
            pipeline,
            metrics,
            describe_extract_data(self.original_data),
            load_ids,
            load_packages,
            pipeline.first_run,
        )
