import os
from copy import copy
from typing import Dict, Optional, Tuple, cast

import dlt
from dlt.common.pendulum import pendulum
from dlt.common.typing import DictStrAny
from dlt.common.schema.typing import PIPELINE_STATE_TABLE_NAME
from dlt.common.schema.utils import pipeline_state_table
from dlt.common.destination import Destination
from dlt.common.destination.client import WithStateSync, StateInfo
from dlt.common.versioned_state import (
    generate_state_version_hash,
    bump_state_version_if_modified,
    default_versioned_state,
    compress_state,
    decompress_state,
)
from dlt.common.pipeline import TPipelineState
from dlt.common.storages.load_package import TPipelineStateDoc
from dlt.extract import DltResource

from dlt.pipeline.exceptions import (
    PipelineStateEngineNoUpgradePathException,
)

PIPELINE_STATE_ENGINE_VERSION = 4
LOAD_PACKAGE_STATE_KEY = "pipeline_state"


def generate_pipeline_state_version_hash(state: TPipelineState) -> str:
    return generate_state_version_hash(state, exclude_attrs=["_local"])


def bump_pipeline_state_version_if_modified(state: TPipelineState) -> Tuple[int, str, str]:
    return bump_state_version_if_modified(state, exclude_attrs=["_local"])


def mark_state_extracted(state: TPipelineState, hash_: str) -> None:
    """Marks state as extracted by setting last extracted hash to hash_ (which is current version_hash)

    `_last_extracted_hash` is kept locally and never synced with the destination
    """
    state["_local"]["_last_extracted_at"] = pendulum.now()
    state["_local"]["_last_extracted_hash"] = hash_


def force_state_extract(state: TPipelineState) -> None:
    """Forces `state` to be extracted by removing local information on the most recent extraction"""
    state["_local"].pop("_last_extracted_at", None)
    state["_local"].pop("_last_extracted_hash", None)


def migrate_pipeline_state(
    pipeline_name: str, state: DictStrAny, from_engine: int, to_engine: int
) -> TPipelineState:
    if from_engine == to_engine:
        return cast(TPipelineState, state)
    if from_engine == 1 and to_engine > 1:
        state["_local"] = {}
        from_engine = 2
    if from_engine == 2 and to_engine > 2:
        # you may want to recompute hash
        state["_version_hash"] = generate_pipeline_state_version_hash(state)  # type: ignore[arg-type]
        from_engine = 3
    if from_engine == 3 and to_engine > 3:
        if state.get("destination"):
            state["destination_type"] = state["destination"]
            state["destination_name"] = Destination.to_name(state["destination"])
            del state["destination"]
        if state.get("staging"):
            state["staging_type"] = state["staging"]
            state["staging_name"] = Destination.to_name(state["staging"])
            del state["staging"]
        from_engine = 4
    # change the state but do not bump engine version as long as changes are backward compatible
    if from_engine == 4:
        # remove destination name if equals to destination type
        if destination_type := state.get("destination_type"):
            if Destination.to_name(destination_type) == state.get("destination_name"):
                state["destination_name"] = None
        if staging_type := state.get("staging_type"):
            if Destination.to_name(staging_type) == state.get("staging_name"):
                state["staging_name"] = None

    # check state engine
    if from_engine != to_engine:
        raise PipelineStateEngineNoUpgradePathException(
            pipeline_name, state["_state_engine_version"], from_engine, to_engine
        )
    state["_state_engine_version"] = from_engine
    return cast(TPipelineState, state)


def migrate_state_to_current(pipeline_name: str, state: DictStrAny) -> TPipelineState:
    """Migrates a decoded state dict from its own engine version to the current one."""
    return migrate_pipeline_state(
        pipeline_name, state, state["_state_engine_version"], PIPELINE_STATE_ENGINE_VERSION
    )


def state_doc(state: TPipelineState, load_id: str = None) -> TPipelineStateDoc:
    state = copy(state)
    state.pop("_local")
    state_str = compress_state(state)
    info = StateInfo(
        version=state["_state_version"],
        engine_version=state["_state_engine_version"],
        pipeline_name=state["pipeline_name"],
        state=state_str,
        created_at=pendulum.now(),
        version_hash=state["_version_hash"],
        _dlt_load_id=load_id,
    )
    return info.as_doc()


def state_resource(state: TPipelineState, load_id: str) -> Tuple[DltResource, TPipelineStateDoc]:
    doc = state_doc(state, load_id)
    state_table = pipeline_state_table()
    return (
        dlt.resource(
            [doc],
            name=PIPELINE_STATE_TABLE_NAME,
            write_disposition=state_table["write_disposition"],
            file_format=state_table["file_format"],
            columns=state_table["columns"],
        ),
        doc,
    )


def load_pipeline_state_from_destination(
    pipeline_name: str, client: WithStateSync
) -> TPipelineState:
    # NOTE: if dataset or table holding state does not exist, the sql_client will rise DestinationUndefinedEntity. caller must handle this
    state = client.get_stored_state(pipeline_name)
    if not state:
        return None
    s = decompress_state(state.state)
    return migrate_state_to_current(pipeline_name, s)


def combine_pipeline_states(
    main_state: TPipelineState,
    schema_states: Dict[str, Optional[TPipelineState]],
    local_state: Optional[TPipelineState],
) -> TPipelineState:
    """Combines the local state of a pipeline with its states stored in several datasets.

    The source state of each schema in `schema_states` comes from the state given there or from
    `local_state` if it is newer. A schema with `None` loses its source state. All the rest comes
    from the newest state.
    """
    states = [state for state in (main_state, *schema_states.values(), local_state) if state]
    # on equal versions `max` takes the first one
    state = max(states, key=lambda s: s["_state_version"])
    sources = dict(state.get("sources") or {})
    for schema_name, schema_state in schema_states.items():
        source_state = None
        if schema_state:
            newer_state = max(
                [schema_state, local_state or schema_state], key=lambda s: s["_state_version"]
            )
            source_state = (newer_state.get("sources") or {}).get(schema_name)
        if source_state is None:
            sources.pop(schema_name, None)
        else:
            sources[schema_name] = source_state
    if sources != (state.get("sources") or {}):
        state = copy(state)
        state["sources"] = sources
        state["_version_hash"] = generate_pipeline_state_version_hash(state)
    return state


def default_pipeline_state() -> TPipelineState:
    return {
        **default_versioned_state(),
        "_state_engine_version": PIPELINE_STATE_ENGINE_VERSION,
        "_local": {
            "first_run": True,
            "_dev_mode": False,
            # keep the initial run dir when the pipeline was created
            "initial_cwd": os.path.abspath(dlt.current.run_context().local_dir),
        },
    }
