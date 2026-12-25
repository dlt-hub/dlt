import asyncio
import contextlib
import io
from multiprocessing.dummy import DummyProcess
import pathlib
import pickle
import subprocess
from concurrent.futures import ThreadPoolExecutor
import itertools
import logging
import os, sys
import random
import shutil
import threading
from time import sleep
from typing import Any, Callable, ContextManager, Dict, List, Tuple, Type, cast, Optional, Set
from tenacity import retry_if_exception, Retrying, stop_after_attempt
from unittest.mock import patch
import pytest

import dlt
from dlt.common import json, pendulum, Decimal
from dlt.common.configuration import resolve
from dlt.common.configuration.specs.pluggable_run_context import PluggableRunContext
from dlt.common.known_env import DLT_DATA_DIR, DLT_LOCAL_DIR
from dlt.common.storages import FileStorage, LiveSchemaStorage, LoadStorage, SchemaStorage
from dlt.common.storages.exceptions import LoadPackageNotFound
from dlt.common.storages.load_storage import ParsedLoadJobFileName
from dlt.common.configuration.container import Container
from dlt.common.configuration.exceptions import ConfigFieldMissingException, InvalidNativeValue
from dlt.common.data_writers.exceptions import FileImportNotFound, SpecLookupFailed
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.client import WithStateSync
from dlt.common.destination.exceptions import (
    DestinationHasFailedJobs,
    DestinationIncompatibleLoaderFileFormatException,
    DestinationLoadingViaStagingNotSupported,
    DestinationNoStagingMode,
    DestinationTerminalException,
    DestinationTransientException,
    SchemaUpdateError,
    SchemaUpdateTerminalError,
    SchemaUpdateTransientError,
    DestinationUndefinedEntity,
    UnknownDestinationModule,
)
from dlt.common.exceptions import PipelineStateNotAvailable, SignalReceivedException
from dlt.common.normalizers.typing import TNormalizersConfig
from dlt.common.pipeline import (
    ExtractInfo,
    LoadInfo,
    PipelineContext,
    StateInjectableContext,
    SupportsPipelineTrace,
    TPipelineState,
)
from dlt.common.runtime import signals
from dlt.common.runtime.collector import DictCollector, LogCollector
from dlt.common.schema.exceptions import SchemaCorruptedException, TableIdentifiersFrozen
from dlt.common.schema.typing import TColumnSchema, TWriteDisposition
from dlt.common.schema.utils import (
    get_first_column_name_with_prop,
    is_nested_table,
    new_column,
    new_table,
)
from dlt.common.storages import PackageStorage
from dlt.common.typing import DictStrAny, TDataItems
from dlt.common.utils import uniq_id
from dlt.common.versioned_state import decompress_state
from dlt.common.warnings import DltDeprecationWarning
from dlt.common.schema import Schema

from dlt.dataset.exceptions import DefaultSchemaNotInMainDataset, SchemaDatasetNamesNotEnabled
from dlt.destinations import filesystem, redshift, dummy, duckdb
from dlt.destinations.impl.dummy.dummy import DummyClient
from dlt.destinations.impl.filesystem.filesystem import INIT_FILE_NAME
from dlt.extract.exceptions import (
    ExtraPlaceholderError,
    InconsistentTableTemplate,
    InvalidResourceDataTypeBasic,
    ResourceExtractionError,
    SourceExhausted,
)
from dlt.extract.extract import ExtractStorage, data_to_sources
from dlt.extract import DltResource, DltSource
from dlt.extract.extractors import MaterializedEmptyList
from dlt.load import Load
from dlt.load.exceptions import LoadClientJobFailed, LoadClientJobTerminalRetry
from dlt.normalize.exceptions import NormalizeJobFailed
from dlt.pipeline.configuration import PipelineConfiguration
from dlt.pipeline.exceptions import (
    InvalidPipelineName,
    InvalidSchemaDatasetName,
    PipelineNeverRan,
    PipelineNotActive,
    PipelineStepFailed,
    SchemaDatasetNamesChanged,
)
from dlt.pipeline.helpers import retry_load, retry_schema_update

from dlt.pipeline.pipeline import Pipeline
from dlt.pipeline.state_sync import load_pipeline_state_from_destination
from dlt.pipeline.trace import PipelineTrace, PipelineStepTrace
from dlt.pipeline.typing import TPipelineStep

from tests.common.utils import TEST_SENTRY_DSN
from tests.utils import capture_dlt_logger, get_test_storage_root, skipifwindows
from tests.extract.utils import expect_extracted_file
from tests.pipeline.utils import (
    PIPELINE_TEST_CASES_PATH,
    assert_table_counts,
    assert_load_info,
    assert_trace_restored,
    airtable_emojis,
    assert_only_table_columns,
    load_table_counts,
    load_tables_to_dicts,
    many_delayed,
    table_exists,
)

from dlt.destinations.dataset import get_destination_client_initial_config
from dlt.destinations.impl.duckdb.sql_client import DuckDbSqlClient

DUMMY_COMPLETE = dummy(completed_prob=1)  # factory set up to complete jobs


def test_default_pipeline() -> None:
    p = dlt.pipeline()
    # this is a name of executing test harness or blank pipeline on windows
    possible_names = ["dlt_pytest", "dlt_pipeline"]
    assert p.pipeline_name in possible_names
    # default dataset name is not created until a destination that requires it is set
    assert p.dataset_name is None
    assert p.destination is None
    assert p.default_schema_name is None
    # init_cwd is local_dir
    assert p.get_local_state_val("initial_cwd") == os.path.abspath(
        dlt.current.run_context().local_dir
    )

    # this is the same pipeline
    p2 = dlt.pipeline()
    assert p is p2

    # this will create default schema
    p.extract(["a", "b", "c"], table_name="data")
    # `_pipeline` is removed from default schema name
    assert p.default_schema_name in ["dlt_pytest", "dlt"]


def test_default_pipelines_dir() -> None:
    p = dlt.pipeline("test_pipeline" + uniq_id())
    assert p.pipelines_dir == os.path.abspath(
        os.path.join(get_test_storage_root(), ".dlt", "pipelines")
    )


def test_pipeline_runtime_configuration() -> None:
    c = resolve.resolve_configuration(PipelineConfiguration())
    assert c.pipeline_name.startswith("dlt_")
    assert c.runtime.slack_incoming_hook is None

    # check pipeline runtime config
    os.environ["RUNTIME__SLACK_INCOMING_HOOK"] = "https://hooks.slack.com/services/..."
    c = resolve.resolve_configuration(PipelineConfiguration())
    assert c.runtime.slack_incoming_hook == os.environ["RUNTIME__SLACK_INCOMING_HOOK"]

    os.environ["TEST_P__RUNTIME__SLACK_INCOMING_HOOK"] = "#test-p-slack"
    p = dlt.pipeline("test_p")
    assert p.config.runtime.slack_incoming_hook == "#test-p-slack"
    assert p.config.runtime is p.runtime_config


def test_default_pipeline_dataset_layout(environment) -> None:
    # Set dataset_name_layout to "bobby_%s"
    dataset_name_layout = "bobby_%s"
    environment["DATASET_NAME_LAYOUT"] = dataset_name_layout

    # use destination that needs a dataset
    p = dlt.pipeline(destination="filesystem")
    # this is a name of executing test harness or blank pipeline on windows
    possible_names = ["dlt_pytest", "dlt_pipeline"]
    possible_dataset_names = [
        dataset_name_layout % "dlt_pytest_dataset",
        dataset_name_layout % "dlt_pipeline_dataset",
    ]
    assert p.pipeline_name in possible_names
    # dataset that will be used to load data is the pipeline name
    assert p.dataset_name in possible_dataset_names
    assert p.default_schema_name is None

    # this is the same pipeline
    p2 = dlt.pipeline()
    assert p is p2

    # this will create default schema
    p.extract(["a", "b", "c"], table_name="data")
    # `_pipeline` is removed from default schema name
    assert p.default_schema_name in ["dlt_pytest", "dlt"]


def test_default_pipeline_dataset() -> None:
    # no dataset and no destination
    p = dlt.pipeline(pipeline_name="test_default_pipeline")
    assert p.dataset_name is None
    p._wipe_working_folder()

    # dummy does not need a dataset (is schemaless)
    p = dlt.pipeline(pipeline_name="test_default_pipeline", destination="dummy")
    assert p.dataset_name is None  # so it is none
    p._wipe_working_folder()

    # clickhouse has optional dataset
    p = dlt.pipeline(pipeline_name="test_default_pipeline", destination="clickhouse")
    assert p.dataset_name is None
    p._wipe_working_folder()

    # filesystem needs one
    p = dlt.pipeline(pipeline_name="test_default_pipeline", destination="filesystem")
    assert p.dataset_name == "test_default_pipeline_dataset"
    p._wipe_working_folder()


def test_dataset_connects_in_pipeline_section() -> None:
    pipeline_name = "sectioned_" + uniq_id()
    # not the default database of the pipeline, which a dataset finds without credentials
    db_path = os.path.join(get_test_storage_root(), "in_pipeline_section.duckdb")
    # the credentials are only in the config section of the pipeline
    os.environ[f"{pipeline_name.upper()}__DESTINATION__DUCKDB__CREDENTIALS"] = db_path
    p = dlt.pipeline(pipeline_name, destination="duckdb", dataset_name="digits_data")
    p.run([1, 2, 3], table_name="digits")

    assert len(p.dataset().digits.fetchall()) == 3
    dataset = dlt.dataset("duckdb", "digits_data", _pipeline_name=pipeline_name)
    assert len(dataset.digits.fetchall()) == 3
    # without the pipeline, the dataset does not see its credentials
    dataset = dlt.dataset("duckdb", "digits_data")
    assert dataset.destination_client.config.credentials.database != db_path  # type: ignore[attr-defined]


def test_default_pipeline_dataset_late_destination() -> None:
    # no dataset and no destination
    p = dlt.pipeline(pipeline_name="test_default_pipeline")
    assert p.dataset_name is None

    # default dataset name will be created
    p.sync_destination(destination=dlt.destinations.filesystem(get_test_storage_root()))
    assert p.dataset_name == "test_default_pipeline_dataset"
    p._wipe_working_folder()

    p = dlt.pipeline(pipeline_name="test_default_pipeline")
    # dummy won't set dataset
    p.sync_destination(destination="dummy")
    print(p.dataset_name)
    assert p.dataset_name is None


def test_default_pipeline_dataset_name(environment) -> None:
    environment["DATASET_NAME"] = "dataset"
    environment["DATASET_NAME_LAYOUT"] = "prefix_%s"

    p = dlt.pipeline(destination="filesystem")
    assert p.dataset_name == "prefix_dataset"


def test_default_pipeline_dataset_layout_exception(environment) -> None:
    # Set dataset_name_layout without placeholder %s
    environment["DATASET_NAME_LAYOUT"] = "bobby_"

    with pytest.raises(ValueError):
        dlt.pipeline(destination="filesystem")


def test_default_pipeline_dataset_layout_placeholder(environment) -> None:
    # Set dataset_name_layout only with placeholder
    environment["DATASET_NAME_LAYOUT"] = "%s"

    possible_dataset_names = ["dlt_pytest_dataset", "dlt_pipeline_dataset"]
    p = dlt.pipeline(destination="filesystem")
    assert p.dataset_name in possible_dataset_names


def test_default_pipeline_dataset_layout_empty(environment) -> None:
    # Set dataset_name_layout empty
    environment["DATASET_NAME_LAYOUT"] = ""

    possible_dataset_names = ["dlt_pytest_dataset", "dlt_pipeline_dataset"]
    p = dlt.pipeline(destination="filesystem")
    assert p.dataset_name in possible_dataset_names


def test_pipeline_initial_cwd_follows_local_dir(environment) -> None:
    local_dir = os.path.join(get_test_storage_root(), uniq_id())
    os.makedirs(local_dir)
    # mock tmp dir
    os.environ[DLT_LOCAL_DIR] = local_dir
    p = dlt.pipeline(destination="filesystem")
    assert p.get_local_state_val("initial_cwd") == os.path.abspath(local_dir)


def test_pipeline_configuration_top_level_section(environment) -> None:
    environment["PIPELINES__DATASET_NAME"] = "pipeline_dataset"
    environment["PIPELINES__DESTINATION_TYPE"] = "dummy"
    environment["PIPELINES__IMPORT_SCHEMA_PATH"] = os.path.join(get_test_storage_root(), "import")
    environment["PIPELINES__EXPORT_SCHEMA_PATH"] = os.path.join(get_test_storage_root(), "import")

    pipeline = dlt.pipeline()
    assert pipeline.dataset_name == "pipeline_dataset"
    assert pipeline.destination.destination_type == "dlt.destinations.dummy"
    assert (
        pipeline._schema_storage_config.export_schema_path
        == environment["PIPELINES__EXPORT_SCHEMA_PATH"]
    )
    assert (
        pipeline._schema_storage_config.import_schema_path
        == environment["PIPELINES__IMPORT_SCHEMA_PATH"]
    )


def test_pipeline_configuration_named_section(environment) -> None:
    environment["PIPELINES__NAMED__DATASET_NAME"] = "pipeline_dataset"
    environment["PIPELINES__NAMED__DESTINATION_TYPE"] = "dummy"
    environment["PIPELINES__NAMED__IMPORT_SCHEMA_PATH"] = os.path.join(
        get_test_storage_root(), "import"
    )
    environment["PIPELINES__NAMED__EXPORT_SCHEMA_PATH"] = os.path.join(
        get_test_storage_root(), "import"
    )

    pipeline = dlt.pipeline(pipeline_name="named")
    assert pipeline.dataset_name == "pipeline_dataset"
    assert pipeline.destination.destination_type == "dlt.destinations.dummy"
    assert (
        pipeline._schema_storage_config.export_schema_path
        == environment["PIPELINES__NAMED__EXPORT_SCHEMA_PATH"]
    )
    assert (
        pipeline._schema_storage_config.import_schema_path
        == environment["PIPELINES__NAMED__IMPORT_SCHEMA_PATH"]
    )


def test_run_dev_mode_default_dataset() -> None:
    p = dlt.pipeline(dev_mode=True, destination="filesystem")
    assert p.dataset_name.endswith(p._pipeline_instance_id)
    # restore this pipeline
    r_p = dlt.attach(dev_mode=False)
    assert r_p.dataset_name.endswith(p._pipeline_instance_id)

    # dummy does not need dataset
    p = dlt.pipeline(dev_mode=True, destination="dummy")
    assert p.dataset_name is None
    # simulate set new dataset
    p._set_destinations("filesystem")
    assert p.dataset_name is None
    p._set_dataset_name(None)
    # full refresh is still observed
    assert p.dataset_name and p.dataset_name.endswith(p._pipeline_instance_id)


def test_run_dev_mode_default_dataset_layout(environment) -> None:
    # Set dataset_name_layout to "bobby_%s"
    dataset_name_layout = "bobby_%s"
    environment["DATASET_NAME_LAYOUT"] = dataset_name_layout

    p = dlt.pipeline(dev_mode=True, destination="filesystem")
    assert p.dataset_name in [
        dataset_name_layout % f"dlt_pytest_dataset{p._pipeline_instance_id}",
        dataset_name_layout % f"dlt_pipeline_dataset{p._pipeline_instance_id}",
    ]
    # restore this pipeline
    r_p = dlt.attach(dev_mode=False)
    assert r_p.dataset_name in [
        dataset_name_layout % f"dlt_pytest_dataset{p._pipeline_instance_id}",
        dataset_name_layout % f"dlt_pipeline_dataset{p._pipeline_instance_id}",
    ]

    # dummy does not need dataset
    p = dlt.pipeline(dev_mode=True, destination="dummy")
    assert p.dataset_name is None

    # simulate set new dataset
    p._set_destinations("filesystem")
    assert p.dataset_name is None
    p._set_dataset_name(None)

    # full refresh is still observed
    assert p.dataset_name in [
        dataset_name_layout % f"dlt_pytest_dataset{p._pipeline_instance_id}",
        dataset_name_layout % f"dlt_pipeline_dataset{p._pipeline_instance_id}",
    ]


def test_run_dev_mode_underscored_dataset() -> None:
    p = dlt.pipeline(dev_mode=True, dataset_name="_main_")
    assert p.dataset_name.endswith(p._pipeline_instance_id)
    # restore this pipeline
    r_p = dlt.attach(dev_mode=False)
    assert r_p.dataset_name.endswith(p._pipeline_instance_id)


@pytest.mark.parametrize("dataset_name", ["my_test_dataset", None])
def test_dev_mode_to_non_dev_resets_state(dataset_name: Optional[str]) -> None:
    """After dev_mode→non-dev, state is fully reset (#3276)."""
    pipeline_name = "pipe_dev_mode_" + uniq_id()
    p = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset_name,
        dev_mode=True,
    )
    dev_instance_id = p._pipeline_instance_id
    assert p.dataset_name.endswith(dev_instance_id)
    p.run([{"id": 1}, {"id": 2}], table_name="items")

    p2 = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset_name,
        dev_mode=False,
    )
    assert not p2.dataset_name.endswith(dev_instance_id)
    assert p2.first_run is True
    assert p2.default_schema_name is None
    assert p2.schema_names == []
    if dataset_name:
        assert p2.dataset_name == dataset_name


def test_dev_mode_attach_preserves_state_and_flag() -> None:
    """attach() preserves dev data, dev_mode flag, and flag survives multiple attaches."""
    pipeline_name = "pipe_dev_mode_" + uniq_id()

    p = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name="my_data",
        dev_mode=True,
    )
    dev_dataset = p.dataset_name
    dev_instance_id = p._pipeline_instance_id
    info = p.run([{"id": 1}, {"id": 2}], table_name="items")
    assert_load_info(info)

    # attach preserves dev state and data
    r_p = dlt.attach(pipeline_name=pipeline_name)
    assert r_p.dataset_name == dev_dataset
    assert r_p.dev_mode is True
    rows = r_p.dataset().items.fetchall()
    assert len(rows) == 2

    # second attach still preserves _dev_mode flag
    r_p2 = dlt.attach(pipeline_name=pipeline_name)
    assert r_p2.dev_mode is True

    # transition to non-dev still triggers reset after multiple attaches
    p2 = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name="my_data",
        dev_mode=False,
    )
    assert p2.dataset_name == "my_data"
    assert not p2.dataset_name.endswith(dev_instance_id)
    assert p2.first_run is True


def test_dev_mode_reset_dataset_readable_without_run() -> None:
    """After non-dev→dev→non-dev reset, dataset() can still read original data."""
    pipeline_name = "pipe_dev_mode_" + uniq_id()
    dataset = "read_test"

    # 1. production run
    p = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset,
        dev_mode=False,
    )
    info = p.run([{"id": 1, "val": "prod"}], table_name="items")
    assert_load_info(info)
    # simulare another schema after a short gap so it will be loaded as default
    # at the end
    sleep(0.3)
    p.run([{"id": 2, "val": "stage"}], table_name="items_2", schema=Schema("second"))

    # 2. dev run with different data
    p_dev = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset,
        dev_mode=True,
    )
    info_dev = p_dev.run([{"id": 99, "val": "dev"}], table_name="items")
    assert_load_info(info_dev)

    # 3. back to non-dev — no run(), just dataset()
    p2 = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset,
        dev_mode=False,
    )
    assert p2.first_run is True
    assert p2.default_schema_name is None
    # data from original production run should be readable
    ds = p2.dataset()
    assert not ds.schema.is_new
    rows = ds.items.fetchall()
    ids = {r[0] for r in rows}
    assert 1 in ids
    assert 99 not in ids


def test_dev_mode_reset_syncs_with_destination() -> None:
    """non-dev run → dev run → non-dev run restores original data via destination sync."""
    pipeline_name = "pipe_dev_mode_" + uniq_id()
    dataset = "prod_data"

    # 1. production run
    p = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset,
        dev_mode=False,
    )
    info = p.run([{"id": 1, "val": "prod"}], table_name="items")
    assert_load_info(info)
    assert p.dataset_name == dataset
    assert p.first_run is False

    # 2. dev experiment with different data
    p_dev = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset,
        dev_mode=True,
    )
    assert p_dev.dataset_name.startswith(dataset)
    assert p_dev.dataset_name != dataset
    info_dev = p_dev.run([{"id": 99, "val": "dev"}], table_name="items")
    assert_load_info(info_dev)

    # 3. back to production — reset triggers, sync_destination restores original state
    p2 = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset,
        dev_mode=False,
    )
    assert p2.dataset_name == dataset
    assert p2.first_run is True
    # run to trigger sync_destination which restores state from destination
    info2 = p2.run([{"id": 2, "val": "prod2"}], table_name="items")
    assert_load_info(info2)
    assert p2.first_run is False
    # original production data + new row visible, not the dev data
    rows = p2.dataset().items.fetchall()
    ids = {r[0] for r in rows}
    assert 1 in ids
    assert 2 in ids
    assert 99 not in ids


def test_dev_mode_configured_via_env_then_removed() -> None:
    """dev_mode set via config env var, then removed — should reset to regular dataset (#3276)."""
    pipeline_name = "pipe_cfg_dev_" + uniq_id()
    dataset_name = "cfg_data"
    env_key = f"PIPELINES__{pipeline_name.upper()}__DEV_MODE"

    # 1. enable dev_mode via env var and run
    os.environ[env_key] = "true"
    try:
        p = dlt.pipeline(
            pipeline_name=pipeline_name,
            destination="duckdb",
            dataset_name=dataset_name,
        )
        assert p.dev_mode is True
        dev_dataset = p.dataset_name
        assert dev_dataset != dataset_name
        info = p.run([{"id": 1}], table_name="items")
        assert_load_info(info)
    finally:
        del os.environ[env_key]

    # 2. config removed — dev_mode defaults to False, should detect transition and reset
    p2 = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset_name,
    )
    assert p2.dev_mode is False
    assert p2.dataset_name == dataset_name
    assert p2.first_run is True
    assert p2.default_schema_name is None


def test_dataset_pipeline_never_ran() -> None:
    p = dlt.pipeline(destination="duckdb", dev_mode=True, dataset_name="_main_")
    # we get a dataset with an empty schema with the name of the dataset
    dataset = p.dataset()
    assert dataset.schema.name == p.dataset_name
    assert set(dataset.schema.tables.keys()) == {"_dlt_version", "_dlt_loads"}


def test_dataset_unknown_schema() -> None:
    p = dlt.pipeline(destination="duckdb", dev_mode=True, dataset_name="mmmmm")
    p.run([1, 2, 3], table_name="digits")

    dataset = p.dataset(schema="unknown")
    assert dataset.schema.name == "unknown"
    assert set(dataset.schema.tables.keys()) == {"_dlt_version", "_dlt_loads"}


def test_dataset_of_schemas_in_one_dataset() -> None:
    """Schemas stored in one dataset make one dataset without foreign datasets"""
    p = dlt.pipeline(destination="duckdb", dev_mode=True, dataset_name="main")
    p.run(dlt.resource([{"id": 1}], name="orders"), schema=dlt.Schema("sales"))
    p.run(dlt.resource([{"id": 2}], name="contacts"), schema=dlt.Schema("crm"))

    dataset = p.dataset()
    assert [schema.name for schema in dataset.schemas] == ["sales", "crm"]
    assert dataset._pending_foreign_datasets == dataset._foreign_datasets == []
    assert dataset._destination_client is None
    crm = p.dataset("crm")
    assert crm.dataset_name == p.dataset_name
    assert [schema.name for schema in crm.schemas] == ["crm"]
    assert crm._pending_foreign_datasets == crm._foreign_datasets == []


@pytest.mark.parametrize("layout", ["mapped", "dataset-per-schema"])
def test_dataset_of_schema_in_own_dataset(layout: str) -> None:
    """`dataset()` of a schema stored in its own dataset reads that dataset, and the datasets of
    the other schemas are its foreign datasets"""
    p = dlt.pipeline(destination="duckdb", dev_mode=True, dataset_name="main")
    p.config.use_single_dataset = False
    if layout == "mapped":
        # both schemas share one dataset, its name is used as it is
        mapped_name = "CRM_Mapped_" + uniq_id()
        p.schema_dataset_names = {"crm": mapped_name, "hr": mapped_name}
    p.run(dlt.resource([{"id": 1, "contact_id": 2}], name="orders"), schema=dlt.Schema("sales"))
    p.run(dlt.resource([{"id": 2, "name": "bob"}], name="contacts"), schema=dlt.Schema("crm"))
    p.run(dlt.resource([{"id": 3}], name="employees"), schema=dlt.Schema("hr"))
    with p.sql_client("crm") as client:
        crm_dataset_name = client.dataset_name
    if layout == "mapped":
        assert crm_dataset_name == mapped_name

    crm = p.dataset("crm")
    assert crm.sql_client.dataset_name == crm_dataset_name
    assert crm["contacts"].select("id").fetchall() == [(2,)]
    # the first relation makes the dataset of the default schema a foreign dataset
    assert crm._pending_foreign_datasets == []
    assert p.dataset_name in [dataset.dataset_name for dataset in crm._foreign_datasets]

    sales = p.dataset()
    # a dataset and its foreign datasets create their clients when a query needs them
    assert sales._destination_client is None
    foreign_datasets = sales._pending_foreign_datasets
    assert all(dataset._destination_client is None for dataset in foreign_datasets)
    assert sales.dataset_name == p.dataset_name
    assert [schema.name for schema in sales.schemas] == ["sales"]
    if layout == "mapped":
        # one foreign dataset holds both mapped schemas
        assert len(foreign_datasets) == 1
        assert {schema.name for schema in foreign_datasets[0].schemas} == {"crm", "hr"}
    else:
        assert len(foreign_datasets) == 2
    crm_foreign = next(
        dataset
        for dataset in foreign_datasets
        if "crm" in [schema.name for schema in dataset.schemas]
    )
    # the foreign dataset has the schemas of the pipeline, nothing is read from the destination
    assert next(s for s in crm_foreign.schemas if s.name == "crm") is p.schemas["crm"]
    # a query reads a foreign table by the name of its dataset
    query = (
        f'SELECT o.id, c.name FROM orders AS o JOIN "{crm_foreign.dataset_name}".contacts AS c'
        " ON o.contact_id = c.id"
    )
    assert sales.query(query).fetchall() == [(1, "bob")]
    assert sales._foreign_datasets == foreign_datasets

    # each schema in a list is in the dataset that stores it, the first one decides which is read
    sales_schema, crm_schema = p.schemas["sales"].clone(), p.schemas["crm"].clone()
    for schemas in ([sales_schema, crm_schema], ["sales", "crm"]):
        sales = p.dataset(schemas)
        assert sales.dataset_name == p.dataset_name
        assert [schema.name for schema in sales.schemas] == ["sales"]
        assert sales.query(query).fetchall() == [(1, "bob")]
    crm = p.dataset([crm_schema, sales_schema])
    assert crm.dataset_name == crm_foreign.dataset_name
    assert len(crm.schemas) == 1 and crm.schemas[0] is crm_schema
    main = next(ds for ds in crm._pending_foreign_datasets if ds.dataset_name == p.dataset_name)
    assert len(main.schemas) == 1 and main.schemas[0] is sales_schema

    # a query engine that cannot read the other datasets reads its own dataset only
    with patch.object(type(crm.destination_client.config), "can_read_from", return_value=False):
        unreadable = p.dataset()
        orders = unreadable["orders"]
        assert unreadable._pending_foreign_datasets == unreadable._foreign_datasets == []
        assert orders._foreign_datasets == {}
        assert orders.select("id").fetchall() == [(1,)]


@pytest.mark.parametrize("layout", ["single-dataset", "mapped", "dataset-per-schema"])
def test_dataset_without_local_state(layout: str) -> None:
    """A pipeline without local state reads the same datasets, schemas and tables as with it"""
    pipeline_name = "pipe_" + uniq_id()

    def create_pipeline() -> Pipeline:
        p = dlt.pipeline(pipeline_name, destination="duckdb", dataset_name="main")
        p.config.use_single_dataset = layout == "single-dataset"
        return p

    def read_datasets(p: Pipeline) -> List[Any]:
        result = []
        for schema in (None, "sales", "crm", "hr", ["sales", "crm"], [crm_schema, sales_schema]):
            dataset = p.dataset(schema)
            # the first relation finds the foreign datasets
            dataset.query("SELECT 1 AS id")
            foreign_schemas = {
                foreign.dataset_name: {s.name: s.version_hash for s in foreign.schemas}
                for foreign in dataset._foreign_datasets
            }
            schemas = {s.name: s.version_hash for s in dataset.schemas}
            result.append((dataset.dataset_name, schemas, foreign_schemas))
        return result

    p = create_pipeline()
    if layout == "mapped":
        p.schema_dataset_names = {"crm": "CRM_Mapped"}
    p.run(dlt.resource([{"id": 1, "contact_id": 2}], name="orders"), schema=dlt.Schema("sales"))
    p.run(dlt.resource([{"id": 2, "name": "bob"}], name="contacts"), schema=dlt.Schema("crm"))
    p.run(dlt.resource([{"id": 3}], name="employees"), schema=dlt.Schema("hr"))
    with p.sql_client("crm") as client:
        crm_dataset_name = client.dataset_name
    sales_schema, crm_schema = p.schemas["sales"], p.schemas["crm"]
    expected_datasets = read_datasets(p)
    assert expected_datasets[2][0] == crm_dataset_name

    p._wipe_working_folder()
    p = create_pipeline()
    # the first read finds the datasets, not the creation
    with patch.object(sys.modules["dlt.dataset.dataset"], "get_destination_clients") as mock:
        dataset, crm_dataset = p.dataset(), p.dataset("crm")
        mock.assert_not_called()
    assert crm_dataset["contacts"].select("name").fetchall() == [("bob",)]
    query = (
        f'SELECT o.id, c.name FROM orders AS o JOIN "{crm_dataset_name}".contacts AS c'
        " ON o.contact_id = c.id"
    )
    assert dataset.query(query).fetchall() == [(1, "bob")]
    assert read_datasets(p) == expected_datasets

    # reading does not create the local state
    assert p.schema_names == []
    assert p.schema_dataset_names is None
    assert p.default_schema_name is None

    p.sync_destination()
    assert p.schema_names == ["crm", "hr", "sales"]
    assert read_datasets(p) == expected_datasets


def test_dataset_without_local_state_missing_schemas() -> None:
    """Schemas that the stored state names but that are not at the destination do not break the
    others. The name of the main dataset is not a valid schema name"""
    pipeline_name = "pipe_" + uniq_id()

    def create_pipeline() -> Pipeline:
        p = dlt.pipeline(pipeline_name, destination="duckdb", dataset_name="my-data")
        p.config.use_single_dataset = False
        return p

    p = create_pipeline()
    # `hr` and `never_loaded` stay in the main dataset
    p.schema_dataset_names = {"crm": "crm_dropped", "hr": "my-data", "never_loaded": "my-data"}
    p._inject_schema(dlt.Schema("sales"))
    p._inject_schema(dlt.Schema("never_loaded"))
    p.run(dlt.resource([{"id": 1}], name="orders"), schema=dlt.Schema("sales"))
    p.run(dlt.resource([{"id": 2}], name="contacts"), schema=dlt.Schema("crm"))
    p.run(dlt.resource([{"id": 3}], name="employees"), schema=dlt.Schema("hr"))
    with p.sql_client("crm") as client:
        client.drop_dataset()

    p._wipe_working_folder()
    dataset = create_pipeline().dataset()
    assert {schema.name for schema in dataset.schemas} == {"sales", "hr"}
    assert dataset.schema.name == "sales"
    assert dataset["employees"].select("id").fetchall() == [(3,)]
    assert create_pipeline().dataset("sales")["orders"].select("id").fetchall() == [(1,)]
    assert create_pipeline().dataset("crm").dataset_name == "crm_dropped"

    # a given mapping replaces the stored one, the default schema still comes from the state
    p = create_pipeline()
    p.schema_dataset_names = {"crm": "crm_given"}
    assert p.dataset("crm").dataset_name == "crm_given"
    assert p.dataset("hr").dataset_name == "my-data_hr"
    assert p.dataset("sales").dataset_name == "my-data"
    dataset = dlt.dataset(
        p.destination,
        "my-data",
        "crm",
        _pipeline_name=pipeline_name,
        _use_single_dataset=False,
        _schema_dataset_names={},
    )
    assert dataset.dataset_name == "my-data_crm"


def test_dataset_no_state_but_has_schema() -> None:
    """When restore_from_destination is disabled, state is not stored but schemas are.
    dataset() should still resolve schema from destination."""
    pipeline_name = "pipe_no_state_" + uniq_id()
    dataset_name = "no_state_ds"
    p = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset_name,
    )
    p.config.restore_from_destination = False
    p.run([{"id": 1}], table_name="items")

    # re-create pipeline — no sync_destination, local state wiped by dev_mode
    p2 = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="duckdb",
        dataset_name=dataset_name,
        dev_mode=True,
    )
    p2.config.restore_from_destination = False
    # point back at original dataset to test schema resolution without state
    p2.dataset_name = dataset_name
    dataset = p2.dataset()
    # schema should be resolved from _dlt_version table (schemas are always stored)
    assert not dataset.schema.is_new
    assert "items" in dataset.schema.tables


def test_dataset_empty_dataset_on_destination() -> None:
    """When dataset exists on destination but has no dlt tables, schema falls back to empty."""
    p = dlt.pipeline(
        pipeline_name="pipe_empty_" + uniq_id(),
        destination="duckdb",
        dataset_name="empty_ds",
    )
    # create the duckdb schema (dataset) with a non-dlt table
    with p.sql_client() as client:
        client.execute_sql(f'CREATE SCHEMA IF NOT EXISTS "{p.dataset_name}"')
        client.execute_sql(f'CREATE TABLE "{p.dataset_name}".dummy (x INT)')
    dataset = p.dataset()
    assert dataset.schema.is_new
    assert set(dataset.schema.tables.keys()) == {"_dlt_version", "_dlt_loads"}


def test_dataset_non_existing_dataset_on_destination() -> None:
    """When dataset does not exist at all on destination, schema falls back to empty."""
    p = dlt.pipeline(
        pipeline_name="pipe_noexist_" + uniq_id(),
        destination="duckdb",
        dataset_name="this_dataset_does_not_exist",
    )
    dataset = p.dataset()
    assert dataset.schema.is_new
    assert dataset.schema.name == p.dataset_name
    assert set(dataset.schema.tables.keys()) == {"_dlt_version", "_dlt_loads"}


def test_pipeline_with_non_alpha_name() -> None:
    name = "another pipeline %__8329イロハニホヘト"
    # contains %
    with pytest.raises(InvalidPipelineName):
        p = dlt.pipeline(pipeline_name=name)

    name = "another pipeline __8329イロハニホヘト"
    p = dlt.pipeline(pipeline_name=name, destination="filesystem")
    assert p.pipeline_name == name
    # default dataset is set (we used filesystem destination that requires dataset)
    assert p.dataset_name == f"{name}_dataset"

    # this will create default schema
    p.extract(["a", "b", "c"], table_name="data")
    assert p.default_schema_name == "another_pipeline_8329x"


def test_file_format_resolution() -> None:
    # raise on destinations that does not support staging
    with pytest.raises(DestinationLoadingViaStagingNotSupported):
        dlt.pipeline(
            pipeline_name="managed_state_pipeline", destination="postgres", staging="filesystem"
        )

    # raise on staging that does not support staging interface
    with pytest.raises(DestinationNoStagingMode):
        dlt.pipeline(pipeline_name="managed_state_pipeline", staging="postgres")

    # check invalid input
    with pytest.raises(DestinationIncompatibleLoaderFileFormatException):
        pipeline = dlt.pipeline(pipeline_name="managed_state_pipeline", destination="postgres")
        pipeline.config.restore_from_destination = False
        pipeline.run([1, 2, 3], table_name="numbers", loader_file_format="jsonl")

    # check invalid input
    with pytest.raises(DestinationIncompatibleLoaderFileFormatException):
        pipeline = dlt.pipeline(
            pipeline_name="managed_state_pipeline", destination="athena", staging="filesystem"
        )
        pipeline.config.restore_from_destination = False
        pipeline.run([1, 2, 3], table_name="numbers", loader_file_format="insert_values")


def test_invalid_dataset_name() -> None:
    # this is invalid dataset name but it will be normalized within a destination
    p = dlt.pipeline(dataset_name="!")
    assert p.dataset_name == "!"


def test_invalid_dataset_layout(environment) -> None:
    # Set dataset_name_prefix to "bobby"
    dataset_name_layout = "bobby_%s"
    environment["DATASET_NAME_LAYOUT"] = dataset_name_layout

    # this is invalid dataset name but it will be normalized within a destination
    p = dlt.pipeline(dataset_name="!")
    assert p.dataset_name == dataset_name_layout % "!"


def test_pipeline_context_deferred_activation() -> None:
    ctx = Container()[PipelineContext]
    assert ctx.is_active() is False
    # this creates default pipeline
    p = ctx.pipeline()
    # and we can get it here
    assert p is dlt.pipeline()


def test_pipeline_context() -> None:
    ctx = Container()[PipelineContext]
    ctx.enable_activation_history = True
    try:
        assert ctx.is_active() is False
        assert len(ctx.activation_history()) == 0
        # create pipeline
        p = dlt.pipeline()
        assert ctx.is_active() is True
        assert ctx.pipeline() is p
        assert p.is_active is True
        # has no destination context
        assert DestinationCapabilitiesContext not in Container()
        assert ctx.activation_history()[0] is p
        ctx.clear_activation_history()

        # create another pipeline
        p2 = dlt.pipeline(pipeline_name="another pipeline", destination="duckdb")
        assert ctx.pipeline() is p2
        assert p.is_active is False
        assert p2.is_active is True
        assert ctx.activation_history() == [p2]

        p3 = dlt.pipeline(pipeline_name="more pipelines", destination="dummy")
        assert ctx.pipeline() is p3
        assert p3.is_active is True
        assert p2.is_active is False
        # no default naming convention
        assert Container()[DestinationCapabilitiesContext].naming_convention is None
        assert ctx.activation_history() == [p2, p3]

        # restore previous
        p2_a = dlt.attach("another pipeline")
        assert ctx.pipeline() is p2_a
        assert p3.is_active is False
        assert p2.is_active is False
        assert p2_a.is_active is True
        assert ctx.activation_history() == [p2, p3, p2_a]

        # activate p2
        p2.activate()
        # already was on the list
        assert ctx.activation_history() == [p2, p3, p2_a]
    finally:
        ctx.clear_activation_history()
        ctx.enable_activation_history = False


def test_import_unknown_destination() -> None:
    with pytest.raises(UnknownDestinationModule):
        dlt.pipeline(destination="dlt.destinations.unknown")


def test_configured_destination_type(environment) -> None:
    environment["DESTINATION_TYPE"] = "dlt.destinations.postgres"
    environment["PIPELINE_NAME"] = "postgres_pipe"

    p = dlt.pipeline()
    assert p.destination is not None
    assert p.destination.destination_type == "dlt.destinations.postgres"
    assert p.destination.destination_name == "postgres"
    assert p.pipeline_name == "postgres_pipe"


def test_configured_destination_unknown_type(environment) -> None:
    environment["DESTINATION_TYPE"] = "dlt.destinations.unknown"

    with pytest.raises(UnknownDestinationModule):
        dlt.pipeline()


def test_configured_destination_unknown_name(environment) -> None:
    environment["DESTINATION_NAME"] = "filesystem-prod"
    environment["DESTINATION_TYPE"] = "filesystem"

    p = dlt.pipeline()
    assert p.destination is not None
    assert p.destination.destination_type == "dlt.destinations.filesystem"
    assert p.destination.destination_name == "filesystem-prod"

    # we do not have config for postgres-prod so getting destination client must fail
    with pytest.raises(ConfigFieldMissingException):
        p.destination_client()


def test_deterministic_salt(environment) -> None:
    environment["PIPELINE_NAME"] = "postgres_pipe"
    p = dlt.pipeline()
    p2 = dlt.attach()
    assert p.pipeline_name == p2.pipeline_name == "postgres_pipe"
    assert p.pipeline_salt == p2.pipeline_salt

    p3 = dlt.pipeline(pipeline_name="postgres_redshift")
    assert p.pipeline_salt != p3.pipeline_salt


def test_destination_explicit_credentials(environment: Any) -> None:
    from dlt.destinations import motherduck

    # test redshift
    p = dlt.pipeline(
        pipeline_name="postgres_pipeline",
        destination=motherduck(credentials="md://user:password@/dlt_data"),
    )
    config = p.destination_client().config
    assert config.credentials.is_resolved()
    assert config.credentials.to_native_representation() == "md://user:password@/dlt_data"


def test_destination_staging_config(environment: Any) -> None:
    fs_dest = filesystem("file:///testing-bucket")
    p = dlt.pipeline(
        pipeline_name="staging_pipeline",
        destination=dummy(),
        staging=fs_dest,
    )
    schema = Schema("foo")
    p._inject_schema(schema)

    _, staging_client = p._get_destination_clients()

    assert staging_client.config.as_staging_destination is True  # type: ignore


def test_destination_factory_defaults_resolve_from_config(environment: Any) -> None:
    """Params passed explicitly to destination supersede config values.
    Env config values supersede default values.
    """
    environment["FAIL_PROB"] = "0.3"
    environment["RETRY_PROB"] = "0.8"
    p = dlt.pipeline(pipeline_name="dummy_pipeline", destination=dummy(retry_prob=0.5))

    client = p.destination_client()

    assert client.config.fail_prob == 0.3  # type: ignore[attr-defined]
    assert client.config.retry_prob == 0.5  # type: ignore[attr-defined]


def test_destination_credentials_in_factory(environment: Any) -> None:
    os.environ["DESTINATION__REDSHIFT__CREDENTIALS"] = "redshift://abc:123@localhost:5432/some_db"

    redshift_dest = redshift("redshift://abc:123@localhost:5432/other_db")

    p = dlt.pipeline(pipeline_name="dummy_pipeline", destination=redshift_dest)

    initial_config = get_destination_client_initial_config(
        p.destination, "some_schema_name", p.dataset_name
    )
    dest_config = redshift_dest.configuration(initial_config)  # type: ignore[arg-type]
    # Explicit factory arg supersedes config
    assert dest_config.credentials.database == "other_db"

    redshift_dest = redshift()
    p = dlt.pipeline(pipeline_name="dummy_pipeline", destination=redshift_dest)

    initial_config = get_destination_client_initial_config(
        p.destination, "some_schema_name", p.dataset_name
    )
    dest_config = redshift_dest.configuration(initial_config)  # type: ignore[arg-type]
    assert dest_config.credentials.database == "some_db"


def test_destination_explicit_invalid_credentials_filesystem(environment: Any) -> None:
    # if string cannot be parsed
    p = dlt.pipeline(
        pipeline_name="postgres_pipeline",
        destination=filesystem(bucket_url="s3://test", destination_name="uniq_s3_bucket"),
    )
    with pytest.raises(PipelineStepFailed) as pip_ex:
        p.run([1, 2, 3], table_name="data", credentials="PR8BLEM")
    assert pip_ex.value.step == "sync"
    assert pip_ex.value.load_id is None
    assert pip_ex.value.is_package_partially_loaded is False
    assert pip_ex.value.has_pending_data is False
    assert isinstance(pip_ex.value.__cause__, InvalidNativeValue)


def test_extract_source_twice() -> None:
    def some_data():
        yield [1, 2, 3]
        yield [1, 2, 3]

    s = DltSource(dlt.Schema("source"), "module", [dlt.resource(some_data())])
    dlt.pipeline().extract(s)
    with pytest.raises(PipelineStepFailed) as py_ex:
        dlt.pipeline().extract(s)
    assert type(py_ex.value.exception) is SourceExhausted
    assert py_ex.value.exception.source_name == "source"


@pytest.mark.parametrize(
    "use_single_dataset",
    [True, False],
    ids=["single_dataset", "multi_dataset"],
)
def test_disable_enable_state_sync(environment: Any, use_single_dataset: bool) -> None:
    environment["RESTORE_FROM_DESTINATION"] = "False"
    p = dlt.pipeline(destination="redshift")
    p.config.use_single_dataset = use_single_dataset

    def some_data():
        yield [1, 2, 3]

    s = _create_simple_source(dlt.Schema("default"), "some_data", some_data())
    dlt.pipeline().extract(s)
    storage = ExtractStorage(p._normalize_storage_config())
    assert len(storage.list_files_to_normalize_sorted()) == 1
    expect_extracted_file(storage, "default", "some_data", json.dumps([1, 2, 3]))
    _assert_extracted_file_exists(storage, "default", s.schema.state_table_name, should_exist=False)

    p.config.restore_from_destination = True
    # extract to different schema, state must go to the dataset of the default schema
    s = DltSource(dlt.Schema("default_2"), "module", [dlt.resource(some_data())])
    dlt.pipeline().extract(s)
    state_schema_name = "default_2" if use_single_dataset else "default"
    expect_extracted_file(storage, state_schema_name, s.schema.state_table_name, "***")
    assert _get_state_files_count(storage) == 1


def test_extract_multiple_sources() -> None:
    s1 = DltSource(
        dlt.Schema("default"),
        "module",
        [dlt.resource([1, 2, 3], name="resource_1"), dlt.resource([3, 4, 5], name="resource_2")],
    )
    s2 = DltSource(
        dlt.Schema("default_2"),
        "module",
        [dlt.resource([6, 7, 8], name="resource_3"), dlt.resource([9, 10, 0], name="resource_4")],
    )

    p = dlt.pipeline(destination="dummy")
    p.config.restore_from_destination = False
    p.extract([s1, s2])
    storage = ExtractStorage(p._normalize_storage_config())
    expect_extracted_file(storage, "default", "resource_1", json.dumps([1, 2, 3]))
    expect_extracted_file(storage, "default", "resource_2", json.dumps([3, 4, 5]))
    expect_extracted_file(storage, "default_2", "resource_3", json.dumps([6, 7, 8]))
    expect_extracted_file(storage, "default_2", "resource_4", json.dumps([9, 10, 0]))
    assert len(storage.list_files_to_normalize_sorted()) == 4
    p.normalize()

    # make the last resource fail

    @dlt.resource
    def i_fail():
        raise NotImplementedError()

    s3 = DltSource(
        dlt.Schema("default_3"),
        "module",
        [dlt.resource([1, 2, 3], name="resource_1"), dlt.resource([3, 4, 5], name="resource_2")],
    )
    s4 = DltSource(
        dlt.Schema("default_4"), "module", [dlt.resource([6, 7, 8], name="resource_3"), i_fail]
    )

    with pytest.raises(PipelineStepFailed):
        # NOTE: if you swap s3 and s4 the test on list_schemas will fail: s3 will extract normally and update live schemas, s4 will break exec later
        p.extract([s4, s3])

    # nothing to normalize
    assert len(storage.list_files_to_normalize_sorted()) == 0
    # pipeline state is successfully rollbacked after the last extract and default_3 and 4 schemas are not present
    assert set(p.schema_names) == {"default", "default_2"}
    assert set(p._schema_storage.list_schemas()) == {"default", "default_2"}


def test_state_schema_names_update_live_schemas() -> None:
    """Live schemas created outside of pipeline do not impact default schema name
    but are correctly incorporated into schema list
    """
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)
    p.config.restore_from_destination = False

    # schema written before any default schema exists is not pulled into the persisted state
    p._schema_storage.set_live_schema(Schema("out_of_band_early"))
    assert p.load() is None
    assert p.default_schema_name is None
    assert p.schema_names == []
    assert "out_of_band_early" not in dlt.attach(pipeline_name=pipeline_name).state.get(
        "schema_names", []
    )

    # establish a default schema, the run lists schemas from storage so the early one is now in
    p.run([1, 2, 3], table_name="digits", schema=Schema("default"))
    assert p.default_schema_name == "default"
    assert p.schema_names == ["default", "out_of_band_early"]

    # another schema appears on storage out of band, the next run absorbs all storage schemas
    p._schema_storage.set_live_schema(Schema("out_of_band_late"))
    p.run([4, 5, 6], table_name="digits")
    expected = {"default", "out_of_band_early", "out_of_band_late"}
    assert set(p.state["schema_names"]) == expected
    # and it is persisted - a freshly attached pipeline reads the same list
    assert set(dlt.attach(pipeline_name=pipeline_name).state["schema_names"]) == expected


def test_schema_dataset_names_in_state() -> None:
    """A pipeline without the mapping keeps it out of the state. A mapping set on the pipeline is
    saved in the state at once, and `None` removes it"""
    os.environ["USE_SINGLE_DATASET"] = "false"
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)
    p.run([1, 2, 3], table_name="digits")
    assert p.schema_dataset_names is None
    assert "schema_dataset_names" not in p.state

    p.schema_dataset_names = {"crm": "CRM_DataSet"}
    assert p.state["schema_dataset_names"] == {"crm": "CRM_DataSet"}
    # a changed mapping is kept by the next run and read by new instances
    p.schema_dataset_names = {"crm": "CRM_Other"}
    p.run([4, 5, 6], table_name="digits")
    assert p.schema_dataset_names == {"crm": "CRM_Other"}
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)
    assert p.schema_dataset_names == {"crm": "CRM_Other"}
    assert dlt.attach(pipeline_name=pipeline_name).schema_dataset_names == {"crm": "CRM_Other"}

    # `None` removes the mapping from the state
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)
    p.schema_dataset_names = None
    p.run([7], table_name="digits")
    assert p.schema_dataset_names is None
    assert "schema_dataset_names" not in p.state

    with pytest.raises(InvalidSchemaDatasetName):
        p.schema_dataset_names = {"crm": ""}
    assert "schema_dataset_names" not in p.state


def test_schema_dataset_names_of_default_schema() -> None:
    """The default schema is always stored in the dataset of the pipeline, dlt rejects any other
    mapping"""
    p = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination="duckdb", dev_mode=True)
    p.config.use_single_dataset = False
    # the first run makes `sales` the default schema
    p.schema_dataset_names = {"sales": "sales_raw"}
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run([1], table_name="digits", schema=dlt.Schema("sales"))
    assert isinstance(py_ex.value.exception, DefaultSchemaNotInMainDataset)
    assert not p.has_pending_data

    p.schema_dataset_names = {"sales": p.dataset_name}
    p.run([1], table_name="digits", schema=dlt.Schema("sales"))
    assert p.dataset()["digits"].select("value").fetchall() == [(1,)]
    with pytest.raises(DefaultSchemaNotInMainDataset):
        p.schema_dataset_names = {"sales": "sales_raw"}
    assert p.state["schema_dataset_names"] == {"sales": p.dataset_name}

    with pytest.raises(DefaultSchemaNotInMainDataset):
        dlt.dataset(
            "duckdb",
            "main",
            ["sales", "crm"],
            _use_single_dataset=False,
            _schema_dataset_names={"sales": "sales_raw"},
        )


def test_schema_dataset_names_changed_in_extract() -> None:
    """A mapping changed by a resource stops the run before anything loads, the next run uses it"""
    p = dlt.pipeline("pipe_" + uniq_id(), destination="duckdb", dataset_name="main")
    p.config.use_single_dataset = False

    @dlt.resource
    def digits():
        p.schema_dataset_names = {"crm": "crm_raw"}
        yield [1]

    def _create_sources() -> List[DltSource]:
        return [DltSource(dlt.Schema(name), "module", [digits()]) for name in ("sales", "crm")]

    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(_create_sources())
    assert isinstance(py_ex.value.exception, SchemaDatasetNamesChanged)
    assert not p.has_pending_data
    assert p.schema_dataset_names == {"crm": "crm_raw"}

    p.run(_create_sources())
    assert p.dataset(schema="crm").dataset_name == "crm_raw"
    assert p.dataset(schema="crm")["digits"].select("value").fetchall() == [(1,)]


def test_schema_dataset_names_in_single_dataset() -> None:
    """A mapping does not work with `use_single_dataset`: dlt does not load or read anything"""
    pipeline_name = "pipe_" + uniq_id()

    def assert_not_enabled(f: Callable[[], Any]) -> None:
        with pytest.raises((PipelineStepFailed, SchemaDatasetNamesNotEnabled)) as py_ex:
            f()
        ex = py_ex.value
        if isinstance(ex, PipelineStepFailed):
            ex = ex.exception  # type: ignore[assignment]
        assert isinstance(ex, SchemaDatasetNamesNotEnabled)

    p = dlt.pipeline(pipeline_name, destination="duckdb", dataset_name="main")
    p.config.use_single_dataset = False
    p.run([1], table_name="digits", schema=dlt.Schema("sales"))
    p.schema_dataset_names = {"crm": "crm_raw"}
    p.run([1], table_name="letters", schema=dlt.Schema("crm"))

    p.config.use_single_dataset = True
    for restore_from_destination in (True, False):
        p.config.restore_from_destination = restore_from_destination
        assert_not_enabled(lambda: p.run([2], table_name="digits"))
    assert not p.has_pending_data
    assert_not_enabled(p.sync_destination)
    assert_not_enabled(p.dataset)

    # without local state the mapping comes from the destination
    p._wipe_working_folder()
    p = dlt.pipeline(pipeline_name, destination="duckdb", dataset_name="main")
    assert p.config.use_single_dataset is True
    assert_not_enabled(p.sync_destination)
    assert_not_enabled(lambda: p.dataset().schemas)


# Helper functions for state extraction tests
def _get_state_files_count(storage: ExtractStorage, schema_name: Optional[str] = None) -> int:
    """Get count of state files from extract storage, optionally filtered by schema."""
    all_files = storage.list_files_to_normalize_sorted()
    state_files = [f for f in all_files if "_dlt_pipeline_state" in f]

    if schema_name:
        state_files = [f for f in state_files if schema_name in f]

    return len(state_files)


def _assert_extracted_file_exists(
    storage: ExtractStorage, schema_name: str, file_name: str, should_exist: bool = True
) -> None:
    """Assert whether a file exists in extract storage for a given schema."""
    if should_exist:
        expect_extracted_file(storage, schema_name, file_name, "***")
    else:
        with pytest.raises(FileNotFoundError):
            expect_extracted_file(storage, schema_name, file_name, "***")


def _create_simple_source(
    schema: Schema, resource_name: str, data: TDataItems, use_incremental: bool = False
) -> DltSource:
    """Create a simple DltSource with one resource with optional incremental loading."""
    if use_incremental:
        resource = dlt.resource(data, name=resource_name, incremental=dlt.sources.incremental("id"))
    else:
        resource = dlt.resource(data, name=resource_name)

    return DltSource(schema, "module", [resource])


@pytest.mark.parametrize(
    ("initial_order", "expected_order"),
    [
        (
            ["A", "A", "B", "B", "C"],
            ["A", "A", "B", "B", "C"],
        ),
        (
            ["C", "C", "B", "B", "A"],
            ["C", "C", "B", "B", "A"],
        ),
        (
            ["B", "A", "B", "C", "A"],
            ["B", "B", "A", "A", "C"],
        ),
        (
            ["B", "A", "B", "A", "B"],
            ["B", "B", "B", "A", "A"],
        ),
    ],
)
def test_extract_sources_grouped_by_schema(
    initial_order: list[str],
    expected_order: list[str],
) -> None:
    """Ensure data_to_sources groups sources by schema in the order they are passed so that if there
    are many instances of the same source, they will be extracted one after another, and we can
    attach state to each schema's package without having to wait for everything to finish."""
    sources = [
        DltSource(
            dlt.Schema(f"{schema_name}"), "module", [dlt.resource([1, 2, 3], name=f"resource_{i}")]
        )
        for i, schema_name in enumerate(initial_order)
    ]

    actual_order = data_to_sources(
        data=sources,
        pipeline=dlt.pipeline(destination="dummy"),
    )

    assert [source.schema.name for source in actual_order] == expected_order


@pytest.mark.parametrize(
    "use_single_dataset",
    [True, False],
    ids=["single_dataset", "multi_dataset"],
)
def test_state_extracted_once_for_same_schema_multiple_sources(use_single_dataset: bool) -> None:
    """Test that when multiple sources share the same schema:
    - First extraction: state is extracted
    - Second extraction with same data: state is not extracted (unchanged hash)
    - Third extraction with new incremental data: State is extracted (cursor updated, hash changed)
    """
    schema = dlt.Schema("shared_schema")

    s1 = _create_simple_source(schema, "resource_1", [{"id": 1}, {"id": 2}, {"id": 3}])
    s2 = _create_simple_source(
        schema, "resource_2", [{"id": 4}, {"id": 5}, {"id": 6}], use_incremental=True
    )

    p = dlt.pipeline(destination="dummy")
    p.config.restore_from_destination = True
    p.config.use_single_dataset = use_single_dataset

    # First extraction: state extracted once
    p.extract([s1, s2])
    storage = ExtractStorage(p._normalize_storage_config())

    # both resources in same package
    expect_extracted_file(
        storage, "shared_schema", "resource_1", json.dumps([{"id": 1}, {"id": 2}, {"id": 3}])
    )
    expect_extracted_file(
        storage, "shared_schema", "resource_2", json.dumps([{"id": 4}, {"id": 5}, {"id": 6}])
    )

    _assert_extracted_file_exists(
        storage, "shared_schema", schema.state_table_name, should_exist=True
    )
    assert _get_state_files_count(storage) == 1

    p.normalize()

    # Second extraction: state not extracted (unchanged hash)
    new_s2 = _create_simple_source(
        schema, "resource_2", [{"id": 7}, {"id": 8}, {"id": 9}], use_incremental=True
    )
    p.extract([s1, new_s2])
    storage = ExtractStorage(p._normalize_storage_config())
    _assert_extracted_file_exists(
        storage, "shared_schema", schema.state_table_name, should_exist=True
    )


@pytest.mark.parametrize(
    "use_single_dataset",
    [True, False],
    ids=["single_dataset", "multi_dataset"],
)
def test_state_extracted_per_schema_for_multiple_schemas(use_single_dataset: bool) -> None:
    """Test that when multiple sources have different schemas:
    - First extraction: the first schema gets the state that names all schemas, "schema_b" adds its
      cursor and "schema_c" does not change the state
    - Second extraction with same data: state is not extracted (unchanged hash)
    - Third extraction with incremental change in "schema_b": state is extracted to the schema
      that changed ("schema_b")
    """
    schema_a = dlt.Schema("schema_a")
    schema_b = dlt.Schema("schema_b")
    schema_c = dlt.Schema("schema_c")

    s1 = _create_simple_source(schema_a, "resource_1", [{"id": 1}, {"id": 2}, {"id": 3}])
    s2 = _create_simple_source(
        schema_b, "resource_2", [{"id": 4}, {"id": 5}, {"id": 6}], use_incremental=True
    )
    s3 = _create_simple_source(schema_c, "resource_3", [{"id": 7}, {"id": 8}, {"id": 9}])

    p = dlt.pipeline(destination="dummy")
    p.config.restore_from_destination = True
    p.config.use_single_dataset = use_single_dataset

    # First extraction
    p.extract([s1, s2, s3])
    storage = ExtractStorage(p._normalize_storage_config())

    states = _get_extracted_states(p)
    assert list(states) == ["schema_a", "schema_b"]
    assert states["schema_a"]["schema_names"] == ["schema_a", "schema_b", "schema_c"]
    assert _get_state_files_count(storage) == 2

    p.normalize()

    # Second extraction: no state change, no extraction
    p.extract([s1, s2, s3])
    storage = ExtractStorage(p._normalize_storage_config())
    for s in [schema_a, schema_b, schema_c]:
        _assert_extracted_file_exists(storage, s.name, s.state_table_name, should_exist=False)

    p.normalize()

    # Third extraction: incremental data changed in schema_b
    new_s2 = _create_simple_source(
        schema_b, "resource_2", [{"id": 10}, {"id": 11}, {"id": 12}], use_incremental=True
    )
    p.extract([s1, new_s2, s3])
    storage = ExtractStorage(p._normalize_storage_config())

    assert _get_state_files_count(storage) == 1
    _assert_extracted_file_exists(
        storage, schema_b.name, schema_b.state_table_name, should_exist=True
    )


def _get_extracted_states(p: Pipeline) -> Dict[str, TPipelineState]:
    """Returns the state in each extracted package by schema name, oldest package first"""
    packages = p._get_normalize_storage().extracted_packages
    states: Dict[str, TPipelineState] = {}
    for load_id in p.list_extracted_load_packages():
        if state_doc := packages.get_load_package_state(load_id).get("pipeline_state"):
            state = decompress_state(state_doc["state"])
            assert state["_state_version"] == state_doc["version"]
            states[packages.schema_name(load_id)] = state  # type: ignore[assignment]
    return states


@pytest.mark.parametrize(
    "use_single_dataset",
    [True, False],
    ids=["single_dataset", "multi_dataset"],
)
def test_state_version_increases_in_each_package(use_single_dataset: bool) -> None:
    p = dlt.pipeline(destination="dummy")
    p.config.restore_from_destination = True
    p.config.use_single_dataset = use_single_dataset
    schema_names = ["schema_a", "schema_b", "schema_c"]

    p.extract([_create_incremental_source(name, [1]) for name in schema_names])
    states = _get_extracted_states(p)
    assert list(states) == schema_names
    assert [state["_state_version"] for state in states.values()] == [1, 2, 3]
    # each package has the state of the sources extracted so far
    assert [list(state["sources"]) for state in states.values()] == [
        schema_names[:1],
        schema_names[:2],
        schema_names,
    ]
    assert p.state["_state_version"] == 3
    p.normalize()

    # versions continue in the next run
    p.extract([_create_incremental_source(name, [2]) for name in schema_names])
    states = _get_extracted_states(p)
    assert [state["_state_version"] for state in states.values()] == [4, 5, 6]
    p.normalize()

    # a new schema in another dataset adds a package that updates the main dataset first
    p.extract([_create_incremental_source(name, [3]) for name in ["schema_c", "schema_d"]])
    states = _get_extracted_states(p)
    if use_single_dataset:
        assert list(states) == ["schema_c", "schema_d"]
    else:
        assert list(states) == ["schema_a", "schema_c", "schema_d"]
        assert states["schema_a"]["schema_names"] == [*schema_names, "schema_d"]
    versions = [state["_state_version"] for state in states.values()]
    assert versions == list(range(7, 7 + len(states)))


@pytest.mark.parametrize(
    "use_single_dataset",
    [True, False],
    ids=["single_dataset", "multi_dataset"],
)
def test_state_extraction_mixed_schemas(use_single_dataset: bool) -> None:
    """Test that when two sources share "shared" schema, one source has "unique" schema.
    - First extraction: "shared" gets the state, "unique" does not change it
    - Second extraction with same data: state is not extracted (unchanged hash)
    - Third extraction with incremental change in "shared": state is extracted to the schema
      that changed ("shared")
    """
    shared = dlt.Schema("shared")
    unique = dlt.Schema("unique")

    s1 = _create_simple_source(
        shared, "resource_1", [{"id": 1}, {"id": 2}, {"id": 3}], use_incremental=True
    )
    s2 = _create_simple_source(shared, "resource_2", [{"id": 4}, {"id": 5}, {"id": 6}])
    s3 = _create_simple_source(unique, "resource_3", [{"id": 7}, {"id": 8}, {"id": 9}])

    p = dlt.pipeline(destination="dummy")
    p.config.restore_from_destination = True
    p.config.use_single_dataset = use_single_dataset

    # First extraction
    p.extract([s1, s2, s3])
    storage = ExtractStorage(p._normalize_storage_config())

    _assert_extracted_file_exists(storage, shared.name, shared.state_table_name, should_exist=True)
    _assert_extracted_file_exists(storage, unique.name, unique.state_table_name, should_exist=False)
    assert _get_state_files_count(storage) == 1

    p.normalize()

    # Second extraction: incremental emits a final status change (caught up, no new data)
    p.extract([s1, s2, s3])
    storage = ExtractStorage(p._normalize_storage_config())
    for s in [shared, unique]:
        _assert_extracted_file_exists(storage, s.name, s.state_table_name, should_exist=False)

    p.normalize()

    # third extraction: incremental data changed in shared schema
    new_s1 = _create_simple_source(
        shared, "resource_1", [{"id": 4}, {"id": 5}, {"id": 6}], use_incremental=True
    )
    p.extract([new_s1, s2, s3])
    storage = ExtractStorage(p._normalize_storage_config())

    _assert_extracted_file_exists(storage, shared.name, shared.state_table_name, should_exist=True)
    _assert_extracted_file_exists(storage, unique.name, unique.state_table_name, should_exist=False)
    assert _get_state_files_count(storage) == 1


@pytest.mark.parametrize(
    "resource_defs",
    (
        # single resource will set the section
        [("", "fr_n", "TEST_PIPELINE__CONFIG_SECTIONS", "TEST_PIPELINE__FR_N", "single_res")],
        [("fr_s", "fr_n", "FR_S__CONFIG_SECTIONS", "FR_S__FR_N", "single_res_section")],
        # multiple resources with the same section will set the section name
        # writer settings use source/schema name which is pipeline name
        [
            ("fr_s", "fr_n", "FR_S__CONFIG_SECTIONS", "FR_S__FR_N", "mul_res_same_section_N"),
            ("fr_s", "fr_x", "FR_S__CONFIG_SECTIONS", "FR_S__FR_X", "mul_res_same_section_X"),
        ],
        [
            (
                None,
                "fr_n",
                "TEST_PIPELINE__CONFIG_SECTIONS",
                "TEST_PIPELINE__FR_N",
                "mul_res_same_auto_N",
            ),
            (
                None,
                "fr_x",
                "TEST_PIPELINE__CONFIG_SECTIONS",
                "TEST_PIPELINE__FR_X",
                "mul_res_same_auto_X",
            ),
        ],
        # multiple resources from different sections, section and name come from pipeline
        [
            (
                "fr_s_1",
                "fr_n",
                "CONFIG_SECTIONS__CONFIG_SECTIONS",
                "CONFIG_SECTIONS__FR_N",
                "mul_res_diff_section_N",
            ),
            (
                "fr_s_2",
                "fr_x",
                "CONFIG_SECTIONS__CONFIG_SECTIONS",
                "CONFIG_SECTIONS__FR_X",
                "mul_res_diff_section_X",
            ),
        ],
    ),
    ids=(
        "single_res",
        "single_res_section",
        "mul_res_same_section",
        "mul_res_same_auto",
        "mul_res_diff_section",
    ),
)
def test_extract_config_sections(resource_defs: List[Tuple[str, str, str, str, str]]) -> None:
    """Tests if we can configure resources and extract pipe via fine grained SOURCES__... layout"""
    # do not extract state
    os.environ["RESTORE_FROM_DESTINATION"] = "False"

    pipeline_name = "config_sections"
    pipeline = dlt.pipeline(pipeline_name=pipeline_name)

    rows = 10
    batches = 12

    resources = []

    for section, name, writer_section, config_section, expected_check in resource_defs:

        @dlt.resource(name=name, section=section, standalone=True)
        def data_frames(expected_check_: str, check: str = dlt.config.value):
            # make sure we can pass configuration
            assert check == expected_check_
            for i in range(batches):
                yield [{"i": i, "val": "A" * i}] * rows

        resources.append(data_frames(expected_check))

        # get buffer written and file rotated with each yielded frame
        os.environ[f"SOURCES__{writer_section}__DATA_WRITER__BUFFER_MAX_ITEMS"] = str(rows)
        os.environ[f"SOURCES__{writer_section}__DATA_WRITER__FILE_MAX_ITEMS"] = str(rows)

        # pass check value
        os.environ[f"SOURCES__{config_section}__CHECK"] = expected_check

    pipeline.extract(resources)
    # default schema name follows single resource name or pipeline name if many
    # expected_schema_name = name if len(resources) == 1 else pipeline.pipeline_name
    assert pipeline.default_schema_name == pipeline.pipeline_name

    assert len(pipeline.list_extracted_resources()) == batches * len(resources)


def test_pipeline_resources_injected_sections() -> None:
    from tests.extract.cases.section_source.external_resources import (
        with_external,
        with_bound_external,
        init_resource_f_2,
        resource_f_2,
    )

    # standalone resources must accept the injected sections for lookups
    os.environ["SOURCES__EXTERNAL_RESOURCES__SOURCE_VAL"] = (
        "SOURCES__EXTERNAL_RESOURCES__SOURCE_VAL"
    )
    os.environ["SOURCES__EXTERNAL_RESOURCES__VAL"] = "SOURCES__EXTERNAL_RESOURCES__VAL"
    os.environ["SOURCES__SECTION_SOURCE__VAL"] = "SOURCES__SECTION_SOURCE__VAL"
    os.environ["SOURCES__NAME_OVERRIDDEN__VAL"] = "SOURCES__NAME_OVERRIDDEN__VAL"

    pipeline_name = "config_sections"
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    # the external resources use their standalone sections
    pipeline.run(init_resource_f_2())
    assert pipeline.dataset().init_resource_f_2.fetchall()[0][0] == "SOURCES__SECTION_SOURCE__VAL"
    # schema is pipeline name
    assert "config_sections" in pipeline.schemas
    pipeline.run(resource_f_2())
    # will join already existing schema in the pipeline
    assert "resource_f_2" not in pipeline.schemas
    assert "resource_f_2" in pipeline.default_schema.tables
    assert pipeline.dataset().resource_f_2.fetchall()[0][0] == "SOURCES__NAME_OVERRIDDEN__VAL"

    # the source returns: it's own argument, same via inner resource, and two external resources that are not bound
    # the iterator in the source will force its sections so external resource sections are not used
    pipeline = dlt.pipeline(
        pipeline_name=pipeline_name, destination="duckdb", dataset_name="with_external"
    )
    s_ = with_external()
    pipeline.run(s_)
    ds_ = pipeline.dataset(schema="with_external")
    assert ds_.source_val[["value"]].fetchall()[0] == ("SOURCES__EXTERNAL_RESOURCES__SOURCE_VAL",)
    assert ds_.inner_resource[["value"]].fetchall()[0] == (
        "SOURCES__EXTERNAL_RESOURCES__SOURCE_VAL",
    )
    assert ds_.init_resource_f_2[["value"]].fetchall()[0] == ("SOURCES__EXTERNAL_RESOURCES__VAL",)
    assert ds_.resource_f_2[["value"]].fetchall()[0] == ("SOURCES__EXTERNAL_RESOURCES__VAL",)
    # assert pipeline.dataset(schema="with_external").init_resource_f_2.fetchall()[0][0] == "SOURCES__SECTION_SOURCE__VAL"
    assert "with_external" in pipeline.schemas

    pipeline = dlt.pipeline(
        pipeline_name=pipeline_name, destination="duckdb", dataset_name="with_bound_external"
    )
    s_ = with_bound_external()
    pipeline.run(s_)
    ds_ = pipeline.dataset(schema="with_bound_external")
    assert ds_.source_val[["value"]].fetchall()[0] == ("SOURCES__EXTERNAL_RESOURCES__SOURCE_VAL",)
    assert ds_.inner_resource[["value"]].fetchall()[0] == (
        "SOURCES__EXTERNAL_RESOURCES__SOURCE_VAL",
    )
    assert ds_.init_resource_f_2[["value"]].fetchall()[0] == ("SOURCES__EXTERNAL_RESOURCES__VAL",)
    assert ds_.resource_f_2[["value"]].fetchall()[0] == ("SOURCES__EXTERNAL_RESOURCES__VAL",)
    # assert pipeline.dataset(schema="with_external").init_resource_f_2.fetchall()[0][0] == "SOURCES__SECTION_SOURCE__VAL"
    assert "with_bound_external" in pipeline.schemas


def test_mark_hints() -> None:
    # this resource emits table schema with first item
    @dlt.resource
    def with_mark():
        yield dlt.mark.with_hints(
            {"id": 1},
            dlt.mark.make_hints(
                table_name="spec_table", write_disposition="merge", primary_key="id"
            ),
        )
        yield {"id": 2}

    p = dlt.pipeline(destination="dummy", pipeline_name="mark_pipeline")
    p.extract(with_mark())
    storage = ExtractStorage(p._normalize_storage_config())
    expect_extracted_file(storage, "mark", "spec_table", json.dumps([{"id": 1}, {"id": 2}]))
    p.normalize()
    # no "with_mark" table in the schema: we update resource hints before any table schema is computed
    assert "with_mark" not in p.default_schema.tables
    assert "spec_table" in p.default_schema.tables
    # resource name is kept
    assert p.default_schema.tables["spec_table"]["resource"] == "with_mark"


def test_mark_hints_with_variant() -> None:
    @dlt.resource(primary_key="pk")
    def with_table_hints():
        # dispatch to table a
        yield dlt.mark.with_hints(
            {"id": 1, "pk": "A"},
            dlt.mark.make_hints(
                table_name="table_a", columns=[{"name": "id", "data_type": "bigint"}]
            ),
            create_table_variant=True,
        )

        # dispatch to table b
        yield dlt.mark.with_hints(
            {"id": 2, "pk": "B"},
            dlt.mark.make_hints(table_name="table_b", write_disposition="replace"),
            create_table_variant=True,
        )

        # item to resource
        yield {"id": 3, "pk": "C"}
        # table a with table_hints
        yield dlt.mark.with_table_name({"id": 4, "pk": "D"}, "table_a")
        # table b with table_hints
        yield dlt.mark.with_table_name({"id": 5, "pk": "E"}, "table_b")

    pipeline_name = "pipe_" + uniq_id()
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    info = pipeline.run(with_table_hints)
    assert_load_info(info)
    assert pipeline.last_trace.last_normalize_info.row_counts == {
        "_dlt_pipeline_state": 1,
        "table_a": 2,
        "table_b": 2,
        "with_table_hints": 1,
    }
    # check table counts
    assert_table_counts(pipeline, {"table_a": 2, "table_b": 2, "with_table_hints": 1})


def test_mark_hints_variant_dynamic_name() -> None:
    @dlt.resource(table_name=lambda item: "table_" + item["tag"])
    def with_table_hints():
        # dispatch to table a
        yield dlt.mark.with_hints(
            {"id": 1, "pk": "A", "tag": "a"},
            dlt.mark.make_hints(
                table_name="table_a",
                primary_key="pk",
                columns=[{"name": "id", "data_type": "bigint"}],
            ),
            create_table_variant=True,
        )

        # dispatch to table b
        yield dlt.mark.with_hints(
            {"id": 2, "pk": "B", "tag": "b"},
            dlt.mark.make_hints(table_name="table_b", write_disposition="replace"),
            create_table_variant=True,
        )

        # dispatch by tag
        yield {"id": 3, "pk": "C", "tag": "c"}
        yield {"id": 4, "pk": "D", "tag": "a"}
        yield {"id": 5, "pk": "E", "tag": "b"}

    pipeline_name = "pipe_" + uniq_id()
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    info = pipeline.run(with_table_hints)
    assert_load_info(info)
    assert pipeline.last_trace.last_normalize_info.row_counts == {
        "_dlt_pipeline_state": 1,
        "table_a": 2,
        "table_b": 2,
        "table_c": 1,
    }
    # check table counts
    assert_table_counts(pipeline, {"table_a": 2, "table_b": 2, "table_c": 1})


def test_restore_state_on_dummy() -> None:
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)
    p.config.restore_from_destination = True
    info = p.run([1, 2, 3], table_name="dummy_table")
    print(info)
    assert p.first_run is False
    # no effect
    p.sync_destination()
    assert p.state["_state_version"] == 1

    # wipe out storage
    p._wipe_working_folder()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)
    assert p.first_run is True
    p.sync_destination()
    assert p.first_run is True
    assert p.state["_state_version"] == 0


def test_restore_state_schema_fetch_fails_keeps_local_schemas() -> None:
    """`DestinationUndefinedEntity` raised while fetching schemas from the destination must
    not wipe local schemas, even when a newer remote state was found before the failure."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    p.run([1, 2, 3], table_name="digits")
    state_version = p.state["_state_version"]

    # a newer remote state forces a full schema refresh which then fails
    remote_state = p._get_state()
    remote_state.pop("_local")
    remote_state["_state_version"] += 1
    remote_state["_version_hash"] = "remote-hash"
    with (
        patch.object(p, "_restore_state_from_destination", return_value=remote_state),
        patch.object(
            p,
            "_get_schemas_from_destination",
            side_effect=DestinationUndefinedEntity("no version table"),
        ),
    ):
        p.sync_destination()

    assert p.default_schema_name == pipeline_name
    assert "digits" in p.default_schema.tables
    assert p.state["_state_version"] == state_version


def test_restore_state_on_destination_dataset_name_change(caplog: Any) -> None:
    """The dataset_name set by the user is authoritative. When the pipeline restores state
    from a destination dataset that was copied from another, the remote state contains
    the old dataset_name. The pipeline must use the user's dataset_name
    and update the state accordingly"""

    @dlt.resource(write_disposition="merge", primary_key="id")
    def items(data):
        yield data

    pipeline_name = "pipe_" + uniq_id()

    # initial run to original_dataset
    pipeline = dlt.pipeline(pipeline_name, destination="duckdb", dataset_name="original_dataset")

    load_info = pipeline.run(items([{"id": 1, "name": "Bob"}]))
    assert_load_info(load_info)
    assert pipeline.dataset_name == "original_dataset"
    assert pipeline.state["dataset_name"] == "original_dataset"

    # copy all tables from original_dataset to new_dataset
    # (simulates the user copying a dataset)
    with pipeline.sql_client() as client:
        client.execute_sql("CREATE SCHEMA IF NOT EXISTS new_dataset")
        tables = client.execute_sql(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'original_dataset'"
        )
        for (table_name,) in tables:
            client.execute_sql(
                f"CREATE TABLE new_dataset.{table_name} AS SELECT * FROM"
                f" original_dataset.{table_name}"
            )

    # wipe local state
    # (simulates ephemeral envs)
    pipeline._wipe_working_folder()

    # pipeline pointing at new_dataset
    pipeline = dlt.pipeline(pipeline_name, destination="duckdb", dataset_name="new_dataset")

    # state restored from new_dataset must not revert dataset_name to original_dataset
    with capture_dlt_logger(caplog) as caplog:
        load_info = pipeline.run(items([{"id": 1, "name": "Bob"}, {"id": 2, "name": "Alice"}]))
    assert_load_info(load_info)
    assert pipeline.dataset_name == "new_dataset"
    assert pipeline.state["dataset_name"] == "new_dataset"

    # warning was emitted about dataset_name mismatch
    warning_message = caplog.records[0].message
    assert "the remote state contains a different dataset_name" in warning_message

    # verify data landed in new_dataset, not original_dataset
    with pipeline.sql_client() as client:
        original_rows = client.execute_sql("SELECT id, name FROM original_dataset.items")
        new_rows = client.execute_sql("SELECT id, name FROM new_dataset.items")
        assert original_rows == [(1, "Bob")]
        assert set(new_rows) == {(1, "Bob"), (2, "Alice")}


def test_first_run_flag() -> None:
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)
    assert p.first_run is True
    # attach
    p = dlt.attach(pipeline_name=pipeline_name)
    assert p.first_run is True
    p.extract([1, 2, 3], table_name="dummy_table")
    assert p.first_run is True
    # attach again
    p = dlt.attach(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)
    assert p.first_run is True
    assert len(p.list_extracted_load_packages()) > 0
    p.normalize()
    assert len(p.list_normalized_load_packages()) > 0
    assert p.first_run is True
    # load will change the flag
    p.load()
    assert p.first_run is False
    # attach again
    p = dlt.attach(pipeline_name=pipeline_name)
    assert p.first_run is False
    # wipe the pipeline
    p._create_pipeline()
    assert p.first_run is True
    p._save_state(p._get_state())
    p = dlt.attach(pipeline_name=pipeline_name)
    assert p.first_run is True


def test_has_pending_data_flag() -> None:
    p = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination=DUMMY_COMPLETE)
    assert p.has_pending_data is False
    p.extract([1, 2, 3], table_name="dummy_table")
    assert p.has_pending_data is True
    p.normalize()
    assert p.has_pending_data is True
    p.load()
    assert p.has_pending_data is False


@pytest.mark.parametrize("pending", ["extracted", "normalized"])
def test_first_run_sync_keeps_pending_packages(pending: str) -> None:
    """A pipeline that never loaded has no dataset yet: the destination sync in `run` keeps its
    pending package, which is loaded while the new data is not extracted."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    (load_id,) = p.extract([{"id": 301}], table_name="records").loads_ids
    if pending == "normalized":
        p.normalize()

    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    assert p.first_run is True
    load_info = p.run([{"id": 302}], table_name="records")
    assert load_info.loads_ids == [load_id]
    with p.sql_client() as client:
        assert [r[0] for r in client.execute_sql("SELECT id FROM records")] == [301]


@pytest.mark.parametrize("loading", ["package_loaded", "load_started"])
def test_first_run_sync_resets_after_load_started(loading: str) -> None:
    """A first load that reached the destination without finishing leaves `first_run` set. The
    destination sync still resets such a pipeline when its dataset got dropped."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    for batch in ([{"id": 1}], [{"id": 2}]):
        p.extract(numbers(batch))
        p.normalize()
    pending = p.list_normalized_load_packages()

    failing_load: ContextManager[Any]
    if loading == "package_loaded":
        load_single_package = Load.load_single_package

        def fail_on_second(self: Load, load_id: str, schema: Schema) -> None:
            if load_id == pending[1]:
                raise RuntimeError("destination went away")
            load_single_package(self, load_id, schema)

        failing_load = patch.object(Load, "load_single_package", fail_on_second)
    else:
        # fails after the dataset got initialized for the first package
        failing_load = patch.object(Load, "complete_jobs", side_effect=RuntimeError("crash"))
    with failing_load, pytest.raises(PipelineStepFailed):
        p.load()
    assert p.first_run is True
    with p.sql_client() as client:
        client.drop_dataset()

    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    load_info = p.run(numbers([{"id": 1}, {"id": 2}, {"id": 3}]))
    assert not set(load_info.loads_ids) & set(pending)
    with p.sql_client() as client:
        rows = [r[0] for r in client.execute_sql("SELECT id FROM numbers ORDER BY id")]
    assert rows == [1, 2, 3]


def test_sentry_tracing() -> None:
    import sentry_sdk

    os.environ["RUNTIME__SENTRY_DSN"] = TEST_SENTRY_DSN
    Container()[PluggableRunContext].reload()

    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)

    # def inspect_transaction(ctx):
    #     print(ctx)
    #     return 1.0

    # sentry_sdk.Hub.current.client.options["traces_sampler"] = inspect_transaction

    # def inspect_events(event, hint):
    #     print(event)
    #     print(hint)
    #     return event

    # sentry_sdk.Hub.current.client.options["before_send"] = inspect_events

    @dlt.resource
    def r_check_sentry():
        assert sentry_sdk.Scope.get_current_scope().span.op == "extract"
        assert sentry_sdk.Scope.get_current_scope().transaction.name == "run"
        yield [1, 2, 3]

    p.run(r_check_sentry)
    assert sentry_sdk.Hub.current.scope.span is None
    sentry_sdk.flush()

    @dlt.resource
    def r_fail():
        raise NotImplementedError()

    # run pipeline with error in extract
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(r_fail)
    assert py_ex.value.step == "extract"
    # sentry cleaned up
    assert sentry_sdk.Hub.current.scope.span is None

    # run pipeline with error in load
    os.environ["FAIL_SCHEMA_UPDATE"] = "true"
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(r_check_sentry)
    assert py_ex.value.step == "load"
    assert sentry_sdk.Hub.current.scope.span is None


def test_pipeline_state_on_extract_exception() -> None:
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")

    @dlt.resource
    def data_piece_1():
        yield [1, 2, 3]
        yield [3, 4, 5]

    @dlt.resource
    def data_piece_2():
        yield [6, 7, 8]
        raise NotImplementedError()

    with pytest.raises(PipelineStepFailed) as pip_ex:
        p.run([data_piece_1, data_piece_2], write_disposition="replace")
    # make sure that exception has right step info
    assert pip_ex.value.load_id in pip_ex.value.step_info.loads_ids
    assert pip_ex.value.is_package_partially_loaded is False
    assert pip_ex.value.has_pending_data is False
    # print(pip_ex.value.load_id)
    # print(pip_ex.value.step_info.asdict())
    # print(p._last_trace.last_pipeline_step_trace("extract").exception_traces)

    # first run didn't really happen
    assert p.first_run is True
    assert p.has_data is False
    assert p.default_schema_name is None
    # live schemas created during extract are popped from mem
    assert len(p._schema_storage.list_schemas()) == 0

    # restore the pipeline
    p = dlt.attach(pipeline_name)
    assert p.first_run is True
    assert p.has_data is False
    # no schema was saved to storage, the one above was only in memory
    assert p._schema_storage.list_schemas() == []
    assert p.default_schema_name is None

    # same but with multiple sources generating many schemas

    @dlt.source
    def data_schema_1():
        return data_piece_1

    @dlt.source
    def data_schema_2():
        return data_piece_1

    @dlt.source
    def data_schema_3():
        return data_piece_2

    # new pipeline
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)

    with pytest.raises(PipelineStepFailed):
        p.run([data_schema_1(), data_schema_2(), data_schema_3()], write_disposition="replace")

    # first run didn't really happen
    assert p.first_run is True
    assert p.has_data is False
    # live schemas created during extract are popped from mem
    assert len(p._schema_storage.list_schemas()) == 0
    assert p.default_schema_name is None

    p.run([data_schema_1(), data_schema_2()], write_disposition="replace")
    assert set(p.schema_names) == set(p._schema_storage.list_schemas())


def test_run_with_table_name_exceeding_path_length() -> None:
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name)

    # we must fix that
    with pytest.raises(PipelineStepFailed) as sf_ex:
        p.extract([1, 2, 3], table_name="TABLE_" + "a" * 267)
    assert isinstance(sf_ex.value.__context__, OSError)


@pytest.mark.parametrize(
    "raise_on_failed_jobs",
    [True, False],
    ids=["raise_exception", "no_exception"],
)
def test_raise_pending_on_failed_job(raise_on_failed_jobs: bool) -> None:
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "false"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = str(raise_on_failed_jobs)
    os.environ["DESTINATION__DUMMY__FAIL_TABLE_NAMES"] = '["numbers"]'
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    s = DltSource(
        Schema("source"),
        "module",
        [
            dlt.resource([1, 2, 3], table_name="numbers", name="numbers"),
            dlt.resource(["a", "b", "c"], table_name="letters", name="letters"),
        ],
    )
    if raise_on_failed_jobs:
        with pytest.raises(PipelineStepFailed) as py_ex:
            p.run(s)
        assert py_ex.value.step == "load"
        assert py_ex.value.load_id is not None
        assert py_ex.value.load_id in py_ex.value.step_info.loads_ids
        assert py_ex.value.has_pending_data is True
        assert py_ex.value.is_package_partially_loaded is True
        package_info = p.get_load_package_info(py_ex.value.step_info.loads_ids[0])
        assert package_info.state == "normalized"
        assert isinstance(py_ex.value.__context__, LoadClientJobTerminalRetry)
        assert isinstance(py_ex.value.__context__, DestinationTerminalException)
        # retried jobs and their exceptions are present in the last trace
        trace_step = [step for step in p.last_trace.steps if step.step == "load"][-1]
        trace_package = trace_step.step_info.load_packages[0]
        assert trace_package.load_id == py_ex.value.load_id
        retried_jobs = [
            job for job in trace_package.jobs["new_jobs"] if job.job_file_info.retry_count > 0
        ]
        assert len(retried_jobs) == 1
        assert "configured to fail" in retried_jobs[0].failed_message
        # next call reraises
        with pytest.raises(PipelineStepFailed) as py_ex:
            p.run()
        assert isinstance(py_ex.value.__context__, LoadClientJobTerminalRetry)
    else:
        load_info = p.run(s)
        assert load_info.has_failed_jobs is True
        package_info = p.get_load_package_info(load_info.loads_ids[0])
        assert package_info.state == "loaded"
        assert PackageStorage.is_package_partially_loaded(load_info.load_packages[0]) is True


@pytest.mark.parametrize(
    "raise_on_failed_jobs",
    [True, False],
    ids=["raise_exception", "no_exception"],
)
def test_raise_on_failed_job(raise_on_failed_jobs: bool) -> None:
    os.environ["FAIL_PROB"] = "1.0"
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "true"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = str(raise_on_failed_jobs)
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    s = DltSource(
        Schema("source"),
        "module",
        [
            dlt.resource([1, 2, 3], table_name="numbers", name="numbers"),
            dlt.resource(["a", "b", "c"], table_name="letters", name="letters"),
        ],
    )
    if raise_on_failed_jobs:
        with pytest.raises(PipelineStepFailed) as py_ex:
            p.run(s)
        assert py_ex.value.step == "load"
        assert py_ex.value.load_id is not None
        assert py_ex.value.load_id in py_ex.value.step_info.loads_ids
        # loaded
        assert py_ex.value.has_pending_data is False
        # all jobs failed but the schema was migrated at the destination
        assert py_ex.value.is_package_partially_loaded is True
        # get package info
        package_info = p.get_load_package_info(py_ex.value.step_info.loads_ids[0])
        assert package_info.state == "aborted"
        # the abort cleanup runs first, then the job failure is re-raised
        assert isinstance(py_ex.value.__cause__, LoadClientJobFailed)
        assert isinstance(py_ex.value.__cause__, DestinationTerminalException)
        assert retry_load()(py_ex.value) is False
        assert p.list_normalized_load_packages() == []
        # next call to run does nothing
        load_info = p.run()
        assert load_info is None
    else:
        load_info = p.run(s)
        assert load_info.has_failed_jobs is True
        package_info = p.get_load_package_info(load_info.loads_ids[0])
        assert package_info.state == "aborted"
        # schema migrated at the destination even though all jobs failed
        assert PackageStorage.is_package_partially_loaded(load_info.load_packages[0]) is True


def test_abort_package() -> None:
    """Test manual abort of a pending package."""
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "false"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["DESTINATION__DUMMY__FAIL_TABLE_NAMES"] = '["numbers"]'
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    s = DltSource(
        Schema("source"),
        "module",
        [
            dlt.resource([1, 2, 3], table_name="numbers", name="numbers"),
            dlt.resource(["a", "b", "c"], table_name="letters", name="letters"),
        ],
    )

    # first run fails with terminal error, package stays pending
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(s)
    assert isinstance(py_ex.value.__context__, LoadClientJobTerminalRetry)
    assert isinstance(py_ex.value.__context__, DestinationTerminalException)

    # package is still pending (normalized state)
    load_id = py_ex.value.step_info.loads_ids[0]
    package_info = p.get_load_package_info(load_id)
    assert package_info.state == "normalized"

    # the first run completed the letters job — its metrics should be persisted
    first_run_metrics: Dict[str, Any] = py_ex.value.step_info.metrics[load_id][0]["job_metrics"]  # type: ignore[typeddict-item]
    completed_job_ids = [jid for jid, m in first_run_metrics.items() if m.state == "completed"]
    assert len(completed_job_ids) > 0, "letters job should have completed before abort"

    # manually abort the package
    p.abort_packages()
    load_info = p.last_trace.last_load_info

    # package is now aborted
    assert load_info is not None
    assert load_info.load_packages[0].load_id == load_id
    assert load_info.load_packages[0].state == "aborted"

    # abort load_info preserves job metrics from the pre-abort run
    abort_metrics = load_info.metrics[load_id][0]["job_metrics"]
    for jid in completed_job_ids:
        assert jid in abort_metrics, f"metrics for completed job {jid} lost during abort"

    # dataset_name is present (None for dummy destination)
    assert "dataset_name" in load_info.metrics[load_id][0]
    # timestamps are stamped by the step info machinery, not by the abort path
    assert load_info.metrics[load_id][0]["started_at"] is not None
    assert load_info.metrics[load_id][0]["finished_at"] is not None

    # next run does nothing (no pending packages)
    load_info = p.run()
    assert load_info is None


def test_abort_package_wipes_other_packages() -> None:
    """Test that aborting a package also deletes other pending packages and re-syncs state."""
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "false"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["DESTINATION__DUMMY__FAIL_TABLE_NAMES"] = '["numbers"]'
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    s1 = DltSource(
        Schema("source"),
        "module",
        [
            dlt.resource([1, 2, 3], table_name="numbers", name="numbers"),
            dlt.resource(["a", "b", "c"], table_name="letters", name="letters"),
        ],
    )

    # first run fails with terminal error, package stays pending
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(s1)
    assert isinstance(py_ex.value.__context__, LoadClientJobTerminalRetry)
    failed_load_id = py_ex.value.step_info.loads_ids[0]

    # extract and normalize another package (this one will also be pending)
    s2 = DltSource(
        Schema("source"),
        "module",
        [dlt.resource(["x", "y", "z"], table_name="letters2", name="letters2")],
    )
    p.extract(s2)
    p.normalize()

    # ensure we have 2 normalized packages
    normalized_packages = p.list_normalized_load_packages()
    assert len(normalized_packages) == 2
    assert failed_load_id in normalized_packages

    second_load_id = [lid for lid in normalized_packages if lid != failed_load_id][0]

    # check the abort plan on a dry run
    dry_run = p.abort_packages(dry_run=True)
    assert dry_run is not None
    package_to_abort = dry_run["package_to_abort"]
    assert package_to_abort is not None and package_to_abort["load_id"] == failed_load_id
    assert second_load_id in dry_run["packages_to_delete"]

    p.abort_packages()
    load_info = p.last_trace.last_load_info

    # package is now aborted
    assert load_info is not None
    assert load_info.load_packages[0].load_id == failed_load_id
    assert load_info.load_packages[0].state == "aborted"

    # second package should have been deleted (no longer exists in normalized)
    normalized_packages_after = p.list_normalized_load_packages()
    assert len(normalized_packages_after) == 0
    assert second_load_id not in normalized_packages_after

    # next run should work normally
    os.environ.pop("DESTINATION__DUMMY__FAIL_TABLE_NAMES", None)
    os.environ["COMPLETED_PROB"] = "1.0"
    load_info = p.run([4, 5, 6], table_name="new_numbers")
    assert load_info is not None
    assert load_info.has_failed_jobs is False


@pytest.mark.parametrize("has_snapshot", [True, False], ids=["from_snapshot", "legacy_fallback"])
def test_abort_package_restores_state(has_snapshot: bool, caplog: Any) -> None:
    """Abort restores local state from the package snapshot without destination access;
    legacy packages without a snapshot abort without restoring the state and warn."""
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "false"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def letters(data):
        yield data

    load_info = p.run(
        [
            numbers([{"id": 1}, {"id": 2}, {"id": 3}]),
            letters([{"id": 4, "val": "a"}, {"id": 5, "val": "b"}, {"id": 6, "val": "c"}]),
        ]
    )
    assert_load_info(load_info)
    assert (
        p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]["id"]["last_value"]
        == 3
    )
    assert (
        p.state["sources"][pipeline_name]["resources"]["letters"]["incremental"]["id"]["last_value"]
        == 6
    )

    baseline_version = p.state["_state_version"]
    baseline_hash = p.state["_version_hash"]

    original_execute_sql = DuckDbSqlClient.execute_sql

    def mock_execute_sql(self, sql, *args, **kwargs):
        if "letters" in sql.lower():
            raise DestinationTerminalException("Mocked SQL failure for letters")
        return original_execute_sql(self, sql, *args, **kwargs)

    with patch.object(DuckDbSqlClient, "execute_sql", mock_execute_sql):
        with pytest.raises(PipelineStepFailed) as exc_info:
            p.run(
                [
                    numbers([{"id": 4}, {"id": 5}, {"id": 6}]),
                    letters([{"id": 7, "val": "a"}, {"id": 8, "val": "b"}, {"id": 9, "val": "c"}]),
                ]
            )
    assert exc_info.value.is_package_partially_loaded is True
    assert isinstance(exc_info.value.exception, LoadClientJobTerminalRetry)

    assert (
        p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]["id"]["last_value"]
        == 6
    )
    assert (
        p.state["sources"][pipeline_name]["resources"]["letters"]["incremental"]["id"]["last_value"]
        == 9
    )

    pending_packages = p.list_normalized_load_packages()
    assert len(pending_packages) == 1
    pending_load_id = pending_packages[0]

    if not has_snapshot:
        # legacy package without a snapshot: the abort works but cannot restore the state
        packages = p._get_load_storage().normalized_packages
        packages.storage.delete_folder(
            os.path.join(pending_load_id, PackageStorage.RESTORE_FOLDER), recursively=True
        )

    # the whole abort is local: no single SQL statement may reach the destination
    def offline_execute_sql(self, sql, *args, **kwargs):
        raise DestinationTerminalException("destination is offline")

    with capture_dlt_logger(caplog) as caplog:
        with patch.object(DuckDbSqlClient, "execute_sql", offline_execute_sql):
            p.abort_packages()
    load_info = p.last_trace.last_load_info
    assert load_info is not None
    assert load_info.load_packages[0].load_id == pending_load_id
    assert load_info.load_packages[0].state == "aborted"

    assert len(p.list_normalized_load_packages()) == 0
    assert len(p.list_extracted_load_packages()) == 0
    # the aborted package record survives locally, failed jobs stay visible
    assert pending_load_id in p.list_completed_load_packages()
    failed_jobs = p.list_failed_jobs_in_package(pending_load_id)
    assert len(failed_jobs) == 1
    assert "letters" in failed_jobs[0].job_file_info.table_name

    resources_state = p.state["sources"][pipeline_name]["resources"]
    numbers_cursor = resources_state["numbers"]["incremental"]["id"]["last_value"]
    letters_cursor = resources_state["letters"]["incremental"]["id"]["last_value"]
    if has_snapshot:
        assert p.state["_state_version"] == baseline_version
        assert p.state["_version_hash"] == baseline_hash
        assert (numbers_cursor, letters_cursor) == (3, 6)
    else:
        # the state stays at the failed run's values, only a warning is logged
        assert "no restore snapshot" in caplog.text
        assert p.state["_version_hash"] != baseline_hash
        assert (numbers_cursor, letters_cursor) == (6, 9)


def test_extract_writes_restore_snapshot() -> None:
    """Every package created by extract carries a restore snapshot that survives normalize."""
    pipeline = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination="dummy")
    s1 = DltSource(Schema("schema_one"), "module", [dlt.resource([1, 2], name="ones")])
    s2 = DltSource(Schema("schema_two"), "module", [dlt.resource(["a"], name="letters")])
    pipeline.extract([s1, s2])

    extracted_ids = pipeline.list_extracted_load_packages()
    assert len(extracted_ids) == 2
    extracted = pipeline._get_normalize_storage().extracted_packages
    for load_id in extracted_ids:
        assert extracted.can_restore_pipeline_state(load_id)

    pipeline.normalize()
    normalized = pipeline._get_load_storage().normalized_packages
    normalized_ids = pipeline.list_normalized_load_packages()
    assert len(normalized_ids) == 2
    for load_id in normalized_ids:
        assert normalized.can_restore_pipeline_state(load_id)


def test_abort_pending_packages_queue() -> None:
    """With several pending packages only the oldest (being loaded) is aborted with a
    record; the others are deleted and state rewinds to the start of the oldest one."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    def cursor() -> int:
        incremental = p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]
        return incremental["id"]["last_value"]

    def loaded_ids() -> List[int]:
        with p.sql_client() as client:
            return [row[0] for row in client.execute_sql("SELECT id FROM numbers ORDER BY id")]

    load_info = p.run(numbers([{"id": 1}, {"id": 2}, {"id": 3}]))
    assert_load_info(load_info)
    baseline_hash = p.state["_version_hash"]
    assert cursor() == 3

    # three pending packages, each advancing the incremental cursor
    for batch in ([{"id": 4}], [{"id": 5}], [{"id": 6}]):
        p.extract(numbers(batch))
        p.normalize()
    pending = p.list_normalized_load_packages()
    assert len(pending) == 3
    head_id = pending[0]
    assert cursor() == 6

    dry_run = p.abort_packages(dry_run=True)
    assert dry_run is not None
    package_to_abort = dry_run["package_to_abort"]
    assert package_to_abort is not None and package_to_abort["load_id"] == head_id
    assert dry_run["packages_to_delete"] == pending[1:]
    p.abort_packages()
    load_info = p.last_trace.last_load_info
    assert load_info.load_packages[0].load_id == head_id
    assert load_info.load_packages[0].state == "aborted"

    # all pending packages removed, only the aborted head keeps a record
    assert p.list_normalized_load_packages() == []
    completed = p.list_completed_load_packages()
    assert head_id in completed
    assert pending[1] not in completed and pending[2] not in completed
    # state rewinds to the start of the aborted head package, no pending data was loaded
    assert p.state["_version_hash"] == baseline_hash
    assert cursor() == 3
    assert loaded_ids() == [1, 2, 3]

    # aborting at a package that is not being loaded deletes it and newer packages
    # without a record, older packages stay intact and loadable
    for batch in ([{"id": 4}], [{"id": 5}], [{"id": 6}]):
        p.extract(numbers(batch))
        p.normalize()
    pending = p.list_normalized_load_packages()
    assert len(pending) == 3
    plan = p.abort_packages(load_id=pending[1])
    assert plan is not None
    assert plan["package_to_abort"] is None
    assert plan["packages_to_delete"] == pending[1:]
    assert p.list_normalized_load_packages() == [pending[0]]
    # state rewinds to the middle package's start, after the oldest package's extract
    assert cursor() == 4
    load_info = p.load()
    assert load_info.loads_ids == [pending[0]]
    assert loaded_ids() == [1, 2, 3, 4]

    # a completed package is not pending: it cannot be aborted and the state stays
    with pytest.raises(LoadPackageNotFound):
        p.abort_packages(load_id=pending[0])
    assert cursor() == 4


def test_abort_packages_restores_first_run() -> None:
    """Abort rewinds `first_run` with the snapshot: a never-loaded pipeline is a first run
    again, a pipeline that loaded stays past its first run."""
    os.environ["COMPLETED_PROB"] = "1.0"
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    p.extract([1, 2, 3], table_name="digits")
    p.normalize()
    assert p.first_run is True
    p.abort_packages()
    # rewound to a fresh state: the pipeline never loaded anything
    assert p.first_run is True
    assert p.state["_local"]["first_run"] is True
    assert p.default_schema_name is None
    assert p.state["_state_version"] == 0

    # a pipeline that loaded keeps first_run unset after abort
    p.run([1, 2, 3], table_name="digits")
    assert p.first_run is False
    state_version = p.state["_state_version"]
    p.extract([{"a": 1}], table_name="letters")
    p.normalize()
    p.abort_packages()
    assert p.first_run is False
    assert p.state["_local"]["first_run"] is False
    assert p.state["_state_version"] == state_version
    assert "digits" in p.default_schema.tables
    assert "letters" not in p.default_schema.tables


def _create_incremental_source(schema_name: str, ids: List[int]) -> DltSource:
    """Creates a source that loads `ids` to a table named after the schema"""
    table_name = schema_name.replace("schema", "table")
    return _create_simple_source(
        Schema(schema_name), table_name, [{"id": i} for i in ids], use_incremental=True
    )


def _get_cursors(p: Pipeline) -> Dict[str, int]:
    """Returns the last incremental value of each schema in the pipeline state"""
    return {
        schema_name: resource["incremental"]["id"]["last_value"]
        for schema_name, source in p.state.get("sources", {}).items()
        for resource in source["resources"].values()
    }


def _assert_loaded_ids(p: Pipeline, schema_names: List[str], ids: List[int]) -> None:
    for schema_name in schema_names:
        with p.sql_client(schema_name) as client:
            table_name = schema_name.replace("schema", "table")
            rows = client.execute_sql(f"SELECT id FROM {table_name} ORDER BY id")
        assert [row[0] for row in rows] == ids


def _get_package_tables(p: Pipeline, load_id: str) -> Set[str]:
    jobs = p.get_load_package_info(load_id).jobs["new_jobs"]
    return {job.job_file_info.table_name for job in jobs}


def _load_and_abort_schema(p: Pipeline, schema_name: str) -> None:
    """Loads pending packages, fails the one that loads `schema_name` and aborts it"""
    table_name = schema_name.replace("schema", "table")
    original_execute_sql = DuckDbSqlClient.execute_sql

    def mock_execute_sql(self, sql, *args, **kwargs):
        if table_name in sql.lower():
            raise DestinationTerminalException("Mocked SQL failure for " + table_name)
        return original_execute_sql(self, sql, *args, **kwargs)

    with patch.object(DuckDbSqlClient, "execute_sql", mock_execute_sql):
        with pytest.raises(PipelineStepFailed):
            p.load()
    p.abort_packages()
    assert not p.has_pending_data


@pytest.mark.parametrize(
    "use_single_dataset,default_schema_name,load_order",
    [
        (True, "schema_a", ["schema_a", "schema_b"]),
        (True, "schema_b", ["schema_a", "schema_b"]),
        (False, "schema_a", ["schema_a", "schema_b"]),
        # the main dataset loads first
        (False, "schema_b", ["schema_b", "schema_a"]),
    ],
    ids=[
        "single-default-first",
        "single-default-second",
        "separate-default-first",
        "separate-default-second",
    ],
)
def test_abort_second_package_keeps_state_of_first(
    use_single_dataset: bool, default_schema_name: str, load_order: List[str]
) -> None:
    """Two sources with own schemas load in two packages. The second one is aborted: the state in
    the destination has the cursor of the loaded source only, so the next run loads each row once"""
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["USE_SINGLE_DATASET"] = str(use_single_dataset)
    os.environ["RESTORE_FROM_DESTINATION"] = "true"
    pipeline_name = "pipe_" + uniq_id()
    first_schema_name, second_schema_name = load_order

    p = dlt.pipeline(pipeline_name, destination="duckdb")
    p.run(_create_incremental_source(default_schema_name, [1]))
    p.extract([_create_incremental_source(name, [1, 2]) for name in ("schema_a", "schema_b")])
    p.normalize()
    load_ids = p.list_normalized_load_packages()
    assert [p.get_load_package_info(load_id).schema_name for load_id in load_ids] == load_order
    for load_id in load_ids:
        assert "_dlt_pipeline_state" in _get_package_tables(p, load_id)
    _load_and_abort_schema(p, second_schema_name)

    # the same state is found on this and on another machine
    pipelines_dir = os.path.join(get_test_storage_root(), "fresh_machine")
    fresh_p = dlt.pipeline(pipeline_name, destination="duckdb", pipelines_dir=pipelines_dir)
    expected_cursors = {default_schema_name: 1, first_schema_name: 2}
    for pipeline in (p, fresh_p):
        pipeline.sync_destination()
        assert pipeline.default_schema_name == default_schema_name
        assert _get_cursors(pipeline) == expected_cursors

    p = fresh_p
    p.run([_create_incremental_source(name, [1, 2, 3]) for name in ("schema_a", "schema_b")])
    assert _get_cursors(p) == {"schema_a": 3, "schema_b": 3}
    _assert_loaded_ids(p, load_order, [1, 2, 3])


def test_abort_new_schema_in_separate_dataset() -> None:
    """New schemas load to own datasets, the default schema is not in the run. The main dataset
    names the new schemas first, so a fresh machine finds those that loaded before the abort"""
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["USE_SINGLE_DATASET"] = "false"
    os.environ["RESTORE_FROM_DESTINATION"] = "true"
    pipeline_name = "pipe_" + uniq_id()

    p = dlt.pipeline(pipeline_name, destination="duckdb")
    p.run(_create_incremental_source("schema_b", [1]))
    p.extract([_create_incremental_source(name, [1, 2]) for name in ("schema_a", "schema_c")])
    p.normalize()
    load_ids = p.list_normalized_load_packages()
    schema_names = [p.get_load_package_info(load_id).schema_name for load_id in load_ids]
    assert schema_names == ["schema_b", "schema_a", "schema_c"]
    assert _get_package_tables(p, load_ids[0]) == {"_dlt_pipeline_state"}
    _load_and_abort_schema(p, "schema_c")

    pipelines_dir = os.path.join(get_test_storage_root(), "fresh_machine")
    p = dlt.pipeline(pipeline_name, destination="duckdb", pipelines_dir=pipelines_dir)
    p.sync_destination()
    assert p.default_schema_name == "schema_b"
    assert _get_cursors(p) == {"schema_a": 2, "schema_b": 1}

    # all schemas are known now, so the main dataset does not get an extra package
    p.extract([_create_incremental_source(name, [1, 2, 3]) for name in ("schema_a", "schema_c")])
    p.normalize()
    load_ids = p.list_normalized_load_packages()
    schema_names = [p.get_load_package_info(load_id).schema_name for load_id in load_ids]
    assert schema_names == ["schema_a", "schema_c"]
    p.load()
    _assert_loaded_ids(p, ["schema_a", "schema_c"], [1, 2, 3])


@pytest.mark.parametrize("use_incremental", [True, False], ids=["with_cursor", "without_cursor"])
def test_restore_new_schema_in_separate_dataset(use_incremental: bool) -> None:
    """A later run loads only a new schema to its own dataset. The main dataset names it, so a
    pipeline without local state finds it"""
    os.environ["USE_SINGLE_DATASET"] = "false"
    os.environ["RESTORE_FROM_DESTINATION"] = "true"
    pipeline_name = "pipe_" + uniq_id()

    p = dlt.pipeline(pipeline_name, destination="duckdb")
    p.run(_create_incremental_source("schema_b", [1]))
    info = p.run(
        _create_simple_source(
            Schema("schema_a"), "table_a", [{"id": 1}, {"id": 2}], use_incremental=use_incremental
        )
    )
    assert [package.schema_name for package in info.load_packages] == ["schema_b", "schema_a"]
    with p.destination_client("schema_b") as client:
        main_state = load_pipeline_state_from_destination(
            pipeline_name, client  # type: ignore[arg-type]
        )
    assert main_state["schema_names"] == ["schema_a", "schema_b"]

    p._wipe_working_folder()
    p = dlt.pipeline(pipeline_name, destination="duckdb")
    p.sync_destination()
    assert p.default_schema_name == "schema_b"
    assert set(p.schema_names) == {"schema_a", "schema_b"}
    assert _get_cursors(p) == (
        {"schema_a": 2, "schema_b": 1} if use_incremental else {"schema_b": 1}
    )
    _assert_loaded_ids(p, ["schema_a"], [1, 2])


@pytest.mark.parametrize("dataset_mode", ["single", "separate", "mapped"])
def test_default_schema_is_first_source(dataset_mode: str) -> None:
    """The first source of a new pipeline gives the default schema, also when other schema is
    mapped to the main dataset"""
    p = dlt.pipeline("pipe_" + uniq_id(), destination="duckdb", dataset_name="main")
    p.config.use_single_dataset = dataset_mode == "single"
    if dataset_mode == "mapped":
        p.schema_dataset_names = {"schema_a": "main"}
    p.extract([_create_incremental_source(name, [1]) for name in ("schema_b", "schema_a")])
    assert p.default_schema_name == "schema_b"
    states = _get_extracted_states(p)
    # each source adds a cursor
    assert list(states) == ["schema_b", "schema_a"]
    assert states["schema_b"]["schema_names"] == ["schema_a", "schema_b"]


@pytest.mark.parametrize("use_single_dataset", [True, False], ids=["single", "separate"])
def test_plain_resource_joins_schema_of_first_source(use_single_dataset: bool) -> None:
    """In a new pipeline the first source gives the default schema, plain resources in the same run
    join it, as they do in later runs"""
    p = dlt.pipeline("pipe_" + uniq_id(), destination="duckdb", dataset_name="main")
    p.config.use_single_dataset = use_single_dataset
    for value in (1, 2):
        resource = dlt.resource([{"id": value}], name="digits")
        info = p.run([resource, _create_incremental_source("schema_a", [value])])
        assert [package.schema_name for package in info.load_packages] == ["schema_a"]
        assert p.default_schema_name == "schema_a"
        assert p.schema_names == ["schema_a"]
    assert p.dataset()["digits"].select("id").order_by("id").fetchall() == [(1,), (2,)]


@pytest.mark.parametrize("use_single_dataset", [True, False], ids=["single", "separate"])
def test_new_schemas_in_running_extract(use_single_dataset: bool) -> None:
    """The managed state names new schemas before they extract. An error removes them, and resources
    still read the dataset of the pipeline"""
    p = dlt.pipeline("pipe_" + uniq_id(), destination="duckdb", dataset_name="main")
    p.config.use_single_dataset = use_single_dataset
    managed_states: List[TPipelineState] = []

    @dlt.resource
    def fail():
        managed_states.append(Container()[StateInjectableContext].state)
        raise RuntimeError("fail")
        yield

    with pytest.raises(PipelineStepFailed):
        p.extract(
            [DltSource(Schema(name), "module", [fail()]) for name in ("schema_b", "schema_a")]
        )
    assert managed_states[0]["default_schema_name"] == "schema_b"
    assert managed_states[0]["schema_names"] == ["schema_a", "schema_b"]
    for state in (p.state, dlt.attach(p.pipeline_name).state):
        assert state["default_schema_name"] is None
        assert state["schema_names"] == []
    assert p.default_schema_name is None

    p.run(_create_incremental_source("schema_b", [1]))

    @dlt.resource(name="table_a")
    def copy_ids():
        rows = p.dataset()["table_b"].select("id").fetchall()
        with p.sql_client() as client:
            assert client.execute_sql("SELECT id FROM table_b") == rows
        yield [{"id": row[0]} for row in rows]

    p.run(DltSource(Schema("schema_a"), "module", [copy_ids()]))
    _assert_loaded_ids(p, ["schema_a"], [1])


def test_mapped_schema_stores_state_in_main_dataset() -> None:
    """Any schema in the main dataset may carry the state that names a new schema"""
    p = dlt.pipeline("pipe_" + uniq_id(), destination="duckdb", dataset_name="main")
    p.config.use_single_dataset = False
    p.config.restore_from_destination = True
    p.run(_create_incremental_source("schema_a", [1]))
    p.schema_dataset_names = {"schema_c": "main"}

    p.extract([_create_incremental_source(name, [1]) for name in ("schema_b", "schema_c")])
    states = _get_extracted_states(p)
    # the default schema does not get an extra package
    assert list(states) == ["schema_c", "schema_b"]
    assert len(p.list_extracted_load_packages()) == 2
    assert states["schema_c"]["schema_names"] == ["schema_a", "schema_b", "schema_c"]
    assert states["schema_c"]["schema_dataset_names"] == {"schema_c": "main"}


@pytest.mark.parametrize(
    "raise_on_failed_jobs", [True, False], ids=["raise_exception", "no_exception"]
)
def test_auto_abort_cleans_pending_and_restores_state(raise_on_failed_jobs: bool) -> None:
    """Auto abort behaves like abort_packages: the failing package is aborted, newer pending
    packages are deleted and the state rewinds; with raise_on_failed_jobs the job failure is
    re-raised after the cleanup."""
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "true"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = str(raise_on_failed_jobs)
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    @dlt.resource
    def letters(data):
        yield data

    def cursor() -> int:
        incremental = p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]
        return incremental["id"]["last_value"]

    # baseline creates both tables so only the letters insert job fails later
    p.run([numbers([{"id": 1}]), letters([{"v": "a"}])])
    baseline_hash = p.state["_version_hash"]
    assert cursor() == 1

    # the oldest pending package will fail on letters, newer ones advance the cursor
    p.extract(letters([{"v": "b"}]))
    p.normalize()
    p.extract(numbers([{"id": 2}]))
    p.normalize()
    p.extract(numbers([{"id": 3}]))
    pending = p.list_normalized_load_packages()
    assert len(pending) == 2
    assert len(p.list_extracted_load_packages()) == 1
    head_id = pending[0]
    assert cursor() == 3

    original_execute_sql = DuckDbSqlClient.execute_sql

    def mock_execute_sql(self, sql, *args, **kwargs):
        if "letters" in sql.lower():
            raise DestinationTerminalException("boom")
        return original_execute_sql(self, sql, *args, **kwargs)

    with patch.object(DuckDbSqlClient, "execute_sql", mock_execute_sql):
        if raise_on_failed_jobs:
            with pytest.raises(PipelineStepFailed) as py_ex:
                p.load()
            assert isinstance(py_ex.value.__cause__, LoadClientJobFailed)
            assert py_ex.value.load_id == head_id
        else:
            load_info = p.load()
            assert load_info.load_packages[0].load_id == head_id
            assert load_info.load_packages[0].state == "aborted"

    # cleanup ran in both cases: pending packages gone, state rewound to the head package start
    assert p.list_normalized_load_packages() == []
    assert p.list_extracted_load_packages() == []
    assert p.get_load_package_info(head_id).state == "aborted"
    assert p.state["_version_hash"] == baseline_hash
    assert cursor() == 1
    with p.sql_client() as client:
        assert [r[0] for r in client.execute_sql("SELECT id FROM numbers")] == [1]


def test_auto_abort_matches_manual_abort() -> None:
    """Auto abort leaves the working dir in the same state as a manual abort_packages."""

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    @dlt.resource
    def letters(data):
        yield data

    def run_scenario(auto: bool) -> Dict[str, Any]:
        os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = str(auto)
        os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
        pipeline_name = "pipe_" + uniq_id()
        p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
        p.run([numbers([{"id": 1}]), letters([{"v": "a"}])])
        p.extract(letters([{"v": "b"}]))
        p.normalize()
        p.extract(numbers([{"id": 2}]))
        p.normalize()

        original_execute_sql = DuckDbSqlClient.execute_sql

        def mock_execute_sql(self, sql, *args, **kwargs):
            if "letters" in sql.lower():
                raise DestinationTerminalException("boom")
            return original_execute_sql(self, sql, *args, **kwargs)

        with patch.object(DuckDbSqlClient, "execute_sql", mock_execute_sql):
            with pytest.raises(PipelineStepFailed):
                p.load()
        if not auto:
            # the package stays pending with the job queued for retry, abort it manually
            p.abort_packages()
        aborted = [
            lid
            for lid in p.list_completed_load_packages()
            if p.get_load_package_info(lid).state == "aborted"
        ]
        assert len(aborted) == 1
        failed_jobs = p.list_failed_jobs_in_package(aborted[0])
        incremental = p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]
        return {
            "pending": p.list_normalized_load_packages(),
            "extracted": p.list_extracted_load_packages(),
            "failed_jobs": sorted(
                (j.job_file_info.table_name, j.job_file_info.retry_count) for j in failed_jobs
            ),
            "state_version": p.state["_state_version"],
            "cursor": incremental["id"]["last_value"],
            "first_run": p.first_run,
        }

    assert run_scenario(auto=True) == run_scenario(auto=False)


def _crash_abort_at(interrupt_at: str) -> ContextManager[Any]:
    """Patch that interrupts an abort at `interrupt_at`."""
    original_complete = LoadStorage.complete_load_package

    def complete_then_crash(self: LoadStorage, load_id: str, aborted: bool) -> None:
        original_complete(self, load_id, aborted)
        raise RuntimeError("crash after archive")

    crash = RuntimeError("crash")
    crashes: Dict[str, ContextManager[Any]] = {
        "cleanup": patch("dlt.load.load.execute_abort_plan", side_effect=crash),
        "restore": patch.object(Pipeline, "_restore_from_snapshot", side_effect=crash),
        # schema storage is cleared at this point and the state is not yet written
        "restore_schemas": patch.object(LiveSchemaStorage, "save_schema", side_effect=crash),
        "archive": patch.object(Load, "complete_package", side_effect=crash),
        "after_archive": patch.object(LoadStorage, "complete_load_package", complete_then_crash),
    }
    return crashes[interrupt_at]


@pytest.mark.parametrize("resume_with", ["load", "run"], ids=["extract_normalize_load", "run"])
@pytest.mark.parametrize(
    "interrupt_at,state_restored",
    [("cleanup", False), ("restore", False), ("archive", True), ("after_archive", True)],
    ids=["in_cleanup", "in_restore", "in_archive", "after_archive"],
)
def test_interrupted_abort_is_resumed(
    interrupt_at: str, state_restored: bool, resume_with: str
) -> None:
    """An abort interrupted at any step is finished by the next load and ends it, like any abort.
    Data extracted after the state was restored is loaded by the following load, data extracted
    before is deleted with other pending packages. `run` finishes the pending abort and exits
    without extracting."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    def cursor() -> int:
        incremental = p.state["sources"][pipeline_name]["resources"]["numbers"]["incremental"]
        return incremental["id"]["last_value"]

    def loaded(table_name: str, column: str) -> List[Any]:
        if table_name not in p.default_schema.tables:
            return []
        with p.sql_client() as client:
            sql = f"SELECT {column} FROM {table_name} ORDER BY {column}"
            return [r[0] for r in client.execute_sql(sql)]

    p.run(numbers([{"id": 1}]))
    for batch in ([{"id": 2}], [{"id": 3}]):
        p.extract(numbers(batch))
        p.normalize()
    head_id, tail_id = p.list_normalized_load_packages()
    assert cursor() == 3

    with _crash_abort_at(interrupt_at), pytest.raises(PipelineStepFailed):
        p.abort_packages()
    # the marker is written together with the restored state
    assert cursor() == (1 if state_restored else 3)
    assert p.state["_local"].get("_aborted_load_id") == (head_id if state_restored else None)

    # resume in a new pipeline instance, as after a crash
    p = dlt.attach(pipeline_name=pipeline_name)
    if resume_with == "run":
        # a pending abort is finished without raising, run exits without extracting
        load_info = p.run([{"v": "new"}], table_name="events")
        new_data_loaded = interrupt_at == "after_archive"
        if not new_data_loaded:
            packages = [(info.load_id, info.state) for info in load_info.load_packages]
            assert packages == [(head_id, "aborted")]
    else:
        p.extract([{"v": "new"}], table_name="events")
        p.normalize()
        p.load()
        p.load()
        new_data_loaded = state_restored

    # the abort is finished: head archived, tail never loaded, cursor rewound, marker removed
    assert p.get_load_package_info(head_id).state == "aborted"
    assert tail_id not in p.list_completed_load_packages()
    assert p.list_normalized_load_packages() == []
    assert p.list_extracted_load_packages() == []
    assert cursor() == 1
    assert "_aborted_load_id" not in p.state["_local"]
    assert loaded("numbers", "id") == [1]
    assert loaded("events", "v") == (["new"] if new_data_loaded else [])

    # re-extracting the aborted range loads it in full
    p.run(numbers([{"id": 2}, {"id": 3}]))
    assert loaded("numbers", "id") == [1, 2, 3]
    assert cursor() == 3


@pytest.mark.parametrize("resume_with", ["load", "run", "abort_packages"])
def test_interrupted_first_package_abort_is_resumed(resume_with: str) -> None:
    """A first package aborted after the state restore rewinds to a pipeline without schemas.
    The loader still archives the package, using the schema the package carries. The first run
    destination sync in `run` keeps the package."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    p.extract([{"id": 1}], table_name="numbers")
    p.normalize()
    (head_id,) = p.list_normalized_load_packages()

    with _crash_abort_at("archive"), pytest.raises(PipelineStepFailed):
        p.abort_packages()
    assert p.default_schema_name is None
    assert p.state["_local"]["_aborted_load_id"] == head_id

    if resume_with == "abort_packages":
        # aborting again drops the marker and runs the whole abort once more
        plan = p.abort_packages()
        assert plan is not None
        package_to_abort = plan["package_to_abort"]
        assert package_to_abort is not None and package_to_abort["load_id"] == head_id
    else:
        if resume_with == "run":
            load_info = p.run([{"v": "new"}], table_name="events")
        else:
            load_info = p.load()
        packages = [(info.load_id, info.state) for info in load_info.load_packages]
        assert packages == [(head_id, "aborted")]
    assert p.first_run is True
    assert p.default_schema_name is None
    assert p.get_load_package_info(head_id).state == "aborted"
    assert "_aborted_load_id" not in p.state["_local"]

    # the pipeline is not blocked: the next run extracts and loads
    p.run([{"v": "new"}], table_name="events")
    with p.sql_client() as client:
        assert [r[0] for r in client.execute_sql("SELECT v FROM events")] == ["new"]


@pytest.mark.parametrize("resume_with", ["load", "run", "abort_packages"])
@pytest.mark.parametrize("damage", ["schemas_cleared", "extracted_half_deleted"])
def test_abort_resumed_from_damaged_working_dir(damage: str, resume_with: str) -> None:
    """An abort killed while it rewrites schemas or deletes an extracted package leaves the
    working dir damaged. `load`, `run` and `abort_packages` still finish the abort."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    @dlt.resource(incremental=dlt.sources.incremental("id"))
    def numbers(data):
        yield data

    def loaded_ids() -> List[int]:
        with p.sql_client() as client:
            return [row[0] for row in client.execute_sql("SELECT id FROM numbers ORDER BY id")]

    p.run(numbers([{"id": 1}]))
    for batch in ([{"id": 2}], [{"id": 3}]):
        p.extract(numbers(batch))
        p.normalize()
    p.extract(numbers([{"id": 4}]))
    head_id, tail_id = p.list_normalized_load_packages()
    (extracted_id,) = p.list_extracted_load_packages()

    if damage == "schemas_cleared":
        with _crash_abort_at("restore_schemas"), pytest.raises(PipelineStepFailed):
            p.abort_packages()
        assert p.schemas.list_schemas() == []
    else:
        with _crash_abort_at("cleanup"), pytest.raises(PipelineStepFailed):
            p.abort_packages()
        extracted = p._get_normalize_storage().extracted_packages
        extracted.storage.delete(
            os.path.join(extracted.get_package_path(extracted_id), PackageStorage.SCHEMA_FILE_NAME)
        )
    # the abort is still pending and the state is not restored
    assert p.list_normalized_load_packages()[0] == head_id
    assert "_aborted_load_id" not in p.state["_local"]

    p = dlt.attach(pipeline_name=pipeline_name)
    if resume_with == "load":
        p.load()
    elif resume_with == "run":
        # finishes the abort and exits without extracting
        p.run(numbers([{"id": 9}]))
    else:
        p.abort_packages()

    assert p.get_load_package_info(head_id).state == "aborted"
    assert tail_id not in p.list_completed_load_packages()
    assert p.list_normalized_load_packages() == []
    assert p.list_extracted_load_packages() == []
    assert "_aborted_load_id" not in p.state["_local"]
    assert "numbers" in p.default_schema.tables
    assert loaded_ids() == [1]

    # the cursor is rewound: re-extracting the aborted range loads it in full
    p.run(numbers([{"id": 2}, {"id": 3}, {"id": 4}]))
    assert loaded_ids() == [1, 2, 3, 4]


@pytest.mark.parametrize("abort_at", ["head", "newer"])
def test_abort_packages_with_pending_marker(abort_at: str) -> None:
    """Aborting again after an interrupted abort: aborting the head deletes the packages
    extracted after the restore, aborting a newer package keeps the pending marker."""
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    p.run([{"id": 1}], table_name="numbers")
    p.extract([{"id": 2}], table_name="numbers")
    p.normalize()
    (head_id,) = p.list_normalized_load_packages()
    with _crash_abort_at("archive"), pytest.raises(PipelineStepFailed):
        p.abort_packages()
    assert p.state["_local"]["_aborted_load_id"] == head_id
    # the pending abort counts as pending data
    assert p.has_pending_data is True

    for v in ("a", "b"):
        p.extract([{"v": v}], table_name="events")
        p.normalize()
    _, first_id, second_id = p.list_normalized_load_packages()

    if abort_at == "head":
        plan = p.abort_packages()
        assert plan["packages_to_delete"] == [first_id, second_id]
        assert p.list_normalized_load_packages() == []
        assert "events" not in p.default_schema.tables
    else:
        p.abort_packages(load_id=second_id)
        assert p.state["_local"]["_aborted_load_id"] == head_id
        # the first load finishes the pending abort, the second loads the remaining package
        p.load()
        assert p.list_normalized_load_packages() == [first_id]
        p.load()
        assert p.get_load_package_info(first_id).state == "loaded"
        with p.sql_client() as client:
            assert [r[0] for r in client.execute_sql("SELECT v FROM events")] == ["a"]
    assert p.get_load_package_info(head_id).state == "aborted"
    assert second_id not in p.list_completed_load_packages()
    assert "_aborted_load_id" not in p.state["_local"]


def test_load_removes_stale_aborted_load_id() -> None:
    """A marker left by a crash after the archive is removed by the next load."""
    p = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination="duckdb")
    p.run([{"id": 1}], table_name="numbers")
    p._set_aborted_load_id("1234567890.123")
    p.load()
    assert "_aborted_load_id" not in p.state["_local"]


def test_pipeline_job_management() -> None:
    """Test list_pending_retry_jobs_in_package, fail_pending_job, and retry_failed_job on Pipeline."""
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "false"
    os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["DESTINATION__DUMMY__FAIL_TABLE_NAMES"] = '["numbers"]'
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    s = DltSource(
        Schema("source"),
        "module",
        [
            dlt.resource([1, 2, 3], table_name="numbers", name="numbers"),
            dlt.resource(["a", "b", "c"], table_name="letters", name="letters"),
        ],
    )

    # run fails with terminal error, package stays pending
    with pytest.raises(PipelineStepFailed):
        p.run(s)

    load_id = p.list_normalized_load_packages()[0]

    # list all retried jobs — at least the numbers job should be pending
    all_pending = p.list_pending_retry_jobs_in_package(load_id)
    assert len(all_pending) > 0
    # package was drained, all pending jobs are in new_jobs
    assert all(folder == "new_jobs" for _, folder in all_pending)

    # the numbers job failed terminally and is pending a retry
    numbers_job = next(j for j, _ in all_pending if "numbers" in j)

    # fail the pending job
    failed_path = p.fail_pending_job(load_id, os.path.basename(numbers_job))
    assert "failed_jobs" in failed_path

    # job should no longer be in pending retry list
    remaining = p.list_pending_retry_jobs_in_package(load_id)
    assert os.path.basename(numbers_job) not in [os.path.basename(j) for j, _ in remaining]

    # job should appear in failed jobs
    failed_jobs = p.list_failed_jobs_in_package(load_id)
    failed_names = [j.job_file_info.file_name() for j in failed_jobs]
    assert os.path.basename(numbers_job) in failed_names

    # retry the failed job
    retried_path = p.retry_failed_job(load_id, os.path.basename(numbers_job))
    assert "new_jobs" in retried_path

    # job should be back in pending retry list with incremented retry count
    pending_after_retry = p.list_pending_retry_jobs_in_package(load_id)
    retried_names = [os.path.basename(j) for j, _ in pending_after_retry]
    from dlt.common.storages.load_package import ParsedLoadJobFileName

    retried_job = ParsedLoadJobFileName.parse(os.path.basename(retried_path))
    assert retried_job.file_name() in retried_names
    assert retried_job.retry_count >= 2  # was already 1, now at least 2


def test_load_info_raise_on_failed_jobs() -> None:
    # By default, raises a terminal error on a failed job. This pipeline does not fail
    os.environ["COMPLETED_PROB"] = "1.0"
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    load_info = p.run([1, 2, 3], table_name="numbers")
    assert load_info.has_failed_jobs is False

    # Test explicit raising on a failed job after the load is completed. Let pipeline fail
    os.environ["COMPLETED_PROB"] = "0.0"
    os.environ["FAIL_PROB"] = "1.0"
    os.environ["RAISE_ON_FAILED_JOBS"] = "false"
    load_info = p.run([1, 2, 3], table_name="numbers")
    assert load_info.has_failed_jobs is True
    with pytest.raises(DestinationHasFailedJobs) as py_ex:
        load_info.raise_on_failed_jobs()
    assert py_ex.value.destination_name == "dummy"
    assert py_ex.value.load_id == load_info.loads_ids[0]

    # Test automatic raising on a failed job which aborts the load. Let pipeline fail
    os.environ["RAISE_ON_FAILED_JOBS"] = "true"
    os.environ["AUTO_ABORT_ON_TERMINAL_ERROR"] = "true"
    with pytest.raises(PipelineStepFailed) as py_ex_2:
        p.run([1, 2, 3], table_name="numbers")
    load_info = py_ex_2.value.step_info  # type: ignore[assignment]
    assert load_info.has_failed_jobs is True
    with pytest.raises(DestinationHasFailedJobs) as py_ex:
        load_info.raise_on_failed_jobs()
    assert py_ex.value.destination_name == "dummy"
    assert py_ex.value.load_id == load_info.loads_ids[0]


def test_load_info_has_data() -> None:
    p = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination="duckdb")
    # only the pipeline state was loaded
    load_info = p.run([], table_name="numbers")
    assert load_info.has_data is False
    # no data table to count yet
    assert p.dataset().row_counts().fetchall() == []

    load_info = p.run([{"n": 1}, {"n": 2}], table_name="numbers")
    assert load_info.has_data is True

    @dlt.resource(table_name="model_numbers")
    def model_numbers():
        yield p.dataset().table("numbers").select("n")

    load_info = p.run(model_numbers())
    completed_jobs = load_info.load_packages[0].jobs["completed_jobs"]
    assert [job.job_file_info.file_format for job in completed_jobs] == ["model"]
    assert load_info.has_data is True
    assert dict(p.dataset().row_counts().fetchall()) == {"numbers": 2, "model_numbers": 2}


def test_run_load_pending() -> None:
    # prepare some data and complete load with run
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)

    def some_data():
        yield from [1, 2, 3]

    @dlt.source
    def source():
        return dlt.resource(some_data(), name="numbers")

    s = source()
    p.extract(s)
    assert s.exhausted
    # will normalize and load, the data, the source will not be evaluated so there's no exception
    load_info = p.run(s)
    assert len(load_info.loads_ids) == 1
    # now it is
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(s)
    assert isinstance(py_ex.value.__context__, SourceExhausted)

    # now only load
    s = source()
    p.extract(s)
    p.normalize()
    load_info = p.run(s)
    assert len(load_info.loads_ids) == 1


def test_retry_load() -> None:
    os.environ["COMPLETED_PROB"] = "1.0"
    retry_count = 2

    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")

    @dlt.resource
    def fail_extract():
        nonlocal retry_count
        retry_count -= 1
        if retry_count == 0:
            yield [1, 2, 3]
        else:
            raise Exception("Transient")

    attempt = None

    for attempt in Retrying(
        stop=stop_after_attempt(3),
        retry=retry_if_exception(retry_load(("load", "extract"))),
        reraise=True,
    ):
        with attempt:
            p.run(fail_extract())
    # it retried
    assert retry_count == 0

    # now it fails (extract is terminal exception)
    retry_count = 2
    with pytest.raises(PipelineStepFailed) as py_ex:
        for attempt in Retrying(
            stop=stop_after_attempt(3), retry=retry_if_exception(retry_load(())), reraise=True
        ):
            with attempt:
                p.run(fail_extract())
    assert isinstance(py_ex.value, PipelineStepFailed)
    assert py_ex.value.step == "extract"

    os.environ["COMPLETED_PROB"] = "0.0"
    os.environ["FAIL_PROB"] = "1.0"
    with pytest.raises(PipelineStepFailed) as py_ex:
        for attempt in Retrying(
            stop=stop_after_attempt(3),
            retry=retry_if_exception(retry_load(("load", "extract"))),
            reraise=True,
        ):
            with attempt:
                p.run(fail_extract())
    assert isinstance(py_ex.value, PipelineStepFailed)
    assert py_ex.value.step == "load"


@pytest.mark.parametrize(
    "fail_terminally,expected_error,retried_by_retry_load",
    [
        (True, SchemaUpdateTerminalError, False),
        (False, SchemaUpdateTransientError, True),
    ],
    ids=["terminal", "transient"],
)
def test_schema_update_error(
    fail_terminally: bool, expected_error: Type[SchemaUpdateError], retried_by_retry_load: bool
) -> None:
    """a failed schema update is wrapped following the terminality of its cause"""
    p = dlt.pipeline(
        pipeline_name="pipe_" + uniq_id(),
        destination=dummy(
            completed_prob=1.0,
            fail_schema_update=fail_terminally,
            fail_schema_update_transiently=not fail_terminally,
        ),
    )

    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run([1, 2, 3], table_name="digits")

    step_failed = py_ex.value
    assert step_failed.step == "load"
    schema_ex = step_failed.__cause__
    assert isinstance(schema_ex, expected_error)
    assert schema_ex.staging_dataset is False
    assert "digits" in schema_ex.table_names

    # retry_load defers to the cause terminality, retry_schema_update retries either kind
    assert retry_load()(step_failed) is retried_by_retry_load
    assert retry_schema_update()(step_failed) is True


@pytest.mark.parametrize(
    "cause,expected_error,retried_by_retry_load",
    [
        (DestinationTerminalException, SchemaUpdateTerminalError, False),
        (DestinationTransientException, SchemaUpdateTransientError, True),
    ],
    ids=["terminal", "transient"],
)
def test_dataset_creation_error(
    cause: Type[Exception], expected_error: Type[SchemaUpdateError], retried_by_retry_load: bool
) -> None:
    """dlt wraps a failed dataset creation like a schema update and keeps the terminality of the cause"""
    p = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination=dummy(completed_prob=1.0))

    def failing_init(self: Any, truncate_tables: Any = None) -> None:
        raise cause("dataset already exists")

    with patch.object(DummyClient, "initialize_storage", failing_init):
        with pytest.raises(PipelineStepFailed) as py_ex:
            p.run([1, 2, 3], table_name="digits")

    step_failed = py_ex.value
    assert step_failed.step == "load"
    schema_ex = step_failed.__cause__
    assert isinstance(schema_ex, expected_error)
    assert schema_ex.staging_dataset is False
    # no table is at fault when dlt cannot create the dataset
    assert schema_ex.table_names == []
    assert "cannot create the dataset" in str(schema_ex)

    assert retry_load()(step_failed) is retried_by_retry_load
    assert retry_schema_update()(step_failed) is True


@pytest.mark.parametrize("failing_method", ["initialize_storage", "update_stored_schema"])
def test_retry_schema_update(failing_method: str) -> None:
    # retry_schema_update drives recovery: the first DDL call fails, the second succeeds
    p = dlt.pipeline(pipeline_name="pipe_" + uniq_id(), destination=dummy(completed_prob=1.0))
    orig = getattr(DummyClient, failing_method)
    failures = 0

    def flaky_ddl(self: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal failures
        if not failures:
            failures += 1
            raise DestinationTerminalException(f"{failing_method} failed once")
        return orig(self, *args, **kwargs)

    info = None
    with patch.object(DummyClient, failing_method, flaky_ddl):
        for attempt in Retrying(
            stop=stop_after_attempt(3),
            retry=retry_if_exception(retry_schema_update()),
            reraise=True,
        ):
            with attempt:
                info = p.run([1, 2, 3], table_name="digits")

    assert failures == 1
    assert_load_info(info)


@pytest.mark.skip("Not implemented")
def test_extract_exception() -> None:
    # make sure that PipelineStepFailed contains right step information
    # TODO: same tests for normalize and load
    pass


@pytest.mark.skip("Not implemented")
def test_extract_all_data_types() -> None:
    # list, iterators, generators, resource, source, list of resources, list of sources
    pass


def test_set_get_local_value() -> None:
    p = dlt.pipeline(destination="dummy", dev_mode=True)
    value = uniq_id()
    # value is set
    p.set_local_state_val(value, value)
    assert p.get_local_state_val(value) == value
    # check if this is actual local state
    assert p.state["_local"][value] == value  # type: ignore[literal-required]

    new_val = uniq_id()

    # check in context manager
    @dlt.resource
    def _w_local_state():
        # join existing managed state
        p.set_local_state_val(new_val, new_val)
        yield 1

    p.extract(_w_local_state)
    assert p.state["_local"][new_val] == new_val  # type: ignore[literal-required]


def test_update_last_run_context() -> None:
    p = dlt.pipeline(destination="dummy", dev_mode=True)
    p._update_last_run_context()
    assert p.last_run_context["local_dir"].endswith(get_test_storage_root())
    assert p.last_run_context["settings_dir"] == os.path.join(os.getcwd(), ".dlt")


def test_changed_write_disposition() -> None:
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)

    @dlt.resource
    def resource_1():
        yield [1, 2, 3]

    p.run(resource_1, write_disposition="append")
    assert p.default_schema.get_table("resource_1")["write_disposition"] == "append"

    p.run(resource_1, write_disposition="append")
    assert p.default_schema.get_table("resource_1")["write_disposition"] == "append"

    p.run(resource_1, write_disposition="replace")
    print(list(p._schema_storage.live_schemas.values())[0].to_pretty_yaml())
    assert (
        p.schemas[p.default_schema_name].get_table("resource_1")["write_disposition"] == "replace"
    )
    assert p.default_schema.get_table("resource_1")["write_disposition"] == "replace"


@dlt.transformer(
    name="github_repo_events",
    primary_key="id",
    write_disposition="merge",
    table_name=lambda i: i["type"],
)
def github_repo_events(page):
    yield page


@dlt.transformer(name="github_repo_events", primary_key="id", write_disposition="merge")
def github_repo_events_table_meta(page):
    yield from [dlt.mark.with_table_name(p, p["type"]) for p in page]


@dlt.resource
def _get_shuffled_events(repeat: int = 1):
    for _ in range(repeat):
        with open(
            "tests/normalize/cases/github.events.load_page_1_duck.json", "r", encoding="utf-8"
        ) as f:
            issues = json.load(f)
            yield issues


@pytest.mark.parametrize("github_resource", (github_repo_events_table_meta, github_repo_events))
def test_dispatch_rows_to_tables(github_resource: DltResource):
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination=DUMMY_COMPLETE)

    info = p.run(_get_shuffled_events | github_resource)
    assert_load_info(info)

    # get all expected tables
    events = list(_get_shuffled_events)
    expected_tables = set(
        map(lambda e: p.default_schema.naming.normalize_identifier(e["type"]), events)
    )

    # all the tables present
    assert (
        expected_tables.intersection([t["name"] for t in p.default_schema.data_tables()])
        == expected_tables
    )

    # all the columns have primary keys and merge disposition derived from resource
    for table in p.default_schema.data_tables():
        if table.get("parent") is None:
            assert table["write_disposition"] == "merge"
            assert table["columns"]["id"]["primary_key"] is True

    # dispatched tables are not knowable before items flow, they still land in one output location
    outputs = [location for metrics in info.metrics.values() for location in metrics[0]["outputs"]]
    dispatched = [o for o in outputs if o["resource_name"] == "github_repo_events"]
    assert len(dispatched) == 1
    assert set(dispatched[0]["tables"]) == {t["name"] for t in p.default_schema.data_tables()}


def test_resource_name_in_schema() -> None:
    @dlt.resource(table_name="some_table")
    def static_data():
        yield {"a": 1, "b": 2}

    @dlt.resource(table_name=lambda x: "dynamic_func_table")
    def dynamic_func_data():
        yield {"a": 1, "b": 2}

    @dlt.resource
    def dynamic_mark_data():
        yield dlt.mark.with_table_name({"a": 1, "b": 2}, "dynamic_mark_table")

    @dlt.resource(table_name="parent_table")
    def nested_data():
        yield {"a": 1, "items": [{"c": 2}, {"c": 3}, {"c": 4}]}

    @dlt.source
    def some_source():
        return [static_data(), dynamic_func_data(), dynamic_mark_data(), nested_data()]

    source = some_source()
    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination=DUMMY_COMPLETE)
    p.run(source)

    schema = p.default_schema

    assert schema.tables["some_table"]["resource"] == "static_data"
    assert schema.tables["dynamic_func_table"]["resource"] == "dynamic_func_data"
    assert schema.tables["dynamic_mark_table"]["resource"] == "dynamic_mark_data"
    assert schema.tables["parent_table"]["resource"] == "nested_data"
    assert "resource" not in schema.tables["parent_table__items"]


def test_preserve_fields_order() -> None:
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")

    item = {"col_1": 1, "col_2": 2, "col_3": "list"}
    p.extract([item], table_name="order_1")
    p.normalize()

    @dlt.resource(name="order_2")
    def ordered_dict():
        yield {"col_1": 1, "col_2": 2, "col_3": "list"}

    def reverse_order(item):
        rev_dict = {}
        for k in reversed(item.keys()):
            rev_dict[k] = item[k]
        return rev_dict

    p.extract(ordered_dict().add_map(reverse_order))
    p.normalize()

    assert list(p.default_schema.tables["order_1"]["columns"].keys()) == [
        "col_1",
        "col_2",
        "col_3",
        "_dlt_load_id",
        "_dlt_id",
    ]
    assert list(p.default_schema.tables["order_2"]["columns"].keys()) == [
        "col_3",
        "col_2",
        "col_1",
        "_dlt_load_id",
        "_dlt_id",
    ]


def test_preserve_new_fields_order_on_append() -> None:
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")

    item = {"c1": 1, "c2": 2, "c3": "list"}
    p.extract([item], table_name="order_1")
    p.normalize()
    assert list(p.default_schema.get_table_columns("order_1").keys()) == [
        "c1",
        "c2",
        "c3",
        "_dlt_load_id",
        "_dlt_id",
    ]

    # add columns
    item = {"c1": 1, "c4": 2.0, "c3": "list", "c5": {"x": 1}}
    p.extract([item], table_name="order_1")
    p.normalize()
    assert list(p.default_schema.get_table_columns("order_1").keys()) == [
        "c1",
        "c2",
        "c3",
        "_dlt_load_id",
        "_dlt_id",
        "c4",
        "c5__x",
    ]


def test_preserve_fields_order_incomplete_columns() -> None:
    p = dlt.pipeline(pipeline_name="column_order", destination="dummy")
    # incomplete columns (without data type) will be added in order of fields in data

    @dlt.resource(columns={"c3": {"precision": 32}}, primary_key="c2")
    def items():
        yield {"c1": 1, "c2": 1, "c3": 1}

    p.extract(items)
    p.normalize()
    assert list(p.default_schema.get_table_columns("items").keys()) == [
        "c1",
        "c2",
        "c3",
        "_dlt_load_id",
        "_dlt_id",
    ]

    # complete columns preserve order in "columns"
    p = p.drop()

    @dlt.resource(columns={"c3": {"precision": 32, "data_type": "decimal"}}, primary_key="c1")
    def items2():
        yield {"c1": 1, "c2": 1, "c3": 1}

    p.extract(items2)
    p.normalize()
    # c3 was first so goes first
    assert list(p.default_schema.get_table_columns("items2").keys()) == [
        "c3",
        "c1",
        "c2",
        "_dlt_load_id",
        "_dlt_id",
    ]


def test_pipeline_log_progress() -> None:
    os.environ["TIMEOUT"] = "3.0"

    # "dlt_logger" attaches dlt logger lazily on first dump
    p = dlt.pipeline(
        destination="dummy",
        progress=dlt.progress.log(0.5, logger="dlt_logger", log_level=logging.WARNING),
    )
    assert cast(LogCollector, p.collector).logger == "dlt_logger"
    p.extract(many_delayed(2, 10))
    # dlt logger attached after first extract
    assert isinstance(
        cast(LogCollector, p.collector).logger, (logging.Logger, logging.LoggerAdapter)
    )

    # deprecated logger=None still works and maps to "dlt_logger"
    with pytest.warns(DltDeprecationWarning, match="logger=None"):
        collector = dlt.progress.log(0.5, logger=None, log_level=logging.WARNING)
    assert collector.logger == "dlt_logger"
    p = dlt.pipeline(destination="dummy", progress=collector)
    p.extract(many_delayed(2, 10))
    assert cast(LogCollector, p.collector).logger is not None

    # pass explicit root logger
    p = dlt.attach(progress=dlt.progress.log(0.5, logger=logging.getLogger()))
    assert cast(LogCollector, p.collector).logger is not None
    p.extract(many_delayed(2, 10))


def test_log_collector_respects_stdout_redirect() -> None:
    collector = LogCollector(dump_system_stats=False)
    assert collector.logger == "stdout"

    # default logger resolves to current sys.stdout at call time
    with io.StringIO() as buf, contextlib.redirect_stdout(buf):
        collector._log(logging.WARNING, "redirected message")
        assert "redirected message" in buf.getvalue()

    # explicit TextIO stream is used directly
    with io.StringIO() as buf:
        collector2 = LogCollector(logger=buf, dump_system_stats=False)
        collector2._log(logging.WARNING, "stream message")
        assert "stream message" in buf.getvalue()

    # logger=None is deprecated and maps to "dlt_logger"
    with pytest.warns(DltDeprecationWarning, match="logger=None"):
        collector3 = LogCollector(logger=None, dump_system_stats=False)
    assert collector3.logger == "dlt_logger"


def test_progress_collector_callbacks() -> None:
    collector = dlt.progress.log()

    with (
        patch.object(collector, "on_start_trace") as mock_on_start_trace,
        patch.object(collector, "on_start_trace_step") as mock_on_start_trace_step,
        patch.object(collector, "on_end_trace_step") as mock_on_end_trace_step,
        patch.object(collector, "on_end_trace") as mock_on_end_trace,
    ):
        pipeline = dlt.pipeline(
            pipeline_name="test_pipeline", destination="dummy", progress=collector
        )
        pipeline.extract(many_delayed(2, 5))

        mock_on_start_trace.assert_called()
        mock_on_start_trace_step.assert_called()
        mock_on_end_trace_step.assert_called()
        mock_on_end_trace.assert_called()

        # Verify on_start_trace args
        call_args = mock_on_start_trace.call_args[0]
        assert isinstance(call_args[0], PipelineTrace)
        assert isinstance(call_args[1], str)
        assert call_args[2].pipeline_name == "test_pipeline"

        # Verify on_start_trace_step args
        call_args = mock_on_start_trace_step.call_args[0]
        assert isinstance(call_args[0], PipelineTrace)
        assert isinstance(call_args[1], str)
        assert call_args[2].pipeline_name == "test_pipeline"

        # Verify on_end_trace_step args
        call_args = mock_on_end_trace_step.call_args[0]
        assert isinstance(call_args[0], PipelineTrace)
        assert isinstance(call_args[1], PipelineStepTrace)
        assert call_args[2].pipeline_name == "test_pipeline"
        assert isinstance(call_args[4], bool)  # send_state

        # Verify on_end_trace args
        call_args = mock_on_end_trace.call_args[0]
        assert isinstance(call_args[0], PipelineTrace)
        assert call_args[1].pipeline_name == "test_pipeline"
        assert isinstance(call_args[2], bool)  # send_state


def test_progress_subclass_receives_callbacks() -> None:
    counters_accesible = False
    callbacks_received = {
        "on_start_trace": False,
        "on_start_trace_step": False,
        "on_end_trace_step": False,
        "on_end_trace": False,
    }

    class MyCollector(LogCollector):
        def on_start_trace(
            self, trace: PipelineTrace, step: TPipelineStep, pipeline: SupportsPipelineTrace
        ) -> None:
            callbacks_received["on_start_trace"] = True

        def on_start_trace_step(
            self, trace: PipelineTrace, step: TPipelineStep, pipeline: SupportsPipelineTrace
        ) -> None:
            callbacks_received["on_start_trace_step"] = True

        def on_end_trace_step(
            self,
            trace: PipelineTrace,
            step: PipelineStepTrace,
            pipeline: SupportsPipelineTrace,
            step_info: Any,
            send_state: bool,
        ) -> None:
            callbacks_received["on_end_trace_step"] = True

        def on_end_trace(
            self, trace: PipelineTrace, pipeline: SupportsPipelineTrace, send_state: bool
        ) -> None:
            callbacks_received["on_end_trace"] = True

        def on_log(self) -> None:
            nonlocal counters_accesible
            if self.counters.keys():
                counters_accesible = True

    collector = MyCollector()
    pipeline = dlt.pipeline(pipeline_name="test_pipeline", destination="dummy", progress=collector)
    pipeline.extract([1, 2, 3], table_name="test_table")

    assert counters_accesible
    assert callbacks_received["on_start_trace"]
    assert callbacks_received["on_start_trace_step"]
    assert callbacks_received["on_end_trace_step"]
    assert callbacks_received["on_end_trace"]


def test_pipeline_source_state_activation() -> None:
    appendix_yielded = None

    @dlt.source
    def reads_state(source_st, resource_st):
        if dlt.current.source_state().get("appendix"):

            @dlt.resource
            def appendix():
                nonlocal appendix_yielded
                appendix_yielded = dlt.current.source_state().get("appendix") or ["NO"]
                yield appendix_yielded

            yield appendix

        @dlt.resource
        def writes_state():
            dlt.current.source_state()["appendix"] = source_st
            dlt.current.resource_state()["RX"] = resource_st
            yield from [1, 2, 3]

        yield writes_state

    # activate first pipeline
    p_appendix = dlt.pipeline(pipeline_name="appendix_p")
    assert p_appendix.is_active
    s_appendix = reads_state("appendix", "r_appendix")
    assert s_appendix.state == {}
    # create state by running extract
    p_appendix.extract(s_appendix)
    assert s_appendix.state == {
        "appendix": "appendix",
        "resources": {"writes_state": {"RX": "r_appendix"}},
    }
    assert s_appendix.writes_state.state == {"RX": "r_appendix"}

    # change the active pipeline
    p_postfix = dlt.pipeline(pipeline_name="postfix_p")
    # now state comes from active pipeline which has an empty state
    assert s_appendix.state == {}
    # and back
    p_appendix.activate()
    assert s_appendix.writes_state.state == {"RX": "r_appendix"}

    # create another source
    s_w_appendix = reads_state("appendix", "r_appendix")
    # has appendix because state is present
    assert hasattr(s_w_appendix, "appendix")

    # now extract the source in p_postfix that does not have a state
    p_postfix.activate()
    p_postfix.extract(s_w_appendix)
    # so appendix yielded NO
    # NOTE: this behavior is not intuitive, s_w_appendix was created with p_appendix active so appendix resource was created because state was set
    # but we evaluated it in p_postfix pipeline without the state
    assert appendix_yielded == ["NO"]

    with pytest.raises(PipelineNotActive):
        p_appendix.deactivate()

    p_postfix.deactivate()
    with pytest.raises(PipelineStateNotAvailable):
        assert s_appendix.state == {}


def test_extract_add_tables() -> None:
    # we extract and make sure that tables are added to schema
    s = airtable_emojis()
    assert list(s.resources.keys()) == ["💰Budget", "📆 Schedule", "🦚Peacock", "🦚WidePeacock"]
    assert s.resources["🦚Peacock"].compute_table_schema()["resource"] == "🦚Peacock"
    # only name will be normalized
    assert s.resources["🦚Peacock"].compute_table_schema()["name"] == "🦚Peacock"
    assert (
        s.resources["💰Budget"].compute_table_schema()["columns"]["🔑book_id"]["name"]
        == "🔑book_id"
    )
    pipeline = dlt.pipeline(pipeline_name="emojis", destination="dummy")
    info = pipeline.extract(s)
    assert info.extract_data_info[0]["name"] == "airtable_emojis"
    schema = pipeline.default_schema
    assert schema.tables["_schedule"]["resource"] == "📆 Schedule"
    assert len(schema.tables["_schedule"]["columns"]) == 0
    assert "_budget" not in schema.tables

    # extract peacock
    s = airtable_emojis()
    s.resources["🦚Peacock"].selected = True
    pipeline.extract(s)
    # live schema
    assert schema.tables["_peacock"]["resource"] == "🦚Peacock"
    assert len(schema.tables["_peacock"]["columns"]) == 1
    assert "_wide_peacock" not in schema.tables

    # extract wide peacock
    s = airtable_emojis()
    s.resources["🦚WidePeacock"].selected = True
    pipeline.extract(s)
    assert len(schema.tables["_wide_peacock"]["columns"]) == 0
    assert schema.tables["_wide_peacock"]["resource"] == "🦚WidePeacock"

    # now normalize, we should have columns
    pipeline.normalize()
    # dlt tables added
    assert len(schema.tables["_wide_peacock"]["columns"]) == 2
    # resource still not normalized
    assert schema.tables["_wide_peacock"]["resource"] == "🦚WidePeacock"

    # reload schema
    schema = pipeline._schema_storage.load_schema("airtable_emojis")
    assert len(schema.tables["_wide_peacock"]["columns"]) == 2
    # resource still not normalized
    assert schema.tables["_wide_peacock"]["resource"] == "🦚WidePeacock"


def test_emojis_resource_names() -> None:
    pipeline = dlt.pipeline(pipeline_name="emojis", destination="duckdb")
    info = pipeline.run(airtable_emojis())
    assert_load_info(info)
    # make sure that resource in schema update has a right name
    table = info.load_packages[0].schema_update["_schedule"]
    assert table["resource"] == "📆 Schedule"
    # only schedule is added
    assert set(info.load_packages[0].schema_update.keys()) == {
        "_dlt_version",
        "_dlt_loads",
        "_schedule",
        "_dlt_pipeline_state",
    }
    info = pipeline.run(airtable_emojis())
    assert_load_info(info)
    # here we add _peacock with has primary_key (so at least single column)
    s = airtable_emojis()
    s.resources["🦚Peacock"].selected = True
    info = pipeline.run(s)
    assert_load_info(info)
    table = info.load_packages[0].schema_update["_peacock"]
    assert table["resource"] == "🦚Peacock"
    # here we add _wide_peacock which has no columns
    s = airtable_emojis()
    s.resources["🦚WidePeacock"].selected = True
    info = pipeline.run(s)
    assert_load_info(info)
    table = info.load_packages[0].schema_update["_wide_peacock"]
    assert table["resource"] == "🦚WidePeacock"


def test_apply_hints_infer_hints() -> None:
    @dlt.source
    def infer():
        yield dlt.resource(
            [{"id": 1, "timestamp": "NOW"}],
            name="table1",
            columns=[new_column("timestamp", nullable=True)],
        )

    new_new_hints = {"not_null": ["timestamp"], "primary_key": ["id"]}
    s = infer()
    s.schema.merge_hints(new_new_hints)  # type: ignore[arg-type]
    pipeline = dlt.pipeline(pipeline_name="inf", destination=DUMMY_COMPLETE)
    pipeline.run(s)
    # check schema
    table = pipeline.default_schema.get_table("table1")
    # nullable True coming from hint overrides inferred hint
    assert table["columns"]["timestamp"] == {
        "name": "timestamp",
        "data_type": "text",
        "nullable": True,
    }
    # fully from data
    assert table["columns"]["id"] == {
        "name": "id",
        "data_type": "bigint",
        "nullable": True,
        "primary_key": True,
    }

    # remove primary key and change nullable
    s = infer()
    s.table1.apply_hints(
        columns=[
            {"name": "timestamp", "nullable": False},
            {"name": "id", "nullable": False, "primary_key": False},
        ]
    )
    pipeline.run(s)
    table = pipeline.default_schema.get_table("table1")
    # hints overwrite pipeline schema
    assert table["columns"]["timestamp"] == {
        "name": "timestamp",
        "data_type": "text",
        "nullable": False,
    }
    assert table["columns"]["id"] == {
        "name": "id",
        "data_type": "bigint",
        "nullable": False,
        "primary_key": False,
    }
    # print(pipeline.default_schema.to_pretty_yaml())


def test_invalid_data_edge_cases() -> None:
    # pass lambda directly to run, allowed now because functions can be extracted too
    pipeline = dlt.pipeline(pipeline_name="invalid", destination=DUMMY_COMPLETE)
    pipeline.run(lambda: [1, 2, 3], table_name="late_digits")
    assert pipeline.last_trace.last_normalize_info.row_counts["late_digits"] == 3

    # pass not called source function
    @dlt.source
    def my_source():
        return dlt.resource(itertools.count(start=1), name="infinity").add_limit(5)

    pipeline.run(my_source)

    assert pipeline.last_trace.last_normalize_info.row_counts["infinity"] == 5

    def res_return():
        return dlt.resource(itertools.count(start=1), name="infinity").add_limit(5)

    pipeline.run(res_return)
    assert pipeline.last_trace.last_normalize_info.row_counts["res_return"] == 5

    # with pytest.raises(PipelineStepFailed) as pip_ex:
    #     pipeline.run(res_return)
    # assert isinstance(pip_ex.value.__context__, PipeGenInvalid)
    # assert "dlt.resource" in str(pip_ex.value)

    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run({"a": "b"}, table_name="data")
    assert isinstance(pip_ex.value.__context__, InvalidResourceDataTypeBasic)

    # check same cases but that yield
    @dlt.source
    def my_source_yield():
        yield dlt.resource(itertools.count(start=1), name="infinity").add_limit(5)

    pipeline.run(my_source_yield)
    assert pipeline.last_trace.last_normalize_info.row_counts["infinity"] == 5

    # pipeline = dlt.pipeline(pipeline_name="invalid", destination=DUMMY_COMPLETE)
    # with pytest.raises(PipelineStepFailed) as pip_ex:
    #     pipeline.run(my_source_yield)
    # assert isinstance(pip_ex.value.__context__, PipeGenInvalid)
    # assert "dlt.source" in str(pip_ex.value)

    def res_return_yield():
        yield dlt.resource(itertools.count(start=1), name="infinity").add_limit(5)

    # here extract pipe tries to call yielded resources which is not callable
    # TODO: better exception, but this is a total messup

    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(res_return_yield)
    assert isinstance(pip_ex.value.__context__, ResourceExtractionError)


def test_resource_rename_same_table():
    @dlt.resource(write_disposition="replace")
    def generic(start):
        dlt.current.resource_state()["start"] = start
        yield [{"id": idx, "text": "A" * idx} for idx in range(start, start + 10)]

    pipeline = dlt.pipeline(destination="duckdb")
    load_info = pipeline.run(
        [generic(10).with_name("state1"), generic(20).with_name("state2")],
        table_name="single_table",
    )
    assert_load_info(load_info)
    # both resources loaded
    assert pipeline.last_trace.last_normalize_info.row_counts["single_table"] == 20
    # only this table and state
    assert len(pipeline.last_trace.last_normalize_info.row_counts) == 2

    # check state
    # state1 should have 10
    assert generic(0).with_name("state1").state["start"] == 10
    # state2 is 10
    assert generic(0).with_name("state2").state["start"] == 20

    # NOTE: only one resource will be set in table
    assert pipeline.default_schema.get_table("single_table")["resource"] == "state1"

    # now load only state1
    load_info = pipeline.run(
        [
            generic(5).with_name("state1"),
        ],
        table_name="single_table",
    )
    assert_load_info(load_info)
    # both resources loaded
    assert pipeline.last_trace.last_normalize_info.row_counts["single_table"] == 10
    assert generic(0).with_name("state1").state["start"] == 5
    # resource got swapped to the most recent one
    assert pipeline.default_schema.get_table("single_table")["resource"] == "state1"


def test_drop_with_new_name() -> None:
    old_test_name = "old_pipeline_name"
    new_test_name = "new_pipeline_name"

    pipeline = dlt.pipeline(pipeline_name=old_test_name, destination="duckdb")
    new_pipeline = pipeline.drop(pipeline_name=new_test_name)

    assert new_pipeline.pipeline_name == new_test_name

    # load to old pipeline
    pipeline.run([1, 2, 3], table_name="p1")
    new_pipeline.run([1, 2, 3], table_name="p2")

    assert_table_counts(pipeline, {"p1": 3})
    assert_table_counts(new_pipeline, {"p2": 3})


def test_drop() -> None:
    pipeline = dlt.pipeline(pipeline_name="test_drop", destination="duckdb")
    clean_pipeline = pipeline.drop()
    assert clean_pipeline is pipeline
    assert clean_pipeline.pipeline_name == "test_drop"
    pipeline.run([1, 2, 3], table_name="numbers")


def test_source_schema_in_resource() -> None:
    run_count = 0

    @dlt.resource
    def schema_inspector():
        schema = dlt.current.source_schema()
        if run_count == 0:
            assert "schema_inspector" not in schema.tables
        if run_count == 1:
            assert "schema_inspector" in schema.tables
            assert schema.tables["schema_inspector"]["columns"]["value"]["x-custom"] == "X"  # type: ignore[typeddict-item]

        yield [1, 2, 3]

    pipeline = dlt.pipeline(pipeline_name="test_inspector", destination="duckdb")
    pipeline.run(schema_inspector())

    # add custom annotation
    pipeline.default_schema.tables["schema_inspector"]["columns"]["value"]["x-custom"] = "X"  # type: ignore[typeddict-unknown-key]

    run_count += 1
    pipeline.run(schema_inspector())


def test_schema_version_increase_and_source_update() -> None:
    now = pendulum.now()

    @dlt.source
    def autodetect():
        # add unix ts autodetection to current source schema
        dlt.current.source_schema().add_type_detection("timestamp")
        return dlt.resource(
            [int(now.timestamp()), int(now.timestamp() + 1), int(now.timestamp() + 2)],
            name="numbers",
        )

    pipeline = dlt.pipeline(destination="duckdb")
    # control version of the schema
    auto_source = autodetect()
    assert auto_source.schema.stored_version is None
    pipeline.extract(auto_source)
    # extract did a first save
    assert pipeline.default_schema.stored_version == 1
    # only one prev hash
    assert len(pipeline.default_schema.previous_hashes) == 1
    # source schema was updated in the pipeline
    assert auto_source.schema.stored_version == 1
    # source has pipeline schema
    assert pipeline.default_schema is auto_source.schema

    pipeline.normalize()
    # columns added and schema was saved in between
    assert pipeline.default_schema.stored_version == 2
    assert len(pipeline.default_schema.previous_hashes) == 2
    # source schema still updated
    assert auto_source.schema.stored_version == 2
    assert pipeline.default_schema is auto_source.schema
    pipeline.load()
    # nothing changed in load
    assert pipeline.default_schema.stored_version == 2
    assert pipeline.default_schema is auto_source.schema

    # run same source again
    pipeline.extract(auto_source)
    assert pipeline.default_schema.stored_version == 2
    assert pipeline.default_schema is auto_source.schema
    pipeline.normalize()
    assert pipeline.default_schema.stored_version == 2
    pipeline.load()
    assert pipeline.default_schema.stored_version == 2

    # run another instance of the same source
    pipeline.run(autodetect())
    assert pipeline.default_schema.stored_version == 2
    assert pipeline.default_schema is auto_source.schema
    assert "timestamp" in pipeline.default_schema.settings["detections"]

    # data has compatible schema with "numbers" but schema is taken from pipeline
    pipeline.run([1, 2, 3], table_name="numbers")
    assert "timestamp" in pipeline.default_schema.settings["detections"]
    assert pipeline.default_schema.stored_version == 2
    assert pipeline.default_schema is auto_source.schema

    # new table will evolve schema
    pipeline.run([1, 2, 3], table_name="seq")
    assert "timestamp" in pipeline.default_schema.settings["detections"]
    assert pipeline.default_schema.stored_version == 4
    assert pipeline.default_schema is auto_source.schema


def test_remove_autodetect() -> None:
    now = pendulum.now()

    @dlt.source
    def autodetect():
        # add unix ts autodetection to current source schema
        dlt.current.source_schema().add_type_detection("timestamp")
        return dlt.resource(
            [int(now.timestamp()), int(now.timestamp() + 1), int(now.timestamp() + 2)],
            name="numbers",
        )

    pipeline = dlt.pipeline(destination="duckdb")
    auto_source = autodetect()
    pipeline.extract(auto_source)
    pipeline.normalize()

    # unix ts recognized
    assert (
        pipeline.default_schema.get_table("numbers")["columns"]["value"]["data_type"] == "timestamp"
    )
    pipeline.load()

    source = autodetect()
    assert "timestamp" in source.schema.settings["detections"]
    source.schema.remove_type_detection("timestamp")
    assert "timestamp" not in source.schema.settings["detections"]

    pipeline.run(source, refresh="drop_sources")
    assert "timestamp" not in pipeline.default_schema.settings["detections"]

    assert pipeline.default_schema.get_table("numbers")["columns"]["value"]["data_type"] == "bigint"


def test_flattened_column_hint() -> None:
    now = pendulum.now()

    # @dlt.resource(columns=[{"name": "value__timestamp", "data_type": "timestamp"}])
    @dlt.resource()
    def flattened_dict():
        # dlt.current.source_schema().add_type_detection("timestamp")

        for delta in range(4):
            yield {
                "delta": delta,
                "values": [{"Value": {"timestampValue": now.timestamp() + delta}}],
            }

    @dlt.source
    def nested_resource():
        # we need to create a whole structure
        dict_resource = flattened_dict()
        # add table from resource
        dlt.current.source_schema().update_table(dict_resource.compute_table_schema())
        values_table = new_table(
            dict_resource.name + "__values",
            parent_table_name=dict_resource.name,
            columns=[{"name": "value__timestamp_value", "data_type": "timestamp"}],
        )
        # and child table
        dlt.current.source_schema().update_table(values_table)
        return dict_resource

    pipeline = dlt.pipeline(destination="duckdb")
    pipeline.run(nested_resource())
    # print(pipeline.default_schema.to_pretty_yaml())
    assert (
        pipeline.default_schema.get_table("flattened_dict__values")["columns"][
            "value__timestamp_value"
        ]["data_type"]
        == "timestamp"
    )
    # make sure data is there
    assert pipeline.last_trace.last_normalize_info.row_counts["flattened_dict__values"] == 4


def test_column_name_with_break_path() -> None:
    """Tests how normalization behaves for names with break path ie __
    all the names must be idempotent
    """
    pipeline = dlt.pipeline(destination="duckdb", pipeline_name="breaking")
    info = pipeline.run(
        [{"example_custom_field__c": "custom", "reg_c": "c"}], table_name="custom__path"
    )
    assert_load_info(info)
    # table name was preserved
    table = pipeline.default_schema.get_table("custom__path")
    assert pipeline.default_schema.data_table_names() == ["custom__path"]
    # column name was preserved
    assert table["columns"]["example_custom_field__c"]["data_type"] == "text"
    assert set(table["columns"]) == {"example_custom_field__c", "reg_c", "_dlt_id", "_dlt_load_id"}

    # get data
    assert_table_counts(pipeline, {"custom__path": 1})
    # get data via dataset with dbapi
    data_ = pipeline.dataset().custom__path[["example_custom_field__c", "reg_c"]].fetchall()
    assert data_ == [("custom", "c")]


def test_column_name_with_break_path_legacy() -> None:
    """Tests how normalization behaves for names with break path ie __
    in legacy mode table and column names were normalized as single identifier
    """
    os.environ["SCHEMA__USE_BREAK_PATH_ON_NORMALIZE"] = "False"
    pipeline = dlt.pipeline(destination="duckdb", pipeline_name="breaking")
    info = pipeline.run(
        [{"example_custom_field__c": "custom", "reg_c": "c"}], table_name="custom__path"
    )
    assert_load_info(info)
    # table name was contracted
    table = pipeline.default_schema.get_table("custom_path")
    assert pipeline.default_schema.data_table_names() == ["custom_path"]
    # column name was contracted
    assert table["columns"]["example_custom_field_c"]["data_type"] == "text"
    assert set(table["columns"]) == {"example_custom_field_c", "reg_c", "_dlt_id", "_dlt_load_id"}

    # get data
    assert_table_counts(pipeline, {"custom_path": 1})
    # get data via dataset with dbapi
    data_ = pipeline.dataset().custom_path[["example_custom_field_c", "reg_c"]].fetchall()
    assert data_ == [("custom", "c")]


def test_column_hint_with_break_path() -> None:
    """Up form the v 1.4.1 name normalizer is idempotent on break path"""
    now = cast(pendulum.DateTime, pendulum.parse("2024-11-29T10:10"))

    @dlt.resource(
        name="flattened__dict", columns=[{"name": "value__timestamp", "data_type": "timestamp"}]
    )
    def flattened_dict():
        for delta in range(4):
            yield {
                "delta": delta,
                "value": {"timestamp": now.timestamp() + delta},
            }

    pipeline = dlt.pipeline(destination="duckdb")
    info = pipeline.run(flattened_dict())
    assert_load_info(info)

    assert pipeline.default_schema.data_table_names() == ["flattened__dict"]
    table = pipeline.default_schema.get_table("flattened__dict")
    assert set(table["columns"]) == {"delta", "value__timestamp", "_dlt_id", "_dlt_load_id"}
    assert table["columns"]["value__timestamp"]["data_type"] == "timestamp"

    # make sure data is there
    data_ = pipeline.dataset().flattened__dict[["delta", "value__timestamp"]].limit(1).fetchall()
    assert data_ == [(0, now)]


def test_column_hint_with_break_path_legacy() -> None:
    """Up form the v 1.4.1 name normalizer is idempotent on break path"""

    os.environ["SCHEMA__USE_BREAK_PATH_ON_NORMALIZE"] = "False"
    now = cast(pendulum.DateTime, pendulum.parse("2024-11-29T10:10"))

    @dlt.resource(
        name="flattened__dict", columns=[{"name": "value__timestamp", "data_type": "timestamp"}]
    )
    def flattened_dict():
        for delta in range(4):
            yield {
                "delta": delta,
                "value": {"timestamp": now.timestamp() + delta},
            }

    pipeline = dlt.pipeline(destination="duckdb")
    info = pipeline.run(flattened_dict())
    assert_load_info(info)
    # table name contracted
    assert pipeline.default_schema.data_table_names() == ["flattened_dict"]
    table = pipeline.default_schema.get_table("flattened_dict")
    # hint applied
    assert set(table["columns"]) == {"delta", "value__timestamp", "_dlt_id", "_dlt_load_id"}
    assert table["columns"]["value__timestamp"]["data_type"] == "timestamp"
    # make sure data is there
    data_ = pipeline.dataset().flattened_dict[["delta", "value__timestamp"]].limit(1).fetchall()
    assert data_ == [(0, now)]


def test_empty_rows_are_included() -> None:
    """Empty rows where all values are `None` or empty dicts
    create rows in the dataset with `NULL` in all columns
    """
    pipeline = dlt.pipeline(destination="duckdb")

    pipeline.run(iter([{}, {}, {}]), table_name="empty_rows")
    pipeline.run(iter([{"a": 1}, {}, {}]), table_name="empty_rows")
    pipeline.run(iter([{"a": None}, {}]), table_name="empty_rows")

    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT a FROM empty_rows ORDER BY a")

    values = [r[0] for r in rows]
    assert values == [1, None, None, None, None, None, None, None]


def test_resource_state_name_not_normalized() -> None:
    pipeline = dlt.pipeline(pipeline_name="emojis", destination="duckdb")
    peacock_s = airtable_emojis().with_resources("🦚Peacock")
    pipeline.extract(peacock_s)
    assert peacock_s.resources["🦚Peacock"].state == {"🦚🦚🦚": "🦚"}
    pipeline.normalize()
    pipeline.load()

    # get state from destination
    client: WithStateSync
    with pipeline.destination_client() as client:  # type: ignore[assignment]
        state = load_pipeline_state_from_destination(pipeline.pipeline_name, client)
        assert "airtable_emojis" in state["sources"]
        assert state["sources"]["airtable_emojis"]["resources"] == {"🦚Peacock": {"🦚🦚🦚": "🦚"}}


def test_pipeline_list_packages() -> None:
    os.environ["LOAD__AUTO_ABORT_ON_TERMINAL_ERROR"] = "false"
    pipeline = dlt.pipeline(pipeline_name="emojis", destination="dummy")
    pipeline.extract(airtable_emojis())
    load_ids = pipeline.list_extracted_load_packages()
    assert len(load_ids) == 1
    # two new packages: for emojis schema and emojis_2
    pipeline.extract(
        [airtable_emojis(), airtable_emojis(), airtable_emojis().clone(with_name="emojis_2")]
    )
    load_ids = pipeline.list_extracted_load_packages()
    assert len(load_ids) == 3
    extracted_package = pipeline.get_load_package_info(load_ids[1])
    assert extracted_package.schema_name == "airtable_emojis"
    extracted_package = pipeline.get_load_package_info(load_ids[2])
    assert extracted_package.schema_name == "emojis_2"
    extracted_package = pipeline.get_load_package_info(load_ids[0])
    assert extracted_package.state == "extracted"
    assert extracted_package.schema_name == "airtable_emojis"
    # same load id continues till the end
    pipeline.normalize()
    load_ids_n = pipeline.list_normalized_load_packages()
    assert load_ids == load_ids_n
    normalized_package = pipeline.get_load_package_info(load_ids[0])
    # same number of new jobs
    assert normalized_package.state == "normalized"
    assert len(normalized_package.jobs["new_jobs"]) == len(extracted_package.jobs["new_jobs"])
    # load all 3 packages and fail all jobs in them
    os.environ["RAISE_ON_FAILED_JOBS"] = "false"  # do not raise, complete package till the end
    os.environ["FAIL_PROB"] = "1.0"
    pipeline.load()
    load_ids_l = pipeline.list_completed_load_packages()
    assert load_ids == load_ids_l
    loaded_package = pipeline.get_load_package_info(load_ids[0])
    assert len(loaded_package.jobs["failed_jobs"]) == len(extracted_package.jobs["new_jobs"])
    assert loaded_package.state == "loaded"
    failed_jobs = pipeline.list_failed_jobs_in_package(load_ids[0])
    assert len(loaded_package.jobs["failed_jobs"]) == len(failed_jobs)


def test_remove_pending_packages() -> None:
    # drop_pending_packages is a deprecated alias for abort_packages: it clears pending
    # extracted and normalized packages
    pipeline = dlt.pipeline(pipeline_name="emojis", destination=DUMMY_COMPLETE)
    pipeline.extract(airtable_emojis())
    assert pipeline.has_pending_data
    pipeline.drop_pending_packages()
    assert pipeline.has_pending_data is False
    pipeline.extract(airtable_emojis())
    pipeline.normalize()
    pipeline.extract(airtable_emojis())
    assert pipeline.has_pending_data
    pipeline.drop_pending_packages()
    assert pipeline.has_pending_data is False


def test_drop_pending_packages_deprecation_warning() -> None:
    pipeline = dlt.pipeline(pipeline_name="emojis", destination=DUMMY_COMPLETE)
    pipeline.extract(airtable_emojis())
    with pytest.warns(DltDeprecationWarning, match="abort_packages"):
        pipeline.drop_pending_packages()
    assert pipeline.has_pending_data is False


@pytest.mark.parametrize("workers", (1, 4), ids=("1 norm worker", "4 norm workers"))
def test_parallel_pipelines_threads(workers: int) -> None:
    # critical section to control pipeline steps
    init_lock = threading.Lock()
    extract_ev = threading.Event()
    normalize_ev = threading.Event()
    load_ev = threading.Event()
    # control main thread
    sem = threading.Semaphore(0)

    # rotate the files frequently so we have parallel normalize and load
    os.environ["DATA_WRITER__BUFFER_MAX_ITEMS"] = "10"
    os.environ["DATA_WRITER__FILE_MAX_ITEMS"] = "10"

    # force spawn process pool
    os.environ["NORMALIZE__START_METHOD"] = "spawn"

    page_repeats = 1

    # set the extra per pipeline
    os.environ["PIPELINE_1__EXTRA"] = "CFG_P_1"
    os.environ["PIPELINE_2__EXTRA"] = "CFG_P_2"

    def _run_pipeline(pipeline_name: str) -> Tuple[LoadInfo, PipelineContext, DictStrAny]:
        try:

            @dlt.transformer(
                name="github_repo_events",
                write_disposition="append",
                table_name=lambda i: i["type"],
            )
            def github_repo_events(page, extra):
                # test setting the resource state
                dlt.current.resource_state()["extra"] = extra
                yield page

            @dlt.transformer
            async def slow(items):
                await asyncio.sleep(0.1)
                return items

            @dlt.transformer
            @dlt.defer
            def slow_func(items, extra):
                # sdd configurable extra to each element
                sleep(0.1)
                return map(lambda item: {**item, **{"extra": extra}}, items)

            @dlt.source
            def github(extra: str = dlt.config.value):
                # generate github events, push them through futures and thread pools and then dispatch to separate tables
                return (
                    _get_shuffled_events(repeat=page_repeats)
                    | slow
                    | slow_func(extra)
                    | github_repo_events(extra)
                )

            # make sure that only one pipeline is created
            with init_lock:
                pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
                context = Container()[PipelineContext]
        finally:
            sem.release()
        # start every step at the same moment to increase chances of any race conditions to happen
        extract_ev.wait()
        context_2 = Container()[PipelineContext]
        try:
            pipeline.extract(github())
        finally:
            sem.release()
        normalize_ev.wait()
        try:
            pipeline.normalize(workers=workers)
        finally:
            sem.release()
        load_ev.wait()
        info = pipeline.load()

        # get counts in the thread
        counts = load_table_counts(pipeline)

        assert context is context_2
        return info, context, counts

    with ThreadPoolExecutor(max_workers=4) as pool:
        f_1 = pool.submit(_run_pipeline, "pipeline_1")
        f_2 = pool.submit(_run_pipeline, "pipeline_2")

        sem.acquire()
        sem.acquire()
        if f_1.done():
            raise f_1.exception()
        if f_2.done():
            raise f_2.exception()
        extract_ev.set()
        sem.acquire()
        sem.acquire()
        if f_1.done():
            raise f_1.exception()
        if f_2.done():
            raise f_2.exception()
        normalize_ev.set()
        sem.acquire()
        sem.acquire()
        if f_1.done():
            raise f_1.exception()
        if f_2.done():
            raise f_2.exception()
        load_ev.set()

        info_1, context_1, counts_1 = f_1.result()
        info_2, context_2, counts_2 = f_2.result()

    assert_load_info(info_1)
    assert_load_info(info_2)

    pipeline_1: dlt.Pipeline = context_1.pipeline()  # type: ignore
    pipeline_2: dlt.Pipeline = context_2.pipeline()  # type: ignore

    n_counts_1 = pipeline_1.last_trace.last_normalize_info
    assert n_counts_1.row_counts["push_event"] == 8 * page_repeats == counts_1["push_event"]
    n_counts_2 = pipeline_2.last_trace.last_normalize_info
    assert n_counts_2.row_counts["push_event"] == 8 * page_repeats == counts_2["push_event"]

    assert pipeline_1.pipeline_name == "pipeline_1"
    assert pipeline_2.pipeline_name == "pipeline_2"

    # check if resource state has extra
    assert pipeline_1.state["sources"]["github"]["resources"]["github_repo_events"] == {
        "extra": "CFG_P_1"
    }
    assert pipeline_2.state["sources"]["github"]["resources"]["github_repo_events"] == {
        "extra": "CFG_P_2"
    }

    # make sure we can still access data
    pipeline_1.activate()  # activate pipeline to access inner duckdb
    assert load_table_counts(pipeline_1) == counts_1
    pipeline_2.activate()
    assert load_table_counts(pipeline_2) == counts_2


@pytest.mark.parametrize("workers", (1, 4), ids=("1 norm worker", "4 norm workers"))
def test_parallel_pipelines_async(workers: int) -> None:
    os.environ["NORMALIZE__WORKERS"] = str(workers)

    # create both futures and thread parallel resources

    def async_table():
        async def _gen(idx):
            await asyncio.sleep(0.1)
            return {"async_gen": idx}

        # just yield futures in a loop
        for idx_ in range(10):
            yield _gen(idx_)

    def defer_table():
        @dlt.defer
        def _gen(idx):
            sleep(0.1)
            return {"thread_gen": idx}

        # just yield futures in a loop
        for idx_ in range(5):
            yield _gen(idx_)

    def _run_pipeline(pipeline, gen_) -> LoadInfo:
        # run the pipeline in a thread, also instantiate generators here!
        # Python does not let you use generators across instances
        return pipeline.run(gen_())

    # declare pipelines in main thread then run them "async"
    pipeline_1 = dlt.pipeline("pipeline_1", destination="duckdb", dev_mode=True)
    pipeline_2 = dlt.pipeline("pipeline_2", destination="duckdb", dev_mode=True)

    async def _run_async():
        loop = asyncio.get_running_loop()
        with ThreadPoolExecutor() as executor:
            results = await asyncio.gather(
                loop.run_in_executor(executor, _run_pipeline, pipeline_1, async_table),
                loop.run_in_executor(executor, _run_pipeline, pipeline_2, defer_table),
            )
        assert_load_info(results[0])
        assert_load_info(results[1])

    asyncio.run(_run_async())
    pipeline_1.activate()  # activate pipeline 1 to access inner duckdb
    assert load_table_counts(pipeline_1) == {"async_table": 10}
    pipeline_2.activate()  # activate pipeline 2 to access inner duckdb
    assert load_table_counts(pipeline_2) == {"defer_table": 5}


def test_resource_while_stop() -> None:
    def product():
        stop = False

        @dlt.defer
        def get_page(page_num):
            nonlocal stop

            # print(f"Fetching page {page_num}")
            items = api_fetch(page_num)
            # print(f"Retrieved {len(items)} from page {page_num}")

            if len(items) == 0:
                stop = True
            return items

        idx = 0
        while not stop:
            yield get_page(idx)
            idx += 1

    def api_fetch(page_num):
        import time

        time.sleep(1)
        if page_num < 12:
            return [{"id": page_num}]
        else:
            return []

    pipeline = dlt.pipeline("pipeline_1", destination="duckdb", dev_mode=True)
    load_info = pipeline.run(product())
    assert_load_info(load_info)
    assert pipeline.last_trace.last_normalize_info.row_counts["product"] == 12


def test_run_with_pua_payload() -> None:
    # prepare some data and complete load with run
    os.environ["COMPLETED_PROB"] = "1.0"
    pipeline_name = "pipe_" + uniq_id()
    p = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    print(pipeline_name)
    from dlt.common.json import PUA_START, PUA_CHARACTER_MAX

    def some_data():
        yield from [
            # text is only PUA
            {"id": 1, "text": chr(PUA_START)},
            {"id": 2, "text": chr(PUA_START - 1)},
            {"id": 3, "text": chr(PUA_START + 1)},
            {"id": 4, "text": chr(PUA_START + PUA_CHARACTER_MAX + 1)},
            # PUA inside text
            {"id": 5, "text": f"a{chr(PUA_START)}b"},
            {"id": 6, "text": f"a{chr(PUA_START - 1)}b"},
            {"id": 7, "text": f"a{chr(PUA_START + 1)}b"},
            # text starts with PUA
            {"id": 8, "text": f"{chr(PUA_START)}a"},
            {"id": 9, "text": f"{chr(PUA_START - 1)}a"},
            {"id": 10, "text": f"{chr(PUA_START + 1)}a"},
        ]

    @dlt.source
    def source():
        return dlt.resource(some_data(), name="pua_data")

    load_info = p.run(source())
    assert p.last_trace.last_normalize_info.row_counts["pua_data"] == 10

    with p.sql_client() as client:
        rows = client.execute_sql("SELECT text FROM pua_data ORDER BY id")

    values = [r[0] for r in rows]
    assert values == [
        "\uf026",
        "\uf025",
        "\uf027",
        "\uf02f",
        "a\uf026b",
        "a\uf025b",
        "a\uf027b",
        "\uf026a",
        "\uf025a",
        "\uf027a",
    ]
    assert len(load_info.loads_ids) == 1


def test_pipeline_load_info_metrics_schema_is_not_changing() -> None:
    """Test if load info schema is idempotent throughout multiple load cycles

    ## Setup

    We will run the same pipeline with

        1. A single source returning one resource and collect `schema.version_hash`,
        2. Another source returning 2 resources with more complex data and collect `schema.version_hash`,
        3. At last we run both sources,
        4. For each 1. 2. 3. we load `last_extract_info`, `last_normalize_info` and `last_load_info` and collect `schema.version_hash`

    ## Expected

    `version_hash` collected in each stage should remain the same at all times.
    """
    data = [
        {"id": 1, "name": "Alice"},
        {"id": 2, "name": "Bob"},
    ]

    # this source must have all the hints so other sources do not change trace schema (extract/hints)

    @dlt.source
    def users_source():
        return dlt.resource([data], name="users_resource")

    @dlt.source
    def taxi_demand_source():
        @dlt.resource(
            primary_key="city", columns=[{"name": "id", "data_type": "bigint", "precision": 4}]
        )
        def locations(idx=dlt.sources.incremental("id")):
            for idx in range(10):
                yield {
                    "id": idx,
                    "address": f"address-{idx}",
                    "city": f"city-{idx}",
                }

        @dlt.resource(primary_key="id")
        def demand_map():
            for idx in range(10):
                yield {
                    "id": idx,
                    "city": f"city-{idx}",
                    "demand": random.randint(0, 10000),
                }

        return [locations, demand_map]

    schema = dlt.Schema(name="nice_load_info_schema")
    pipeline = dlt.pipeline(
        pipeline_name="quick_start",
        destination="duckdb",
        dataset_name="mydata",
    )

    taxi_load_info = pipeline.run(
        taxi_demand_source(),
    )

    schema_hashset = set()
    pipeline.run(
        [taxi_load_info],
        table_name="_load_info",
        schema=schema,
    )

    pipeline.run(
        [pipeline.last_trace.last_normalize_info],
        table_name="_normalize_info",
        schema=schema,
    )

    pipeline.run(
        [pipeline.last_trace.last_extract_info],
        table_name="_extract_info",
        schema=schema,
    )
    schema_hashset.add(pipeline.schemas["nice_load_info_schema"].version_hash)
    trace_schema = pipeline.schemas["nice_load_info_schema"].to_pretty_yaml()

    users_load_info = pipeline.run(
        users_source(),
    )

    pipeline.run(
        [users_load_info],
        table_name="_load_info",
        schema=schema,
    )
    assert trace_schema == pipeline.schemas["nice_load_info_schema"].to_pretty_yaml()
    schema_hashset.add(pipeline.schemas["nice_load_info_schema"].version_hash)
    assert len(schema_hashset) == 1

    pipeline.run(
        [pipeline.last_trace.last_normalize_info],
        table_name="_normalize_info",
        schema=schema,
    )
    schema_hashset.add(pipeline.schemas["nice_load_info_schema"].version_hash)
    assert len(schema_hashset) == 1

    pipeline.run(
        [pipeline.last_trace.last_extract_info],
        table_name="_extract_info",
        schema=schema,
    )
    schema_hashset.add(pipeline.schemas["nice_load_info_schema"].version_hash)
    assert len(schema_hashset) == 1

    load_info = pipeline.run(
        [users_source(), taxi_demand_source()],
    )

    pipeline.run(
        [load_info],
        table_name="_load_info",
        schema=schema,
    )

    schema_hashset.add(pipeline.schemas["nice_load_info_schema"].version_hash)

    pipeline.run(
        [pipeline.last_trace.last_normalize_info],
        table_name="_normalize_info",
        schema=schema,
    )

    schema_hashset.add(pipeline.schemas["nice_load_info_schema"].version_hash)

    pipeline.run(
        [pipeline.last_trace.last_extract_info],
        table_name="_extract_info",
        schema=schema,
    )

    schema_hashset.add(pipeline.schemas["nice_load_info_schema"].version_hash)

    assert len(schema_hashset) == 1


@pytest.mark.parametrize(
    "use_single_dataset",
    [True, False],
    ids=["single_dataset", "multi_dataset"],
)
def test_load_info_dataset_name_per_load_id(use_single_dataset: bool) -> None:
    """Verify that dataset_name in load metrics is correct per load_id.

    With use_single_dataset=True both schemas share the same dataset name.
    With use_single_dataset=False each schema gets a suffixed dataset name.
    """
    schema_a = dlt.Schema("schema_a")
    schema_b = dlt.Schema("schema_b")

    s1 = _create_simple_source(schema_a, "resource_1", [{"id": 1}])
    s2 = _create_simple_source(schema_b, "resource_2", [{"id": 2}])

    pipeline = dlt.pipeline(
        pipeline_name="test_dataset_per_load",
        destination="duckdb",
        dataset_name="test_data",
    )
    pipeline.config.use_single_dataset = use_single_dataset

    load_info = pipeline.run([s1, s2])

    # each schema produces a separate load package
    assert len(load_info.loads_ids) == 2

    ds_names = {}
    for load_id in load_info.loads_ids:
        metrics_list = load_info.metrics[load_id]
        assert len(metrics_list) == 1
        ds_names[load_id] = metrics_list[0]["dataset_name"]

    if use_single_dataset:
        # both packages target the same dataset (no schema suffix)
        assert all(ds == "test_data" for ds in ds_names.values())
    else:
        # schema_a is the default schema so it gets no suffix
        assert set(ds_names.values()) == {"test_data", "test_data_schema_b"}

    # top-level dataset_name is backward-compat scalar (last load_id's value)
    assert load_info.dataset_name == ds_names[load_info.loads_ids[-1]]

    # verify dataset_name appears in trace asdict under load_info
    trace = pipeline.last_trace
    load_step = next(s for s in trace.steps if s.step == "load")
    step_dict = load_step.asdict()
    assert "dataset_name" in step_dict["load_info"]

    # verify dataset_name is propagated into serialized job_metrics
    asdict_job_metrics = load_info.asdict()["job_metrics"]
    assert all("dataset_name" in jm for jm in asdict_job_metrics)
    # each job's dataset_name must match the per-load-id value from LoadMetrics
    for jm in asdict_job_metrics:
        assert jm["dataset_name"] == ds_names[jm["load_id"]]

    # same for the trace step dict
    trace_job_metrics = step_dict["load_info"]["job_metrics"]
    assert all("dataset_name" in jm for jm in trace_job_metrics)
    trace_ds_names = {jm["dataset_name"] for jm in trace_job_metrics}
    if use_single_dataset:
        assert trace_ds_names == {"test_data"}
    else:
        assert trace_ds_names == {"test_data", "test_data_schema_b"}


def test_load_info_dataset_name_none_for_non_dwh_destination() -> None:
    """Destinations without DestinationClientDwhConfiguration (e.g. dummy, custom)
    produce dataset_name=None in metrics."""
    os.environ["COMPLETED_PROB"] = "1.0"

    pipeline = dlt.pipeline(
        pipeline_name="test_dataset_none",
        destination="dummy",
    )
    load_info = pipeline.run([{"id": 1}], table_name="items")

    assert len(load_info.loads_ids) == 1
    load_id = load_info.loads_ids[0]
    assert load_info.metrics[load_id][0]["dataset_name"] is None
    assert load_info.dataset_name is None


def test_yielding_empty_list_creates_table() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="empty_start",
        destination="duckdb",
        dataset_name="mydata",
    )

    # empty list should create empty table in the destination but with the required schema
    extract_info = pipeline.extract(
        [MaterializedEmptyList()],
        table_name="empty",
        columns=[{"name": "id", "data_type": "bigint", "nullable": True}],
    )
    print(extract_info)
    normalize_info = pipeline.normalize()
    print(normalize_info)
    assert normalize_info.row_counts["empty"] == 0
    load_info = pipeline.load()
    # print(load_info.asstr(verbosity=3))
    assert_load_info(load_info)
    assert_table_counts(pipeline, {"empty": 0})
    # make sure we have expected columns
    assert set(pipeline.default_schema.tables["empty"]["columns"].keys()) == {
        "id",
        "_dlt_load_id",
        "_dlt_id",
    }

    # load some data
    pipeline.run([{"id": 1}], table_name="empty")
    assert_table_counts(pipeline, {"empty": 1})

    # update schema on existing table
    pipeline.run(
        [MaterializedEmptyList()],
        table_name="empty",
        columns=[{"name": "user_name", "data_type": "text", "nullable": True}],
    )
    assert_table_counts(pipeline, {"empty": 1})
    assert set(pipeline.default_schema.tables["empty"]["columns"].keys()) == {
        "id",
        "_dlt_load_id",
        "_dlt_id",
        "user_name",
    }
    with pipeline.sql_client() as client:
        with client.execute_query("SELECT id, user_name FROM empty") as cur:
            rows = list(cur.fetchall())
            assert len(rows) == 1
            assert rows[0] == (1, None)


@pytest.mark.parametrize(
    "yield_one,yield_two",
    [(True, False), (False, True), (False, False), (True, True)],
    ids=["only_first", "only_second", "neither", "both"],
)
def test_materialize_table_schema_multi_table_duckdb(yield_one: bool, yield_two: bool) -> None:
    """End-to-end check that a multi-table resource materializes both tables in duckdb,
    whether they receive data or not. Dispatch happens via `with_table_name` and table
    variants are pre-declared with `materialize_table_schema()`.
    """

    # non-normalized table names so the empty-table handling is exercised with normalized identifiers
    @dlt.resource
    def multi_table():
        yield dlt.mark.with_hints(
            dlt.mark.materialize_table_schema(),
            dlt.mark.make_hints(
                table_name="TableOne",
                write_disposition="replace",
                columns={"col_one": {"data_type": "text"}},
            ),
            create_table_variant=True,
        )
        yield dlt.mark.with_hints(
            dlt.mark.materialize_table_schema(),
            dlt.mark.make_hints(
                table_name="TableTwo",
                write_disposition="replace",
                columns={"col_two": {"data_type": "bigint"}},
            ),
            create_table_variant=True,
        )
        if yield_one:
            yield dlt.mark.with_table_name({"col_one": "val"}, table_name="TableOne")
        if yield_two:
            yield dlt.mark.with_table_name({"col_two": 5}, table_name="TableTwo")

    pipeline = dlt.pipeline(
        pipeline_name="materialize_multi_e2e_" + uniq_id(),
        destination="duckdb",
        dev_mode=True,
    )
    load_info = pipeline.run(multi_table())
    assert_load_info(load_info)

    # tables are materialized under their normalized names
    expected = {
        "table_one": 1 if yield_one else 0,
        "table_two": 1 if yield_two else 0,
    }
    assert_table_counts(pipeline, expected)

    schema_tables = pipeline.default_schema.tables
    assert "col_one" in schema_tables["table_one"]["columns"]
    assert "col_two" in schema_tables["table_two"]["columns"]


def test_materialize_table_schema_with_nested_hints_duckdb() -> None:
    """Nested tables cannot be materialized in advance"""

    # non-normalized table, column and nested-table names exercised through normalization
    @dlt.resource(
        name="Users",
        write_disposition="replace",
        columns=[
            {"name": "Id", "data_type": "bigint", "nullable": False},
            {"name": "Name", "data_type": "text"},
        ],
        nested_hints={
            "Purchases": dlt.mark.make_nested_hints(
                columns=[{"name": "Price", "data_type": "decimal"}],
            ),
        },
    )
    def users_with_nested():
        yield dlt.mark.materialize_table_schema()

    pipeline = dlt.pipeline(
        pipeline_name="materialize_nested_e2e_" + uniq_id(),
        destination="duckdb",
        dev_mode=True,
    )
    load_info = pipeline.run(users_with_nested())
    assert_load_info(load_info)

    # root table is materialized empty in duckdb with declared columns
    assert table_exists(pipeline, "users")
    assert load_table_counts(pipeline, "users") == {"users": 0}
    users_columns = pipeline.default_schema.tables["users"]["columns"]
    assert {"id", "name", "_dlt_load_id", "_dlt_id"}.issubset(users_columns.keys())

    # nested table is computed into the schema from `nested_hints`
    assert "users__purchases" in pipeline.default_schema.tables
    nested_columns = pipeline.default_schema.tables["users__purchases"]["columns"]
    assert "price" in nested_columns

    # but it is NOT created at the destination — no MaterializedEmptyList ever flows
    # through `_write_item` for the nested name, and parent linkage columns are produced
    # by the normalizer only on real nested rows
    assert not table_exists(pipeline, "users__purchases")


def test_replace_empty_resource_truncates_variant_tables() -> None:
    """When a replace resource yields no data, everything belonging to it is truncated - the root
    table and its table variants alike (the tables are emptied, not dropped)."""
    os.environ["DATA_WRITER__DISABLE_COMPRESSION"] = "TRUE"

    def items_resource(emit: bool) -> DltResource:
        @dlt.resource(name="items", write_disposition="replace", primary_key="id")
        def items() -> Any:
            if emit:
                yield {"id": 1, "name": "root"}
                # a table variant with its own data
                yield dlt.mark.with_hints(
                    {"id": 2, "name": "variant"},
                    dlt.mark.make_hints(table_name="other_items"),
                    create_table_variant=True,
                )

        return items

    pipeline = dlt.pipeline(
        pipeline_name="replace_truncate_variant_" + uniq_id(), destination="duckdb", dev_mode=True
    )
    pipeline.run(items_resource(True))
    assert load_table_counts(pipeline, "items", "other_items") == {"items": 1, "other_items": 1}

    # the resource yields no data: the root and the variant are both truncated
    pipeline.run(items_resource(False))
    assert load_table_counts(pipeline, "items", "other_items") == {"items": 0, "other_items": 0}


def test_replace_empty_resource_truncates_via_empty_job() -> None:
    """A replace resource that yields no data writes a 0-row job for the root table and does NOT
    register anything in the load package `truncated_tables` state."""

    @dlt.resource(name="items", write_disposition="replace")
    def items(emit: bool) -> Any:
        if emit:
            yield [{"id": 1}, {"id": 2}]

    pipeline = dlt.pipeline(
        pipeline_name="replace_truncate_state_" + uniq_id(), destination="duckdb", dev_mode=True
    )
    # seed the table so it has seen data
    pipeline.run(items(True))
    assert load_table_counts(pipeline, "items") == {"items": 2}

    # no data: inspect the normalized load package before loading
    pipeline.extract(items(False))
    pipeline.normalize()
    load_id = pipeline.list_normalized_load_packages()[0]
    package = pipeline.get_load_package_info(load_id)
    # an empty-file job is written for `items`
    assert "items" in [job.job_file_info.table_name for job in package.jobs["new_jobs"]]
    # nothing is registered for truncation via the package state
    state = pipeline.get_load_package_state(load_id)
    assert "truncated_tables" not in state
    assert package.refresh is None
    assert not package.truncated_tables

    # finishing the load truncates the table
    info = pipeline.load()
    assert load_table_counts(pipeline, "items") == {"items": 0}
    loaded_package = info.load_packages[0]
    assert loaded_package.refresh is None
    assert not loaded_package.truncated_tables


def test_replace_empty_resource_keeps_append_pseudo_root() -> None:
    """When a replace resource yields no data, its root (and variant root) are truncated, but a
    pseudo-root (nested table broken out by a primary key) whose own write disposition differs from
    the root is NOT truncated"""
    os.environ["DATA_WRITER__DISABLE_COMPRESSION"] = "TRUE"

    def items_resource(emit: bool) -> DltResource:
        @dlt.resource(
            name="items",
            write_disposition="replace",
            primary_key="id",
            nested_hints={
                "sub_items": dlt.mark.make_nested_hints(
                    primary_key="id", write_disposition="append"
                )
            },
        )
        def items() -> Any:
            variant_data: Any
            if emit:
                yield {"id": 1, "sub_items": [{"id": 101}]}
                variant_data = {"id": 2, "sub_items": [{"id": 201}]}
            else:
                variant_data = []
            # a variant inherits the nesting-breaking nested hints
            yield dlt.mark.with_hints(
                variant_data,
                dlt.mark.make_hints(table_name="other_items"),
                create_table_variant=True,
            )

        return items

    pipeline = dlt.pipeline(
        pipeline_name="replace_truncate_pseudo_" + uniq_id(), destination="duckdb", dev_mode=True
    )
    pipeline.run(items_resource(True))
    # the nested tables are broken out into pseudo-roots
    assert is_nested_table(pipeline.default_schema.tables["items__sub_items"]) is False
    assert is_nested_table(pipeline.default_schema.tables["other_items__sub_items"]) is False
    assert load_table_counts(
        pipeline, "items", "items__sub_items", "other_items", "other_items__sub_items"
    ) == {"items": 1, "items__sub_items": 1, "other_items": 1, "other_items__sub_items": 1}

    # empty run: the replace roots (default and variant) are emptied, but their append pseudo-roots
    # are kept - we cannot re-derive a pseudo-root's effective disposition, so it is not truncated
    pipeline.run(items_resource(False))
    assert load_table_counts(
        pipeline, "items", "items__sub_items", "other_items", "other_items__sub_items"
    ) == {"items": 0, "items__sub_items": 1, "other_items": 0, "other_items__sub_items": 1}


def test_replace_keeps_pseudo_root_when_root_has_data() -> None:
    """A pseudo-root must not be force-truncated when its real root received data this run."""
    os.environ["DATA_WRITER__DISABLE_COMPRESSION"] = "TRUE"

    def items_resource(with_sub: bool) -> DltResource:
        @dlt.resource(
            name="items",
            write_disposition="replace",
            primary_key="id",
            nested_hints={
                "sub_items": dlt.mark.make_nested_hints(
                    primary_key="id", write_disposition="append"
                )
            },
        )
        def items() -> Any:
            if with_sub:
                yield {"id": 1, "sub_items": [{"id": 101}, {"id": 102}]}
            else:
                # the root receives data but the pseudo-root receives none
                yield {"id": 1, "sub_items": []}

        return items

    pipeline = dlt.pipeline(
        pipeline_name="replace_pseudo_root_kept_" + uniq_id(), destination="duckdb", dev_mode=True
    )
    pipeline.run(items_resource(True))
    assert load_table_counts(pipeline, "items", "items__sub_items") == {
        "items": 1,
        "items__sub_items": 2,
    }

    # the root received data, so the pseudo-root must not be force-truncated via an empty file
    pipeline.run(items_resource(False))
    assert load_table_counts(pipeline, "items", "items__sub_items") == {
        "items": 1,
        "items__sub_items": 2,
    }


@pytest.mark.parametrize("dispatch", ["dynamic", "marked"])
def test_replace_event_dispatch_truncates_missing_table(dispatch: str) -> None:
    """All dispatched tables will be truncated on write disposition replace
    including those that didn't get data on replace
    """
    os.environ["DATA_WRITER__DISABLE_COMPRESSION"] = "TRUE"

    if dispatch == "dynamic":

        @dlt.resource(name="events", table_name=lambda e: e["type"], primary_key="id")
        def events(types: Any) -> Any:
            for idx, type_ in enumerate(types):
                yield {"id": idx, "type": type_}

    else:

        @dlt.resource(name="events", primary_key="id")
        def events(types: Any) -> Any:
            for idx, type_ in enumerate(types):
                yield dlt.mark.with_table_name({"id": idx, "type": type_}, type_)

    pipeline = dlt.pipeline(
        pipeline_name="event_dispatch_replace_" + uniq_id(), destination="duckdb", dev_mode=True
    )
    # 1. start with merge, creating two tables
    pipeline.run(events(["a", "b"]), write_disposition="merge")
    assert load_table_counts(pipeline, "a", "b") == {"a": 1, "b": 1}
    assert pipeline.default_schema.tables["b"]["write_disposition"] == "merge"

    # 2. switch to replace, with data only for table "a"
    pipeline.run(events(["a"]), write_disposition="replace")
    # "a" received data and is replaced with the new row
    assert load_tables_to_dicts(pipeline, "a")["a"][0]["id"] == 0
    # missing "b" is refreshed to replace and truncated even though it received no data
    assert pipeline.default_schema.tables["b"]["write_disposition"] == "replace"
    assert load_table_counts(pipeline, "a", "b") == {"a": 1, "b": 0}


@pytest.mark.parametrize(
    "local_path_kind",
    (
        "storage_root",
        "dot",
        "unc_extended",
        "unc",
    ),
)
def test_local_filesystem_destination(local_path_kind: str) -> None:
    root = os.path.abspath(get_test_storage_root())

    if local_path_kind == "storage_root":
        local_path = root
    elif local_path_kind == "dot":
        local_path = "."
    elif local_path_kind == "unc_extended":
        pytest.skip("UNC paths only valid on Windows") if os.name != "nt" else None
        local_path = "\\\\?\\UNC\\localhost\\" + root.replace(":", "$")
    elif local_path_kind == "unc":
        pytest.skip("UNC paths only valid on Windows") if os.name != "nt" else None
        local_path = "\\\\localhost\\" + root.replace(":", "$")
    else:
        raise AssertionError(local_path_kind)

    dataset_name = "mydata_" + uniq_id()

    @dlt.resource
    def stateful_resource():
        dlt.current.source_state()["mark"] = 1
        yield [1, 2, 3]

    pipeline = dlt.pipeline(
        pipeline_name="local_files",
        destination=dlt.destinations.filesystem(local_path),
        dataset_name=dataset_name,
    )
    info = pipeline.run(stateful_resource(), table_name="numbers", write_disposition="replace")
    assert_load_info(info)

    info = pipeline.run(stateful_resource(), table_name="numbers", write_disposition="replace")
    assert_load_info(info)

    pipeline = pipeline.drop()

    # must be able to restore the schema and state
    pipeline.sync_destination()
    assert pipeline.state["sources"]["local_files"]["mark"] == 1
    assert pipeline.default_schema.get_table("numbers") is not None

    # check all the files, paths may get messed up in many different ways
    # and data may land anywhere especially on Windows
    expected_dataset = pathlib.Path(get_test_storage_root()).joinpath(dataset_name).resolve()
    assert expected_dataset.exists()
    assert expected_dataset.is_dir()

    # count files in tables
    assert expected_dataset.joinpath(INIT_FILE_NAME).is_file()
    # one numbers table (replaced)
    assert len(list(expected_dataset.joinpath("numbers").glob("*"))) == 1
    # two loads
    assert len(list(expected_dataset.joinpath("_dlt_loads").glob("*"))) == 2
    # one schema (dedup on hash)
    assert len(list(expected_dataset.joinpath("_dlt_version").glob("*"))) == 1
    # one state (not sent twice)
    assert len(list(expected_dataset.joinpath("_dlt_pipeline_state").glob("*"))) == 1

    fs_client = pipeline._fs_client()
    # all path formats we use must lead to test storage root relative to tests
    expect_path_fragment = str(
        pathlib.Path(get_test_storage_root()).joinpath(dataset_name).resolve()
    )
    expect_path_fragment = expect_path_fragment[
        expect_path_fragment.index(get_test_storage_root()) :
    ]
    # TODO: restore on windows
    assert str(pathlib.Path(get_test_storage_root()).joinpath(dataset_name).resolve()).endswith(
        expect_path_fragment
    )
    # same for client
    assert len(fs_client.list_table_files("numbers")) == 1
    assert len(fs_client.list_table_files("_dlt_loads")) == 2
    assert len(fs_client.list_table_files("_dlt_version")) == 1
    assert len(fs_client.list_table_files("_dlt_pipeline_state")) == 1


def test_filesystem_in_pipeline_dir() -> None:
    pipeline = dlt.pipeline("test_filesystem_in_pipeline_dir", destination=filesystem(":pipeline:"))
    pipeline.run([1, 2, 3], table_name="digits")
    assert os.path.isdir(os.path.join(pipeline.working_dir, "test_filesystem_in_pipeline_dir"))


@pytest.mark.parametrize("truncate", (True, False))
def test_staging_dataset_truncate(truncate) -> None:
    dlt.config["truncate_staging_dataset"] = truncate

    @dlt.resource(write_disposition="merge", merge_key="id")
    def test_data():
        yield [{"field": 1, "id": 1}, {"field": 2, "id": 2}, {"field": 3, "id": 3}]

    pipeline = dlt.pipeline(
        pipeline_name="test_staging_cleared",
        destination="duckdb",
        dev_mode=True,
    )

    info = pipeline.run(test_data, table_name="staging_cleared")
    assert_load_info(info)

    with pipeline.sql_client() as client:
        with client.execute_query(
            f"SELECT * FROM {pipeline.dataset_name}_staging.staging_cleared"
        ) as cur:
            if truncate:
                assert len(cur.fetchall()) == 0
            else:
                assert len(cur.fetchall()) == 3

        with client.execute_query(f"SELECT * FROM {pipeline.dataset_name}.staging_cleared") as cur:
            assert len(cur.fetchall()) == 3


@pytest.mark.parametrize("truncate", (True, False), ids=("truncate", "keep"))
def test_staging_merge_tables_truncate_before_load(truncate: bool) -> None:
    dlt.config["truncate_staging_merge_tables_before_load"] = truncate
    # replace loads through the staging dataset as well
    os.environ["DESTINATION__REPLACE_STRATEGY"] = "insert-from-staging"

    @dlt.resource(write_disposition="merge", primary_key="id")
    def merged(ids: List[int]):
        yield [{"field": i, "id": i} for i in ids]

    @dlt.resource(write_disposition="replace")
    def replaced(ids: List[int]):
        yield [{"id": i} for i in ids]

    pipeline = dlt.pipeline(
        pipeline_name="test_staging_kept",
        destination="duckdb",
        dev_mode=True,
    )
    assert_load_info(pipeline.run([merged([1, 2, 3]), replaced([1, 2, 3])]))
    assert_load_info(pipeline.run([merged([4, 5]), replaced([4, 5])]))

    def ids_in(table_name: str, staging: bool = False) -> List[int]:
        dataset_name = pipeline.dataset_name + ("_staging" if staging else "")
        with pipeline.sql_client() as client:
            rows = client.execute_sql(f"SELECT id FROM {dataset_name}.{table_name} ORDER BY id")
        return [r[0] for r in rows]

    # without truncation, the merge staging table keeps the records of the first load
    assert ids_in("merged", staging=True) == ([4, 5] if truncate else [1, 2, 3, 4, 5])
    assert ids_in("merged") == [1, 2, 3, 4, 5]
    # replace copies the whole staging table, so dlt truncates it regardless of the setting
    assert ids_in("replaced", staging=True) == [4, 5]
    assert ids_in("replaced") == [4, 5]


@pytest.mark.parametrize("truncate", (True, False), ids=("truncate", "keep"))
def test_staging_dataset_not_created_without_staging_tables(truncate: bool) -> None:
    dlt.config["truncate_staging_merge_tables_before_load"] = truncate

    @dlt.resource(write_disposition="append")
    def appended(ids: List[int]):
        yield [{"id": i} for i in ids]

    pipeline = dlt.pipeline(pipeline_name="test_no_staging", destination="duckdb", dev_mode=True)
    assert_load_info(pipeline.run(appended([1, 2])))
    assert_load_info(pipeline.run(appended([3])))

    with pipeline.sql_client() as client:
        assert client.has_dataset()
        with client.with_staging_dataset():
            assert not client.has_dataset()


def test_merge_extra_placeholder_function_error() -> None:
    @dlt.resource(
        name="events",
        write_disposition={
            "disposition": "merge",
            "strategy": "delete-insert",
            "destination_scope": "day = {day}",
            "extra_placeholders": {
                "day": lambda resource, table_name: resource.explicit_args["day"]
            },
        },
    )
    def events():
        yield {"id": 1}

    pipeline = dlt.pipeline(pipeline_name="merge_placeholders_" + uniq_id(), destination="duckdb")
    with pytest.raises(PipelineStepFailed) as py_ex:
        pipeline.extract(events())
    assert py_ex.value.step == "extract"
    ex = py_ex.value.__cause__
    assert isinstance(ex, ExtraPlaceholderError)
    assert (ex.resource_name, ex.table_name, ex.placeholder) == ("events", "events", "day")
    assert isinstance(ex.__cause__, KeyError)
    # the trace keeps the name of the lambda that never returned a value
    assert_trace_restored(pipeline)


def test_change_naming_convention_name_collision() -> None:
    duck_ = dlt.destinations.duckdb(naming_convention="duck_case", recommended_file_size=120000)
    caps = duck_.capabilities()
    assert caps.naming_convention == "duck_case"
    assert caps.recommended_file_size == 120000

    # use duck case to load data into duckdb so casing and emoji are preserved
    pipeline = dlt.pipeline("test_change_naming_convention_name_collision", destination=duck_)
    info = pipeline.run(
        airtable_emojis().with_resources("📆 Schedule", "🦚Peacock", "🦚WidePeacock")
    )
    assert_load_info(info)
    # make sure that emojis got in
    assert "🦚Peacock" in pipeline.default_schema.tables
    assert "🔑id" in pipeline.default_schema.tables["🦚Peacock"]["columns"]
    assert load_table_counts(pipeline) == {
        "📆 Schedule": 3,
        "🦚Peacock": 1,
        "🦚WidePeacock": 1,
        "🦚Peacock__peacock": 3,
        "🦚WidePeacock__Peacock": 3,
    }
    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT 🔑id FROM 🦚Peacock")
        # 🔑id value is 1
        assert rows[0][0] == 1

    # change naming convention and run pipeline again so we generate name clashes
    os.environ["SOURCES__AIRTABLE_EMOJIS__SCHEMA__NAMING"] = "sql_ci_v1"
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(airtable_emojis().with_resources("📆 Schedule", "🦚Peacock", "🦚WidePeacock"))
    # see conflicts early
    assert pip_ex.value.step == "extract"
    assert isinstance(pip_ex.value.__cause__, TableIdentifiersFrozen)

    # all good if we drop tables
    info = pipeline.run(
        airtable_emojis().with_resources("📆 Schedule", "🦚Peacock", "🦚WidePeacock"),
        refresh="drop_resources",
    )
    assert_load_info(info)
    # case insensitive normalization
    assert load_table_counts(pipeline) == {
        "_schedule": 3,
        "_peacock": 1,
        "_widepeacock": 1,
        "_peacock__peacock": 3,
        "_widepeacock__peacock": 3,
    }


def test_change_to_more_lax_naming_convention_name_collision() -> None:
    # use snake_case which is strict and then change to duck_case which accepts snake_case names without any changes
    # still we want to detect collisions
    pipeline = dlt.pipeline(
        "test_change_to_more_lax_naming_convention_name_collision", destination="duckdb"
    )
    info = pipeline.run(
        airtable_emojis().with_resources("📆 Schedule", "🦚Peacock", "🦚WidePeacock")
    )
    assert_load_info(info)
    assert "_peacock" in pipeline.default_schema.tables

    # use duck case to load data into duckdb so casing and emoji are preserved
    duck_ = dlt.destinations.duckdb(naming_convention="duck_case")

    # changing destination to one with a separate naming convention raises immediately
    with pytest.raises(TableIdentifiersFrozen):
        pipeline.run(
            airtable_emojis().with_resources("📆 Schedule", "🦚Peacock", "🦚WidePeacock"),
            destination=duck_,
        )

    # refresh on the source level will work
    info = pipeline.run(
        airtable_emojis().with_resources("📆 Schedule", "🦚Peacock", "🦚WidePeacock"),
        destination=duck_,
        refresh="drop_sources",
    )
    assert_load_info(info)
    # make sure that emojis got in
    assert "🦚Peacock" in pipeline.default_schema.tables


def test_change_naming_convention_column_collision() -> None:
    duck_ = dlt.destinations.duckdb(naming_convention="duck_case")

    data = {"Col": "A"}
    pipeline = dlt.pipeline("test_change_naming_convention_column_collision", destination=duck_)
    info = pipeline.run([data], table_name="data")
    assert_load_info(info)

    os.environ["SCHEMA__NAMING"] = "sql_ci_v1"
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run([data], table_name="data")
    assert isinstance(pip_ex.value.__cause__, TableIdentifiersFrozen)


def test_import_jsonl_file() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="test_jsonl_import",
        destination="duckdb",
        dev_mode=True,
    )
    columns: List[TColumnSchema] = [
        {"name": "id", "data_type": "bigint", "nullable": False},
        {"name": "name", "data_type": "text"},
        {"name": "description", "data_type": "text"},
        {"name": "ordered_at", "data_type": "date"},
        {"name": "price", "data_type": "decimal"},
    ]
    import_file = "tests/load/cases/loading/header.jsonl"
    info = pipeline.run(
        [dlt.mark.with_file_import(import_file, "jsonl", 2)],
        table_name="no_header",
        loader_file_format="jsonl",
        columns=columns,
    )
    print(info)
    assert_imported_file(pipeline, "no_header", columns, 2)

    # use hints to infer
    hints = dlt.mark.make_hints(columns=columns)
    pipeline.run(
        [dlt.mark.with_file_import(import_file, "jsonl", 2, hints=hints)],
        table_name="no_header_2",
    )
    assert_imported_file(pipeline, "no_header_2", columns, 2, expects_state=False)


def test_import_file_without_sniff_schema() -> None:
    os.environ["RAISE_ON_FAILED_JOBS"] = "false"

    pipeline = dlt.pipeline(
        pipeline_name="test_jsonl_import",
        destination="duckdb",
        dev_mode=True,
    )

    # table will not be found which is terminal exception
    import_file = "tests/load/cases/loading/header.jsonl"
    info = pipeline.run(
        [dlt.mark.with_file_import(import_file, "jsonl", 2)],
        table_name="no_header",
    )
    assert info.has_failed_jobs
    print(info)


def test_import_non_existing_file() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="test_jsonl_import",
        destination="duckdb",
        dev_mode=True,
    )
    # this file does not exist
    import_file = "tests/load/cases/loading/X_header.jsonl"
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(
            [dlt.mark.with_file_import(import_file, "jsonl", 2)],
            table_name="no_header",
        )
    inner_ex = pip_ex.value.__cause__
    assert isinstance(inner_ex, FileImportNotFound)
    assert inner_ex.import_file_path == import_file


def test_import_unsupported_file_format() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="test_jsonl_import",
        destination="duckdb",
        dev_mode=True,
    )
    # this file does not exist
    import_file = "tests/load/cases/loading/csv_no_header.csv"
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(
            [dlt.mark.with_file_import(import_file, "csv", 2)],
            table_name="no_header",
        )
    inner_ex = pip_ex.value.__cause__
    assert isinstance(inner_ex, NormalizeJobFailed)
    assert isinstance(inner_ex.__cause__, SpecLookupFailed)


def test_import_unknown_file_format() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="test_jsonl_import",
        destination="duckdb",
        dev_mode=True,
    )
    # this file does not exist
    import_file = "tests/load/cases/loading/csv_no_header.csv"
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(
            [dlt.mark.with_file_import(import_file, "unknown", 2)],  # type: ignore[arg-type]
            table_name="no_header",
        )
    inner_ex = pip_ex.value.__cause__
    assert isinstance(inner_ex, NormalizeJobFailed)
    # can't figure format from extension
    assert isinstance(inner_ex.__cause__, ValueError)


def test_run_file_format_sets_table_schema() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="test_run_file_format_sets_table_schema",
        destination="duckdb",
        dev_mode=True,
    )

    @dlt.resource(file_format="jsonl")
    def _data():
        yield [1, 2, 3]

    pipeline.run(_data(), loader_file_format="insert_values")
    assert pipeline.default_schema.get_table("_data")["file_format"] == "insert_values"

    pipeline.extract(_data().with_name("data_"), loader_file_format="insert_values")
    assert pipeline.default_schema.get_table("datax")["file_format"] == "insert_values"

    pipeline.extract(_data().with_name("_data_"))
    assert pipeline.default_schema.get_table("_datax")["file_format"] == "jsonl"


@pytest.mark.parametrize(
    "use_single_dataset",
    [True, False],
    ids=["single_dataset", "multi_dataset"],
)
def test_resource_transformer_standalone(use_single_dataset: bool) -> None:
    # requires that standalone resources are executes in a single source
    page = 1

    @dlt.resource(name="pages")
    def gen_pages():
        nonlocal page
        while True:
            yield {"page": page}
            if page == 10:
                return
            page += 1

    @dlt.transformer(name="subpages")
    def get_subpages(page_item):
        yield from [
            {
                "page": page_item["page"],
                "subpage": subpage,
            }
            for subpage in range(1, 11)
        ]

    pipeline = dlt.pipeline("test_resource_transformer_standalone", destination="duckdb")
    pipeline.config.use_single_dataset = use_single_dataset
    # here we must combine resources and transformers using the same instance
    info = pipeline.run([gen_pages, gen_pages | get_subpages])
    assert_load_info(info, 1)
    # this works because we extract transformer and resource above in a single source so dlt optimizes
    # dag and extracts gen_pages only once.
    assert load_table_counts(pipeline) == {"subpages": 100, "pages": 10}

    # for two separate sources we have the following
    page = 1
    schema = Schema("test")
    info = pipeline.run(
        [DltSource(schema, "", [gen_pages]), DltSource(schema, "", [gen_pages | get_subpages])],
        dataset_name="new_dataset",
    )
    if use_single_dataset:
        assert_load_info(info, 1)
        # ten subpages because only 1 page is extracted in the second source (see gen_pages exit condition)
        assert load_table_counts(pipeline) == {"subpages": 10, "pages": 10}
    else:
        # the main dataset gets a package with the state that names the new schema
        assert_load_info(info, 2)
        with pipeline.sql_client() as sql_client:
            with sql_client.execute_query("SELECT * FROM new_dataset_test.pages") as curr:
                assert len(curr.fetchall()) == 10

            with sql_client.execute_query("SELECT * FROM new_dataset_test.subpages") as curr:
                assert len(curr.fetchall()) == 10


def test_resources_same_name_in_single_source() -> None:
    source_ids: List[int] = []

    @dlt.resource(name="pages")
    def gen_pages():
        page = 0
        # also store id of current source instance
        source_ids.append(id(dlt.current.source()))
        while True:
            yield {"page": page}
            if page == 10:
                return
            page += 1

    pipeline = dlt.pipeline("test_resources_same_name_in_single_source", destination="duckdb")
    info = pipeline.run([gen_pages(), gen_pages()])
    assert_load_info(info)
    # two separate sources
    assert len(set(source_ids)) == 2

    # check against different names
    source_ids.clear()
    info = pipeline.run([gen_pages().with_name("page_1"), gen_pages().with_name("page_2")])
    assert_load_info(info)
    # one source
    assert len(set(source_ids)) == 1


def test_static_staging_dataset() -> None:
    # share database and staging dataset
    duckdb_ = dlt.destinations.duckdb(
        "test_static_staging_dataset.db", staging_dataset_name_layout="_dlt_staging"
    )

    pipeline_1 = dlt.pipeline("test_static_staging_dataset_1", destination=duckdb_, dev_mode=True)
    pipeline_2 = dlt.pipeline("test_static_staging_dataset_2", destination=duckdb_, dev_mode=True)
    # staging append (without primary key)
    info = pipeline_1.run([1, 2, 3], table_name="digits", write_disposition="merge")
    assert_load_info(info)
    info = pipeline_2.run(["a", "b", "c", "d"], table_name="letters", write_disposition="merge")
    assert_load_info(info)
    with pipeline_1.sql_client() as client:
        with client.with_alternative_dataset_name("_dlt_staging"):
            assert client.has_dataset()
            schemas = client.execute_sql("SELECT schema_name FROM _dlt_staging._dlt_version")
            assert {s[0] for s in schemas} == {
                "test_static_staging_dataset_1",
                "test_static_staging_dataset_2",
            }

    assert_table_counts(pipeline_1, {"digits": 3})
    assert_table_counts(pipeline_2, {"letters": 4})


def test_underscore_tables_and_columns() -> None:
    pipeline = dlt.pipeline("test_underscore_tables_and_columns", destination="duckdb")

    @dlt.resource
    def ids(_id=dlt.sources.incremental("_id", initial_value=2)):
        yield from [{"_id": i, "value": l} for i, l in zip([1, 2, 3], ["A", "B", "C"])]

    info = pipeline.run(ids, table_name="_ids")
    assert_load_info(info)
    print(pipeline.default_schema.to_pretty_yaml())
    assert pipeline.last_trace.last_normalize_info.row_counts["_ids"] == 2


def test_dlt_columns_nested_table_collisions() -> None:
    # we generate all identifiers in upper case to test for a bug where dlt columns for nested tables were hardcoded to
    # small caps. they got normalized to upper case after the first run and then added again as small caps
    # generating duplicate columns and raising collision exception as duckdb is ci destination
    duck = duckdb(naming_convention="tests.common.cases.normalizers.sql_upper")
    pipeline = dlt.pipeline("test_dlt_columns_child_table_collisions", destination=duck)
    customers = [
        {"id": 1, "name": "dave", "orders": [1, 2, 3]},
    ]
    assert_load_info(pipeline.run(customers, table_name="CUSTOMERS"))
    # this one would fail without bugfix
    assert_load_info(pipeline.run(customers, table_name="CUSTOMERS"))


def test_access_pipeline_in_resource() -> None:
    pipeline = dlt.pipeline("test_access_pipeline_in_resource", destination="duckdb")

    @dlt.resource(name="user_comments")
    def comments(user_id: str):
        current_pipeline = dlt.current.pipeline()
        # find last comment id for given user_id by looking in destination
        max_id: int = 0
        # on first pipeline run, user_comments table does not yet exist so do not check at all
        # alternatively catch DatabaseUndefinedRelation which is raised when unknown table is selected
        if not current_pipeline.first_run:
            with current_pipeline.sql_client() as client:
                # we may get last user comment or None which we replace with 0
                max_id = (
                    client.execute_sql(
                        "SELECT MAX(_id) FROM user_comments WHERE user_id=?", user_id
                    )[0][0]
                    or 0
                )
        # use max_id to filter our results
        yield from [
            {"_id": i, "value": l, "user_id": user_id}
            for i, l in zip([1, 2, 3], ["A", "B", "C"])
            if i > max_id
        ]

    info = pipeline.run(comments("USER_A"))
    assert_load_info(info)
    assert pipeline.last_trace.last_normalize_info.row_counts["user_comments"] == 3
    info = pipeline.run(comments("USER_A"))
    # no more data for USER_A
    assert_load_info(info, 0)
    info = pipeline.run(comments("USER_B"))
    assert_load_info(info)
    assert pipeline.last_trace.last_normalize_info.row_counts["user_comments"] == 3


def test_exceed_job_file_name_length() -> None:
    # use very long table name both for parent and for a child
    data = {
        "id": 1,
        "child use very long table name both for parent and for a child use very long table name both for parent and for a child use very long table name both for parent and for a child use very long table name both for parent and for a child use very long table name both for parent and for a child": [
            1,
            2,
            3,
        ],
        "col use very long table name both for parent and for a child use very long table name both for parent and for a child use very long table name both for parent and for a child use very long table name both for parent and for a child use very long table name both for parent and for a child": (
            "data"
        ),
    }

    table_name = (
        "parent use very long table name both for parent and for a child use very long table name"
        " both for parent and for a child use very long table name both for parent and for a child"
        " use very long table name both for parent and for a child use very long table name both"
        " for parent and for a child use very long table name both for parent and for a child "
    )

    pipeline = dlt.pipeline(
        pipeline_name="test_exceed_job_file_name_length",
        destination="duckdb",
    )
    # path too long
    with pytest.raises(PipelineStepFailed) as os_err:
        pipeline.run([data], table_name=table_name)
    assert isinstance(os_err.value.__cause__, OSError)

    # fit into 255 + 1
    suffix_len = len(".b61d3af76c.0.insert-values.gz")
    pipeline = dlt.pipeline(
        pipeline_name="test_exceed_job_file_name_length",
        destination=duckdb(
            max_identifier_length=255 - suffix_len + 1,
        ),
    )
    # path too long
    with pytest.raises(PipelineStepFailed):
        pipeline.run([data], table_name=table_name)

    pipeline = dlt.pipeline(
        pipeline_name="test_exceed_job_file_name_length",
        destination=duckdb(
            max_identifier_length=255 - suffix_len,
        ),
    )
    pipeline.run([data], table_name=table_name)


def assert_imported_file(
    pipeline: Pipeline,
    table_name: str,
    columns: List[TColumnSchema],
    expected_rows: int,
    expects_state: bool = True,
) -> None:
    assert_only_table_columns(pipeline, table_name, [col["name"] for col in columns])
    rows = load_tables_to_dicts(pipeline, table_name)
    assert len(rows[table_name]) == expected_rows
    # we should have twp files loaded
    jobs = pipeline.last_trace.last_load_info.load_packages[0].jobs["completed_jobs"]
    job_extensions = []
    for job in jobs:
        parsed_file = ParsedLoadJobFileName.parse(job.job_file_info.file_name())
        ext = (
            f".{parsed_file.file_format}.gz"
            if parsed_file.is_compressed
            else f".{parsed_file.file_format}"
        )
        job_extensions.append(ext)
    assert ".jsonl" in job_extensions
    if expects_state:
        assert ".insert_values.gz" in job_extensions
    # check extract trace if jsonl is really there
    extract_info = pipeline.last_trace.last_extract_info
    jobs = extract_info.load_packages[0].jobs["new_jobs"]
    # find jsonl job
    jsonl_job = next(job for job in jobs if job.job_file_info.table_name == table_name)
    assert jsonl_job.job_file_info.file_format == "jsonl"
    # find metrics for table
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["table_metrics"][table_name].items_count
        == expected_rows
    )


def test_duckdb_column_invalid_timestamp() -> None:
    # DuckDB does not have timestamps with timezone and precision, will default to timezone
    @dlt.resource(
        columns={"event_tstamp": {"data_type": "timestamp", "timezone": True, "precision": 3}},
        primary_key="event_id",
    )
    def events():
        yield [{"event_id": 1, "event_tstamp": "2024-07-30T10:00:00.123+00:00"}]

    pipeline = dlt.pipeline(destination="duckdb")
    pipeline.run(events())


def test_push_table_with_upfront_schema() -> None:
    # infer schema
    pipeline = dlt.pipeline(pipeline_name="push_table_infer_pipeline", destination="duckdb")
    info = pipeline.run(_get_shuffled_events())
    assert_load_info(info)

    # get resource as table
    data = list(_get_shuffled_events())

    # save into other pipeline
    infer_hash = pipeline.default_schema.version_hash
    copy_pipeline = dlt.pipeline(pipeline_name="push_table_copy_pipeline", destination="duckdb")
    info = copy_pipeline.run(
        data, table_name="_get_shuffled_events", schema=pipeline.default_schema
    )
    copy_schema = copy_pipeline.default_schema
    # make sure that schema hash didn't change - we didn't change anything in the data
    assert copy_pipeline.default_schema.version_hash == infer_hash
    copy_pipeline = dlt.pipeline(pipeline_name="push_table_copy_pipeline", destination="duckdb")
    info = copy_pipeline.run(data, table_name="_get_shuffled_events", schema=copy_schema)
    assert copy_pipeline.default_schema.version_hash == infer_hash
    copy_schema = copy_pipeline.default_schema

    # another table
    copy_pipeline = dlt.pipeline(pipeline_name="push_table_copy_pipeline", destination="duckdb")
    info = copy_pipeline.run(data, table_name="events", schema=copy_schema)
    assert copy_pipeline.default_schema.version_hash != infer_hash


def test_pipeline_with_sources_sharing_schema() -> None:
    schema = Schema("shared")

    @dlt.source(schema=schema, max_table_nesting=1)
    def source_1():
        @dlt.resource(primary_key="user_id")
        def gen1():
            dlt.current.source_state()["source_1"] = True
            dlt.current.resource_state()["source_1"] = True
            yield {"id": "Y", "user_id": "user_y"}

        @dlt.resource(columns={"value": {"data_type": "bool"}})
        def conflict():
            yield True

        return gen1, conflict

    @dlt.source(schema=schema, max_table_nesting=2)
    def source_2():
        @dlt.resource(primary_key="id")
        def gen1():
            dlt.current.source_state()["source_2"] = True
            dlt.current.resource_state()["source_2"] = True
            yield {"id": "X", "user_id": "user_X"}

        def gen2():
            yield from "CDE"

        @dlt.resource(columns={"value": {"data_type": "text"}}, selected=False)
        def conflict():
            yield "indeed"

        return gen2, gen1, conflict

    # all selected tables with hints should be there
    discover_1 = source_1().discover_schema()
    assert "gen1" in discover_1.tables
    assert discover_1.tables["gen1"]["columns"]["user_id"]["primary_key"] is True
    assert "data_type" not in discover_1.tables["gen1"]["columns"]["user_id"]
    assert "conflict" in discover_1.tables
    assert discover_1.tables["conflict"]["columns"]["value"]["data_type"] == "bool"

    discover_2 = source_2().discover_schema()
    assert "gen1" in discover_2.tables
    assert "gen2" in discover_2.tables
    # conflict deselected
    assert "conflict" not in discover_2.tables

    p = dlt.pipeline(pipeline_name="multi", destination="duckdb", dev_mode=True)
    p.extract([source_1(), source_2()])
    default_schema = p.default_schema
    gen1_table = default_schema.tables["gen1"]
    assert "user_id" in gen1_table["columns"]
    assert "id" in gen1_table["columns"]
    assert "conflict" in default_schema.tables
    assert "gen2" in default_schema.tables
    p.normalize()
    assert "gen2" in default_schema.tables
    assert default_schema.tables["conflict"]["columns"]["value"]["data_type"] == "bool"
    p.load()
    table_names = [t["name"] for t in default_schema.data_tables()]
    counts = load_table_counts(p, *table_names)
    assert counts == {"gen1": 2, "gen2": 3, "conflict": 1}
    # both sources share the same state
    assert p.state["sources"] == {
        "shared": {
            "source_1": True,
            "resources": {"gen1": {"source_1": True, "source_2": True}},
            "source_2": True,
        }
    }

    # same pipeline but enable conflict
    p.extract([source_2().with_resources("conflict")])
    p.normalize()
    assert default_schema.tables["conflict"]["columns"]["value"]["data_type"] == "text"
    with pytest.raises(PipelineStepFailed):
        # will generate failed job on type that does not match
        p.load()
    counts = load_table_counts(p, "conflict")
    assert counts == {"conflict": 1}

    # alter table in duckdb
    with p.sql_client() as client:
        client.execute_sql("ALTER TABLE conflict ALTER value TYPE VARCHAR;")
    p.run([source_2().with_resources("conflict")])
    counts = load_table_counts(p, "conflict")
    assert counts == {"conflict": 2}


def test_many_pipelines_single_dataset() -> None:
    schema = Schema("shared")

    @dlt.source(schema=schema, max_table_nesting=1)
    def source_1():
        @dlt.resource(primary_key="user_id")
        def gen1():
            dlt.current.source_state()["source_1"] = True
            dlt.current.resource_state()["source_1"] = True
            yield {"id": "Y", "user_id": "user_y"}

        return gen1

    @dlt.source(schema=schema, max_table_nesting=2)
    def source_2():
        @dlt.resource(primary_key="id")
        def gen1():
            dlt.current.source_state()["source_2"] = True
            dlt.current.resource_state()["source_2"] = True
            yield {"id": "X", "user_id": "user_X"}

        def gen2():
            yield from "CDE"

        return gen2, gen1

    # load source_1 to common dataset
    p = dlt.pipeline(
        pipeline_name="source_1_pipeline", destination="duckdb", dataset_name="shared_dataset"
    )
    p.run(source_1(), credentials="duckdb:///test_quack.duckdb")
    counts = load_table_counts(p, *p.default_schema.tables.keys())
    assert counts.items() >= {"gen1": 1, "_dlt_pipeline_state": 1, "_dlt_loads": 1}.items()
    p._wipe_working_folder()
    p.deactivate()

    p = dlt.pipeline(
        pipeline_name="source_2_pipeline", destination="duckdb", dataset_name="shared_dataset"
    )
    p.run(source_2(), credentials="duckdb:///test_quack.duckdb")
    # table_names = [t["name"] for t in p.default_schema.data_tables()]
    counts = load_table_counts(p, *p.default_schema.tables.keys())
    # gen1: one record comes from source_1, 1 record from source_2
    assert counts.items() >= {"gen1": 2, "_dlt_pipeline_state": 2, "_dlt_loads": 2}.items()
    # assert counts == {'gen1': 2, 'gen2': 3}
    p._wipe_working_folder()
    p.deactivate()

    # restore from destination, check state
    p = dlt.pipeline(
        pipeline_name="source_1_pipeline",
        destination=dlt.destinations.duckdb(credentials="duckdb:///test_quack.duckdb"),
        dataset_name="shared_dataset",
    )
    p.sync_destination()
    # we have our separate state
    assert p.state["sources"]["shared"] == {
        "source_1": True,
        "resources": {"gen1": {"source_1": True}},
    }
    # but the schema was common so we have the earliest one
    assert "gen2" in p.default_schema.tables
    p._wipe_working_folder()
    p.deactivate()

    p = dlt.pipeline(
        pipeline_name="source_2_pipeline",
        destination=dlt.destinations.duckdb(credentials="duckdb:///test_quack.duckdb"),
        dataset_name="shared_dataset",
    )
    p.sync_destination()
    # we have our separate state
    assert p.state["sources"]["shared"] == {
        "source_2": True,
        "resources": {"gen1": {"source_2": True}},
    }


def test_nested_hints_file_format() -> None:
    @dlt.resource(nested_hints={"list": {"file_format": "csv"}})
    def nested_data():
        yield [{"id": 1, "list": [1, 2, 3]}]

    p = dlt.pipeline(
        pipeline_name="test_nested_hints_file_format",
        destination=dlt.destinations.filesystem(get_test_storage_root()),
        dataset_name="local",
    )
    p.extract(nested_data())
    # file_format is set
    assert p.default_schema.tables["nested_data__list"]["file_format"] == "csv"
    # TODO: has no effect (we have single item storage per root table)
    normalize_info = p.normalize()
    load_id = normalize_info.loads_ids[0]
    norm_metrics = normalize_info.metrics[load_id][0]
    for file_name, _ in norm_metrics["job_metrics"].items():
        # always jsonl
        assert file_name.endswith("jsonl.gz")


NESTED_DISPOSITION_MISMATCHES = [
    (root, nested)
    for root in ("append", "replace", "merge")
    for nested in ("append", "replace", "merge")
    if root != nested
]


@pytest.mark.parametrize(
    "root_disposition,nested_disposition",
    NESTED_DISPOSITION_MISMATCHES,
    ids=[f"{root}-root-{nested}-nested" for root, nested in NESTED_DISPOSITION_MISMATCHES],
)
def test_nested_hints_write_disposition_differs_from_root(
    root_disposition: TWriteDisposition, nested_disposition: TWriteDisposition
) -> None:
    @dlt.resource(
        nested_hints={"list": dlt.mark.make_nested_hints(write_disposition=nested_disposition)},
        write_disposition=root_disposition,
        primary_key="id",
    )
    def nested_data():
        yield [{"id": 1, "list": [1, 2, 3]}]

    p = dlt.pipeline(
        pipeline_name="nested_hints_wd_" + uniq_id(),
        destination="duckdb",
        dataset_name="local",
    )
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(nested_data())
    assert py_ex.value.step == "extract"
    assert isinstance(py_ex.value.__context__, InconsistentTableTemplate)


def test_nested_hints_write_disposition_differs_from_dynamic_root() -> None:
    # dlt compares a dynamic root disposition when it loads
    @dlt.resource(
        nested_hints={"list": dlt.mark.make_nested_hints(write_disposition="merge")},
        table_name=lambda item: "nested_data",
        write_disposition=lambda item: "replace",
        primary_key="id",
    )
    def nested_data():
        yield [{"id": 1, "list": [1, 2, 3]}]

    p = dlt.pipeline(
        pipeline_name="nested_hints_wd_" + uniq_id(),
        destination="duckdb",
        dataset_name="local",
    )
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.run(nested_data())
    assert py_ex.value.step == "load"
    assert isinstance(py_ex.value.__context__, SchemaCorruptedException)


def test_nested_hints_write_disposition_replace_replace() -> None:
    # if nested hints have the same write disposition as root - all is good
    @dlt.resource(
        nested_hints={"list": dlt.mark.make_nested_hints(write_disposition="replace")},
        write_disposition="replace",
    )
    def nested_data():
        yield [{"id": 1, "list": [1, 2, 3]}]

    p = dlt.pipeline(
        pipeline_name="test_nested_hints_write_disposition_replace_replace",
        destination="duckdb",
        dataset_name="local",
    )
    load_info = p.run(nested_data())
    assert_load_info(load_info)
    load_info = p.run(nested_data())
    assert_load_info(load_info)
    # nested_data 1 record (append), nested_data__list 3 records (replace - overwrite)
    assert p.dataset().row_counts().fetchall() == [("nested_data", 1), ("nested_data__list", 3)]


def test_nested_hints_in_variants() -> None:
    # we create table schemas at runtime via table variants, all names are not normalized
    data = [
        {"Event": "issue", "DataBlob": [{"ID": 1, "Name": "first", "Date": "2024-01-01"}]},
        {"Event": "purchase", "DataBlob": [{"PID": "20-1", "Name": "first", "Value": "28.34"}]},
    ]

    @dlt.resource
    def nested_events():
        # create two table variants
        yield dlt.mark.with_hints(
            data[0],
            dlt.mark.make_hints(
                "IssuesTable",
                nested_hints={
                    "DataBlob": dlt.mark.make_nested_hints(
                        columns=[{"name": "Date", "data_type": "date"}]
                    )
                },
            ),
            create_table_variant=True,
        )
        yield dlt.mark.with_hints(
            data[1],
            dlt.mark.make_hints(
                "PurchasesTable",
                nested_hints={
                    "DataBlob": dlt.mark.make_nested_hints(
                        columns=[{"name": "Value", "data_type": "decimal"}]
                    )
                },
            ),
            create_table_variant=True,
        )

    p = dlt.pipeline(
        pipeline_name="test_nested_hints_in_variants", destination="duckdb", dataset_name="local"
    )
    r_ = nested_events()
    load_info = p.run(r_)
    assert_load_info(load_info)
    # we have variants stored in the resource (before name normalization)
    assert r_._hints_variants == {
        "IssuesTable": {
            "columns": {},
            "write_disposition": "append",
            "table_name": "IssuesTable",
            "nested_hints": {
                "DataBlob": {
                    "columns": {"Date": {"name": "Date", "data_type": "date"}},
                    "original_columns": [{"name": "Date", "data_type": "date"}],
                }
            },
        },
        "PurchasesTable": {
            "columns": {},
            "write_disposition": "append",
            "table_name": "PurchasesTable",
            "nested_hints": {
                "DataBlob": {
                    "columns": {"Value": {"name": "Value", "data_type": "decimal"}},
                    "original_columns": [{"name": "Value", "data_type": "decimal"}],
                }
            },
        },
    }
    # check table schemas
    assert "issues_table" in p.default_schema.tables
    assert "purchases_table" in p.default_schema.tables
    issues_table__data_blob = p.default_schema.tables["issues_table__data_blob"]
    assert issues_table__data_blob["columns"]["date"]["data_type"] == "date"
    assert "write_disposition" not in issues_table__data_blob

    purchases_table__data_blob = p.default_schema.tables["purchases_table__data_blob"]
    assert purchases_table__data_blob["columns"]["value"]["data_type"] == "decimal"

    # make sure that _load_id was generated
    assert "_dlt_load_id" not in issues_table__data_blob["columns"]
    assert "_dlt_load_id" not in purchases_table__data_blob["columns"]
    assert "_dlt_load_id" in p.default_schema.tables["issues_table"]["columns"]
    assert "_dlt_load_id" in p.default_schema.tables["purchases_table"]["columns"]


def test_nested_hints_primary_key() -> None:
    @dlt.resource(
        primary_key="id",
        write_disposition="merge",
        nested_hints={
            "purchases": dlt.mark.make_nested_hints(
                # column hint is optional - makes sure that customer_id is a first column in the table
                columns=[{"name": "customer_id", "data_type": "bigint"}],
                primary_key=["customer_id", "id"],
                write_disposition="merge",
                references=[
                    {
                        "referenced_table": "customers",
                        "columns": ["customer_id"],
                        "referenced_columns": ["id"],
                    }
                ],
            )
        },
    )
    def customers():
        """Load customer data from a simple python list."""
        yield [
            {
                "id": 1,
                "name": "simon",
                "city": "berlin",
                "purchases": [{"id": 1, "name": "apple", "price": Decimal("1.50")}],
            },
            {
                "id": 2,
                "name": "violet",
                "city": "london",
                "purchases": [{"id": 1, "name": "banana", "price": Decimal("1.70")}],
            },
            {
                "id": 3,
                "name": "tammo",
                "city": "new york",
                "purchases": [{"id": 1, "name": "pear", "price": Decimal("2.50")}],
            },
        ]

    def _pushdown_customer_id(row):
        id_ = row["id"]
        for purchase in row["purchases"]:
            purchase["customer_id"] = id_
        return row

    p = dlt.pipeline(
        pipeline_name="test_nested_hints_primary_key", destination="duckdb", dataset_name="local"
    )
    load_info = p.run(customers().add_map(_pushdown_customer_id))
    assert_load_info(load_info)
    customers__purchases = p.default_schema.tables["customers__purchases"]
    # primary_key controls order of the columns
    assert list(customers__purchases["columns"].keys())[:2] == ["customer_id", "id"]
    # check if primary key set
    assert customers__purchases["columns"]["customer_id"]["primary_key"] is True
    assert customers__purchases["columns"]["id"]["primary_key"] is True
    # make sure that _load_id was generated
    assert "_dlt_load_id" in customers__purchases["columns"]
    assert "_dlt_load_id" in p.default_schema.tables["customers"]["columns"]
    # check counts
    row_count = p.dataset().row_counts().fetchall()
    assert row_count == [("customers", 3), ("customers__purchases", 3)]
    # load again, merge should overwrite rows
    load_info = p.run(customers().add_map(_pushdown_customer_id))
    assert p.dataset().row_counts().fetchall() == row_count


def test_merge_without_root_key() -> None:
    @dlt.source(root_key=False)
    def double_nested():
        @dlt.resource(
            primary_key="id",
            write_disposition="merge",
        )
        def customers():
            """Load customer data from a simple python list."""
            yield [
                {
                    "id": 1,
                    "name": "simon",
                    "city": "berlin",
                    "purchases": [{"id": 1, "name": "apple", "price": Decimal("1.50")}],
                },
                {
                    "id": 2,
                    "name": "violet",
                    "city": "london",
                    "purchases": [{"id": 1, "name": "banana", "price": Decimal("1.70")}],
                },
                {
                    "id": 3,
                    "name": "tammo",
                    "city": "new york",
                    "purchases": [{"id": 1, "name": "pear", "price": Decimal("2.50")}],
                },
            ]

        return customers

    p = dlt.pipeline(
        pipeline_name="test_nested_hints_primary_key", destination="duckdb", dataset_name="local"
    )
    s_ = double_nested()
    # load twice. merge should work as usual
    p.run(s_)
    p.run(s_)
    # no root key
    assert (
        get_first_column_name_with_prop(p.default_schema.tables["customers__purchases"], "root_key")
        is None
    )
    # no data duplication (merge worked)
    assert_table_counts(p, {"customers__purchases": 3, "customers": 3})


def test_pipeline_repr() -> None:
    sentinel = object()
    p = dlt.pipeline(pipeline_name="repr_pipeline", destination="duckdb")

    repr_ = p.__repr__()
    assert isinstance(repr_, str)
    assert "dlt.pipeline(" in repr_

    # check that properties used by `__repr__` exist
    assert getattr(p, "pipeline_name", sentinel) is not sentinel
    assert getattr(p, "_destination", sentinel) is not sentinel
    # we know `._destination` is set on this Pipeline
    assert getattr(p._destination, "destination_name", sentinel) is not sentinel
    assert getattr(p, "_staging", sentinel) is not sentinel
    # NOTE we also expect `_staging.destination_name` to exist
    assert getattr(p, "dataset_name", sentinel) is not sentinel
    assert getattr(p, "default_schema_name", sentinel) is not sentinel
    assert getattr(p, "schema_names", sentinel) is not sentinel
    assert getattr(p, "first_run", sentinel) is not sentinel
    assert getattr(p, "dev_mode", sentinel) is not sentinel
    assert getattr(p, "is_active", sentinel) is not sentinel
    assert getattr(p, "pipelines_dir", sentinel) is not sentinel
    assert getattr(p, "working_dir", sentinel) is not sentinel


def test_repr_after_loading_trace(tmp_path):
    pipeline_name = "foo"
    trace_path = tmp_path / pipeline_name / "trace.pickle"
    pipeline = dlt.pipeline(pipeline_name, destination="duckdb", pipelines_dir=tmp_path)
    pipeline.run([{"foo": "bar"}], table_name="temp")
    trace = pickle.load(trace_path.open("rb"))

    # ensure calling `__repr__()` shouldn't cause any error
    trace.__repr__()


def test_pipeline_with_null_executors(monkeypatch) -> None:
    # NOTE: emscripten forces null executor, this is tested in test_runners.py
    monkeypatch.setattr(sys, "platform", "emscripten")
    p = dlt.pipeline(pipeline_name="null_executor", destination="duckdb")
    p.run([{"id": 1}], table_name="test_table")
    assert p.dataset().row_counts().fetchall() == [("test_table", 1)]


@skipifwindows
@pytest.mark.parametrize("sig", (signals.signal.SIGINT, signals.signal.SIGTERM))
@pytest.mark.forked
def test_signal_graceful_load_step_shutdown(sig: int) -> None:
    # NOTE: forked tests do not show any console/logs

    # do not create additional job for status. this creates race condition during pool drain
    os.environ["RESTORE_FROM_DESTINATION"] = "False"

    @dlt.destination
    def wait_until_signal(item, schema):
        # exit if signalled
        while not signals.was_signal_received():
            signals.sleep(1)
        # some more sleep to make pipeline load pool drain
        signals.sleep(2)

    pipeline = dlt.pipeline(
        "signal_waiter",
        destination=wait_until_signal(),
        dataset_name="_data",
        progress=DictCollector(),
    )

    def _thread() -> None:
        # wait until pipeline gets into load step
        while not pipeline.collector.step or not pipeline.collector.step.startswith("Load"):
            signals.sleep(0.1)

        signals.sleep(1)
        # send signal to drain pool and stop load
        os.kill(os.getpid(), sig)

    p = DummyProcess(target=_thread)
    p.start()

    # should end gracefully
    load_info = pipeline.run([1, 2, 3], table_name="digits")
    assert_load_info(load_info)


@skipifwindows
@pytest.mark.parametrize("start_new_jobs_on_signal", (True, False))
@pytest.mark.forked
def test_signal_graceful_complete_load_step(start_new_jobs_on_signal: bool) -> None:
    # test setup makes sure that only one job at a time is started
    # so we can send the signal after first job is in the pool and expect second one to get completed
    os.environ["LOAD__START_NEW_JOBS_ON_SIGNAL"] = str(start_new_jobs_on_signal)
    os.environ["RESTORE_FROM_DESTINATION"] = "False"

    @dlt.destination(loader_parallelism_strategy="sequential")
    def wait_until_signal(item, schema):
        # exit if signalled
        while not signals.was_signal_received():
            signals.sleep(1)
        # some more sleep to make pipeline load pool drain
        signals.sleep(2)

    pipeline = dlt.pipeline(
        "signal_waiter",
        destination=wait_until_signal(),
        dataset_name="_data",
        progress=DictCollector(),
    )

    def _thread() -> None:
        # wait until pipeline gets into load step
        while not pipeline.collector.step or not pipeline.collector.step.startswith("Load"):
            signals.sleep(0.1)

        signals.sleep(0.5)
        # send signal to drain pool and stop load
        os.kill(os.getpid(), signals.signal.SIGTERM)

    p = DummyProcess(target=_thread)
    p.start()

    if start_new_jobs_on_signal:
        # should end gracefully
        load_info = pipeline.run(
            [dlt.resource([1, 2, 3], name="digits"), dlt.resource(["a", "b", "c"], name="letters")]
        )
        assert_load_info(load_info)
        # sanity check on load info
        load_package = load_info.load_packages[0]
        assert load_info.finished_at is not None
        assert load_info.started_at is not None
        assert load_package.completed_at is not None
        assert load_package.state == "loaded"

        metrics = load_info.metrics[load_package.load_id][0]["job_metrics"]
        assert len(metrics) == 2
        for metric in metrics.values():
            assert metric.started_at is not None
            assert metric.finished_at is not None
            assert metric.state == "completed"
            assert metric.retry_count == 0

        # two tables completed
        completed_job_count = 2
        new_job_count = 0
    else:
        with pytest.raises(PipelineStepFailed) as pip_ex:
            pipeline.run(
                [
                    dlt.resource([1, 2, 3], name="digits"),
                    dlt.resource(["a", "b", "c"], name="letters"),
                ]
            )
        assert isinstance(pip_ex.value.__cause__, SignalReceivedException)
        assert pip_ex.value.__cause__.signal_code == 15  # SIGTERM
        # load info in exception
        load_info = pip_ex.value.step_info  # type: ignore

        # sanity check on load info
        load_package = load_info.load_packages[0]
        assert load_info.finished_at is None
        assert load_info.started_at is not None
        assert load_package.completed_at is None
        assert load_package.state == "normalized"

        # just one job should go into job pool (read from package into ready state)
        metrics = load_info.metrics[load_package.load_id][0]["job_metrics"]
        # no more jobs because we drained the pool after the first
        assert len(metrics) == 1
        for metric in metrics.values():
            assert metric.started_at is not None
            assert metric.finished_at is not None
            # completed because we drained
            assert metric.state == "completed"
            assert metric.retry_count == 0

        # one table completed
        completed_job_count = 1
        new_job_count = 1

    assert len(load_info.load_packages[0].jobs["completed_jobs"]) == completed_job_count
    assert len(load_info.load_packages[0].jobs["new_jobs"]) == new_job_count


@skipifwindows
@pytest.mark.forked
def test_ignore_signals_in_load() -> None:
    os.environ["PIPELINES__SIGNAL_WAITER__RUNTIME__INTERCEPT_SIGNALS"] = "False"
    os.environ["RESTORE_FROM_DESTINATION"] = "False"

    job_started = False

    @dlt.destination(loader_parallelism_strategy="sequential")
    def wait_until_signal(item, schema):
        nonlocal job_started

        signals.sleep(0.2)
        job_started = True

        # exit if signalled
        while not signals.was_signal_received():
            signals.sleep(1)
        raise KeyboardInterrupt()

    pipeline = dlt.pipeline(
        "signal_waiter",
        destination=wait_until_signal(),
        dataset_name="_data",
        progress=DictCollector(),
    )

    def _thread() -> None:
        # wait until pipeline gets into load step
        while not pipeline.collector.step or not pipeline.collector.step.startswith("Load"):
            signals.sleep(0.1)

        # wait for job to run
        while not job_started:
            signals.sleep(0.1)

        # sleep before signal to let pool to collect jobs and set metrics
        signals.sleep(2)

        # send signal to drain pool and stop load
        os.kill(os.getpid(), signals.signal.SIGINT)

    p = DummyProcess(target=_thread)
    p.start()

    # should raise on KeyboardInterrupt - delayed signals disabled
    # NOTE: any failing assert below locks the pytest. remove
    # @pytest.mark.forked to debug
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(dlt.resource([1, 2, 3], name="digits"))
    assert isinstance(pip_ex.value.__cause__, KeyboardInterrupt)
    # must have metrics and package
    assert pip_ex.value.step == "load"
    load_info: LoadInfo = pip_ex.value.step_info  # type: ignore
    assert len(load_info.load_packages) == 1
    load_id = load_info.loads_ids[0]
    assert load_info.load_packages[0].load_id == load_id
    assert load_info.started_at is not None
    assert load_info.finished_at is None
    metrics = load_info.metrics[load_id][0]["job_metrics"]
    assert len(metrics) == 1
    for metric in metrics.values():
        assert metric.started_at is not None
        assert metric.finished_at is None
        # killed in the middle
        assert metric.state == "running"
        assert metric.retry_count == 0
    # stop destination
    signals.set_received_signal(signals.signal.SIGINT)


@skipifwindows
@pytest.mark.parametrize("sig", (signals.signal.SIGINT, signals.signal.SIGTERM))
@pytest.mark.forked
def test_signal_graceful_load_step_shutdown_pipeline_in_thread(sig: int) -> None:
    # NOTE: forked tests do not show any console/logs

    @dlt.destination
    def wait_until_signal(item, schema):
        # exit if signalled
        while not signals.was_signal_received():
            signals.sleep(1)
        # some more sleep to make pipeline load pool drain
        signals.sleep(2)

    pipeline = dlt.pipeline(
        "signal_waiter",
        destination=wait_until_signal(),
        dataset_name="_data",
        progress=DictCollector(),
    )

    def _thread() -> None:
        # should end gracefully
        load_info = pipeline.run([1, 2, 3], table_name="digits")
        assert_load_info(load_info)

    # we can nest those freely
    with signals.intercepted_signals():
        with signals.intercepted_signals():
            p = threading.Thread(target=_thread)
            p.start()

            # wait until pipeline gets into load step
            while not pipeline.collector.step or not pipeline.collector.step.startswith("Load"):
                signals.sleep(0.1)

            signals.sleep(1)
            # send signal to drain pool and stop load
            os.kill(os.getpid(), sig)

        # must join in context manager
        p.join()


@skipifwindows
@pytest.mark.parametrize("sig", (signals.signal.SIGINT,))  # signals.signal.SIGTERM
@pytest.mark.forked
def test_signal_force_load_step_shutdown(sig: int) -> None:
    os.environ["RESTORE_FROM_DESTINATION"] = "False"
    _done = False

    @dlt.destination
    def wait_forever(item, schema):
        # never exit
        from time import sleep

        # this one does not wake up on signal
        while not _done:
            sleep(1)

        # make the job fail if it gets here
        raise KeyboardInterrupt()

    pipeline = dlt.pipeline(
        "signal_waiter", destination=wait_forever(), dataset_name="_data", progress=DictCollector()
    )

    def _thread() -> None:
        # wait until pipeline gets into load step
        while not pipeline.collector.step or not pipeline.collector.step.startswith("Load"):
            signals.sleep(0.1)

        # wait for load pool to complete at least once
        signals.sleep(1.5)
        # send signal to drain pool and stop load
        os.kill(os.getpid(), sig)
        signals.sleep(0.5)
        # send to kill
        os.kill(os.getpid(), sig)

    p = DummyProcess(target=_thread)
    p.start()

    # should raise regular pipeline exception
    # NOTE: any failing assert below locks the pytest. remove
    # @pytest.mark.forked to debug
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run([1, 2, 3], table_name="digits")
    assert isinstance(pip_ex.value.__cause__, KeyboardInterrupt)
    # check load info
    load_info: LoadInfo = pip_ex.value.step_info  # type: ignore
    assert len(load_info.load_packages) == 1
    load_id = load_info.loads_ids[0]
    assert load_info.load_packages[0].load_id == load_id
    assert load_info.started_at is not None
    assert load_info.finished_at is None
    metrics = load_info.metrics[load_id][0]["job_metrics"]
    assert len(metrics) == 1
    for metric in metrics.values():
        assert metric.started_at is not None
        assert metric.finished_at is None
        # killed in the middle
        assert metric.state == "running"
        assert metric.retry_count == 0

    # now we have hanging `wait_forever` in job pool. load step exited after short wait & warning
    _done = True


@skipifwindows
@pytest.mark.parametrize("sig", (signals.signal.SIGINT,))  # signals.signal.SIGTERM
@pytest.mark.forked
def test_signal_extract_step_shutdown(sig: int) -> None:
    os.environ["RESTORE_FROM_DESTINATION"] = "False"

    _done = False

    @dlt.resource
    def wait_forever():
        # never exit
        from time import sleep

        # this one does not wake up on signal
        while not _done:
            sleep(1)

        # make the job fail if it gets here
        raise KeyboardInterrupt()

    pipeline = dlt.pipeline(
        "signal_waiter", destination="dummy", dataset_name="_data", progress=DictCollector()
    )

    def _thread() -> None:
        # wait until pipeline gets into extract step
        while not pipeline.collector.step or not pipeline.collector.step.startswith("Extract"):
            signals.sleep(0.1)

        # extract step does not set signals
        os.kill(os.getpid(), sig)
        signals.sleep(0.5)

    p = DummyProcess(target=_thread)
    p.start()

    # should raise regular pipeline exception
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(wait_forever())
    assert pip_ex.value.step == "extract"
    assert isinstance(pip_ex.value.__cause__, KeyboardInterrupt)
    # check extract info
    extract_info: ExtractInfo = pip_ex.value.step_info  # type: ignore
    assert len(extract_info.load_packages) == 1
    load_id = extract_info.loads_ids[0]
    assert extract_info.load_packages[0].load_id == load_id
    # package is always completed
    assert extract_info.started_at is not None
    assert extract_info.finished_at is not None
    # no jobs got collected. running jobs are not included
    metrics = extract_info.metrics[load_id][0]["job_metrics"]
    assert len(metrics) == 0

    # now we have hanging `wait_forever` in job pool. load step exited after short wait & warning
    _done = True


def test_uninitialized_source_factory() -> None:
    """Test that passing an uncalled source factory preserves resource-level hints such as write_disposition"""
    data = [
        {"id": 1, "name": "bulbasaur", "size": {"weight": 6.9, "height": 0.7}},
        {"id": 4, "name": "charmander", "size": {"weight": 8.5, "height": 0.6}},
        {"id": 25, "name": "pikachu", "size": {"weight": 6, "height": 0.4}},
    ]

    @dlt.resource(
        name="pokemon_resource",
        write_disposition="merge",
        primary_key="id",
    )
    def pokemon() -> TDataItems:
        yield data

    @dlt.source(name="pokemon_source")
    def pokemon_source():
        yield pokemon

    pipeline = dlt.pipeline(
        pipeline_name=uniq_id(),
        destination="duckdb",
        dataset_name="pokemon_data",
    )

    pipeline.run(pokemon_source)
    pipeline.run(pokemon_source)

    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT * FROM pokemon_resource")

    assert len(rows) == 3


def test_pending_package_exception_warning() -> None:
    partially = False
    terminally = False

    @dlt.destination
    def fail_load(item, schema):
        signals.sleep(0.1)

        # fail one of the resources
        if partially and terminally and schema["name"] == "letters":
            raise DestinationTerminalException("load job failed")
        if partially and schema["name"] == "emojis":
            return

        raise RuntimeError("load job retry")

    @dlt.resource
    def fail_extract():
        # make the job fail if it gets here
        raise KeyboardInterrupt()

    pipeline = dlt.pipeline(
        "fail_at_every_step",
        destination=fail_load(),
        dataset_name="_data",
    )
    pipeline.config.restore_from_destination = False

    # fail in extract should not generate any warnings: nothing is pending in the pipeline
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(fail_extract())

    assert pip_ex.value.step == "extract"
    assert "Pending packages" not in str(pip_ex.value)
    assert "partially loaded" not in str(pip_ex.value)
    assert pip_ex.value.load_id is not None
    assert pip_ex.value.is_package_partially_loaded is False
    assert pip_ex.value.has_pending_data is False

    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(
            [
                dlt.resource([1, 2, 3], name="digits"),
                dlt.resource(["a", "b", "c"], name="letters"),
                dlt.resource(["🤷", "⭐", "🐬"], name="emojis"),
            ]
        )

    # none of the jobs passed but they were retried more than once, so the package counts
    # as partially loaded (a retried job may have written on an earlier attempt)
    assert pip_ex.value.step == "load"
    assert "Pending packages" in str(pip_ex.value)
    assert "partially loaded" in str(pip_ex.value)
    assert "ephemeral storage" in str(pip_ex.value)
    assert pip_ex.value.load_id is not None
    assert pip_ex.value.is_package_partially_loaded is True
    assert pip_ex.value.has_pending_data is True

    partially = True
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run()

    # some job passed some not, still not aborted
    assert pip_ex.value.step == "load"
    assert "Pending packages" in str(pip_ex.value)
    assert "partially loaded" in str(pip_ex.value)
    assert pip_ex.value.load_id is not None
    assert pip_ex.value.is_package_partially_loaded is True
    assert pip_ex.value.has_pending_data is True

    terminally = True
    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run()

    # one job failed terminally; the default does not abort so the package stays pending.
    # sometimes the other job completed, sometimes is still pending so we disable pending test
    assert pip_ex.value.step == "load"
    # assert "Pending packages" not in str(pip_ex.value)
    assert "partially loaded" in str(pip_ex.value)
    assert pip_ex.value.load_id is not None
    assert pip_ex.value.is_package_partially_loaded is True
    # assert pip_ex.value.has_pending_data is False


def test_load_not_yet_existing_package() -> None:
    """Simulates loading step waiting for normalize step producing packages async"""
    pipeline = dlt.pipeline(
        pipeline_name="test_load_not_yet_existing_package",
        destination="duckdb",
        dev_mode=True,
    )

    # inject schema - simulates pipeline synced from destination
    pipeline._inject_schema(Schema("default"))

    # polling normalize/load on an empty folder must not rewrite state.json - concurrent processes
    # share the working dir and a write back here would clobber a concurrent extract's state
    state_path = pipeline._pipeline_storage.make_full_path(pipeline.STATE_FILE)
    state_mtime = os.stat(state_path).st_mtime_ns

    # skipped
    assert pipeline.normalize() is None
    # normalize storage must not be created
    assert pipeline._get_normalize_storage().is_storage_ready() is False

    # same for load
    assert pipeline.load() is None
    assert pipeline._get_load_storage().is_storage_ready() is False

    # nothing changed, so state was not persisted again
    assert os.stat(state_path).st_mtime_ns == state_mtime


def test_package_accessors_on_fresh_pipeline() -> None:
    """Utility methods that read normalize/load storages must not create storage folders
    when called on a freshly created pipeline that has not run extract/normalize/load yet."""
    pipeline = dlt.pipeline(
        pipeline_name="test_package_accessors_fresh",
        destination="duckdb",
        dev_mode=True,
    )

    # listing methods return empty without creating storage
    assert pipeline.list_extracted_resources() == []
    assert pipeline.list_extracted_load_packages() == []
    assert pipeline.list_normalized_load_packages() == []
    assert pipeline.list_completed_load_packages() == []

    # package-specific lookups raise LoadPackageNotFound
    missing_id = "1700000000.1234567"
    with pytest.raises(LoadPackageNotFound):
        pipeline.get_load_package_info(missing_id)
    with pytest.raises(LoadPackageNotFound):
        pipeline.get_load_package_state(missing_id)
    with pytest.raises(LoadPackageNotFound):
        pipeline.list_failed_jobs_in_package(missing_id)

    # drop_pending_packages is a no-op on a fresh pipeline
    pipeline.drop_pending_packages()
    pipeline.drop_pending_packages(with_partial_loads=False)

    # storages were never created by any of the calls above
    assert pipeline._get_normalize_storage().is_storage_ready() is False
    assert pipeline._get_load_storage().is_storage_ready() is False


@pytest.mark.serial
def test_pipeline_steps_in_separate_processes() -> None:
    """End-to-end: extract/normalize/load for the same pipeline run in parallel.

    This test simulates pipeline steps handing over load packages and synchronizing
    on the filesystem.
    """
    # propagate the test run context's data_dir so subprocesses use the same test storage
    # inherit the parent environment - replacing it breaks Winsock init on Windows (WinError 10106)
    subprocess_env = {
        **os.environ,
        DLT_DATA_DIR: dlt.current.run_context().data_dir,
        DLT_LOCAL_DIR: dlt.current.run_context().local_dir,
    }
    pipeline_name = "separate_steps_" + uniq_id()
    script_path = f"{PIPELINE_TEST_CASES_PATH}separate_steps/pipeline_step_loop.py"

    def _spawn(step: str) -> subprocess.Popen[str]:
        return subprocess.Popen(
            [sys.executable, script_path, pipeline_name, step, "60"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=subprocess_env,
        )

    load_proc = _spawn("load")
    normalize_proc: Optional[subprocess.Popen[str]] = None
    try:
        # start load first - no load storage yet, will loop
        sleep(1.5)

        # start normalize next - no normalize storage yet, will loop
        normalize_proc = _spawn("normalize")
        sleep(1.5)

        # run extract in main process - this creates normalize storage with package files
        pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
        data = [{"id": i, "name": f"item_{i}"} for i in range(10)]
        pipeline.extract(dlt.resource(data, name="items"))

        normalize_stdout, normalize_stderr = normalize_proc.communicate(timeout=60)
        load_stdout, load_stderr = load_proc.communicate(timeout=60)
    finally:
        for proc in (normalize_proc, load_proc):
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()

    assert normalize_proc.returncode == 0, f"normalize subprocess failed: {normalize_stderr}"
    assert load_proc.returncode == 0, f"load subprocess failed: {load_stderr}"
    assert (
        normalize_stdout != "timeout"
    ), f"normalize did not pick up extract package, stderr: {normalize_stderr}"
    assert (
        load_stdout != "timeout"
    ), f"load did not pick up normalized package, stderr: {load_stderr}"

    # verify the data landed in duckdb
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT id, name FROM items ORDER BY id")
        assert [(r[0], r[1]) for r in rows] == [(i, f"item_{i}") for i in range(10)]


def test_staging_tables_created_after_schema_change_without_data() -> None:
    """Regression test for #2862: staging tables created for all eligible tables.

    Step 1: resource_a (merge) + resource_b (append), both yield data with children
    Step 2: directly change resource_b disposition to merge in schema, run only resource_a
            → schema hash changes → DDL runs for ALL eligible staging tables → hash stored
    Step 3: both yield data → hash matches → DDL skipped → resource_b staging table exists
    """
    pipeline = dlt.pipeline(
        pipeline_name="test_staging_missing_tables",
        destination="duckdb",
        dev_mode=True,
    )

    @dlt.source(name="test_src", root_key=True)
    def make_source(b_data=None):
        @dlt.resource(write_disposition="merge", primary_key="id")
        def resource_a():
            yield [{"id": 1, "val": "a1", "items": [{"sub_id": 1, "text": "x"}]}]

        @dlt.resource(write_disposition="merge", primary_key="id")
        def resource_b():
            if b_data is not None:
                yield b_data

        return [resource_a, resource_b]

    # step 1: both yield data, but resource_b is append (override at run level)
    info = pipeline.run(
        make_source(b_data=[{"id": 1, "val": "b1", "items": [{"sub_id": 1, "text": "y"}]}]),
        write_disposition="append",
    )
    assert_load_info(info)

    # step 2: change resource_b to merge directly in schema, run with no resource_b data
    pipeline.default_schema.tables["resource_b"]["write_disposition"] = "merge"
    pipeline.default_schema.tables["resource_b__items"]["write_disposition"] = "merge"

    info = pipeline.run(make_source(b_data=None))
    assert_load_info(info)

    # step 3: both yield data — resource_b staging table must exist
    info = pipeline.run(
        make_source(b_data=[{"id": 2, "val": "b2", "items": [{"sub_id": 2, "text": "z"}]}])
    )
    assert_load_info(info)

    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT val FROM {pipeline.dataset_name}.resource_b ORDER BY val"
        )
        assert [r[0] for r in rows] == ["b1", "b2"]


@pytest.mark.parametrize("nested", [False, True], ids=["root_table", "nested_table"])
def test_column_added_to_table_without_data(nested: bool) -> None:
    """Regression test for #4535: a column added in a load where its table has no rows must be
    added to the destination table before rows carrying it arrive.
    """
    new_column: List[TColumnSchema] = [{"name": "x", "data_type": "bigint"}]
    hints = (
        dlt.mark.make_hints(nested_hints={"items": dlt.mark.make_nested_hints(columns=new_column)})
        if nested
        else dlt.mark.make_hints(columns=new_column)
    )
    table_name = "a__items" if nested else "a"

    @dlt.resource(name="a")
    def a(rows: List[Any], hint: bool = False):
        if hint:
            yield dlt.mark.with_hints([], hints)
        yield from rows

    @dlt.resource(name="b")
    def b():
        yield [{"id": 1}]

    p = dlt.pipeline("test_column_added_to_table_without_data", destination="duckdb", dev_mode=True)
    # a, a__items and b are created
    assert_load_info(p.run([a([{"id": 1, "items": [{"k": 1}]}]), b()]))
    # schema gets the new column but its table has no rows: only b is loaded, the hash is stored
    assert_load_info(p.run([a([], hint=True), b()]))
    assert "x" in p.default_schema.tables[table_name]["columns"]
    # the hash is found so the schema update is skipped and rows with the column must load
    row = {"id": 2, "items": [{"k": 2, "x": 5}]} if nested else {"id": 2, "x": 5}
    assert_load_info(p.run([a([row])]))
    assert {r["x"] for r in load_tables_to_dicts(p, table_name)[table_name]} == {None, 5}


def test_staging_tables_recreated_after_staging_dataset_dropped() -> None:
    """Regression test for #2862: staging tables recreated after staging dataset loss.

    This is the scenario from the issue reproduction script: staging dataset is lost
    (infra failure, concurrent pipeline, manual cleanup), then fully recreated.

    Step 1: resource_a (merge) + resource_b (merge), both yield data with children
    Step 2: drop staging dataset (simulating real-world desync)
    Step 3: only resource_a yields data → staging recreated for ALL eligible tables
    Step 4: both yield data → resource_b staging table exists → success
    """
    pipeline = dlt.pipeline(
        pipeline_name="test_staging_dropped",
        destination="duckdb",
        dev_mode=True,
    )

    @dlt.source(name="test_src", root_key=True)
    def make_source(a_data, b_data=None):
        @dlt.resource(write_disposition="merge", primary_key="id")
        def resource_a():
            yield a_data

        @dlt.resource(write_disposition="merge", primary_key="id")
        def resource_b():
            if b_data is not None:
                yield b_data

        return [resource_a, resource_b]

    # step 1: both yield data
    info = pipeline.run(
        make_source(
            a_data=[{"id": 1, "val": "a1", "items": [{"sub_id": 1, "text": "x"}]}],
            b_data=[{"id": 1, "val": "b1", "items": [{"sub_id": 1, "text": "y"}]}],
        )
    )
    assert_load_info(info)

    # step 2: drop staging dataset (simulating infra failure / concurrent pipeline)
    with pipeline.sql_client() as client:
        staging_dataset = client.staging_dataset_name
        client.execute_sql(f'DROP SCHEMA IF EXISTS "{staging_dataset}" CASCADE')

    # step 3: only resource_a yields data — staging recreated for ALL eligible tables
    info = pipeline.run(
        make_source(
            a_data=[{"id": 2, "val": "a2", "items": [{"sub_id": 2, "text": "x2"}]}],
            b_data=None,
        )
    )
    assert_load_info(info)

    # step 4: both yield data — resource_b staging table must exist
    info = pipeline.run(
        make_source(
            a_data=[{"id": 3, "val": "a3", "items": [{"sub_id": 3, "text": "x3"}]}],
            b_data=[{"id": 2, "val": "b2", "items": [{"sub_id": 2, "text": "z"}]}],
        )
    )
    assert_load_info(info)

    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT val FROM {pipeline.dataset_name}.resource_b ORDER BY val"
        )
        assert [r[0] for r in rows] == ["b1", "b2"]


@pytest.mark.parametrize("skip_dedup", [False, True], ids=["dedup_enabled", "dedup_skipped"])
def test_merge_no_child_duplicates_on_duplicate_staging_data(skip_dedup: bool) -> None:
    """When a child table's data file is duplicated in staging (simulating
    crash+retry), the merge SQL deduplicates nested tables by _dlt_id.

    With `deduplicated=True` the safety net is disabled and duplicates
    pass through — verifying the flag is respected.
    """
    wd: Any = {"disposition": "merge", "deduplicated": True} if skip_dedup else "merge"

    @dlt.resource(primary_key="id", write_disposition=wd)
    def items():
        yield [
            {"id": 1, "val": "a", "nested": [{"x": 10}]},
            {"id": 2, "val": "b", "nested": [{"x": 20}]},
        ]

    p = dlt.pipeline(
        pipeline_name="test_merge_child_dedup",
        destination="duckdb",
        dataset_name="child_dedup",
    )

    # initial load to create tables
    info = p.run(items())
    assert_load_info(info)
    assert_table_counts(p, {"items": 2, "items__nested": 2})

    # extract + normalize a second batch (same data)
    p.extract(items())
    p.normalize()

    # duplicate the child table's job file in the normalized package
    load_id = p.list_normalized_load_packages()[0]
    package_info = p.get_load_package_info(load_id)
    child_jobs = [
        j for j in package_info.jobs["new_jobs"] if j.job_file_info.table_name == "items__nested"
    ]
    assert len(child_jobs) >= 1
    for child_job in child_jobs:
        src_path = child_job.file_path
        parsed = child_job.job_file_info
        new_name = ParsedLoadJobFileName(
            parsed.table_name,
            ParsedLoadJobFileName.new_file_id(),
            parsed.retry_count,
            parsed.file_format,
        ).file_name()
        dst_path = os.path.join(os.path.dirname(src_path), new_name)
        shutil.copy(src_path, dst_path)

    info = p.load()
    assert_load_info(info)

    if skip_dedup:
        # dedup disabled: duplicates pass through
        assert_table_counts(p, {"items": 2, "items__nested": 4})
    else:
        # dedup enabled: nested table deduplicated by _dlt_id
        assert_table_counts(p, {"items": 2, "items__nested": 2})


def test_no_coercion_normalizer_creates_variant_columns() -> None:
    """relational_no_coercion normalizer produces variant columns on type mismatch instead of coercing values."""
    no_coercion: TNormalizersConfig = {
        "names": "snake_case",
        "json": {"module": "relational_no_coercion"},
    }
    schema = Schema("no_coercion", no_coercion)

    pipeline = dlt.pipeline(
        pipeline_name="test_no_coercion_variants",
        destination="duckdb",
    )
    # first batch establishes column types: double and text
    pipeline.run(
        [{"id": 1, "score": 3.14, "value": 100}],
        table_name="items",
        schema=schema,
        schema_contract={"data_type": "evolve"},
    )
    # second batch: int into double column (relational would coerce), text into bigint column
    pipeline.run(
        [{"id": 2, "score": 42, "value": "not_a_number"}],
        table_name="items",
    )

    columns = pipeline.default_schema.tables["items"]["columns"]
    # int into double creates variant (relational normalizer would coerce this)
    assert "score__v_bigint" in columns
    assert columns["score__v_bigint"]["data_type"] == "bigint"
    assert columns["score__v_bigint"]["variant"] is True
    # text into bigint creates variant
    assert "value__v_text" in columns
    assert columns["value__v_text"]["data_type"] == "text"
    assert columns["value__v_text"]["variant"] is True

    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT id, score, score__v_bigint, value, value__v_text FROM items ORDER BY id"
        )
    # row 1: original columns populated, variants NULL
    assert rows[0][1] == 3.14
    assert rows[0][2] is None
    assert rows[0][3] == 100
    assert rows[0][4] is None
    # row 2: originals NULL, values in variant columns
    assert rows[1][1] is None
    assert rows[1][2] == 42
    assert rows[1][3] is None
    assert rows[1][4] == "not_a_number"


def test_upsert_on_seen_data_table_empty_incremental_run() -> None:
    """A merge/delete-insert resource loads a row without a primary key (only a warning), then the
    resource switches to upsert but an incremental run selects no rows. The fully-filtered run
    yields None, so the table is not recomputed: the stored delete-insert strategy and keyless `id`
    are left unchanged and the run still loads cleanly.
    """
    pipeline = dlt.pipeline(
        pipeline_name="upsert_seen_data" + uniq_id(),
        destination="duckdb",
        dataset_name="upsert_seen_data",
    )

    # 1st run: delete-insert merge with no primary key declared. loading a row only warns about the
    # missing key, so `store` is created with seen-data and `id` as a plain (keyless) column.
    @dlt.resource(name="store", write_disposition="merge")
    def store_delete_insert():
        yield [{"id": 1, "ts": 1, "val": "a"}]

    pipeline.run(store_delete_insert())
    assert pipeline.default_schema.tables["store"]["columns"]["id"].get("primary_key") is None

    # 2nd run: switch to upsert with the correct key, but the incremental selects no rows
    # (initial_value is past the only row). the table is not recomputed, and `_handle_empty_tables`
    # no longer mutates it, so the stored disposition stays merge/delete-insert and the run succeeds.
    @dlt.resource(
        name="store",
        primary_key="id",
        write_disposition={"disposition": "merge", "strategy": "upsert"},
    )
    def store_upsert(updated=dlt.sources.incremental("ts", initial_value=10)):
        yield [{"id": 1, "ts": 1, "val": "a"}]

    info = pipeline.run(store_upsert())
    assert_load_info(info)
    # the fully-filtered incremental yields None, so the table is not recomputed: the stored
    # delete-insert strategy stays and the primary key is not applied
    store = pipeline.default_schema.tables["store"]
    assert store.get("x-merge-strategy") != "upsert"
    assert store["columns"]["id"].get("primary_key") is None
    # the row loaded by the first run is intact
    assert load_table_counts(pipeline, "store")["store"] == 1


def test_cleanup() -> None:
    # this must happen after all forked tests (problems with tests teardowns in other tests)
    pass
