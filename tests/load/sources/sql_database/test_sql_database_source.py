import os
from copy import deepcopy
from typing import Any, Callable, cast, Dict, List, Optional, Set
from importlib.metadata import version

import pytest
from pytest_mock import MockerFixture

import pyarrow as pa
import pyarrow.parquet as pq

import dlt
from dlt.common import logger
from dlt.common import json
from dlt.common.configuration.exceptions import ConfigFieldMissingException
from dlt.common.exceptions import MissingDependencyException

from dlt.common.schema.exceptions import DataValidationError
from dlt.common.schema.typing import TColumnSchema, TSortOrder, TTableSchemaColumns
from dlt.common.time import ensure_pendulum_datetime
from dlt.common.utils import uniq_id

from dlt.extract.exceptions import ResourceExtractionError
from dlt.extract.incremental.transform import JsonIncremental, ArrowIncremental
from dlt.sources import DltResource
from dlt.sources.helpers.transform import add_row_hash_to_table

import dlt.sources.sql_database
from tests.load.sources.sql_database.arrow_parity import (
    assert_same_batches,
    read_arrow_batches,
)
from tests.load.sources.sql_database.utils import (
    assert_extracted_uuids_are_strings,
    assert_incremental_chunks,
)
from tests.pipeline.utils import (
    assert_load_info,
    assert_schema_on_data,
    load_tables_to_dicts,
)
from tests.load.sources.sql_database.test_helpers import mock_json_column, mock_array_column
from tests.utils import capture_dlt_logger, data_item_length
from tests.pipeline.utils import load_table_counts

try:
    from dlt.sources.sql_database import (
        ReflectionLevel,
        TableBackend,
        sql_database,
        sql_table,
        remove_nullability_adapter,
    )
    from dlt.sources.sql_database.helpers import unwrap_json_connector_x
    from dlt.sources.sql_database.native_arrow import (
        NATIVE_ARROW_READER_REGISTRY,
        ConnectorXArrowReader,
        NativeArrowReader,
    )
    from tests.load.sources.sql_database.postgres_source import PostgresSourceDB
    import sqlalchemy as sa
    from sqlalchemy.dialects.postgresql import JSONB
except MissingDependencyException:
    pytest.skip("Tests require sql alchemy", allow_module_level=True)


def make_pipeline(destination_name: str) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="sql_database" + uniq_id(),
        destination=destination_name,
        dataset_name="test_sql_pipeline_" + uniq_id(),
        dev_mode=False,
    )


def convert_json_to_text(t):
    if isinstance(t, sa.JSON):
        return sa.Text
    return t


def default_test_callback(
    destination_name: str, backend: TableBackend
) -> Optional[Callable[[sa.types.TypeEngine], sa.types.TypeEngine]]:
    if backend == "pyarrow" and destination_name == "bigquery":
        return convert_json_to_text
    return None


def convert_time_to_us(table):
    """map transform converting time column to microseconds (ie. from nanoseconds)"""
    import pyarrow as pa
    from pyarrow import compute as pc

    time_ns_column = table["time_col"]
    time_us_column = pc.cast(time_ns_column, pa.time64("us"), safe=False)
    new_table = table.set_column(
        table.column_names.index("time_col"),
        "time_col",
        time_us_column,
    )
    return new_table


@pytest.mark.parametrize(
    "defer_table_reflect",
    [False, True],
    ids=lambda x: "defer_table_reflect" + ("_true" if x else "=false"),
)
def test_pyarrow_applies_hints_before_extract(
    postgres_db: PostgresSourceDB,
    defer_table_reflect: bool,
) -> None:
    """Test that user-provided hints (via apply_hints) are merged with reflection hints
    for all backends (unless hints are dynamic)
    """

    table = sql_table(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table="has_precision",
        backend="pyarrow",
        reflection_level="full_with_precision",
        defer_table_reflect=defer_table_reflect,
    )

    # Apply hints to override numeric_col to double (even though DB has decimal type)
    table.apply_hints(
        write_disposition="replace",
        file_format="parquet",
        columns={
            "numeric_col": {
                "data_type": "double",
            },
        },
    )

    pipeline = make_pipeline("duckdb")
    # the hints item of the deferred reflection is not counted into the limit
    load_info = pipeline.run(table.add_limit(1))

    # verify
    # 1: pipeline schema
    numeric_col_schema_in_pipeline = pipeline.default_schema.get_table("has_precision")["columns"][
        "numeric_col"
    ]
    assert numeric_col_schema_in_pipeline["data_type"] == "double"

    # 2: loader file format (file ends with .parquet)
    load_package = pipeline.get_load_package_info(load_info.loads_ids[0])
    completed_jobs = load_package.jobs["completed_jobs"]
    has_precision_jobs = [
        job
        for job in completed_jobs
        if job.job_file_info.table_name == "has_precision" and job.file_path.endswith(".parquet")
    ]
    assert len(has_precision_jobs) == 1

    # 3: column schema in parquet file should also be double (float64)
    parquet_path = has_precision_jobs[0].file_path
    parquet_schema = pq.read_schema(parquet_path)
    numeric_col_schema_in_parquet = parquet_schema.field("numeric_col").type

    assert pa.types.is_float64(numeric_col_schema_in_parquet)


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize(
    "defer_table_reflect",
    [False, True],
    ids=lambda x: "defer_table_reflect" + ("_true" if x else "=false"),
)
def test_apply_hints_column_order(
    postgres_db: PostgresSourceDB,
    defer_table_reflect: bool,
    backend: TableBackend,
) -> None:
    """Reproduces #3604: apply_hints with complete column hints causes merge_columns
    to reorder incomplete reflected columns, breaking positional data mapping.

    With reflection_level="minimal", reflected columns lack data_type (incomplete).
    When apply_hints provides data_type (complete), merge_columns pops the incomplete
    column and re-adds it at the end of the dict, changing the column order.
    The reordered columns no longer match the SQL cursor's positional data.
    """
    # for arrow-based backends, verify types directly on yielded tables
    if backend in ("pyarrow", "pandas"):
        resource = sql_table(
            credentials=postgres_db.credentials,
            schema=postgres_db.schema,
            table="has_precision",
            backend=backend,
            reflection_level="minimal",
            defer_table_reflect=defer_table_reflect,
        )
        resource.apply_hints(
            columns={
                "bool_col": {"data_type": "bool"},
                "date_col": {"data_type": "date"},
            },
        )
        items = list(resource.add_limit(1))
        for item in items:
            # pandas DataFrames are converted to arrow for type checking
            if hasattr(item, "columns") and hasattr(item, "index") and len(item.index) > 0:
                at = pa.Table.from_pandas(item)
            elif isinstance(item, pa.Table) and item.num_rows > 0:
                at = item
            else:
                continue
            # bool_col must actually contain boolean data, not dates or other types
            assert pa.types.is_boolean(at.schema.field("bool_col").type)
            # date_col must NOT be boolean (pandas with minimal reflection may yield string)
            assert not pa.types.is_boolean(at.schema.field("date_col").type)
            break
        else:
            raise AssertionError("No non-empty arrow/pandas items yielded")

    # end-to-end: data is correctly mapped after loading
    resource2 = sql_table(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table="has_precision",
        backend=backend,
        reflection_level="minimal",
        defer_table_reflect=defer_table_reflect,
    )
    resource2.apply_hints(
        columns={
            "bool_col": {"data_type": "bool"},
            "date_col": {"data_type": "date"},
        },
    )
    pipeline = make_pipeline("duckdb")
    load_info = pipeline.run(resource2.add_limit(1))
    assert_load_info(load_info)

    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT bool_col, date_col FROM has_precision LIMIT 1")
        row = rows[0]
        assert isinstance(row[0], (bool, int))  # bool_col should be boolean
        assert hasattr(row[1], "year")  # date_col should be date-like


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize(
    "defer_table_reflect",
    [False, True],
    ids=lambda x: "deferred" if x else "non_deferred",
)
def test_non_snake_case_columns(
    postgres_db: PostgresSourceDB, defer_table_reflect: bool, backend: TableBackend
) -> None:
    """Verifies all backends work with non-snake-case column names.

    Data items from the resource must use the original camelCase column
    names. pipeline.run normalizes them to snake_case for the destination.
    """
    resource = sql_table(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table="camelCaseTable",
        backend=backend,
        reflection_level="full",
        defer_table_reflect=defer_table_reflect,
    )
    resource.apply_hints(
        columns={
            "isActive": {"data_type": "bool"},
            "createdAt": {"data_type": "timestamp"},
        },
    )

    items = list(resource.add_limit(1))

    # extract column names from the first non-empty data item
    keys = None
    for item in items:
        if isinstance(item, dict):
            keys = list(item.keys())
            break
        elif isinstance(item, list) and len(item) > 0:
            keys = list(item[0].keys())
            break
        elif isinstance(item, pa.Table) and item.num_rows > 0:
            keys = item.column_names
            break
        elif hasattr(item, "columns") and hasattr(item, "index") and len(item.index) > 0:
            keys = item.columns.tolist()
            break
    assert keys is not None, "No non-empty data items yielded"
    assert "isActive" in keys
    assert "createdAt" in keys
    assert "firstName" in keys

    # end-to-end: normalized names in destination, data still correct
    resource2 = sql_table(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table="camelCaseTable",
        backend=backend,
        reflection_level="full",
        defer_table_reflect=defer_table_reflect,
    )
    pipeline = make_pipeline("duckdb")
    load_info = pipeline.run(resource2.add_limit(1))
    assert_load_info(load_info)

    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT first_name, is_active, created_at FROM camel_case_table LIMIT 1"
        )
        row = rows[0]
        assert isinstance(row[0], str)
        assert isinstance(row[1], (bool, int))
        assert hasattr(row[2], "year")


@pytest.mark.parametrize(
    "defer_table_reflect",
    [False, True],
    ids=lambda x: "deferred" if x else "non_deferred",
)
def test_pyarrow_normalized_hints_on_camel_case_columns(
    postgres_db: PostgresSourceDB, defer_table_reflect: bool, caplog: Any
) -> None:
    """When users pass normalized (snake_case) names in apply_hints while
    database columns are camelCase, table_rows warns and strips the
    unmatched columns before passing them to the loader.

    Hints:
      - "is_active" with data_type (complete/bound) — normalized form of "isActive"
      - "created_at" without data_type (incomplete/unbound) — normalized form of "createdAt"
    """
    resource = sql_table(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table="camelCaseTable",
        backend="pyarrow",
        reflection_level="minimal",
        defer_table_reflect=defer_table_reflect,
    )
    resource.apply_hints(
        columns={
            "is_active": {"data_type": "bool"},  # normalized, won't match "isActive"
            "created_at": {"name": "created_at"},  # normalized, no data_type, unbound
        },
    )

    pipeline = make_pipeline("duckdb")
    with capture_dlt_logger(caplog) as caplog:
        load_info = pipeline.run(resource.add_limit(1))
    assert_load_info(load_info)

    # warning was emitted about unmatched columns
    warning_messages = [r.message for r in caplog.records if "do not match" in r.message]
    assert len(warning_messages) == 1, f"Expected 1 warning, got: {warning_messages}"
    assert "is_active" in warning_messages[0]
    assert "created_at" in warning_messages[0]
    assert "camelCaseTable" in warning_messages[0]

    # data is correct in destination: snake_case names, proper types
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT first_name, is_active, created_at FROM camel_case_table LIMIT 1"
        )
        row = rows[0]
        assert isinstance(row[0], str)
        assert isinstance(row[1], (bool, int))
        assert hasattr(row[2], "year")


def test_sqlalchemy_no_quoted_name(postgres_db: PostgresSourceDB, mocker: MockerFixture) -> None:
    """
    Ensures that table names internally passed as `quoted_name` to `sql_table` are not persisted
    in the schema object or serialized schema file.
    """
    from sqlalchemy.sql.elements import quoted_name
    from tests.utils import get_test_storage_root
    from dlt.common.storages.file_storage import FileStorage
    import yaml

    # Validate how quoted_name is dumped in YAML
    quoted = quoted_name("quoted_table", True)
    wrong_yaml = yaml.dump({"table": quoted})
    assert "!!python" in wrong_yaml

    # Ensure casting to str avoids yaml tag
    fixed_yaml = yaml.dump({"table": str(quoted)})
    assert "!!python" not in fixed_yaml
    assert "quoted_table" in fixed_yaml

    # Test within a dlt pipeline
    import_schema_path = os.path.join(get_test_storage_root(), "schemas", "import")
    export_schema_path = os.path.join(get_test_storage_root(), "schemas", "export")

    sql_table_spy = mocker.spy(dlt.sources.sql_database, "sql_table")

    all_tables = sql_database(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table_names=["chat_message"],
    )

    # Assert sql_table is called once and receives table name of type quoted_name
    assert len(sql_table_spy.call_args_list) == 1
    table_arg = sql_table_spy.call_args_list[0].kwargs["table"]
    assert isinstance(table_arg, quoted_name)

    pipeline = dlt.pipeline(
        pipeline_name="sql_database" + uniq_id(),
        destination="duckdb",
        dataset_name="test_sql_pipeline_" + uniq_id(),
        dev_mode=False,
        import_schema_path=import_schema_path,
        export_schema_path=export_schema_path,
    )

    # We only need to extract to create the import schema
    pipeline.extract(all_tables)

    # Assert that `quoted_name` is no longer present in schema or serialized file
    for name, schema in pipeline._schema_storage.live_schemas.items():
        resource = schema.tables["chat_message"]["resource"]
        assert not isinstance(resource, quoted_name)

        schema_file = pipeline._schema_storage._file_name_in_store(
            name, pipeline._schema_storage.config.external_schema_format
        )
        schema_str = FileStorage(import_schema_path, makedirs=False).load(schema_file)
        assert "!!python/object/apply:sqlalchemy.sql.elements.quoted_name" not in schema_str


def test_pass_engine_credentials(postgres_db: PostgresSourceDB) -> None:
    # verify database
    database = sql_database(
        postgres_db.engine, schema=postgres_db.schema, table_names=["chat_message"]
    )
    assert len(list(database)) == postgres_db.table_infos["chat_message"]["row_count"]

    # verify table
    table = sql_table(postgres_db.engine, table="chat_message", schema=postgres_db.schema)
    assert len(list(table)) == postgres_db.table_infos["chat_message"]["row_count"]


def test_engine_adapter_callback(postgres_db: PostgresSourceDB) -> None:
    from dlt.common.libs.sql_alchemy import Engine

    adapter_calls: int = 0

    def set_serializable(engine: Engine) -> Engine:
        nonlocal adapter_calls

        engine.execution_options(isolation_level="SERIALIZABLE")
        adapter_calls += 1
        return engine

    # verify database
    database = sql_database(
        postgres_db.engine.url.render_as_string(False),
        schema=postgres_db.schema,
        table_names=["chat_message"],
        engine_adapter_callback=set_serializable,
    )
    assert adapter_calls == 2

    assert len(list(database)) == postgres_db.table_infos["chat_message"]["row_count"]

    # verify table
    table = sql_table(postgres_db.engine, table="chat_message", schema=postgres_db.schema)
    assert len(list(table)) == postgres_db.table_infos["chat_message"]["row_count"]


def test_named_sql_table_config(postgres_db: PostgresSourceDB) -> None:
    # set the credentials per table name
    os.environ["SOURCES__SQL_DATABASE__CHAT_MESSAGE__CREDENTIALS"] = (
        postgres_db.engine.url.render_as_string(False)
    )
    table = sql_table(table="chat_message", schema=postgres_db.schema)
    assert table.name == "chat_message"
    assert len(list(table)) == postgres_db.table_infos["chat_message"]["row_count"]

    with pytest.raises(ConfigFieldMissingException):
        sql_table(table="has_composite_key", schema=postgres_db.schema)

    # set backend
    os.environ["SOURCES__SQL_DATABASE__CHAT_MESSAGE__BACKEND"] = "pandas"
    table = sql_table(table="chat_message", schema=postgres_db.schema)
    # just one frame here
    assert len(list(table)) == 1

    os.environ["SOURCES__SQL_DATABASE__CHAT_MESSAGE__CHUNK_SIZE"] = "1000"
    table = sql_table(table="chat_message", schema=postgres_db.schema)
    # now 10 frames with chunk size of 1000
    assert len(list(table)) == 10

    # make it fail on cursor
    os.environ["SOURCES__SQL_DATABASE__CHAT_MESSAGE__INCREMENTAL__CURSOR_PATH"] = "updated_at_x"
    table = sql_table(table="chat_message", schema=postgres_db.schema)
    with pytest.raises(ResourceExtractionError) as ext_ex:
        len(list(table))
    assert "`updated_at_x`" in str(ext_ex.value)


def test_general_sql_database_config(postgres_db: PostgresSourceDB) -> None:
    # set the credentials per table name
    os.environ["SOURCES__SQL_DATABASE__CREDENTIALS"] = postgres_db.engine.url.render_as_string(
        False
    )
    # applies to both sql table and sql database
    table = sql_table(table="chat_message", schema=postgres_db.schema)
    assert len(list(table)) == postgres_db.table_infos["chat_message"]["row_count"]
    database = sql_database(schema=postgres_db.schema).with_resources("chat_message")
    assert len(list(database)) == postgres_db.table_infos["chat_message"]["row_count"]

    # set backend
    os.environ["SOURCES__SQL_DATABASE__BACKEND"] = "pandas"
    table = sql_table(table="chat_message", schema=postgres_db.schema)
    # just one frame here
    assert len(list(table)) == 1
    database = sql_database(schema=postgres_db.schema).with_resources("chat_message")
    assert len(list(database)) == 1

    os.environ["SOURCES__SQL_DATABASE__CHUNK_SIZE"] = "1000"
    table = sql_table(table="chat_message", schema=postgres_db.schema)
    # now 10 frames with chunk size of 1000
    assert len(list(table)) == 10
    database = sql_database(schema=postgres_db.schema).with_resources("chat_message")
    assert len(list(database)) == 10

    # make it fail on cursor
    os.environ["SOURCES__SQL_DATABASE__CHAT_MESSAGE__INCREMENTAL__CURSOR_PATH"] = "updated_at_x"
    table = sql_table(table="chat_message", schema=postgres_db.schema)
    with pytest.raises(ResourceExtractionError) as ext_ex:
        len(list(table))
    assert "`updated_at_x`" in str(ext_ex.value)
    with pytest.raises(ResourceExtractionError) as ext_ex:
        list(sql_database(schema=postgres_db.schema).with_resources("chat_message"))
    # other resources will be loaded, incremental is selective
    assert len(list(sql_database(schema=postgres_db.schema).with_resources("app_user"))) > 0


@pytest.mark.parametrize("backend", ["sqlalchemy", "pandas", "pyarrow"])
def test_sql_table_accepts_merge_and_primary_key_in_decorator(
    postgres_db: PostgresSourceDB, backend: TableBackend
) -> None:
    # setup
    os.environ["SOURCES__SQL_DATABASE__CREDENTIALS"] = postgres_db.engine.url.render_as_string(
        False
    )
    table = sql_table(
        table="chat_message",
        schema=postgres_db.schema,
        backend=backend,
        write_disposition="merge",
        primary_key=["id"],
        merge_key=["merge_id"],
    )
    # verify
    assert table.write_disposition == "merge"
    assert table._hints["primary_key"] == ["id"]
    assert table._hints["merge_key"] == ["merge_id"]

    # test that it overwrites the reflected key
    # use strictest reflection level and resolve_foreign keys to get all original columns properties
    table = sql_table(
        table="app_user",
        backend=backend,
        schema=postgres_db.schema,
        write_disposition="merge",
        reflection_level="full",
        resolve_foreign_keys=True,
        primary_key="created_at",
    )

    pipeline = make_pipeline("duckdb")
    pipeline.extract(table)
    assert pipeline.default_schema.tables["app_user"]["columns"]["created_at"]["primary_key"]
    assert not pipeline.default_schema.tables["app_user"]["columns"]["id"].get("primary_key", False)


@pytest.mark.parametrize("backend", ["sqlalchemy", "pandas", "pyarrow"])
@pytest.mark.parametrize("add_new_columns", [True, False])
def test_text_query_adapter(
    postgres_db: PostgresSourceDB, backend: TableBackend, add_new_columns: bool
) -> None:
    from dlt.common.libs.sql_alchemy import Table, sqltypes, sa, Engine, TextClause
    from dlt.sources.sql_database.helpers import SelectAny
    from dlt.extract.incremental import Incremental

    def new_columns(table: Table) -> None:
        required_columns = [
            ("add_int", sqltypes.BigInteger, {"nullable": True}),
            ("add_text", sqltypes.Text, {"default": None, "nullable": True}),
        ]
        for col_name, col_type, col_kwargs in required_columns:
            if col_name not in table.c:
                table.append_column(sa.Column(col_name, col_type, **col_kwargs))

    last_query: str = None

    def query_adapter(
        query: SelectAny, table: Table, incremental: Optional[Incremental[Any]], engine: Engine
    ) -> TextClause:
        nonlocal last_query

        if incremental and incremental.start_value is not None:
            t_query = sa.text(
                f"SELECT *, 1 as add_int, 'const' as add_text FROM {table.fullname} WHERE"
                f" {incremental.cursor_path} > :start_value"
            ).bindparams(**{"start_value": incremental.start_value})
        else:
            t_query = sa.text(f"SELECT *, 1 as add_int, 'const' as add_text FROM {table.fullname}")

        last_query = str(t_query)
        return t_query

    read_table = sql_table(
        table="chat_channel",
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        reflection_level="full",
        backend=backend,
        table_adapter_callback=new_columns if add_new_columns else None,
        query_adapter_callback=query_adapter,
        incremental=dlt.sources.incremental("updated_at"),
    )

    pipeline = make_pipeline("duckdb")
    info = pipeline.run(read_table)
    assert_load_info(info)
    assert "chat_channel" in last_query
    assert "WHERE" not in last_query

    chn_count = load_table_counts(pipeline, "chat_channel")["chat_channel"]
    assert chn_count > 0

    chat_channel_schema = pipeline.default_schema.get_table("chat_channel")
    # print(pipeline.default_schema.to_pretty_yaml())
    assert "add_int" in chat_channel_schema["columns"]
    assert chat_channel_schema["columns"]["add_int"]["data_type"] == "bigint"
    assert chat_channel_schema["columns"]["add_text"]["data_type"] == "text"

    info = pipeline.run(read_table)
    assert "WHERE updated_at > :start_value" in last_query
    # no msgs were loaded, incremental got correctly rendered
    assert load_table_counts(pipeline, "chat_channel")["chat_channel"] == chn_count


@pytest.mark.parametrize("backend", ["sqlalchemy", "pandas", "pyarrow"])
def test_computed_column(postgres_db: PostgresSourceDB, backend: TableBackend) -> None:
    from dlt.common.libs.sql_alchemy import Table, sa, sqltypes
    from dlt.sources.sql_database.helpers import SelectAny

    def add_max_timestamp(table: Table) -> SelectAny:
        computed_max_timestamp = sa.sql.type_coerce(
            sa.func.greatest(table.c.created_at, table.c.updated_at),
            sqltypes.DateTime,
        ).label("max_timestamp")
        subquery = sa.select(*table.c, computed_max_timestamp).subquery()
        return subquery

    read_table = sql_table(
        table="chat_message",
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        reflection_level="full",
        backend=backend,
        table_adapter_callback=add_max_timestamp,
        incremental=dlt.sources.incremental("max_timestamp"),
    )

    pipeline = make_pipeline("duckdb")
    info = pipeline.run(read_table)
    assert_load_info(info)

    msg_count = load_table_counts(pipeline, "chat_message")["chat_message"]
    assert msg_count > 0

    chat_channel_schema = pipeline.default_schema.get_table("chat_message")
    # print(pipeline.default_schema.to_pretty_yaml())
    assert "max_timestamp" in chat_channel_schema["columns"]
    assert chat_channel_schema["columns"]["max_timestamp"]["data_type"] == "timestamp"

    info = pipeline.run(read_table)
    # no msgs were loaded, incremental got correctly rendered
    assert load_table_counts(pipeline, "chat_message")["chat_message"] == msg_count


def test_remove_nullability(postgres_db: PostgresSourceDB) -> None:
    read_table = sql_table(
        table="chat_message",
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        reflection_level="full_with_precision",
        table_adapter_callback=remove_nullability_adapter,
    )
    table_schema = read_table.compute_table_schema()
    for column in table_schema["columns"].values():
        assert "nullability" not in column

    # also works for subquery
    def make_subquery(table):
        return remove_nullability_adapter(table.select().subquery())

    read_table = sql_table(
        table="chat_message",
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        reflection_level="full_with_precision",
        table_adapter_callback=make_subquery,
    )

    table_schema = read_table.compute_table_schema()
    for column in table_schema["columns"].values():
        assert "nullability" not in column

    data = list(read_table)
    assert len(data) == postgres_db.table_infos["chat_message"]["row_count"]


def test_remove_nullability_pyarrow_primary_key_does_not_warn(
    postgres_db: PostgresSourceDB, caplog: Any
) -> None:
    read_table = sql_table(
        table="chat_message",
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        backend="pyarrow",
        reflection_level="full_with_precision",
        table_adapter_callback=remove_nullability_adapter,
    )

    table_schema = read_table.compute_table_schema()
    id_column = table_schema["columns"]["id"]
    assert id_column["primary_key"] is True
    assert id_column["nullable"] is False

    pipeline = make_pipeline("duckdb")
    with capture_dlt_logger(caplog) as caplog:
        pipeline.run(read_table)

    warning_messages = [
        record.message
        for record in caplog.records
        if "when merging arrow schema" in record.message
    ]
    assert warning_messages == []


@pytest.mark.parametrize("backend", ["sqlalchemy", "pandas", "pyarrow", "connectorx"])
@pytest.mark.parametrize("row_order", ["asc", "desc", None])
@pytest.mark.parametrize("last_value_func", [min, max, lambda x: max(x)])
def test_load_sql_table_resource_incremental_end_value(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
    row_order: TSortOrder,
    last_value_func: Any,
) -> None:
    start_id = postgres_db.table_infos["chat_message"]["ids"][0]
    end_id = postgres_db.table_infos["chat_message"]["ids"][-1] // 2

    if last_value_func is min:
        start_id, end_id = end_id, start_id

    @dlt.source
    def sql_table_source() -> List[DltResource]:
        return [
            sql_table(
                credentials=postgres_db.credentials,
                schema=postgres_db.schema,
                table="chat_message",
                backend=backend,
                incremental=dlt.sources.incremental(
                    "id",
                    initial_value=start_id,
                    end_value=end_id,
                    row_order=row_order,
                    last_value_func=last_value_func,
                ),
            )
        ]

    try:
        rows = list(sql_table_source())
    except Exception as exc:
        if isinstance(exc.__context__, NotImplementedError):
            pytest.skip("Test skipped due to: " + str(exc.__context__))
        raise
    # half of the records loaded -1 record. end values is non inclusive
    assert data_item_length(rows) == abs(end_id - start_id)
    # check first and last id to see if order was applied
    if backend == "sqlalchemy":
        if row_order == "asc" and last_value_func is max:
            assert rows[0]["id"] == start_id
            assert rows[-1]["id"] == end_id - 1  # non inclusive
        if row_order == "desc" and last_value_func is max:
            assert rows[0]["id"] == end_id - 1  # non inclusive
            assert rows[-1]["id"] == start_id
        if row_order == "asc" and last_value_func is min:
            assert rows[0]["id"] == start_id
            assert (
                rows[-1]["id"] == end_id + 1
            )  # non inclusive, but + 1 because last value func is min
        if row_order == "desc" and last_value_func is min:
            assert (
                rows[0]["id"] == end_id + 1
            )  # non inclusive, but + 1 because last value func is min
            assert rows[-1]["id"] == start_id


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("defer_table_reflect", (False, True))
def test_load_sql_table_resource_select_columns(
    postgres_db: PostgresSourceDB, defer_table_reflect: bool, backend: TableBackend
) -> None:
    # get chat messages with content column removed
    chat_messages = sql_table(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table="chat_message",
        defer_table_reflect=defer_table_reflect,
        table_adapter_callback=lambda table: table._columns.remove(table.columns["content"]),  # type: ignore[attr-defined]
        backend=backend,
    )
    pipeline = make_pipeline("duckdb")
    load_info = pipeline.run(chat_messages)
    assert_load_info(load_info)
    assert_row_counts(pipeline, postgres_db, ["chat_message"])
    assert "content" not in pipeline.default_schema.tables["chat_message"]["columns"]


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("defer_table_reflect", (False, True))
def test_load_sql_table_source_select_columns(
    postgres_db: PostgresSourceDB, defer_table_reflect: bool, backend: TableBackend
) -> None:
    mod_tables: Set[str] = set()

    def adapt(table) -> None:
        mod_tables.add(table)
        if table.name == "chat_message":
            table._columns.remove(table.columns["content"])

    # get chat messages with content column removed
    all_tables = sql_database(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        defer_table_reflect=defer_table_reflect,
        table_names=(list(postgres_db.table_infos.keys()) if defer_table_reflect else None),
        table_adapter_callback=adapt,
        backend=backend,
    )
    pipeline = make_pipeline("duckdb")
    load_info = pipeline.run(all_tables)
    assert_load_info(load_info)
    assert_row_counts(pipeline, postgres_db)
    assert "content" not in pipeline.default_schema.tables["chat_message"]["columns"]


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("reflection_level", ["full", "full_with_precision"])
@pytest.mark.parametrize("with_defer", [True, False])
def test_extract_without_pipeline(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
    with_defer: bool,
) -> None:
    # make sure that we can evaluate tables without pipeline
    source = sql_database(
        credentials=postgres_db.credentials,
        table_names=["has_precision", "app_user", "chat_message", "chat_channel"],
        schema=postgres_db.schema,
        reflection_level=reflection_level,
        defer_table_reflect=with_defer,
        backend=backend,
    )
    assert len(list(source)) > 0


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
@pytest.mark.parametrize("with_defer", [False, True])
@pytest.mark.parametrize("standalone_resource", [True, False])
def test_reflection_levels(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
    with_defer: bool,
    standalone_resource: bool,
) -> None:
    """Test all reflection, correct schema is inferred"""

    def prepare_source():
        if standalone_resource:

            @dlt.source
            def dummy_source():
                yield sql_table(
                    credentials=postgres_db.credentials,
                    schema=postgres_db.schema,
                    table="has_precision",
                    backend=backend,
                    defer_table_reflect=with_defer,
                    reflection_level=reflection_level,
                )
                yield sql_table(
                    credentials=postgres_db.credentials,
                    schema=postgres_db.schema,
                    table="app_user",
                    backend=backend,
                    defer_table_reflect=with_defer,
                    reflection_level=reflection_level,
                )

            return dummy_source()

        return sql_database(
            credentials=postgres_db.credentials,
            table_names=["has_precision", "app_user"],
            schema=postgres_db.schema,
            reflection_level=reflection_level,
            defer_table_reflect=with_defer,
            backend=backend,
        )

    source = prepare_source()

    pipeline = make_pipeline("duckdb")
    pipeline.extract(source)

    schema = pipeline.default_schema
    assert "has_precision" in schema.tables

    col_names = [col["name"] for col in schema.tables["has_precision"]["columns"].values()]
    expected_col_names = [col["name"] for col in PRECISION_COLUMNS]

    # on sqlalchemy json col is not written to schema if no types are discovered
    # nested types are converted into nested tables, not columns
    if backend == "sqlalchemy" and reflection_level == "minimal":
        expected_col_names = [
            col for col in expected_col_names if col not in ("json_col", "array_col")
        ]

    assert col_names == expected_col_names

    # TODO move to separate test
    # in `sql_source_db`,  column `id` from table `app_user` is a primary key
    # primary key hint should always be reflected
    pk_col = schema.tables["app_user"]["columns"]["id"]
    assert pk_col["primary_key"] is True

    if reflection_level == "minimal":
        resource_cols = source.resources["has_precision"].compute_table_schema()["columns"]
        schema_cols = pipeline.default_schema.tables["has_precision"]["columns"]
        # We should have all column names on resource hints after extract but no data type or precision
        for col, schema_col in zip(resource_cols.values(), schema_cols.values()):
            assert col.get("data_type") is None
            assert col.get("precision") is None
            assert col.get("scale") is None
            if backend == "sqlalchemy":  # Data types are inferred from pandas/arrow during extract
                assert schema_col.get("data_type") is None

    pipeline.normalize()
    # Check with/out precision after normalize
    schema_cols = pipeline.default_schema.tables["has_precision"]["columns"]
    if reflection_level == "full":
        # Columns have data type set
        assert_no_precision_columns(schema_cols, backend, False)

    elif reflection_level == "full_with_precision":
        # Columns have data type and precision scale set
        assert_precision_columns(schema_cols, backend, False)


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
@pytest.mark.parametrize("with_defer", [False, True])
@pytest.mark.parametrize("standalone_resource", [True, False])
@pytest.mark.parametrize("resolve_foreign_keys", [True, False])
def test_reflect_foreign_keys_as_table_references(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
    with_defer: bool,
    standalone_resource: bool,
    resolve_foreign_keys: bool,
) -> None:
    """Test all reflection, correct schema is inferred"""

    def prepare_source():
        if standalone_resource:

            @dlt.source
            def dummy_source():
                yield sql_table(
                    credentials=postgres_db.credentials,
                    schema=postgres_db.schema,
                    table="has_composite_foreign_key",
                    backend=backend,
                    defer_table_reflect=with_defer,
                    reflection_level=reflection_level,
                    resolve_foreign_keys=resolve_foreign_keys,
                )
                yield sql_table(  # Has no foreign keys
                    credentials=postgres_db.credentials,
                    schema=postgres_db.schema,
                    table="app_user",
                    backend=backend,
                    defer_table_reflect=with_defer,
                    reflection_level=reflection_level,
                    resolve_foreign_keys=resolve_foreign_keys,
                )
                yield sql_table(
                    credentials=postgres_db.credentials,
                    schema=postgres_db.schema,
                    table="chat_message",
                    backend=backend,
                    defer_table_reflect=with_defer,
                    reflection_level=reflection_level,
                    resolve_foreign_keys=resolve_foreign_keys,
                )

            return dummy_source()

        return sql_database(
            credentials=postgres_db.credentials,
            table_names=["has_composite_foreign_key", "app_user", "chat_message"],
            schema=postgres_db.schema,
            reflection_level=reflection_level,
            defer_table_reflect=with_defer,
            backend=backend,
            resolve_foreign_keys=resolve_foreign_keys,
        )

    source = prepare_source()

    pipeline = make_pipeline("duckdb")
    pipeline.extract(source)

    schema = pipeline.default_schema
    # Verify tables have references hints set up
    app_user = schema.tables["app_user"]
    assert app_user.get("references") is None

    chat_message = schema.tables["chat_message"]
    if not resolve_foreign_keys:
        assert chat_message.get("references") is None
    else:
        assert sorted(chat_message["references"], key=lambda x: x["referenced_table"]) == [
            {"columns": ["user_id"], "referenced_columns": ["id"], "referenced_table": "app_user"},
            {
                "columns": ["channel_id"],
                "referenced_columns": ["id"],
                "referenced_table": "chat_channel",
            },
        ]

    has_composite_foreign_key = schema.tables["has_composite_foreign_key"]
    if not resolve_foreign_keys:
        assert has_composite_foreign_key.get("references") is None

    else:
        assert has_composite_foreign_key["references"] == [
            {
                "columns": ["other_a", "other_b", "other_c"],
                "referenced_columns": ["a", "b", "c"],
                "referenced_table": "has_composite_key",
            }
        ]


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("standalone_resource", [True, False])
def test_type_adapter_callback(
    postgres_db: PostgresSourceDB, backend: TableBackend, standalone_resource: bool
) -> None:
    def conversion_callback(t):
        if isinstance(t, sa.JSON):
            return sa.Text
        elif hasattr(sa, "Double") and isinstance(t, sa.Double):
            return sa.BIGINT
        return t

    common_kwargs = dict(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        backend=backend,
        type_adapter_callback=conversion_callback,
        reflection_level="full",
    )

    if standalone_resource:
        source = sql_table(
            table="has_precision",
            **common_kwargs,  # type: ignore[arg-type]
        )
    else:
        source = sql_database(  # type: ignore[assignment]
            table_names=["has_precision"],
            **common_kwargs,  # type: ignore[arg-type]
        )

    pipeline = make_pipeline("duckdb")
    pipeline.extract(source)

    schema = pipeline.default_schema
    table = schema.tables["has_precision"]
    assert table["columns"]["json_col"]["data_type"] == "text"
    assert (
        table["columns"]["float_col"]["data_type"] == "bigint"
        if hasattr(sa, "Double")
        else "double"
    )


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "connectorx"])
def test_json_documents_with_different_keys_scd2(
    postgres_db: PostgresSourceDB, backend: TableBackend
) -> None:
    """JSON documents are loaded as they are and do not gain the keys of the other documents in
    the batch, so `scd2` does not retire unchanged rows when a new document brings new keys.
    """
    docs_table = sa.Table(
        "json_docs",
        sa.MetaData(schema=postgres_db.schema),
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("doc", JSONB),
    )
    docs: Dict[int, Any] = {1: {"a": 1}, 2: {"b": [{"x": 1}, {"y": 2}]}}
    pipeline = make_pipeline("duckdb")

    def insert_and_load(new_docs: Dict[int, Any]) -> None:
        with postgres_db.engine.begin() as conn:
            conn.execute(docs_table.insert(), [{"id": k, "doc": v} for k, v in new_docs.items()])
        docs.update(new_docs)

        table = sql_table(
            postgres_db.engine, table="json_docs", schema=postgres_db.schema, backend=backend
        )
        if backend == "sqlalchemy":
            table.apply_hints(write_disposition={"disposition": "merge", "strategy": "scd2"})
        else:
            # tabular data gets its row hash from a transform, which hashes the serialized json
            table.add_map(add_row_hash_to_table("row_hash"))
            table.apply_hints(
                write_disposition={
                    "disposition": "merge",
                    "strategy": "scd2",
                    "row_version_column_name": "row_hash",
                }
            )
        assert_load_info(pipeline.run(table))

        rows = load_tables_to_dicts(pipeline, "json_docs")["json_docs"]
        # every document has exactly one version and is loaded as it is
        assert all(row["_dlt_valid_to"] is None for row in rows)
        assert {row["id"]: json.loads(row["doc"]) for row in rows} == docs
        assert len(rows) == len(docs)

    docs_table.create(postgres_db.engine)
    try:
        insert_and_load(docs.copy())
        # a document with a new key must not change the documents loaded before
        insert_and_load({3: {"c": "new key"}})
    finally:
        docs_table.drop(postgres_db.engine)


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize(
    "table_name,nullable", (("has_precision", False), ("has_precision_nullable", True))
)
def test_all_types_with_precision_hints(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
    table_name: str,
    nullable: bool,
) -> None:
    source = sql_database(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        reflection_level="full_with_precision",
        backend=backend,
    )

    pipeline = make_pipeline("duckdb")

    # add JSON unwrap for connectorx
    if backend == "connectorx":
        source.resources[table_name].add_map(unwrap_json_connector_x("json_col"))
    pipeline.extract(source, loader_file_format="parquet")
    pipeline.normalize()
    info = pipeline.load()
    assert_load_info(info)

    schema = pipeline.default_schema
    table = schema.tables[table_name]
    assert_precision_columns(table["columns"], backend, nullable)
    assert_schema_on_data(
        table,
        load_tables_to_dicts(pipeline, table_name)[table_name],
        nullable,
        backend in ["sqlalchemy", "pyarrow"],
    )


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize(
    "table_name,nullable", (("has_precision", False), ("has_precision_nullable", True))
)
def test_all_types_no_precision_hints(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
    table_name: str,
    nullable: bool,
) -> None:
    source = sql_database(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        reflection_level="full",
        backend=backend,
    )

    pipeline = make_pipeline("duckdb")

    # add JSON unwrap for connectorx
    if backend == "connectorx":
        source.resources[table_name].add_map(unwrap_json_connector_x("json_col"))
    pipeline.extract(source, loader_file_format="parquet")
    pipeline.normalize()
    pipeline.load()

    schema = pipeline.default_schema
    # print(pipeline.default_schema.to_pretty_yaml())
    table = schema.tables[table_name]
    assert_no_precision_columns(table["columns"], backend, nullable)
    assert_schema_on_data(
        table,
        load_tables_to_dicts(pipeline, table_name)[table_name],
        nullable,
        backend in ["sqlalchemy", "pyarrow"],
    )


@pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy"])
def test_null_column_warning(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
    mocker: MockerFixture,
) -> None:
    source = (
        sql_database(
            credentials=postgres_db.credentials,
            schema=postgres_db.schema,
            reflection_level="minimal",
            backend=backend,
            chunk_size=10,
        )
        .with_resources("app_user")
        .add_limit(1)
    )

    logger_spy = mocker.spy(logger, "warning")

    pipeline = dlt.pipeline(
        pipeline_name="blabla", destination="duckdb", dataset_name="anuuns_test"
    )
    pipeline.run(source)
    assert pipeline.last_trace.last_normalize_info.row_counts["app_user"] == 10

    logger_spy.assert_called()
    assert logger_spy.call_count == 1
    expected_warning = (
        "columns in table 'app_user' did not receive any data during this load "
        "and therefore could not have their types inferred:\n"
        "  - empty_col"
    )
    assert expected_warning in logger_spy.call_args_list[0][0][0]
    # reflected column is preserved in schema for both backends, just without type info
    empty_col = pipeline.default_schema.get_table("app_user")["columns"]["empty_col"]
    assert "data_type" not in empty_col
    assert "x-normalizer" not in empty_col

    def add_value_to_empty_col(
        query, table, incremental=None, engine=None
    ) -> sa.sql.elements.TextClause:
        if table.name == "app_user":
            t_query = sa.text(
                "SELECT id, email, display_name, created_at, updated_at, 'constant_value' as"
                f" empty_col FROM {table.fullname}"
            )
        else:
            t_query = query

        return t_query

    source = (
        sql_database(
            credentials=postgres_db.credentials,
            schema=postgres_db.schema,
            reflection_level="minimal",
            backend=backend,
            chunk_size=10,
            query_adapter_callback=add_value_to_empty_col,
        )
        .with_resources("app_user")
        .add_limit(1)
    )

    logger_spy.reset_mock()
    pipeline.run(source)
    assert pipeline.last_trace.last_normalize_info.row_counts["app_user"] == 10

    assert logger_spy.call_count == 0
    assert (
        "x-normalizer" not in pipeline.default_schema.get_table("app_user")["columns"]["empty_col"]
    )
    assert (
        pipeline.default_schema.get_table("app_user")["columns"]["empty_col"]["data_type"] == "text"
    )


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_incremental_composite_primary_key_from_table(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
) -> None:
    resource = sql_table(
        credentials=postgres_db.credentials,
        table="has_composite_key",
        schema=postgres_db.schema,
        backend=backend,
    )

    assert resource.incremental.primary_key == ["a", "b", "c"]


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("upfront_incremental", (True, False))
@pytest.mark.parametrize("incremental_primary_key", [None, ()])
def test_set_primary_key_deferred_incremental(
    postgres_db: PostgresSourceDB,
    upfront_incremental: bool,
    backend: TableBackend,
    incremental_primary_key: Optional[tuple[str, ...]],
) -> None:
    # this tests dynamically adds primary key to resource and as consequence to incremental
    # when incremental_primary_key is None, table pk should be inherited
    # when incremental_primary_key is (), dedup is explicitly disabled and must not be overridden
    updated_at = dlt.sources.incremental(
        "updated_at", primary_key=incremental_primary_key
    )  # type: ignore[var-annotated]
    resource = sql_table(
        credentials=postgres_db.credentials,
        table="chat_message",
        schema=postgres_db.schema,
        defer_table_reflect=True,
        incremental=updated_at if upfront_incremental else None,
        backend=backend,
    )

    resource.apply_hints(incremental=None if upfront_incremental else updated_at)

    # wrapper pk before extraction: None for upfront (inner not yet set on wrapper),
    # synced from inner for apply_hints path
    if upfront_incremental or incremental_primary_key is None:
        assert resource.incremental.primary_key is None
    else:
        assert resource.incremental.primary_key == incremental_primary_key

    def _assert_incremental(item):
        _r = dlt.current.resource()
        if len(item) == 0:
            # hints not yet applied (with_hints processed by extractor after this step)
            assert _r.incremental.primary_key == incremental_primary_key
            assert _r.incremental._incremental.primary_key == incremental_primary_key
        else:
            # after with_hints applied, _set_hints propagated resource pk
            if incremental_primary_key is None:
                assert _r.incremental.primary_key == ["id"]
                assert _r.incremental._incremental.primary_key == ["id"]
            else:
                assert _r.incremental.primary_key == ()
                assert _r.incremental._incremental.primary_key == ()
        return item

    pipeline = make_pipeline("duckdb")
    # must evaluate resource for primary key to be set
    pipeline.extract(resource.add_step(_assert_incremental))  # type: ignore[arg-type]

    if incremental_primary_key is None:
        assert resource.incremental.primary_key == ["id"]
        assert resource.incremental._incremental.primary_key == ["id"]
        assert resource.incremental._incremental._make_or_get_transformer(
            JsonIncremental
        )._primary_key == ["id"]
        assert resource.incremental._incremental._make_or_get_transformer(
            ArrowIncremental
        )._primary_key == ["id"]
    else:
        # primary_key=() must survive — dedup stays disabled
        assert resource.incremental._incremental.primary_key == ()
        assert (
            resource.incremental._incremental._make_or_get_transformer(
                JsonIncremental
            ).boundary_deduplication
            is False
        )
        assert (
            resource.incremental._incremental._make_or_get_transformer(
                ArrowIncremental
            ).boundary_deduplication
            is False
        )


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_deferred_reflect_in_source(postgres_db: PostgresSourceDB, backend: TableBackend) -> None:
    source = sql_database(
        credentials=postgres_db.credentials,
        table_names=["has_precision", "chat_message"],
        schema=postgres_db.schema,
        reflection_level="full_with_precision",
        defer_table_reflect=True,
        backend=backend,
    )
    # mock the right json values for backends not supporting it
    if backend in ("connectorx", "pandas"):
        source.resources["has_precision"].add_map(mock_json_column("json_col"))
        source.resources["has_precision"].add_map(mock_array_column("array_col"))

    # no columns in both tables
    assert source.has_precision.columns == {}
    assert source.chat_message.columns == {}

    pipeline = make_pipeline("duckdb")
    pipeline.extract(source, loader_file_format="insert_values")
    # use insert values to convert parquet into INSERT
    pipeline.normalize()
    pipeline.load()
    precision_table = pipeline.default_schema.get_table("has_precision")
    assert_precision_columns(
        precision_table["columns"],
        backend,
        nullable=False,
    )
    assert_schema_on_data(
        precision_table,
        load_tables_to_dicts(pipeline, "has_precision")["has_precision"],
        True,
        backend in ["sqlalchemy", "pyarrow"],
    )
    assert len(source.chat_message.columns) > 0  # type: ignore[arg-type]
    assert source.chat_message.compute_table_schema()["columns"]["id"]["primary_key"] is True


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_deferred_reflect_no_source_connect(backend: TableBackend) -> None:
    source = sql_database(
        credentials="mysql+pymysql://test@test/test",
        table_names=["has_precision", "chat_message"],
        schema="schema",
        reflection_level="full_with_precision",
        defer_table_reflect=True,
        backend=backend,
    )

    # no columns in both tables
    assert source.has_precision.columns == {}
    assert source.chat_message.columns == {}


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_deferred_reflect_in_resource(postgres_db: PostgresSourceDB, backend: TableBackend) -> None:
    table = sql_table(
        credentials=postgres_db.credentials,
        table="has_precision",
        schema=postgres_db.schema,
        reflection_level="full_with_precision",
        defer_table_reflect=True,
        backend=backend,
    )
    # mock the right json values for backends not supporting it
    if backend in ("connectorx", "pandas"):
        table.add_map(mock_json_column("json_col"))
        table.add_map(mock_array_column("array_col"))

    # no columns in both tables
    assert table.columns == {}

    pipeline = make_pipeline("duckdb")
    pipeline.extract(table, loader_file_format="insert_values")
    # use insert values to convert parquet into INSERT
    pipeline.normalize()
    pipeline.load()
    precision_table = pipeline.default_schema.get_table("has_precision")
    assert_precision_columns(
        precision_table["columns"],
        backend,
        nullable=False,
    )
    assert_schema_on_data(
        precision_table,
        load_tables_to_dicts(pipeline, "has_precision")["has_precision"],
        True,
        backend in ["sqlalchemy", "pyarrow"],
    )


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_sql_table_incremental_datetime_ntz(
    postgres_db: PostgresSourceDB, backend: TableBackend
) -> None:
    # import sqlalchemy with minimum required version only for connectorx backend
    if backend == "connectorx":
        pytest.importorskip("sqlalchemy", minversion="2.0")

    table = sql_table(
        credentials=postgres_db.credentials,
        table="has_precision",
        schema=postgres_db.schema,
        backend=backend,
        incremental=dlt.sources.incremental(
            "datetime_ntz_col",
            initial_value=ensure_pendulum_datetime("1999-01-01T00:00:00Z").naive(),
            row_order="asc",
            range_start="open",
        ),
        chunk_size=10,
    )

    pipeline = make_pipeline("duckdb")
    info = postgres_db.table_infos["has_precision"]
    assert_incremental_chunks(
        pipeline,
        table,
        "datetime_ntz_col",
        timezone=False,
        row_count=info["row_count"],
        cursor_values=[row["datetime_ntz_col"] for row in info["rows"]],
    )


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_sql_table_incremental_datetime_tz(
    postgres_db: PostgresSourceDB, backend: TableBackend
) -> None:
    # import sqlalchemy with minimum required version only for connectorx backend
    if backend == "connectorx":
        pytest.importorskip("sqlalchemy", minversion="2.0")

    table = sql_table(
        credentials=postgres_db.credentials,
        table="has_precision",
        schema=postgres_db.schema,
        backend=backend,
        incremental=dlt.sources.incremental(
            "datetime_tz_col",
            initial_value=ensure_pendulum_datetime("1999-01-01T00:00:00+00:00"),
            row_order="asc",
            range_start="open",
        ),
        chunk_size=10,
    )

    pipeline = make_pipeline("duckdb")
    info = postgres_db.table_infos["has_precision"]
    assert_incremental_chunks(
        pipeline,
        table,
        "datetime_tz_col",
        timezone=True,
        row_count=info["row_count"],
        cursor_values=[row["datetime_tz_col"] for row in info["rows"]],
    )


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_sql_table_from_view(postgres_db: PostgresSourceDB, backend: TableBackend) -> None:
    """View can be extract by sql_table without any reflect flags"""
    table = sql_table(
        credentials=postgres_db.credentials,
        table="chat_message_view",
        schema=postgres_db.schema,
        backend=backend,
        # use minimal level so we infer types from DATA
        reflection_level="minimal",
        incremental=dlt.sources.incremental("_created_at"),
    )

    pipeline = make_pipeline("duckdb")
    info = pipeline.run(table)
    assert_load_info(info)

    assert_row_counts(pipeline, postgres_db, ["chat_message_view"])
    assert "content" in pipeline.default_schema.tables["chat_message_view"]["columns"]
    assert "_created_at" in pipeline.default_schema.tables["chat_message_view"]["columns"]
    db_data = load_tables_to_dicts(pipeline, "chat_message_view")["chat_message_view"]
    assert "content" in db_data[0]
    assert "_created_at" in db_data[0]


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_sql_database_include_views(postgres_db: PostgresSourceDB, backend: TableBackend) -> None:
    """include_view flag reflects and extracts views as tables"""
    source = sql_database(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        include_views=True,
        backend=backend,
    )

    pipeline = make_pipeline("duckdb")
    pipeline.run(source)

    assert_row_counts(pipeline, postgres_db, include_views=True)


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_sql_database_include_view_in_table_names(
    postgres_db: PostgresSourceDB, backend: TableBackend
) -> None:
    """Passing a view explicitly in table_names should reflect it, regardless of include_views flag"""
    source = sql_database(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table_names=["app_user", "chat_message_view"],
        include_views=False,
        backend=backend,
    )

    pipeline = make_pipeline("duckdb")
    pipeline.run(source)

    assert_row_counts(pipeline, postgres_db, ["app_user", "chat_message_view"])


@pytest.mark.parametrize("backend", ["pyarrow", "pandas", "sqlalchemy"])
@pytest.mark.parametrize("standalone_resource", [True, False])
@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_infer_unsupported_types(
    postgres_db_unsupported_types: PostgresSourceDB,
    backend: TableBackend,
    reflection_level: ReflectionLevel,
    standalone_resource: bool,
) -> None:
    common_kwargs = dict(
        credentials=postgres_db_unsupported_types.credentials,
        schema=postgres_db_unsupported_types.schema,
        reflection_level=reflection_level,
        backend=backend,
    )
    if standalone_resource:

        @dlt.source
        def dummy_source():
            yield sql_table(
                **common_kwargs,  # type: ignore[arg-type]
                table="has_unsupported_types",
            )

        source = dummy_source()
        source.max_table_nesting = 0
    else:
        source = sql_database(
            **common_kwargs,  # type: ignore[arg-type]
            table_names=["has_unsupported_types"],
        )
        source.max_table_nesting = 0

    pipeline = make_pipeline("duckdb")
    pipeline.extract(source)
    pipeline.normalize()
    pipeline.load()

    assert_row_counts(pipeline, postgres_db_unsupported_types, ["has_unsupported_types"])

    schema = pipeline.default_schema
    assert "has_unsupported_types" in schema.tables

    rows = load_tables_to_dicts(pipeline, "has_unsupported_types")["has_unsupported_types"]

    if backend == "pyarrow":
        assert isinstance(rows[0]["supported_text"], str)
        assert isinstance(rows[0]["supported_int"], int)


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("defer_table_reflect", (False, True))
def test_sql_database_included_columns(
    postgres_db: PostgresSourceDB, backend: TableBackend, defer_table_reflect: bool
) -> None:
    # include only some columns from the table
    os.environ["SOURCES__SQL_DATABASE__CHAT_MESSAGE__INCLUDED_COLUMNS"] = json.dumps(
        ["id", "created_at"]
    )

    source = sql_database(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table_names=["chat_message"],
        reflection_level="full",
        defer_table_reflect=defer_table_reflect,
        backend=backend,
    )

    pipeline = make_pipeline("duckdb")
    pipeline.run(source)

    schema = pipeline.default_schema
    schema_cols = set(
        col
        for col in schema.get_table_columns("chat_message", include_incomplete=True)
        if not col.startswith("_dlt_")
    )
    assert schema_cols == {"id", "created_at"}

    assert_row_counts(pipeline, postgres_db, ["chat_message"])


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("defer_table_reflect", (False, True))
def test_sql_table_included_columns(
    postgres_db: PostgresSourceDB, backend: TableBackend, defer_table_reflect: bool
) -> None:
    source = sql_table(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table="chat_message",
        reflection_level="full",
        defer_table_reflect=defer_table_reflect,
        backend=backend,
        included_columns=["id", "created_at"],
    )

    pipeline = make_pipeline("duckdb")
    pipeline.run(source)

    schema = pipeline.default_schema
    schema_cols = set(
        col
        for col in schema.get_table_columns("chat_message", include_incomplete=True)
        if not col.startswith("_dlt_")
    )
    assert schema_cols == {"id", "created_at"}

    assert_row_counts(pipeline, postgres_db, ["chat_message"])


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
def test_sql_table_excluded_columns_freeze_then_full(
    postgres_db: PostgresSourceDB, backend: TableBackend
) -> None:
    """Load app_user with excluded nullable column and columns=freeze, then load without exclusion.

    First load excludes empty_col (nullable) so the schema only knows about the remaining
    columns. Second load without exclusion should trigger a freeze violation because the
    data now contains a column unknown to the schema.
    """
    from dlt.pipeline.exceptions import PipelineStepFailed

    pipeline = make_pipeline("duckdb")

    # first run: exclude nullable column, freeze should pass because schema is new
    table = sql_table(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table="app_user",
        reflection_level="full",
        backend=backend,
        excluded_columns=["empty_col"],
    )
    table.apply_hints(schema_contract={"columns": "freeze"})
    load_info = pipeline.run(table)
    assert_load_info(load_info)
    schema_cols = {
        col
        for col in pipeline.default_schema.get_table_columns("app_user", include_incomplete=True)
        if not col.startswith("_dlt_")
    }
    assert "empty_col" not in schema_cols

    # second run: no exclusion, data now has empty_col which is not in schema
    table = sql_table(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        table="app_user",
        reflection_level="full",
        backend=backend,
    )
    table.apply_hints(schema_contract={"columns": "freeze"})
    with pytest.raises(PipelineStepFailed) as py_exc:
        pipeline.run(table)
    assert isinstance(py_exc.value.__context__, (DataValidationError, ResourceExtractionError))


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("standalone_resource", [True, False])
def test_query_adapter_callback(
    postgres_db: PostgresSourceDB, backend: TableBackend, standalone_resource: bool
) -> None:
    from dlt.sources.sql_database.helpers import SelectAny
    from dlt.common.libs.sql_alchemy import Table

    def query_adapter_callback(query: SelectAny, table: Table) -> SelectAny:
        if table.name == "chat_channel":
            # Only select active channels
            return query.where(table.c.active.is_(True))
        # Use the original query for other tables
        return query

    common_kwargs = dict(
        credentials=postgres_db.credentials,
        schema=postgres_db.schema,
        reflection_level="full",
        backend=backend,
    )

    if standalone_resource:

        @dlt.source
        def dummy_source():
            yield sql_table(
                **common_kwargs,  # type: ignore[arg-type]
                table="chat_channel",
                query_adapter_callback=query_adapter_callback,
            )

            yield sql_table(
                **common_kwargs,  # type: ignore[arg-type]
                table="chat_message",
                query_adapter_callback=query_adapter_callback,
            )

        source = dummy_source()
    else:
        source = sql_database(
            **common_kwargs,  # type: ignore[arg-type]
            table_names=["chat_message", "chat_channel"],
            query_adapter_callback=query_adapter_callback,
        )

    pipeline = make_pipeline("duckdb")
    pipeline.extract(source)

    pipeline.normalize()
    pipeline.load()

    channel_rows = load_tables_to_dicts(pipeline, "chat_channel")["chat_channel"]
    assert channel_rows and all(row["active"] for row in channel_rows)

    # unfiltered table loads all rows
    assert_row_counts(pipeline, postgres_db, ["chat_message"])


def _get_uuid_type_params() -> List[Any]:
    """Build parametrize values for UUID column types.

    Always includes postgresql.UUID. Adds generic sa.Uuid on SA 2.0.
    """
    from sqlalchemy.dialects.postgresql import UUID as PG_UUID

    params = [pytest.param(PG_UUID(), id="pg_uuid")]
    if hasattr(sa, "Uuid"):
        params.append(pytest.param(sa.Uuid(), id="sa_uuid"))
    return params


@pytest.mark.parametrize("backend", ["pyarrow", "sqlalchemy", "pandas"])
@pytest.mark.parametrize("uuid_type", _get_uuid_type_params())
def test_pg_uuid_data_type(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
    uuid_type: sa.types.TypeEngine,
) -> None:
    """UUID as primary key must not create duplicates during merge due to casing mismatch.

    Reproduces the user case from #3299: initial load followed by incremental merge with
    both inserts and updates must not create duplicate rows.
    Tests both postgresql.UUID and generic sa.Uuid (SA 2.0).
    """
    import uuid as uuid_mod
    from datetime import datetime, timedelta

    temp_table_name = "test_uuid_" + uniq_id()
    temp_table = sa.Table(
        temp_table_name,
        postgres_db.metadata,
        # UUID is the primary key — reproduces the #3299 merge scenario
        sa.Column("guid", uuid_type, primary_key=True),
        sa.Column("name", sa.Text),
        sa.Column("updated_at", sa.DateTime, server_default=sa.func.now()),
    )
    temp_table.create(bind=postgres_db.engine)
    try:
        # insert initial rows with explicit timestamps
        base_ts = datetime(2024, 1, 1)
        initial_guids = [str(uuid_mod.uuid4()) for _ in range(5)]
        with postgres_db.engine.begin() as conn:
            for i, guid in enumerate(initial_guids):
                conn.execute(
                    temp_table.insert().values(
                        guid=guid,
                        name=f"user_{i}",
                        updated_at=base_ts + timedelta(seconds=i),
                    )
                )

        # reuse sql_table resource for both loads
        # use a datetime object for initial_value so pyarrow can coerce it to timestamp
        table = sql_table(
            credentials=postgres_db.credentials,
            table=temp_table_name,
            schema=postgres_db.schema,
            backend=backend,
            reflection_level="full",
            write_disposition="merge",
            primary_key="guid",
            incremental=dlt.sources.incremental("updated_at", initial_value=datetime(1999, 1, 1)),
        )

        # 1. initial full load with merge on UUID primary key
        pipeline = make_pipeline("duckdb")
        info = pipeline.run(table, loader_file_format="parquet")
        assert_load_info(info)

        # schema must map UUID to text
        guid_col = pipeline.default_schema.tables[temp_table_name]["columns"]["guid"]
        assert guid_col["data_type"] == "text"

        rows_after_initial = load_tables_to_dicts(pipeline, temp_table_name)[temp_table_name]
        assert len(rows_after_initial) == 5
        for row in rows_after_initial:
            uuid_mod.UUID(row["guid"])

        # 2. update 2 existing rows AND insert 5 new rows, then incremental merge
        # updated rows get new updated_at so they enter the incremental window
        update_ts = base_ts + timedelta(hours=1)
        with postgres_db.engine.begin() as conn:
            for i, guid in enumerate(initial_guids[:2]):
                conn.execute(
                    temp_table.update()
                    .where(temp_table.c.guid == guid)
                    .values(name=f"updated_user_{i}", updated_at=update_ts + timedelta(seconds=i))
                )
            for i in range(5):
                conn.execute(
                    temp_table.insert().values(
                        guid=str(uuid_mod.uuid4()),
                        name=f"new_user_{i}",
                        updated_at=update_ts + timedelta(seconds=10 + i),
                    )
                )

        info = pipeline.run(table, loader_file_format="parquet")
        assert_load_info(info)

        rows_after_merge = load_tables_to_dicts(pipeline, temp_table_name)[temp_table_name]
        # 5 initial + 5 new = 10 (updated rows merged, not duplicated)
        assert len(rows_after_merge) == 10

        # verify updated rows were merged correctly
        merged = {row["guid"]: row for row in rows_after_merge}
        for guid in initial_guids[:2]:
            matches = [g for g in merged if g.lower() == guid.lower()]
            assert len(matches) == 1, f"Expected 1 row for guid {guid}, got {len(matches)}"
            assert merged[matches[0]]["name"].startswith("updated_user_")
    finally:
        temp_table.drop(bind=postgres_db.engine)


@pytest.mark.parametrize("backend", ["sqlalchemy", "pyarrow", "pandas", "connectorx"])
@pytest.mark.parametrize("uuid_type", _get_uuid_type_params())
def test_pg_uuid_yields_str(
    postgres_db: PostgresSourceDB,
    backend: TableBackend,
    uuid_type: sa.types.TypeEngine,
) -> None:
    """The resource must yield UUID values as Python str, never uuid.UUID objects.

    Tests both postgresql.UUID and generic sa.Uuid (SA 2.0).
    """
    import uuid as uuid_mod

    if backend == "connectorx":
        pytest.importorskip("sqlalchemy", minversion="2.0")

    temp_table_name = "test_uuid_str_" + uniq_id()
    temp_table = sa.Table(
        temp_table_name,
        postgres_db.metadata,
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("guid", uuid_type),
    )
    temp_table.create(bind=postgres_db.engine)
    try:
        with postgres_db.engine.begin() as conn:
            for i in range(5):
                conn.execute(temp_table.insert().values(id=i, guid=str(uuid_mod.uuid4())))

        table = sql_table(
            credentials=postgres_db.credentials,
            table=temp_table_name,
            schema=postgres_db.schema,
            backend=backend,
            reflection_level="full",
        )

        all_uuids: List[str] = []
        for item in table:
            all_uuids.extend(assert_extracted_uuids_are_strings("guid", item))

        assert len(all_uuids) == 5
        for val in all_uuids:
            uuid_mod.UUID(val)  # validates well-formed
    finally:
        temp_table.drop(bind=postgres_db.engine)


def assert_row_counts(
    pipeline: dlt.Pipeline,
    postgres_db: PostgresSourceDB,
    tables: Optional[List[str]] = None,
    include_views: bool = False,
) -> None:
    if not tables:
        tables = [
            tbl_name
            for tbl_name, info in postgres_db.table_infos.items()
            if include_views or not info["is_view"]
        ]
    dest_counts = load_table_counts(pipeline, *tables)
    for table in tables:
        info = postgres_db.table_infos[table]
        assert (
            dest_counts[table] == info["row_count"]
        ), f"Table {table} counts do not match with the source"


def assert_precision_columns(
    columns: TTableSchemaColumns, backend: TableBackend, nullable: bool
) -> None:
    actual = deepcopy(list(columns.values()))
    expected = NULL_PRECISION_COLUMNS if nullable else NOT_NULL_PRECISION_COLUMNS
    # always has nullability set and always has hints
    expected = cast(List[TColumnSchema], deepcopy(expected))
    if backend == "sqlalchemy":
        expected = remove_timestamp_precision(expected)
        actual = remove_dlt_columns(actual)
    elif backend == "pyarrow":
        expected = add_default_arrow_decimal_precision(expected)
    elif backend == "pandas":
        expected = remove_timestamp_precision(expected, with_timestamps=False)
    elif backend == "connectorx":
        # connector x emits 32 precision which gets merged with sql alchemy schema
        del actual[0]["precision"]
        expected = add_default_arrow_decimal_precision(expected, is_connectorx=True)
    assert actual == expected


def assert_no_precision_columns(
    columns: TTableSchemaColumns, backend: TableBackend, nullable: bool
) -> None:
    actual = deepcopy(list(columns.values()))
    # we always infer and emit nullability
    expected = deepcopy(NULL_NO_PRECISION_COLUMNS if nullable else NOT_NULL_NO_PRECISION_COLUMNS)
    if backend == "pyarrow":
        expected = cast(
            List[TColumnSchema],
            deepcopy(NULL_PRECISION_COLUMNS if nullable else NOT_NULL_PRECISION_COLUMNS),
        )
        # always has nullability set and always has hints
        # default precision is not set
        expected = remove_default_precision(expected)
        expected = add_default_arrow_decimal_precision(expected)
    elif backend == "sqlalchemy":
        # no precision, no nullability, all hints inferred
        expected = remove_default_precision(expected)
        # remove dlt columns
        actual = remove_dlt_columns(actual)
    elif backend == "pandas":
        pass
    elif backend == "connectorx":
        expected = cast(
            List[TColumnSchema],
            deepcopy(NULL_PRECISION_COLUMNS if nullable else NOT_NULL_PRECISION_COLUMNS),
        )
        expected = convert_connectorx_types(expected)

    assert actual == expected


def remove_dlt_columns(columns: List[TColumnSchema]) -> List[TColumnSchema]:
    return [col for col in columns if not col["name"].startswith("_dlt")]


def remove_default_precision(columns: List[TColumnSchema]) -> List[TColumnSchema]:
    for column in columns:
        if column["data_type"] == "bigint" and column.get("precision") == 32:
            del column["precision"]
        if column["data_type"] == "text" and column.get("precision"):
            del column["precision"]
        if column["data_type"] == "timestamp" and column.get("precision") == 6:
            del column["precision"]
    return columns


def remove_timezone_info(columns: List[TColumnSchema], only_falsy: bool) -> List[TColumnSchema]:
    for column in columns:
        if not only_falsy:
            column.pop("timezone", None)
        elif column.get("timezone") is False:
            column.pop("timezone", None)
    return columns


def remove_timestamp_precision(
    columns: List[TColumnSchema], with_timestamps: bool = True
) -> List[TColumnSchema]:
    for column in columns:
        if column["data_type"] == "timestamp" and column.get("precision") == 6 and with_timestamps:
            del column["precision"]
        if column["data_type"] == "time" and column.get("precision") == 6:
            del column["precision"]
    return columns


def convert_connectorx_types(columns: List[TColumnSchema]) -> List[TColumnSchema]:
    """connector x returns decimals without precision as decimal(38, 10), otherwise tries to keep
    data types and precision. nullability is not kept, string precision is not kept
    """
    for column in columns:
        if column["data_type"] == "bigint":
            if column["name"] == "int_col":
                column["precision"] = 32  # only int and bigint in connectorx
            elif column["name"] == "smallint_col":
                column["precision"] = 16  # only int and bigint in connectorx
        if column["data_type"] == "text" and column.get("precision"):
            del column["precision"]
        if column["data_type"] == "decimal" and column["name"] == "numeric_default_col":
            add_default_arrow_decimal_precision([column], is_connectorx=True)
    return columns


def add_default_arrow_decimal_precision(
    columns: List[TColumnSchema], is_connectorx: bool = False
) -> List[TColumnSchema]:
    scale = 9 if not is_connectorx else 10
    for column in columns:
        if column["data_type"] == "decimal" and not column.get("precision"):
            column["precision"] = 38
            column["scale"] = scale
    return columns


PRECISION_COLUMNS: List[TColumnSchema] = [
    {
        "data_type": "bigint",
        "name": "int_col",
    },
    {
        "data_type": "bigint",
        "name": "bigint_col",
    },
    {
        "data_type": "bigint",
        "precision": 32,
        "name": "smallint_col",
    },
    {
        "data_type": "decimal",
        "precision": 10,
        "scale": 2,
        "name": "numeric_col",
    },
    {
        "data_type": "decimal",
        "name": "numeric_default_col",
    },
    {
        "data_type": "text",
        "precision": 10,
        "name": "string_col",
    },
    {
        "data_type": "text",
        "name": "string_default_col",
    },
    {"data_type": "timestamp", "name": "datetime_tz_col", "timezone": True},
    {"data_type": "timestamp", "name": "datetime_ntz_col", "timezone": False},
    {
        "data_type": "date",
        "name": "date_col",
    },
    {
        "data_type": "time",
        "name": "time_col",
    },
    {
        "data_type": "double",
        "name": "float_col",
    },
    {
        "data_type": "json",
        "name": "json_col",
    },
    {
        "data_type": "bool",
        "name": "bool_col",
    },
    {
        "data_type": "text",
        "name": "uuid_col",
    },
    {
        "data_type": "json",
        "name": "array_col",
    },
]

NOT_NULL_PRECISION_COLUMNS = [{"nullable": False, **column} for column in PRECISION_COLUMNS]
NULL_PRECISION_COLUMNS: List[TColumnSchema] = [
    {"nullable": True, **column} for column in PRECISION_COLUMNS
]

# but keep decimal precision
NO_PRECISION_COLUMNS: List[TColumnSchema] = [
    (
        {"name": column["name"], "data_type": column["data_type"]}  # type: ignore[misc]
        if column["data_type"] not in ("decimal", "timestamp")
        else dict(column)
    )
    for column in PRECISION_COLUMNS
]

NOT_NULL_NO_PRECISION_COLUMNS: List[TColumnSchema] = [
    {"nullable": False, **column} for column in NO_PRECISION_COLUMNS
]
NULL_NO_PRECISION_COLUMNS: List[TColumnSchema] = [
    {"nullable": True, **column} for column in NO_PRECISION_COLUMNS
]


@pytest.mark.parametrize("reflection_level", ["minimal", "full", "full_with_precision"])
def test_registered_native_arrow_reader_matches_rows(
    postgres_db: PostgresSourceDB,
    reflection_level: ReflectionLevel,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queries: List[Any] = []

    class PostgresReader(ConnectorXArrowReader):
        # the hinted types instead of the types of connectorx
        convert_batch = NativeArrowReader.convert_batch

        def read_batches(self, query: Any, backend_kwargs: Dict[str, Any]) -> Any:
            queries.append(query)
            return super().read_batches(query, backend_kwargs)

    monkeypatch.setitem(NATIVE_ARROW_READER_REGISTRY, "postgresql", PostgresReader)
    options: Dict[str, Any] = dict(
        reflection_level=reflection_level,
        # json is quoted and arrays are not supported by connectorx
        excluded_columns=["json_col", "array_col"],
    )

    for table in ("has_precision", "has_precision_nullable", "app_user"):
        queries.clear()
        native = read_arrow_batches(postgres_db, table, **options)
        assert len(queries) == 1
        rows = read_arrow_batches(postgres_db, table, native=False, **options)
        assert len(queries) == 1

        assert sum(batch.num_rows for batch in native) > 0
        assert_same_batches(native, rows, same_types=reflection_level != "minimal")
