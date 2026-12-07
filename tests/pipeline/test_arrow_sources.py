import os
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import pandas as pd
import pyarrow as pa

import dlt
from dlt.common import json, Decimal
from dlt.common.configuration.container import Container
from dlt.common.configuration.specs.timezone_context import TimezoneContext
from dlt.common.data_writers.writers import count_rows_in_items
from dlt.common.time import ensure_pendulum_datetime
from dlt.common.utils import uniq_id
from dlt.common.libs.pyarrow import (
    NameNormalizationCollision,
    remove_columns,
    normalize_py_arrow_item,
)
from dlt.extract.hints import make_hints

from dlt.pipeline.exceptions import PipelineStepFailed
from tests.cases import (
    arrow_table_all_data_types,
    prepare_shuffled_tables,
)
from tests.pipeline.utils import (
    assert_only_table_columns,
    load_extracted_parquet,
    load_tables_to_dicts,
)
from tests.utils import (
    TPythonTableFormat,
    arrow_item_from_pandas,
    arrow_item_from_table,
)


@pytest.mark.parametrize(
    ("item_type", "is_list"),
    [
        ("pandas", False),
        ("arrow-table", False),
        ("arrow-batch", False),
        ("pandas", True),
        ("arrow-table", True),
        ("arrow-batch", True),
    ],
)
def test_extract_and_normalize(item_type: TPythonTableFormat, is_list: bool):
    item, records, data = arrow_table_all_data_types(item_type)

    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="filesystem")

    @dlt.resource
    def some_data():
        if is_list:
            yield [item]
        else:
            yield item

    pipeline.extract(some_data(), loader_file_format="parquet")
    norm_storage = pipeline._get_normalize_storage()
    extract_files = [
        fn for fn in norm_storage.list_files_to_normalize_sorted() if fn.endswith(".parquet")
    ]

    assert len(extract_files) == 1

    with norm_storage.extracted_packages.storage.open_file(extract_files[0], "rb") as f:
        extracted_bytes = f.read()

    info = pipeline.normalize()

    assert info.row_counts["some_data"] == len(records)

    load_id = pipeline.list_normalized_load_packages()[0]
    storage = pipeline._get_load_storage()
    jobs = storage.normalized_packages.list_new_jobs(load_id)
    job = [j for j in jobs if "some_data" in j][0]
    with storage.normalized_packages.storage.open_file(job, "rb") as f:
        normalized_bytes = f.read()

        # Normalized is linked/copied exactly and should be the same as the extracted file
        assert normalized_bytes == extracted_bytes

        f.seek(0)
        with pa.parquet.ParquetFile(f) as pq:
            tbl = pq.read()

        # use original data to create data frame to preserve timestamp precision, timezones etc.
        tbl_expected = pa.Table.from_pandas(pd.DataFrame(data))
        # null is removed by dlt
        tbl_expected = remove_columns(tbl_expected, ["null"])
        # we want to normalize column names
        tbl_expected = normalize_py_arrow_item(
            tbl_expected,
            pipeline.default_schema.get_table_columns("some_data"),
            pipeline.default_schema.naming,
            None,
        )
        assert tbl_expected.schema.equals(tbl.schema)

        df_tbl = tbl_expected.to_pandas(ignore_metadata=False)
        # Data is identical to the original dataframe
        df_result = tbl.to_pandas(ignore_metadata=False)
        assert df_result.equals(df_tbl)

    schema = pipeline.default_schema

    # Check schema detection
    schema_columns = schema.tables["some_data"]["columns"]
    # null column should not appear in schema at all
    assert "null" not in schema_columns
    assert schema_columns["date"]["data_type"] == "date"
    assert schema_columns["int"]["data_type"] == "bigint"
    assert schema_columns["float"]["data_type"] == "double"
    assert schema_columns["decimal"]["data_type"] == "decimal"
    assert schema_columns["time"]["data_type"] == "time"
    assert schema_columns["binary"]["data_type"] == "binary"
    assert schema_columns["string"]["data_type"] == "text"
    assert schema_columns["json"]["data_type"] == "json"


@pytest.mark.parametrize(
    ("item_type", "is_list"),
    [
        ("pandas", False),
        ("arrow-table", False),
        ("arrow-batch", False),
        ("pandas", True),
        ("arrow-table", True),
        ("arrow-batch", True),
    ],
)
def test_normalize_jsonl(item_type: TPythonTableFormat, is_list: bool):
    os.environ["DUMMY__LOADER_FILE_FORMAT"] = "jsonl"

    item, records, _ = arrow_table_all_data_types(item_type, tz="Europe/Berlin")

    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="dummy")

    @dlt.resource
    def some_data():
        if is_list:
            yield [item]
        else:
            yield item

    pipeline.extract(some_data())
    pipeline.normalize()

    load_id = pipeline.list_normalized_load_packages()[0]
    storage = pipeline._get_load_storage()
    jobs = storage.normalized_packages.list_new_jobs(load_id)
    job = [j for j in jobs if "some_data" in j][0]
    with storage.normalized_packages.storage.open_file(job, "r") as f:
        result = [json.loads(line) for line in f]

    expected = json.loads(json.dumps(records))
    assert len(result) == len(expected)
    for res_item, exp_item in zip(result, expected):
        res_item["decimal"] = Decimal(res_item["decimal"])
        exp_item["decimal"] = Decimal(exp_item["decimal"])
        # we normalize timestamps to UTC
        exp_item["datetime"] = ensure_pendulum_datetime(exp_item["datetime"]).isoformat()
        assert res_item == exp_item


@pytest.mark.parametrize("item_type", ["arrow-table", "arrow-batch"])
def test_add_map(item_type: TPythonTableFormat):
    item, _, _ = arrow_table_all_data_types(item_type, num_rows=200)

    @dlt.resource
    def some_data():
        yield item

    def map_func(item):
        return item.filter(pa.compute.greater(item["int"], 80))

    # Add map that filters the table
    some_data.add_map(map_func)

    result = list(some_data())
    assert len(result) == 1
    result_tbl = result[0]

    assert len(result_tbl) < len(item)
    assert pa.compute.all(pa.compute.greater(result_tbl["int"], 80)).as_py()


@pytest.mark.parametrize("item_type", ["pandas", "arrow-table", "arrow-batch"])
def test_extract_normalize_file_rotation(item_type: TPythonTableFormat) -> None:
    # do not extract state
    os.environ["RESTORE_FROM_DESTINATION"] = "False"
    # use parquet for dummy
    os.environ["DESTINATION__LOADER_FILE_FORMAT"] = "parquet"

    pipeline_name = "arrow_" + uniq_id()
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")

    item, rows, _ = arrow_table_all_data_types(item_type)

    @dlt.resource
    def data_frames():
        for _ in range(10):
            yield item

    # get buffer written and file rotated with each yielded frame
    os.environ[
        f"SOURCES__TEST_ARROW_SOURCES__{pipeline_name.upper()}__DATA_WRITER__BUFFER_MAX_ITEMS"
    ] = str(len(rows))
    os.environ[
        f"SOURCES__TEST_ARROW_SOURCES__{pipeline_name.upper()}__DATA_WRITER__FILE_MAX_ITEMS"
    ] = str(len(rows))

    pipeline.extract(data_frames())
    # ten parquet files
    assert len(pipeline.list_extracted_resources()) == 10

    os.environ["NORMALIZE__DATA_WRITER__FILE_MAX_ITEMS"] = str(len(rows))
    os.environ["NORMALIZE__DATA_WRITER__BUFFER_MAX_ITEMS"] = str(len(rows))

    info = pipeline.normalize(workers=1)
    # with 10 * num rows
    assert info.row_counts["data_frames"] == 10 * len(rows)
    load_id = pipeline.list_normalized_load_packages()[0]
    # 10 jobs on parquet files
    assert len(pipeline.get_load_package_info(load_id).jobs["new_jobs"]) == 10


@pytest.mark.parametrize("item_type", ["pandas", "arrow-table", "arrow-batch"])
def test_arrow_clashing_names(item_type: TPythonTableFormat) -> None:
    # # use parquet for dummy
    os.environ["DESTINATION__LOADER_FILE_FORMAT"] = "parquet"
    pipeline_name = "arrow_" + uniq_id()
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")

    item, _, _ = arrow_table_all_data_types(item_type, include_name_clash=True)

    @dlt.resource
    def data_frames():
        for _ in range(10):
            yield item

    with pytest.raises(PipelineStepFailed) as py_ex:
        pipeline.extract(data_frames())
    assert isinstance(py_ex.value.__context__, NameNormalizationCollision)


@pytest.mark.parametrize("item_type", ["arrow-table", "arrow-batch"])
def test_load_arrow_vary_schema(item_type: TPythonTableFormat) -> None:
    pipeline_name = "arrow_" + uniq_id()
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    item, _, _ = arrow_table_all_data_types(item_type, include_not_normalized_name=False)
    pipeline.run(item, table_name="data")

    item, _, _ = arrow_table_all_data_types(item_type, include_not_normalized_name=False)
    # remove int column
    try:
        item = item.drop("int")
    except AttributeError:
        names = item.schema.names
        names.remove("int")
        item = item.select(names)
    pipeline.run(item, table_name="data")


@pytest.mark.parametrize("item_type", ["pandas", "arrow-table", "arrow-batch"])
def test_arrow_as_data_loading(item_type: TPythonTableFormat) -> None:
    os.environ["RESTORE_FROM_DESTINATION"] = "False"
    os.environ["DESTINATION__LOADER_FILE_FORMAT"] = "parquet"

    item, rows, _ = arrow_table_all_data_types(item_type)

    item_resource = dlt.resource(item, name="item")
    assert id(item) == id(list(item_resource)[0])

    pipeline_name = "arrow_" + uniq_id()
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    pipeline.extract(item, table_name="items")
    assert len(pipeline.list_extracted_resources()) == 1
    info = pipeline.normalize()
    assert info.row_counts["items"] == len(rows)


@pytest.mark.parametrize("item_type", ["arrow-table"])  # , "pandas", "arrow-batch"
def test_normalize_with_dlt_columns(item_type: TPythonTableFormat):
    item, records, _ = arrow_table_all_data_types(item_type, num_rows=5432)
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID"] = "True"
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_ID"] = "True"
    # Test with buffer smaller than the number of batches to be written
    os.environ["DATA_WRITER__BUFFER_MAX_ITEMS"] = "100"
    os.environ["DATA_WRITER__ROW_GROUP_SIZE"] = "100"

    @dlt.resource
    def some_data():
        yield item

    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")

    pipeline.extract(some_data(), loader_file_format="parquet")
    pipeline.normalize()

    load_id = pipeline.list_normalized_load_packages()[0]
    storage = pipeline._get_load_storage()
    jobs = storage.normalized_packages.list_new_jobs(load_id)
    job = [j for j in jobs if "some_data" in j][0]
    with storage.normalized_packages.storage.open_file(job, "rb") as f:
        tbl = pa.parquet.read_table(f)

        assert len(tbl) == 5432

        # Test one column matches source data
        assert tbl["string"].to_pylist() == [r["string"] for r in records]

        assert pa.compute.all(pa.compute.equal(tbl["_dlt_load_id"], load_id)).as_py()

        all_ids = tbl["_dlt_id"].to_pylist()
        assert len(all_ids[0]) >= 14

        # All ids are unique
        assert len(all_ids) == len(set(all_ids))

    # _dlt_id and _dlt_load_id are added to pipeline schema
    schema = pipeline.default_schema
    assert schema.tables["some_data"]["columns"]["_dlt_id"]["data_type"] == "text"
    assert schema.tables["some_data"]["columns"]["_dlt_load_id"]["data_type"] == "text"
    # null column removed during rewrite path via dlt.null_columns metadata
    assert "null" not in schema.tables["some_data"]["columns"]

    pipeline.load()

    # should be able to load again
    pipeline.run(some_data())

    # should be able to load arrow without a column
    try:
        item = item.drop("int")
    except AttributeError:
        names = item.schema.names
        names.remove("int")
        item = item.select(names)
    pipeline.run(item, table_name="some_data")

    # should be able to load arrow with a new column
    item, records, _ = arrow_table_all_data_types(item_type, num_rows=200)
    item = item.append_column("static_int", [[0] * 200])
    pipeline.run(item, table_name="some_data")

    schema = pipeline.default_schema
    assert schema.tables["some_data"]["columns"]["static_int"]["data_type"] == "bigint"


def test_user_defined_incomplete_column_preserved_with_null_data():
    """User-defined incomplete columns must not be removed when arrow data has all NULLs."""
    os.environ["RESTORE_FROM_DESTINATION"] = "False"
    os.environ["DESTINATION__LOADER_FILE_FORMAT"] = "parquet"

    # arrow table with a null-type column
    item = pa.table(
        {
            "id": pa.array([1, 2, 3]),
            "value": pa.array([None, None, None]),  # all nulls → pa.null() type
        }
    )

    @dlt.resource(columns={"value": {"name": "value", "nullable": True, "description": "user col"}})
    def user_data():
        yield item

    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")
    pipeline.extract(user_data(), loader_file_format="parquet")
    pipeline.normalize()

    schema = pipeline.default_schema
    # user-defined column must survive even though data was all NULLs
    assert "value" in schema.tables["user_data"]["columns"]
    col = schema.tables["user_data"]["columns"]["value"]
    assert col["description"] == "user col"


@pytest.mark.parametrize("item_type", ["arrow-table", "pandas", "arrow-batch"])
def test_normalize_reorder_columns_separate_packages(item_type: TPythonTableFormat) -> None:
    os.environ["RESTORE_FROM_DESTINATION"] = "False"
    table, shuffled_table, shuffled_removed_column = prepare_shuffled_tables()

    def _to_item(table: Any) -> Any:
        return arrow_item_from_table(table, item_type)

    pipeline_name = "arrow_" + uniq_id()
    # all arrows will be written to the same table in the destination
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")
    storage = pipeline._get_normalize_storage()
    extract_info = pipeline.extract(_to_item(shuffled_removed_column), table_name="table")
    job_file = extract_info.load_packages[0].jobs["new_jobs"][0].file_path
    with storage.extracted_packages.storage.open_file(job_file, "rb") as f:
        actual_tbl_no_binary = pa.parquet.read_table(f)
        # schema must be same
        assert actual_tbl_no_binary.schema.names == shuffled_removed_column.schema.names
        # Europe/Berlin converted to utc
        dt_idx = shuffled_removed_column.schema.get_field_index("datetime")
        dt_field = shuffled_removed_column.schema.field(dt_idx)
        # cast only if the column is a timestamp

        unit = dt_field.type.unit
        utc_col = pa.compute.cast(shuffled_removed_column["datetime"], pa.timestamp(unit, "UTC"))
        shuffled_removed_column = shuffled_removed_column.set_column(
            dt_idx, dt_field.with_type(pa.timestamp(unit, "UTC")), utc_col
        )
        assert actual_tbl_no_binary.schema.equals(shuffled_removed_column.schema)
    # print(pipeline.default_schema.to_pretty_yaml())

    extract_info = pipeline.extract(_to_item(shuffled_table), table_name="table")
    job_file = extract_info.load_packages[0].jobs["new_jobs"][0].file_path
    with storage.extracted_packages.storage.open_file(job_file, "rb") as f:
        actual_tbl_shuffled = pa.parquet.read_table(f)
        # shuffled has additional "binary column" which must be added at the end
        shuffled_names = list(shuffled_table.schema.names)
        shuffled_names.remove("binary")
        shuffled_names.append("binary")
        assert actual_tbl_shuffled.schema.names == shuffled_names

    extract_info = pipeline.extract(
        _to_item(table), table_name="table", loader_file_format="parquet"
    )
    job_file = extract_info.load_packages[0].jobs["new_jobs"][0].file_path
    with storage.extracted_packages.storage.open_file(job_file, "rb") as f:
        actual_tbl = pa.parquet.read_table(f)
        # orig table must be ordered exactly as shuffled table
        assert actual_tbl.schema.names == shuffled_names
        assert actual_tbl.schema.equals(actual_tbl_shuffled.schema)

    # now normalize everything to parquet
    normalize_info = pipeline.normalize()
    print(normalize_info.asstr(verbosity=2))
    # we should have 3 load packages
    assert len(normalize_info.load_packages) == 3
    assert normalize_info.row_counts["table"] == 5432 * 3

    # load to duckdb
    pipeline.load()


@pytest.mark.parametrize("item_type", ["arrow-table", "pandas", "arrow-batch"])
def test_normalize_reorder_columns_single_package(item_type: TPythonTableFormat) -> None:
    os.environ["RESTORE_FROM_DESTINATION"] = "False"
    # we do not want to rotate buffer
    os.environ["DATA_WRITER__BUFFER_MAX_ITEMS"] = "100000"
    table, shuffled_table, shuffled_removed_column = prepare_shuffled_tables()

    def _to_item(table: Any) -> Any:
        return arrow_item_from_table(table, item_type)

    pipeline_name = "arrow_" + uniq_id()
    # all arrows will be written to the same table in the destination
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    # extract arrows one by one
    extract_info = pipeline.extract(
        [_to_item(shuffled_removed_column), _to_item(shuffled_table), _to_item(table)],
        table_name="table",
        loader_file_format="parquet",
    )
    assert len(extract_info.load_packages) == 1
    # there was a schema change (binary column was added)
    assert len(extract_info.load_packages[0].jobs["new_jobs"]) == 2

    normalize_info = pipeline.normalize()
    assert len(normalize_info.load_packages) == 1
    assert normalize_info.row_counts["table"] == 5432 * 3
    # we have 2 jobs: one was imported and second one had to be normalized
    assert len(normalize_info.load_packages[0].jobs["new_jobs"]) == 2
    load_storage = pipeline._get_load_storage()
    for new_job in normalize_info.load_packages[0].jobs["new_jobs"]:
        # all jobs must have the destination schemas
        with load_storage.normalized_packages.storage.open_file(new_job.file_path, "rb") as f:
            actual_tbl = pa.parquet.read_table(f)
            shuffled_names = list(shuffled_table.schema.names)
            # binary must be at the end
            shuffled_names.remove("binary")
            shuffled_names.append("binary")
            assert actual_tbl.schema.names == shuffled_names

    pipeline.load()


@pytest.mark.parametrize("item_type", ["arrow-table", "pandas", "arrow-batch"])
def test_normalize_reorder_columns_single_batch(item_type: TPythonTableFormat) -> None:
    os.environ["RESTORE_FROM_DESTINATION"] = "False"
    # we do not want to rotate buffer
    os.environ["DATA_WRITER__BUFFER_MAX_ITEMS"] = "100000"
    table, shuffled_table, shuffled_removed_column = prepare_shuffled_tables()

    def _to_item(table: Any) -> Any:
        return arrow_item_from_table(table, item_type)

    pipeline_name = "arrow_" + uniq_id()
    # all arrows will be written to the same table in the destination
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="duckdb")

    # extract arrows in a single batch. this should unify the schema and generate just a single file
    # that can be directly imported
    extract_info = pipeline.extract(
        [[_to_item(shuffled_removed_column), _to_item(shuffled_table), _to_item(table)]],
        table_name="table",
        loader_file_format="parquet",
    )
    assert len(extract_info.load_packages) == 1
    # all arrow tables got normalized to the same schema so no rotation
    assert len(extract_info.load_packages[0].jobs["new_jobs"]) == 1

    shuffled_names = list(shuffled_table.schema.names)
    # binary must be at the end
    shuffled_names.remove("binary")
    shuffled_names.append("binary")

    storage = pipeline._get_normalize_storage()
    job_file = extract_info.load_packages[0].jobs["new_jobs"][0].file_path
    with storage.extracted_packages.storage.open_file(job_file, "rb") as f:
        actual_tbl = pa.parquet.read_table(f)
        # must be exactly shuffled_schema like in all other cases
        assert actual_tbl.schema.names == shuffled_names

    normalize_info = pipeline.normalize()
    assert len(normalize_info.load_packages) == 1
    assert normalize_info.row_counts["table"] == 5432 * 3
    # one job below that was imported without normalization
    assert len(normalize_info.load_packages[0].jobs["new_jobs"]) == 1
    load_storage = pipeline._get_load_storage()
    for new_job in normalize_info.load_packages[0].jobs["new_jobs"]:
        # all jobs must have the destination schemas
        with load_storage.normalized_packages.storage.open_file(new_job.file_path, "rb") as f:
            actual_tbl = pa.parquet.read_table(f)
            assert len(actual_tbl) == 5432 * 3
            assert actual_tbl.schema.names == shuffled_names

    pipeline.load()


@pytest.mark.parametrize("item_type", ["pandas", "arrow-table", "arrow-batch"])
def test_empty_arrow(item_type: TPythonTableFormat) -> None:
    os.environ["RESTORE_FROM_DESTINATION"] = "False"
    os.environ["DESTINATION__LOADER_FILE_FORMAT"] = "parquet"

    # always return pandas
    item, _, _ = arrow_table_all_data_types("pandas", num_rows=1)
    item_resource = dlt.resource(item, name="items", write_disposition="replace")

    pipeline_name = "arrow_" + uniq_id()
    pipeline = dlt.pipeline(pipeline_name=pipeline_name, destination="dummy")
    # E & L
    info = pipeline.extract(item_resource)
    load_id = info.loads_ids[0]
    assert info.metrics[load_id][0]["table_metrics"]["items"].items_count == 1
    assert len(pipeline.list_extracted_resources()) == 1
    norm_info = pipeline.normalize()
    assert norm_info.row_counts["items"] == 1

    # load 0 elements to replace
    empty_df = pd.DataFrame(columns=item.columns)

    item_resource = dlt.resource(
        arrow_item_from_pandas(empty_df, item_type), name="items", write_disposition="replace"
    )
    info = pipeline.extract(item_resource)
    load_id = info.loads_ids[0]
    assert info.metrics[load_id][0]["table_metrics"]["items"].items_count == 0
    assert len(pipeline.list_extracted_resources()) == 1
    norm_info = pipeline.normalize()
    assert norm_info.row_counts["items"] == 0


def test_import_file_with_arrow_schema() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="test_jsonl_import",
        destination="duckdb",
        dev_mode=True,
    )

    # Define the schema based on the CSV input
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("name", pa.string()),
            ("description", pa.string()),
            ("ordered_at", pa.date32()),
            ("price", pa.float64()),
        ]
    )

    # Create empty arrays for each field
    empty_arrays = [
        pa.array([], type=pa.int64()),
        pa.array([], type=pa.string()),
        pa.array([], type=pa.string()),
        pa.array([], type=pa.date32()),
        pa.array([], type=pa.float64()),
    ]

    # Create an empty table with the defined schema
    empty_table = pa.Table.from_arrays(empty_arrays, schema=schema)

    # columns should be created from empty table
    import_file = "tests/load/cases/loading/header.jsonl"
    pipeline.run(
        [dlt.mark.with_file_import(import_file, "jsonl", 2, hints=empty_table)],
        table_name="no_header",
    )

    assert_only_table_columns(pipeline, "no_header", schema.names)
    rows = load_tables_to_dicts(pipeline, "no_header")
    assert len(rows["no_header"]) == 2


@pytest.mark.parametrize("item_type", ["pandas", "arrow-table", "arrow-batch"])
def test_extract_adds_dlt_load_id(item_type: TPythonTableFormat) -> None:
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID"] = "True"
    os.environ["DESTINATION__LOADER_FILE_FORMAT"] = "parquet"

    item, _, _ = arrow_table_all_data_types(item_type, num_rows=5432)

    @dlt.resource
    def some_data():
        yield item

    pipeline: dlt.Pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")
    info = pipeline.extract(some_data())

    load_id = info.loads_ids[0]
    jobs = info.load_packages[0].jobs["new_jobs"]
    extracted_file = [job for job in jobs if "some_data" in job.file_path][0].file_path

    with pa.parquet.ParquetFile(extracted_file) as pq:
        tbl = pq.read()
        assert len(tbl) == 5432

        # Extracted file has _dlt_load_id
        assert pa.compute.all(pa.compute.equal(tbl["_dlt_load_id"], load_id)).as_py()

        # Load ID in both schema and arrow tbl should be the last column
        assert tbl.schema.names[-1] == "_dlt_load_id"
        cols = list(pipeline.default_schema.tables["some_data"]["columns"])
        assert cols[-1] == "_dlt_load_id"


def test_extract_keeps_dlt_load_id_in_schema_order() -> None:
    """A column added after `_dlt_load_id` in the schema follows it in the extracted file too."""
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID"] = "True"
    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")
    pipeline.extract(pa.table({"a": [1]}), table_name="items")
    info = pipeline.extract(pa.table({"a": [2], "b": ["x"]}), table_name="items")

    schema_columns = list(pipeline.default_schema.tables["items"]["columns"])
    assert schema_columns == ["a", "_dlt_load_id", "b"]
    jobs = info.load_packages[0].jobs["new_jobs"]
    extracted_file = [job for job in jobs if "items" in job.file_path][0].file_path
    with pa.parquet.ParquetFile(extracted_file) as pq:
        assert pq.schema_arrow.names == schema_columns


def test_normalize_keeps_existing_dlt_id() -> None:
    """`add_dlt_id` keeps the ids of an arrow table that has `_dlt_id`, like for Python objects."""
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_ID"] = "True"
    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")
    pipeline.extract(pa.table({"a": [1, 2], "_dlt_id": ["id_1", "id_2"]}), table_name="items")
    pipeline.normalize()

    load_id = pipeline.list_normalized_load_packages()[0]
    storage = pipeline._get_load_storage()
    job = [j for j in storage.normalized_packages.list_new_jobs(load_id) if "items" in j][0]
    with storage.normalized_packages.storage.open_file(job, "rb") as f:
        tbl = pa.parquet.read_table(f)
    assert tbl.schema.names == ["a", "_dlt_id"]
    assert tbl["_dlt_id"].to_pylist() == ["id_1", "id_2"]


def test_normalize_dlt_id_keeps_scd2_hints() -> None:
    """`add_dlt_id` keeps the scd2 row version hints of `_dlt_id` and completes the column."""
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_ID"] = "True"

    @dlt.resource(write_disposition={"disposition": "merge", "strategy": "scd2"})
    def dim():
        yield pa.table({"id": [1, 2], "value": ["a", "b"]})

    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")
    pipeline.extract(dim())
    pipeline.normalize()

    dlt_id = pipeline.default_schema.tables["dim"]["columns"]["_dlt_id"]
    assert dlt_id["x-row-version"] is True  # type: ignore[typeddict-item]
    assert dlt_id["row_key"] is False
    assert dlt_id["unique"] is False
    assert dlt_id["data_type"] == "text"
    pipeline.load()
    assert len(load_tables_to_dicts(pipeline, "dim")["dim"]) == 2


def test_extract_json_normalize_parquet_adds_dlt_load_id():
    """Extract jsonl data that gets written to parquet in normalizer. Check that _dlt_load_id is added."""
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID"] = "True"

    rows, _, _ = arrow_table_all_data_types("object", num_rows=1001)

    @dlt.resource
    def some_data():
        yield rows

    pipeline: dlt.Pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")

    pipeline.extract(some_data(), loader_file_format="parquet")
    n_info = pipeline.normalize()

    load_id = n_info.loads_ids[0]
    jobs = n_info.load_packages[0].jobs["new_jobs"]
    normalized_file = [job for job in jobs if "some_data" in job.file_path][0].file_path

    with pa.parquet.ParquetFile(normalized_file) as pq:
        tbl = pq.read()
        assert len(tbl) == 1001

        # Normalized file has _dlt_load_id
        assert pa.compute.all(pa.compute.equal(tbl["_dlt_load_id"], load_id)).as_py()


@pytest.mark.parametrize(
    "has_dlt_column, add_dlt_load_id",
    [
        (True, True),  # Input has _dlt_load_id and we want to add it
        (True, False),  # Input has _dlt_load_id and we don't want to add it
        (False, True),  # Input doesn't have _dlt_load_id and we want to add it
        (False, False),  # Input doesn't have _dlt_load_id and we don't want to add it
    ],
)
def test_replace_or_keep_existing_dlt_load_id(has_dlt_column: bool, add_dlt_load_id: bool):
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID"] = str(add_dlt_load_id)

    # Create input data
    num_rows = 10
    existing_load_id = "existing_load_id"
    load_id_type = pa.dictionary(pa.int8(), pa.string())

    if has_dlt_column:
        table = pa.table(
            {
                "column1": [f"value_{i}" for i in range(num_rows)],
                "_dlt_load_id": pa.array([existing_load_id] * num_rows, type=load_id_type),
            }
        )
    else:
        table = pa.table(
            {
                "column1": [f"value_{i}" for i in range(num_rows)],
            }
        )

    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")

    pipeline.extract(table, table_name="some_data")
    pipeline.normalize()

    # Retrieve the normalized table
    load_id = pipeline.list_normalized_load_packages()[0]
    storage = pipeline._get_load_storage()
    jobs = storage.normalized_packages.list_new_jobs(load_id)
    job = [j for j in jobs if "some_data" in j][0]
    with storage.normalized_packages.storage.open_file(job, "rb") as f:
        normalized_table = pa.parquet.read_table(f)

        assert len(normalized_table) == num_rows

        schema = pipeline.default_schema

        if add_dlt_load_id:
            assert "_dlt_load_id" in normalized_table.schema.names
            # Check if the _dlt_load_id column has been replaced with the correct load_id
            assert pa.compute.all(
                pa.compute.equal(normalized_table["_dlt_load_id"], load_id)
            ).as_py()
            assert "_dlt_load_id" in schema.tables["some_data"]["columns"]

        elif has_dlt_column and not add_dlt_load_id:
            assert "_dlt_load_id" in normalized_table.schema.names
            # Check if the _dlt_load_id column has not been replaced
            assert pa.compute.all(
                pa.compute.equal(normalized_table["_dlt_load_id"], existing_load_id)
            ).as_py()
            assert "_dlt_load_id" in schema.tables["some_data"]["columns"]

        elif not has_dlt_column and not add_dlt_load_id:
            assert "_dlt_load_id" not in normalized_table.schema.names
            assert "_dlt_load_id" not in schema.tables["some_data"]["columns"]

        # Assert the other columns remain unchanged, just in case
        assert normalized_table["column1"].to_pylist() == [f"value_{i}" for i in range(num_rows)]


@pytest.mark.parametrize(
    "item_factory, expected_rows",
    [
        pytest.param(lambda: 42, 1, id="single_scalar"),
        pytest.param(lambda: [1, 2, 3], 3, id="list_of_scalars"),
        pytest.param(lambda: pd.DataFrame({"a": range(4)}), 4, id="single_dataframe"),
        pytest.param(
            lambda: [pd.DataFrame({"a": [1]}), pd.DataFrame({"a": [2, 3]})],
            3,
            id="list_of_dataframes",
        ),
        pytest.param(
            lambda: pa.table({"a": [1, 2, 3]}),
            3,
            id="single_arrow_table",
        ),
        pytest.param(
            lambda: [
                pa.table({"a": [1]}),
                pa.table({"a": [1, 2, 3]}),
            ],
            4,
            id="list_of_arrow_tables",
        ),
        # edge cases
        pytest.param(lambda: [], 0, id="empty_list"),
        pytest.param(
            lambda: [1, pd.DataFrame({"a": [0, 1]})],
            2,  # falls back to len(list) because first item has no .shape
            id="mixed_first_scalar",
        ),
        pytest.param(
            lambda: [pd.DataFrame({"a": [0, 1]}), 1],
            None,  # this is error case, len() fails on scalar
            id="mixed_last_scalar",
        ),
    ],
)
def test_count_rows_in_items(item_factory, expected_rows):
    item = item_factory()  # fresh object(s) each time
    if expected_rows is None:
        with pytest.raises(TypeError):
            count_rows_in_items(item)
    else:
        assert count_rows_in_items(item) == expected_rows


def test_arrow_table_variant_hints() -> None:
    """Arrow tables dispatched to table variants should use variant-specific hints.

    Verifies that ArrowExtractor passes meta through to compute_table_schema
    so that variant column hints (e.g. primary_key, write_disposition) are
    applied correctly to the extracted arrow data.
    """

    table_a = pa.table({"id": [1, 2], "value": ["A", "B"]})
    table_b = pa.table({"id": [3, 4], "amount": [10.5, 20.0]})

    @dlt.resource(primary_key="id")
    def variant_arrow():
        # dispatch arrow table to variant "table_a" with a specific column type
        yield dlt.mark.with_hints(
            table_a,
            make_hints(
                table_name="table_a",
                write_disposition="replace",
                columns=[{"name": "value", "data_type": "text"}],
            ),
            create_table_variant=True,
        )
        # dispatch arrow table to variant "table_b" with merge disposition
        yield dlt.mark.with_hints(
            table_b,
            make_hints(
                table_name="table_b",
                write_disposition="merge",
            ),
            create_table_variant=True,
        )
        # dispatch another arrow table to table_a via with_table_name
        # (uses previously created variant hints)
        yield dlt.mark.with_table_name(
            pa.table({"id": [5, 6], "value": ["C", "D"]}),
            "table_a",
        )

    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")
    pipeline.run(variant_arrow())

    schema = pipeline.default_schema

    # table_a should have the variant's write_disposition and column hints
    assert schema.tables["table_a"]["write_disposition"] == "replace"
    assert "id" in schema.tables["table_a"]["columns"]
    assert schema.tables["table_a"]["columns"]["id"]["primary_key"] is True
    assert "value" in schema.tables["table_a"]["columns"]
    assert schema.tables["table_a"]["columns"]["value"]["data_type"] == "text"

    # table_b should have merge disposition and primary_key from resource
    assert schema.tables["table_b"]["write_disposition"] == "merge"
    assert "id" in schema.tables["table_b"]["columns"]
    assert schema.tables["table_b"]["columns"]["id"]["primary_key"] is True
    assert "amount" in schema.tables["table_b"]["columns"]

    # verify row counts: table_a got 2+2=4 rows, table_b got 2 rows
    rows = load_tables_to_dicts(pipeline, "table_a")
    assert len(rows["table_a"]) == 4
    rows = load_tables_to_dicts(pipeline, "table_b")
    assert len(rows["table_b"]) == 2


@pytest.mark.parametrize("item_type", ["pandas", "arrow-table", "arrow-batch"])
@pytest.mark.parametrize("dispatch", ["function", "mark"])
def test_arrow_dynamic_table_name(item_type: TPythonTableFormat, dispatch: str) -> None:
    """Arrow items are dispatched with a table name function or `dlt.mark.with_table_name`.
    The function receives pandas frames as arrow tables.
    """

    def table_name(t: Any) -> str:
        return f"{t.column('kind')[0].as_py()}_events"

    pages = [
        pa.table({"kind": ["click"], "id": [1]}),
        pa.table({"kind": ["view"], "id": [2]}),
        # a new column on a later item evolves the dispatched table
        pa.table({"kind": ["click"], "id": [3], "button": ["left"]}),
    ]

    @dlt.resource(name="events", table_name=table_name if dispatch == "function" else None)
    def events():
        for page in pages:
            item = arrow_item_from_table(page, item_type)
            yield dlt.mark.with_table_name(item, table_name(page)) if dispatch == "mark" else item

    pipeline = dlt.pipeline("arrow_" + uniq_id(), destination="duckdb")
    pipeline.run(events())

    assert_only_table_columns(pipeline, "click_events", ["kind", "id", "button"])
    assert_only_table_columns(pipeline, "view_events", ["kind", "id"])
    rows = load_tables_to_dicts(
        pipeline, "click_events", "view_events", exclude_system_cols=True, sortkey="id"
    )
    assert rows == {
        "click_events": [
            {"kind": "click", "id": 1, "button": None},
            {"kind": "click", "id": 3, "button": "left"},
        ],
        "view_events": [{"kind": "view", "id": 2}],
    }


TZ_COLUMNS: Any = {
    "id": {"data_type": "bigint"},
    "ts_aware": {"data_type": "timestamp", "timezone": True},
    "ts_naive": {"data_type": "timestamp", "timezone": False},
}
TZ_NAIVE_IN = datetime(2024, 1, 15, 23, 30)
TZ_AWARE_IN = datetime(2024, 1, 15, 23, 30, tzinfo=timezone.utc)


@pytest.mark.parametrize("tz_name", ["UTC", "Europe/Berlin"], ids=["utc", "berlin"])
def test_extracted_parquet_follows_context_timezone(tz_name: str) -> None:
    """The parquet file extract writes carries the context timezone."""
    rows = [
        {"id": 1, "ts_aware": TZ_NAIVE_IN, "ts_naive": TZ_NAIVE_IN},
        {"id": 2, "ts_aware": TZ_AWARE_IN, "ts_naive": TZ_AWARE_IN},
    ]

    @dlt.resource(name="events", columns=TZ_COLUMNS)
    def some_data() -> Any:
        # arrow carries no per-value zone, so the aware row is spelled as its UTC instant
        yield pa.Table.from_pylist(
            [
                {k: v.replace(tzinfo=None) if isinstance(v, datetime) else v for k, v in r.items()}
                for r in rows
            ]
        )

    pipeline = dlt.pipeline("arrow_tz_" + uniq_id(), destination="filesystem")
    with Container().injectable_context(TimezoneContext(tz_name)):
        # only arrow items reach extract as parquet, dict rows go to typed jsonl regardless
        pipeline.extract(some_data(), loader_file_format="parquet")
        table = load_extracted_parquet(pipeline)

    # `timezone=True` is labelled with the context timezone, `timezone=False` stays naive
    assert table.schema.field("ts_aware").type.tz == tz_name
    assert table.schema.field("ts_naive").type.tz is None

    aware, naive = table.column("ts_aware").to_pylist(), table.column("ts_naive").to_pylist()
    # a naive input keeps its wall clock, so its instant moves with the zone
    assert aware[0] == TZ_NAIVE_IN.replace(tzinfo=ZoneInfo(tz_name))
    assert naive[0].replace(tzinfo=None) == TZ_NAIVE_IN
