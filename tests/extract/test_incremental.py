import asyncio
import inspect
import os
import random
from datetime import datetime, date, time, timezone, tzinfo  # noqa: I251
from itertools import chain, count
from time import sleep
from typing import Any, Optional, Literal, Sequence, Dict, Iterable, List, Tuple
from unittest import mock
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa
import pytz
import pytest
from pytest_mock import MockerFixture

import dlt
from dlt.common import Decimal
from dlt.common.configuration import ConfigurationValueError
from dlt.common.configuration.container import Container
from dlt.common.configuration.exceptions import InvalidNativeValue
from dlt.common.configuration.specs import TimezoneContext
from dlt.common.configuration.specs.base_configuration import (
    BaseConfiguration,
    configspec,
)
from dlt.common.incremental.typing import TIncrementalRange
from dlt.common.json import json
from dlt.common.pendulum import pendulum, timedelta
from dlt.common.pipeline import NormalizeInfo, StateInjectableContext
from dlt.common.schema.schema import Schema
from dlt.common.schema.typing import TWriteDisposition
from dlt.common.typing import TSortOrder, TDataItem, TDataItems
from dlt.common.utils import chunks, uniq_id

from dlt.extract import DltSource
from dlt.extract.incremental import ARGS_WITH_DEFAULTS, Incremental, IncrementalResourceWrapper
from dlt.extract.pipe import Pipe
from dlt.extract.state import resource_state
from dlt.extract.incremental.exceptions import (
    IncrementalCursorInvalidCoercion,
    IncrementalCursorPathHasValueNone,
    IncrementalCursorPathMissing,
    IncrementalCursorThresholdExceeded,
    IncrementalPrimaryKeyMissing,
)
from dlt.extract.incremental.lag import apply_lag
from dlt.extract.incremental.transform import ArrowIncremental, JsonIncremental
from dlt.extract.items_transform import MapItem, MetricsItem, ValidateItem
from dlt.extract.resource import DltResource
from dlt.extract.utils import (
    digest_dedup_value,
    has_legacy_dedup_hashes,
    resolve_column_value,
)
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources.helpers.transform import take_first

from tests.extract.utils import bind_state, data_item_to_list
from tests.pipeline.utils import assert_query_column, load_table_counts
from tests.utils import (
    ALL_TEST_DATA_ITEM_FORMATS,
    TestDataItemFormat,
    data_item_length,
    data_to_item_format,
)


@pytest.fixture(autouse=True)
def switch_to_fifo():
    """most of the following tests rely on the old default fifo next item mode"""
    os.environ["EXTRACT__NEXT_ITEM_MODE"] = "fifo"
    yield
    del os.environ["EXTRACT__NEXT_ITEM_MODE"]


def test_detect_incremental_arg() -> None:
    def incr_1(incremental: dlt.sources.incremental):  # type: ignore[type-arg]
        pass

    assert (
        IncrementalResourceWrapper.get_incremental_arg(inspect.signature(incr_1)).name
        == "incremental"
    )

    def incr_2(incremental: Incremental[str]):
        pass

    assert (
        IncrementalResourceWrapper.get_incremental_arg(inspect.signature(incr_2)).name
        == "incremental"
    )

    def incr_3(incremental=dlt.sources.incremental[str]("updated_at")):  # noqa
        pass

    assert (
        IncrementalResourceWrapper.get_incremental_arg(inspect.signature(incr_3)).name
        == "incremental"
    )

    def incr_4(incremental=Incremental[str]("updated_at")):  # noqa
        pass

    assert (
        IncrementalResourceWrapper.get_incremental_arg(inspect.signature(incr_4)).name
        == "incremental"
    )

    def incr_5(incremental: IncrementalResourceWrapper):
        pass

    assert IncrementalResourceWrapper.get_incremental_arg(inspect.signature(incr_5)) is None


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_single_items_last_value_state_is_updated(item_type: TestDataItemFormat) -> None:
    data = [
        {"created_at": 425},
        {"created_at": 426},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at")):
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())
    s = some_data.state["incremental"]["created_at"]
    assert s["last_value"] == 426


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_single_items_last_value_state_is_updated_transformer(
    item_type: TestDataItemFormat,
) -> None:
    data = [
        {"created_at": 425},
        {"created_at": 426},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.transformer
    def some_data(item, created_at=dlt.sources.incremental("created_at")):
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(dlt.resource([1, 2, 3], name="table") | some_data())

    s = some_data().state["incremental"]["created_at"]
    assert s["last_value"] == 426


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_batch_items_last_value_state_is_updated(item_type: TestDataItemFormat) -> None:
    data1 = [{"created_at": i} for i in range(5)]
    data2 = [{"created_at": i} for i in range(5, 10)]

    source_items1 = data_to_item_format(item_type, data1)
    source_items2 = data_to_item_format(item_type, data2)

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at")):
        yield source_items1
        yield source_items2

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 9


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_last_value_access_in_resource(item_type: TestDataItemFormat) -> None:
    values = []

    data = [{"created_at": i} for i in range(6)]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at")):
        values.append(created_at.last_value)
        yield source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())
    assert values == [None]

    p.extract(some_data())
    assert values == [None, 5]


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_unique_keys_are_deduplicated(item_type: TestDataItemFormat) -> None:
    data1 = [
        {"created_at": 1, "id": "a"},
        {"created_at": 2, "id": "b"},
        {"created_at": 3, "id": "c"},
        {"created_at": 3, "id": "d"},
        {"created_at": 3, "id": "e"},
    ]
    data2 = [
        {"created_at": 4, "id": "g"},
        {"created_at": 3, "id": "c"},
        {"created_at": 3, "id": "d"},
        {"created_at": 3, "id": "e"},
        {"created_at": 3, "id": "f"},
    ]

    source_items1 = data_to_item_format(item_type, data1)
    source_items2 = data_to_item_format(item_type, data2)

    @dlt.resource(primary_key="id")
    def some_data(created_at=dlt.sources.incremental("created_at")):
        if created_at.last_value is None:
            yield from source_items1
        else:
            yield from source_items2

    p = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )
    p.run(some_data())
    p.run(some_data())

    with p.sql_client() as c:
        with c.execute_query("SELECT created_at, id FROM some_data order by created_at, id") as cur:
            rows = cur.fetchall()

    assert rows == [(1, "a"), (2, "b"), (3, "c"), (3, "d"), (3, "e"), (3, "f"), (4, "g")]


@pytest.mark.parametrize("write_disposition", ["append", "merge"])
@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_incremental_boundary_dedup_keeps_newer_rows_with_same_primary_key(
    item_type: TestDataItemFormat, write_disposition: TWriteDisposition
) -> None:
    """Boundary dedup with a single-column primary_key drops only the already loaded boundary
    row, not newer rows sharing its key. A user column named `_dlt_index` is loaded as is."""
    runs = [
        [{"id": 1, "ts": 10, "v": "a", "_dlt_index": 0}],
        [
            {"id": 1, "ts": 10, "v": "a", "_dlt_index": 0},
            {"id": 1, "ts": 12, "v": "b", "_dlt_index": 1},
            {"id": 2, "ts": 11, "v": "c", "_dlt_index": 2},
        ],
    ]

    @dlt.resource(name="ev", primary_key="id", write_disposition=write_disposition)
    def ev(batch: List[Dict[str, Any]], ts=dlt.sources.incremental("ts")):
        yield from data_to_item_format(item_type, batch)

    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    for batch in runs:
        p.run(ev(batch))

    with p.sql_client() as client:
        rows = client.execute_sql("SELECT id, ts, v, _dlt_index FROM ev ORDER BY ts, id")
    if write_disposition == "merge":
        # the newer version of id 1 replaces the loaded one
        assert rows == [(2, 11, "c", 2), (1, 12, "b", 1)]
    else:
        assert rows == [(1, 10, "a", 0), (2, 11, "c", 2), (1, 12, "b", 1)]


def test_pandas_index_as_dedup_key() -> None:
    from dlt.common.libs.pandas import pandas_to_arrow, pandas as pd

    some_data, p = _make_dedup_pipeline("pandas")

    # no index
    no_index_r = some_data.with_name(new_name="no_index")
    p.run(no_index_r)
    p.run(no_index_r)
    data_ = p.dataset().no_index.arrow()
    assert data_.schema.names == ["created_at", "id"]
    assert data_["id"].to_pylist() == ["a", "b", "c", "d", "e", "f", "g"]

    # unnamed index: explicitly converted
    unnamed_index_r = some_data.with_name(new_name="unnamed_index").add_map(
        lambda df: pandas_to_arrow(df, preserve_index=True)
    )
    # use it (as in arrow table) to deduplicate
    unnamed_index_r.incremental.primary_key = "__index_level_0__"
    p.run(unnamed_index_r)
    p.run(unnamed_index_r)
    data_ = p.dataset().unnamed_index.arrow()
    assert data_.schema.names == ["created_at", "id", "index_level_0"]
    # indexes 2 and 3 are removed from second batch because they were in the previous batch
    # and the created_at overlapped so they got deduplicated
    assert data_["index_level_0"].to_pylist() == [0, 1, 2, 3, 4, 0, 1, 4]

    def _make_named_index(df_: pd.DataFrame) -> pd.DataFrame:
        df_.index = pd.RangeIndex(start=0, stop=len(df_), step=1, name="order_id")
        return df_

    # named index explicitly converted
    named_index_r = some_data.with_name(new_name="named_index").add_map(
        lambda df: pandas_to_arrow(_make_named_index(df), preserve_index=True)
    )
    # use it (as in arrow table) to deduplicate
    named_index_r.incremental.primary_key = "order_id"
    p.run(named_index_r)
    p.run(named_index_r)
    data_ = p.dataset().named_index.arrow()
    assert data_.schema.names == ["created_at", "id", "order_id"]
    assert data_["order_id"].to_pylist() == [0, 1, 2, 3, 4, 0, 1, 4]

    # named index explicitly converted
    named_index_impl_r = some_data.with_name(new_name="named_index_impl").add_map(
        lambda df: _make_named_index(df)
    )
    p.run(named_index_impl_r)
    p.run(named_index_impl_r)
    data_ = p.dataset().named_index_impl.arrow()
    assert data_.schema.names == ["created_at", "id"]
    assert data_["id"].to_pylist() == ["a", "b", "c", "d", "e", "f", "g"]


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_unique_rows_by_hash_are_deduplicated(item_type: TestDataItemFormat) -> None:
    some_data, p = _make_dedup_pipeline(item_type)
    p.run(some_data())
    p.run(some_data())

    with p.sql_client() as c:
        with c.execute_query("SELECT created_at, id FROM some_data ORDER BY created_at, id") as cur:
            rows = cur.fetchall()
    print(rows)
    assert rows == [(1, "a"), (2, "b"), (3, "c"), (3, "d"), (3, "e"), (3, "f"), (4, "g")]


def _make_dedup_pipeline(item_type: TestDataItemFormat):
    data1 = [
        {"created_at": 1, "id": "a"},
        {"created_at": 2, "id": "b"},
        {"created_at": 3, "id": "c"},
        {"created_at": 3, "id": "d"},
        {"created_at": 3, "id": "e"},
    ]
    data2 = [
        {"created_at": 3, "id": "c"},
        {"created_at": 3, "id": "d"},
        {"created_at": 3, "id": "e"},
        {"created_at": 3, "id": "f"},
        {"created_at": 4, "id": "g"},
    ]
    source_items1 = data_to_item_format(item_type, data1)
    source_items2 = data_to_item_format(item_type, data2)

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at")):
        if created_at.last_value is None:
            yield from source_items1
        else:
            yield from source_items2

    p = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )
    return some_data, p


def test_nested_cursor_path() -> None:
    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("data.items[0].created_at")):
        yield {"data": {"items": [{"created_at": 2}]}}

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "data.items[0].created_at"
    ]
    assert s["last_value"] == 2


@pytest.mark.parametrize("item_type", ["arrow-table", "pandas"])
def test_nested_cursor_path_arrow_fails(item_type: TestDataItemFormat) -> None:
    data = [{"data": {"items": [{"created_at": 2}]}}]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("data.items[0].created_at")):
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    with pytest.raises(PipelineStepFailed) as py_ex:
        p.extract(some_data())

    ex: PipelineStepFailed = py_ex.value
    assert isinstance(ex.exception, IncrementalCursorPathMissing)
    assert ex.exception.json_path == "data.items[0].created_at"


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_explicit_initial_value(item_type: TestDataItemFormat) -> None:
    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at")):
        data = [{"created_at": created_at.last_value}]
        yield from data_to_item_format(item_type, data)

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data(created_at=4242))

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 4242


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_explicit_incremental_instance(item_type: TestDataItemFormat) -> None:
    data = [{"inserted_at": 242, "some_uq": 444}]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource(primary_key="some_uq")
    def some_data(incremental=dlt.sources.incremental("created_at", initial_value=0)):
        assert incremental.cursor_path == "inserted_at"
        assert incremental.initial_value == 241
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data(incremental=dlt.sources.incremental("inserted_at", initial_value=241)))


@dlt.resource
def some_data_from_config(
    call_no: int,
    item_type: TestDataItemFormat,
    created_at: Optional[dlt.sources.incremental[str]] = dlt.secrets.value,
):
    assert created_at.cursor_path == "created_at"
    # start value will update to the last_value on next call
    if call_no == 1:
        assert created_at.initial_value == "2022-02-03T00:00:00Z"
        assert created_at.start_value == "2022-02-03T00:00:00Z"
    if call_no == 2:
        assert created_at.initial_value == "2022-02-03T00:00:00Z"
        assert created_at.start_value == "2022-02-03T00:00:01Z"
    data = [{"created_at": "2022-02-03T00:00:01Z"}]
    source_items = data_to_item_format(item_type, data)
    yield from source_items


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_optional_incremental_from_config(item_type: TestDataItemFormat) -> None:
    os.environ["SOURCES__TEST_INCREMENTAL__SOME_DATA_FROM_CONFIG__CREATED_AT__CURSOR_PATH"] = (
        "created_at"
    )
    os.environ["SOURCES__TEST_INCREMENTAL__SOME_DATA_FROM_CONFIG__CREATED_AT__INITIAL_VALUE"] = (
        "2022-02-03T00:00:00Z"
    )

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data_from_config(1, item_type))
    p.extract(some_data_from_config(2, item_type))


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_optional_incremental_not_passed(item_type: TestDataItemFormat) -> None:
    """Resource still runs when no incremental is passed"""
    data = [1, 2, 3]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(created_at: Optional[dlt.sources.incremental[str]] = None):
        yield source_items

    result = list(some_data())
    assert result == source_items


@configspec
class OptionalIncrementalConfig(BaseConfiguration):
    incremental: Optional[dlt.sources.incremental] = None  # type: ignore[type-arg]


@dlt.resource(spec=OptionalIncrementalConfig)
def optional_incremental_arg_resource(
    item_type: TestDataItemFormat, incremental: Optional[dlt.sources.incremental[Any]] = None
) -> Any:
    data = [1, 2, 3]
    source_items = data_to_item_format(item_type, data)
    assert incremental is None
    yield source_items


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_optional_arg_from_spec_not_passed(item_type: TestDataItemFormat) -> None:
    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(optional_incremental_arg_resource(item_type))


@configspec
class SomeDataOverrideConfiguration(BaseConfiguration):
    created_at: dlt.sources.incremental = dlt.sources.incremental("updated_at", initial_value="2022-02-03T00:00:00Z")  # type: ignore[type-arg]


# provide what to inject via spec. the spec contain the default
@dlt.resource(spec=SomeDataOverrideConfiguration)
def some_data_override_config(
    item_type: TestDataItemFormat, created_at: dlt.sources.incremental[str] = dlt.config.value
):
    assert created_at.cursor_path == "created_at"
    assert created_at.initial_value == "2000-02-03T00:00:00Z"
    data = [{"created_at": "2023-03-03T00:00:00Z"}]
    source_items = data_to_item_format(item_type, data)
    yield from source_items


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_override_initial_value_from_config(item_type: TestDataItemFormat) -> None:
    # use the shortest possible config version
    # os.environ['SOURCES__TEST_INCREMENTAL__SOME_DATA_OVERRIDE_CONFIG__CREATED_AT__INITIAL_VALUE'] = '2000-02-03T00:00:00Z'
    os.environ["CREATED_AT__CURSOR_PATH"] = "created_at"
    os.environ["CREATED_AT__INITIAL_VALUE"] = "2000-02-03T00:00:00Z"

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data_override_config(item_type))


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_override_primary_key_in_pipeline(item_type: TestDataItemFormat) -> None:
    """Primary key hint passed to pipeline is propagated through apply_hints"""
    data = [{"created_at": 22, "id": 2, "other_id": 5}, {"created_at": 22, "id": 2, "other_id": 6}]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource(primary_key="id")
    def some_data(created_at=dlt.sources.incremental("created_at")):
        # TODO: this only works because incremental instance is shared across many copies of the resource
        assert some_data.incremental.primary_key == ["id", "other_id"]

        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data, primary_key=["id", "other_id"])


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_composite_primary_key(item_type: TestDataItemFormat) -> None:
    data = [
        {"created_at": 1, "isrc": "AAA", "market": "DE"},
        {"created_at": 2, "isrc": "BBB", "market": "DE"},
        {"created_at": 2, "isrc": "CCC", "market": "US"},
        {"created_at": 2, "isrc": "AAA", "market": "DE"},
        {"created_at": 2, "isrc": "CCC", "market": "DE"},
        {"created_at": 2, "isrc": "DDD", "market": "DE"},
        {"created_at": 1, "isrc": "CCC", "market": "DE"},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource(primary_key=["isrc", "market"])
    def some_data(created_at=dlt.sources.incremental("created_at")):
        yield from source_items

    p = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )
    p.run(some_data())

    with p.sql_client() as c:
        with c.execute_query(
            "SELECT created_at, isrc, market FROM some_data order by created_at, isrc, market"
        ) as cur:
            rows = cur.fetchall()

    expected = {
        (1, "AAA", "DE"),
        (2, "AAA", "DE"),
        (2, "BBB", "DE"),
        (2, "CCC", "DE"),
        (2, "CCC", "US"),
        (2, "DDD", "DE"),
        (1, "CCC", "DE"),
    }
    assert set(rows) == expected


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_last_value_func_min(item_type: TestDataItemFormat) -> None:
    data = [
        {"created_at": 10},
        {"created_at": 11},
        {"created_at": 9},
        {"created_at": 10},
        {"created_at": 8},
        {"created_at": 22},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at", last_value_func=min)):
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]

    assert s["last_value"] == 8


def test_last_value_func_custom() -> None:
    def last_value(values):
        return max(values) + 1

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at", last_value_func=last_value)):
        yield {"created_at": 9}
        yield {"created_at": 10}

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 11


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_datetime_type(item_type: TestDataItemFormat) -> None:
    initial_value = pendulum.now()
    data = [
        {"created_at": initial_value + timedelta(minutes=1)},
        {"created_at": initial_value + timedelta(minutes=3)},
        {"created_at": initial_value + timedelta(minutes=2)},
        {"created_at": initial_value + timedelta(minutes=4)},
        {"created_at": initial_value + timedelta(minutes=2)},
    ]

    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at", initial_value)):
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == initial_value + timedelta(minutes=4)
    # fresh state: start_value snapshots the configured initial_value
    assert s["start_value"] == initial_value


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_incremental_transform_return_empty_rows_with_lag(item_type: TestDataItemFormat) -> None:
    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental(
            "created_at", initial_value="2024-11-01T08:00:00+08:00", lag=3600
        )
    ):
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())

    first_run_data = [{"id": 1, "value": 10, "created_at": "2024-11-01T12:00:00+08:00"}]
    source_items = data_to_item_format(item_type, first_run_data)

    p.extract(some_data())
    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]

    assert s["last_value"] == "2024-11-01T12:00:00+08:00"

    second_run_data = [{"id": 1, "value": 10, "created_at": "2024-11-01T10:00:00+08:00"}]
    source_items = data_to_item_format(item_type, second_run_data)

    p.extract(some_data())
    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]

    assert s["last_value"] == "2024-11-01T12:00:00+08:00"


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_legacy_unique_hashes_dedup_boundary(item_type: TestDataItemFormat) -> None:
    """Hashes written before 1.29 keep matching in their own format until the cursor moves on."""
    rows: List[Dict[str, Any]] = [{"id": 1, "v": 10}, {"id": 2, "v": 20}, {"id": 3, "v": 20}]
    # 15 byte digests of the two rows on the boundary, as dlt wrote them before 1.29
    legacy_hashes = ["l0X+94h1WS9GCZKf91oU", "6K1oWMqvXc28CwBbSv5B"]

    @dlt.resource
    def some_data(v=dlt.sources.incremental("v")):
        yield from data_to_item_format(item_type, rows)

    with Container().injectable_context(StateInjectableContext(state={})):
        r = some_data()
        assert data_item_length(list(r)) == 3
        s = r.state["incremental"]["v"]
        assert s["last_value"] == 20
        # the state as an older version left it
        s["unique_hashes"] = list(legacy_hashes)

        # both boundary rows are recognized and only the new one at the boundary comes through
        rows = rows + [{"id": 4, "v": 20}]
        r = some_data()
        assert data_item_length(list(r)) == 1
        # the set was not rebuilt, so the new hash joins it in the legacy format
        assert set(r.state["incremental"]["v"]["unique_hashes"]) == set(
            legacy_hashes + ["kGqfog0fPWbTfETshA8j"]
        )

        # a row past the boundary rebuilds the set in the short format
        rows = rows + [{"id": 5, "v": 30}]
        r = some_data()
        assert data_item_length(list(r)) == 1
        assert r.state["incremental"]["v"]["unique_hashes"] == [digest_dedup_value(rows[-1])]


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize(
    "primary_key",
    [(), "", lambda item: ()],
    ids=["empty-tuple", "empty-string", "callable-empty-tuple"],
)
def test_empty_primary_key_disables_deduplication(
    item_type: TestDataItemFormat, primary_key: Any
) -> None:
    """Any empty primary key, also one a callable returns, disables boundary deduplication."""
    rows: List[Dict[str, Any]] = [{"id": 1, "v": 10}, {"id": 2, "v": 20}]

    @dlt.resource
    def some_data(v=dlt.sources.incremental("v", primary_key=primary_key)):
        yield from data_to_item_format(item_type, rows)

    with Container().injectable_context(StateInjectableContext(state={})):
        r = some_data()
        assert data_item_length(list(r)) == 2
        assert r.state["incremental"]["v"]["unique_hashes"] == []

        # the row on the boundary loads again
        rows = rows + [{"id": 3, "v": 20}]
        r = some_data()
        assert data_item_length(list(r)) == 2
        assert r.state["incremental"]["v"]["unique_hashes"] == []


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_datetime_primary_key_dedup_preserves_dst_fold(item_type: TestDataItemFormat) -> None:
    """The two occurrences of a repeated hour are distinct keys at the same cursor boundary."""

    @dlt.resource(primary_key="id")
    def events(fold: int, cursor=dlt.sources.incremental("v")):
        rows = [
            {"id": pendulum.datetime(2024, 10, 27, 2, 30, tz="Europe/Berlin", fold=fold), "v": 10}
        ]
        yield from data_to_item_format(item_type, rows)

    with Container().injectable_context(StateInjectableContext(state={})):
        assert data_item_length(list(events(0))) == 1
        assert data_item_length(list(events(1))) == 1
        assert data_item_length(list(events(0))) == 0
        assert data_item_length(list(events(1))) == 0


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_unique_hashes_are_stored_sorted(item_type: TestDataItemFormat) -> None:
    # many rows share the last cursor value so that set order differs from sorted order
    data = [{"id": i, "updated_at": 1 if i < 2 else 2} for i in range(40)]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource(primary_key="id")
    def some_data(updated_at=dlt.sources.incremental("updated_at")):
        yield source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())

    hashes = some_data.state["incremental"]["updated_at"]["unique_hashes"]
    assert len(hashes) == 38
    assert hashes == sorted(hashes)


def test_rows_sharing_last_value_are_hashed_once(mocker: MockerFixture) -> None:
    @dlt.resource
    def some_data(updated_at=dlt.sources.incremental("updated_at")):
        for page in range(4):
            yield [{"id": page * 3 + i, "updated_at": 1} for i in range(3)]

    @dlt.transformer
    def change_rows(rows):
        # rows change after they were hashed, this must not change the hashes in state
        for row in rows:
            row["changed"] = True
        yield rows

    hash_row = mocker.spy(JsonIncremental, "compute_unique_value")
    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data() | change_rows())

    assert hash_row.call_count == 12
    assert some_data.state["incremental"]["updated_at"]["unique_hashes"] == sorted(
        digest_dedup_value({"id": i, "updated_at": 1}) for i in range(12)
    )

    # all rows are recognized in the next run
    assert list(some_data()) == []


@pytest.mark.parametrize("second_run", ["same_rows", "reversed_rows", "changed_rows"])
def test_primary_key_yielded_with_rows_deduplicates_next_run(second_run: str) -> None:
    """Primary key is yielded together with the first page, as in the `dlt.mark.with_hints` docs
    example, and all pages share the last cursor value.
    """

    def get_some_data(rows: List[Dict[str, Any]]) -> DltResource:
        # a new resource on each run, like in a new process, so it does not know the key yet
        @dlt.resource(name="some_data")
        def some_data(updated_at=dlt.sources.incremental("updated_at")):
            first_page, *pages = chunks(rows, 2)
            yield dlt.mark.with_hints(first_page, dlt.mark.make_hints(primary_key="id"))
            yield from pages

        return some_data()

    rows = [{"id": i, "updated_at": 1, "value": "a"} for i in range(6)]
    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    p.run(get_some_data(rows))
    # all rows were loaded in the previous run, also when they come in another order or changed
    if second_run == "reversed_rows":
        rows = rows[::-1]
    elif second_run == "changed_rows":
        rows = [{**row, "value": "b"} for row in rows]
    p.run(get_some_data(rows))

    loaded_ids = sorted(row[0] for row in p.dataset().some_data.select("id").fetchall())
    assert loaded_ids == list(range(6))


def test_hints_yielded_with_filtered_out_rows_reach_resource() -> None:
    @dlt.resource
    def some_data(updated_at=dlt.sources.incremental("updated_at", initial_value=2)):
        # all rows of the first page are below the initial value
        yield dlt.mark.with_hints(
            [{"id": 1, "updated_at": 1, "amount": "1.5"}],
            dlt.mark.make_hints(primary_key="id", columns={"amount": {"data_type": "decimal"}}),
        )
        # a table variant brings its own key, the incremental keeps the resource key
        yield dlt.mark.with_hints(
            [{"id": 3, "updated_at": 2, "code": "x"}],
            dlt.mark.make_hints(table_name="variant", primary_key="code"),
            create_table_variant=True,
        )
        yield [{"id": 2, "updated_at": 2, "amount": "2.5"}]

    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    p.run(some_data())

    table = p.default_schema.get_table("some_data")
    assert table["columns"]["id"]["primary_key"] is True
    assert table["columns"]["amount"]["data_type"] == "decimal"
    assert [row[0] for row in p.dataset().some_data.select("id").fetchall()] == [2]
    state = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"]
    assert state["updated_at"]["unique_hashes"] == sorted(digest_dedup_value(i) for i in (2, 3))


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_descending_order_unique_hashes(item_type: TestDataItemFormat) -> None:
    """Resource returns items in descending order but using `max` last value function.
    Only hash matching last_value are stored.
    """
    data = [{"created_at": i} for i in reversed(range(15, 25))]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at", 20)):
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]

    assert s["unique_hashes"] == [digest_dedup_value({"created_at": 24})]

    # make sure nothing is returned on a next run, source will use state from the active pipeline
    assert list(some_data()) == []


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_unique_keys_json_identifiers(item_type: TestDataItemFormat) -> None:
    """Uses primary key name that is matching the name of the JSON element in the original namespace but gets converted into destination namespace"""

    @dlt.resource(primary_key="DelTa")
    def some_data(last_timestamp=dlt.sources.incremental("ts")):
        data = [{"DelTa": i, "ts": pendulum.now().add(days=i).timestamp()} for i in range(-10, 10)]
        source_items = data_to_item_format(item_type, data)
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data, destination="duckdb")
    # check if default schema contains normalized PK
    assert p.default_schema.tables["some_data"]["columns"]["del_ta"]["primary_key"] is True
    with p.sql_client() as c:
        with c.execute_query("SELECT del_ta FROM some_data") as cur:
            rows = cur.fetchall()
    assert len(rows) == 20

    # get data again
    sleep(0.1)
    load_info = p.run(some_data, destination="duckdb")
    # something got loaded = wee create 20 elements starting from now. so one element will be in the future comparing to previous 20 elements
    assert len(load_info.loads_ids) == 1
    with p.sql_client() as c:
        # with c.execute_query("SELECT del_ta FROM some_data WHERE _dlt_load_id = %s", load_info.loads_ids[0]) as cur:
        #     rows = cur.fetchall()
        with c.execute_query("SELECT del_ta FROM some_data") as cur:
            rows2 = cur.fetchall()
    assert len(rows2) == 21
    assert rows2[-1][0] == 9


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_missing_primary_key(item_type: TestDataItemFormat) -> None:
    @dlt.resource(primary_key="DELTA")
    def some_data(last_timestamp=dlt.sources.incremental("ts")):
        data = [{"delta": i, "ts": pendulum.now().add(days=i).timestamp()} for i in range(-10, 10)]
        source_items = data_to_item_format(item_type, data)
        yield from source_items

    with pytest.raises(IncrementalPrimaryKeyMissing) as py_ex:
        list(some_data())
    assert py_ex.value.primary_key_column == "DELTA"


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_missing_cursor_field(item_type: TestDataItemFormat) -> None:
    os.environ["COMPLETED_PROB"] = "1.0"  # make it complete immediately

    @dlt.resource
    def some_data(last_timestamp=dlt.sources.incremental("item.timestamp")):
        data = [{"delta": i, "ts": pendulum.now().add(days=i).timestamp()} for i in range(-10, 10)]
        source_items = data_to_item_format(item_type, data)
        yield from source_items

    with pytest.raises(IncrementalCursorPathMissing) as py_ex:
        list(some_data())
    assert py_ex.value.json_path == "item.timestamp"

    # same thing when run in pipeline
    with pytest.raises(PipelineStepFailed) as pip_ex:
        dlt.run(some_data(), destination="dummy")
    assert isinstance(pip_ex.value.__context__, IncrementalCursorPathMissing)
    assert pip_ex.value.__context__.json_path == "item.timestamp"


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_path_none_includes_records_and_updates_incremental_cursor_1(
    item_type: TestDataItemFormat,
) -> None:
    data = [
        {"id": 1, "created_at": None},
        {"id": 2, "created_at": 1},
        {"id": 3, "created_at": 2},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="include")
    ):
        yield source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(), destination="duckdb")

    assert_query_column(p, "select count(id) from some_data", [3])
    assert_query_column(p, "select count(created_at) from some_data", [2])

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 2


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_path_none_does_not_include_overlapping_records(
    item_type: TestDataItemFormat,
) -> None:
    @dlt.resource
    def some_data(
        invocation: int,
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="include"),
    ):
        if invocation == 1:
            yield data_to_item_format(
                item_type,
                [
                    {"id": 1, "created_at": None},
                    {"id": 2, "created_at": 1},
                    {"id": 3, "created_at": 2},
                ],
            )
        elif invocation == 2:
            yield data_to_item_format(
                item_type,
                [
                    {"id": 4, "created_at": 1},
                    {"id": 5, "created_at": None},
                    {"id": 6, "created_at": 3},
                ],
            )

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(1), destination="duckdb")
    p.run(some_data(2), destination="duckdb")

    assert_query_column(p, "select id from some_data order by id", [1, 2, 3, 5, 6])
    assert_query_column(
        p, "select created_at from some_data order by created_at", [1, 2, 3, None, None]
    )

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 3


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_path_none_includes_records_and_updates_incremental_cursor_2(
    item_type: TestDataItemFormat,
) -> None:
    data = [
        {"id": 1, "created_at": 1},
        {"id": 2, "created_at": None},
        {"id": 3, "created_at": 2},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="include")
    ):
        yield source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(), destination="duckdb")

    assert_query_column(p, "select count(id) from some_data", [3])
    assert_query_column(p, "select count(created_at) from some_data", [2])

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 2


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_path_none_includes_records_and_updates_incremental_cursor_3(
    item_type: TestDataItemFormat,
) -> None:
    data = [
        {"id": 1, "created_at": 1},
        {"id": 2, "created_at": 2},
        {"id": 3, "created_at": None},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="include")
    ):
        yield source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(), destination="duckdb")
    assert_query_column(p, "select count(id) from some_data", [3])
    assert_query_column(p, "select count(created_at) from some_data", [2])

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 2


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_path_none_includes_records_without_cursor_path(
    item_type: TestDataItemFormat,
) -> None:
    data = [
        {"id": 1, "created_at": 1},
        {"id": 2},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="include")
    ):
        yield source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(), destination="duckdb")
    assert_query_column(p, "select count(id) from some_data", [2])
    assert_query_column(p, "select count(created_at) from some_data", [1])

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 1


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_path_none_excludes_records_and_updates_incremental_cursor(
    item_type: TestDataItemFormat,
) -> None:
    data = [
        {"id": 1, "created_at": 1},
        {"id": 2, "created_at": 2},
        {"id": 3, "created_at": None},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="exclude")
    ):
        yield source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(), destination="duckdb")
    assert_query_column(p, "select count(id) from some_data", [2])

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 2


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("typed_nulls", [True, False], ids=["typed-nulls", "null-type"])
@pytest.mark.parametrize("on_cursor_value_missing", ["include", "exclude"])
def test_cursor_path_none_only_batch(
    item_type: TestDataItemFormat, typed_nulls: bool, on_cursor_value_missing: str
) -> None:
    """Batch with only null cursor values does not close a bounded source nor change state"""
    null_rows = [{"id": 1, "created_at": None}, {"id": 2, "created_at": None}]
    rows = [{"id": 3, "created_at": 5}, {"id": 4, "created_at": 6}]
    if typed_nulls:
        # slice nulls from a frame that has values so the cursor column keeps its data type
        all_items = data_to_item_format(item_type, null_rows + rows)
        frame = all_items if item_type == "object" else all_items[0]
        null_page, page = frame[:2], frame[2:]
    else:
        null_page = data_to_item_format(item_type, null_rows)
        page = data_to_item_format(item_type, rows)

    requested_pages = []

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental(
            "created_at",
            initial_value=2,
            end_value=10,
            row_order="asc",
            on_cursor_value_missing=on_cursor_value_missing,  # type: ignore[arg-type]
        )
    ):
        requested_pages.append(1)
        yield null_page
        requested_pages.append(2)
        yield page

    result = list(some_data())
    assert requested_pages == [1, 2]
    ids = [row["id"] for item in result for row in data_item_to_list(item_type, [item])]
    assert sorted(ids) == ([1, 2, 3, 4] if on_cursor_value_missing == "include" else [3, 4])

    # incremental state stays as it was, with and without initial value
    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    for initial_value in (None, 2):
        null_data = dlt.resource(null_page, name=f"null_data_{initial_value}")
        null_data.apply_hints(
            incremental=dlt.sources.incremental(
                "created_at",
                initial_value=initial_value,
                on_cursor_value_missing=on_cursor_value_missing,  # type: ignore[arg-type]
            )
        )
        p.extract(null_data)
        s = p.state["sources"][p.default_schema_name]["resources"][null_data.name]["incremental"][
            "created_at"
        ]
        assert s["last_value"] == initial_value
        assert s["unique_hashes"] == []


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_path_none_only_batch_keeps_timezone_adaptation(
    item_type: TestDataItemFormat,
) -> None:
    """Naive initial value still follows tz-aware data that comes after a batch of null cursors"""
    rows = [
        {"id": 1, "created_at": None},
        {"id": 2, "created_at": datetime(2024, 1, 2, 20, 0, tzinfo=timezone.utc)},
    ]
    all_items = data_to_item_format(item_type, rows)
    frame = all_items if item_type == "object" else all_items[0]
    naive_initial_value = datetime(2024, 1, 3)

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental(
            "created_at", initial_value=naive_initial_value, on_cursor_value_missing="exclude"
        )
    ):
        yield frame[:1]
        yield frame[1:]

    # naive initial value is 2024-01-02 18:30 UTC in this timezone, so the row is in range
    with Container().injectable_context(TimezoneContext("Asia/Kolkata")):
        result = list(some_data())
    ids = [row["id"] for item in result for row in data_item_to_list(item_type, [item])]
    assert ids == [2]


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_path_none_can_raise_on_none_1(item_type: TestDataItemFormat) -> None:
    data = [
        {"id": 1, "created_at": 1},
        {"id": 2, "created_at": None},
        {"id": 3, "created_at": 2},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="raise")
    ):
        yield source_items

    with pytest.raises(IncrementalCursorPathHasValueNone) as py_ex:
        list(some_data())
    assert py_ex.value.json_path == "created_at"

    # same thing when run in pipeline
    with pytest.raises(PipelineStepFailed) as pip_ex:
        p = dlt.pipeline(pipeline_name="p" + uniq_id())
        p.extract(some_data())

    assert isinstance(pip_ex.value.__context__, IncrementalCursorPathHasValueNone)
    assert pip_ex.value.__context__.json_path == "created_at"


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_path_none_can_raise_on_none_2(item_type: TestDataItemFormat) -> None:
    data = [
        {"id": 1, "created_at": 1},
        {"id": 2},
        {"id": 3, "created_at": 2},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="raise")
    ):
        yield source_items

    # there is no fixed, error because cursor path is missing
    if item_type == "object":
        with pytest.raises(IncrementalCursorPathMissing) as ex:
            list(some_data())
        assert ex.value.json_path == "created_at"
    # there is a fixed schema, error because value is null
    else:
        with pytest.raises(IncrementalCursorPathHasValueNone) as e:
            list(some_data())
        assert e.value.json_path == "created_at"

    # same thing when run in pipeline
    with pytest.raises(PipelineStepFailed) as e:  # type: ignore[assignment]
        p = dlt.pipeline(pipeline_name="p" + uniq_id())
        p.extract(some_data())
    if item_type == "object":
        assert isinstance(e.value.__context__, IncrementalCursorPathMissing)
    else:
        assert isinstance(e.value.__context__, IncrementalCursorPathHasValueNone)
    assert e.value.__context__.json_path == "created_at"


@pytest.mark.parametrize("item_type", ["arrow-table", "arrow-batch", "pandas"])
def test_cursor_path_none_can_raise_on_column_missing(item_type: TestDataItemFormat) -> None:
    data = [
        {"id": 1},
        {"id": 2},
        {"id": 3},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="raise")
    ):
        yield source_items

    with pytest.raises(IncrementalCursorPathMissing) as py_ex:
        list(some_data())
    assert py_ex.value.json_path == "created_at"

    # same thing when run in pipeline
    with pytest.raises(PipelineStepFailed) as pip_ex:
        p = dlt.pipeline(pipeline_name="p" + uniq_id())
        p.extract(some_data())
    assert pip_ex.value.__context__.json_path == "created_at"  # type: ignore[attr-defined]
    assert isinstance(pip_ex.value.__context__, IncrementalCursorPathMissing)


@pytest.mark.parametrize("item_type", ["arrow-table", "arrow-batch"])
def test_cursor_path_not_nullable_arrow(
    item_type: TestDataItemFormat,
) -> None:
    @dlt.resource
    def some_data(
        invocation: int,
        created_at=dlt.sources.incremental("created_at", on_cursor_value_missing="include"),
    ):
        if invocation == 1:
            data = [
                {"id": 1, "created_at": 1},
                {"id": 2, "created_at": 1},
                {"id": 3, "created_at": 2},
            ]
        elif invocation == 2:
            data = [
                {"id": 4, "created_at": 1},
                {"id": 5, "created_at": 2},
                {"id": 6, "created_at": 3},
            ]

        schema = pa.schema(
            [
                pa.field("id", pa.int32(), nullable=False),
                pa.field("created_at", pa.int32(), nullable=False),
            ]
        )
        id_array = pa.array([item["id"] for item in data], type=pa.int32())
        created_at_array = pa.array([item["created_at"] for item in data], type=pa.int32())
        if item_type == "arrow-table":
            source_items = [pa.Table.from_arrays([id_array, created_at_array], schema=schema)]
        elif item_type == "arrow-batch":
            source_items = [pa.RecordBatch.from_arrays([id_array, created_at_array], schema=schema)]

        yield source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(1), destination="duckdb")
    p.run(some_data(2), destination="duckdb")

    assert_query_column(p, "select id from some_data order by id", [1, 2, 3, 5, 6])
    assert_query_column(p, "select created_at from some_data order by id", [1, 1, 2, 2, 3])

    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "created_at"
    ]
    assert s["last_value"] == 3


def test_cursor_path_none_nested_can_raise_on_none_1() -> None:
    # No nested json path support for pandas and arrow. See test_nested_cursor_path_arrow_fails
    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental(
            "data.items[0].created_at", on_cursor_value_missing="raise"
        )
    ):
        yield {"data": {"items": [{"created_at": None}, {"created_at": 1}]}}

    with pytest.raises(IncrementalCursorPathHasValueNone) as e:
        list(some_data())
    assert e.value.json_path == "data.items[0].created_at"


def test_cursor_path_none_nested_can_raise_on_none_2() -> None:
    # No pandas and arrow. See test_nested_cursor_path_arrow_fails
    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental(
            "data.items[*].created_at", on_cursor_value_missing="raise"
        )
    ):
        yield {"data": {"items": [{"created_at": None}, {"created_at": 1}]}}

    with pytest.raises(IncrementalCursorPathHasValueNone) as e:
        list(some_data())
    assert e.value.json_path == "data.items[*].created_at"


def test_cursor_path_none_nested_can_include_on_none_1() -> None:
    # No nested json path support for pandas and arrow. See test_nested_cursor_path_arrow_fails
    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental(
            "data.items[*].created_at", on_cursor_value_missing="include"
        )
    ):
        yield {
            "data": {
                "items": [
                    {"created_at": None},
                    {"created_at": 1},
                ]
            }
        }

    results = list(some_data())
    assert results[0]["data"]["items"] == [
        {"created_at": None},
        {"created_at": 1},
    ]

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(), destination="duckdb")

    assert_query_column(p, "select count(*) from some_data__data__items", [2])


def test_cursor_path_none_nested_can_include_on_none_2() -> None:
    # No nested json path support for pandas and arrow. See test_nested_cursor_path_arrow_fails
    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental(
            "data.items[0].created_at", on_cursor_value_missing="include"
        )
    ):
        yield {
            "data": {
                "items": [
                    {"created_at": None},
                    {"created_at": 1},
                ]
            }
        }

    results = list(some_data())
    assert results[0]["data"]["items"] == [
        {"created_at": None},
        {"created_at": 1},
    ]

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(), destination="duckdb")

    assert_query_column(p, "select count(*) from some_data__data__items", [2])


def test_cursor_path_none_nested_includes_rows_without_cursor_path() -> None:
    # No nested json path support for pandas and arrow. See test_nested_cursor_path_arrow_fails
    @dlt.resource
    def some_data(
        created_at=dlt.sources.incremental(
            "data.items[*].created_at", on_cursor_value_missing="include"
        )
    ):
        yield {
            "data": {
                "items": [
                    {"id": 1},
                    {"id": 2, "created_at": 2},
                ]
            }
        }

    results = list(some_data())
    assert results[0]["data"]["items"] == [
        {"id": 1},
        {"id": 2, "created_at": 2},
    ]

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.run(some_data(), destination="duckdb")

    assert_query_column(p, "select count(*) from some_data__data__items", [2])


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_set_default_value_for_incremental_cursor(item_type: TestDataItemFormat) -> None:
    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("updated_at")):
        yield data_to_item_format(
            item_type,
            [
                {"id": 1, "created_at": 1, "updated_at": 1},
                {"id": 2, "created_at": 4, "updated_at": None},
                {"id": 3, "created_at": 3, "updated_at": 3},
            ],
        )

    def set_default_updated_at(record):
        if record.get("updated_at") is None:
            record["updated_at"] = record.get("created_at", pendulum.now().int_timestamp)
        return record

    def set_default_updated_at_pandas(df):
        df["updated_at"] = df["updated_at"].fillna(df["created_at"])
        return df

    def set_default_updated_at_arrow(records):
        updated_at_is_null = pa.compute.is_null(records.column("updated_at"))
        updated_at_filled = pa.compute.if_else(
            updated_at_is_null, records.column("created_at"), records.column("updated_at")
        )
        if item_type == "arrow-table":
            records = records.set_column(
                records.schema.get_field_index("updated_at"),
                pa.field("updated_at", records.column("updated_at").type),
                updated_at_filled,
            )
        elif item_type == "arrow-batch":
            columns = [records.column(i) for i in range(records.num_columns)]
            columns[2] = updated_at_filled
            records = pa.RecordBatch.from_arrays(columns, schema=records.schema)
        return records

    if item_type == "object":
        func = set_default_updated_at
    elif item_type == "pandas":
        func = set_default_updated_at_pandas
    elif item_type in ["arrow-table", "arrow-batch"]:
        func = set_default_updated_at_arrow

    result = list(some_data().add_map(func, insert_at=1))
    values = data_item_to_list(item_type, result)
    assert data_item_length(values) == 3
    assert values[1]["updated_at"] == 4

    # same for pipeline run
    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data().add_map(func, insert_at=1))
    s = p.state["sources"][p.default_schema_name]["resources"]["some_data"]["incremental"][
        "updated_at"
    ]
    assert s["last_value"] == 4


def test_json_path_cursor() -> None:
    @dlt.resource
    def some_data(last_timestamp=dlt.sources.incremental("item.timestamp|modifiedAt")):
        yield [
            {"delta": i, "item": {"timestamp": pendulum.now().add(days=i).timestamp()}}
            for i in range(-10, 10)
        ]

        yield [
            {"delta": i, "item": {"modifiedAt": pendulum.now().add(days=i).timestamp()}}
            for i in range(-10, 10)
        ]

    # path should match both timestamp and modifiedAt in item
    list(some_data)


def test_remove_incremental_with_explicit_none() -> None:
    @dlt.resource
    def some_data(
        last_timestamp: Optional[dlt.sources.incremental[int]] = dlt.sources.incremental(
            "id", initial_value=9
        ),
    ):
        first_idx = last_timestamp.start_value or 0
        for idx in range(first_idx, 10):
            yield {"id": idx}

    # keeps initial value
    assert list(some_data()) == [{"id": 9}]

    # removes any initial value
    assert len(list(some_data(last_timestamp=None))) == 10


def test_remove_incremental_with_incremental_empty() -> None:
    @dlt.resource
    def some_data_optional(
        last_timestamp: Optional[dlt.sources.incremental[float]] = dlt.sources.incremental(
            "item.timestamp"
        ),
    ):
        assert last_timestamp is None
        yield 1

    # can't use EMPTY to reset incremental
    with pytest.raises(ValueError):
        list(some_data_optional(last_timestamp=dlt.sources.incremental.EMPTY))

    @dlt.resource
    def some_data(
        last_timestamp: dlt.sources.incremental[float] = dlt.sources.incremental("item.timestamp"),
    ):
        assert last_timestamp is None
        yield 1

    # we'll get the value error
    with pytest.raises(ValueError):
        list(some_data(last_timestamp=dlt.sources.incremental.EMPTY))


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_filter_processed_items(item_type: TestDataItemFormat) -> None:
    """Checks if already processed items are filtered out"""

    @dlt.resource
    def standalone_some_data(
        item_type: TestDataItemFormat, now=None, last_timestamp=dlt.sources.incremental("timestamp")
    ):
        data = [
            {"delta": i, "timestamp": (now or pendulum.now()).add(days=i).timestamp()}
            for i in range(-10, 10)
        ]
        source_items = data_to_item_format(item_type, data)
        yield from source_items

    # we get all items (no initial - nothing filtered)
    values = list(standalone_some_data(item_type))
    values = data_item_to_list(item_type, values)
    assert len(values) == 20

    # provide initial value using max function
    values = list(standalone_some_data(item_type, last_timestamp=pendulum.now().timestamp()))
    values = data_item_to_list(item_type, values)
    assert len(values) == 10
    # only the future timestamps
    assert all(v["delta"] >= 0 for v in values)

    # provide the initial value, use min function
    values = list(
        standalone_some_data(
            item_type,
            last_timestamp=dlt.sources.incremental("timestamp", pendulum.now().timestamp(), min),
        )
    )
    values = data_item_to_list(item_type, values)
    assert len(values) == 10
    # the minimum element
    assert values[0]["delta"] == -10


def test_start_value_set_to_last_value() -> None:
    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    now = pendulum.now()

    @dlt.resource
    def some_data(step, last_timestamp=dlt.sources.incremental("ts")):
        expected_last = now.add(days=step - 1)

        if step == -10:
            assert last_timestamp.start_value is None
        else:
            # print(last_timestamp.initial_value)
            # print(now.add(days=step-1).timestamp())
            assert last_timestamp.start_value == last_timestamp.last_value == expected_last
        data = [{"delta": i, "ts": now.add(days=i)} for i in range(-10, 10)]
        yield from data
        # after all yielded
        if step == -10:
            assert last_timestamp.start_value is None
        else:
            assert last_timestamp.start_value == expected_last != last_timestamp.last_value

    for i in range(-10, 10):
        r = some_data(i)
        assert len(r._pipe) == 2
        r.add_filter(take_first(i + 11), 1)
        p.run(r, destination="duckdb")


@pytest.mark.parametrize("item_type", sorted(set(ALL_TEST_DATA_ITEM_FORMATS) - {"object"}))
def test_start_value_set_to_last_value_arrow(item_type: TestDataItemFormat) -> None:
    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    now = pendulum.now()

    data = [{"delta": i, "ts": now.add(days=i)} for i in range(-10, 10)]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource
    def some_data(first: bool, last_timestamp=dlt.sources.incremental("ts")):
        if first:
            assert last_timestamp.start_value is None
        else:
            # print(last_timestamp.initial_value)
            # print(now.add(days=step-1).timestamp())
            assert last_timestamp.start_value == last_timestamp.last_value == data[-1]["ts"]
        yield from source_items
        # after all yielded
        if first:
            assert last_timestamp.start_value is None
        else:
            assert last_timestamp.start_value == data[-1]["ts"] == last_timestamp.last_value

    p.run(some_data(True))
    p.run(some_data(False))


@pytest.mark.parametrize("item_type", sorted(set(ALL_TEST_DATA_ITEM_FORMATS) - {"pandas"}))
@pytest.mark.parametrize(
    "id_value",
    ("1231231231231271872", b"1231231231231271872", pendulum.now(), 1271.78, Decimal("1231.87")),
)
def test_primary_key_types(item_type: TestDataItemFormat, id_value: Any) -> None:
    """Case when deduplication filter is empty for an Arrow table."""
    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    now = pendulum.now()

    data = [
        {
            "delta": str(i),
            "ts": now.add(days=i),
            "_id": id_value,
        }
        for i in range(-10, 10)
    ]
    source_items = data_to_item_format(item_type, data)
    start = now.add(days=-10)

    @dlt.resource
    def some_data(
        last_timestamp=dlt.sources.incremental("ts", initial_value=start, primary_key="_id"),
    ):
        yield from source_items

    p.run(some_data())
    norm_info = p.last_trace.last_normalize_info
    assert norm_info.row_counts["some_data"] == 20
    # load incrementally
    p.run(some_data())
    norm_info = p.last_trace.last_normalize_info
    assert "some_data" not in norm_info.row_counts


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_replace_resets_state(item_type: TestDataItemFormat) -> None:
    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    now = pendulum.now()

    @dlt.resource
    def standalone_some_data(
        item_type: TestDataItemFormat, now=None, last_timestamp=dlt.sources.incremental("timestamp")
    ):
        data = [
            {"delta": i, "timestamp": (now or pendulum.now()).add(days=i).timestamp()}
            for i in range(-10, 10)
        ]
        source_items = data_to_item_format(item_type, data)
        yield from source_items

    info = p.run(standalone_some_data(item_type, now))
    print(p.last_trace.last_normalize_info)
    assert len(info.loads_ids) == 1
    info = p.run(standalone_some_data(item_type, now))
    print(p.last_trace.last_normalize_info)
    print(info)
    # no data produced - no state change - no load packages
    assert len(info.loads_ids) == 0
    info = p.run(standalone_some_data(item_type, now), write_disposition="replace")
    assert len(info.loads_ids) == 1
    # the dict form keeps the state: dlt extracts nothing new, the empty load truncates the table
    info = p.run(standalone_some_data(item_type, now), write_disposition={"disposition": "replace"})
    assert len(info.loads_ids) == 1
    assert p.last_trace.last_normalize_info.row_counts["standalone_some_data"] == 0
    info = p.run(
        standalone_some_data(item_type, now),
        write_disposition={"disposition": "replace", "exclude_resource_state": False},
    )
    assert p.last_trace.last_normalize_info.row_counts["standalone_some_data"] == 20

    parent_r = standalone_some_data(item_type, now)

    @dlt.transformer(data_from=parent_r, write_disposition="append")
    def child(item):
        state = resource_state("child")
        # print(f"CHILD: {state}")
        state["mark"] = f"mark:{item['delta']}"
        yield item

    print(parent_r._pipe._steps)
    print(child._pipe._steps)

    # no data produced - no state change - no load packages
    info = p.run(child)
    assert len(info.loads_ids) == 0
    # also transformer will not receive new data
    info = p.run(child)
    assert len(info.loads_ids) == 0
    # now it will (as the parent resource also got reset)
    info = p.run(child, write_disposition="replace")
    # print(info.load_packages[0])
    assert len(info.loads_ids) == 1
    # pipeline applied hints to the child resource but it was placed into source first
    # so the original is still "append"
    assert child.write_disposition == "append"
    assert standalone_some_data.write_disposition == "append"

    # create a source where we place only child
    child.write_disposition = "replace"
    s = DltSource(Schema("comp"), "section", [child])
    extracted = {r.name: r for r in s.resources.extracted}
    assert extracted[child.name].write_disposition == "replace"
    # parent is independent from child
    assert extracted[child._pipe.parent.name].write_disposition == "append"

    # create a source where we place parent explicitly
    s = DltSource(Schema("comp"), "section", [parent_r, child])
    extracted = {r.name: r for r in s.resources.extracted}
    assert extracted[child.name].write_disposition == "replace"
    # parent is independent from child
    assert extracted[child._pipe.parent.name].write_disposition == "append"

    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    info = p.run(s)
    # print(s.state)
    assert len(info.loads_ids) == 1
    info = p.run(s)
    # print(s.state)
    # state was reset (child is replace but parent is append! so it will not generate any more items due to incremental
    # so child will reset itself on replace and never set the state...)
    assert "child" not in s.state["resources"]
    # there will be a load package to reset the state but also a load package to update the child table
    assert len(info.load_packages[0].jobs["completed_jobs"]) == 2
    assert {
        job.job_file_info.table_name for job in info.load_packages[0].jobs["completed_jobs"]
    } == {"_dlt_pipeline_state", "child"}

    # now we add child that has parent_r as parent but we add another instance of standalone_some_data explicitly
    # so we have a resource with the same name as child parent but the pipe instance is different
    s = DltSource(Schema("comp"), "section", [standalone_some_data("object", now), child])
    assert extracted[child.name].write_disposition == "replace"
    # now parent exists separately and has its own write disposition - because we search by name to identify matching resource
    assert extracted[child._pipe.parent.name].write_disposition == "append"


@pytest.mark.parametrize("hint_location", ("decorator", "apply_hints", "run"))
def test_replace_dict_keeps_incremental_state(hint_location: str) -> None:
    """The dict form of `replace` keeps the incremental state so each run replaces the table with
    the newly extracted rows only. A run without new rows leaves the table empty."""
    rows = [
        {"id": i, "updated_at": datetime(2026, 10, 1 + i, tzinfo=timezone.utc)} for i in range(3)
    ]
    replace_dict: Any = {"disposition": "replace", "exclude_resource_state": True}

    @dlt.resource(write_disposition=replace_dict if hint_location == "decorator" else "append")
    def items(updated_at=dlt.sources.incremental("updated_at")):
        yield rows

    if hint_location == "apply_hints":
        items.apply_hints(write_disposition=replace_dict)
    run_kwargs: Dict[str, Any] = (
        {"write_disposition": replace_dict} if hint_location == "run" else {}
    )

    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    p.run(items(), **run_kwargs)
    assert p.last_trace.last_normalize_info.row_counts["items"] == 3
    assert load_table_counts(p, "items")["items"] == 3

    rows.extend(
        {"id": i, "updated_at": datetime(2026, 10, 1 + i, tzinfo=timezone.utc)} for i in (3, 4)
    )
    p.run(items(), **run_kwargs)
    assert p.last_trace.last_normalize_info.row_counts["items"] == 2
    assert_query_column(p, "SELECT id FROM items ORDER BY id", [3, 4])
    cursor_state = p.state["sources"][p.default_schema_name]["resources"]["items"]["incremental"][
        "updated_at"
    ]
    assert cursor_state["last_value"] == datetime(2026, 10, 5, tzinfo=timezone.utc)
    assert cursor_state["start_value"] == datetime(2026, 10, 3, tzinfo=timezone.utc)

    # nothing new: an empty load truncates the table
    p.run(items(), **run_kwargs)
    assert load_table_counts(p, "items")["items"] == 0


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_incremental_as_transform(item_type: TestDataItemFormat) -> None:
    now = pendulum.now().timestamp()

    @dlt.resource
    def some_data():
        last_value: dlt.sources.incremental[float] = dlt.sources.incremental.from_existing_state(
            "some_data", "ts"
        )
        assert last_value.initial_value == now
        assert last_value.start_value == now
        assert last_value.cursor_path == "ts"
        assert last_value.last_value == now

        data = [{"delta": i, "ts": pendulum.now().add(days=i).timestamp()} for i in range(-10, 10)]
        source_items = data_to_item_format(item_type, data)
        yield from source_items

    r = some_data().add_step(dlt.sources.incremental("ts", initial_value=now, primary_key="delta"))
    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    info = p.run(r, destination="duckdb")
    assert len(info.loads_ids) == 1
    # persisted state has start_value snapshotted at the initial_value (fresh state)
    assert r.state["incremental"]["ts"]["start_value"] == now


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_incremental_explicit_disable_unique_check(item_type: TestDataItemFormat) -> None:
    @dlt.resource(primary_key="delta")
    def some_data(last_timestamp=dlt.sources.incremental("ts", primary_key=())):
        data = [{"delta": i, "ts": pendulum.now().timestamp()} for i in range(-10, 10)]
        source_items = data_to_item_format(item_type, data)
        yield from source_items

    with Container().injectable_context(StateInjectableContext(state={})):
        s = some_data()
        list(s)
        # no unique hashes at all
        assert s.state["incremental"]["ts"]["unique_hashes"] == []


def test_incremental_merge_preserves_dedup_key_flag() -> None:
    """Merge must preserve _dedup_key_from_hints from the explicit (other) incremental."""
    # explicit pk=() must survive merge — flag stays False
    default_inc: Incremental[int] = Incremental("cursor")
    explicit_inc: Incremental[int] = Incremental("cursor", primary_key=())
    merged = default_inc.merge(explicit_inc)
    assert merged.primary_key == ()
    assert merged._dedup_key_from_hints is False
    # resource pk cannot override
    merged.set_deduplication_key("id", from_hints=True)
    assert merged.primary_key == ()

    # explicit without pk — flag stays False from default's pk
    default_inc2: Incremental[int] = Incremental("cursor", primary_key="alt_id")
    explicit_inc2: Incremental[int] = Incremental("cursor", initial_value=0)
    merged2 = default_inc2.merge(explicit_inc2)
    assert merged2.primary_key == "alt_id"
    assert merged2._dedup_key_from_hints is False
    # resource pk cannot override — default's pk was explicitly set
    merged2.set_deduplication_key("id", from_hints=True)
    assert merged2.primary_key == "alt_id"

    # copy preserves flag
    original_inc: Incremental[int] = Incremental("cursor", primary_key=())
    copied = original_inc.copy()
    assert copied.primary_key == ()
    assert copied._dedup_key_from_hints is False
    copied.set_deduplication_key("id", from_hints=True)
    assert copied.primary_key == ()

    # parse_native_representation preserves flag
    parsed: Incremental[int] = Incremental("cursor")
    parsed.parse_native_representation(Incremental(primary_key=()))
    assert parsed._dedup_key_from_hints is False
    parsed.set_deduplication_key("id", from_hints=True)
    assert parsed.primary_key == ()


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("dedup_key", [(), "alt_id"])
def test_incremental_dedup_key_survives_resource_pk(
    item_type: TestDataItemFormat,
    dedup_key: Any,
) -> None:
    """Explicit dedup key on incremental default must not be overridden by resource pk."""
    data = [
        {"created_at": 1, "id": 1, "alt_id": 10},
        {"created_at": 1, "id": 1, "alt_id": 20},
    ]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource(primary_key="id")
    def some_data(
        created_at=dlt.sources.incremental("created_at", primary_key=dedup_key),
    ):
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data)
    assert some_data.incremental._incremental.primary_key == dedup_key
    assert some_data.incremental.primary_key == some_data.incremental._incremental.primary_key


def test_dynamic_dedup_key() -> None:
    """Callable dedup key selects primary key based on item content."""

    def dedup_key_fn(item: Any) -> str:
        return "alt_id" if item.get("type") == "a" else "id"

    @dlt.resource(primary_key="id", table_name=lambda i_: f"table_{i_['type']}")
    def some_data(created_at=dlt.sources.incremental("created_at", primary_key=dedup_key_fn)):
        yield [
            {"created_at": 1, "id": 1, "alt_id": 10, "type": "a"},
            {"created_at": 1, "id": 2, "alt_id": 10, "type": "a"},
            {"created_at": 1, "id": 3, "alt_id": 10, "type": "b"},
        ]

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data)
    # dedup_key_fn is preserved, not overridden by resource pk
    assert some_data.incremental._incremental.primary_key is dedup_key_fn
    # row 1,2: type=a → key=alt_id → value=10 (duplicate)
    # row 3: type=b → key=id → value=3
    hashes = some_data.state["incremental"]["created_at"]["unique_hashes"]
    assert set(hashes) == {digest_dedup_value(10), digest_dedup_value(3)}


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_decorator_incremental_pk_not_overridden(
    item_type: TestDataItemFormat,
) -> None:
    """When incremental with primary_key=() is set via @dlt.resource decorator,
    the resource pk must not override it."""
    data = [{"created_at": 1, "id": 1}, {"created_at": 1, "id": 2}]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource(
        primary_key="id",
        incremental=dlt.sources.incremental("created_at", primary_key=()),
    )
    def some_data(created_at: Optional[dlt.sources.incremental[int]] = None):
        yield from source_items

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data())
    assert some_data.state["incremental"]["created_at"]["unique_hashes"] == []
    assert some_data.incremental.primary_key == some_data.incremental._incremental.primary_key


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_non_aware_resource_incremental_pk_not_overridden(
    item_type: TestDataItemFormat,
) -> None:
    """When incremental with primary_key=() is set on a resource that has no
    incremental parameter (non-aware), the resource pk must not override it."""
    data = [{"created_at": 1, "id": 1}, {"created_at": 1, "id": 2}]
    source_items = data_to_item_format(item_type, data)

    @dlt.resource(primary_key="id")
    def some_data():
        yield from source_items

    r = some_data()
    r.apply_hints(incremental=dlt.sources.incremental("created_at", primary_key=()))

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(r)
    assert r.state["incremental"]["created_at"]["unique_hashes"] == []


def test_source_arg_incremental_pk_not_overridden() -> None:
    """Explicit primary_key=() passed to a source incremental arg survives the resource pk"""

    @dlt.source
    def some_source(created_at=dlt.sources.incremental("created_at")):
        @dlt.resource(primary_key="id")
        def some_data():
            yield [{"created_at": 1, "id": 1}, {"created_at": 1, "id": 2}]

        some_data.apply_hints(incremental=created_at)
        return some_data

    s = some_source(created_at=dlt.sources.incremental(primary_key=()))
    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(s)
    assert s.some_data.incremental.primary_key == ()
    assert s.some_data.state["incremental"]["created_at"]["unique_hashes"] == []


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_apply_hints_primary_key_does_not_override_incremental_empty_tuple(
    item_type: TestDataItemFormat,
) -> None:
    """Regression for #3657: apply_hints(primary_key=...) after
    apply_hints(incremental=incremental(primary_key=())) must not override the
    empty-tuple primary key that disables deduplication."""

    @dlt.resource
    def some_data(last_timestamp=dlt.sources.incremental("ts")):
        data = [{"delta": i, "ts": pendulum.now().timestamp()} for i in range(-10, 10)]
        source_items = data_to_item_format(item_type, data)
        yield from source_items

    r = some_data()
    r.apply_hints(incremental=dlt.sources.incremental("ts", primary_key=()))
    r.apply_hints(primary_key=["delta"])

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(r)
    assert r.state["incremental"]["ts"]["unique_hashes"] == []
    assert r.incremental.primary_key == r.incremental._incremental.primary_key


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_apply_hints_incremental(item_type: TestDataItemFormat) -> None:
    os.environ["COMPLETED_PROB"] = "1.0"  # make it complete immediately
    p = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="dummy")
    data = [{"created_at": 1}, {"created_at": 2}, {"created_at": 3}]
    source_items = data_to_item_format(item_type, data)

    should_have_arg = True

    @dlt.resource
    def some_data(created_at: Optional[dlt.sources.incremental[int]] = None):
        # make sure that incremental from apply_hints is here
        if should_have_arg:
            assert created_at is not None
            assert created_at.cursor_path == "created_at"
            assert created_at.last_value_func is max
        yield source_items

    # the incremental wrapper is created for a resource and the incremental value is provided via apply hints
    r = some_data()
    assert r is not some_data
    assert r.incremental is not None
    assert r.incremental.incremental is None
    r.apply_hints(incremental=dlt.sources.incremental("created_at", last_value_func=max))
    assert r.incremental.incremental is not None
    if item_type == "pandas":
        assert list(r)[0].equals(source_items[0])
    else:
        assert list(r) == source_items
    p.extract(r)
    assert "incremental" in r.state
    assert r.incremental.incremental is not None
    assert len(r._pipe) == 2
    # no more elements
    assert list(r) == []

    # same thing with explicit None
    r = some_data(created_at=None).with_name("copy")
    r.apply_hints(incremental=dlt.sources.incremental("created_at", last_value_func=max))
    if item_type == "pandas":
        assert list(r)[0].equals(source_items[0])
    else:
        assert list(r) == source_items
    p.extract(r)
    assert "incremental" in r.state
    assert list(r) == []

    # remove incremental
    should_have_arg = False
    r.apply_hints(incremental=dlt.sources.incremental.EMPTY)
    assert r.incremental is not None
    assert r.incremental.incremental is None
    if item_type == "pandas":
        assert list(r)[0].equals(source_items[0])
    else:
        assert list(r) == source_items

    # as above but we provide explicit incremental when creating resource
    p = p.drop()
    should_have_arg = True
    r = some_data(created_at=dlt.sources.incremental("created_at", last_value_func=min))
    # hints have precedence, as expected
    r.apply_hints(incremental=dlt.sources.incremental("created_at", last_value_func=max))
    p.extract(r)
    assert "incremental" in r.state
    # max value
    assert r.state["incremental"]["created_at"]["last_value"] == 3

    @dlt.resource
    def some_data_w_default(created_at=dlt.sources.incremental("created_at", last_value_func=min)):
        # make sure that incremental from apply_hints is here
        assert created_at is not None
        assert created_at.last_value_func is max
        yield source_items

    # default is overridden by apply hints
    p = p.drop()
    r = some_data_w_default()
    r.apply_hints(incremental=dlt.sources.incremental("created_at", last_value_func=max))
    p.extract(r)
    assert "incremental" in r.state
    # min value
    assert r.state["incremental"]["created_at"]["last_value"] == 3

    @dlt.resource
    def some_data_no_incremental():
        yield source_items

    # we add incremental as a step
    p = p.drop()
    r = some_data_no_incremental()
    print(r._pipe)
    incr_instance = dlt.sources.incremental("created_at", last_value_func=max)
    r.apply_hints(incremental=incr_instance)
    print(r._pipe)
    assert r.incremental is incr_instance
    p.extract(r)
    assert "incremental" in r.state
    info = p.normalize()
    assert info.row_counts["some_data_no_incremental"] == 3
    # make sure we can override incremental
    incr_instance = dlt.sources.incremental("created_at", last_value_func=max, row_order="desc")
    r.apply_hints(incremental=incr_instance)
    assert r.incremental is incr_instance
    p.extract(r)
    info = p.normalize()
    assert "some_data_no_incremental" not in info.row_counts
    # we switch last value func to min
    incr_instance = dlt.sources.incremental(
        "created_at", last_value_func=min, row_order="desc", primary_key=()
    )
    r.apply_hints(incremental=incr_instance)
    assert r.incremental is incr_instance
    p.extract(r)
    info = p.normalize()
    # we have three elements due to min function (equal element NOT is eliminated due to primary_key==())
    assert info.row_counts["some_data_no_incremental"] == 3

    # remove incremental
    r.apply_hints(incremental=dlt.sources.incremental.EMPTY)
    assert r.incremental is None


def test_set_hints_does_not_desync_wrapper_from_inner() -> None:
    """Simulates deferred reflect: generator emits hints with primary_key via
    dlt.mark.with_hints after inner incremental is already set. The wrapper
    must stay in sync with inner after _set_hints processes the late hints."""

    @dlt.resource
    def some_data(created_at=dlt.sources.incremental("created_at", primary_key=())):
        # emit late hints with primary_key, like sql_database deferred reflect
        yield dlt.mark.with_hints(
            [],
            dlt.mark.make_hints(primary_key=["id"]),
        )
        yield [{"created_at": 1, "id": 1}, {"created_at": 1, "id": 2}]

    r = some_data()

    def _check_sync(item):
        _r = dlt.current.resource()
        if _r.incremental._incremental is not None:
            assert _r.incremental.primary_key == _r.incremental._incremental.primary_key
        return item

    r.add_step(_check_sync)  # type: ignore[arg-type]

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(r)
    assert r.incremental.primary_key == r.incremental._incremental.primary_key


def test_set_hints_syncs_wrapper_primary_key() -> None:
    """Verify that _set_hints updates the IncrementalResourceWrapper's primary_key
    when apply_hints changes the resource primary_key, so that wrapper.__call__
    does not overwrite the incremental's primary_key with a stale value."""

    @dlt.resource(primary_key="id")
    def some_data(created_at=dlt.sources.incremental("created_at")):
        yield [{"created_at": 1, "id": 1, "alt_id": 10}]

    r = some_data()
    # wrapper starts with primary_key="id" from the decorator
    assert r.incremental.primary_key == "id"
    # apply_hints changes the resource primary_key
    r.apply_hints(primary_key=["id", "alt_id"])
    # wrapper's primary_key must be updated so __call__ stays in sync
    assert r.incremental.primary_key == ["id", "alt_id"]

    # after extraction, inner incremental should also have the updated pk
    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(r)
    assert r.incremental._incremental.primary_key == ["id", "alt_id"]
    assert r.incremental.primary_key == r.incremental._incremental.primary_key


def test_incremental_wrapper_on_clone_standalone_incremental() -> None:
    @dlt.resource
    def standalone_incremental(created_at: Optional[dlt.sources.incremental[int]] = None):
        yield [{"created_at": 1}, {"created_at": 2}, {"created_at": 3}]

    s_r_1 = standalone_incremental()
    s_r_i_1 = dlt.sources.incremental[int]("created_at")
    s_r_2 = standalone_incremental()
    s_r_i_2 = dlt.sources.incremental[int]("created_at", initial_value=3)
    s_r_i_3 = dlt.sources.incremental[int]("created_at", initial_value=1, last_value_func=min)
    s_r_3 = standalone_incremental(created_at=s_r_i_3)

    # different wrappers
    assert s_r_1.incremental is not s_r_2.incremental
    s_r_1.apply_hints(incremental=s_r_i_1)
    s_r_2.apply_hints(incremental=s_r_i_2)
    assert s_r_1.incremental.incremental is s_r_i_1
    assert s_r_2.incremental.incremental is s_r_i_2

    # evaluate s r 3
    assert list(s_r_3) == [{"created_at": 1}]
    # incremental is set after evaluation but the instance is different (wrapper is merging instances)
    assert s_r_3.incremental.incremental.last_value_func is min

    # standalone resources are bound so clone does not re-wrap
    s_r_3_clone = s_r_3._clone()
    assert s_r_3_clone.incremental is s_r_3.incremental
    assert s_r_3_clone.incremental.incremental is s_r_3.incremental.incremental

    # evaluate others
    assert len(list(s_r_1)) == 3
    assert len(list(s_r_2)) == 1


def test_incremental_wrapper_on_clone_standalone_no_incremental() -> None:
    @dlt.resource
    def standalone():
        yield [{"created_at": 1}, {"created_at": 2}, {"created_at": 3}]

    s_r_1 = standalone()
    s_r_i_1 = dlt.sources.incremental[int]("created_at", row_order="desc")
    s_r_2 = standalone()
    s_r_i_2 = dlt.sources.incremental[int]("created_at", initial_value=3)

    # clone keeps the incremental step
    s_r_1.apply_hints(incremental=s_r_i_1)
    assert s_r_1.incremental is s_r_i_1

    s_r_1_clone = s_r_1._clone()
    assert s_r_1_clone.incremental is s_r_i_1

    assert len(list(s_r_1)) == 3
    s_r_2.apply_hints(incremental=s_r_i_2)
    assert len(list(s_r_2)) == 1


def test_incremental_wrapper_on_clone_incremental() -> None:
    @dlt.resource
    def regular_incremental(created_at: Optional[dlt.sources.incremental[int]] = None):
        yield [{"created_at": 1}, {"created_at": 2}, {"created_at": 3}]

    assert regular_incremental.incremental is not None
    assert regular_incremental.incremental.incremental is None

    # separate incremental
    r_1 = regular_incremental()
    assert r_1.args_bound is True
    r_2 = regular_incremental.with_name("cloned_regular")
    assert r_1.incremental is not None
    assert r_2.incremental is not None
    assert r_1.incremental is not r_2.incremental is not regular_incremental.incremental

    # evaluate and compare incrementals
    assert len(list(r_1)) == 3
    assert len(list(r_2)) == 3
    assert r_1.incremental.incremental is None
    assert r_2.incremental.incremental is None

    # now bind some real incrementals
    r_3 = regular_incremental(dlt.sources.incremental[int]("created_at", initial_value=3))
    r_4 = regular_incremental(
        dlt.sources.incremental[int]("created_at", initial_value=1, last_value_func=min)
    )
    r_4_clone = r_4._clone(new_name="r_4_clone")
    # evaluate
    assert len(list(r_3)) == 1
    assert len(list(r_4)) == 1
    assert r_3.incremental.incremental is not r_4.incremental.incremental
    # now the clone should share the incremental because it was done after parameters were bound
    assert r_4_clone.incremental is r_4.incremental


def test_incremental_step_keeps_position() -> None:
    """Steps inserted after incremental keep their place when hints are re-applied or resource is cloned"""
    data = [{"id": 1, "updated_at": 1}, {"id": 2, "updated_at": 2}, {"id": 3, "updated_at": 3}]

    @dlt.source
    def my_source():
        @dlt.resource
        def events():
            yield data

        @dlt.resource
        def events_arg(updated_at=dlt.sources.incremental("updated_at", initial_value=2)):
            yield data

        @dlt.resource
        def events_cfg(api_key: str = "key"):
            yield data

        return events, events_arg, events_cfg

    seen: List[int] = []

    def collect(item: TDataItem) -> TDataItem:
        seen.append(item["id"])
        return item

    def count_rows(items: TDataItems, meta: Any, metrics: Dict[str, Any]) -> None:
        metrics["row_count"] = metrics.get("row_count", 0) + len(items)

    p = dlt.pipeline(pipeline_name="p" + uniq_id())

    # hints based incremental: pipeline.extract re-applies hints on a copy of the resource
    r = my_source().events
    r.apply_hints(incremental=dlt.sources.incremental("updated_at", initial_value=2))
    r.add_map(collect, insert_at=len(r._pipe))
    r.add_metrics(count_rows, insert_at=len(r._pipe))
    steps = [type(s) for s in r._pipe.steps]
    assert steps.index(Incremental) < steps.index(MapItem) < steps.index(MetricsItem)
    r.apply_hints()
    assert [type(s) for s in r._pipe.steps] == steps
    info = p.extract(r)
    assert seen == [2, 3]
    resource_metrics = info.metrics[info.loads_ids[0]][0]["resource_metrics"]["events"]
    assert resource_metrics.custom_metrics["row_count"] == 2
    assert [type(s) for s in r.with_name("events_clone")._pipe.steps] == steps

    # arg based incremental: clone ejects and re-injects the wrapper
    r = my_source().events_arg
    r.add_map(collect, insert_at=len(r._pipe))
    steps = [type(s) for s in r._pipe.steps]
    assert steps.index(IncrementalResourceWrapper) < steps.index(MapItem)
    r_clone = r.with_name("events_arg_clone")
    assert [type(s) for s in r_clone._pipe.steps] == steps
    seen.clear()
    p.extract(r_clone)
    assert seen == [2, 3]

    # hints based incremental on resource with config: clone ejects config wrapper
    r = my_source().events_cfg
    r.apply_hints(incremental=dlt.sources.incremental("updated_at", initial_value=2))
    r_clone = r.with_name("events_cfg_clone")
    assert isinstance(r_clone.incremental, Incremental)
    assert [item["id"] for item in r_clone] == [2, 3]


def test_last_value_func_on_dict() -> None:
    """Test last value which is a dictionary"""

    def by_event_type(event):
        last_value = None
        if len(event) == 1:
            (item,) = event
        else:
            item, last_value = event

        if last_value is None:
            last_value = {}
        else:
            last_value = dict(last_value)
        item_type = item["type"]
        last_value[item_type] = max(
            item["created_at"], last_value.get(item_type, "1970-01-01T00:00:00Z")
        )
        return last_value

    @dlt.resource(primary_key="id", table_name=lambda i: i["type"])
    def _get_shuffled_events(
        last_created_at=dlt.sources.incremental("$", last_value_func=by_event_type)
    ):
        with open(
            "tests/normalize/cases/github.events.load_page_1_duck.json", "r", encoding="utf-8"
        ) as f:
            yield json.load(f)

    with Container().injectable_context(StateInjectableContext(state={})):
        r = _get_shuffled_events()
        all_events = list(r)
        assert len(all_events) == 100
        r = _get_shuffled_events()
        assert len(list(r)) == 0
        # remove one of keys from last value
        del r.state["incremental"]["$"]["last_value"]["WatchEvent"]
        r = _get_shuffled_events()
        watch_events = list(r)
        assert len(watch_events) > 0
        assert [e for e in all_events if e["type"] == "WatchEvent"] == watch_events


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("lag", [None, 3600], ids=["no-lag", "lag"])
def test_pendulum_cursor_survives_state_round_trip(
    item_type: TestDataItemFormat, lag: Optional[float]
) -> None:
    """A pendulum-typed incremental fed pendulum values keeps working once state comes back
    as stdlib datetimes."""
    hours = [pendulum.datetime(2024, 1, 15, h, tz="UTC") for h in (1, 2, 3)]
    seen: List[Any] = []

    @dlt.resource(primary_key="id")
    def some_data(
        max_rows: int,
        updated_at: dlt.sources.incremental[pendulum.DateTime] = dlt.sources.incremental(
            "updated_at", initial_value=hours[0], lag=lag
        ),
    ):
        seen.append(updated_at.last_value)
        rows = [{"id": id_, "updated_at": ts} for id_, ts in enumerate(hours[:max_rows], 1)]
        yield data_to_item_format(item_type, rows)

    def _items_count(info: Any) -> int:
        return info.metrics[info.loads_ids[0]][0]["resource_metrics"]["some_data"].items_count

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id())
    assert _items_count(pipeline.extract(some_data(2))) == 2
    # the first run sees the value as it was given
    assert isinstance(seen[0], pendulum.DateTime)

    # rows below the start are gone and the boundary row is deduped, lag re-reads the last hour
    assert _items_count(pipeline.extract(some_data(3))) == (3 if lag else 1)
    # State comes back as stdlib; the public value follows the declared Pendulum type.
    assert type(seen[1]) is pendulum.DateTime
    assert seen[1] == (hours[0] if lag else hours[1])


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_timezone_naive_datetime(item_type: TestDataItemFormat) -> None:
    """Resource has timezone naive datetime objects and incremental state must always follow data
    also including tz-awareness.
    """
    start_dt = datetime.now()
    pendulum_start_dt = pendulum.instance(start_dt)  # With timezone

    @dlt.resource(primary_key="hour")
    def some_data(
        updated_at: dlt.sources.incremental[pendulum.DateTime] = dlt.sources.incremental(
            "updated_at", initial_value=pendulum_start_dt
        ),
        max_hours: int = 2,
        tz: str = None,
    ):
        data = [
            {"updated_at": start_dt + timedelta(hours=hour), "hour": hour}
            for hour in range(1, max_hours + 1)
        ]
        # make sure this is naive datetime
        assert data[0]["updated_at"].tzinfo is None  # type: ignore[attr-defined]
        if tz:
            data = [{**d, "updated_at": pendulum.instance(d["updated_at"])} for d in data]  # type: ignore[call-overload]

        yield data_to_item_format(item_type, data)

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id())
    resource = some_data()

    # case with initial value which is tz-aware and resource data which is naive
    extract_info = pipeline.extract(resource)
    # print(extract_info.asdict())
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"][
            "some_data"
        ].items_count
        == 2
    )
    last_value = resource.state["incremental"]["updated_at"]["last_value"]
    assert isinstance(last_value, datetime)
    # last value must be naive
    assert last_value.tzinfo is None
    assert last_value == pendulum_start_dt.add(hours=2).naive()

    # try again with one more record
    resource = some_data(max_hours=3)
    extract_info = pipeline.extract(resource)
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"][
            "some_data"
        ].items_count
        == 1
    )
    assert (
        resource.incremental.incremental._cached_state["last_value"]
        == pendulum_start_dt.add(hours=3).naive()
    )
    # start_value snapshots the previous run's last_value (h2.naive())
    assert (
        resource.state["incremental"]["updated_at"]["start_value"]
        == pendulum_start_dt.add(hours=2).naive()
    )

    # end value tz-awareness conflict
    with pytest.raises(ConfigurationValueError):
        dlt.sources.incremental(
            "updated_at",
            initial_value=pendulum_start_dt,
            end_value=pendulum_start_dt.add(hours=3).naive(),
        ).resolve()

    # add end_value to incremental which is tz-aware, data is still naive
    resource = some_data(max_hours=10)
    # it should be merged
    resource.apply_hints(
        incremental=dlt.sources.incremental(
            "updated_at",
            initial_value=pendulum_start_dt.add(hours=1),
            end_value=pendulum_start_dt.add(hours=4),
        )
    )
    pipeline = pipeline.drop()
    extract_info = pipeline.extract(resource)
    # we get 3 records (end range is open)
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"][
            "some_data"
        ].items_count
        == 3
    )
    if item_type == "object":
        assert (
            resource.incremental.incremental._cached_state["last_value"]
            == pendulum_start_dt.add(hours=3).naive()
        )
    else:
        # for incremental working with tables we do not update the last value taking into account end value because
        #  state is not saved anyway
        assert (
            resource.incremental.incremental._cached_state["last_value"]
            == pendulum_start_dt.add(hours=10).naive()
        )

    # initial value is naive
    resource = some_data(max_hours=5).with_name("copy_1")  # also make new resource state
    resource.apply_hints(incremental=dlt.sources.incremental("updated_at", initial_value=start_dt))
    # and the data is naive. so it will work as expected with naive datetimes in the result set
    data = data_item_to_list(item_type, list(resource))
    assert len(data) == 5
    # if item_type == "object":
    #     # we do not convert data in arrow tables
    assert data[0]["updated_at"].tzinfo is None
    extract_info = pipeline.extract(resource)
    # hours from 1 to 5 inclusive
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"]["copy_1"].items_count
        == 5
    )
    assert (
        resource.incremental.incremental._cached_state["last_value"]
        == pendulum_start_dt.add(hours=5).naive()
    )

    # end value is naive
    resource = some_data(max_hours=10).with_name("copy_2")  # also make new resource state
    resource.apply_hints(
        incremental=dlt.sources.incremental(
            "updated_at",
            initial_value=start_dt + timedelta(hours=5),
            end_value=start_dt + timedelta(hours=8),
        )
    )
    data = data_item_to_list(item_type, list(resource))
    # if item_type == "object":
    #     assert data[0]["updated_at"].tzinfo is None
    assert len(data) == 3
    extract_info = pipeline.extract(resource)
    # hours from 5 to 7 inclusive
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"]["copy_2"].items_count
        == 3
    )

    # now use naive initial value but data is UTC
    resource = some_data(max_hours=4, tz="UTC").with_name("copy_3")  # also make new resource state
    resource.apply_hints(
        incremental=dlt.sources.incremental(
            "updated_at", initial_value=start_dt + timedelta(hours=3)
        )
    )
    data = data_item_to_list(item_type, list(resource))
    # we select two rows by adding 3 hours to start_dt. rows have hours:
    # 1, 2, 3, 4
    # and we select >=3
    assert len(data) == 2
    assert [d["hour"] for d in data] == [3, 4]
    # hours from 5 to 7 inclusive
    extract_info = pipeline.extract(resource)
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"]["copy_3"].items_count
        == 2
    )
    # last value is tz-aware
    assert resource.incremental.incremental._cached_state["last_value"] == pendulum_start_dt.add(
        hours=4
    )
    # also stored in state
    assert resource.state["incremental"]["updated_at"]["last_value"] == pendulum_start_dt.add(
        hours=4
    )

    # switch from naive to UTC in data
    resource = some_data(max_hours=4).with_name("copy_4")  # also make new resource state
    extract_info = pipeline.extract(resource)
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"]["copy_4"].items_count
        == 4
    )
    assert (
        resource.incremental.incremental._cached_state["last_value"]
        == pendulum_start_dt.add(hours=4).naive()
    )
    assert (
        resource.state["incremental"]["updated_at"]["last_value"]
        == pendulum_start_dt.add(hours=4).naive()
    )
    # same resource name
    resource = some_data(max_hours=5, tz="UTC").with_name("copy_4")
    extract_info = pipeline.extract(resource)
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"]["copy_4"].items_count
        == 1
    )
    assert resource.incremental.incremental._cached_state["last_value"] == pendulum_start_dt.add(
        hours=5
    )
    assert resource.state["incremental"]["updated_at"]["last_value"] == pendulum_start_dt.add(
        hours=5
    )
    # start_value snapshots the previous run's last_value (h4.naive(), preserved as raw)
    assert (
        resource.state["incremental"]["updated_at"]["start_value"]
        == pendulum_start_dt.add(hours=4).naive()
    )

    # switch from UTC to naive
    resource = some_data(max_hours=4, tz="UTC").with_name("copy_5")  # also make new resource state
    extract_info = pipeline.extract(resource)
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"]["copy_5"].items_count
        == 4
    )
    assert resource.incremental.incremental._cached_state["last_value"] == pendulum_start_dt.add(
        hours=4
    )
    assert resource.state["incremental"]["updated_at"]["last_value"] == pendulum_start_dt.add(
        hours=4
    )
    # same resource name
    resource = some_data(max_hours=5).with_name("copy_5")
    extract_info = pipeline.extract(resource)
    assert (
        extract_info.metrics[extract_info.loads_ids[0]][0]["resource_metrics"]["copy_5"].items_count
        == 1
    )
    assert (
        resource.incremental.incremental._cached_state["last_value"]
        == pendulum_start_dt.add(hours=5).naive()
    )
    assert (
        resource.state["incremental"]["updated_at"]["last_value"]
        == pendulum_start_dt.add(hours=5).naive()
    )
    # start_value snapshots the previous run's last_value (h4 tz-aware, preserved as raw)
    assert resource.state["incremental"]["updated_at"]["start_value"] == pendulum_start_dt.add(
        hours=4
    )


@dlt.resource
def endless_sequence(
    item_type: TestDataItemFormat,
    updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
        "updated_at", initial_value=1
    ),
) -> Any:
    max_values = 20
    start = updated_at.last_value
    data = [{"updated_at": i} for i in range(start, start + max_values)]
    source_items = data_to_item_format(item_type, data)
    yield from source_items


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_chunked_ranges(item_type: TestDataItemFormat) -> None:
    """Load chunked ranges with end value along with incremental"""

    pipeline = dlt.pipeline(pipeline_name="incremental_" + uniq_id(), destination="duckdb")

    chunks = [
        # Load some start/end ranges in and out of order
        (40, 50),
        (50, 60),
        (60, 61),
        (62, 70),
        (20, 30),
        # # Do a couple of runs with incremental loading, starting from highest range end
        (70, None),
        # Load another chunk from the past
        (10, 20),
        # Incremental again
        (None, None),
    ]

    for start, end in chunks:
        pipeline.run(
            endless_sequence(
                item_type, updated_at=dlt.sources.incremental(initial_value=start, end_value=end)
            ),
            write_disposition="append",
        )

    expected_range = list(
        chain(
            range(10, 20),
            range(20, 30),
            range(40, 50),
            range(50, 60),
            range(60, 61),
            range(62, 70),
            range(70, 89),
            range(89, 109),
        )
    )

    with pipeline.sql_client() as client:
        items = [
            row[0]
            for row in client.execute_sql(
                "SELECT updated_at FROM endless_sequence ORDER BY updated_at"
            )
        ]

    assert items == expected_range


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_end_value_with_batches(item_type: TestDataItemFormat) -> None:
    """Ensure incremental with end_value works correctly when resource yields lists instead of single items"""

    @dlt.resource
    def batched_sequence(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=1
        )
    ) -> Any:
        start = updated_at.last_value
        data = [{"updated_at": i} for i in range(start, start + 12)]
        yield data_to_item_format(item_type, data)
        data = [{"updated_at": i} for i in range(start + 12, start + 20)]
        yield data_to_item_format(item_type, data)

    pipeline = dlt.pipeline(pipeline_name="incremental_" + uniq_id(), destination="duckdb")

    pipeline.run(
        batched_sequence(updated_at=dlt.sources.incremental(initial_value=1, end_value=10)),
        write_disposition="append",
    )

    with pipeline.sql_client() as client:
        items = [
            row[0]
            for row in client.execute_sql(
                "SELECT updated_at FROM batched_sequence ORDER BY updated_at"
            )
        ]

    assert items == list(range(1, 10))

    pipeline.run(
        batched_sequence(updated_at=dlt.sources.incremental(initial_value=10, end_value=14)),
        write_disposition="append",
    )

    with pipeline.sql_client() as client:
        items = [
            row[0]
            for row in client.execute_sql(
                "SELECT updated_at FROM batched_sequence ORDER BY updated_at"
            )
        ]

    assert items == list(range(1, 14))


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_load_with_end_value_does_not_write_state(item_type: TestDataItemFormat) -> None:
    """When loading chunk with initial/end value range. The resource state is untouched."""
    pipeline = dlt.pipeline(pipeline_name="incremental_" + uniq_id(), destination="duckdb")

    pipeline.extract(
        endless_sequence(
            item_type, updated_at=dlt.sources.incremental(initial_value=20, end_value=30)
        )
    )

    assert pipeline.state.get("sources") is None

    # end_value path returns mock state — start_value must be present and equal to initial_value
    inc = dlt.sources.incremental("updated_at", initial_value=20, end_value=30)
    mock_state = inc.get_state()
    assert mock_state["start_value"] == 20
    assert mock_state["last_value"] == 20
    assert mock_state["initial_value"] == 20


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_end_value_initial_value_errors(item_type: TestDataItemFormat) -> None:
    @dlt.resource
    def some_data(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental("updated_at"),
    ) -> Any:
        yield {"updated_at": 1}

    # end_value without initial_value
    with pytest.raises(ConfigurationValueError) as ex:
        list(some_data(updated_at=dlt.sources.incremental(end_value=22)))

    assert str(ex.value).startswith("Incremental `end_value` was specified without `initial_value`")

    # max function and end_value lower than initial_value
    with pytest.raises(ConfigurationValueError) as ex:
        list(some_data(updated_at=dlt.sources.incremental(initial_value=42, end_value=22)))

    assert str(ex.value).startswith("Incremental `initial_value=42` is higher than `end_value=22`")

    # max function and end_value higher than initial_value
    with pytest.raises(ConfigurationValueError) as ex:
        list(
            some_data(
                updated_at=dlt.sources.incremental(
                    initial_value=22, end_value=42, last_value_func=min
                )
            )
        )

    assert str(ex.value).startswith("Incremental `initial_value=22` is lower than `end_value=42`.")

    def custom_last_value(items):
        return max(items)

    # custom function which evaluates end_value lower than initial
    with pytest.raises(ConfigurationValueError) as ex:
        list(
            some_data(
                updated_at=dlt.sources.incremental(
                    initial_value=42, end_value=22, last_value_func=custom_last_value
                )
            )
        )

    assert (
        "The result of `custom_last_value([end_value, initial_value])` must equal `end_value`"
        in str(ex.value)
    )


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_out_of_range_flags(item_type: TestDataItemFormat) -> None:
    """Test incremental.start_out_of_range / end_out_of_range flags are set when items are filtered out"""

    @dlt.resource
    def descending(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=10
        )
    ) -> Any:
        for chunk in chunks(list(reversed(range(48))), 10):
            data = [{"updated_at": i} for i in chunk]
            yield data_to_item_format(item_type, data)
            # Assert flag is set only on the first item < initial_value
            if all(item > 9 for item in chunk):
                assert updated_at.start_out_of_range is False
            else:
                assert updated_at.start_out_of_range is True
                return

    @dlt.resource
    def ascending(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=22, end_value=45
        )
    ) -> Any:
        for chunk in chunks(list(range(22, 500)), 10):
            data = [{"updated_at": i} for i in chunk]
            yield data_to_item_format(item_type, data)
            # Flag is set only when end_value is reached
            if all(item < 45 for item in chunk):
                assert updated_at.end_out_of_range is False
            else:
                assert updated_at.end_out_of_range is True
                return

    @dlt.resource
    def descending_single_item(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=10
        )
    ) -> Any:
        for i in reversed(range(14)):
            data = [{"updated_at": i}]
            yield from data_to_item_format(item_type, data)
            if i >= 10:
                assert updated_at.start_out_of_range is False
            else:
                assert updated_at.start_out_of_range is True
                return

    @dlt.resource
    def ascending_single_item(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=10, end_value=22
        )
    ) -> Any:
        for i in range(10, 500):
            data = [{"updated_at": i}]
            yield from data_to_item_format(item_type, data)
            if i < 22:
                assert updated_at.end_out_of_range is False
            else:
                assert updated_at.end_out_of_range is True
                return

    pipeline = dlt.pipeline(pipeline_name="incremental_" + uniq_id(), destination="duckdb")

    pipeline.extract(descending())

    pipeline.extract(ascending())

    pipeline.extract(descending_single_item())

    pipeline.extract(ascending_single_item())


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_start_out_of_range_open_equals_start_value(item_type: TestDataItemFormat) -> None:
    """start_out_of_range is set when row equals start_value with range_start='open'"""

    @dlt.resource
    def descending(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=10, row_order="desc", range_start="open"
        )
    ) -> Any:
        # descending from 12 down to 8, with value 10 == start_value
        for i in [12, 11, 10, 9, 8]:
            yield data_to_item_format(item_type, [{"updated_at": i}])
            # 10 equals start_value and range_start="open" so it's out of range
            if i <= 10:
                assert updated_at.start_out_of_range is True

    # early stopping should close the generator when row_order="desc"
    data = list(descending)
    # only 12 and 11 are > 10 (open range excludes 10)
    assert data_item_length(data) == 2


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("last_value_func", [max, min], ids=["max", "min"])
def test_descending_boundary_dedup_keeps_extracting(
    item_type: TestDataItemFormat, last_value_func: Any
) -> None:
    """A deduplicated boundary row must not stop extraction: with row_order="desc"
    and a closed range, new rows sharing the cursor value may sit on later pages.
    Regression test for #4523.
    """
    # row_order is relative to last_value_func: "desc" with min is numerically ascending
    sign = 1 if last_value_func is max else -1
    pages = [[{"id": 1, "v": 100 * sign}]]

    @dlt.resource(primary_key="id")
    def events(v=dlt.sources.incremental("v", row_order="desc", last_value_func=last_value_func)):
        for page in pages:
            yield data_to_item_format(item_type, page)

    with Container().injectable_context(StateInjectableContext(state={})):
        r = events()
        assert data_item_length(list(r)) == 1
        assert r.state["incremental"]["v"]["last_value"] == 100 * sign

        pages = [
            [{"id": 3, "v": 105 * sign}, {"id": 1, "v": 100 * sign}],
            [{"id": 2, "v": 100 * sign}, {"id": 4, "v": 99 * sign}],
        ]
        r = events()
        ids = [row["id"] for item in r for row in data_item_to_list(item_type, [item])]
        # 3 is above the boundary, 2 shares the cursor value on the next page,
        # 1 is already loaded and 4 is below the boundary which stops extraction
        assert ids == [3, 2]


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_async_row_order_out_of_range(item_type: TestDataItemFormat) -> None:
    @dlt.resource
    async def descending(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=10, row_order="desc"
        )
    ) -> Any:
        for chunk in chunks(count(start=48, step=-1), 10):
            await asyncio.sleep(0.01)
            print(updated_at.start_value)
            data = [{"updated_at": i} for i in chunk]
            yield data_to_item_format(item_type, data)

    data = list(descending)
    assert data_item_length(data) == 48 - 10 + 1  # both range ends included


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_parallel_row_order_out_of_range(item_type: TestDataItemFormat) -> None:
    """Test automatic generator close for ordered rows"""

    @dlt.resource(parallelized=True)
    def descending(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=10, row_order="desc"
        )
    ) -> Any:
        for chunk in chunks(count(start=48, step=-1), 10):
            data = [{"updated_at": i} for i in chunk]
            yield data_to_item_format(item_type, data)

    data = list(descending)
    assert data_item_length(data) == 48 - 10 + 1  # both range ends included


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_transformer_row_order_out_of_range(item_type: TestDataItemFormat) -> None:
    out_of_range = []

    @dlt.transformer
    def descending(
        package: int,
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=10, row_order="desc", primary_key="updated_at"
        ),
    ) -> Any:
        for chunk in chunks(count(start=48, step=-1), 10):
            data = [{"updated_at": i, "package": package} for i in chunk]
            # print(data)
            yield data_to_item_format("object", data)
            if updated_at.can_close():
                out_of_range.append(package)
                return

    data = list([3, 2, 1] | descending)
    assert data_item_length(data) == 48 - 10 + 1
    # we take full package 3 and then nothing in 1 and 2
    assert len(out_of_range) == 3


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_row_order_out_of_range(item_type: TestDataItemFormat) -> None:
    """Test automatic generator close for ordered rows"""

    @dlt.resource
    def descending(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=10, row_order="desc"
        )
    ) -> Any:
        for chunk in chunks(count(start=48, step=-1), 10):
            data = [{"updated_at": i} for i in chunk]
            yield data_to_item_format(item_type, data)

    data = list(descending)
    assert data_item_length(data) == 48 - 10 + 1  # both range ends included

    @dlt.resource
    def ascending(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=22, end_value=45, row_order="asc"
        )
    ) -> Any:
        # use INFINITE sequence so this test wil not stop if closing logic is flawed
        for chunk in chunks(count(start=22), 10):
            data = [{"updated_at": i} for i in chunk]
            yield data_to_item_format(item_type, data)

    data = list(ascending)
    assert data_item_length(data) == 45 - 22

    # use wrong row order, this will prevent end value to close pipe

    @dlt.resource
    def ascending_desc(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at", initial_value=22, end_value=45, row_order="desc"
        )
    ) -> Any:
        for chunk in chunks(range(22, 100), 10):
            data = [{"updated_at": i} for i in chunk]
            yield data_to_item_format(item_type, data)

    from dlt.extract import pipe

    with mock.patch.object(
        pipe.Pipe,
        "close",
        side_effect=RuntimeError("Close pipe should not be called"),
    ) as close_pipe:
        data = list(ascending_desc)
        assert close_pipe.assert_not_called
        assert data_item_length(data) == 45 - 22


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("order", ["random", "desc", "asc"])
@pytest.mark.parametrize("primary_key", [[], None, "updated_at"])
@pytest.mark.parametrize(
    "deterministic", (True, False), ids=("deterministic-record", "non-deterministic-record")
)
def test_unique_values_unordered_rows(
    item_type: TestDataItemFormat, order: str, primary_key: Any, deterministic: bool
) -> None:
    @dlt.resource(primary_key=primary_key)
    def random_ascending_chunks(
        order: str,
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at",
            initial_value=10,
        ),
    ) -> Any:
        range_ = list(range(updated_at.start_value, updated_at.start_value + 121))
        if order == "random":
            random.shuffle(range_)
        if order == "desc":
            range_ = reversed(range_)  # type: ignore[assignment]

        for chunk in chunks(range_, 30):
            # make sure that overlapping element is the last one
            data = [
                {"updated_at": i, "rand": random.random() if not deterministic else 0}
                for i in chunk
            ]
            # random.shuffle(data)
            yield data_to_item_format(item_type, data)

    os.environ["COMPLETED_PROB"] = "1.0"  # make it complete immediately
    pipeline = dlt.pipeline("test_unique_values_unordered_rows", destination="dummy")
    pipeline.run(random_ascending_chunks(order))
    assert pipeline.last_trace.last_normalize_info.row_counts["random_ascending_chunks"] == 121

    # 120 rows (one overlap - incremental reacquires and deduplicates)
    pipeline.run(random_ascending_chunks(order))
    # overlapping element must be deduped when:
    # 1. we have primary key on just updated at
    # OR we have a key on full record but the record is deterministic so duplicate may be found
    rows = 120 if primary_key == "updated_at" or (deterministic and primary_key != []) else 121
    assert pipeline.last_trace.last_normalize_info.row_counts["random_ascending_chunks"] == rows


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("primary_key", [[], None, "updated_at"])  # [], None,
@pytest.mark.parametrize(
    "deterministic", (True, False), ids=("deterministic-record", "non-deterministic-record")
)
def test_carry_unique_hashes(
    item_type: TestDataItemFormat, primary_key: Any, deterministic: bool
) -> None:
    # each day extends list of hashes and removes duplicates until the last day

    @dlt.resource(primary_key=primary_key)
    def random_ascending_chunks(
        # order: str,
        day: int,
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at",
            initial_value=10,
        ),
    ) -> Any:
        range_ = random.sample(
            range(updated_at.initial_value, updated_at.initial_value + 10), k=10
        )  # list(range(updated_at.initial_value, updated_at.initial_value + 10))
        range_ += [100]
        if day == 4:
            # on day 4 add an element that will reset all others
            range_ += [1000]

        for chunk in chunks(range_, 3):
            # make sure that overlapping element is the last one
            data = [
                {"updated_at": i, "rand": random.random() if not deterministic else 0}
                for i in chunk
            ]
            yield data_to_item_format(item_type, data)

    os.environ["COMPLETED_PROB"] = "1.0"  # make it complete immediately
    pipeline = dlt.pipeline("test_unique_values_unordered_rows", destination="dummy")

    def _assert_state(r_: DltResource, day: int, info: NormalizeInfo) -> None:
        uniq_hashes = r_.state["incremental"]["updated_at"]["unique_hashes"]
        row_count = info.row_counts.get("random_ascending_chunks", 0)
        if primary_key == "updated_at":
            # we keep only newest version of the record
            assert len(uniq_hashes) == 1
            if day == 1:
                # all records loaded
                assert row_count == 11
            elif day == 4:
                # new biggest item loaded
                assert row_count == 1
            else:
                # all deduplicated
                assert row_count == 0
        elif primary_key is None:
            # we deduplicate over full content
            if day == 4:
                assert len(uniq_hashes) == 1
                # both the 100 or 1000 are in if non deterministic content
                assert row_count == (2 if not deterministic else 1)
            else:
                # each day adds new hash if content non deterministic
                assert len(uniq_hashes) == (day if not deterministic else 1)
                if day == 1:
                    assert row_count == 11
                else:
                    assert row_count == (1 if not deterministic else 0)
        elif primary_key == []:
            # no deduplication
            assert len(uniq_hashes) == 0
            if day == 4:
                assert row_count == 2
            else:
                if day == 1:
                    assert row_count == 11
                else:
                    assert row_count == 1

    r_ = random_ascending_chunks(1)
    pipeline.run(r_)
    _assert_state(r_, 1, pipeline.last_trace.last_normalize_info)
    r_ = random_ascending_chunks(2)
    pipeline.run(r_)
    _assert_state(r_, 2, pipeline.last_trace.last_normalize_info)
    r_ = random_ascending_chunks(3)
    pipeline.run(r_)
    _assert_state(r_, 3, pipeline.last_trace.last_normalize_info)
    r_ = random_ascending_chunks(4)
    pipeline.run(r_)
    _assert_state(r_, 4, pipeline.last_trace.last_normalize_info)


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_get_incremental_value_type(item_type: TestDataItemFormat) -> None:
    assert dlt.sources.incremental("id").get_incremental_value_type() is Any
    assert dlt.sources.incremental("id", initial_value=0).get_incremental_value_type() is int
    assert dlt.sources.incremental("id", initial_value=None).get_incremental_value_type() is Any
    assert dlt.sources.incremental[int]("id").get_incremental_value_type() is int
    assert (
        dlt.sources.incremental[pendulum.DateTime]("id").get_incremental_value_type()
        is pendulum.DateTime
    )
    # typing has precedence
    assert dlt.sources.incremental[pendulum.DateTime]("id", initial_value=1).get_incremental_value_type() is pendulum.DateTime  # type: ignore[arg-type]

    # pass default value
    @dlt.resource
    def test_type(updated_at=dlt.sources.incremental[str]("updated_at")):  # noqa: B008
        data = [{"updated_at": d} for d in [1, 2, 3]]
        yield data_to_item_format(item_type, data)

    r = test_type()
    list(r)
    assert r.incremental.incremental.get_incremental_value_type() is str

    # use annotation
    @dlt.resource
    def test_type_2(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental("updated_at"),
    ):
        data = [{"updated_at": d} for d in [1, 2, 3]]
        yield data_to_item_format(item_type, data)

    r = test_type_2()
    list(r)
    assert r.incremental.incremental.get_incremental_value_type() is int

    # pass in explicit value
    @dlt.resource
    def test_type_3(updated_at: dlt.sources.incremental[int]):
        data = [{"updated_at": d} for d in [1, 2, 3]]
        yield data_to_item_format(item_type, data)

    r = test_type_3(dlt.sources.incremental[float]("updated_at"))  # type: ignore[arg-type]
    list(r)
    assert r.incremental.incremental.get_incremental_value_type() is float

    # pass explicit value overriding default that is typed
    @dlt.resource
    def test_type_4(updated_at=dlt.sources.incremental("updated_at")):
        data = [{"updated_at": d} for d in [1, 2, 3]]
        yield data_to_item_format(item_type, data)

    in_ = dlt.sources.incremental[str]("updated_at", allow_external_schedulers=False)
    r = test_type_4(in_)
    list(r)
    assert r.incremental.incremental.allow_external_schedulers is False
    assert r.incremental.incremental.get_incremental_value_type() is str

    # no generic type information
    @dlt.resource(spec=BaseConfiguration)
    def test_type_5(updated_at=dlt.sources.incremental[int]("updated_at")):  # noqa: B008
        assert updated_at.allow_external_schedulers is None
        data = [{"updated_at": d} for d in [1, 2, 3]]
        yield data_to_item_format(item_type, data)

    r = test_type_5(dlt.sources.incremental("updated_at"))
    list(r)
    assert r.incremental.incremental.allow_external_schedulers is None
    # any will be ignored when merging explicit instance with default
    assert r.incremental.incremental.get_incremental_value_type() is int


@pytest.mark.parametrize("yield_pydantic", (True, False))
def test_pydantic_columns_validator(yield_pydantic: bool) -> None:
    from pydantic import BaseModel, ConfigDict, Field

    # forbid extra fields so "id" in json is not a valid field BUT
    # add alias for id_ that will serde "id" correctly
    class TestRow(BaseModel):
        model_config = ConfigDict(frozen=True, extra="forbid")

        id_: int = Field(alias="id")
        example_string: str
        ts: datetime

    @dlt.resource(name="table_name", columns=TestRow, primary_key="id", write_disposition="replace")
    def generate_rows():
        for i in range(10):
            item = {"id": i, "example_string": "abc", "ts": datetime.now()}
            yield TestRow.model_validate(item) if yield_pydantic else item

    @dlt.resource(name="table_name", columns=TestRow, primary_key="id", write_disposition="replace")
    def generate_rows_incremental(
        ts: dlt.sources.incremental[datetime] = dlt.sources.incremental(cursor_path="ts"),
    ):
        for i in range(10):
            item = {"id": i, "example_string": "abc", "ts": datetime.now()}
            yield TestRow.model_validate(item) if yield_pydantic else item
            if ts.end_out_of_range:
                return

    @dlt.source
    def test_source_incremental():
        return generate_rows_incremental

    @dlt.source
    def test_source():
        return generate_rows

    pip_1_name = "test_pydantic_columns_validator_" + uniq_id()
    pipeline = dlt.pipeline(pipeline_name=pip_1_name, destination="duckdb")

    pipeline.run(test_source())
    pipeline.run(test_source_incremental())

    # verify that right steps are at right place
    steps = test_source().table_name._pipe._steps
    assert isinstance(steps[-1], ValidateItem)
    incremental_steps = test_source_incremental().table_name._pipe._steps
    assert isinstance(incremental_steps[-2], ValidateItem)
    assert isinstance(incremental_steps[-1], IncrementalResourceWrapper)


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_cursor_date_coercion(item_type: TestDataItemFormat) -> None:
    today = datetime.today().date()

    @dlt.resource()
    def updated_is_int(updated_at=dlt.sources.incremental("updated_at", initial_value=today)):
        data = [{"updated_at": d} for d in [1, 2, 3]]
        yield data_to_item_format(item_type, data)

    pip_1_name = "test_pydantic_columns_validator_" + uniq_id()
    pipeline = dlt.pipeline(pipeline_name=pip_1_name, destination="duckdb")

    with pytest.raises(PipelineStepFailed) as pip_ex:
        pipeline.run(updated_is_int())
    assert isinstance(pip_ex.value.__cause__, IncrementalCursorInvalidCoercion)
    assert pip_ex.value.__cause__.cursor_path == "updated_at"


def test_incremental_merge_native_representation():
    incremental = Incremental(cursor_path="some_path", lag=10)  # type: ignore

    native_value = Incremental(cursor_path="another_path", lag=5)  # type: ignore

    incremental.parse_native_representation(native_value)

    # Assert the expected changes in the incremental object
    assert incremental.cursor_path == "another_path"
    assert incremental.lag == 5


def test_incremental_parse_native_representation_copies_config_only() -> None:
    """Takes the merged config from the native value, keeps own state and resolution flags"""
    incremental: Incremental[int] = Incremental(
        "updated", initial_value=1, range_start="open", primary_key="id"
    )
    state = {"initial_value": 1, "last_value": 7, "unique_hashes": [], "start_value": 1}
    incremental._cached_state = state  # type: ignore[assignment]
    incremental._current_last_value = 7

    # https://github.com/dlt-hub/dlt/issues/4480: explicit values equal to class defaults
    native_value: Incremental[int] = Incremental(
        "created",
        initial_value=5,
        end_value=10,
        last_value_func=max,
        primary_key=(),
        row_order="asc",
        allow_external_schedulers=False,
        on_cursor_value_missing="include",
        lag=2,
        range_start="closed",
        range_end="closed",
    )
    native_value.resolve()
    expected = incremental.merge(native_value)

    incremental.parse_native_representation(native_value)

    assert dict(incremental) == dict(expected)
    assert incremental.range_start == "closed"
    assert incremental.last_value_func is max
    assert incremental.primary_key == ()
    assert incremental._dedup_key_from_hints is False
    assert incremental._explicit_args == expected._explicit_args
    assert incremental._cached_state is state
    assert incremental._current_last_value == 7
    # resolved native value must not mark self resolved, config providers still apply
    assert not incremental.is_resolved()


def test_incremental_config_fields_with_defaults_are_tracked() -> None:
    # a new config field is merged and copied automatically, check its default semantics
    assert list(Incremental()) == [
        "cursor_path",
        "initial_value",
        "end_value",
        "row_order",
        "allow_external_schedulers",
        "on_cursor_value_missing",
        "lag",
        "range_start",
        "range_end",
    ]
    for name, field in Incremental.__dataclass_fields__.items():
        if name in Incremental() and field.default is not None:
            assert name in ARGS_WITH_DEFAULTS, name


def _incremental_override_items(resource_args: Dict[str, Any]) -> DltResource:
    rows: List[Dict[str, Any]] = [{"id": str(v), "updated": v} for v in (9, 10, 11, 12)]
    if "on_cursor_value_missing" in resource_args:
        rows.append({"id": "none"})

    @dlt.resource(primary_key="id")
    def items(updated=dlt.sources.incremental("updated", **{"initial_value": 0, **resource_args})):
        yield rows

    return items


@pytest.mark.parametrize(
    "resource_args,override_args,expected",
    [
        pytest.param(
            {"range_start": "open"}, {"initial_value": 10}, ["11", "12"], id="partial-range_start"
        ),
        pytest.param(
            {"range_end": "closed"},
            {"initial_value": 10, "end_value": 12},
            ["10", "11", "12"],
            id="partial-range_end",
        ),
        pytest.param(
            {"on_cursor_value_missing": "exclude"},
            {"initial_value": 10},
            ["10", "11", "12"],
            id="partial-missing_exclude",
        ),
        pytest.param(
            {"on_cursor_value_missing": "include"},
            {"initial_value": 10},
            ["10", "11", "12", "none"],
            id="partial-missing_include",
        ),
        pytest.param(
            {"last_value_func": min},
            {"initial_value": 11},
            ["9", "10", "11"],
            id="partial-last_value_func",
        ),
        # https://github.com/dlt-hub/dlt/issues/4480
        pytest.param(
            {"range_start": "open"},
            {"initial_value": 10, "range_start": "closed"},
            ["10", "11", "12"],
            id="explicit-range_start",
        ),
        pytest.param(
            {"range_end": "closed"},
            {"initial_value": 10, "end_value": 12, "range_end": "open"},
            ["10", "11"],
            id="explicit-range_end",
        ),
        pytest.param(
            {"on_cursor_value_missing": "exclude"},
            {"initial_value": 10, "on_cursor_value_missing": "raise"},
            IncrementalCursorPathMissing,
            id="explicit-missing_raise",
        ),
        pytest.param(
            {"last_value_func": min},
            {"initial_value": 10, "last_value_func": max},
            ["10", "11", "12"],
            id="explicit-last_value_func",
        ),
    ],
)
def test_incremental_override_merges_with_resource_default(
    resource_args: Dict[str, Any], override_args: Dict[str, Any], expected: Any
) -> None:
    """Args passed in the override win, args not passed keep the values declared by the resource"""
    r = _incremental_override_items(resource_args)(updated=dlt.sources.incremental(**override_args))
    if isinstance(expected, type):
        with pytest.raises(expected):
            list(r)
        return
    assert [row["id"] for row in r] == expected
    bound = r.incremental.incremental
    for arg, value in resource_args.items():
        assert getattr(bound, arg) == override_args.get(arg, value)


@pytest.mark.parametrize(
    "resource_args,override_args,config_range_start,expected",
    [
        pytest.param(
            {"range_start": "open"}, None, "closed", ["10", "11", "12"], id="over_resource_open"
        ),
        pytest.param(
            {"range_start": "open"},
            {"initial_value": 10},
            "closed",
            ["10", "11", "12"],
            id="over_resource_open_with_override",
        ),
        pytest.param({}, None, "open", ["11", "12"], id="over_class_default"),
        # explicit values equal to class defaults must not be overridden by config
        pytest.param(
            {},
            {"initial_value": 10, "range_start": "closed"},
            "open",
            ["10", "11", "12"],
            id="under_explicit_closed",
        ),
        pytest.param(
            {"range_start": "open"},
            {"initial_value": 10, "range_start": "closed"},
            "open",
            ["10", "11", "12"],
            id="under_explicit_closed_over_resource_open",
        ),
    ],
)
def test_incremental_arg_config_precedence(
    resource_args: Dict[str, Any],
    override_args: Optional[Dict[str, Any]],
    config_range_start: str,
    expected: List[str],
) -> None:
    """Config overrides args declared by the resource but not args passed explicitly"""
    os.environ["SOURCES__TEST_INCREMENTAL__ITEMS__UPDATED__RANGE_START"] = config_range_start
    items = _incremental_override_items({"initial_value": 10, **resource_args})
    r = (
        items()
        if override_args is None
        else items(updated=dlt.sources.incremental(**override_args))
    )
    assert [row["id"] for row in r] == expected
    assert r.incremental.incremental.range_start == (override_args or {}).get(
        "range_start", config_range_start
    )


def test_incremental_module_exports() -> None:
    import dlt.extract.incremental as incremental_module

    for name in incremental_module.__all__:
        assert hasattr(incremental_module, name), name


def test_with_cursor_copies_with_new_cursor_path() -> None:
    outer = dlt.sources.incremental[int](
        "day",
        initial_value=10,
        end_value=20,
        primary_key="id",
        last_value_func=max,
        range_start="open",
        range_end="closed",
        lag=2,
    )
    outer._advanced = True
    inner = outer.with_cursor("time")
    # cursor path on the copy is replaced, source is untouched
    assert inner.cursor_path == "time"
    assert outer.cursor_path == "day"
    # all other configurable fields are preserved on the copy
    assert inner.initial_value == 10
    assert inner.end_value == 20
    assert inner.primary_key == "id"
    assert inner.last_value_func is max
    assert inner.range_start == "open"
    assert inner.range_end == "closed"
    assert inner.lag == 2
    # _advanced is per-bind: a copy starts fresh
    assert inner._advanced is False
    # the copy is independent of the source
    inner.initial_value = 99
    assert outer.initial_value == 10


def test_advance_workflow() -> None:
    """advance() sets last_value and disables filtering, on bound and unbound cursors."""
    # unbound: advance pins the value in-memory without touching state
    incr = dlt.sources.incremental[int]("v", initial_value=0)
    incr.advance(10)
    assert incr._advanced is True
    assert incr.last_value == 10
    assert incr._cached_state is None
    assert incr.get_current_range() == (0, 10)

    # bound: baseline __call__ filters rows below start and writes last_value back
    incr = bind_state(dlt.sources.incremental[int]("v", initial_value=10), 10)
    rows = [{"v": 5}, {"v": 15}, {"v": 25}]
    assert incr(list(rows)) == [{"v": 15}, {"v": 25}]
    assert incr._cached_state["last_value"] == 25

    # advance: state pinned to the advanced value, __call__ passes rows through
    incr.advance(42)
    assert incr._advanced is True
    assert incr._cached_state["last_value"] == 42
    assert incr(list(rows)) == rows
    assert incr._cached_state["last_value"] == 42

    # advance on a with_cursor copy mutates only the detached state copy
    inner = incr.with_cursor("time")
    inner.advance(99)
    assert inner._cached_state["last_value"] == 99
    assert inner._cached_state is not incr._cached_state
    assert incr._cached_state["last_value"] == 42


@pytest.mark.parametrize("primary_key", ["ts", ("ts",)], ids=["pk-str", "pk-sequence"])
def test_cursor_value_hash_pins_a_utc_instant(primary_key: Any) -> None:
    """Equal instants hash equally however they are represented, and the context timezone
    never enters the hash - `unique_hashes` in state must survive a changed job timezone."""
    incr = dlt.sources.incremental[Any]("ts", primary_key=primary_key)
    utc = datetime(2024, 1, 15, 23, 30, tzinfo=timezone.utc)
    # the same instant carried in another zone, and the same wall clock left naive
    berlin = datetime(2024, 1, 16, 0, 30, tzinfo=ZoneInfo("Europe/Berlin"))
    naive = datetime(2024, 1, 15, 23, 30)
    expected = incr.cursor_value_hash(utc)
    assert incr.cursor_value_hash(berlin) == expected
    assert incr.cursor_value_hash(naive) == expected
    with Container().injectable_context(TimezoneContext("Asia/Kolkata")):
        assert incr.cursor_value_hash(utc) == expected
        assert incr.cursor_value_hash(naive) == expected

    # legacy hashes the raw value, so representations differ - but it must reproduce exactly
    # what the pre-1.29 row transform wrote for a row carrying that value at the cursor
    legacy_row_hash = digest_dedup_value(
        resolve_column_value(primary_key, {"ts": utc}), legacy=True
    )
    assert incr.cursor_value_hash(utc, legacy=True) == legacy_row_hash
    assert has_legacy_dedup_hashes([incr.cursor_value_hash(utc, legacy=True)])
    assert not has_legacy_dedup_hashes([expected])


@pytest.mark.parametrize("primary_key", ["ts", ("ts",)], ids=["pk-str", "pk-sequence"])
@pytest.mark.parametrize(
    "value",
    [
        datetime(2024, 1, 15, 23, 30),
        datetime(2024, 1, 16, 0, 30, tzinfo=ZoneInfo("Europe/Berlin")),
        pytz.UTC.localize(datetime(2024, 1, 15, 23, 30)),
        pendulum.DateTime(2024, 1, 15, 23, 30, tzinfo=pendulum.UTC),
    ],
    ids=["naive", "berlin", "pytz-utc", "pendulum"],
)
def test_row_and_cursor_hashes_agree(primary_key: Any, value: datetime) -> None:
    """The row transforms hash the datetime as it arrives, `cursor_value_hash` the value kept in
    state, possibly in another zone. Both must mark the same boundary row."""
    incr = bind_state(dlt.sources.incremental[Any]("ts", primary_key=primary_key), value)
    row = {"ts": value}
    json_hash = incr._get_transform([row]).compute_unique_value(row, primary_key)
    arrow_transform = incr._get_transform(pa.Table.from_pylist([row]))
    assert isinstance(arrow_transform, ArrowIncremental)
    (arrow_hash,) = arrow_transform.compute_unique_values(pa.Table.from_pylist([row]), ["ts"])
    assert json_hash == arrow_hash == incr.cursor_value_hash(value)

    # an aggregate returns the instant in the machine zone, the marker must still be recognized
    incr._cached_state["unique_hashes"] = [json_hash]
    incr._cached_state["last_value"] = datetime(
        2024, 1, 15, 23, 30, tzinfo=timezone.utc
    ).astimezone(ZoneInfo("Asia/Kolkata"))
    assert incr.unique_boundary_consumed() is True


def test_cursor_value_hash_on_non_unique_cursor() -> None:
    """Without a unique cursor there is no row shape to mirror, so the plain value is hashed."""
    value = datetime(2024, 1, 15, 23, 30, tzinfo=timezone.utc)
    expected = digest_dedup_value(value)
    assert dlt.sources.incremental[Any]("ts").cursor_value_hash(value) == expected
    assert dlt.sources.incremental[Any]("ts", primary_key=()).cursor_value_hash(value) == expected
    jsonpath = dlt.sources.incremental[Any]("data.ts", primary_key="data.ts")
    assert jsonpath.cursor_value_hash(value) == expected


def test_unique_boundary_consumed() -> None:
    """A unique cursor marks the boundary row loaded by storing its hash, in either format."""
    incr = bind_state(
        dlt.sources.incremental[int]("id", primary_key="id"), 10, initial_value=0, start_value=0
    )
    assert incr.is_unique_cursor()
    # no marker yet: the boundary row has not been loaded
    assert incr.unique_boundary_consumed() is False
    # a marker for another value does not consume this boundary
    incr._cached_state["unique_hashes"] = [incr.cursor_value_hash(9)]
    assert incr.unique_boundary_consumed() is False
    incr._cached_state["unique_hashes"] = [incr.cursor_value_hash(10)]
    assert incr.unique_boundary_consumed() is True
    # state written before 1.29 keeps the legacy digest and is still recognized
    incr._cached_state["unique_hashes"] = [incr.cursor_value_hash(10, legacy=True)]
    assert incr.unique_boundary_consumed() is True

    # a non-unique cursor never records the boundary row, so it is never known-consumed
    plain = dlt.sources.incremental[int]("id", primary_key="other")
    plain._cached_state = incr._cached_state
    assert plain.is_unique_cursor() is False
    assert plain.unique_boundary_consumed() is False
    # a callable primary key cannot be proven equal to the cursor column
    callable_pk = dlt.sources.incremental[int]("id", primary_key=lambda row: "id")
    assert callable_pk.is_unique_cursor() is False


def test_copy_with_transient_state() -> None:
    """copy() carries config only; copy(with_transient_state=True) also snapshots bound state
    (cached state, resolved start_value, advanced last value) but never the bound pipe."""
    incr = bind_state(
        dlt.sources.incremental[int]("v", initial_value=10),
        25,
        initial_value=10,
        start_value=10,
        unique_hashes=["h"],
    )
    incr.start_value = 23  # as if lag had stepped the resolved start back from last_value
    incr._current_last_value = 25
    incr._bound_pipe = object()  # type: ignore[assignment] # pretend bound to a pipe

    # plain copy: configured fields only, detached, transient state reset to defaults
    plain = incr.copy()
    assert plain._cached_state is None
    assert plain._bound_pipe is None
    assert plain.start_value == 10  # back to initial_value
    assert plain._current_last_value is None

    # transient copy: state snapshot + resolved start_value + advanced last value, no pipe
    tr = incr.copy(with_transient_state=True)
    assert tr._cached_state == incr._cached_state
    assert tr._cached_state is not incr._cached_state  # detached snapshot
    assert tr.start_value == 23
    assert tr._current_last_value == 25
    assert tr._bound_pipe is None  # pipe is never copied

    # mutating the copy's state must not touch the source
    tr._cached_state["last_value"] = 99
    assert incr._cached_state["last_value"] == 25


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_with_cursor_date_state_filters_datetime_field(item_type: TestDataItemFormat) -> None:
    """A date cursor state re-pointed onto a datetime field via `with_cursor` (no lag) raises
    `IncrementalCursorInvalidCoercion` in the row/batch (json/arrow) model: cursor and data types
    must match. The SQL model path coerces date to timestamp instead; this path does not."""
    # bind a date-typed state directly, as a prior run on the `day` column would produce
    outer = bind_state(
        dlt.sources.incremental[Any]("day", initial_value=date(2026, 1, 1)),
        date(2026, 1, 10),
        initial_value=date(2026, 1, 1),
        start_value=date(2026, 1, 1),
    )

    # re-point at a datetime input field, no lag
    inner = outer.with_cursor("created_at")
    assert isinstance(inner.last_value, date) and not isinstance(inner.last_value, datetime)

    data = [
        {"id": 1, "created_at": pendulum.datetime(2026, 1, 9, 12)},
        {"id": 2, "created_at": pendulum.datetime(2026, 1, 10, 12)},
        {"id": 3, "created_at": pendulum.datetime(2026, 1, 11, 12)},
    ]
    source_items = data_to_item_format(item_type, data)

    with pytest.raises(IncrementalCursorInvalidCoercion) as exc:
        inner(source_items)
    # the message names both the configured (date) and the actual (datetime) sides
    assert "created_at" in str(exc.value)


@pytest.mark.parametrize(
    "incr,apply_lag,expected",
    [
        pytest.param(
            dlt.sources.incremental[int]("day", initial_value=10),
            True,
            (10, None),
            id="initial-only",
        ),
        pytest.param(
            dlt.sources.incremental[int]("day", initial_value=10, end_value=20),
            True,
            (10, 20),
            id="initial-and-end",
        ),
        pytest.param(
            dlt.sources.incremental[int]("day", initial_value=10, end_value=20),
            False,
            (10, 20),
            id="initial-and-end-raw",
        ),
        # unbound: there is no last_value for lag to step back from
        pytest.param(
            dlt.sources.incremental[int]("day", initial_value=10, lag=5),
            True,
            (10, None),
            id="lag-unbound-noop",
        ),
        pytest.param(
            dlt.sources.incremental[int]("day", initial_value=10, end_value=20).with_cursor("time"),
            True,
            (10, 20),
            id="with-cursor-copy",
        ),
        # bound with lag: the resolved start steps back from last_value, the raw one does not
        pytest.param(
            bind_state(dlt.sources.incremental[int]("day", initial_value=10, lag=5), 20),
            True,
            (15, None),
            id="lag-bound-applied",
        ),
        pytest.param(
            bind_state(dlt.sources.incremental[int]("day", initial_value=10, lag=5), 20),
            False,
            (20, None),
            id="lag-bound-raw",
        ),
    ],
)
def test_get_current_range_without_pipeline(
    incr: Incremental[int], apply_lag: bool, expected: Tuple[Any, Any]
) -> None:
    """`get_current_range()` needs no pipeline or resource, so a SQL filter can be built
    outside a running pipeline."""
    assert incr.get_current_range(apply_lag=apply_lag) == expected


@pytest.fixture
def seeded_pipeline() -> dlt.Pipeline:
    """A dummy pipeline whose `seed` resource ran once, leaving `day` cursor state at 5."""
    os.environ["COMPLETED_PROB"] = "1.0"
    pipeline = dlt.pipeline(pipeline_name="probe_" + uniq_id(), destination="dummy")

    @dlt.resource(name="seed")
    def seed(
        cursor: dlt.sources.incremental[int] = dlt.sources.incremental("day", initial_value=0),
    ):
        yield [{"day": 1}, {"day": 5}, {"day": 3}]

    pipeline.run(seed())
    return pipeline


def test_with_cursor_get_current_range_via_list_resource_with_pipeline(
    seeded_pipeline: dlt.Pipeline,
) -> None:
    # iterate a same-name resource to bind the cursor against the persisted state
    persisted = seeded_pipeline.state["sources"][seeded_pipeline.default_schema_name]["resources"][
        "seed"
    ]["incremental"]["day"]
    assert persisted["last_value"] == 5

    captured: Dict[str, Any] = {}

    @dlt.resource(name="seed")
    def probe(
        outer: dlt.sources.incremental[int] = dlt.sources.incremental("day", initial_value=0),
    ):
        captured["outer_last_value"] = outer.last_value
        captured["outer_range"] = outer.get_current_range()
        inner = outer.with_cursor("time")
        captured["inner_cursor"] = inner.cursor_path
        captured["inner_last_value"] = inner.last_value
        captured["inner_state_last_value"] = (
            inner._cached_state["last_value"] if inner._cached_state else None
        )
        captured["inner_state_detached"] = inner._cached_state is not outer._cached_state
        yield []

    list(probe())

    # bound via iteration: outer sees the persisted last_value
    assert captured["outer_last_value"] == 5
    assert captured["outer_range"] == (5, None)
    # inner carries detached state with the same last_value
    assert captured["inner_cursor"] == "time"
    assert captured["inner_last_value"] == 5
    assert captured["inner_state_last_value"] == 5
    assert captured["inner_state_detached"] is True


def test_with_cursor_standalone_incremental_sees_persisted_state(
    seeded_pipeline: dlt.Pipeline,
) -> None:
    # a STANDALONE incremental (created outside any resource arg) pulls persisted state via
    # get_state(), so with_cursor() and last_value work for flows building SQL filters
    captured: Dict[str, Any] = {}

    @dlt.resource(name="seed")
    def probe(
        _cursor: dlt.sources.incremental[int] = dlt.sources.incremental("day", initial_value=0),
    ):
        # standalone incremental created inside source section but not bound as
        # the resource's incremental arg; resource_name set manually so get_state()
        # can resolve persisted "seed.day" state
        standalone = dlt.sources.incremental[int]("day", initial_value=0)
        standalone.resource_name = "seed"
        captured["standalone_last_value"] = standalone.last_value
        captured["standalone_range"] = standalone.get_current_range()
        # a cursor path with no persisted state resolves to defaults
        fresh = dlt.sources.incremental[int]("other_col", initial_value=10)
        fresh.resource_name = "seed"
        captured["fresh_range"] = fresh.get_current_range()
        # with_cursor calls get_state() since _cached_state is None
        inner = standalone.with_cursor("time")
        captured["inner_cursor"] = inner.cursor_path
        captured["inner_last_value"] = inner.last_value
        captured["inner_state_last_value"] = (
            inner._cached_state["last_value"] if inner._cached_state else None
        )
        yield []

    list(probe())

    assert captured["standalone_last_value"] == 5
    # only end_value or advance() set the upper, persisted last_value never does
    assert captured["standalone_range"] == (0, None)
    assert captured["fresh_range"] == (10, None)
    assert captured["inner_cursor"] == "time"
    assert captured["inner_last_value"] == 5
    assert captured["inner_state_last_value"] == 5


def test_rebind_resets_advance(seeded_pipeline: dlt.Pipeline) -> None:
    """A manual advance() holds for one extraction only: the next one binds afresh from the
    pinned value and filters again."""
    bound_starts: List[int] = []

    @dlt.resource(name="seed")
    def probe(
        cursor: dlt.sources.incremental[int] = dlt.sources.incremental("day", initial_value=0),
    ):
        bound_starts.append(cursor.start_value)
        if len(bound_starts) == 1:
            cursor.advance(100)
        yield from [{"day": 8}, {"day": 200}]

    def persisted_last_value() -> int:
        return seeded_pipeline.state["sources"][seeded_pipeline.default_schema_name]["resources"][
            "seed"
        ]["incremental"]["day"]["last_value"]

    seeded_pipeline.extract(probe())
    assert persisted_last_value() == 100
    # a still-advanced cursor would pass rows through without writing last_value back
    seeded_pipeline.extract(probe())
    assert (bound_starts[1], persisted_last_value()) == (100, 200)


@pytest.mark.parametrize("lag", [0, 1, 100, 200, 1000])
@pytest.mark.parametrize("last_value_func", [min, max])
def test_incremental_lag_int(lag: float, last_value_func) -> None:
    """
    Test incremental lag behavior for int data while using `id` as the primary key using append write disposition.
    """

    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )

    name = "events"
    is_second_run = False
    is_third_run = False

    @dlt.resource(name=name, primary_key="id", write_disposition="append")
    def events_resource(_=dlt.sources.incremental("id", lag=lag, last_value_func=last_value_func)):
        initial_entries = [
            {"id": 100, "event": "100"},
            {"id": 200, "event": "200"},
            {"id": 300, "event": "300"},
        ]

        second_run_events = [
            {"id": 100, "event": "100_updated_1"},
            {"id": 200, "event": "200_updated_1"},
            {"id": 300, "event": "300_updated_1"},
            {"id": 400, "event": "400"},
        ]

        third_run_events = [
            {"id": 100, "event": "100_updated_2"},
            {"id": 200, "event": "200_updated_2"},
            {"id": 300, "event": "300_updated_2"},
            {"id": 400, "event": "400_updated_2"},
            {"id": 500, "event": "500"},
        ]

        if is_second_run:
            yield from second_run_events
        elif is_third_run:
            yield from third_run_events
        else:
            yield from initial_entries

    # Run the pipeline three times
    pipeline.run(events_resource)
    is_second_run = True
    pipeline.run(events_resource)
    is_second_run = False
    is_third_run = True
    pipeline.run(events_resource)

    # Results using APPEND write disposition
    # Expected results based on `last_value_func`
    if last_value_func == max:
        expected_results = {
            1000: [
                "100",
                "200",
                "300",
                "100_updated_1",
                "200_updated_1",
                "300_updated_1",
                "400",
                "100_updated_2",
                "200_updated_2",
                "300_updated_2",
                "400_updated_2",
                "500",
            ],
            200: [
                "100",
                "200",
                "300",
                "100_updated_1",
                "200_updated_1",
                "300_updated_1",
                "400",
                "200_updated_2",
                "300_updated_2",
                "400_updated_2",
                "500",
            ],
            100: [
                "100",
                "200",
                "300",
                "200_updated_1",
                "300_updated_1",
                "400",
                "300_updated_2",
                "400_updated_2",
                "500",
            ],
            1: ["100", "200", "300", "300_updated_1", "400", "400_updated_2", "500"],
            0: ["100", "200", "300", "400", "500"],
        }
    else:
        expected_results = {
            1000: [
                "100",
                "200",
                "300",
                "100_updated_1",
                "200_updated_1",
                "300_updated_1",
                "400",
                "100_updated_2",
                "200_updated_2",
                "300_updated_2",
                "400_updated_2",
                "500",
            ],
            200: [
                "100",
                "200",
                "300",
                "100_updated_1",
                "200_updated_1",
                "300_updated_1",
                "100_updated_2",
                "200_updated_2",
                "300_updated_2",
            ],
            100: [
                "100",
                "200",
                "300",
                "100_updated_1",
                "200_updated_1",
                "100_updated_2",
                "200_updated_2",
            ],
            1: ["100", "200", "300", "100_updated_1", "100_updated_2"],
            0: ["100", "200", "300"],
        }

    with pipeline.sql_client() as sql_client:
        result = [
            row[0]
            for row in sql_client.execute_sql(f"SELECT event FROM {name} ORDER BY _dlt_load_id, id")
        ]
        assert result == expected_results[int(lag)]


@pytest.mark.parametrize("lag", [7200, 3601, 3600, 60, 0])
@pytest.mark.parametrize("last_value_func", [min, max])
def test_incremental_lag_datetime_str(lag: float, last_value_func) -> None:
    """
    Test incremental lag behavior for datetime data while using `id` as the primary key using merge write disposition.
    """

    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )

    name = "events"
    is_second_run = False
    is_third_run = False

    @dlt.resource(name=name, primary_key="id", write_disposition="merge")
    def events_resource(
        _=dlt.sources.incremental("created_at", lag=lag, last_value_func=last_value_func)
    ):
        initial_entries = [
            {"id": 1, "created_at": "2023-03-03T01:00:00Z", "event": "1"},
            {"id": 2, "created_at": "2023-03-03T01:00:01Z", "event": "2"},
            {"id": 3, "created_at": "2023-03-03T02:00:01Z", "event": "3"},
        ]

        second_run_events = [
            {"id": 1, "created_at": "2023-03-03T01:00:00Z", "event": "1_updated_1"},
            {"id": 2, "created_at": "2023-03-03T01:00:01Z", "event": "2_updated_1"},
            {"id": 3, "created_at": "2023-03-03T02:00:01Z", "event": "3_updated_1"},
            {"id": 4, "created_at": "2023-03-03T03:00:00Z", "event": "4"},
        ]

        third_run_events = [
            {"id": 1, "created_at": "2023-03-03T01:00:00Z", "event": "1_updated_2"},
            {"id": 2, "created_at": "2023-03-03T01:00:01Z", "event": "2_updated_2"},
            {"id": 3, "created_at": "2023-03-03T02:00:01Z", "event": "3_updated_2"},
            {"id": 4, "created_at": "2023-03-03T03:00:00Z", "event": "4_updated_2"},
            {"id": 5, "created_at": "2023-03-03T03:00:00Z", "event": "5"},
        ]

        if is_second_run:
            yield from second_run_events
        elif is_third_run:
            yield from third_run_events
        else:
            yield from initial_entries

    # Run the pipeline three times
    pipeline.run(events_resource)
    is_second_run = True
    pipeline.run(events_resource)
    is_second_run = False
    is_third_run = True
    pipeline.run(events_resource)

    # Results using MERGE write disposition
    # Expected results based on `last_value_func`
    if last_value_func == max:
        expected_results = {
            7200: ["1_updated_2", "2_updated_2", "3_updated_2", "4_updated_2", "5"],
            3601: ["1_updated_1", "2_updated_1", "3_updated_2", "4_updated_2", "5"],
            3600: ["1", "2_updated_1", "3_updated_2", "4_updated_2", "5"],
            60: ["1", "2", "3_updated_1", "4_updated_2", "5"],
            0: ["1", "2", "3", "4", "5"],
        }
    else:
        expected_results = {
            7200: ["1_updated_2", "2_updated_2", "3_updated_2", "4_updated_2", "5"],
            3601: ["1_updated_2", "2_updated_2", "3_updated_2"],
            3600: ["3", "1_updated_2", "2_updated_2"],
            60: ["3", "1_updated_2", "2_updated_2"],
            0: ["1", "2", "3"],
        }

    with pipeline.sql_client() as sql_client:
        result = [
            row[0]
            for row in sql_client.execute_sql(f"SELECT event FROM {name} ORDER BY _dlt_load_id, id")
        ]
        assert result == expected_results[int(lag)]


LAG_TZ_COLUMNS: Any = {"id": {"data_type": "bigint"}, "ts": {"data_type": "timestamp"}}
# an hour apart, so one hour of lag reaches back over the two rows the first run already saw
LAG_TZ_FIRST_ROWS = [
    {"id": 1, "ts": datetime(2024, 1, 15, 22, 30)},
    {"id": 2, "ts": datetime(2024, 1, 15, 23, 30)},
]
LAG_TZ_SECOND_ROWS = LAG_TZ_FIRST_ROWS + [{"id": 3, "ts": datetime(2024, 1, 16, 0, 30)}]


def _lagged_source(rows: List[Dict[str, Any]], aware: bool) -> Any:
    if aware:
        rows = [{**row, "ts": row["ts"].replace(tzinfo=timezone.utc)} for row in rows]
    columns = dict(LAG_TZ_COLUMNS, ts={**LAG_TZ_COLUMNS["ts"], "timezone": aware})

    @dlt.resource(name="lagged", columns=columns, write_disposition="append")
    def lagged(ts: Any = dlt.sources.incremental("ts", lag=3600)) -> Any:
        yield rows

    return lagged


@pytest.mark.parametrize("tz_name", ["UTC", "Europe/Berlin"], ids=["utc", "berlin"])
@pytest.mark.parametrize("aware", [True, False], ids=["aware-cursor", "naive-cursor"])
def test_incremental_lag_is_timezone_invariant(tz_name: str, aware: bool) -> None:
    """Lag shifts the cursor by absolute seconds, so it selects the same rows in any timezone."""
    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )
    with Container().injectable_context(TimezoneContext(tz_name)):
        pipeline.run(_lagged_source(LAG_TZ_FIRST_ROWS, aware))
        assert load_table_counts(pipeline, "lagged")["lagged"] == 2
        # the lag window reaches back before `last_value`, so both earlier rows come again
        pipeline.run(_lagged_source(LAG_TZ_SECOND_ROWS, aware))
    assert load_table_counts(pipeline, "lagged")["lagged"] == 5


@pytest.mark.parametrize("lag", [3601, 3600, 60, 0])
def test_incremental_lag_disabled_with_custom_last_value_func(lag: float) -> None:
    """
    Test incremental lag is disabled when not using min or max as incremental last_value_func
    """

    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )

    name = "events"
    is_second_run = False

    def custom_function(values):
        return max(values)

    @dlt.resource(name=name, primary_key="id", write_disposition="append")
    def events_resource(_=dlt.sources.incremental("id", lag=lag, last_value_func=custom_function)):
        initial_entries = [
            {"id": 100, "event": "100"},
            {"id": 200, "event": "200"},
            {"id": 300, "event": "300"},
        ]

        second_run_events = [
            {"id": 100, "event": "100_updated_1"},
            {"id": 200, "event": "200_updated_1"},
            {"id": 300, "event": "300_updated_1"},
            {"id": 400, "event": "400"},
        ]

        yield second_run_events if is_second_run else initial_entries

    # Run the pipeline three times
    pipeline.run(events_resource)
    is_second_run = True
    pipeline.run(events_resource)

    with pipeline.sql_client() as sql_client:
        result = [
            row[0]
            for row in sql_client.execute_sql(f"SELECT event FROM {name} ORDER BY _dlt_load_id, id")
        ]
        assert result == ["100", "200", "300", "400"]


@pytest.mark.parametrize("lag", [-3601, -3600, -60, 0])
@pytest.mark.parametrize("end_value", [-1, 0, 500])
def test_incremental_lag_disabled_with_end_values(lag: float, end_value: float) -> None:
    """
    Test incremental lag is disabled when not using end_value
    """

    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )

    name = "events"
    is_second_run = False

    @dlt.resource(name=name, primary_key="id", write_disposition="append")
    def events_resource(
        _=dlt.sources.incremental("id", lag=lag, initial_value=-450, end_value=end_value)
    ):
        # prepare negative ids so for all end_values we load the table with cutoff at -450
        # lag, if present would skip values even from initial load (lag==-3600)
        initial_entries = [
            {"id": -100, "event": "100"},
            {"id": -200, "event": "200"},
            {"id": -300, "event": "300"},
        ]

        second_run_events = [
            {"id": -100, "event": "100_updated_1"},
            {"id": -200, "event": "200_updated_1"},
            {"id": -300, "event": "300_updated_1"},
            {"id": -400, "event": "400"},
            {"id": -500, "event": "500"},
            {"id": -600, "event": "600"},
            {"id": -700, "event": "700"},
        ]

        yield second_run_events if is_second_run else initial_entries

    # Run the pipeline three times
    pipeline.run(events_resource)
    is_second_run = True
    pipeline.run(events_resource)

    with pipeline.sql_client() as sql_client:
        result = [
            row[0]
            for row in sql_client.execute_sql(
                f"SELECT event FROM {name} ORDER BY _dlt_load_id ASC, id DESC"
            )
        ]
        assert result == [
            "100",
            "200",
            "300",
            "100_updated_1",
            "200_updated_1",
            "300_updated_1",
            "400",
        ]


@pytest.mark.parametrize("lag", [3, 2, 1, 0])  # Lag in days
@pytest.mark.parametrize("last_value_func", [min, max])
def test_incremental_lag_date_str(lag: int, last_value_func) -> None:
    """
    Test incremental lag behavior for date data while using `id` as the primary key using merge write disposition.
    """

    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )

    name = "events"
    is_second_run = False
    is_third_run = False

    @dlt.resource(name=name, primary_key="id", write_disposition="append")
    def events_resource(
        _=dlt.sources.incremental("created_at", lag=lag, last_value_func=last_value_func)
    ):
        initial_entries = [
            {"id": 1, "created_at": "2023-03-01", "event": "1"},
            {"id": 2, "created_at": "2023-03-02", "event": "2"},
            {"id": 3, "created_at": "2023-03-03", "event": "3"},
        ]

        second_run_events = [
            {"id": 1, "created_at": "2023-03-01", "event": "1_updated_1"},
            {"id": 2, "created_at": "2023-03-02", "event": "2_updated_1"},
            {"id": 3, "created_at": "2023-03-03", "event": "3_updated_1"},
            {"id": 4, "created_at": "2023-03-04", "event": "4"},
        ]

        third_run_events = [
            {"id": 1, "created_at": "2023-03-01", "event": "1_updated_2"},
            {"id": 2, "created_at": "2023-03-02", "event": "2_updated_2"},
            {"id": 3, "created_at": "2023-03-03", "event": "3_updated_2"},
            {"id": 4, "created_at": "2023-03-04", "event": "4_updated_2"},
            {"id": 5, "created_at": "2023-03-05", "event": "5"},
        ]

        if is_second_run:
            yield from second_run_events
        elif is_third_run:
            yield from third_run_events
        else:
            yield from initial_entries

    # Run the pipeline three times
    pipeline.run(events_resource)
    is_second_run = True
    pipeline.run(events_resource)
    is_second_run = False
    is_third_run = True
    pipeline.run(events_resource)

    # Expected results based on `last_value_func` and lag (in days)
    if last_value_func == max:
        expected_results = {
            3: [
                "1",
                "2",
                "3",
                "1_updated_1",
                "2_updated_1",
                "3_updated_1",
                "4",
                "1_updated_2",
                "2_updated_2",
                "3_updated_2",
                "4_updated_2",
                "5",
            ],
            2: [
                "1",
                "2",
                "3",
                "1_updated_1",
                "2_updated_1",
                "3_updated_1",
                "4",
                "2_updated_2",
                "3_updated_2",
                "4_updated_2",
                "5",
            ],
            1: [
                "1",
                "2",
                "3",
                "2_updated_1",
                "3_updated_1",
                "4",
                "3_updated_2",
                "4_updated_2",
                "5",
            ],
            0: ["1", "2", "3", "4", "5"],
        }
    else:
        expected_results = {
            3: [
                "1",
                "2",
                "3",
                "1_updated_1",
                "2_updated_1",
                "3_updated_1",
                "4",
                "1_updated_2",
                "2_updated_2",
                "3_updated_2",
                "4_updated_2",
            ],
            2: [
                "1",
                "2",
                "3",
                "1_updated_1",
                "2_updated_1",
                "3_updated_1",
                "1_updated_2",
                "2_updated_2",
                "3_updated_2",
            ],
            1: ["1", "2", "3", "1_updated_1", "2_updated_1", "1_updated_2", "2_updated_2"],
            0: ["1", "2", "3"],
        }

    with pipeline.sql_client() as sql_client:
        result = [
            row[0]
            for row in sql_client.execute_sql(f"SELECT event FROM {name} ORDER BY _dlt_load_id, id")
        ]
        assert result == expected_results[lag]


@pytest.mark.parametrize("lag", [3, 2, 1, 0])  # Lag in days
@pytest.mark.parametrize("last_value_func", [min, max])
def test_incremental_lag_date_datetime(lag: int, last_value_func) -> None:
    """
    Test incremental lag behavior for date data while using `id` as the primary key using merge write disposition.
    """

    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )

    name = "events"
    is_second_run = False
    is_third_run = False

    @dlt.resource(name=name, primary_key="id", write_disposition="append")
    def events_resource(
        _=dlt.sources.incremental("created_at", lag=lag, last_value_func=last_value_func)
    ):
        initial_entries = [
            {"id": 1, "created_at": date(2023, 3, 1), "event": "1"},
            {"id": 2, "created_at": date(2023, 3, 2), "event": "2"},
            {"id": 3, "created_at": date(2023, 3, 3), "event": "3"},
        ]

        second_run_events = [
            {"id": 1, "created_at": date(2023, 3, 1), "event": "1_updated_1"},
            {"id": 2, "created_at": date(2023, 3, 2), "event": "2_updated_1"},
            {"id": 3, "created_at": date(2023, 3, 3), "event": "3_updated_1"},
            {"id": 4, "created_at": date(2023, 3, 4), "event": "4"},
        ]

        third_run_events = [
            {"id": 1, "created_at": date(2023, 3, 1), "event": "1_updated_2"},
            {"id": 2, "created_at": date(2023, 3, 2), "event": "2_updated_2"},
            {"id": 3, "created_at": date(2023, 3, 3), "event": "3_updated_2"},
            {"id": 4, "created_at": date(2023, 3, 4), "event": "4_updated_2"},
            {"id": 5, "created_at": date(2023, 3, 5), "event": "5"},
        ]

        if is_second_run:
            yield from second_run_events
        elif is_third_run:
            yield from third_run_events
        else:
            yield from initial_entries

    # Run the pipeline three times
    pipeline.run(events_resource)
    is_second_run = True
    pipeline.run(events_resource)
    is_second_run = False
    is_third_run = True
    pipeline.run(events_resource)

    # Expected results based on `last_value_func` and lag (in days)
    if last_value_func == max:
        expected_results = {
            3: [
                "1",
                "2",
                "3",
                "1_updated_1",
                "2_updated_1",
                "3_updated_1",
                "4",
                "1_updated_2",
                "2_updated_2",
                "3_updated_2",
                "4_updated_2",
                "5",
            ],
            2: [
                "1",
                "2",
                "3",
                "1_updated_1",
                "2_updated_1",
                "3_updated_1",
                "4",
                "2_updated_2",
                "3_updated_2",
                "4_updated_2",
                "5",
            ],
            1: [
                "1",
                "2",
                "3",
                "2_updated_1",
                "3_updated_1",
                "4",
                "3_updated_2",
                "4_updated_2",
                "5",
            ],
            0: ["1", "2", "3", "4", "5"],
        }
    else:
        expected_results = {
            3: [
                "1",
                "2",
                "3",
                "1_updated_1",
                "2_updated_1",
                "3_updated_1",
                "4",
                "1_updated_2",
                "2_updated_2",
                "3_updated_2",
                "4_updated_2",
            ],
            2: [
                "1",
                "2",
                "3",
                "1_updated_1",
                "2_updated_1",
                "3_updated_1",
                "1_updated_2",
                "2_updated_2",
                "3_updated_2",
            ],
            1: ["1", "2", "3", "1_updated_1", "2_updated_1", "1_updated_2", "2_updated_2"],
            0: ["1", "2", "3"],
        }

    with pipeline.sql_client() as sql_client:
        result = [
            row[0]
            for row in sql_client.execute_sql(f"SELECT event FROM {name} ORDER BY _dlt_load_id, id")
        ]
        assert result == expected_results[lag]


@pytest.mark.parametrize(
    "initial_value,cursor_values,expected_start_value",
    [
        # a datetime initial_value keeps the lag in seconds, also for date cursor values
        ("2026-01-01T00:00:00Z", ["2026-08-26", "2026-08-27"], "2026-08-26"),
        (
            "2026-01-01T00:00:00Z",
            ["2026-08-26T00:00:00Z", "2026-08-27T00:00:00Z"],
            "2026-08-26T23:59:32Z",
        ),
        # a date initial_value keeps the lag in days, also for datetime cursor values
        ("2026-01-01", ["2026-08-26T00:00:00Z", "2026-08-27T00:00:00Z"], "2026-07-30T00:00:00Z"),
        ("2026-01-01", ["2026-08-26", "2026-08-27"], "2026-07-30"),
    ],
    ids=[
        "datetime_cursor_with_date_values",
        "datetime_cursor_with_datetime_values",
        "date_cursor_with_datetime_values",
        "date_cursor_with_date_values",
    ],
)
def test_incremental_lag_unit_follows_cursor_type(
    initial_value: str, cursor_values: List[str], expected_start_value: str
) -> None:
    """lag unit comes from the type of initial_value, not from the format of the cursor values"""
    start_values: List[Any] = []

    @dlt.resource(name="events")
    def events(day=dlt.sources.incremental("day", initial_value=initial_value, lag=28)):
        start_values.append(day.start_value)
        yield from [{"day": value} for value in cursor_values]

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(events())
    p.extract(events())

    assert start_values == [initial_value, expected_start_value]


def test_incremental_lag_unit_from_type_argument() -> None:
    """type argument of Incremental sets the lag unit when there is no initial_value"""

    def _last_start_value(incremental: Incremental[Any]) -> Any:
        start_values: List[Any] = []

        @dlt.resource(name="events")
        def events(day=incremental):
            start_values.append(day.start_value)
            yield from [{"day": "2026-08-26"}, {"day": "2026-08-27"}]

        p = dlt.pipeline(pipeline_name="p" + uniq_id())
        p.extract(events())
        p.extract(events())
        return start_values[-1]

    # cursor values are dates: 28 seconds of lag still move the window a full day back
    assert _last_start_value(dlt.sources.incremental[datetime]("day", lag=28)) == "2026-08-26"
    assert _last_start_value(dlt.sources.incremental[date]("day", lag=28)) == "2026-07-30"


def test_incremental_lag_date_cursor_min_keeps_boundary_day() -> None:
    """with `min` the lagged start is the end of the day, so rows on that day stay in range"""
    runs = iter([["2026-09-24T10:00:00Z"], ["2026-09-25T09:00:00Z", "2026-09-26T00:00:00Z"]])
    start_values: List[Any] = []

    @dlt.resource
    def events(
        day=dlt.sources.incremental("day", initial_value="2026-12-31", lag=1, last_value_func=min)
    ):
        start_values.append(day.start_value)
        yield from [{"day": value} for value in next(runs)]

    with Container().injectable_context(StateInjectableContext(state={})):
        assert len(list(events())) == 1
        # the row on the boundary day is in range, the one on the day after is not
        assert len(list(events())) == 1
    assert start_values == ["2026-12-31", "2026-09-25T23:59:59Z"]


@pytest.mark.parametrize(
    "tz",
    [pendulum.timezone("Europe/Berlin"), ZoneInfo("Europe/Berlin")],
    ids=["pendulum_tz", "zoneinfo_tz"],
)
def test_incremental_lag_on_pendulum_cursor_values(tz: tzinfo) -> None:
    """lag on pendulum datetimes the user puts in initial_value and in rows keeps their timezone"""
    initial_value = pendulum.DateTime(2026, 8, 27, 0, 0, tzinfo=tz)
    start_values: List[Any] = []

    @dlt.resource(name="events")
    def events(ts=dlt.sources.incremental("ts", initial_value=initial_value, lag=3600)):
        start_values.append(ts.start_value)
        yield {"id": 1, "ts": pendulum.DateTime(2026, 8, 27, 10, 0, tzinfo=tz)}
        yield {"id": 2, "ts": pendulum.DateTime(2026, 8, 27, 12, 0, tzinfo=tz)}

    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(events())
    p.extract(events())

    # the first run lags the pendulum initial_value and stays at it, the second lags the state value
    assert start_values == [initial_value, datetime(2026, 8, 27, 11, 0, tzinfo=tz)]
    assert all(value.utcoffset() == timedelta(hours=2) for value in start_values)


@pytest.mark.parametrize("lag", [200, 1000])
@pytest.mark.parametrize("last_value_func", [min, max])
def test_incremental_lag_int_with_initial_values(lag: float, last_value_func) -> None:
    """
    Test incremental lag behavior with initial_values for int data while using `id` as the primary key using append write disposition.
    """

    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )

    name = "events"
    is_second_run = False
    is_third_run = False

    @dlt.resource(name=name, primary_key="id", write_disposition="append")
    def events_resource(
        _=dlt.sources.incremental("id", lag=lag, initial_value=200, last_value_func=last_value_func)
    ):
        initial_entries = [
            {"id": 100, "event": "100"},
            {"id": 200, "event": "200"},
            {"id": 300, "event": "300"},
        ]

        second_run_events = [
            {"id": 100, "event": "100_updated_1"},
            {"id": 200, "event": "200_updated_1"},
            {"id": 300, "event": "300_updated_1"},
            {"id": 400, "event": "400"},
        ]

        third_run_events = [
            {"id": 100, "event": "100_updated_2"},
            {"id": 200, "event": "200_updated_2"},
            {"id": 300, "event": "300_updated_2"},
            {"id": 400, "event": "400_updated_2"},
            {"id": 500, "event": "500"},
        ]

        if is_second_run:
            yield from second_run_events
        elif is_third_run:
            yield from third_run_events
        else:
            yield from initial_entries

    # Run the pipeline three times
    pipeline.run(events_resource)
    is_second_run = True
    pipeline.run(events_resource)
    is_second_run = False
    is_third_run = True
    pipeline.run(events_resource)

    # Results using APPEND write disposition
    # Expected results based on `last_value_func`
    if last_value_func == max:
        expected_results = {
            1000: [
                "200",
                "300",
                "200_updated_1",
                "300_updated_1",
                "400",
                "200_updated_2",
                "300_updated_2",
                "400_updated_2",
                "500",
            ],
            200: [
                "200",
                "300",
                "200_updated_1",
                "300_updated_1",
                "400",
                "200_updated_2",
                "300_updated_2",
                "400_updated_2",
                "500",
            ],
        }
    else:
        expected_results = {
            1000: [
                "100",
                "200",
                "100_updated_1",
                "200_updated_1",
                "100_updated_2",
                "200_updated_2",
            ],
            200: [
                "100",
                "200",
                "100_updated_1",
                "200_updated_1",
                "100_updated_2",
                "200_updated_2",
            ],
        }

    with pipeline.sql_client() as sql_client:
        result = [
            row[0]
            for row in sql_client.execute_sql(f"SELECT event FROM {name} ORDER BY _dlt_load_id, id")
        ]
        assert result == expected_results[int(lag)]


@pytest.mark.parametrize("first_cursor", [10, 0])
def test_incremental_lag_forward_only_with_zero_last_value(first_cursor: int) -> None:
    """
    The forward-only guard for `lag` must not use a truthiness test on the
    persisted `last_value`: when the cursor is exactly `0` (falsy), the guard
    was skipped and `lag` rewound the cursor by one window on the next run.

    Regression for #4363.
    """

    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )
    is_second_run = False

    @dlt.resource(name="events", primary_key="id", write_disposition="append")
    def events_resource(_=dlt.sources.incremental("counter", lag=5, last_value_func=max)):
        if is_second_run:
            yield {"id": 2, "counter": first_cursor - 10}
        else:
            yield {"id": 1, "counter": first_cursor}

    pipeline.run(events_resource)
    is_second_run = True
    pipeline.run(events_resource)

    last_value = pipeline.state["sources"][pipeline.default_schema_name]["resources"]["events"][
        "incremental"
    ]["counter"]["last_value"]
    assert last_value == first_cursor


@pytest.mark.parametrize("lag", [0, 1.0, 1.5, 2.0])
@pytest.mark.parametrize("last_value_func", [min, max])
def test_incremental_lag_float(lag: float, last_value_func) -> None:
    """
    Test incremental lag behavior for int data while using `id` as the primary key using append write disposition.
    """

    pipeline = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination=dlt.destinations.duckdb(credentials=duckdb.connect(":memory:")),
    )

    name = "events"
    is_second_run = False
    is_third_run = False

    @dlt.resource(name=name, primary_key="id", write_disposition="append")
    def events_resource(_=dlt.sources.incremental("id", lag=lag, last_value_func=last_value_func)):
        initial_entries = [
            {"id": 1.0, "event": "1"},
            {"id": 2.0, "event": "2"},
        ]

        second_run_events = [
            {"id": 1.0, "event": "1_updated_1"},
            {"id": 2.0, "event": "2_updated_1"},
            {"id": 2.5, "event": "2-5"},
        ]

        third_run_events = [
            {"id": 1.0, "event": "1_updated_2"},
            {"id": 2.0, "event": "2_updated_2"},
            {"id": 2.5, "event": "2-5_updated_2"},
            {"id": 3.0, "event": "3"},
        ]

        if is_second_run:
            yield from second_run_events
        elif is_third_run:
            yield from third_run_events
        else:
            yield from initial_entries

    # Run the pipeline three times
    pipeline.run(events_resource)
    is_second_run = True
    pipeline.run(events_resource)
    is_second_run = False
    is_third_run = True
    pipeline.run(events_resource)

    # Results using APPEND write disposition
    # Expected results based on `last_value_func`
    if last_value_func == max:
        expected_results = {
            2.0: [
                "1",
                "2",
                "1_updated_1",
                "2_updated_1",
                "2-5",
                "1_updated_2",
                "2_updated_2",
                "2-5_updated_2",
                "3",
            ],
            1.5: [
                "1",
                "2",
                "1_updated_1",
                "2_updated_1",
                "2-5",
                "1_updated_2",
                "2_updated_2",
                "2-5_updated_2",
                "3",
            ],
            1.0: [
                "1",
                "2",
                "1_updated_1",
                "2_updated_1",
                "2-5",
                "2_updated_2",
                "2-5_updated_2",
                "3",
            ],
            0: ["1", "2", "2-5", "3"],
        }
    else:
        expected_results = {
            2.0: [
                "1",
                "2",
                "1_updated_1",
                "2_updated_1",
                "2-5",
                "1_updated_2",
                "2_updated_2",
                "2-5_updated_2",
                "3",
            ],
            1.5: [
                "1",
                "2",
                "1_updated_1",
                "2_updated_1",
                "2-5",
                "1_updated_2",
                "2_updated_2",
                "2-5_updated_2",
            ],
            1.0: ["1", "2", "1_updated_1", "2_updated_1", "1_updated_2", "2_updated_2"],
            0: ["1", "2"],
        }

    with pipeline.sql_client() as sql_client:
        result = [
            row[0]
            for row in sql_client.execute_sql(f"SELECT event FROM {name} ORDER BY _dlt_load_id, id")
        ]
        assert result == expected_results[lag]


def test_apply_lag() -> None:
    # test date lag
    assert apply_lag(1, None, date(2023, 3, 2), max) == date(2023, 3, 1)
    assert apply_lag(1, None, date(2023, 3, 2), min) == date(2023, 3, 3)
    # can't go below initial_value
    assert apply_lag(1, date(2023, 3, 2), date(2023, 3, 2), max) == date(2023, 3, 2)
    assert apply_lag(-1, date(2023, 3, 2), date(2023, 3, 2), max) == date(2023, 3, 3)
    # can't go above initial_value
    assert apply_lag(1, date(2023, 3, 2), date(2023, 3, 2), min) == date(2023, 3, 2)
    assert apply_lag(-1, date(2023, 3, 2), date(2023, 3, 2), min) == date(2023, 3, 1)

    # test str date lag
    assert apply_lag(1, None, "2023-03-02", max) == "2023-03-01"
    assert apply_lag(1, None, "2023-03-02", min) == "2023-03-03"
    # initial value
    assert apply_lag(1, "2023-03-01", "2023-03-02", max) == "2023-03-01"
    assert apply_lag(2, "2023-03-01", "2023-03-02", max) == "2023-03-01"

    assert apply_lag(1, "2023-03-03", "2023-03-02", min) == "2023-03-03"
    assert apply_lag(2, "2023-03-03", "2023-03-02", min) == "2023-03-03"

    # test datetime lag
    assert apply_lag(1, None, datetime(2023, 3, 2, 1, 15, 30), max) == datetime(
        2023, 3, 2, 1, 15, 29
    )
    assert apply_lag(1, None, datetime(2023, 3, 2, 1, 15, 30), min) == datetime(
        2023, 3, 2, 1, 15, 31
    )

    # # lag with timezones
    # # TODO:
    # assert apply_lag(1, None, datetime(2023, 3, 2, 1, 15, 30, tzinfo=), max) == datetime(
    #     2023, 3, 2, 1, 15, 29
    # )
    # assert apply_lag(1, None, datetime(2023, 3, 2, 1, 15, 30), min) == datetime(
    #     2023, 3, 2, 1, 15, 31
    # )

    # initial value
    assert apply_lag(
        1, datetime(2023, 3, 2, 1, 15, 29), datetime(2023, 3, 2, 1, 15, 30), max
    ) == datetime(2023, 3, 2, 1, 15, 29)
    assert apply_lag(
        2, datetime(2023, 3, 2, 1, 15, 29), datetime(2023, 3, 2, 1, 15, 30), max
    ) == datetime(2023, 3, 2, 1, 15, 29)
    assert apply_lag(
        1, datetime(2023, 3, 2, 1, 15, 31), datetime(2023, 3, 2, 1, 15, 30), min
    ) == datetime(2023, 3, 2, 1, 15, 31)
    assert apply_lag(
        2, datetime(2023, 3, 2, 1, 15, 31), datetime(2023, 3, 2, 1, 15, 30), min
    ) == datetime(2023, 3, 2, 1, 15, 31)

    # datetime str
    assert apply_lag(1, None, "2023-03-03T01:15:30Z", max) == "2023-03-03T01:15:29Z"
    assert apply_lag(1, None, "2023-03-03T01:15:30Z", min) == "2023-03-03T01:15:31Z"
    # initial value
    assert (
        apply_lag(1, "2023-03-03T01:15:29Z", "2023-03-03T01:15:30Z", max) == "2023-03-03T01:15:29Z"
    )
    assert (
        apply_lag(2, "2023-03-03T01:15:29Z", "2023-03-03T01:15:30Z", max) == "2023-03-03T01:15:29Z"
    )
    assert (
        apply_lag(1, "2023-03-03T01:15:31Z", "2023-03-03T01:15:30Z", min) == "2023-03-03T01:15:31Z"
    )
    assert (
        apply_lag(2, "2023-03-03T01:15:31Z", "2023-03-03T01:15:30Z", min) == "2023-03-03T01:15:31Z"
    )

    # int/float
    assert apply_lag(1, None, 1, max) == 0
    assert apply_lag(1, None, 1, min) == 2
    # initial
    assert apply_lag(1, 0, 1, max) == 0
    assert apply_lag(2, 0, 1, max) == 0
    assert apply_lag(1, 2, 1, min) == 2
    assert apply_lag(2, 2, 1, min) == 2


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("primary_key", ["id", None])
def test_warning_large_deduplication_state(item_type: TestDataItemFormat, primary_key, mocker):
    @dlt.resource(primary_key=primary_key)
    def some_data(
        created_at=dlt.sources.incremental("created_at"),
    ):
        # Cross the default threshold of 200
        yield data_to_item_format(
            item_type,
            [{"id": i, "created_at": 1} for i in range(201)],
        )
        # Second batch adds more items but shouldn't trigger warning
        yield data_to_item_format(
            item_type,
            [{"id": i, "created_at": 1} for i in range(201, 301)],
        )

    logger_spy = mocker.spy(dlt.common.logger, "warning")
    p = dlt.pipeline(pipeline_name="p" + uniq_id())
    p.extract(some_data(1))

    # Verify warning was called exactly once
    warning_calls = [
        call for call in logger_spy.call_args_list if "Large number of records" in call.args[0]
    ]
    assert len(warning_calls) == 1
    warning = warning_calls[0].args[0]
    assert "primary_key=()" in warning
    assert "keep the start range closed" in warning
    assert "Append loads still need deduplication" in warning
    assert "Incremental.duplicate_cursor_error_threshold" in warning


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS, ids=ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("existing_state", [False, True], ids=["fresh", "persisted"])
def test_duplicate_cursor_error_threshold(
    item_type: TestDataItemFormat, existing_state: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    @dlt.resource(primary_key="id")
    def items(n: int, cursor=dlt.sources.incremental("ts")):
        yield data_to_item_format(item_type, [{"id": i, "ts": 1} for i in range(3)])
        yield data_to_item_format(item_type, [{"id": i, "ts": 1} for i in range(3, n)])

    monkeypatch.setattr(Incremental, "duplicate_cursor_error_threshold", 5)
    p = dlt.pipeline(pipeline_name="threshold_" + uniq_id())
    if existing_state:
        # Exactly at the limit, including replay of the same boundary, is allowed.
        p.extract(items(5))
        p.extract(items(5))
        state = p.state
        cursor_state = state["sources"][p.pipeline_name]["resources"]["items"]["incremental"]["ts"]
        assert len(cursor_state["unique_hashes"]) == 5
    else:
        state = p.state

    with pytest.raises(PipelineStepFailed) as py_ex:
        p.extract(items(6))
    inner = py_ex.value.__cause__
    assert isinstance(inner, IncrementalCursorThresholdExceeded)
    assert inner.threshold == 5
    assert inner.hash_count == 6
    assert inner.cursor_path == "ts"
    assert "primary_key=()" in str(inner)
    assert "keep the start range closed" in str(inner)
    assert "Append loads still need deduplication" in str(inner)
    assert p.state == state

    if existing_state:
        # Also reject an existing boundary above a newly lowered limit.
        monkeypatch.setattr(Incremental, "duplicate_cursor_error_threshold", 4)
        with pytest.raises(PipelineStepFailed) as py_ex:
            p.extract(items(5))
        assert isinstance(py_ex.value.__cause__, IncrementalCursorThresholdExceeded)
        assert py_ex.value.__cause__.hash_count == 5
        assert p.state == state


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS, ids=ALL_TEST_DATA_ITEM_FORMATS)
def test_duplicate_cursor_limit_disabled_keeps_boundary_dedup(
    item_type: TestDataItemFormat,
) -> None:
    @dlt.resource(primary_key="id", write_disposition="append")
    def items(n: int, cursor=dlt.sources.incremental("ts")):
        yield data_to_item_format(item_type, [{"id": i, "ts": 1} for i in range(n)])

    assert Incremental.duplicate_cursor_error_threshold is None
    p = dlt.pipeline(
        pipeline_name="threshold_off_" + uniq_id(), destination="duckdb", dev_mode=True
    )
    p.run(items(201)).raise_on_failed_jobs()
    p.run(items(202)).raise_on_failed_jobs()
    p.run(items(202)).raise_on_failed_jobs()
    state = p.state["sources"][p.pipeline_name]["resources"]["items"]["incremental"]["ts"]
    assert len(state["unique_hashes"]) == 202
    assert_query_column(p, "SELECT id FROM items", list(range(202)))


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS, ids=ALL_TEST_DATA_ITEM_FORMATS)
def test_merge_without_extractor_dedup_keeps_late_boundary_rows(
    item_type: TestDataItemFormat, monkeypatch: pytest.MonkeyPatch
) -> None:
    @dlt.resource(primary_key="id", write_disposition="merge")
    def items(n: int, cursor=dlt.sources.incremental("ts", primary_key=())):
        yield data_to_item_format(item_type, [{"id": i, "ts": 1} for i in range(n)])

    monkeypatch.setattr(Incremental, "duplicate_cursor_error_threshold", 0)
    p = dlt.pipeline(
        pipeline_name="merge_boundary_" + uniq_id(), destination="duckdb", dev_mode=True
    )
    p.run(items(5)).raise_on_failed_jobs()
    p.run(items(6)).raise_on_failed_jobs()
    p.run(items(6)).raise_on_failed_jobs()
    state = p.state["sources"][p.pipeline_name]["resources"]["items"]["incremental"]["ts"]
    assert state["unique_hashes"] == []
    assert_query_column(p, "SELECT id FROM items", list(range(6)))


def _resource_for_table_hint(
    hint_type: Literal[
        "default_arg", "explicit_arg", "apply_hints", "default_arg_override", "decorator"
    ],
    data: Sequence[Dict[str, Any]],
    incremental_arg: dlt.sources.incremental[Any],
    incremental_arg_default: dlt.sources.incremental[Any] = None,
) -> DltResource:
    if incremental_arg is None and incremental_arg_default is None:
        raise ValueError("One of the incremental arguments must be provided.")

    decorator_arg = None
    if hint_type == "default_arg":
        default_arg = incremental_arg_default
        override_arg = None
    elif hint_type == "default_arg_override":
        default_arg = incremental_arg_default
        override_arg = incremental_arg
    elif hint_type == "decorator":
        default_arg = None
        override_arg = None
        decorator_arg = incremental_arg_default
    else:
        default_arg = None
        override_arg = incremental_arg

    @dlt.resource(incremental=decorator_arg)
    def some_data(
        updated_at: dlt.sources.incremental[Any] = default_arg,
    ) -> Any:
        yield data_to_item_format("object", data)

    if override_arg is None:
        return some_data()

    if hint_type == "apply_hints":
        rs = some_data()
        rs.apply_hints(incremental=override_arg)
        return rs

    return some_data(updated_at=override_arg)


@pytest.mark.parametrize(
    "hint_type", ["default_arg", "explicit_arg", "apply_hints", "default_arg_override", "decorator"]
)
@pytest.mark.parametrize(
    "incremental_settings",
    [
        {
            "last_value_func": "min",
            "row_order": "desc",
            "on_cursor_value_missing": "include",
        },
        {"last_value_func": "max", "on_cursor_value_missing": "raise"},
    ],
)
def test_incremental_table_hint_datetime_column(
    hint_type: Literal[
        "default_arg",
        "explicit_arg",
        "default_arg_override",
        "apply_hints",
        "decorator",
    ],
    incremental_settings: Dict[str, Any],
) -> None:
    # make sure all cases generate some data
    initial_value_override = pendulum.now().subtract(
        seconds=3 if incremental_settings["last_value_func"] == "max" else -3
    )
    initial_value_default = pendulum.now().subtract(
        seconds=10 if incremental_settings["last_value_func"] == "max" else -10
    )
    rs = _resource_for_table_hint(
        hint_type,
        [{"updated_at": pendulum.now().add(seconds=i)} for i in range(1, 12)],
        dlt.sources.incremental(
            "updated_at", initial_value=initial_value_override, **incremental_settings
        ),
        dlt.sources.incremental(
            "updated_at", initial_value=initial_value_default, **incremental_settings
        ),
    )

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id())
    extract_info = pipeline.extract(rs)
    metrics = extract_info.metrics[extract_info.loads_ids[0]][0]
    assert metrics["resource_metrics"]["some_data"].items_count > 0

    table_schema = pipeline.default_schema.tables["some_data"]

    assert table_schema["columns"]["updated_at"]["incremental"] is True


def incremental_instance_or_dict(use_dict: bool, **kwargs):
    if use_dict:
        return kwargs
    return dlt.sources.incremental(**kwargs)


@pytest.mark.parametrize("use_dict", [False, True])
def test_incremental_in_resource_decorator(use_dict: bool) -> None:
    # Incremental set in decorator, without any arguments
    @dlt.resource(
        incremental=incremental_instance_or_dict(
            use_dict, cursor_path="value", initial_value=5, last_value_func=min
        )
    )
    def no_incremental_arg():
        yield [{"value": i} for i in range(10)]

    result = list(no_incremental_arg())
    # filtering is applied
    assert result == [{"value": i} for i in range(0, 6)]

    # Apply hints overrides the decorator settings
    rs = no_incremental_arg()
    rs.apply_hints(
        incremental=incremental_instance_or_dict(
            use_dict, cursor_path="value", initial_value=3, last_value_func=max
        )
    )
    result = list(rs)
    assert result == [{"value": i} for i in range(3, 10)]

    @dlt.resource(
        incremental=incremental_instance_or_dict(
            use_dict, cursor_path="value", initial_value=5, last_value_func=min
        )
    )
    def with_optional_incremental_arg(incremental: Optional[dlt.sources.incremental[int]] = None):
        assert incremental is not None
        yield [{"value": i} for i in range(10)]

    # Decorator settings are used
    result = list(with_optional_incremental_arg())
    assert result == [{"value": i} for i in range(0, 6)]


@pytest.mark.parametrize("use_dict", [False, True])
def test_incremental_in_resource_decorator_default_arg(use_dict: bool) -> None:
    @dlt.resource(
        incremental=incremental_instance_or_dict(
            use_dict, cursor_path="value", initial_value=5, last_value_func=min
        )
    )
    def with_default_incremental_arg(
        incremental: dlt.sources.incremental[int] = dlt.sources.incremental(
            "value", initial_value=3, last_value_func=min
        )
    ):
        assert incremental.last_value == initial_value
        assert incremental.last_value_func == last_value_func
        yield [{"value": i} for i in range(10)]

    last_value_func = max
    initial_value = 4
    # Explicit argument overrides the default and decorator argument
    result = list(
        with_default_incremental_arg(
            incremental=dlt.sources.incremental(
                "value", initial_value=initial_value, last_value_func=last_value_func
            )
        )
    )
    assert result == [{"value": i} for i in range(4, 10)]

    # Decorator param overrides function default arg
    last_value_func = min
    initial_value = 5
    result = list(with_default_incremental_arg())
    assert result == [{"value": i} for i in range(0, 6)]


@pytest.mark.parametrize("use_dict", [False, True])
def test_incremental_table_hint_merged_columns(use_dict: bool) -> None:
    @dlt.resource(
        incremental=incremental_instance_or_dict(
            use_dict, cursor_path="col_a", initial_value=3, last_value_func=min
        )
    )
    def some_data():
        yield [{"col_a": i, "foo": i + 2, "col_b": i + 1, "bar": i + 3} for i in range(10)]

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id())
    pipeline.extract(some_data())

    table_schema = pipeline.default_schema.tables["some_data"]
    assert table_schema["columns"]["col_a"]["incremental"] is True

    rs = some_data()
    rs.apply_hints(
        incremental=incremental_instance_or_dict(
            use_dict, cursor_path="col_b", initial_value=5, last_value_func=max
        )
    )

    pipeline.extract(rs)

    table_schema_2 = pipeline.default_schema.tables["some_data"]

    # Only one column should have the hint
    assert "incremental" not in table_schema_2["columns"]["col_a"]
    assert table_schema_2["columns"]["col_b"]["incremental"] is True


@pytest.mark.parametrize("use_dict", [True, False])
def test_incremental_column_hint_cursor_is_not_column(use_dict: bool):
    @dlt.resource(
        incremental=incremental_instance_or_dict(
            use_dict, cursor_path="col_a|col_b", initial_value=3, last_value_func=min
        )
    )
    def some_data():
        yield [{"col_a": i, "foo": i + 2, "col_b": i + 1, "bar": i + 3} for i in range(10)]

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id())

    pipeline.extract(some_data())

    table_schema = pipeline.default_schema.tables["some_data"]

    for col in table_schema["columns"].values():
        assert "incremental" not in col


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("last_value_func", [min, max])
@pytest.mark.parametrize("row_order", [True, False])
@pytest.mark.parametrize("range_start", ["open", "closed"])
def test_start_range(
    item_type: TestDataItemFormat,
    last_value_func: Any,
    row_order: bool,
    range_start: TIncrementalRange,
) -> None:
    data_range: Iterable[int] = range(1, 12)
    if last_value_func == max:
        initial_value = 5
        if range_start == "open":
            # Only items higher than initial extracted
            expected_items = list(range(6, 12))
        else:
            expected_items = list(range(5, 12))
        order_dir: TSortOrder = "asc"
    elif last_value_func == min:
        data_range = reversed(data_range)  # type: ignore[call-overload]
        initial_value = 5
        if range_start == "open":
            # Only items lower than initial extracted
            expected_items = list(reversed(range(1, 5)))
        else:
            expected_items = list(reversed(range(1, 6)))
        order_dir = "desc"

    @dlt.resource
    def some_data(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at",
            initial_value=initial_value,
            range_start=range_start,
            last_value_func=last_value_func,
            row_order="asc" if row_order else None,
        ),
    ) -> Any:
        data = [{"updated_at": i} for i in data_range]
        yield data_to_item_format(item_type, data)

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    pipeline.run(some_data())

    items = [
        row[0]
        for row in pipeline.dataset()
        .some_data.order_by("updated_at", order_dir)
        .select("updated_at")
        .fetchall()
    ]
    assert items == expected_items


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("last_value_func", [min, max])
@pytest.mark.parametrize("row_order", [True, False])
@pytest.mark.parametrize("range_start", ["open", "closed"])
def test_start_range_monotonic(
    item_type: TestDataItemFormat,
    last_value_func: Any,
    row_order: bool,
    range_start: TIncrementalRange,
) -> None:
    data_range: Iterable[int] = [0, 0, 1, 1, 1, 1, 2, 2]
    if last_value_func == max:
        initial_value = 0
        if range_start == "open":
            # all equal items must be included
            expected_items: Iterable[int] = [1, 1, 1, 1, 2, 2]
        else:
            expected_items = data_range
        order_dir: TSortOrder = "asc"
    elif last_value_func == min:
        data_range = list(reversed(data_range))  # type: ignore[call-overload]
        initial_value = 2
        if range_start == "open":
            expected_items = [1, 1, 1, 1, 0, 0]
        else:
            expected_items = data_range
        order_dir = "desc"

    @dlt.resource
    def some_data(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at",
            initial_value=initial_value,
            range_start=range_start,
            last_value_func=last_value_func,
            row_order="asc" if row_order else None,
        ),
    ) -> Any:
        data = [{"updated_at": i} for i in data_range]
        yield data_to_item_format(item_type, data)

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    pipeline.run(some_data())

    items = [
        row[0]
        for row in pipeline.dataset()
        .some_data.order_by("updated_at", order_dir)
        .select("updated_at")
        .fetchall()
    ]
    assert items == expected_items


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("last_value_func", [min, max])
@pytest.mark.parametrize("row_order", [True, False])
def test_start_range_equal_values(
    item_type: TestDataItemFormat, last_value_func: Any, row_order: bool
) -> None:
    data_range: Iterable[int] = [1, 1, 1, 1]
    if last_value_func == max:
        initial_value = 1
    elif last_value_func == min:
        initial_value = 1

    @dlt.resource
    def some_data(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at",
            initial_value=initial_value,
            range_start="open",
            last_value_func=last_value_func,
            row_order="asc" if row_order else None,
        ),
    ) -> Any:
        data = [{"updated_at": i} for i in data_range]
        yield data_to_item_format(item_type, data)

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    pipeline.run(some_data())
    # no rows loaded
    assert "some_data" not in pipeline.last_trace.last_normalize_info.row_counts


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_start_range_open_no_deduplication(item_type: TestDataItemFormat) -> None:
    @dlt.source
    def dummy():
        @dlt.resource
        def some_data(
            updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
                "updated_at",
                range_start="open",
            )
        ):
            yield [{"updated_at": i} for i in range(3)]

        yield some_data

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id())
    pipeline.extract(dummy())

    state = pipeline.state["sources"]["dummy"]["resources"]["some_data"]["incremental"][
        "updated_at"
    ]

    # No unique values should be computed
    assert state["unique_hashes"] == []


def test_primary_key_disables_deduplication() -> None:
    incremental = bind_state(dlt.sources.incremental[int]("updated_at"), None)
    assert incremental._get_transform({}).boundary_deduplication is True
    incremental.set_deduplication_key((), False)
    assert incremental._get_transform({}).boundary_deduplication is False


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("last_value_func", [min, max])
@pytest.mark.parametrize("row_order", [True, False])
@pytest.mark.parametrize("range_end", ["open", "closed"])
def test_end_range(
    item_type: TestDataItemFormat,
    last_value_func: Any,
    row_order: bool,
    range_end: TIncrementalRange,
) -> None:
    values = [5, 10]
    if last_value_func == max:
        order_dir: TSortOrder = "asc"
        if range_end == "open":
            expected_items = list(range(5, 10))
        else:
            expected_items = list(range(5, 11))
    elif last_value_func == min:
        values = list(reversed(values))
        if range_end == "open":
            expected_items = list(range(10, 5, -1))
        else:
            expected_items = list(range(10, 4, -1))
        # expected_items = list(reversed(expected_items))
        order_dir = "desc"

    @dlt.resource
    def some_data(
        updated_at: dlt.sources.incremental[int] = dlt.sources.incremental(
            "updated_at",
            initial_value=values[0],
            end_value=values[1],
            range_end=range_end,
            last_value_func=last_value_func,
            row_order="asc" if row_order else None,
        ),
    ) -> Any:
        data = [{"updated_at": i} for i in range(1, 12)]
        yield data_to_item_format(item_type, data)

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    pipeline.run(some_data())

    items = [
        row[0]
        for row in pipeline.dataset()
        .some_data.order_by("updated_at", order_dir)
        .select("updated_at")
        .fetchall()
    ]
    assert items == expected_items


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
@pytest.mark.parametrize("last_value_func", [min, max])
@pytest.mark.parametrize("row_order", [True, False])
@pytest.mark.parametrize("range_end", ["open", "closed"])
def test_end_range_monotonic(
    item_type: TestDataItemFormat,
    last_value_func: Any,
    row_order: bool,
    range_end: TIncrementalRange,
) -> None:
    values = [0.0, 2.0]
    # insert 2.1 to simulate unordered source
    data_range: Iterable[float] = [0.0, 0.0, 1.0, 1.0, 2.1, 1.5, 1.5, 2.0, 2.0]
    # random.shuffle(data_range)
    if last_value_func == max:
        order_dir: TSortOrder = "asc"
        if range_end == "open":
            expected_items = [0.0, 0.0, 1.0, 1.0, 1.5, 1.5]
        else:
            expected_items = sorted(data_range)[:-1]
    elif last_value_func == min:
        values = list(reversed(values))
        if range_end == "open":
            expected_items = [2.0, 2.0, 1.5, 1.5, 1.0, 1.0]
        else:
            expected_items = list(reversed(sorted(data_range)[:-1]))
        order_dir = "desc"

    @dlt.resource
    def some_data(
        updated_at: dlt.sources.incremental[float] = dlt.sources.incremental(
            "updated_at",
            initial_value=values[0],
            end_value=values[1],
            range_end=range_end,
            last_value_func=last_value_func,
            row_order="asc" if row_order else None,
        ),
    ) -> Any:
        range_ = data_range
        # order source when needed
        if row_order:
            range_ = sorted(range_, reverse=last_value_func == min)
        # yield item by item
        for i in range_:
            data = {"updated_at": i}
            yield data_to_item_format(item_type, [data])

    pipeline = dlt.pipeline(pipeline_name="p" + uniq_id(), destination="duckdb")
    pipeline.run(some_data())

    items = [
        row[0]
        for row in pipeline.dataset()
        .some_data.order_by("updated_at", order_dir)
        .select("updated_at")
        .fetchall()
    ]
    assert items == expected_items


@pytest.mark.parametrize("item_type", ALL_TEST_DATA_ITEM_FORMATS)
def test_incremental_forwards_empty_lists(item_type: TestDataItemFormat) -> None:
    """Empty lists pass so hints-only items and materialized tables reach the extractor. Items
    with all rows filtered out are consumed."""
    incr = bind_state(dlt.sources.incremental[int]("v", initial_value=10), 10)
    empty: List[Any] = []
    assert incr(empty) is empty
    materialized = dlt.mark.materialize_table_schema()
    assert incr(materialized) is materialized

    # all rows are below the start value
    filtered = data_to_item_format(item_type, [{"v": 1}, {"v": 2}])
    assert incr(filtered if item_type == "object" else filtered[0]) is None


@pytest.mark.parametrize("offset_by_last_value", [True, False])
def test_incremental_and_limit(offset_by_last_value: bool):
    resource_called = 0

    # here we check incremental and limit when incremental once when last value cannot be used
    # to offset the source, and once when it can.

    @dlt.resource(
        table_name="items",
    )
    def resource(
        incremental=dlt.sources.incremental(cursor_path="id", initial_value=-1, row_order="asc")
    ):
        range_iterator = (
            range(incremental.start_value + 1, 1000) if offset_by_last_value else range(1000)
        )
        for i in range_iterator:
            nonlocal resource_called
            resource_called += 1
            yield {
                "id": i,
                "value": str(i),
            }

    resource.add_limit(10)

    p = dlt.pipeline(pipeline_name="incremental_limit", destination="duckdb", dev_mode=True)

    p.run(resource())

    # check we have the right number of items
    assert len(p.dataset().items.df()) == 10
    assert resource_called == 10
    # check that we have items 0-9
    assert p.dataset().items.df().id.tolist() == list(range(10))

    # run the next ten
    p.run(resource())

    # check we have the right number of items
    assert len(p.dataset().items.df()) == 20
    assert resource_called == 20 if offset_by_last_value else 30
    # check that we have items 0-19
    assert p.dataset().items.df().id.tolist() == list(range(20))

    # run the next batch
    p.run(resource())

    # check we have the right number of items
    assert len(p.dataset().items.df()) == 30
    assert resource_called == 30 if offset_by_last_value else 60
    # check that we have items 0-29
    assert p.dataset().items.df().id.tolist() == list(range(30))


@pytest.mark.parametrize("item_mode", ["async", "deferred"])
def test_incremental_and_limit_items_in_flight(item_mode: str) -> None:
    """Items still resolving in the pool when the limit is reached do not advance the cursor"""

    @dlt.resource(table_name="items")
    def resource(cursor=dlt.sources.incremental("id", initial_value=-1)):
        for n in range(20):
            i = cursor.start_value + 1 + n
            # later items resolve later so the limit is reached on the lowest ids
            delay = 0.05 + n * 0.01
            if item_mode == "async":

                async def _get_async(i: int = i, delay: float = delay) -> TDataItem:
                    await asyncio.sleep(delay)
                    return {"id": i}

                yield _get_async()
            else:

                @dlt.defer
                def _get_deferred(i: int = i, delay: float = delay) -> TDataItem:
                    sleep(delay)
                    return {"id": i}

                yield _get_deferred()

    p = dlt.pipeline(
        pipeline_name="incremental_limit_" + uniq_id(), destination="duckdb", dev_mode=True
    )
    for _ in range(2):
        p.run(resource().add_limit(5))
        loaded = sorted(row[0] for row in p.dataset().items.select("id").fetchall())
        state = p.state["sources"][p.default_schema_name]["resources"]["resource"]["incremental"][
            "id"
        ]
        assert state["last_value"] == max(loaded)
    assert loaded == list(range(10))


def test_incremental_and_limit_zero() -> None:
    @dlt.resource
    def resource(cursor=dlt.sources.incremental("id", initial_value=-1)):
        yield from ({"id": i} for i in range(cursor.start_value + 1, 10))

    p = dlt.pipeline(pipeline_name="incremental_limit_" + uniq_id())
    p.extract(resource().add_limit(0))
    state = p.state["sources"][p.default_schema_name]["resources"]["resource"]["incremental"]["id"]
    assert state["last_value"] == -1


def test_custom_metrics_in_incremental() -> None:
    """Ensure that custom metrics from the incremental transform are correctly
    collected along with the custom metrics from the resource itself"""

    @dlt.resource(
        table_name="items",
    )
    def resource_with_metrics(
        items: TDataItems,
        as_batch: bool,
    ):
        custom_metrics = dlt.current.resource_metrics()
        custom_metrics["from_resource"] = "hey"
        if as_batch:
            yield items
        else:
            yield from items

    p = dlt.pipeline(
        pipeline_name="p" + uniq_id(),
        destination="duckdb",
    )

    def _assert_custom_metrics(
        load_id: str,
        unfiltered_items_count: int,
        unfiltered_batches_count: int,
        initial_unique_hashes_count: int,
        final_unique_hashes_count: int,
        last_normalized_count: int,
    ) -> None:
        resource_metrics = p.last_trace.last_extract_info.metrics[load_id][0]["resource_metrics"][
            "resource_with_metrics"
        ]
        assert resource_metrics.custom_metrics["from_resource"] == "hey"
        inc = resource_metrics.custom_metrics["incremental"][0]
        assert inc["unfiltered_items_count"] == unfiltered_items_count
        assert inc["unfiltered_batches_count"] == unfiltered_batches_count
        # NOTE: initial_unique_hashes_count is always last value in pipeline state,
        # so it persists across different incremental instances
        assert inc["initial_unique_hashes_count"] == initial_unique_hashes_count
        assert inc["final_unique_hashes_count"] == final_unique_hashes_count
        assert p.last_trace.last_normalize_info.row_counts.get("items") == last_normalized_count

    def _run_with_items(items: TDataItems, as_batch: bool) -> str:
        load_info = p.run(resource_with_metrics(items=items, as_batch=as_batch))
        return load_info.loads_ids[0]

    # 1. run with a single new item as a single batch
    resource_with_metrics.apply_hints(
        incremental=dlt.sources.incremental(cursor_path="id", initial_value=-1)
    )
    load_id = _run_with_items({"id": 1, "value": "1"}, True)
    _assert_custom_metrics(load_id, 1, 1, 0, 1, 1)

    # 2. run with two new items as a single batch
    load_id = _run_with_items([{"id": 2, "value": "2"}, {"id": 3, "value": "3"}], True)
    _assert_custom_metrics(load_id, 3, 2, 1, 1, 2)

    # 3. run with one old and one new item each as batch
    load_id = _run_with_items([{"id": 3, "value": "3"}, {"id": 4, "value": "4"}], False)
    _assert_custom_metrics(load_id, 5, 4, 1, 1, 1)

    # 4. run with duplicate cursor field values, but different hashes, as a single batch
    load_id = _run_with_items(
        [{"id": 5, "value": "5.1"}, {"id": 5, "value": "5.2"}, {"id": 5, "value": "5.3"}], True
    )
    _assert_custom_metrics(load_id, 8, 5, 1, 3, 3)

    # 5. reset incremental with no boundary deduplication (primary_key=()) and run with the same values
    # from previous run, should be loaded as a single batch with 3 items
    resource_with_metrics.apply_hints(
        incremental=dlt.sources.incremental(cursor_path="id", initial_value=-1, primary_key=())
    )
    load_id = _run_with_items(
        [{"id": 5, "value": "5.1"}, {"id": 5, "value": "5.2"}, {"id": 5, "value": "5.3"}], True
    )
    _assert_custom_metrics(load_id, 3, 1, 0, 0, 3)

    # 6. run with one old and one new item as a single batch (still no boundary deduplication)
    # should be loaded as a single batch with 2 items
    load_id = _run_with_items([{"id": 5, "value": "5.1"}, {"id": 6, "value": "6.1"}], True)
    _assert_custom_metrics(load_id, 5, 2, 0, 0, 2)

    # 7. enable boundary deduplication and run with one old and one new item as a single batch
    # should be loaded as a single batch with 2 items
    resource_with_metrics.incremental.primary_key = "id"
    load_id = _run_with_items([{"id": 6, "value": "6.1"}, {"id": 7, "value": "7"}], True)
    _assert_custom_metrics(load_id, 7, 3, 0, 1, 2)

    # 8. run with one old and one new item each as batch
    # only the new item should be loaded
    load_id = _run_with_items([{"id": 7, "value": "7"}, {"id": 8, "value": "8"}], False)
    _assert_custom_metrics(load_id, 9, 5, 1, 1, 1)

    # 9. run with None items and one new item as single batch
    # None items should increment unfiltered_items_count
    load_id = _run_with_items([None, None, {"id": 9, "value": "9"}], True)
    _assert_custom_metrics(load_id, 12, 6, 1, 1, 1)


def test_incremental_hints_in_extract_trace() -> None:
    """Verify that incremental configuration is correctly stored in extract
    trace hints for first run, subsequent run, run with end_value, and
    resource refresh run."""
    call_no = 0

    @dlt.resource(table_name="items", primary_key="id")
    def some_data(
        updated_at=dlt.sources.incremental("updated_at", initial_value=1),
    ):
        nonlocal call_no
        call_no += 1
        yield [
            {"id": call_no * 10 + 1, "updated_at": call_no * 10 + 2},
            {"id": call_no * 10 + 2, "updated_at": call_no * 10 + 3},
        ]

    # yields static data so all items get filtered on second run
    @dlt.resource(table_name="items", primary_key="id")
    def static_data(
        updated_at=dlt.sources.incremental("updated_at", initial_value=1),
    ):
        yield [{"id": 1, "updated_at": 2}, {"id": 2, "updated_at": 3}]

    p = dlt.pipeline(pipeline_name="p_hints_" + uniq_id(), destination="duckdb")

    def _get_incremental_hint(resource_name: str = "some_data") -> Dict[str, Any]:
        extract_info = p.last_trace.last_extract_info
        load_id = list(extract_info.metrics.keys())[0]
        return extract_info.metrics[load_id][0]["hints"][resource_name]["incremental"]

    # 1. first run: initial_value=1, no end_value, no prior state
    p.run(some_data)
    inc_hint = _get_incremental_hint()
    assert inc_hint["cursor_path"] == "updated_at"
    assert inc_hint["initial_value"] == 1
    assert inc_hint["end_value"] is None
    assert inc_hint["range_start"] == "closed"
    assert inc_hint["range_end"] == "open"
    assert inc_hint["lag"] is None
    assert inc_hint["allow_external_schedulers"] is None

    # 2. subsequent run: initial_value stays as configured (state is separate)
    p.run(some_data)
    inc_hint = _get_incremental_hint()
    assert inc_hint["cursor_path"] == "updated_at"
    assert inc_hint["initial_value"] == 1
    assert inc_hint["end_value"] is None

    # 3. run with end_value set
    some_data_with_end = some_data()
    some_data_with_end.apply_hints(
        incremental=dlt.sources.incremental("updated_at", initial_value=1, end_value=100)
    )
    p.run(some_data_with_end)
    inc_hint = _get_incremental_hint()
    assert inc_hint["cursor_path"] == "updated_at"
    assert inc_hint["initial_value"] == 1
    assert inc_hint["end_value"] == 100
    assert inc_hint["range_start"] == "closed"
    assert inc_hint["range_end"] == "open"

    # 4. resource refresh run (drop_resources resets state)
    p.run(some_data, refresh="drop_resources")
    inc_hint = _get_incremental_hint()
    assert inc_hint["cursor_path"] == "updated_at"
    assert inc_hint["initial_value"] == 1
    assert inc_hint["end_value"] is None

    # 5. no new data: all items filtered by incremental, nothing loaded
    #    but hints are still present in extract metrics
    p.run(static_data)
    assert p.last_trace.last_extract_info.metrics
    # second run yields same items — all filtered out
    load_info = p.run(static_data)
    assert load_info.loads_ids == []
    inc_hint = _get_incremental_hint("static_data")
    assert inc_hint["cursor_path"] == "updated_at"
    assert inc_hint["initial_value"] == 1
    assert inc_hint["end_value"] is None
    # resource is still recorded in metrics (items_count=0) when filter excludes everything
    extract_info = p.last_trace.last_extract_info
    load_id = list(extract_info.metrics.keys())[0]
    resource_metrics = extract_info.metrics[load_id][0]["resource_metrics"]
    assert "static_data" in resource_metrics
    assert resource_metrics["static_data"].items_count == 0


def test_decorator_incremental_fallback_none_default() -> None:
    """@dlt.resource(incremental=...) used as fallback when param default is None."""

    @dlt.resource(
        incremental=dlt.sources.incremental("updated_at", initial_value="2024-01-01T00:00:00Z")
    )
    def fallback_test(
        updated_at: dlt.sources.incremental[str] = None,
    ):
        yield {"updated_at": "2024-01-15T12:00:00Z", "state": updated_at.get_state()}

    r = fallback_test()
    items = list(r)

    assert len(items) == 1
    state = items[0]["state"]
    # all fields from decorator's incremental
    assert r.incremental._incremental.cursor_path == "updated_at"
    assert r.incremental._incremental.allow_external_schedulers is None
    assert state["initial_value"] == "2024-01-01T00:00:00Z"
    # type from annotation [str]
    assert r.incremental._incremental.get_incremental_value_type() is str


def test_decorator_incremental_with_default_param() -> None:
    """When param has its own Incremental default, that wins over decorator."""

    @dlt.resource(incremental=dlt.sources.incremental("updated_at", initial_value="2020-01-01"))
    def default_test(
        updated_at: dlt.sources.incremental[str] = dlt.sources.incremental(
            "updated_at", initial_value="2024-01-01"
        ),
    ):
        yield {"updated_at": "2024-06-15", "state": updated_at.get_state()}

    r = default_test()
    items = list(r)

    assert len(items) == 1
    state = items[0]["state"]
    # param default wins: initial_value from param, not decorator
    assert state["initial_value"] == "2024-01-01"
    # allow_external_schedulers from param default (None implicit), not decorator
    assert r.incremental._incremental.allow_external_schedulers is None


def test_decorator_incremental_config_value_resolves_independently() -> None:
    """dlt.config.value default resolves from config, decorator not consulted."""

    @dlt.resource(incremental=dlt.sources.incremental("updated_at"))
    def config_test(
        updated_at: dlt.sources.incremental[str] = dlt.config.value,
    ):
        yield {"updated_at": "2024-06-15", "state": updated_at.get_state()}

    os.environ["UPDATED_AT__CURSOR_PATH"] = "updated_at"
    os.environ["UPDATED_AT__INITIAL_VALUE"] = "2024-01-01"
    try:
        r = config_test()
        items = list(r)
    finally:
        del os.environ["UPDATED_AT__CURSOR_PATH"]
        del os.environ["UPDATED_AT__INITIAL_VALUE"]

    assert len(items) == 1
    state = items[0]["state"]
    # config provides cursor_path and initial_value
    assert r.incremental._incremental.cursor_path == "updated_at"
    assert state["initial_value"] == "2024-01-01"
    # config did NOT provide allow_external_schedulers — default None
    assert r.incremental._incremental.allow_external_schedulers is None


def test_decorator_incremental_type_from_annotation() -> None:
    """Cursor type comes from annotation even when decorator's incremental is untyped."""

    @dlt.resource(incremental=dlt.sources.incremental("updated_at"))
    def typed_test(
        updated_at: dlt.sources.incremental[int] = None,
    ):
        yield {"updated_at": 42}

    r = typed_test()
    list(r)
    # type from annotation [int], not from decorator (Any)
    assert r.incremental._incremental.get_incremental_value_type() is int


def test_decorator_incremental_type_from_explicit_arg() -> None:
    """Explicit arg's type wins over annotation."""

    @dlt.resource(incremental=dlt.sources.incremental("updated_at"))
    def explicit_test(
        updated_at: dlt.sources.incremental[int] = None,
    ):
        yield {"updated_at": 1.5}

    r = explicit_test(updated_at=dlt.sources.incremental[float]("updated_at"))  # type: ignore[arg-type]
    list(r)
    # explicit arg's [float] wins over annotation [int]
    assert r.incremental._incremental.get_incremental_value_type() is float


def test_decorator_incremental_type_from_typed_default() -> None:
    """Typed param default wins over untyped decorator incremental."""

    @dlt.resource(incremental=dlt.sources.incremental("updated_at"))
    def default_typed_test(
        updated_at=dlt.sources.incremental[str]("updated_at"),  # noqa: B008
    ):
        yield {"updated_at": "2024-01-01"}

    r = default_typed_test()
    list(r)
    # type from typed default [str]
    assert r.incremental._incremental.get_incremental_value_type() is str


@pytest.mark.parametrize("cursor_type", [datetime, pendulum.DateTime])
@pytest.mark.parametrize("tz", [None, timezone.utc, ZoneInfo("Europe/Berlin")])
@pytest.mark.parametrize("fold", [0, 1])
def test_public_datetime_cursor_values(
    cursor_type: type[datetime], tz: Optional[tzinfo], fold: int
) -> None:
    value: Any = datetime(2024, 10, 27, 2, 30, 0, 123456, tzinfo=tz, fold=fold)
    incr = bind_state(
        (
            Incremental[pendulum.DateTime]
            if cursor_type is pendulum.DateTime
            else Incremental[datetime]
        )("ts", value),
        value,
    )

    def assert_public(actual: Any) -> None:
        assert type(actual) is cursor_type
        assert actual.isoformat() == value.isoformat()
        assert actual.fold == fold
        assert actual.utcoffset() == value.utcoffset()
        if tz is not None:
            assert actual.timestamp() == value.timestamp()

    assert_public(incr.start_value)
    assert_public(incr.last_value)
    for use_lag in (False, True):
        assert_public(incr.get_current_range(use_lag)[0])
    assert type(incr._start_value) is datetime
    assert type(incr._get_last_value()) is datetime
    assert type(incr._make_or_get_transformer(ArrowIncremental).start_value) is datetime

    clone = incr.with_cursor("other_ts")
    clone.advance(value)
    assert_public(clone.last_value)
    assert_public(clone.get_current_range()[1])
    assert type(clone._cached_state["last_value"]) is datetime

    bounded = (
        Incremental[pendulum.DateTime]
        if cursor_type is pendulum.DateTime
        else Incremental[datetime]
    )("ts", value, end_value=value)
    assert bounded.initial_value is value
    assert bounded.end_value is value
    for actual in bounded.get_current_range():
        assert_public(actual)


@pytest.mark.parametrize(
    "value",
    [
        date(2024, 1, 1),
        pendulum.date(2024, 1, 1),
        time(12, 30),
        pendulum.time(12, 30),
        42,
        "2024-01-01",
        None,
    ],
)
def test_public_other_cursor_types_unchanged(value: Any) -> None:
    incr = bind_state(Incremental("v", value), value)
    assert incr.start_value is value
    assert incr.last_value is value
    incr.advance(value)
    for actual in incr.get_current_range():
        if actual is not None:
            assert actual is value


@pytest.mark.parametrize("cursor_type", [datetime, pendulum.DateTime])
@pytest.mark.parametrize("explicit_type", [False, True])
def test_public_datetime_cursor_after_state_reload(
    seeded_pipeline: dlt.Pipeline, cursor_type: type[datetime], explicit_type: bool
) -> None:
    initial: Any = cursor_type(2024, 1, 1, tzinfo=timezone.utc)
    configured = (
        (
            Incremental[pendulum.DateTime]
            if cursor_type is pendulum.DateTime
            else Incremental[datetime]
        )("ts", initial)
        if explicit_type
        else Incremental("ts", initial)
    )
    seen: List[str] = []

    @dlt.resource
    def events(cursor=configured):
        assert type(cursor.start_value) is cursor_type
        assert type(cursor.last_value) is cursor_type
        if seen:
            assert type(cursor._get_last_value()) is datetime
        format_spec = "YYYY-MM-DD" if cursor_type is pendulum.DateTime else "%Y-%m-%d"
        seen.append(format(cursor.start_value, format_spec))
        yield {"ts": datetime(2024, 1, 2 + len(seen) - 1, tzinfo=timezone.utc)}
        assert type(cursor.last_value) is cursor_type
        assert type(cursor._current_last_value) is datetime

    seeded_pipeline.extract(events())
    seeded_pipeline.extract(events())
    assert seen == ["2024-01-01", "2024-01-02"]


@pytest.mark.parametrize("cursor_type", [datetime, pendulum.DateTime])
@pytest.mark.parametrize("use_lag", [False, True])
def test_public_lagged_datetime_range(cursor_type: type[datetime], use_lag: bool) -> None:
    initial: Any = datetime(2024, 10, 26, tzinfo=ZoneInfo("Europe/Berlin"))
    last = datetime(2024, 10, 27, 2, 30, tzinfo=initial.tzinfo, fold=1)
    incr = bind_state(
        (
            Incremental[pendulum.DateTime]
            if cursor_type is pendulum.DateTime
            else Incremental[datetime]
        )("ts", initial, lag=3600),
        last,
        start_value=last,
    )
    start, end = incr.get_current_range(apply_lag=use_lag)
    assert type(start) is cursor_type
    assert start.timestamp() == last.timestamp() - (3600 if use_lag else 0)
    assert start.fold == (0 if use_lag else 1)
    assert end is None
    assert type(incr._start_value) is datetime
    assert type(incr._cached_state["last_value"]) is datetime
