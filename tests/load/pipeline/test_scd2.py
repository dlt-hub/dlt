# timezone is removed from all datetime objects in these tests to simplify comparison

import os
from unittest import mock
import pytest
from typing import List, Dict, Any, Optional, Tuple
from datetime import date, datetime, timezone  # noqa: I251
from contextlib import nullcontext as does_not_raise
from zoneinfo import ZoneInfo

import dlt
from dlt.common.configuration.container import Container
from dlt.common.configuration.specs.timezone_context import TimezoneContext
from dlt.common.typing import TAnyDateTime, TColumnNames, TLoaderFileFormat
from dlt.common.pendulum import pendulum
from dlt.common.data_types.typing import TDataType
from dlt.common.schema.typing import DEFAULT_VALIDITY_COLUMN_NAMES, TScd2RowVersionType
from dlt.common.schema.utils import create_parent_child_reference
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.normalizers.naming.snake_case import NamingConvention as SnakeCaseNamingConvention
from dlt.common.time import ensure_datetime, ensure_datetime_in_tz, ensure_pendulum_datetime
from dlt.extract.resource import DltResource

from tests.cases import arrow_table_all_data_types
from tests.load.pipeline.merge_utils import (
    FROM,
    TO,
    get_load_package_created_at,
    get_rows,
    get_table,
)
from tests.load.pipeline.utils import LOCAL_DESTINATIONS
from tests.load.utils import (
    destinations_configs,
    DestinationTestConfiguration,
)
from tests.pipeline.utils import (
    ModelResource,
    load_tables_to_dicts,
    assert_load_info,
    load_table_counts,
    assert_records_as_set,
)

from tests.utils import TPythonTableFormat


@pytest.mark.essential
@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize(
    "validity_column_names",
    [None, ["from", "to"], ["ValidFrom", "ValidTo"]],
    ids=lambda x: x[0] + "-" + x[1] if isinstance(x, list) else x,
)
def test_core_functionality(
    destination_config: DestinationTestConfiguration,
    validity_column_names: List[str],
) -> None:
    if validity_column_names is not None and destination_config.destination_type != "postgres":
        pytest.skip("test `validity_column_names` configuration only for `postgres`")
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        table_name="dim_test",
        write_disposition={
            "disposition": "merge",
            "strategy": "scd2",
            "validity_column_names": validity_column_names,
        },
    )
    def r(data):
        yield data

    # get validity column names
    from_, to = (
        DEFAULT_VALIDITY_COLUMN_NAMES
        if validity_column_names is None
        else map(SnakeCaseNamingConvention().normalize_identifier, validity_column_names)
    )

    # load 1 — initial load
    dim_snap = [
        {"nk": 1, "c1": "foo", "c2": {"nc1": "foo"}},
        {"nk": 2, "c1": "bar", "c2": {"nc1": "bar"}},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    # assert x-hints
    table = p.default_schema.get_table("dim_test")
    assert table["x-merge-strategy"] == "scd2"  # type: ignore[typeddict-item]
    assert table["columns"][from_]["x-valid-from"]  # type: ignore[typeddict-item]
    assert table["columns"][to]["x-valid-to"]  # type: ignore[typeddict-item]
    assert table["columns"]["_dlt_id"]["x-row-version"]  # type: ignore[typeddict-item]
    # root table _dlt_id is not unique with `scd2` merge strategy
    assert not table["columns"]["_dlt_id"]["unique"]

    # assert load results
    # NOTE: we are also testing deterministic dlt ids. they should NEVER change or
    #  we are going to break user's loaded data. so don't fix the test fix the code if that happens
    ts_1 = get_load_package_created_at(p, info)
    assert_load_info(info)
    assert get_table(p, "dim_test", "c2__nc1", ts_columns=[from_, to], include_dlt_id=True) == [
        {
            from_: ts_1,
            to: None,
            "nk": 2,
            "c1": "bar",
            "c2__nc1": "bar",
            "_dlt_id": "S41QIpRa9Fwh0w",
        },
        {
            from_: ts_1,
            to: None,
            "nk": 1,
            "c1": "foo",
            "c2__nc1": "foo",
            "_dlt_id": "OTPbGyxWlJzmpA",
        },
    ]

    # load 2 — update a record
    # NOTE: key
    dim_snap = [
        {"nk": 1, "c1": "foo", "c2": {"nc1": "foo_🚀updated"}},
        {"nk": 2, "c1": "bar", "c2": {"nc1": "bar"}},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    ts_2 = get_load_package_created_at(p, info)
    assert_load_info(info)
    assert get_table(p, "dim_test", "c2__nc1", ts_columns=[from_, to], include_dlt_id=True) == [
        {
            from_: ts_1,
            to: None,
            "nk": 2,
            "c1": "bar",
            "c2__nc1": "bar",
            "_dlt_id": "S41QIpRa9Fwh0w",
        },
        {
            from_: ts_1,
            to: ts_2,
            "nk": 1,
            "c1": "foo",
            "c2__nc1": "foo",
            "_dlt_id": "OTPbGyxWlJzmpA",
        },
        {
            from_: ts_2,
            to: None,
            "nk": 1,
            "c1": "foo",
            "c2__nc1": "foo_🚀updated",
            "_dlt_id": "Z/zzrOzuLRhhWw",
        },
    ]

    # load 3 — delete a record
    dim_snap = [
        {"nk": 1, "c1": "foo", "c2": {"nc1": "foo_🚀updated"}},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    ts_3 = get_load_package_created_at(p, info)
    assert_load_info(info)
    assert get_table(p, "dim_test", "c2__nc1", ts_columns=[from_, to]) == [
        {from_: ts_1, to: ts_3, "nk": 2, "c1": "bar", "c2__nc1": "bar"},
        {from_: ts_1, to: ts_2, "nk": 1, "c1": "foo", "c2__nc1": "foo"},
        {
            from_: ts_2,
            to: None,
            "nk": 1,
            "c1": "foo",
            "c2__nc1": "foo_🚀updated",
        },
    ]

    # load 4 — insert a record
    dim_snap = [
        {"nk": 1, "c1": "foo", "c2": {"nc1": "foo_🚀updated"}},
        {"nk": 3, "c1": "baz", "c2": {"nc1": "baz"}},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    ts_4 = get_load_package_created_at(p, info)
    assert_load_info(info)
    assert get_table(p, "dim_test", "c2__nc1", ts_columns=[from_, to]) == [
        {from_: ts_1, to: ts_3, "nk": 2, "c1": "bar", "c2__nc1": "bar"},
        {
            from_: ts_4,
            to: None,
            "nk": 3,
            "c1": "baz",
            "c2__nc1": "baz",
        },
        {from_: ts_1, to: ts_2, "nk": 1, "c1": "foo", "c2__nc1": "foo"},
        {
            from_: ts_2,
            to: None,
            "nk": 1,
            "c1": "foo",
            "c2__nc1": "foo_🚀updated",
        },
    ]


@pytest.mark.essential
@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize("simple", [True, False])
def test_child_table(destination_config: DestinationTestConfiguration, simple: bool) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        table_name="dim_test", write_disposition={"disposition": "merge", "strategy": "scd2"}
    )
    def r(data):
        yield data

    # load 1 — initial load
    dim_snap: List[Dict[str, Any]] = [
        {"nk": 1, "c1": "foo", "c2": [1] if simple else [{"cc1": 1}]},
        {"nk": 2, "c1": "bar", "c2": [2, 3] if simple else [{"cc1": 2}, {"cc1": 3}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    ts_1 = get_load_package_created_at(p, info)
    assert_load_info(info)
    assert get_table(p, "dim_test", "c1", ts_columns=[FROM, TO]) == [
        {FROM: ts_1, TO: None, "nk": 2, "c1": "bar"},
        {FROM: ts_1, TO: None, "nk": 1, "c1": "foo"},
    ]
    cname = "value" if simple else "cc1"
    # _dlt_id for child table are deterministic, and must stay the same forever
    # or you will break user data
    print(get_table(p, "dim_test__c2", cname, include_dlt_id=True))
    assert get_table(p, "dim_test__c2", cname, include_dlt_id=True) == [
        {
            "_dlt_id": "DVp8ashfqPeSOA" if simple else "sjy4J8zAS+i32w",
            cname: 1,
        },
        {
            "_dlt_id": "fnGe0kXmwR/ncw" if simple else "+WoC2dwHIVolng",
            cname: 2,
        },
        {
            "_dlt_id": "HScKaAcv1HMq3Q" if simple else "P60aqq9jQtVwRQ",
            cname: 3,
        },
    ]

    # load 2 — update a record — change not in nested column
    dim_snap = [
        {"nk": 1, "c1": "foo_updated", "c2": [1] if simple else [{"cc1": 1}]},
        {"nk": 2, "c1": "bar", "c2": [2, 3] if simple else [{"cc1": 2}, {"cc1": 3}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    ts_2 = get_load_package_created_at(p, info)
    assert_load_info(info)
    assert get_table(p, "dim_test", "c1", ts_columns=[FROM, TO]) == [
        {FROM: ts_1, TO: None, "nk": 2, "c1": "bar"},
        {FROM: ts_1, TO: ts_2, "nk": 1, "c1": "foo"},  # updated
        {FROM: ts_2, TO: None, "nk": 1, "c1": "foo_updated"},  # new
    ]
    assert_records_as_set(
        get_table(p, "dim_test__c2"),
        [
            {cname: 1},
            {cname: 1},  # new
            {cname: 2},
            {cname: 3},
        ],
    )

    # load 3 — update a record — change in nested column
    dim_snap = [
        {
            "nk": 1,
            "c1": "foo_updated",
            "c2": [1, 2] if simple else [{"cc1": 1}, {"cc1": 2}],
        },
        {"nk": 2, "c1": "bar", "c2": [2, 3] if simple else [{"cc1": 2}, {"cc1": 3}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    ts_3 = get_load_package_created_at(p, info)
    assert_load_info(info)
    assert_records_as_set(
        get_table(p, "dim_test", ts_columns=[FROM, TO]),
        [
            {FROM: ts_1, TO: None, "nk": 2, "c1": "bar"},
            {FROM: ts_1, TO: ts_2, "nk": 1, "c1": "foo"},
            {FROM: ts_2, TO: ts_3, "nk": 1, "c1": "foo_updated"},  # updated
            {FROM: ts_3, TO: None, "nk": 1, "c1": "foo_updated"},  # new
        ],
    )
    exp_3 = [
        {cname: 1},
        {cname: 1},
        {cname: 1},  # new
        {cname: 2},
        {cname: 2},  # new
        {cname: 3},
    ]
    assert_records_as_set(get_table(p, "dim_test__c2"), exp_3)

    # load 4 — delete a record
    dim_snap = [
        {"nk": 1, "c1": "foo_updated", "c2": [1, 2] if simple else [{"cc1": 1}, {"cc1": 2}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    ts_4 = get_load_package_created_at(p, info)
    assert_load_info(info)
    assert_records_as_set(
        get_table(p, "dim_test", ts_columns=[FROM, TO]),
        [
            {FROM: ts_1, TO: ts_4, "nk": 2, "c1": "bar"},  # updated
            {FROM: ts_1, TO: ts_2, "nk": 1, "c1": "foo"},
            {FROM: ts_2, TO: ts_3, "nk": 1, "c1": "foo_updated"},
            {FROM: ts_3, TO: None, "nk": 1, "c1": "foo_updated"},
        ],
    )
    assert_records_as_set(
        get_table(p, "dim_test__c2"), exp_3
    )  # deletes should not alter child tables

    # load 5 — insert a record
    dim_snap = [
        {"nk": 1, "c1": "foo_updated", "c2": [1, 2] if simple else [{"cc1": 1}, {"cc1": 2}]},
        {"nk": 3, "c1": "baz", "c2": [1, 2] if simple else [{"cc1": 1}, {"cc1": 2}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    ts_5 = get_load_package_created_at(p, info)
    assert_load_info(info)
    assert_records_as_set(
        get_table(p, "dim_test", ts_columns=[FROM, TO]),
        [
            {FROM: ts_1, TO: ts_4, "nk": 2, "c1": "bar"},
            {FROM: ts_5, TO: None, "nk": 3, "c1": "baz"},  # new
            {FROM: ts_1, TO: ts_2, "nk": 1, "c1": "foo"},
            {FROM: ts_2, TO: ts_3, "nk": 1, "c1": "foo_updated"},
            {FROM: ts_3, TO: None, "nk": 1, "c1": "foo_updated"},
        ],
    )
    assert_records_as_set(
        get_table(p, "dim_test__c2"),
        [
            {cname: 1},
            {cname: 1},
            {cname: 1},
            {cname: 1},  # new
            {cname: 2},
            {cname: 2},
            {cname: 2},  # new
            {cname: 3},
        ],
    )


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
def test_grandchild_table(destination_config: DestinationTestConfiguration) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        table_name="dim_test", write_disposition={"disposition": "merge", "strategy": "scd2"}
    )
    def r(data):
        yield data

    # load 1 — initial load
    dim_snap = [
        {"nk": 1, "c1": "foo", "c2": [{"cc1": [1]}]},
        {"nk": 2, "c1": "bar", "c2": [{"cc1": [1, 2]}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert_records_as_set(
        get_table(p, "dim_test__c2__cc1"),
        [
            {"value": 1},
            {"value": 1},
            {"value": 2},
        ],
    )

    # load 2 — update a record — change not in nested column
    dim_snap = [
        {"nk": 1, "c1": "foo_updated", "c2": [{"cc1": [1]}]},
        {"nk": 2, "c1": "bar", "c2": [{"cc1": [1, 2]}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert_records_as_set(
        (get_table(p, "dim_test__c2__cc1")),
        [
            {"value": 1},
            {"value": 1},
            {"value": 1},  # new
            {"value": 2},
        ],
    )

    # load 3 — update a record — change in nested column
    dim_snap = [
        {"nk": 1, "c1": "foo_updated", "c2": [{"cc1": [1, 2]}]},
        {"nk": 2, "c1": "bar", "c2": [{"cc1": [1, 2]}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    exp_3 = [
        {"value": 1},
        {"value": 1},
        {"value": 1},
        {"value": 1},  # new
        {"value": 2},
        {"value": 2},  # new
    ]
    assert_records_as_set(get_table(p, "dim_test__c2__cc1"), exp_3)

    # load 4 — delete a record
    dim_snap = [
        {"nk": 1, "c1": "foo_updated", "c2": [{"cc1": [1, 2]}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert_records_as_set(get_table(p, "dim_test__c2__cc1"), exp_3)

    # load 5 — insert a record
    dim_snap = [
        {"nk": 1, "c1": "foo_updated", "c2": [{"cc1": [1, 2]}]},
        {"nk": 3, "c1": "baz", "c2": [{"cc1": [1]}]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert_records_as_set(
        get_table(p, "dim_test__c2__cc1"),
        [
            {"value": 1},
            {"value": 1},
            {"value": 1},
            {"value": 1},
            {"value": 1},  # new
            {"value": 2},
            {"value": 2},
        ],
    )


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
def test_record_reinsert(destination_config: DestinationTestConfiguration) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        table_name="dim_test", write_disposition={"disposition": "merge", "strategy": "scd2"}
    )
    def r(data):
        yield data

    # load 1 — initial load
    dim_snap = [
        r1 := {"nk": 1, "c1": "foo", "c2": "foo", "child": [1]},
        r2 := {"nk": 2, "c1": "bar", "c2": "bar", "child": [2, 3]},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "dim_test")["dim_test"] == 2
    assert load_table_counts(p, "dim_test__child")["dim_test__child"] == 3
    ts_1 = get_load_package_created_at(p, info)

    # load 2 — delete natural key 1
    dim_snap = [r2]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "dim_test")["dim_test"] == 2
    assert load_table_counts(p, "dim_test__child")["dim_test__child"] == 3
    ts_2 = get_load_package_created_at(p, info)

    # load 3 — reinsert natural key 1
    dim_snap = [r1, r2]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "dim_test")["dim_test"] == 3
    assert load_table_counts(p, "dim_test__child")["dim_test__child"] == 3  # no new record
    ts_3 = get_load_package_created_at(p, info)

    # assert parent records
    r1_no_child = {k: v for k, v in r1.items() if k != "child"}
    r2_no_child = {k: v for k, v in r2.items() if k != "child"}
    expected = [
        {**{FROM: ts_1, TO: ts_2}, **r1_no_child},
        {**{FROM: ts_3, TO: None}, **r1_no_child},
        {**{FROM: ts_1, TO: None}, **r2_no_child},
    ]
    assert_records_as_set(get_table(p, "dim_test", ts_columns=[FROM, TO]), expected)

    # assert child records
    expected = [
        {"value": 1},  # links to two records in parent
        {"value": 2},
        {"value": 3},
    ]
    assert_records_as_set(get_table(p, "dim_test__child"), expected)


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True, subset=["duckdb"]),
    ids=lambda x: x.name,
)
def test_scd2_contract_discard_all_rows_retires(
    destination_config: DestinationTestConfiguration,
) -> None:
    """A `discard_row` contract that drops every row writes an empty merge job; scd2 then retires
    all open records - consistent with retiring records absent from a load (see `test_record_reinsert`).
    """
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        table_name="dim_test",
        write_disposition={"disposition": "merge", "strategy": "scd2"},
        columns={"nk": {"data_type": "bigint"}},
        schema_contract={"columns": "discard_row"},
    )
    def r(with_new_column: bool):
        # a new column makes `discard_row` drop the row; without it the row is loaded
        rows = [{"nk": 1}, {"nk": 2}]
        yield [{**row, "x": 1} for row in rows] if with_new_column else rows

    # load 1: rows are loaded as two open records
    info = p.run(r(False), **destination_config.run_kwargs)
    assert_load_info(info)
    ts_1 = get_load_package_created_at(p, info)

    # load 2: every row is dropped by the contract -> empty merge job retires all open records
    info = p.run(r(True), **destination_config.run_kwargs)
    assert_load_info(info)
    assert p.last_trace.last_normalize_info.row_counts["dim_test"] == 0
    # the contract blocked the new column
    assert "x" not in p.default_schema.get_table("dim_test")["columns"]
    ts_2 = get_load_package_created_at(p, info)

    # history is kept (2 rows) but nothing remains open - all retired at load 2
    assert_records_as_set(
        get_table(p, "dim_test", ts_columns=[FROM, TO]),
        [{FROM: ts_1, TO: ts_2, "nk": 1}, {FROM: ts_1, TO: ts_2, "nk": 2}],
    )


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["duckdb"]),
    ids=lambda x: x.name,
)
def test_validity_column_name_conflict(destination_config: DestinationTestConfiguration) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        table_name="dim_test",
        write_disposition={
            "disposition": "merge",
            "strategy": "scd2",
            "validity_column_names": ["from", "to"],
        },
    )
    def r(data):
        yield data

    # a schema check against an items got dropped because it was very costly and done on each row
    dim_snap = {"nk": 1, "foo": 1, "from": "X"}  # conflict on "from" column
    p.run(r(dim_snap), **destination_config.run_kwargs)
    dim_snap = {"nk": 1, "foo": 1, "to": 1}  # conflict on "to" column
    p.run(r(dim_snap), **destination_config.run_kwargs)

    # instead the variant columns got generated
    dim_test_table = p.default_schema.tables["dim_test"]
    assert "from__v_text" in dim_test_table["columns"]

    # but `to` column was coerced and then overwritten, this is the cost of dropping the check


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["postgres"]),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize(
    "active_record_timestamp",
    [
        date(9999, 12, 31),
        datetime(9999, 12, 31),
        pendulum.Date(9999, 12, 31),
        pendulum.DateTime(9999, 12, 31),
        "9999-12-31",
        "9999-12-31T00:00:00",
        "9999-12-31T00:00:00+00:00",
        "9999-12-31T00:00:00+01:00",
        "i_am_not_a_timestamp",
    ],
)
def test_active_record_timestamp(
    destination_config: DestinationTestConfiguration,
    active_record_timestamp: Optional[TAnyDateTime],
) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    context = does_not_raise()
    if active_record_timestamp == "i_am_not_a_timestamp":
        context = pytest.raises(ValueError)  # type: ignore[assignment]

    with context:

        @dlt.resource(
            table_name="dim_test",
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "active_record_timestamp": active_record_timestamp,
            },
        )
        def r():
            yield {"foo": "bar"}

        p.run(r(), **destination_config.run_kwargs)
        actual_active_record_timestamp = ensure_pendulum_datetime(
            load_tables_to_dicts(p, "dim_test")["dim_test"][0]["_dlt_valid_to"]
        )
        # like loaded data, a naive value is read in the context timezone, UTC here
        assert actual_active_record_timestamp == ensure_datetime_in_tz(
            active_record_timestamp, timezone.utc
        )


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["postgres", "sqlalchemy", "duckdb"]),
    ids=lambda x: x.name,
)
def test_boundary_timestamp(destination_config: DestinationTestConfiguration) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    ts1 = "2024-08-21T12:15:00+00:00"
    ts2 = "2024-08-22"
    ts3 = date(2024, 8, 20)  # earlier than ts1 and ts2
    ts4 = "i_am_not_a_timestamp"
    ts5 = pendulum.datetime(2025, 8, 21, 12, 15, tz="UTC").timestamp()

    @dlt.resource(
        table_name="dim_test",
        write_disposition={
            "disposition": "merge",
            "strategy": "scd2",
            "boundary_timestamp": ts1,
        },
    )
    def r(data):
        yield data

    # the boundary is stored like a loaded timestamp: an aware one as the instant, a naive one read
    # in the context timezone, UTC here
    ts1_dt = datetime(2024, 8, 21, 12, 15)
    ts2_dt = datetime(2024, 8, 22)
    ts3_dt = datetime(2024, 8, 20)
    ts5_dt = datetime(2025, 8, 21, 12, 15)

    # load 1 — initial load
    dim_snap = [
        l1_1 := {"nk": 1, "foo": "foo"},
        l1_2 := {"nk": 2, "foo": "foo"},
    ]
    current_time: Dict[str, Optional[float]] = {"ts": None}
    with mock.patch(
        "dlt.common.storages.load_package.increasing_precise_time",
        side_effect=lambda: current_time["ts"],
    ):
        # load 1 — initial load
        current_time["ts"] = pendulum.datetime(2024, 8, 21, 12, 15, tz="UTC").timestamp()
        r.apply_hints(
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "boundary_timestamp": ts1,
            }
        )
        info = p.run(r(dim_snap), **destination_config.run_kwargs)
        assert_load_info(info)
        assert load_table_counts(p, "dim_test")["dim_test"] == 2
        expected = [
            {**{FROM: ts1_dt, TO: None}, **l1_1},
            {**{FROM: ts1_dt, TO: None}, **l1_2},
        ]
        assert get_table(p, "dim_test", "nk", ts_columns=[FROM, TO]) == expected
        # the load package holds the boundary, so a new boundary does not change the schema
        assert "x-boundary-timestamp" not in p.default_schema.tables["dim_test"]
        version_hash = p.default_schema.version_hash

        # load 2 — different source records, different boundary timestamp
        current_time["ts"] = pendulum.datetime(2024, 8, 22, tz="UTC").timestamp()
        dim_snap = [
            l2_1 := {"nk": 1, "foo": "bar"},  # natural key 1 updated
            # l1_2,  # natural key 2 no longer present
            l2_3 := {"nk": 3, "foo": "foo"},  # new natural key
        ]
        r.apply_hints(
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "boundary_timestamp": ts2,
            }
        )
        info = p.run(r(dim_snap), **destination_config.run_kwargs)
        assert_load_info(info)
        assert load_table_counts(p, "dim_test")["dim_test"] == 4
        expected = [
            {**{FROM: ts1_dt, TO: ts2_dt}, **l1_1},  # retired
            {**{FROM: ts1_dt, TO: ts2_dt}, **l1_2},  # retired
            {**{FROM: ts2_dt, TO: None}, **l2_1},  # new
            {**{FROM: ts2_dt, TO: None}, **l2_3},  # new
        ]
        assert_records_as_set(get_table(p, "dim_test", ts_columns=[FROM, TO]), expected)

        # load 3 — earlier boundary timestamp
        # we naively apply any valid timestamp
        # may lead to "valid from" > "valid to", as in this test case
        current_time["ts"] = pendulum.datetime(2024, 8, 22, 0, 0, 1, tz="UTC").timestamp()
        dim_snap = [l2_1]  # natural key 3 no longer present
        r.apply_hints(
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "boundary_timestamp": ts3,
            }
        )
        info = p.run(r(dim_snap), **destination_config.run_kwargs)
        assert_load_info(info)
        assert load_table_counts(p, "dim_test")["dim_test"] == 4
        expected = [
            {**{FROM: ts1_dt, TO: ts2_dt}, **l1_1},  # unchanged
            {**{FROM: ts1_dt, TO: ts2_dt}, **l1_2},  # unchanged
            {**{FROM: ts2_dt, TO: None}, **l2_1},  # unchanged
            {**{FROM: ts2_dt, TO: ts3_dt}, **l2_3},  # retired
        ]
        assert_records_as_set(get_table(p, "dim_test", ts_columns=[FROM, TO]), expected)

        # invalid boundary timestamp should raise error
        with pytest.raises(ValueError):
            r.apply_hints(
                write_disposition={
                    "disposition": "merge",
                    "strategy": "scd2",
                    "boundary_timestamp": ts4,
                }
            )

        # run 4 — no boundary timestamp, the earlier one is not kept (use current precise_time)
        current_time["ts"] = ts5
        dim_snap = [
            l3_1 := {"nk": 1, "foo": "foobar"},  # updated
        ]
        r.apply_hints(write_disposition={"disposition": "merge", "strategy": "scd2"})
        info = p.run(r(dim_snap), **destination_config.run_kwargs)
        assert_load_info(info)
        assert load_table_counts(p, "dim_test")["dim_test"] == 5
        expected = [
            {**{FROM: ts1_dt, TO: ts2_dt}, **l1_1},  # unchanged
            {**{FROM: ts1_dt, TO: ts2_dt}, **l1_2},  # unchanged
            {
                **{FROM: ts2_dt, TO: ts5_dt},
                **l2_1,
            },  # retired in this run
            {
                **{FROM: ts2_dt, TO: ts3_dt},
                **l2_3,
            },  # unchanged (already retired in load 3)
            {**{FROM: ts5_dt, TO: None}, **l3_1},
        ]
        assert_records_as_set(get_table(p, "dim_test", ts_columns=[FROM, TO]), expected)
        assert p.default_schema.version_hash == version_hash


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize(
    "active_record",
    [
        (
            datetime(9999, 12, 31),
            datetime(9999, 12, 30, 23, tzinfo=timezone.utc),
            datetime(9999, 12, 31),
        ),
        (
            datetime(9999, 12, 31, tzinfo=timezone.utc),
            datetime(9999, 12, 31, tzinfo=timezone.utc),
            datetime(9999, 12, 31, 1),
        ),
    ],
    ids=["naive-active-record", "aware-active-record"],
)
@pytest.mark.parametrize("file_format", [None, "parquet"], ids=["default-format", "parquet"])
def test_validity_columns_follow_data_timezone(
    destination_config: DestinationTestConfiguration,
    active_record: Tuple[datetime, datetime, datetime],
    file_format: TLoaderFileFormat,
) -> None:
    """The validity columns are stored like the timestamps of the loaded data: in the context
    timezone, Berlin here, or as its wall clock on a destination without tz support. Every load
    carries its boundary and the active record timestamp in data columns, so the validity columns
    and the data columns must both hold the expected value, the instant with tz support and the
    Berlin wall clock without: naive and aware values, from dicts and from arrow, also when the
    dicts load through the arrow writer as parquet."""
    # the dict loads create the dlt columns, the arrow loads must fill them
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID"] = "True"
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_ID"] = "True"
    p = destination_config.setup_pipeline("validity_tz", dev_mode=True)
    caps = p.destination.capabilities()
    run_kwargs = destination_config.run_kwargs
    if file_format:
        supported = (
            caps.supported_staging_file_formats
            if destination_config.staging
            else caps.supported_loader_file_formats
        ) or []
        if file_format not in supported or file_format == destination_config.file_format:
            pytest.skip(f"{destination_config.name} does not add a `{file_format}` run")
        run_kwargs = {**run_kwargs, "loader_file_format": file_format}
    # (value, the instant stored with tz support, the Berlin wall clock stored without)
    boundaries = [
        (
            datetime(2024, 8, 21, 12, 15),
            datetime(2024, 8, 21, 10, 15, tzinfo=timezone.utc),
            datetime(2024, 8, 21, 12, 15),
        ),
        (
            datetime(2024, 8, 22, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")),
            datetime(2024, 8, 22, 4, 30, tzinfo=timezone.utc),
            datetime(2024, 8, 22, 6, 30),
        ),
        (
            datetime(2024, 8, 23, 8, 30),
            datetime(2024, 8, 23, 6, 30, tzinfo=timezone.utc),
            datetime(2024, 8, 23, 8, 30),
        ),
        (
            datetime(2024, 8, 24, 6, 0, tzinfo=timezone.utc),
            datetime(2024, 8, 24, 6, 0, tzinfo=timezone.utc),
            datetime(2024, 8, 24, 8, 0),
        ),
    ]
    if destination_config.destination_type == "clickhouse":
        # clickhouse `DateTime64` cannot store dates after year 2299
        value, instant, wall_clock = (d.replace(year=2299) for d in active_record)
        active_record = (value, instant, wall_clock)
    active_value = active_record[0]
    # `ts` changes the row hash, so every key present in a load gets a new version
    load_keys = [[1, 2], [1, 3], [1, 3], [1, 2]]

    def arrow_timestamp(value: datetime) -> Any:
        return pa.timestamp("us", tz="UTC" if value.tzinfo else None)

    def items(load_idx: int) -> DltResource:
        boundary = boundaries[load_idx][0]
        keys = load_keys[load_idx]
        rows: Any = [
            {"nk": nk, "foo": f"v{load_idx}", "ts": boundary, "active_ts": active_value}
            for nk in keys
        ]
        if load_idx >= 2:
            rows = pa.table(
                {
                    "nk": pa.array(keys, pa.int64()),
                    "foo": pa.array([f"v{load_idx}"] * len(keys)),
                    "ts": pa.array([boundary] * len(keys), arrow_timestamp(boundary)),
                    "active_ts": pa.array(
                        [active_value] * len(keys), arrow_timestamp(active_value)
                    ),
                }
            )
        return dlt.resource(
            [rows],
            name="dim_test",
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "boundary_timestamp": boundary,
                "active_record_timestamp": active_value,
            },
            # arrow infers naive columns as `timezone=False`, the validity columns are aware
            columns=[
                {"name": "ts", "data_type": "timestamp"},
                {"name": "active_ts", "data_type": "timestamp"},
            ],
        )

    with Container().injectable_context(TimezoneContext("Europe/Berlin")):
        for load_idx in range(len(boundaries)):
            assert_load_info(p.run(items(load_idx), **run_kwargs))

    def stored(case: Tuple[datetime, datetime, datetime]) -> datetime:
        return case[1] if caps.supports_tz_aware_datetime else case[2]

    def read(value: Any) -> datetime:
        value = ensure_datetime(value)
        # a destination with tz support returns the instant, some drivers as naive UTC
        if caps.supports_tz_aware_datetime and value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value

    rows = load_tables_to_dicts(p, "dim_test")["dim_test"]
    assert len(rows) == sum(len(keys) for keys in load_keys)
    for row in rows:
        load_idx = int(row["foo"][1:])
        assert read(row["ts"]) == stored(boundaries[load_idx])
        assert read(row[FROM]) == stored(boundaries[load_idx])
        if load_idx == len(boundaries) - 1:
            assert read(row["active_ts"]) == stored(active_record)
            assert read(row[TO]) == stored(active_record)
        else:
            # every version is retired by the next load
            assert read(row[TO]) == stored(boundaries[load_idx + 1])


@pytest.mark.essential
@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
def test_merge_key_natural_key(
    destination_config: DestinationTestConfiguration,
) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        merge_key="nk",
        write_disposition={"disposition": "merge", "strategy": "scd2"},
    )
    def dim_test(data):
        yield data

    # load 1 — initial load
    dim_snap = [
        {"nk": 1, "foo": "foo"},
        {"nk": 2, "foo": "foo"},
    ]
    info = p.run(dim_test(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "dim_test")["dim_test"] == 2
    # both records should be active (i.e. not retired)
    assert [row[TO] for row in get_table(p, "dim_test")] == [None, None]

    # load 2 — natural key 2 is absent, natural key 1 is unchanged
    dim_snap = [
        {"nk": 1, "foo": "foo"},
    ]
    info = p.run(dim_test(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "dim_test")["dim_test"] == 2
    # both records should still be active
    assert [row[TO] for row in get_table(p, "dim_test")] == [None, None]

    # load 3 — natural key 2 is absent, natural key 1 has changed
    dim_snap = [
        {"nk": 1, "foo": "bar"},
    ]
    info = p.run(dim_test(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "dim_test")["dim_test"] == 3
    ts3 = get_load_package_created_at(p, info)
    # natural key 1 should now have two records (one retired, one active)
    expected: List[Dict[str, Any]] = [{"nk": 1, TO: ts3}, {"nk": 1, TO: None}, {"nk": 2, TO: None}]
    assert_records_as_set(get_rows(p, "dim_test", ("nk", TO)), expected)

    # load 4 — natural key 2 is absent, natural key 1 has changed back to
    # initial version
    dim_snap = [
        {"nk": 1, "foo": "foo"},
    ]
    info = p.run(dim_test(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "dim_test")["dim_test"] == 4
    ts4 = get_load_package_created_at(p, info)
    # natural key 1 should now have three records (two retired, one active)
    expected = [{"nk": 1, TO: ts3}, {"nk": 1, TO: ts4}, {"nk": 1, TO: None}, {"nk": 2, TO: None}]
    assert_records_as_set(get_rows(p, "dim_test", ("nk", TO)), expected)


@pytest.mark.essential
@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize("key_type", ("text", "bigint"))
def test_merge_key_compound_natural_key(
    destination_config: DestinationTestConfiguration,
    key_type: TDataType,
) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        name="s",  # the staging alias must not shadow the root table
        merge_key=["first_name", "last_name"],
        write_disposition={"disposition": "merge", "strategy": "scd2"},
    )
    def dim_test_compound(data):
        yield data

    # vary `first_name` type to test mixed compound `merge_key`
    if key_type == "text":
        first_name: Any = "ab"
        last_name = "c"
        colliding_first_name: Any = "a"
        colliding_last_name = "bc"
    elif key_type == "bigint":
        first_name = 12
        last_name = "3"
        colliding_first_name = 1
        colliding_last_name = "23"
    # load 1 — initial load
    dim_snap = [
        {"first_name": first_name, "last_name": last_name, "age": 20},
        {"first_name": first_name, "last_name": "Dodo", "age": 20},
        {
            "first_name": colliding_first_name,
            "last_name": colliding_last_name,
            "age": 20,
        },
    ]
    info = p.run(dim_test_compound(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "s")["s"] == 3
    # all records should be active (i.e. not retired)
    assert [row[TO] for row in get_table(p, "s")] == [None, None, None]

    # load 2 — "Dodo" and the colliding key are absent, while the first record has changed
    dim_snap = [
        {"first_name": first_name, "last_name": last_name, "age": 30},
    ]
    info = p.run(dim_test_compound(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "s")["s"] == 4
    ts3 = get_load_package_created_at(p, info)
    # the changed key should have two records, unrelated absent keys must stay active
    expected: List[Dict[str, Any]] = [
        {"first_name": first_name, "last_name": last_name, TO: ts3},
        {"first_name": first_name, "last_name": last_name, TO: None},
        {"first_name": first_name, "last_name": "Dodo", TO: None},
        {
            "first_name": colliding_first_name,
            "last_name": colliding_last_name,
            TO: None,
        },
    ]
    assert_records_as_set(get_rows(p, "s", ("first_name", "last_name", TO)), expected)


@pytest.mark.essential
@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
def test_merge_key_partition(
    destination_config: DestinationTestConfiguration,
) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        merge_key="date",
        write_disposition={"disposition": "merge", "strategy": "scd2"},
    )
    def dim_test(data):
        yield data

    # load 1 — "2024-01-01" partition
    dim_snap = [
        {"date": "2024-01-01", "name": "a"},
        {"date": "2024-01-01", "name": "b"},
    ]
    info = p.run(dim_test(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "dim_test")["dim_test"] == 2
    # both records should be active (i.e. not retired)
    assert [row[TO] for row in get_table(p, "dim_test")] == [None, None]

    # load 2 — "2024-01-02" partition
    dim_snap = [
        {"date": "2024-01-02", "name": "c"},
        {"date": "2024-01-02", "name": "d"},
    ]
    info = p.run(dim_test(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    assert load_table_counts(p, "dim_test")["dim_test"] == 4
    # two "2024-01-01" records should be untouched, two "2024-01-02" records should
    # be added
    assert [row[TO] for row in get_table(p, "dim_test")] == [None, None, None, None]

    # load 3 — reload "2024-01-01" partition
    dim_snap = [
        {"date": "2024-01-01", "name": "a"},  # unchanged
        {"date": "2024-01-01", "name": "bb"},  # new
    ]
    info = p.run(dim_test(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    # "b" should be retired, "bb" should be added, "2024-01-02" partition
    # should be untouched
    assert load_table_counts(p, "dim_test")["dim_test"] == 5
    ts2 = get_load_package_created_at(p, info)
    expected: List[Dict[str, Any]] = [
        {"date": "2024-01-01", "name": "a", TO: None},
        {"date": "2024-01-01", "name": "b", TO: ts2},
        {"date": "2024-01-01", "name": "bb", TO: None},
        {"date": "2024-01-02", "name": "c", TO: None},
        {"date": "2024-01-02", "name": "d", TO: None},
    ]
    assert_records_as_set(get_rows(p, "dim_test", ("date", "name", TO)), expected)


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["duckdb"]),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize("item_type", ["pandas", "arrow-table", "arrow-batch"])
@pytest.mark.parametrize("row_version_type", ["row-hash", "version"])
def test_arrow_custom_hash(
    destination_config: DestinationTestConfiguration,
    item_type: TPythonTableFormat,
    row_version_type: TScd2RowVersionType,
) -> None:
    table, _, _ = arrow_table_all_data_types(item_type, num_rows=100, include_json=False)
    orig_table: Any = None
    if item_type == "pandas":
        orig_table = table.copy(deep=True)

    from dlt.sources.helpers.transform import add_row_hash_to_table

    def _make_scd2_r(table_: Any) -> DltResource:
        return dlt.resource(
            table_,
            name="tabular",
            # the only column with unique values that this test does not change
            primary_key="datetime",
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "row_version_column_name": "row_hash",
                "row_version_type": row_version_type,
            },
        ).add_map(add_row_hash_to_table("row_hash"))

    p = destination_config.setup_pipeline("abstract", dev_mode=True)
    info = p.run(_make_scd2_r(table), **destination_config.run_kwargs)
    assert_load_info(info)
    # make sure we have scd2 columns in schema
    table_schema = p.default_schema.get_table("tabular")
    assert table_schema["x-merge-strategy"] == "scd2"  # type: ignore[typeddict-item]
    assert table_schema["columns"][FROM]["x-valid-from"]  # type: ignore[typeddict-item]
    assert table_schema["columns"][TO]["x-valid-to"]  # type: ignore[typeddict-item]
    assert table_schema["columns"]["row_hash"]["x-row-version"]  # type: ignore[typeddict-item]
    assert "_dlt_id" not in table_schema["columns"]
    # 100 items in destination
    assert load_table_counts(p, "tabular")["tabular"] == 100

    # modify in place (pandas only)
    if item_type == "pandas":
        table = orig_table
        orig_table = table.copy(deep=True)
        info = p.run(_make_scd2_r(table), **destination_config.run_kwargs)
        assert_load_info(info)
        # no changes (hopefully hash is deterministic)
        assert load_table_counts(p, "tabular")["tabular"] == 100

        # change single row
        orig_table.iloc[0, 0] = "Duck 🦆!"
        info = p.run(_make_scd2_r(orig_table), **destination_config.run_kwargs)
        assert_load_info(info)
        # on row changed
        assert load_table_counts(p, "tabular")["tabular"] == 101


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["duckdb"]),
    ids=lambda x: x.name,
)
def test_user_provided_row_hash(destination_config: DestinationTestConfiguration) -> None:
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    @dlt.resource(
        table_name="dim_test",
        write_disposition={
            "disposition": "merge",
            "strategy": "scd2",
            "row_version_column_name": "row_hash",
        },
    )
    def r(data):
        yield data

    # load 1 — initial load
    dim_snap: List[Dict[str, Any]] = [
        {"nk": 1, "c1": "foo", "c2": [1], "row_hash": "mocked_hash_1"},
        {"nk": 2, "c1": "bar", "c2": [2, 3], "row_hash": "mocked_hash_2"},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    ts_1 = get_load_package_created_at(p, info)
    table = p.default_schema.get_table("dim_test")
    assert table["columns"]["row_hash"]["x-row-version"]  # type: ignore[typeddict-item]
    assert "x-row-version" not in table["columns"]["_dlt_id"]
    # _dlt_id unique constraint should not be dropped when users bring their own hash
    assert table["columns"]["_dlt_id"]["unique"]

    # load 2 — update and delete a record
    dim_snap = [
        {"nk": 1, "c1": "foo_upd", "c2": [1], "row_hash": "mocked_hash_1_upd"},
    ]
    info = p.run(r(dim_snap), **destination_config.run_kwargs)
    assert_load_info(info)
    ts_2 = get_load_package_created_at(p, info)

    # assert load results
    assert get_table(p, "dim_test", "c1") == [
        {FROM: ts_1, TO: ts_2, "nk": 2, "c1": "bar", "row_hash": "mocked_hash_2"},
        {FROM: ts_1, TO: ts_2, "nk": 1, "c1": "foo", "row_hash": "mocked_hash_1"},
        {
            FROM: ts_2,
            TO: None,
            "nk": 1,
            "c1": "foo_upd",
            "row_hash": "mocked_hash_1_upd",
        },
    ]
    assert get_table(p, "dim_test__c2", "value") == [
        {"value": 1},
        {"value": 1},
        {"value": 2},
        {"value": 3},
    ]


@pytest.mark.essential
@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
def test_scd2_validity_column_position(
    destination_config: DestinationTestConfiguration,
) -> None:
    """SCD2 merge must work when validity columns are not first in the table.

    Regression test for #3692: the merge INSERT...SELECT must align column
    positions with the destination table. We use an append-then-scd2 switch
    to produce a table where _dlt_valid_from/_dlt_valid_to are at the end.
    """
    p = destination_config.setup_pipeline("test_scd2_col_order", dev_mode=True)

    # step 1: create table with append (no validity columns)
    @dlt.resource(table_name="dim_test", write_disposition="append")
    def r_append(data):
        yield data

    info = p.run(
        r_append([{"nk": 1, "c1": "foo"}, {"nk": 2, "c1": "bar"}]),
        **destination_config.run_kwargs,
    )
    assert_load_info(info)

    # step 2: switch to scd2 (validity columns appended at end)
    @dlt.resource(
        table_name="dim_test",
        merge_key="nk",
        write_disposition={"disposition": "merge", "strategy": "scd2"},
    )
    def r_scd2(data):
        yield data

    info = p.run(
        r_scd2([{"nk": 1, "c1": "foo"}, {"nk": 2, "c1": "bar"}]),
        **destination_config.run_kwargs,
    )
    assert_load_info(info)

    # step 3: load changed data (triggers the merge INSERT)
    info = p.run(
        r_scd2([{"nk": 1, "c1": "foo_updated"}, {"nk": 3, "c1": "baz"}]),
        **destination_config.run_kwargs,
    )
    assert_load_info(info)

    table = get_table(p, "dim_test", "nk")

    def rows_for(nk: int):
        return [r for r in table if r["nk"] == nk]

    def active(rows):
        return [r for r in rows if r[TO] is None]

    def initial(rows):
        """Rows from the append phase have FROM set to None."""
        return [r for r in rows if r[FROM] is None]

    # nk=1: initial (append) + retired (scd2 switch) + active (updated)
    assert len(rows_for(1)) == 3
    assert len(initial(rows_for(1))) == 1
    assert len(active(rows_for(1))) == 1
    assert active(rows_for(1))[0]["c1"] == "foo_updated"

    # nk=2: initial (append) + active (scd2 switch, unchanged)
    assert len(rows_for(2)) == 2
    assert len(initial(rows_for(2))) == 1
    assert len(active(rows_for(2))) == 1

    # nk=3: new active only
    assert len(rows_for(3)) == 1
    assert len(active(rows_for(3))) == 1


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize(
    "source_filter,destination_scope",
    [
        (None, "bucket = 'new'"),
        ("bucket = 'new'", None),
        ("bucket = 'new'", "bucket = 'new'"),
        # Databricks rejects a subquery nested in another subquery of an UPDATE condition
        ("bucket IN (SELECT LOWER('new'))", None),
    ],
    ids=["scope", "filter", "filter_scope", "filter_subquery"],
)
@pytest.mark.parametrize("root_key", [False, True], ids=["parent_chain", "root_key"])
def test_merge_conditions(
    destination_config: DestinationTestConfiguration,
    source_filter: Optional[str],
    destination_scope: Optional[str],
    root_key: bool,
) -> None:
    """`scd2` retires absent records only in the destination scope. It does not insert a record
    that the source filter discards, or its nested rows, and the discarded record does not count
    as present."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    def make_resource(data: List[Dict[str, Any]], conditions: bool) -> Any:
        disposition: Any = {"disposition": "merge", "strategy": "scd2"}
        if conditions:
            disposition["source_filter"] = source_filter
            disposition["destination_scope"] = destination_scope

        # the merge applies the source filter to nested tables via the root key or the parent chain
        @dlt.source(root_key=root_key)
        def dim_source():
            @dlt.resource(name="dim_test", write_disposition=disposition)
            def dim_test():
                yield data

            return dim_test

        return dim_source()

    def row(bucket: str, foo: str) -> Dict[str, Any]:
        key = f"{bucket}-{foo}"
        return {"bucket": bucket, "foo": foo, "children": [{"c": key, "grand": [{"g": key}]}]}

    info = p.run(
        make_resource([row("old", "foo"), row("new", "foo")], conditions=False),
        **destination_config.run_kwargs,
    )
    assert_load_info(info)

    info = p.run(
        make_resource([row("new", "bar"), row("old", "baz")], conditions=True),
        **destination_config.run_kwargs,
    )
    assert_load_info(info)
    ts2 = get_load_package_created_at(p, info)

    # the source filter does not limit what `scd2` retires. Only the destination scope does
    expected: List[Dict[str, Any]] = [
        {"bucket": "old", "foo": "foo", TO: None if destination_scope else ts2},
        {"bucket": "new", "foo": "foo", TO: ts2},
        {"bucket": "new", "foo": "bar", TO: None},
    ]
    children = ["new-bar", "new-foo", "old-foo"]
    if not source_filter:
        expected.append({"bucket": "old", "foo": "baz", TO: None})
        children.append("old-baz")
    assert_records_as_set(get_rows(p, "dim_test", ("bucket", "foo", TO)), expected)

    tables = load_tables_to_dicts(p, "dim_test__children", "dim_test__children__grand")
    assert all(("_dlt_root_id" in g) == root_key for g in tables["dim_test__children__grand"])
    assert sorted(c["c"] for c in tables["dim_test__children"]) == sorted(children)
    assert sorted(g["g"] for g in tables["dim_test__children__grand"]) == sorted(children)


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize("option", ["source_filter", "destination_scope"])
def test_merge_condition_with_or(
    destination_config: DestinationTestConfiguration, option: str
) -> None:
    """A condition with a top-level `OR` does not retire present or already retired records and
    does not insert active records again."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)
    disposition: Any = {
        "disposition": "merge",
        "strategy": "scd2",
        # a trailing semicolon does not end the merge statement
        option: "bucket = 'none' OR bucket = 'new';",
    }

    def run(*foos: str) -> datetime:
        data = [{"bucket": "new", "foo": foo} for foo in foos]
        info = p.run(
            dlt.resource(data, name="dim_test", write_disposition=disposition),
            **destination_config.run_kwargs,
        )
        assert_load_info(info)
        return get_load_package_created_at(p, info)

    run("a", "b")
    ts2 = run("a")
    expected = [{"foo": "a", TO: None}, {"foo": "b", TO: ts2}]
    assert sorted(get_rows(p, "dim_test", ("foo", TO)), key=lambda r: r["foo"]) == expected

    # the same load again changes nothing
    run("a")
    assert sorted(get_rows(p, "dim_test", ("foo", TO)), key=lambda r: r["foo"]) == expected


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize(
    "merge_key,flag,data_type,deleted",
    [
        (None, "deleted", "bool", True),
        # the row hash skips `_dlt` columns, so a deleted record can have the hash of the active one
        ("nk", "_dlt_deleted", "bool", True),
        ("part", "deleted_at", "timestamp", datetime(2024, 1, 1, tzinfo=timezone.utc)),
        # in a column that is not `bool`, every value except `NULL` marks a deleted record
        ("nk", "deleted", "bigint", 0),
    ],
    ids=["snapshot", "natural_key", "partition", "integer_zero"],
)
def test_hard_delete(
    destination_config: DestinationTestConfiguration,
    merge_key: Optional[str],
    flag: str,
    data_type: TDataType,
    deleted: Any,
) -> None:
    """`scd2` retires the active version of a record marked as deleted. It does not insert the
    marked record or its nested rows."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    def make_row(nk: int, foo: str = "foo", flag_value: Any = None) -> Dict[str, Any]:
        key = f"{nk}-{foo}"
        return {
            "nk": nk,
            "part": "A" if nk < 3 else "B",
            "foo": foo,
            flag: flag_value,
            "children": [{"c": key, "grand": [{"g": key}]}],
        }

    def run(data: List[Dict[str, Any]]) -> datetime:
        resource = dlt.resource(
            data,
            name="dim_test",
            merge_key=merge_key,
            columns={flag: {"hard_delete": True, "data_type": data_type}},
            write_disposition={"disposition": "merge", "strategy": "scd2"},
        )
        info = p.run(resource, **destination_config.run_kwargs)
        assert_load_info(info)
        return get_load_package_created_at(p, info)

    def assert_versions(expected: List[Tuple[int, Optional[datetime]]]) -> None:
        versions = [(r["nk"], r[TO]) for r in get_rows(p, "dim_test", ("nk", TO))]
        assert sorted(versions, key=lambda v: (v[0], v[1] is None)) == expected
        tables = load_tables_to_dicts(p, "dim_test__children", "dim_test__children__grand")
        keys = ["1-foo", "2-foo", "3-foo"]
        assert sorted(c["c"] for c in tables["dim_test__children"]) == keys
        assert sorted(g["g"] for g in tables["dim_test__children__grand"]) == keys

    # the records that must be loaded again to stay active
    unchanged = {None: [make_row(2), make_row(3)], "nk": [], "part": [make_row(2)]}[merge_key]

    # 4 is deleted before the first load
    run([make_row(1), make_row(2), make_row(3), make_row(4, flag_value=deleted)])
    assert_versions([(1, None), (2, None), (3, None)])

    # 1 is deleted
    ts2 = run([make_row(1, flag_value=deleted), *unchanged])
    assert_versions([(1, ts2), (2, None), (3, None)])

    # a second delete of 1 changes nothing, also if the loaded record has other values
    run([make_row(1, foo="bar", flag_value=deleted), *unchanged])
    assert_versions([(1, ts2), (2, None), (3, None)])

    # 1 is inserted again
    run([make_row(1), *unchanged])
    assert_versions([(1, ts2), (1, None), (2, None), (3, None)])


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
def test_hard_delete_not_honored(destination_config: DestinationTestConfiguration) -> None:
    """With `honor_hard_delete` off, `scd2` inserts a record marked as deleted like any other
    record. A load without the option honors the hint again."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    def run(deleted: bool, **options: Any) -> datetime:
        disposition: Any = {"disposition": "merge", "strategy": "scd2", **options}
        resource = dlt.resource(
            [{"nk": 1, "deleted": deleted, "children": [{"c": deleted}]}],
            name="dim_test",
            merge_key="nk",
            columns={"deleted": {"hard_delete": True}},
            write_disposition=disposition,
        )
        info = p.run(resource, **destination_config.run_kwargs)
        assert_load_info(info)
        return get_load_package_created_at(p, info)

    run(False, honor_hard_delete=False)
    ts2 = run(True, honor_hard_delete=False)
    expected: List[Dict[str, Any]] = [{"deleted": False, TO: ts2}, {"deleted": True, TO: None}]
    assert_records_as_set(get_rows(p, "dim_test", ("deleted", TO)), expected)
    assert load_table_counts(p, "dim_test__children") == {"dim_test__children": 2}

    ts3 = run(True)
    expected = [{"deleted": False, TO: ts2}, {"deleted": True, TO: ts3}]
    assert_records_as_set(get_rows(p, "dim_test", ("deleted", TO)), expected)


@pytest.mark.essential
@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize(
    "primary_key,incremental,versions",
    [
        ("nk", False, [1, 2]),
        (["part", "nk"], True, ["hash_1", "hash_2"]),
    ],
    ids=["serial_snapshot", "hash_incremental_compound_key"],
)
def test_row_version(
    destination_config: DestinationTestConfiguration,
    primary_key: TColumnNames,
    incremental: bool,
    versions: List[Any],
) -> None:
    """With the `version` type, `scd2` retires a record when the row version of its primary key
    is different. Records can share a row version."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)
    v1, v2 = versions

    def make_row(nk: int, version: Any, deleted: bool = False) -> Dict[str, Any]:
        key = f"{nk}-{version}"
        return {
            "part": "A",
            "nk": nk,
            "version": version,
            "deleted": deleted,
            "children": [{"c": key, "grand": [{"g": key}]}],
        }

    def run(*rows: Dict[str, Any]) -> datetime:
        resource = dlt.resource(
            list(rows),
            name="dim_test",
            primary_key=primary_key,
            merge_key=primary_key if incremental else None,
            columns={"deleted": {"hard_delete": True}},
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "row_version_column_name": "version",
                "row_version_type": "version",
            },
        )
        info = p.run(resource, **destination_config.run_kwargs)
        assert_load_info(info)
        return get_load_package_created_at(p, info)

    def assert_versions(expected: List[Tuple[int, Any, Optional[datetime]]]) -> None:
        rows = get_rows(p, "dim_test", ("nk", "version", TO))
        assert_records_as_set(rows, [{"nk": nk, "version": v, TO: to} for nk, v, to in expected])
        tables = load_tables_to_dicts(
            p, "dim_test", "dim_test__children", "dim_test__children__grand"
        )
        # a version that is active again has the same row key and shares the nested rows
        keys = sorted({f"{nk}-{v}" for nk, v, _ in expected})
        roots = {r["_dlt_id"]: f"{r['nk']}-{r['version']}" for r in tables["dim_test"]}
        assert sorted(roots.values()) == keys
        children = {c["_dlt_id"]: c["c"] for c in tables["dim_test__children"]}
        assert sorted(c["c"] for c in tables["dim_test__children"]) == keys
        assert {c["_dlt_parent_id"]: c["c"] for c in tables["dim_test__children"]} == roots
        assert sorted(g["g"] for g in tables["dim_test__children__grand"]) == keys
        assert {
            g["_dlt_parent_id"]: g["g"] for g in tables["dim_test__children__grand"]
        } == children

    # both records have the same version
    run(make_row(1, v1), make_row(2, v1))
    assert_versions([(1, v1, None), (2, v1, None)])

    # the version of 1 changes
    unchanged = [] if incremental else [make_row(2, v1)]
    ts2 = run(make_row(1, v2), *unchanged)
    expected = [(1, v1, ts2), (1, v2, None), (2, v1, None)]
    assert_versions(expected)

    # the same load again changes nothing
    run(make_row(1, v2), *unchanged)
    assert_versions(expected)

    # 2 changes to a version that 1 already has, and a late old version of 1 is active again
    ts4 = run(make_row(1, v1), make_row(2, v2))
    expected = [(1, v1, ts2), (1, v2, ts4), (1, v1, None), (2, v1, ts4), (2, v2, None)]
    assert_versions(expected)

    # 2 is deleted, its version stays the same
    unchanged = [] if incremental else [make_row(1, v1)]
    ts5 = run(make_row(2, v2, deleted=True), *unchanged)
    assert_versions([*expected[:-1], (2, v2, ts5)])
    assert not p.default_schema.tables["dim_test"]["columns"]["_dlt_id"].get("unique")


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(
        default_sql_configs=True, supports_file_format="model", supports_merge=True
    ),
    ids=lambda x: x.name,
)
def test_row_version_from_relation(destination_config: DestinationTestConfiguration) -> None:
    """A query selects the row version from its source table."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)
    run_kwargs = {**destination_config.run_kwargs, "loader_file_format": "model"}

    @dlt.resource(
        primary_key="nk",
        write_disposition={
            "disposition": "merge",
            "strategy": "scd2",
            "row_version_column_name": "version",
            "row_version_type": "version",
        },
        _impl_cls=ModelResource,
    )
    def dim_test() -> Any:
        yield p.dataset()["items"].select("nk", "name", "version")

    def run(*items: Tuple[int, str, int]) -> datetime:
        rows = [{"nk": nk, "name": name, "version": version} for nk, name, version in items]
        p.run(
            rows,
            table_name="items",
            primary_key="nk",
            write_disposition="replace",
            **destination_config.run_kwargs,
        )
        info = p.run(dim_test(), **run_kwargs)
        assert_load_info(info)
        return get_load_package_created_at(p, info)

    def assert_names(expected: List[Tuple[int, str, Optional[datetime]]]) -> None:
        rows = get_rows(p, "dim_test", ("nk", "name", TO))
        assert_records_as_set(rows, [{"nk": nk, "name": name, TO: to} for nk, name, to in expected])

    run((1, "a", 1), (2, "b", 1), (3, "c", 1))
    assert_names([(1, "a", None), (2, "b", None), (3, "c", None)])
    # 1 changes and 3 is deleted
    ts2 = run((1, "changed", 2), (2, "b", 1))
    assert_names([(1, "a", ts2), (1, "changed", None), (2, "b", None), (3, "c", ts2)])


@pytest.mark.essential
@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize("sort_by", ["version_order", "dedup_sort", "equal_dedup_sort"])
def test_several_versions_in_one_load(
    destination_config: DestinationTestConfiguration, sort_by: str
) -> None:
    """If `deduplicated` is `False`, `scd2` inserts all versions of a record in one load and only
    the last one is active."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    def get_version(number: int) -> int:
        # with `dedup_sort`, the order of the versions does not matter
        return 100 - number if sort_by == "dedup_sort" else number

    def make_row(nk: int, number: int, deleted: bool = False) -> Dict[str, Any]:
        version = get_version(number)
        return {
            "nk": nk,
            "version": version,
            "updated": 1 if sort_by == "equal_dedup_sort" else number,
            "deleted": deleted,
            "children": [{"c": f"{nk}-{version}"}],
        }

    def run(*rows: Dict[str, Any]) -> datetime:
        columns: Any = {"deleted": {"hard_delete": True}}
        if sort_by != "version_order":
            columns["updated"] = {"dedup_sort": "desc"}
        resource = dlt.resource(
            list(rows),
            name="dim_test",
            primary_key="nk",
            columns=columns,
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "row_version_column_name": "version",
                "row_version_type": "version",
                "deduplicated": False,
            },
        )
        info = p.run(resource, **destination_config.run_kwargs)
        assert_load_info(info)
        return get_load_package_created_at(p, info)

    def assert_versions(*expected: Tuple[int, int, datetime, Optional[datetime]]) -> None:
        rows = [
            {"nk": nk, "version": get_version(number), FROM: from_, TO: to}
            for nk, number, from_, to in expected
        ]
        assert_records_as_set(get_rows(p, "dim_test", ("nk", "version", FROM, TO)), rows)
        tables = load_tables_to_dicts(p, "dim_test", "dim_test__children")
        roots = {r["_dlt_id"]: f"{r['nk']}-{r['version']}" for r in tables["dim_test"]}
        children = tables["dim_test__children"]
        assert {c["_dlt_parent_id"]: c["c"] for c in children} == roots
        assert len(children) == len(roots) == len(expected)

    ts1 = run(make_row(1, 1), make_row(2, 1))
    assert_versions((1, 1, ts1, None), (2, 1, ts1, None))

    # versions in any order, one of them twice
    second_load = [make_row(1, 3), make_row(1, 2), make_row(1, 3), make_row(2, 1)]
    ts2 = run(*second_load)
    expected = [(1, 1, ts1, ts2), (1, 2, ts2, ts2), (1, 3, ts2, None), (2, 1, ts1, None)]
    assert_versions(*expected)

    # the same load again changes nothing
    run(*second_load)
    assert_versions(*expected)

    # the load overlaps with the previous one and the last version of 1 is deleted
    ts4 = run(
        make_row(1, 2),
        make_row(1, 3),
        make_row(1, 4),
        make_row(1, 5, deleted=True),
        make_row(2, 1),
        make_row(2, 2),
    )
    expected = [
        (1, 1, ts1, ts2),
        (1, 2, ts2, ts2),
        (1, 3, ts2, ts4),
        (1, 4, ts4, ts4),
        (2, 1, ts1, ts4),
    ]
    assert_versions(*expected, (2, 2, ts4, None))

    # records are deleted without a new version, in the load that adds the version or later
    ts5 = run(
        make_row(1, 5),
        make_row(1, 5, deleted=True),
        make_row(2, 2, deleted=True),
        make_row(3, 1, deleted=True),
        make_row(3, 1),
    )
    assert_versions(*expected, (1, 5, ts5, ts5), (2, 2, ts4, ts5), (3, 1, ts5, ts5))


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_merge=True),
    ids=lambda x: x.name,
)
def test_null_row_version(destination_config: DestinationTestConfiguration) -> None:
    """Records from before the row version column was set have `NULL` in it. The `version` type
    retires them when their record is loaded again."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)

    def run(*rows: Tuple[int, Optional[str], bool], **options: Any) -> datetime:
        disposition: Any = {
            "disposition": "merge",
            "strategy": "scd2",
            # selects all records, but makes the merge use nested subqueries
            "source_filter": "nk > 0",
            **options,
        }
        resource = dlt.resource(
            [{"nk": nk, "version": version, "deleted": deleted} for nk, version, deleted in rows],
            name="dim_test",
            primary_key="nk",
            merge_key="nk",
            columns={
                "version": {"data_type": "text"},
                "deleted": {"data_type": "bool", "hard_delete": True},
            },
            write_disposition=disposition,
        )
        info = p.run(resource, **destination_config.run_kwargs)
        assert_load_info(info)
        return get_load_package_created_at(p, info)

    def assert_versions(*expected: Tuple[int, Optional[str], Optional[datetime]]) -> None:
        rows = [{"nk": nk, "version": version, TO: to} for nk, version, to in expected]
        assert_records_as_set(get_rows(p, "dim_test", ("nk", "version", TO)), rows)

    run((1, None, False), (2, None, False), (3, None, False))
    options = {"row_version_column_name": "version", "row_version_type": "version"}

    # 1 changes, 2 is deleted, 3 is not loaded
    ts2 = run((1, "1-b", False), (2, "2-a", True), **options)
    assert_versions((1, None, ts2), (1, "1-b", None), (2, None, ts2), (3, None, None))

    # the same load again changes nothing
    run((1, "1-b", False), (2, "2-a", True), **options)
    assert_versions((1, None, ts2), (1, "1-b", None), (2, None, ts2), (3, None, None))

    # 3 still has no row version when 1 changes again
    ts4 = run((1, "1-c", False), **options)
    assert_versions(
        (1, None, ts2), (1, "1-b", ts4), (1, "1-c", None), (2, None, ts2), (3, None, None)
    )


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["duckdb"]),
    ids=lambda x: x.name,
)
@pytest.mark.parametrize("key", ["generated", None], ids=["generated_key", "null_key"])
def test_row_hash_ignores_primary_key(
    destination_config: DestinationTestConfiguration, key: Optional[str]
) -> None:
    """The row hash alone identifies the record, so another `primary_key` value adds no version."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)
    for load in range(3):
        resource = dlt.resource(
            [{"pk": key and f"{key}_{load}", "row_hash": "hash_1"}],
            name="dim_test",
            columns={"pk": {"data_type": "text", "primary_key": True, "nullable": True}},
            write_disposition={
                "disposition": "merge",
                "strategy": "scd2",
                "row_version_column_name": "row_hash",
            },
        )
        assert_load_info(p.run(resource, **destination_config.run_kwargs))
    assert [r[TO] for r in get_table(p, "dim_test")] == [None]


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, subset=["duckdb", "sqlalchemy"]),
    ids=lambda x: x.name,
)
def test_change_row_version_column(destination_config: DestinationTestConfiguration) -> None:
    """The last resource decides how `scd2` identifies versions. The active versions are always
    the loaded records, and the nested rows refer to their version."""
    p = destination_config.setup_pipeline("abstract", dev_mode=True)
    steps: List[Dict[str, Any]] = [
        {},
        {"row_version_column_name": "row_hash"},
        {"row_version_column_name": "serial", "row_version_type": "version"},
        {"row_version_column_name": "row_hash"},
        {},
    ]
    serials = {1: 1, 2: 1}
    for step, options in enumerate(steps):
        # one record changes in each step
        serials[1 + step % 2] += 1
        rows = [
            {
                "nk": nk,
                "serial": serial,
                "row_hash": f"{nk}-{serial}",
                "children": [{"c": f"{nk}-{serial}"}],
            }
            for nk, serial in serials.items()
        ]
        disposition: Any = {
            "disposition": "merge",
            "strategy": "scd2",
            # selects all records, but makes the merge select the nested rows by their parent
            "source_filter": "nk > 0",
            **options,
        }
        resource = dlt.resource(
            rows, name="dim_test", primary_key="nk", write_disposition=disposition
        )
        assert_load_info(p.run(resource, **destination_config.run_kwargs))

        schema_tables = p.default_schema.tables
        columns = schema_tables["dim_test"]["columns"]
        row_version = options.get("row_version_column_name", "_dlt_id")
        assert [n for n, c in columns.items() if c.get("x-row-version")] == [row_version]
        assert columns["_dlt_id"]["row_key"] is True
        reference = create_parent_child_reference(schema_tables, "dim_test__children")
        assert reference["referenced_columns"] == ["_dlt_id"]

        tables = load_tables_to_dicts(p, "dim_test", "dim_test__children")
        active = {r["_dlt_id"]: r["row_hash"] for r in tables["dim_test"] if r[TO] is None}
        assert sorted(active.values()) == [f"{nk}-{serial}" for nk, serial in serials.items()]
        children = {c["_dlt_parent_id"]: c["c"] for c in tables["dim_test__children"]}
        assert sorted(children) == sorted(c["_dlt_parent_id"] for c in tables["dim_test__children"])
        assert children == {r["_dlt_id"]: r["row_hash"] for r in tables["dim_test"]}
        if row_version == "_dlt_id":
            # older dlt versions stored `False`
            p.default_schema.tables["dim_test"]["columns"]["_dlt_id"]["row_key"] = False
