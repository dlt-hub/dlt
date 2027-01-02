import os
from typing import Iterator, Tuple, Union, cast
from unittest.mock import patch
from packaging.version import Version
import pytest

import dlt
from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.libs.deltalake import (
    DeltaTable,
    _delta_hard_delete_conds,
    merge_delta_table,
    write_delta_table,
    deltalake_storage_options,
)
from dlt.common.schema.typing import TTableSchema
from dlt.common.configuration.specs import AwsCredentials
from dlt.destinations.impl.filesystem.filesystem import (
    FilesystemClient,
    FilesystemDestinationClientConfiguration,
)

from tests.cases import arrow_table_all_data_types
from tests.utils import get_test_storage_root


if Version(pa.__version__) < Version("17.0.0"):
    pytest.skip("Tests disabled for pyarrow < 17.0.0", allow_module_level=True)


DELTA_ROUNDTRIP_NON_COMPARABLE_COLUMNS = ("null", "time", "decimal_arrow_max_precision")


def _canonicalize_delta_roundtrip_table(table: pa.Table) -> pa.Table:
    table = table.drop_columns(DELTA_ROUNDTRIP_NON_COMPARABLE_COLUMNS)

    # Delta's logical string type does not preserve Arrow string offset width.
    # e.g. arrows `large_string` is converted to `string` in Delta table.
    fields = [
        (
            field.with_type(pa.string())
            if pa.types.is_string(field.type) or pa.types.is_large_string(field.type)
            else field
        )
        for field in table.schema
    ]
    return table.cast(pa.schema(fields, metadata=table.schema.metadata))


@pytest.fixture()
def filesystem_client() -> Iterator[Tuple[FilesystemClient, str]]:
    """Returns tuple of local `FilesystemClient` instance and remote directory string.

    Remote directory is removed on teardown.
    """
    # setup
    os.environ["DESTINATION__FILESYSTEM__BUCKET_URL"] = get_test_storage_root()
    client = cast(FilesystemClient, dlt.pipeline(destination="filesystem").destination_client())
    remote_dir = os.environ["DESTINATION__FILESYSTEM__BUCKET_URL"] + "/tmp_dir"

    yield (client, remote_dir)

    # teardown
    if client.fs_client.exists(remote_dir):
        client.fs_client.rm(remote_dir, recursive=True)


def test_deltalake_storage_options() -> None:
    # no credentials, no storage options
    assert deltalake_storage_options() == dict()

    # no credentials, yes storage options
    assert deltalake_storage_options(storage_options={"foo": "bar"}) == {"foo": "bar"}

    # yes credentials, yes storage options: no shared keys
    creds = AwsCredentials(
        aws_access_key_id="dummy_key_id",
        aws_secret_access_key="dummy_acces_key",
        aws_session_token="dummy_session_token",
        region_name="dummy_region_name",
    )
    assert deltalake_storage_options(creds, {"foo": "bar"}).keys() == {
        "aws_access_key_id",
        "aws_secret_access_key",
        "aws_session_token",
        "region",
        "foo",
    }

    # yes credentials, yes storage options: yes shared keys
    opts = deltalake_storage_options(creds, {"aws_access_key_id": "i_will_overwrite"})
    assert opts.keys() == {
        "aws_access_key_id",
        "aws_secret_access_key",
        "aws_session_token",
        "region",
    }
    assert opts["aws_access_key_id"] == "i_will_overwrite"


@pytest.mark.parametrize("arrow_data_type", (pa.Table, pa.RecordBatchReader))
def test_write_delta_table(
    filesystem_client,
    arrow_data_type: Union[pa.Table, pa.RecordBatchReader],
) -> None:
    def arrow_data(  # type: ignore[return]
        arrow_table: pa.Table,
        return_type: Union[pa.Table, pa.RecordBatchReader],
    ) -> Union[pa.Table, pa.RecordBatchReader]:
        if return_type == pa.Table:
            return arrow_table
        elif return_type == pa.RecordBatchReader:
            return arrow_table.to_reader()

    client, remote_dir = filesystem_client
    client = cast(FilesystemClient, client)
    storage_options = deltalake_storage_options(
        client.config.credentials, client.config.deltalake_storage_options
    )

    arrow_table = arrow_table_all_data_types(
        "arrow-table",
        include_decimal_default_precision=True,
        include_decimal_arrow_max_precision=True,
        num_rows=2,
    )[0]

    # first write should create Delta table with same shape as input Arrow table
    write_delta_table(
        remote_dir,
        arrow_data(arrow_table, arrow_data_type),
        write_disposition="append",
        storage_options=storage_options,
        configuration={"delta.logRetentionDuration": "interval 1 day"},  # default is 30 days
    )
    dt = DeltaTable(remote_dir, storage_options=storage_options)

    assert dt.version() == 0

    # Check that the configuration is passed to the Delta table correctly
    assert dt.metadata().configuration == {"delta.logRetentionDuration": "interval 1 day"}

    dt_arrow_table = dt.to_pyarrow_table()
    assert dt_arrow_table.shape == (arrow_table.num_rows, arrow_table.num_columns)

    # table contents should be different because "time" column has type `string`
    # in Delta table, but type `time` in Arrow source table
    assert not dt_arrow_table.equals(arrow_table)
    assert _canonicalize_delta_roundtrip_table(dt_arrow_table).equals(
        _canonicalize_delta_roundtrip_table(arrow_table)
    )

    # another `append` should create a new table version with twice the number of rows
    write_delta_table(
        remote_dir,
        arrow_data(arrow_table, arrow_data_type),
        write_disposition="append",
        storage_options=storage_options,
    )
    dt = DeltaTable(remote_dir, storage_options=storage_options)
    assert dt.version() == 1
    assert dt.to_pyarrow_table().shape == (arrow_table.num_rows * 2, arrow_table.num_columns)

    # the `replace` write disposition should trigger a "logical delete"
    write_delta_table(
        remote_dir,
        arrow_data(arrow_table, arrow_data_type),
        write_disposition="replace",
        storage_options=storage_options,
    )
    dt = DeltaTable(remote_dir, storage_options=storage_options)
    assert dt.version() == 2
    assert dt.to_pyarrow_table().shape == (arrow_table.num_rows, arrow_table.num_columns)

    # the previous table version should still exist
    dt.load_as_version(1)
    assert dt.to_pyarrow_table().shape == (arrow_table.num_rows * 2, arrow_table.num_columns)

    # `merge` should resolve to `append` bevavior
    write_delta_table(
        remote_dir,
        arrow_data(arrow_table, arrow_data_type),
        write_disposition="merge",
        storage_options=storage_options,
    )
    dt = DeltaTable(remote_dir, storage_options=storage_options)
    assert dt.version() == 3
    assert dt.to_pyarrow_table().shape == (arrow_table.num_rows * 2, arrow_table.num_columns)

    # add column in source table
    evolved_arrow_table = arrow_table.append_column(
        "new", pa.array([1 for _ in range(arrow_table.num_rows)])
    )
    assert (
        evolved_arrow_table.num_columns == arrow_table.num_columns + 1
    )  # ensure column was appendend

    # new column should be propagated to Delta table (schema evolution is supported)
    write_delta_table(
        remote_dir,
        arrow_data(evolved_arrow_table, arrow_data_type),
        write_disposition="append",
        storage_options=storage_options,
    )
    dt = DeltaTable(remote_dir, storage_options=storage_options)
    assert dt.version() == 4
    dt_arrow_table = dt.to_pyarrow_table()
    assert dt_arrow_table.shape == (arrow_table.num_rows * 3, evolved_arrow_table.num_columns)
    assert "new" in dt_arrow_table.schema.names
    assert dt_arrow_table.column("new").to_pylist() == [1, 1, None, None, None, None]

    # providing a subset of columns should lead to missing columns being null-filled
    write_delta_table(
        remote_dir,
        arrow_data(arrow_table, arrow_data_type),
        write_disposition="append",
        storage_options=storage_options,
    )
    dt = DeltaTable(remote_dir, storage_options=storage_options)
    assert dt.version() == 5
    dt_arrow_table = dt.to_pyarrow_table()
    assert dt_arrow_table.shape == (arrow_table.num_rows * 4, evolved_arrow_table.num_columns)
    assert dt_arrow_table.column("new").to_pylist() == [None, None, 1, 1, None, None, None, None]

    with pytest.raises(ValueError):
        # unsupported value for `write_disposition` should raise ValueError
        write_delta_table(
            remote_dir,
            arrow_data(arrow_table, arrow_data_type),
            write_disposition="foo",  # type:ignore[arg-type]
            storage_options=storage_options,
        )


def test_delta_hard_delete_conds_quotes_identifiers() -> None:
    bool_schema: TTableSchema = {
        "name": "Users",
        "columns": {
            "IsDeleted": {"name": "IsDeleted", "data_type": "bool", "hard_delete": True},
        },
    }
    assert _delta_hard_delete_conds(bool_schema, "IsDeleted") == (
        'source."IsDeleted" = true',
        '(source."IsDeleted" IS NULL OR source."IsDeleted" = false)',
    )

    ts_schema: TTableSchema = {
        "name": "Users",
        "columns": {
            'Deleted"At': {"name": 'Deleted"At', "data_type": "timestamp", "hard_delete": True},
        },
    }
    assert _delta_hard_delete_conds(ts_schema, 'Deleted"At') == (
        'source."Deleted""At" IS NOT NULL',
        'source."Deleted""At" IS NULL',
    )


@pytest.mark.parametrize("pk_col", ("UserCode", "User-Code", "User Code", 'User"Code'))
def test_merge_delta_table_quotes_primary_key_and_hard_delete(
    filesystem_client,
    pk_col: str,
) -> None:
    client, remote_dir = filesystem_client
    storage_options = deltalake_storage_options(
        client.config.credentials, client.config.deltalake_storage_options
    )
    hd_col = "Is-Deleted"
    val_col = "User-Name"

    initial = pa.table({pk_col: ["A1", "A2"], val_col: ["Alice", "Bob"], hd_col: [False, False]})
    write_delta_table(
        remote_dir, initial, write_disposition="append", storage_options=storage_options
    )
    dt = DeltaTable(remote_dir, storage_options=storage_options)

    update = pa.table(
        {
            pk_col: ["A1", "A2", "A3"],
            val_col: ["Alice", "Bob2", "Charlie"],
            hd_col: [True, False, False],
        }
    )
    schema = cast(
        TTableSchema,
        {
            "name": "Users",
            "x-merge-strategy": "upsert",
            "x-merge-skip-unchanged-rows": True,
            "columns": {
                pk_col: {"name": pk_col, "data_type": "text", "primary_key": True},
                val_col: {"name": val_col, "data_type": "text"},
                hd_col: {"name": hd_col, "data_type": "bool", "hard_delete": True},
            },
        },
    )

    escaped_pk = '"' + pk_col.replace('"', '""') + '"'
    with patch.object(dt, "merge", wraps=dt.merge) as merge_spy:
        merge_delta_table(dt, update, schema, "Users", streamed_exec=True)
        assert merge_spy.call_count == 1
        assert (
            merge_spy.call_args.kwargs["predicate"]
            == f"target.{escaped_pk} = source.{escaped_pk}"
        )

    rows = sorted(
        DeltaTable(remote_dir, storage_options=storage_options).to_pyarrow_table().to_pylist(),
        key=lambda r: r[pk_col],
    )
    assert rows == [
        {pk_col: "A2", val_col: "Bob2", hd_col: False},
        {pk_col: "A3", val_col: "Charlie", hd_col: False},
    ]


def test_merge_delta_table_quotes_nested_unique_column(filesystem_client) -> None:
    client, remote_dir = filesystem_client
    storage_options = deltalake_storage_options(
        client.config.credentials, client.config.deltalake_storage_options
    )
    unique_col = "Parent-Id"

    initial = pa.table({unique_col: ["P1", "P2"], "ItemValue": [1, 2]})
    write_delta_table(
        remote_dir, initial, write_disposition="append", storage_options=storage_options
    )
    dt = DeltaTable(remote_dir, storage_options=storage_options)

    update = pa.table({unique_col: ["P1", "P3"], "ItemValue": [10, 30]})
    schema = cast(
        TTableSchema,
        {
            "name": "Users__Items",
            "parent": "Users",
            "x-merge-strategy": "upsert",
            "columns": {
                unique_col: {"name": unique_col, "data_type": "text", "unique": True},
                "ItemValue": {"name": "ItemValue", "data_type": "bigint"},
            },
        },
    )

    with patch.object(dt, "merge", wraps=dt.merge) as merge_spy:
        merge_delta_table(dt, update, schema, "Users__Items", streamed_exec=True)
        assert merge_spy.call_count == 1
        assert (
            merge_spy.call_args.kwargs["predicate"]
            == 'target."Parent-Id" = source."Parent-Id"'
        )

    rows = sorted(
        DeltaTable(remote_dir, storage_options=storage_options).to_pyarrow_table().to_pylist(),
        key=lambda r: r[unique_col],
    )
    assert rows == [
        {unique_col: "P1", "ItemValue": 10},
        {unique_col: "P2", "ItemValue": 2},
        {unique_col: "P3", "ItemValue": 30},
    ]


def test_merge_delta_table_missing_nested_unique_column_raises(filesystem_client) -> None:
    client, remote_dir = filesystem_client
    storage_options = deltalake_storage_options(
        client.config.credentials, client.config.deltalake_storage_options
    )
    initial = pa.table({"ItemValue": [1]})
    write_delta_table(
        remote_dir, initial, write_disposition="append", storage_options=storage_options
    )
    dt = DeltaTable(remote_dir, storage_options=storage_options)
    schema = cast(
        TTableSchema,
        {
            "name": "Users__Items",
            "parent": "Users",
            "x-merge-strategy": "upsert",
            "columns": {
                "ItemValue": {"name": "ItemValue", "data_type": "bigint"},
            },
        },
    )

    with pytest.raises(ValueError, match="unique"):
        merge_delta_table(dt, initial, schema, "Users__Items", streamed_exec=True)
