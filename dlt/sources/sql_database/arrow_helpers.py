from typing import Any, Sequence

from dlt.common.schema.typing import TTableSchemaColumns
from dlt.common.configuration.container import Container
from dlt.common.destination import DestinationCapabilitiesContext


def row_tuples_to_arrow(
    rows: Sequence[Any],
    columns: TTableSchemaColumns = None,
    tz: str = None,
) -> Any:
    """Converts `column_schema` to arrow schema using `caps` and `tz`. `caps` are injected from the container - which
    is always the case if run within the pipeline. This will generate arrow schema compatible with the destination.
    Otherwise generic capabilities are used
    """
    from dlt.common.libs.pyarrow import row_tuples_to_arrow as _row_tuples_to_arrow

    return _row_tuples_to_arrow(
        rows=rows,
        caps=Container().get(DestinationCapabilitiesContext)
        or DestinationCapabilitiesContext.generic_capabilities(),
        columns=columns,
        tz=tz,
        safe_arrow_conversion=True,
    )


def cast_arrow_to_columns(table: Any, columns: TTableSchemaColumns, tz: str) -> Any:
    """Casts an arrow table to the types that `row_tuples_to_arrow` creates from hints in `columns`.

    Columns without a `data_type` hint keep the type of the database driver, except UUIDs which are
    always text.
    """
    from dlt.common.libs.pyarrow import (
        cast_arrow_as_columns_schema,
        convert_uuids_to_string,
        set_plus0000_timezone_to_utc,
    )

    binary_columns = [name for name, hint in columns.items() if hint.get("data_type") == "binary"]
    return cast_arrow_as_columns_schema(
        convert_uuids_to_string(set_plus0000_timezone_to_utc(table), exclude=binary_columns),
        # fields are nullable unless the hint says otherwise, whatever the driver reports
        columns={name: {"nullable": True, **columns.get(name, {})} for name in table.column_names},
        caps=Container().get(DestinationCapabilitiesContext)
        or DestinationCapabilitiesContext.generic_capabilities(),
        tz=tz,
        safe_arrow_conversion=True,
        # `row_tuples_to_arrow` truncates Python times and timestamps
        allow_time_truncate=True,
    )
