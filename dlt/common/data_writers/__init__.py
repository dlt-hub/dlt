from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.data_writers.writers import (
        DataWriter,
        TDataItemFormat,
        FileWriterSpec,
        create_import_spec,
        resolve_best_writer_spec,
        get_best_writer_spec,
        is_native_writer,
    )
    from dlt.common.data_writers.buffered import BufferedDataWriter, new_file_id
    from dlt.common.data_writers.escape import (
        escape_redshift_literal,
        escape_redshift_identifier,
        escape_hive_identifier,
    )

_LAZY_NAMES: TLazyNames = {
    "DataWriter": ("dlt.common.data_writers.writers", "DataWriter"),
    "TDataItemFormat": ("dlt.common.data_writers.writers", "TDataItemFormat"),
    "FileWriterSpec": ("dlt.common.data_writers.writers", "FileWriterSpec"),
    "create_import_spec": ("dlt.common.data_writers.writers", "create_import_spec"),
    "resolve_best_writer_spec": ("dlt.common.data_writers.writers", "resolve_best_writer_spec"),
    "get_best_writer_spec": ("dlt.common.data_writers.writers", "get_best_writer_spec"),
    "is_native_writer": ("dlt.common.data_writers.writers", "is_native_writer"),
    "BufferedDataWriter": ("dlt.common.data_writers.buffered", "BufferedDataWriter"),
    "new_file_id": ("dlt.common.data_writers.buffered", "new_file_id"),
    "escape_redshift_literal": ("dlt.common.data_writers.escape", "escape_redshift_literal"),
    "escape_redshift_identifier": ("dlt.common.data_writers.escape", "escape_redshift_identifier"),
    "escape_hive_identifier": ("dlt.common.data_writers.escape", "escape_hive_identifier"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)

__all__ = [
    "DataWriter",
    "FileWriterSpec",
    "create_import_spec",
    "resolve_best_writer_spec",
    "get_best_writer_spec",
    "is_native_writer",
    "TDataItemFormat",
    "BufferedDataWriter",
    "new_file_id",
    "escape_redshift_literal",
    "escape_redshift_identifier",
    "escape_hive_identifier",
]
