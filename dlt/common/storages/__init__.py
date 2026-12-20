from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.storages.file_storage import FileStorage
    from dlt.common.storages.versioned_storage import VersionedStorage
    from dlt.common.storages.schema_storage import SchemaStorage
    from dlt.common.storages.live_schema_storage import LiveSchemaStorage
    from dlt.common.storages.normalize_storage import NormalizeStorage
    from dlt.common.storages.load_package import (
        ParsedLoadJobFileName,
        LoadJobInfo,
        LoadPackageInfo,
        PackageStorage,
        TPackageJobState,
        create_load_id,
    )
    from dlt.common.storages.data_item_storage import DataItemStorage
    from dlt.common.storages.load_storage import LoadStorage
    from dlt.common.storages.configuration import (
        LoadStorageConfiguration,
        NormalizeStorageConfiguration,
        SchemaStorageConfiguration,
        TSchemaFileFormat,
        FilesystemConfiguration,
        WithLocalFiles,
        FilesystemConfigurationWithLocalFiles,
    )
    from dlt.common.storages.fsspec_filesystem import fsspec_from_config, fsspec_filesystem

_LAZY_NAMES: TLazyNames = {
    "FileStorage": ("dlt.common.storages.file_storage", "FileStorage"),
    "VersionedStorage": ("dlt.common.storages.versioned_storage", "VersionedStorage"),
    "SchemaStorage": ("dlt.common.storages.schema_storage", "SchemaStorage"),
    "LiveSchemaStorage": ("dlt.common.storages.live_schema_storage", "LiveSchemaStorage"),
    "NormalizeStorage": ("dlt.common.storages.normalize_storage", "NormalizeStorage"),
    "ParsedLoadJobFileName": ("dlt.common.storages.load_package", "ParsedLoadJobFileName"),
    "LoadJobInfo": ("dlt.common.storages.load_package", "LoadJobInfo"),
    "LoadPackageInfo": ("dlt.common.storages.load_package", "LoadPackageInfo"),
    "PackageStorage": ("dlt.common.storages.load_package", "PackageStorage"),
    "TPackageJobState": ("dlt.common.storages.load_package", "TPackageJobState"),
    "create_load_id": ("dlt.common.storages.load_package", "create_load_id"),
    "DataItemStorage": ("dlt.common.storages.data_item_storage", "DataItemStorage"),
    "LoadStorage": ("dlt.common.storages.load_storage", "LoadStorage"),
    "LoadStorageConfiguration": ("dlt.common.storages.configuration", "LoadStorageConfiguration"),
    "NormalizeStorageConfiguration": (
        "dlt.common.storages.configuration",
        "NormalizeStorageConfiguration",
    ),
    "SchemaStorageConfiguration": (
        "dlt.common.storages.configuration",
        "SchemaStorageConfiguration",
    ),
    "TSchemaFileFormat": ("dlt.common.storages.configuration", "TSchemaFileFormat"),
    "FilesystemConfiguration": ("dlt.common.storages.configuration", "FilesystemConfiguration"),
    "WithLocalFiles": ("dlt.common.storages.configuration", "WithLocalFiles"),
    "FilesystemConfigurationWithLocalFiles": (
        "dlt.common.storages.configuration",
        "FilesystemConfigurationWithLocalFiles",
    ),
    "fsspec_from_config": ("dlt.common.storages.fsspec_filesystem", "fsspec_from_config"),
    "fsspec_filesystem": ("dlt.common.storages.fsspec_filesystem", "fsspec_filesystem"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


__all__ = [
    "FileStorage",
    "VersionedStorage",
    "SchemaStorage",
    "LiveSchemaStorage",
    "NormalizeStorage",
    "LoadStorage",
    "DataItemStorage",
    "LoadStorageConfiguration",
    "NormalizeStorageConfiguration",
    "SchemaStorageConfiguration",
    "TSchemaFileFormat",
    "FilesystemConfiguration",
    "WithLocalFiles",
    "FilesystemConfigurationWithLocalFiles",
    "ParsedLoadJobFileName",
    "LoadJobInfo",
    "LoadPackageInfo",
    "PackageStorage",
    "TPackageJobState",
    "create_load_id",
    "fsspec_from_config",
    "fsspec_filesystem",
]
