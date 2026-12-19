import io
import glob
import gzip
import mimetypes
import pathlib
import posixpath
from datetime import datetime, timezone  # noqa: I251
from email.utils import parsedate_to_datetime
from io import BytesIO
from typing import (
    Literal,
    cast,
    Tuple,
    Optional,
    Union,
    Iterator,
    Any,
    IO,
    Dict,
    Callable,
    Sequence,
    TYPE_CHECKING,
)
from urllib.parse import urlparse


from dlt import version
from dlt.common.typing import TypedDict, NotRequired
from dlt.common.configuration.specs import (
    GcpCredentials,
    AwsCredentials,
    AzureCredentials,
    HfCredentials,
    SFTPCredentials,
)
from dlt.common.exceptions import MissingDependencyException, ValueErrorWithKnownValues
from dlt.common.storages.configuration import (
    FileSystemCredentials,
    FilesystemConfiguration,
    make_fsspec_url,
)
from dlt.common.time import ensure_datetime_in_tz
from dlt.common.typing import DictStrAny
from dlt.common.utils import without_none
from dlt.common.warnings import make_moved_names_getattr

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem

if not TYPE_CHECKING:
    __getattr__ = make_moved_names_getattr(
        __name__,
        {
            "AbstractFileSystem": ("fsspec", "AbstractFileSystem"),
            "get_filesystem_class": ("fsspec", "get_filesystem_class"),
            "register_implementation": ("fsspec", "register_implementation"),
            "url_to_fs": ("fsspec.core", "url_to_fs"),
        },
        since="1.34.0",
    )


class FileItem(TypedDict):
    """A DataItem representing a file"""

    file_url: str
    file_name: str
    relative_path: str
    mime_type: str
    encoding: NotRequired[str]
    modification_date: datetime
    size_in_bytes: NotRequired[int]
    file_content: NotRequired[bytes]


def _http_mtime(f: DictStrAny) -> Optional[datetime]:
    """Reads `Last-Modified` which only `info()` responses carry, http listings have no mtime."""
    last_modified = f.get("Last-Modified")
    if last_modified is None:
        return None
    # an http date is not iso, only the email parser reads it
    return ensure_datetime_in_tz(parsedate_to_datetime(last_modified))


# Map of protocol to mtime resolver, returns None when the listing has no modification date
# we only need to support a small finite set of protocols
MTIME_DISPATCH: Dict[str, Callable[[DictStrAny], Optional[datetime]]] = {
    "s3": lambda f: ensure_datetime_in_tz(f["LastModified"]),
    "adl": lambda f: ensure_datetime_in_tz(f["LastModified"]),
    "az": lambda f: ensure_datetime_in_tz(f["last_modified"]),
    "gcs": lambda f: ensure_datetime_in_tz(f["updated"]),
    "hf": lambda f: ensure_datetime_in_tz(f["last_commit"]["date"]),
    "https": _http_mtime,
    "http": _http_mtime,
    "file": lambda f: ensure_datetime_in_tz(f["mtime"]),
    "memory": lambda f: ensure_datetime_in_tz(f["created"]),
    "gdrive": lambda f: ensure_datetime_in_tz(f["modifiedTime"]),
    "sftp": lambda f: ensure_datetime_in_tz(f["mtime"]),
}
# Support aliases
MTIME_DISPATCH["gs"] = MTIME_DISPATCH["gcs"]
MTIME_DISPATCH["s3a"] = MTIME_DISPATCH["s3"]
MTIME_DISPATCH["abfs"] = MTIME_DISPATCH["az"]
MTIME_DISPATCH["abfss"] = MTIME_DISPATCH["az"]

# Map of protocol to a filesystem type
CREDENTIALS_DISPATCH: Dict[str, Callable[[FilesystemConfiguration], DictStrAny]] = {
    "s3": lambda config: cast(AwsCredentials, config.credentials).to_s3fs_credentials(),
    "az": lambda config: cast(AzureCredentials, config.credentials).to_adlfs_credentials(),
    "gs": lambda config: cast(GcpCredentials, config.credentials).to_gcs_credentials(),
    "hf": lambda config: cast(HfCredentials, config.credentials).to_hffs_credentials(),
    "gdrive": lambda config: {"credentials": cast(GcpCredentials, config.credentials)},
    "sftp": lambda config: cast(SFTPCredentials, config.credentials).to_fsspec_credentials(),
}
CREDENTIALS_DISPATCH["adl"] = CREDENTIALS_DISPATCH["az"]
CREDENTIALS_DISPATCH["abfs"] = CREDENTIALS_DISPATCH["az"]
CREDENTIALS_DISPATCH["azure"] = CREDENTIALS_DISPATCH["az"]
CREDENTIALS_DISPATCH["abfss"] = CREDENTIALS_DISPATCH["az"]
CREDENTIALS_DISPATCH["gcs"] = CREDENTIALS_DISPATCH["gs"]

# Default kwargs for protocol
DEFAULT_KWARGS: Dict[str, Dict[str, Any]] = {
    # disable concurrent
    "az": {"max_concurrency": 1},
    # get last_commit info which includes last_commit.date
    "hf": {"expand_info": True},
}
DEFAULT_KWARGS["adl"] = DEFAULT_KWARGS["az"]
DEFAULT_KWARGS["abfs"] = DEFAULT_KWARGS["az"]
DEFAULT_KWARGS["azure"] = DEFAULT_KWARGS["az"]
DEFAULT_KWARGS["abfss"] = DEFAULT_KWARGS["az"]

AZURE_BLOB_STORAGE_PROTOCOLS = ["az", "azure", "adl", "abfss", "abfs"]
S3_PROTOCOLS = ["s3", "s3a"]
GCS_PROTOCOLS = ["gs", "gcs"]


def fsspec_filesystem(
    protocol: str,
    credentials: FileSystemCredentials = None,
    kwargs: Optional[DictStrAny] = None,
    client_kwargs: Optional[DictStrAny] = None,
    config_kwargs: Optional[DictStrAny] = None,
) -> Tuple["AbstractFileSystem", str]:
    """Instantiates an authenticated fsspec `FileSystem` for a given `protocol` and credentials.

    Please supply credentials instance corresponding to the protocol.
    The `protocol` is just the code name of the filesystem i.e.:
    * s3
    * az, abfs, abfss, adl, azure
    * gcs, gs

    also see filesystem_from_config
    """
    return fsspec_from_config(
        FilesystemConfiguration(
            protocol,
            credentials,
            kwargs=kwargs,
            client_kwargs=client_kwargs,
            config_kwargs=config_kwargs,
        )
    )


def prepare_fsspec_args(config: FilesystemConfiguration) -> DictStrAny:
    """Prepare arguments for fsspec filesystem constructor.

    Args:
        config (FilesystemConfiguration): The filesystem configuration.

    Returns:
        DictStrAny: The arguments for the fsspec filesystem constructor.
    """
    protocol = config.protocol
    # never use listing caches
    fs_kwargs: DictStrAny = {
        "use_listings_cache": config.read_only,
        "listings_expiry_time": 60.0,
        "skip_instance_cache": False,
    }
    credentials = CREDENTIALS_DISPATCH.get(protocol, lambda _: {})(config)

    if protocol == "gdrive":
        from fsspec import register_implementation

        from dlt.common.storages.fsspecs.google_drive import GoogleDriveFileSystem

        register_implementation("gdrive", GoogleDriveFileSystem, "GoogleDriveFileSystem")

    fs_kwargs.update(DEFAULT_KWARGS.get(protocol, {}))

    if protocol in ("https", "http", "sftp"):
        fs_kwargs.clear()

    if config.kwargs is not None:
        fs_kwargs.update(config.kwargs)
    if config.client_kwargs is not None:
        fs_kwargs["client_kwargs"] = config.client_kwargs

    if "client_kwargs" in fs_kwargs and "client_kwargs" in credentials:
        fs_kwargs["client_kwargs"].update(credentials.pop("client_kwargs"))

    if "config_kwargs" in fs_kwargs and "config_kwargs" in credentials:
        fs_kwargs["config_kwargs"].update(credentials.pop("config_kwargs"))

    fs_kwargs.update(without_none(credentials))
    return fs_kwargs


def fsspec_from_config(config: FilesystemConfiguration) -> Tuple["AbstractFileSystem", str]:
    """Instantiates an authenticated fsspec `FileSystem` from `config` argument.

    Authenticates following filesystems:
    * s3
    * az, abfs, abfss, adl, azure
    * gcs, gs
    * sftp
    * hf

    All other filesystems are not authenticated

    Returns: (fsspec filesystem, normalized url)
    """
    # fsspec loads asyncio and its registry, import it only when a filesystem is created
    from fsspec import get_filesystem_class
    from fsspec.core import url_to_fs

    fs_kwargs = prepare_fsspec_args(config)

    try:
        # first get the class to check the protocol
        fs_cls = get_filesystem_class(config.protocol)
        if fs_cls.protocol == "abfs":
            url = urlparse(config.bucket_url)
            # if storage account is present in bucket_url and in credentials, az fsspec will fail
            # account name is detected for blob.core.windows.net and dfs.core.windows.net hosts
            if url.username and (
                url.hostname.endswith("blob.core.windows.net")
                or url.hostname.endswith("dfs.core.windows.net")
            ):
                fs_kwargs.pop("account_name")
        return url_to_fs(config.bucket_url, **fs_kwargs)  # type: ignore
    except ImportError as e:
        raise MissingDependencyException(
            "filesystem", [f"{version.DLT_PKG_NAME}[{config.protocol}]"]
        ) from e


class FileItemDict(DictStrAny):
    """A FileItem dictionary with additional methods to get fsspec filesystem, open and read files."""

    def __init__(
        self,
        mapping: FileItem,
        fsspec: "AbstractFileSystem" = None,
    ):
        """Create a dictionary with the filesystem client.

        Args:
            mapping (FileItem): The file item TypedDict.
            credentials (Optional[FileSystemCredentials], optional): The credentials to the
                filesystem. Defaults to None.
        """
        self._fsspec = fsspec
        super().__init__(**mapping)

    @property
    def fsspec(self) -> "AbstractFileSystem":
        """The filesystem client is based on the given credentials.

        Returns:
            AbstractFileSystem: The fsspec client.
        """
        return self._fsspec

    @property
    def local_file_path(self) -> str:
        """Gets a valid local filesystem path from file:// scheme.
        Supports POSIX/Windows/UNC paths

        Returns:
            str: local filesystem path
        """
        return FilesystemConfiguration.make_local_path(self["file_url"])

    def open(  # noqa: A003
        self,
        mode: str = "rb",
        compression: Literal["auto", "disable", "enable"] = "auto",
        **kwargs: Any,
    ) -> IO[Any]:
        """Open the file as a fsspec file.

        This method opens the file represented by this dictionary as a file-like object using
        the fsspec library.

        Args:
            mode (Optional[str]): Open mode.
            compression (Optional[str]): A flag to enable/disable compression.
                Can have one of three values: "disable" - no compression applied,
                "enable" - gzip compression applied, "auto" (default) -
                compression applied only for files compressed with gzip.
            **kwargs (Any): The arguments to pass to the fsspec open function.

        Returns:
            IOBase: The fsspec file.
        """
        if compression == "auto":
            compression_arg = "gzip" if self.get("encoding") == "gzip" else None
        elif compression == "enable":
            compression_arg = "gzip"
        elif compression == "disable":
            compression_arg = None
        else:
            raise ValueErrorWithKnownValues(
                "compression", compression, ["auto", "enable", "disable"]
            )

        # if the user has already extracted the content, we use it so there is no need to
        # download the file again.
        if "file_content" in self:
            content = (
                gzip.decompress(self["file_content"])
                if compression_arg == "gzip"
                else self["file_content"]
            )
            bytes_io = BytesIO(content)

            if "t" not in mode:
                return bytes_io
            text_kwargs = {
                k: kwargs.pop(k) for k in ["encoding", "errors", "newline"] if k in kwargs
            }
            return io.TextIOWrapper(
                bytes_io,
                **text_kwargs,
            )
        # `FileItemDict` kwarg `fsspec` is `Optional`. If `fsspec=None` this code branch
        # will fail.
        else:
            if "file" in self.fsspec.protocol:
                # use native local file path to open file:// uris
                file_url = self.local_file_path
            else:
                file_url = self["file_url"]
            return self.fsspec.open(  # type: ignore[no-any-return]
                file_url, mode=mode, compression=compression_arg, **kwargs
            )

    def read_bytes(self) -> bytes:
        """Read the file content.

        Returns:
            bytes: The file content.
        """
        if "file_content" in self and self["file_content"] is not None:
            return self["file_content"]  # type: ignore
        else:
            with self.open(mode="rb", compression="disable") as f:
                return f.read()  # type: ignore[no-any-return]


def guess_mime_type(file_name: str) -> Sequence[str]:
    type_ = list(mimetypes.guess_type(posixpath.basename(file_name), strict=False))

    if not type_[0]:
        type_[0] = "application/" + (posixpath.splitext(file_name)[1][1:] or "octet-stream")

    return type_


def glob_files(
    fs_client: "AbstractFileSystem",
    bucket_url: str,
    file_glob: str = "**",
    fetch_file_info: bool = False,
) -> Iterator[FileItem]:
    """Get the files from the filesystem client.

    Args:
        fs_client (AbstractFileSystem): The filesystem client.
        bucket_url (str): The url to the bucket.
        file_glob (str): A glob for the filename filter.
        fetch_file_info (bool): Calls `info` on each listed file that the listing reports no size
            or modification date for, at the cost of one request per file. Defaults to False.

    Returns:
        Iterable[FileItem]: The list of files.
    """
    is_local_fs = "file" in fs_client.protocol
    if is_local_fs and FilesystemConfiguration.is_local_path(bucket_url):
        bucket_url = FilesystemConfiguration.make_file_url(bucket_url)
    bucket_url_parsed = urlparse(bucket_url)

    if is_local_fs:
        root_dir = FilesystemConfiguration.make_local_path(bucket_url)
        # use a Python glob to get files
        files = glob.glob(str(pathlib.Path(root_dir).joinpath(file_glob)), recursive=True)
        glob_result = {file: fs_client.info(file) for file in files}
    else:
        # convert to fs_path
        root_dir = fs_client._strip_protocol(bucket_url)
        filter_url = posixpath.join(root_dir, file_glob)
        # for `hf` we need to invalidate the cache to ensure fresh data (not sure why, maybe their
        # fsspec impl does not invalidate cache like other fsspec impls)
        if fs_client.protocol == "hf":
            fs_client.invalidate_cache(filter_url)
        glob_result = fs_client.glob(filter_url, detail=True)
        if isinstance(glob_result, list):
            raise NotImplementedError(
                "Cannot request details when using fsspec.glob. For adlfs (Azure) please use"
                " version 2023.9.0 or later"
            )

    scheme = bucket_url_parsed.scheme

    for file, md in glob_result.items():
        if md["type"] != "file":
            continue
        size, modification_date = md.get("size"), MTIME_DISPATCH[scheme](md)
        # if mtime or size are not available, get info for particular file
        if fetch_file_info and (size is None or modification_date is None):
            md = fs_client.info(file)
            size, modification_date = md.get("size"), MTIME_DISPATCH[scheme](md)
        if modification_date is None:
            modification_date = datetime.now(timezone.utc)

        # relative paths are always POSIX
        if is_local_fs:
            # use OS pathlib for local paths
            loc_path = pathlib.Path(file)
            file_name = loc_path.name
            rel_path = loc_path.relative_to(root_dir).as_posix()
            file_url = FilesystemConfiguration.make_file_url(file)
        else:
            file_name = posixpath.basename(file)
            rel_path = posixpath.relpath(file, root_dir)
            file_url = make_fsspec_url(scheme, file, bucket_url)

        mime_type, encoding = guess_mime_type(rel_path)
        file_item = FileItem(
            file_name=file_name,
            relative_path=rel_path,
            file_url=file_url,
            mime_type=mime_type,
            modification_date=modification_date,
        )
        if size is not None:
            file_item["size_in_bytes"] = int(size)
        if encoding is not None:
            file_item["encoding"] = encoding
        yield file_item
