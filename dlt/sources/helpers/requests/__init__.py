from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from tenacity import RetryError
    from requests import (
        Request,
        Response,
        ConnectionError,
        ConnectTimeout,
        FileModeWarning,
        HTTPError,
        ReadTimeout,
        RequestException,
        Timeout,
        TooManyRedirects,
        URLRequired,
    )
    from requests.exceptions import ChunkedEncodingError
    from dlt.sources.helpers.requests.retry import (
        client,
        get,
        post,
        put,
        patch,
        delete,
        options,
        head,
        request,
        init,
        Client,
    )
    from dlt.sources.helpers.requests.session import Session

# importing `retry` creates the default `client`
_LAZY_NAMES: TLazyNames = {
    "RetryError": ("tenacity", "RetryError"),
    "Request": ("requests", "Request"),
    "Response": ("requests", "Response"),
    "ConnectionError": ("requests", "ConnectionError"),
    "ConnectTimeout": ("requests", "ConnectTimeout"),
    "FileModeWarning": ("requests", "FileModeWarning"),
    "HTTPError": ("requests", "HTTPError"),
    "ReadTimeout": ("requests", "ReadTimeout"),
    "RequestException": ("requests", "RequestException"),
    "Timeout": ("requests", "Timeout"),
    "TooManyRedirects": ("requests", "TooManyRedirects"),
    "URLRequired": ("requests", "URLRequired"),
    "ChunkedEncodingError": ("requests.exceptions", "ChunkedEncodingError"),
    "client": ("dlt.sources.helpers.requests.retry", "client"),
    "get": ("dlt.sources.helpers.requests.retry", "get"),
    "post": ("dlt.sources.helpers.requests.retry", "post"),
    "put": ("dlt.sources.helpers.requests.retry", "put"),
    "patch": ("dlt.sources.helpers.requests.retry", "patch"),
    "delete": ("dlt.sources.helpers.requests.retry", "delete"),
    "options": ("dlt.sources.helpers.requests.retry", "options"),
    "head": ("dlt.sources.helpers.requests.retry", "head"),
    "request": ("dlt.sources.helpers.requests.retry", "request"),
    "init": ("dlt.sources.helpers.requests.retry", "init"),
    "Client": ("dlt.sources.helpers.requests.retry", "Client"),
    "Session": ("dlt.sources.helpers.requests.session", "Session"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(
        __name__, _LAZY_NAMES, moved_to="dlt.sources.helpers.requests.retry"
    )


__all__ = [
    "client",
    "get",
    "post",
    "put",
    "patch",
    "delete",
    "options",
    "head",
    "request",
    "init",
    "Session",
    "Request",
    "Response",
    "ConnectionError",
    "ConnectTimeout",
    "FileModeWarning",
    "HTTPError",
    "ReadTimeout",
    "RequestException",
    "Timeout",
    "TooManyRedirects",
    "URLRequired",
    "ChunkedEncodingError",
    "Client",
    "RetryError",
]
