from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.sources.helpers.rest_client.auth import AuthConfigBase
    from dlt.sources.helpers.rest_client.client import PageData, RESTClient, paginate
    from dlt.sources.helpers.rest_client.paginators import BasePaginator
    from dlt.sources.helpers.rest_client.typing import HTTPMethodBasic, Hooks

_LAZY_NAMES: TLazyNames = {
    "AuthConfigBase": ("dlt.sources.helpers.rest_client.auth", "AuthConfigBase"),
    "PageData": ("dlt.sources.helpers.rest_client.client", "PageData"),
    "RESTClient": ("dlt.sources.helpers.rest_client.client", "RESTClient"),
    "paginate": ("dlt.sources.helpers.rest_client.client", "paginate"),
    "BasePaginator": ("dlt.sources.helpers.rest_client.paginators", "BasePaginator"),
    "HTTPMethodBasic": ("dlt.sources.helpers.rest_client.typing", "HTTPMethodBasic"),
    "Hooks": ("dlt.sources.helpers.rest_client.typing", "Hooks"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(
        __name__, _LAZY_NAMES, moved_to="dlt.sources.helpers.rest_client.client"
    )
