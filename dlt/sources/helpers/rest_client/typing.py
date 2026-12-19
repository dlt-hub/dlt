from typing import (
    TYPE_CHECKING,
    List,
    Dict,
    Union,
    Literal,
    Callable,
    Any,
)

from dlt.common.warnings import make_moved_names_getattr

if TYPE_CHECKING:
    from requests import Response
else:
    __getattr__ = make_moved_names_getattr(
        __name__, {"Response": ("requests", "Response")}, since="1.33.0"
    )


TApiKeyLocation = Literal["header", "cookie", "query", "param"]  # Alias for scheme "in" field
HTTPMethodBasic = Literal["GET", "POST"]
HTTPMethodExtended = Literal["PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]
HTTPMethod = Union[HTTPMethodBasic, HTTPMethodExtended]
HookFunction = Callable[["Response", Any, Any], None]
HookEvent = Union[HookFunction, List[HookFunction]]
Hooks = Dict[str, HookEvent]
