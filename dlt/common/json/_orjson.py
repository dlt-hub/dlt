from typing import IO, Any, Optional, Union
import meteorjson as orjson  # noqa: I251

from dlt.common.json import (
    custom_pua_encode,
    custom_pua_decode_nested,
    custom_encode,
    custom_encode_datetimes,
    set_custom_encoder_impl,
    DatetimeEncoder,
    TPuaDecoders,
    DECODERS,
)
from dlt.common.typing import AnyFun

# `meteorjson` is a drop-in fork of `orjson`; keep the legacy name for compatibility.
_impl_name = "orjson"

set_custom_encoder = set_custom_encoder_impl


def _dumps(
    obj: Any, sort_keys: bool, pretty: bool, default: AnyFun = custom_encode, options: int = 0
) -> bytes:
    options = options | orjson.OPT_NON_STR_KEYS
    if pretty:
        options |= orjson.OPT_INDENT_2
    if sort_keys:
        options |= orjson.OPT_SORT_KEYS
    return orjson.dumps(obj, default=default, option=options)


def dump(obj: Any, fp: IO[bytes], sort_keys: bool = False, pretty: bool = False) -> None:
    fp.write(_dumps(obj, sort_keys, pretty))


def typed_dump(obj: Any, fp: IO[bytes], pretty: bool = False) -> None:
    fp.write(typed_dumpb(obj, pretty=pretty))


def typed_dumpb(obj: Any, sort_keys: bool = False, pretty: bool = False) -> bytes:
    return _dumps(obj, sort_keys, pretty, custom_pua_encode, orjson.OPT_PASSTHROUGH_DATETIME)


def typed_dumps(obj: Any, sort_keys: bool = False, pretty: bool = False) -> str:
    return typed_dumpb(obj, sort_keys, pretty).decode("utf-8")


def typed_loads(s: str) -> Any:
    return custom_pua_decode_nested(loads(s))


def typed_loadb(s: Union[bytes, bytearray, memoryview], decoders: TPuaDecoders = DECODERS) -> Any:
    return custom_pua_decode_nested(loadb(s), decoders)


def dumps(
    obj: Any,
    sort_keys: bool = False,
    pretty: bool = False,
    utc_z: bool = False,
    datetime_encoder: Optional[DatetimeEncoder] = None,
) -> str:
    options = orjson.OPT_UTC_Z if utc_z else 0
    default = custom_encode
    if datetime_encoder:
        # orjson renders datetimes, dates and times itself unless they pass through to `default`
        options |= orjson.OPT_PASSTHROUGH_DATETIME
        default = custom_encode_datetimes(datetime_encoder)
    return _dumps(obj, sort_keys, pretty, default, options).decode("utf-8")


def dumpb(obj: Any, sort_keys: bool = False, pretty: bool = False) -> bytes:
    return _dumps(obj, sort_keys, pretty)


def load(fp: IO[bytes]) -> Any:
    return orjson.loads(fp.read())


def loads(s: str) -> Any:
    return orjson.loads(s.encode("utf-8"))


def loadb(s: Union[bytes, bytearray, memoryview]) -> Any:
    return orjson.loads(s)
