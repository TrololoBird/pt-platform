"""Unified JSON codec backed exclusively by meteorjson."""

from __future__ import annotations

from typing import Any

import meteorjson

JSONDecodeError = meteorjson.JSONDecodeError
JSONEncodeError = meteorjson.JSONEncodeError

_BASE_OPTIONS = (
    meteorjson.OPT_SERIALIZE_DATACLASS
    | meteorjson.OPT_SERIALIZE_NUMPY
    | meteorjson.OPT_SERIALIZE_UUID
)


def _default(obj: object) -> Any:
    type_name = type(obj).__name__
    asdict_fn = getattr(obj, "_asdict", None)
    if isinstance(obj, tuple) and callable(asdict_fn):
        return asdict_fn()
    raise TypeError(f"Type is not JSON serializable: {type_name}")


def dumps_bytes(
    obj: Any,
    *,
    sort_keys: bool = False,
    indent: bool = False,
) -> bytes:
    """Serialize *obj* to UTF-8 JSON bytes using meteorjson."""
    option = _BASE_OPTIONS
    if sort_keys:
        option |= meteorjson.OPT_SORT_KEYS
    if indent:
        option |= meteorjson.OPT_INDENT_2
    return meteorjson.dumps(obj, option=option, default=_default)


def dumps_str(
    obj: Any,
    *,
    sort_keys: bool = False,
    indent: bool = False,
) -> str:
    """Serialize *obj* to a JSON string using meteorjson."""
    return dumps_bytes(obj, sort_keys=sort_keys, indent=indent).decode("utf-8")


def loads(data: bytes | bytearray | memoryview | str) -> Any:
    """Deserialize JSON from bytes/memoryview/str using meteorjson."""
    return meteorjson.loads(data)
