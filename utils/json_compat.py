try:
    import orjson
except ImportError:  # pragma: no cover - depends on optional runtime deps
    orjson = None

try:
    import ujson
except ImportError:  # pragma: no cover - depends on optional runtime deps
    ujson = None

import json


def dumps(obj, *, indent: int | None = None, ensure_ascii: bool = False,
          separators=None, default=None) -> str:
    if orjson is not None:
        option = 0
        if indent:
            option |= orjson.OPT_INDENT_2
        if default is None:
            return orjson.dumps(obj, option=option).decode("utf-8")
        return orjson.dumps(obj, option=option, default=default).decode("utf-8")
    if ujson is not None:
        return ujson.dumps(obj, indent=indent, ensure_ascii=ensure_ascii)
    return json.dumps(
        obj,
        indent=indent,
        ensure_ascii=ensure_ascii,
        separators=separators,
        default=default,
    )


def loads(data):
    if not data:
        return {}
    if isinstance(data, bytes):
        raw = data
    else:
        raw = data.encode("utf-8") if orjson is not None else data
    if orjson is not None:
        return orjson.loads(raw)
    if ujson is not None:
        return ujson.loads(data)
    return json.loads(data)


def dump(obj, fp, *, indent: int | None = None, ensure_ascii: bool = False, default=None):
    fp.write(dumps(obj, indent=indent, ensure_ascii=ensure_ascii, default=default))


def load(fp):
    return loads(fp.read())
