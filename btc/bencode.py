"""Bencode: the encoding used by .torrent files and tracker replies (BEP 3)."""


def decode(data: bytes):
    try:
        value, end = _decode(data, 0)
    except (IndexError, RecursionError) as e:
        raise ValueError("bad bencode") from e
    if end != len(data):
        raise ValueError("trailing data after bencode value")
    return value


def decode_prefix(data: bytes, start: int = 0):
    """Decode one value at start and return (value, end). For messages that carry raw bytes after a dict."""
    try:
        return _decode(data, start)
    except (IndexError, RecursionError) as e:
        raise ValueError("bad bencode") from e


def raw_value(data: bytes, key: bytes) -> bytes:
    """Exact bytes of one value in a top-level dict. The info hash must use these, not a re-encode."""
    if data[:1] != b"d":
        raise ValueError("not a bencoded dict")
    i = 1
    while data[i:i + 1] != b"e":
        k, i = _decode(data, i)
        start = i
        _, i = _decode(data, i)
        if k == key:
            return data[start:i]
    raise KeyError(key)


def _decode(data: bytes, i: int):
    c = data[i:i + 1]
    if c == b"i":
        end = data.index(b"e", i)
        s = data[i + 1:end]
        if not s or s.startswith(b"-0") or (s.startswith(b"0") and s != b"0") or not s.lstrip(b"-").isdigit():
            raise ValueError(f"bad integer {s!r}")
        return int(s), end + 1
    if c == b"l":
        i += 1
        items = []
        while data[i:i + 1] != b"e":
            if i >= len(data):
                raise ValueError("unterminated list")
            item, i = _decode(data, i)
            items.append(item)
        return items, i + 1
    if c == b"d":
        i += 1
        d = {}
        while data[i:i + 1] != b"e":
            if i >= len(data):
                raise ValueError("unterminated dict")
            key, i = _decode(data, i)
            if not isinstance(key, bytes):
                raise ValueError("dict key is not a string")
            d[key], i = _decode(data, i)
        return d, i + 1
    if c.isdigit():
        colon = data.index(b":", i)
        if not data[i:colon].isdigit():
            raise ValueError("bad string length")
        start = colon + 1
        end = start + int(data[i:colon])
        if end > len(data):
            raise ValueError("string runs past end of data")
        return data[start:end], end
    raise ValueError(f"unexpected byte {c!r} at {i}")


def encode(value) -> bytes:
    if isinstance(value, bool):
        raise TypeError("bencode has no booleans")
    if isinstance(value, int):
        return b"i%de" % value
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, bytes):
        return b"%d:%s" % (len(value), value)
    if isinstance(value, list):
        return b"l" + b"".join(encode(v) for v in value) + b"e"
    if isinstance(value, dict):
        items = sorted((k.encode() if isinstance(k, str) else k, v) for k, v in value.items())
        return b"d" + b"".join(encode(k) + encode(v) for k, v in items) + b"e"
    raise TypeError(f"cannot bencode {type(value).__name__}")
