import pytest

from btc import bencode


def test_round_trip():
    value = {b"a": [1, -2, b"xyz", []], b"b": {b"c": 0}, b"empty": b""}
    raw = bencode.encode(value)
    assert raw == b"d1:ali1ei-2e3:xyzlee1:bd1:ci0ee5:empty0:e"
    assert bencode.decode(raw) == value


def test_encode_sorts_keys():
    assert bencode.encode({"b": 1, "a": 2}) == b"d1:ai2e1:bi1ee"


@pytest.mark.parametrize("bad", [b"i01e", b"i-0e", b"ie", b"i1", b"5:abc", b"l", b"d1:a", b"di1ei2ee", b"x", b"i1ei2e", b"-1:a"])
def test_rejects_bad_input(bad):
    with pytest.raises(ValueError):
        bencode.decode(bad)


def test_raw_value_keeps_original_bytes():
    # keys out of order: a re-encode would change the bytes, raw_value must not
    raw = b"d4:infod1:bi1e1:ai2ee3:zzzi0ee"
    assert bencode.raw_value(raw, b"info") == b"d1:bi1e1:ai2ee"
