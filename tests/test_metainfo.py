import hashlib

import pytest

from btc import bencode, metainfo
from helpers import make_torrent


def test_multi_file():
    raw, _ = make_torrent({"a.txt": b"x" * 10, "sub/b.bin": b"y" * 25}, piece_length=16)
    t = metainfo.parse(raw)
    assert t.name == "demo"
    assert t.total_length == 35
    assert len(t.pieces) == 3 and t.piece_size(2) == 3
    assert [(p.as_posix(), n) for p, n in t.files] == [("demo/a.txt", 10), ("demo/sub/b.bin", 25)]
    assert t.info_hash == hashlib.sha1(bencode.encode(bencode.decode(raw)[b"info"])).digest()
    assert t.trackers == ["http://127.0.0.1:1/announce"]


def test_single_file():
    raw, _ = make_torrent({"only": b"z" * 5}, piece_length=4, name="file.iso")
    t = metainfo.parse(raw)
    assert [(p.as_posix(), n) for p, n in t.files] == [("file.iso", 5)]


@pytest.mark.parametrize("path", ["../evil", "sub/../../evil", "/etc/passwd"])
def test_rejects_paths_that_escape(path):
    raw, _ = make_torrent({"ok": b"a", path: b"b"}, piece_length=4)
    with pytest.raises(ValueError):
        metainfo.parse(raw)


def test_rejects_wrong_piece_count():
    raw, _ = make_torrent({"only": b"z" * 5}, piece_length=4)
    meta = bencode.decode(raw)
    meta[b"info"][b"pieces"] = meta[b"info"][b"pieces"][:20]
    with pytest.raises(ValueError):
        metainfo.parse(bencode.encode(meta))


def test_missing_field_is_value_error():
    with pytest.raises(ValueError):
        metainfo.parse(bencode.encode({"info": {"name": "x"}}))
