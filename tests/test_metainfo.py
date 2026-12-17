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


@pytest.mark.parametrize("path, saved", [
    ("C:../evil.exe", "demo/C_/evil.exe"),  # "C:.." is a drive path on Windows; it becomes a plain folder "C_"
    ("C:evil", "demo/C_evil"),
    ("CON", "demo/_CON"),
    ("nul.txt", "demo/_nul.txt"),
    ("what? a:b*.txt", "demo/what_ a_b_.txt"),
    ("trailing. ", "demo/trailing"),
])
def test_windows_names_stay_inside_the_output_folder(monkeypatch, path, saved):
    monkeypatch.setattr(metainfo, "WINDOWS", True)
    raw, _ = make_torrent({"ok": b"a", path: b"b"}, piece_length=4)
    t = metainfo.parse(raw)
    rel = t.files[1][0]
    assert rel.as_posix() == saved
    assert not rel.drive and not rel.is_absolute() and ".." not in rel.parts


def test_windows_names_stay_as_they_are_elsewhere(monkeypatch):
    monkeypatch.setattr(metainfo, "WINDOWS", False)
    raw, _ = make_torrent({"ok": b"a", "Movie: Part 2.mkv": b"b"}, piece_length=4)
    assert metainfo.parse(raw).files[1][0].as_posix() == "demo/Movie: Part 2.mkv"


def test_rejects_two_files_saved_to_the_same_place(monkeypatch):
    monkeypatch.setattr(metainfo, "WINDOWS", True)
    raw, _ = make_torrent({"a:b": b"a", "a?b": b"b"}, piece_length=4)
    with pytest.raises(ValueError, match="same place"):
        metainfo.parse(raw)


def test_private_flag():
    assert metainfo.parse(make_torrent({"only": b"z" * 5}, 4, private=True)[0]).private
    assert not metainfo.parse(make_torrent({"only": b"z" * 5}, 4)[0]).private
