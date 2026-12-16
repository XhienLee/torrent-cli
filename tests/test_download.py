import asyncio
import io
import os
import struct
import time
import urllib.parse

import pytest

from btc import download, metainfo, peer
from helpers import FakeTracker, fake_peer, make_torrent


def test_storage_writes_piece_across_two_files(tmp_path):
    raw, data = make_torrent({"a": b"1" * 5, "b": b"2" * 7}, piece_length=8)
    store = download.Storage(metainfo.parse(raw), tmp_path)
    store.write(0, data[:8])   # 5 bytes into a, 3 into b
    store.write(8, data[8:])   # short last piece
    assert (tmp_path / "demo/a").read_bytes() == b"1" * 5
    assert (tmp_path / "demo/b").read_bytes() == b"2" * 7


def test_read_message_handles_split_and_joined_reads():
    async def go():
        stream = peer.message(peer.UNCHOKE) + struct.pack(">I", 0) + peer.message(peer.HAVE, struct.pack(">I", 7))
        reader = asyncio.StreamReader()
        for b in stream:  # one byte at a time, like a slow TCP stream
            reader.feed_data(bytes([b]))
        return [await peer.read_message(reader) for _ in range(3)]
    assert asyncio.run(go()) == [(peer.UNCHOKE, b""), None, (peer.HAVE, struct.pack(">I", 7))]


def run_download(tmp_path, files, piece_length, peer_modes):
    async def go():
        raw, data = make_torrent(files, piece_length)
        t = metainfo.parse(raw)
        servers = [await fake_peer(t.info_hash, data, piece_length, **mode) for mode in peer_modes]
        fake = FakeTracker([("127.0.0.1", s.sockets[0].getsockname()[1]) for s in servers])
        t.trackers = [fake.url]
        try:
            await asyncio.wait_for(download.download(t, tmp_path, show_progress=False), 20)
        finally:
            fake.close()
            for s in servers:
                s.close()
        return t, data, fake.queries
    return asyncio.run(go())


def test_downloads_multi_file_torrent_from_fake_peers(tmp_path):
    files = {"a.bin": os.urandom(100_000), "sub/b.bin": os.urandom(70_001)}  # pieces span files, short last piece
    _, data, queries = run_download(tmp_path, files, 32768, [{}, {}])
    for name, content in files.items():
        assert (tmp_path / "demo" / name).read_bytes() == content
    q = urllib.parse.parse_qs(urllib.parse.urlparse(queries[0]).query)
    assert q["compact"] == ["1"] and q["left"] == [str(len(data))]


def test_bad_peer_is_dropped_and_good_peer_finishes(tmp_path):
    files = {"only.bin": os.urandom(200_000)}
    run_download(tmp_path, files, 16384, [{"corrupt": True}, {}])
    assert (tmp_path / "demo").read_bytes() == files["only.bin"]


def test_fails_cleanly_when_no_peer_will_send(tmp_path, monkeypatch):
    monkeypatch.setattr(download, "TIMEOUT", 0.5)
    with pytest.raises(RuntimeError, match="ran out of peers"):
        run_download(tmp_path, {"only.bin": b"x" * 1000}, 512, [{"never_unchoke": True}])


def test_progress_line(tmp_path):
    raw, _ = make_torrent({"only.bin": b"x" * 1000}, 512)
    async def go():
        dl = download.Download(metainfo.parse(raw), tmp_path)
        dl.have, dl.downloaded = {0}, 512
        out = io.StringIO()
        task = asyncio.create_task(download.progress(dl, out))
        await asyncio.sleep(1.1)
        task.cancel()
        return out.getvalue()
    assert "50.0%" in asyncio.run(go())


def test_endgame_does_not_wait_for_a_silent_peer(tmp_path, monkeypatch):
    monkeypatch.setattr(download, "TIMEOUT", 30)  # without endgame the silent peer would hold its piece 30 s
    files = {"only.bin": os.urandom(100_000)}
    start = time.monotonic()
    run_download(tmp_path, files, 16384, [{"silent": True}, {}])
    assert time.monotonic() - start < 5
    assert (tmp_path / "demo").read_bytes() == files["only.bin"]


def test_resume_only_fetches_missing_pieces(tmp_path):
    content = os.urandom(16384 * 6)
    damaged = bytearray(content)
    damaged[16384 * 2:16384 * 4] = bytes(16384 * 2)  # pieces 2 and 3 are wrong on disk
    (tmp_path / "demo").write_bytes(damaged)
    asked = []
    run_download(tmp_path, {"only.bin": content}, 16384, [{"requests": asked}])
    assert sorted(set(asked)) == [2, 3]
    assert (tmp_path / "demo").read_bytes() == content


def test_rarest_piece_first(tmp_path, monkeypatch):
    raw, _ = make_torrent({"only.bin": bytes(8 * 100)}, 100)
    dl = download.Download(metainfo.parse(raw), tmp_path)
    dl.have = {0, 1, 2, 3}  # past the random start
    dl.missing -= dl.have
    dl.avail = [9, 9, 9, 9, 5, 2, 7, 3]
    assert dl.take(b"\xff") == 5
    assert dl.take(b"\xfe") == 4  # this peer lacks piece 7 (avail 3), so 4 (avail 5) beats 6 (avail 7)


def test_endgame_shares_a_piece_already_being_fetched(tmp_path):
    raw, _ = make_torrent({"only.bin": bytes(200)}, 100)
    dl = download.Download(metainfo.parse(raw), tmp_path)
    first, second = dl.take(b"\xc0"), dl.take(b"\xc0")
    assert {first, second} == {0, 1}
    assert dl.take(b"\xc0") in (0, 1)  # nothing left untaken, so a third peer doubles up
    dl.complete(first, bytes(100))
    dl.release(first)
    assert first not in dl.missing
