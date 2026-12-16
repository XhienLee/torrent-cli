import asyncio
import io
import os
import struct
import urllib.parse

import pytest

from btc import download, metainfo, peer, tracker
from helpers import FakeTracker, fake_peer, make_torrent


def test_storage_writes_piece_across_two_files(tmp_path):
    raw, data = make_torrent({"a": b"1" * 5, "b": b"2" * 7}, piece_length=8)
    store = download.Storage(metainfo.parse(raw), tmp_path)
    store.write(0, data[:8])   # 5 bytes into a, 3 into b
    store.write(8, data[8:])   # short last piece
    assert (tmp_path / "demo/a").read_bytes() == b"1" * 5
    assert (tmp_path / "demo/b").read_bytes() == b"2" * 7


def test_parse_compact_peers():
    assert tracker.parse_peers(bytes([10, 0, 0, 1]) + struct.pack(">H", 6881)) == [("10.0.0.1", 6881)]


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
        dl.done, dl.downloaded = 1, 512
        out = io.StringIO()
        task = asyncio.create_task(download.progress(dl, out))
        await asyncio.sleep(1.1)
        task.cancel()
        return out.getvalue()
    assert "50.0%" in asyncio.run(go())
