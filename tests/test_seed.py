import asyncio
import os
import time

from btc import download, metainfo, peer, seed
from helpers import FakeTracker, make_torrent


async def start(tmp_path, files, piece_length, upload_limit=0):
    raw, _ = make_torrent(files, piece_length)
    t = metainfo.parse(raw)
    for name, content in files.items():
        path = tmp_path / "src" / ("demo" if len(files) == 1 else f"demo/{name}")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    dl = download.Download(t, tmp_path / "src")
    server, choker = await seed.start_seeding(dl, download.make_peer_id(), 0, upload_limit, host="127.0.0.1")
    return t, dl, server, choker


def test_our_downloader_gets_everything_from_our_seeder(tmp_path):
    files = {"a.bin": os.urandom(90_000), "sub/b.bin": os.urandom(50_001)}

    async def go():
        t, src, server, choker = await start(tmp_path, files, 32768)
        assert len(src.have) == src.n  # every piece passed its hash check on disk
        fake = FakeTracker([("127.0.0.1", server.sockets[0].getsockname()[1])])
        t.trackers = [fake.url]
        try:
            await asyncio.wait_for(download.download(t, tmp_path / "dst", show_progress=False), 20)
        finally:
            fake.close()
            server.close()
            choker.cancel()
        return src.uploaded

    uploaded = asyncio.run(go())
    for name, content in files.items():
        assert (tmp_path / "dst/demo" / name).read_bytes() == content
    assert uploaded == 140_001


def test_only_four_peers_unchoked_at_once(tmp_path):
    async def go():
        t, _, server, choker = await start(tmp_path, {"only": os.urandom(1000)}, 512)
        port = server.sockets[0].getsockname()[1]
        unchoked = 0
        conns = []
        for i in range(5):
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            conns.append(writer)
            await peer.handshake(reader, writer, t.info_hash, b"-TEST00-" + bytes([i]) * 12)
            writer.write(peer.message(peer.INTERESTED))
            await writer.drain()
            await peer.read_message(reader)  # bitfield
            try:
                msg = await asyncio.wait_for(peer.read_message(reader), 0.3)
                unchoked += msg[0] == peer.UNCHOKE
            except TimeoutError:
                pass
        for w in conns:
            w.close()
        server.close()
        choker.cancel()
        return unchoked

    assert asyncio.run(go()) == seed.UNCHOKE_SLOTS


def test_seeder_ignores_wrong_torrent(tmp_path):
    async def go():
        _, _, server, choker = await start(tmp_path, {"only": b"x" * 100}, 64)
        reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
        writer.write(peer.handshake_bytes(b"w" * 20, b"p" * 20))
        data = await reader.read()
        writer.close()
        server.close()
        choker.cancel()
        return data

    assert asyncio.run(go()) == b""


def test_rate_limit_waits_when_over_budget():
    async def go():
        limit = seed.RateLimit(200_000)
        start = time.monotonic()
        for _ in range(3):
            await limit.take(100_000)  # 300 KB at 200 KB/s: the bucket starts full, so about 0.5 s
        return time.monotonic() - start

    assert 0.4 < asyncio.run(go()) < 1.5
