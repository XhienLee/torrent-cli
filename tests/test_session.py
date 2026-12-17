"""Whole-client tests: our Client against fake peers, raw test peers, and other copies of itself."""
import asyncio
import os
import struct

import pytest

from btc import bencode, download, metainfo, peer, screen, session
from helpers import FakeTracker, fake_peer, ipv6_works, make_torrent, port_of

PIECE = 16384


def write_source(tmp_path, files, name="demo"):
    folder = tmp_path / "src"
    for rel, content in files.items():
        path = folder / (name if len(files) == 1 else f"{name}/{rel}")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    return folder


async def raw_peer(port: int, info_hash: bytes, reserved: bytes = bytes(8)):
    """A bare test peer: connects and shakes hands. Returns (reader, writer, their reserved bytes)."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    theirs = await peer.handshake(reader, writer, info_hash, b"-TEST00-" + os.urandom(12), reserved)
    return reader, writer, theirs


async def next_message(reader, wanted: int, timeout: float = 5):
    """Skip messages until one with id `wanted` comes; return its payload."""
    while True:
        msg = await asyncio.wait_for(peer.read_message(reader), timeout)
        if msg and msg[0] == wanted:
            return msg[1]


def test_uploads_pieces_while_still_downloading(tmp_path):
    content = os.urandom(PIECE * 8)
    raw, _ = make_torrent({"only.bin": content}, PIECE)
    t = metainfo.parse(raw)
    t.trackers = []  # nobody has the rest, so this client stays mid-download for the whole test
    (tmp_path / "demo").write_bytes(content[:PIECE * 4] + bytes(PIECE * 4))

    async def go():
        client = session.Client(port=0, dht=False, utp=False)
        await client.start()
        s = client.add(t, tmp_path, seed=False, rounds=10**9)
        run = asyncio.create_task(s.run())
        try:
            reader, writer, _ = await raw_peer(client.port, t.info_hash)
            bits = await next_message(reader, peer.BITFIELD)
            writer.write(peer.message(peer.INTERESTED))
            await next_message(reader, peer.UNCHOKE)
            writer.write(peer.message(peer.REQUEST, struct.pack(">III", 2, 0, PIECE)))
            block = await next_message(reader, peer.PIECE)
            writer.close()
            return bits, block, s.state
        finally:
            run.cancel()
            await client.close()

    bits, block, state = asyncio.run(go())
    assert bits == b"\xf0" and state == "downloading"
    assert block == struct.pack(">II", 2, 0) + content[PIECE * 2:PIECE * 3]


def test_peer_exchange_leads_to_a_peer_no_tracker_knows(tmp_path):
    files = {"only.bin": os.urandom(100_000)}
    raw, data = make_torrent(files, PIECE)
    t = metainfo.parse(raw)
    t.trackers = []

    async def go():
        seeder = await fake_peer(t.info_hash, data, PIECE)
        client = session.Client(port=0, dht=False, utp=False, encryption="off")
        await client.start()
        s = client.add(t, tmp_path, seed=False, rounds=10**9)
        run = asyncio.create_task(s.run())
        try:
            reader, writer, theirs = await raw_peer(client.port, t.info_hash, peer.EXTENSIONS)
            assert theirs[5] & 0x10
            hello = bencode.decode((await next_message(reader, peer.EXTENDED))[1:])
            writer.write(peer.message(peer.EXTENDED, b"\0" + bencode.encode({"m": {"ut_pex": 7}})))
            pex = {"added": peer.pack_addr(("127.0.0.1", port_of(seeder))), "added.f": b"\x10"}
            writer.write(peer.message(peer.EXTENDED, bytes([hello[b"m"][b"ut_pex"]]) + bencode.encode(pex)))
            await asyncio.wait_for(s.dl.finished.wait(), 10)
            writer.close()
        finally:
            run.cancel()
            await client.close()
            seeder.close()

    asyncio.run(go())
    assert (tmp_path / "demo").read_bytes() == files["only.bin"]


def test_peer_exchange_tells_peers_about_each_other(tmp_path, monkeypatch):
    monkeypatch.setattr(download, "PEX_EVERY", 0.2)
    files = {"only.bin": os.urandom(5000)}
    raw, _ = make_torrent(files, PIECE)
    t = metainfo.parse(raw)
    t.trackers = []
    src = write_source(tmp_path, files)

    async def go():
        client = session.Client(port=0, dht=False, utp=False)
        await client.start()
        s = client.add(t, src, seed=True)
        run = asyncio.create_task(s.run())
        try:
            r1, w1, _ = await raw_peer(client.port, t.info_hash, peer.EXTENSIONS)
            w1.write(peer.message(peer.EXTENDED, b"\0" + bencode.encode({"m": {"ut_pex": 3}, "p": 40001})))
            r2, w2, _ = await raw_peer(client.port, t.info_hash, peer.EXTENSIONS)
            w2.write(peer.message(peer.EXTENDED, b"\0" + bencode.encode({"m": {"ut_pex": 9}, "p": 40002})))
            while True:
                payload = await next_message(r2, peer.EXTENDED)
                if payload[0] == 9:
                    break
            for w in (w1, w2):
                w.close()
            return bencode.decode(payload[1:])
        finally:
            run.cancel()
            await client.close()

    msg = asyncio.run(go())
    assert peer.unpack_addrs(msg[b"added"]) == [("127.0.0.1", 40001)]
    assert msg[b"added.f"] == b"\x00"  # it connected to us, sent no pieces and asked for nothing special


def test_only_selected_files_are_downloaded(tmp_path):
    files = {"a.bin": os.urandom(20_000), "b.bin": os.urandom(30_000), "c.bin": os.urandom(25_000)}
    raw, data = make_torrent(files, PIECE)
    t = metainfo.parse(raw)

    async def go():
        asked = []
        server = await fake_peer(t.info_hash, data, PIECE, requests=asked)
        fake = FakeTracker([("127.0.0.1", port_of(server))])
        t.trackers = [fake.url]
        try:
            dl = await asyncio.wait_for(download.download(t, tmp_path, show_progress=False, files={1}), 20)
        finally:
            fake.close()
            server.close()
        return dl, asked

    dl, asked = asyncio.run(go())
    assert (tmp_path / "demo/b.bin").read_bytes() == files["b.bin"]
    assert not (tmp_path / "demo/a.bin").exists() and not (tmp_path / "demo/c.bin").exists()
    assert set(asked) == {1, 2, 3}  # b.bin is bytes 20000-49999: pieces 1 to 3, and nothing else
    assert dl.wanted == {1, 2, 3}


def test_parse_files():
    assert download.parse_files("0, 2-4", 5) == {0, 2, 3, 4}
    for bad in ("5", "x", "1-9", ""):
        with pytest.raises(ValueError):
            download.parse_files(bad, 5)


def test_resume_data_skips_the_hash_check(tmp_path, monkeypatch):
    files = {"only.bin": os.urandom(50_000)}
    raw, data = make_torrent(files, PIECE)
    t = metainfo.parse(raw)

    async def go():
        server = await fake_peer(t.info_hash, data, PIECE)
        fake = FakeTracker([("127.0.0.1", port_of(server))])
        t.trackers = [fake.url]
        try:
            await asyncio.wait_for(download.download(t, tmp_path, show_progress=False), 20)
        finally:
            fake.close()
            server.close()

    asyncio.run(go())
    again = download.Download(t, tmp_path)
    assert again.finished.is_set() and not again.checked
    os.utime(tmp_path / "demo", ns=(1, 1))  # the file changed since: don't trust the saved data
    assert download.Download(t, tmp_path).checked


def test_pause_and_resume(tmp_path):
    files = {"only.bin": os.urandom(60_000)}
    raw, data = make_torrent(files, PIECE)
    t = metainfo.parse(raw)

    async def go():
        server = await fake_peer(t.info_hash, data, PIECE)
        fake = FakeTracker([("127.0.0.1", port_of(server))])
        t.trackers = [fake.url]
        client = session.Client(port=0, dht=False, utp=False)
        await client.start()
        try:
            s = client.add(t, tmp_path, seed=False)
            s.pause()
            run = asyncio.create_task(s.run())
            await asyncio.sleep(0.5)
            while_paused = (s.state, len(s.dl.have), len(fake.queries))
            s.resume()
            await asyncio.wait_for(run, 20)
            return while_paused, s.state
        finally:
            await client.close()
            fake.close()
            server.close()

    while_paused, state = asyncio.run(go())
    assert while_paused == ("paused", 0, 0) and state == "done"
    assert (tmp_path / "demo").read_bytes() == files["only.bin"]


async def seeding_client(tmp_path, files, **options):
    raw, _ = make_torrent(files, PIECE)
    t = metainfo.parse(raw)
    t.trackers = []
    client = session.Client(port=0, dht=False, **options)
    await client.start()
    return client, t, write_source(tmp_path, files)


async def download_from(t, port, out, **options):
    """Download t from a client on this port, through a tracker that lists only that client."""
    fake = FakeTracker([("127.0.0.1", port)])
    t = metainfo.Torrent(**{**t.__dict__, "trackers": [fake.url]})
    try:
        return await download.download(t, out, show_progress=False, **options)
    finally:
        fake.close()


def test_seeding_stops_at_ratio(tmp_path):
    files = {"only.bin": os.urandom(70_000)}

    async def go():
        client, t, src = await seeding_client(tmp_path, files, utp=False)
        s = client.add(t, src, seed=True, ratio=1.0)
        run = asyncio.create_task(s.run())
        try:
            await asyncio.wait_for(download_from(t, client.port, tmp_path / "dst"), 20)
            await asyncio.wait_for(run, 10)  # the seeder stops by itself once it has uploaded the whole size
            return s.state, s.dl.total_uploaded
        finally:
            await client.close()

    state, uploaded = asyncio.run(go())
    assert state == "done" and uploaded >= 70_000
    assert (tmp_path / "dst/demo").read_bytes() == files["only.bin"]


@pytest.mark.parametrize("transport", ["tcp", "utp"])
def test_encrypted_download_between_two_clients(tmp_path, transport):
    files = {"a.bin": os.urandom(60_000), "b.bin": os.urandom(40_000)}

    async def go():
        client, t, src = await seeding_client(tmp_path, files, encryption="require")
        s = client.add(t, src, seed=True)
        run = asyncio.create_task(s.run())
        try:
            dl = await asyncio.wait_for(download_from(t, client.port, tmp_path / "dst", encryption="require",
                                                      utp_first=transport == "utp"), 30)
            return dl.connections
        finally:
            run.cancel()
            await client.close()

    connections = asyncio.run(go())
    assert set(connections) == {(transport, True)}
    for name, content in files.items():
        assert (tmp_path / "dst/demo" / name).read_bytes() == content


def test_encryption_falls_back_to_plain(tmp_path):
    files = {"only.bin": os.urandom(40_000)}
    raw, data = make_torrent(files, PIECE)
    t = metainfo.parse(raw)

    async def go():
        server = await fake_peer(t.info_hash, data, PIECE)  # speaks only plain BitTorrent
        fake = FakeTracker([("127.0.0.1", port_of(server))])
        t.trackers = [fake.url]
        try:
            dl = await asyncio.wait_for(download.download(t, tmp_path, show_progress=False, encryption="prefer"), 20)
            with pytest.raises(RuntimeError, match="ran out of peers"):
                await download.download(t, tmp_path / "strict", show_progress=False, rounds=1, encryption="require")
            return dl.connections
        finally:
            fake.close()
            server.close()

    assert set(asyncio.run(go())) == {("tcp", False)}


def test_several_torrents_from_one_seeding_client(tmp_path):
    one, two = {"one.bin": os.urandom(30_000)}, {"two.bin": os.urandom(45_000)}

    async def go():
        client = session.Client(port=0, dht=False, utp=False)
        await client.start()
        runs = []
        torrents = []
        for files, name in ((one, "first"), (two, "second")):
            raw, _ = make_torrent(files, PIECE, name=name)
            t = metainfo.parse(raw)
            t.trackers = []
            folder = tmp_path / "src"
            folder.mkdir(exist_ok=True)
            (folder / name).write_bytes(next(iter(files.values())))
            runs.append(asyncio.create_task(client.add(t, folder, seed=True).run()))
            torrents.append(t)
        try:
            await asyncio.wait_for(asyncio.gather(*(download_from(t, client.port, tmp_path / "dst")
                                                    for t in torrents)), 20)
            return screen.Screen(client).render()
        finally:
            for run in runs:
                run.cancel()
            await client.close()

    lines = asyncio.run(go())
    assert (tmp_path / "dst/first").read_bytes() == one["one.bin"]
    assert (tmp_path / "dst/second").read_bytes() == two["two.bin"]
    assert any(line.startswith("first") and "seeding" in line and "100.0%" in line for line in lines)
    assert any(line.startswith("second") for line in lines)


def test_one_client_downloads_two_torrents_at_once(tmp_path):
    one, two = {"one.bin": os.urandom(30_000)}, {"two.bin": os.urandom(45_000)}

    async def go():
        servers, fakes, sessions = [], [], []
        client = session.Client(port=0, dht=False, utp=False)
        await client.start()
        try:
            for files, name in ((one, "first"), (two, "second")):
                raw, data = make_torrent(files, PIECE, name=name)
                t = metainfo.parse(raw)
                servers.append(await fake_peer(t.info_hash, data, PIECE))
                fakes.append(FakeTracker([("127.0.0.1", port_of(servers[-1]))]))
                t.trackers = [fakes[-1].url]
                sessions.append(client.add(t, tmp_path, seed=False))
            await asyncio.wait_for(asyncio.gather(*(s.run() for s in sessions)), 20)
            return [s.state for s in sessions]
        finally:
            await client.close()
            for x in servers + fakes:
                x.close()

    assert asyncio.run(go()) == ["done", "done"]
    assert (tmp_path / "first").read_bytes() == one["one.bin"]
    assert (tmp_path / "second").read_bytes() == two["two.bin"]


@pytest.mark.skipif(not ipv6_works(), reason="no IPv6 on this machine")
def test_download_from_ipv6_peer_listed_by_tracker(tmp_path):
    files = {"only.bin": os.urandom(50_000)}
    raw, data = make_torrent(files, PIECE)
    t = metainfo.parse(raw)

    async def go():
        server = await fake_peer(t.info_hash, data, PIECE, host="::1")
        fake = FakeTracker([("::1", port_of(server))])  # sent as peers6
        t.trackers = [fake.url]
        try:
            await asyncio.wait_for(download.download(t, tmp_path, show_progress=False), 20)
        finally:
            fake.close()
            server.close()

    asyncio.run(go())
    assert (tmp_path / "demo").read_bytes() == files["only.bin"]


def test_screen_shows_each_torrent(tmp_path):
    raw, _ = make_torrent({"only.bin": bytes(40_000)}, PIECE, name="ubuntu.iso")

    async def go():
        client = session.Client(port=0, dht=False, utp=False)
        await client.start()
        try:
            s = client.add(metainfo.parse(raw), tmp_path, seed=False)
            s.dl.have, s.dl.downloaded = {0}, PIECE
            return screen.Screen(client).render()
        finally:
            await client.close()

    lines = asyncio.run(go())
    assert lines[0].startswith("btc  port ")
    row = next(line for line in lines if line.startswith("ubuntu.iso"))
    assert "downloading" in row and "41.0%" in row and "0 peers" in row
    assert lines[-1].startswith("total:")
    assert screen.eta_text(125) == "2m05s" and screen.eta_text(0) == "--"


def test_encryption_order():
    assert session.encryption_order("allow") == (False, True)  # the default: plain first, it's much faster
    assert session.encryption_order("allow", flags=0x01) == (True, False)  # PEX says this peer prefers encryption
    assert session.encryption_order("prefer") == (True, False)
    assert session.encryption_order("require") == (True,)
    assert session.encryption_order("off") == (False,)


def test_default_connects_in_plain_to_a_client_that_takes_both(tmp_path):
    files = {"only.bin": os.urandom(40_000)}

    async def go():
        client, t, src = await seeding_client(tmp_path, files, utp=False)  # default: takes plain and encrypted
        s = client.add(t, src, seed=True)
        run = asyncio.create_task(s.run())
        try:
            dl = await asyncio.wait_for(download_from(t, client.port, tmp_path / "dst", utp=False), 20)
            return dl.connections
        finally:
            run.cancel()
            await client.close()

    assert set(asyncio.run(go())) == {("tcp", False)}
    assert (tmp_path / "dst/demo").read_bytes() == files["only.bin"]


def test_peer_id_is_not_another_clients():
    peer_id = download.make_peer_id()
    assert len(peer_id) == 20 and peer_id.startswith(b"-BJ0300-")


def test_private_torrent_offers_no_dht_or_peer_exchange(tmp_path):
    files = {"only.bin": os.urandom(40_000)}
    raw, _ = make_torrent(files, PIECE, private=True)
    t = metainfo.parse(raw)
    t.trackers = []
    src = write_source(tmp_path, files)

    async def go():
        client = session.Client(port=0, dht=True, utp=False)  # a DHT node runs, but this torrent mustn't use it
        await client.start()
        s = client.add(t, src, seed=True)
        run = asyncio.create_task(s.run())
        try:
            reader, writer, theirs = await raw_peer(client.port, t.info_hash, peer.EXTENSIONS_DHT)
            seen, hello = [], None
            while (msg := await asyncio.wait_for(peer.read_message(reader), 5)) is None or msg[0] != peer.BITFIELD:
                if msg:
                    seen.append(msg[0])
                    if msg[0] == peer.EXTENDED and msg[1][0] == 0:
                        hello = bencode.decode(msg[1][1:])
            pex = bencode.encode({"added": peer.pack_addr(("10.1.2.3", 6881)), "added.f": b"\0"})
            writer.write(peer.message(peer.EXTENDED, bytes([download.OUR_PEX]) + pex))
            writer.write(peer.message(peer.PORT, struct.pack(">H", 6881)))
            await writer.drain()
            await asyncio.sleep(0.3)
            writer.close()
            return theirs, seen, hello, dict(s.dl.pool), list(s.dl.dht_nodes)
        finally:
            run.cancel()
            await client.close()

    theirs, seen, hello, pool, dht_nodes = asyncio.run(go())
    assert not theirs[7] & 0x01 and peer.PORT not in seen  # no DHT port offered
    assert hello is not None and b"ut_pex" not in hello[b"m"] and b"ut_metadata" not in hello[b"m"]
    assert pool == {} and dht_nodes == []  # peer exchange and DHT nodes from peers are ignored
