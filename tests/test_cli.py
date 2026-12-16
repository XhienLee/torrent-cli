import asyncio
import os
import threading
import urllib.parse

from btc import bencode, cli, metainfo
from helpers import FakeTracker, fake_peer, make_torrent


def test_info(tmp_path, capsys):
    raw, _ = make_torrent({"a": b"1" * 5, "b": b"2" * 7}, 8)
    (tmp_path / "t.torrent").write_bytes(raw)
    cli.main(["info", str(tmp_path / "t.torrent")])
    out = capsys.readouterr().out
    assert metainfo.parse(raw).info_hash.hex() in out and "12 bytes" in out


def test_magnet_link_download_end_to_end(tmp_path, capsys):
    files = {"a.bin": os.urandom(40_000), "b.bin": os.urandom(30_000)}
    raw, data = make_torrent(files, 16384)
    t = metainfo.parse(raw)
    ready, stop = threading.Event(), None
    box = {}

    def serve():  # peers live on their own event loop while the CLI runs its own
        async def main():
            nonlocal stop
            stop = asyncio.Event()
            server = await fake_peer(t.info_hash, data, 16384, info_raw=bencode.raw_value(raw, b"info"))
            box["port"] = server.sockets[0].getsockname()[1]
            ready.set()
            await stop.wait()
            server.close()
        box["loop"] = asyncio.new_event_loop()
        box["loop"].run_until_complete(main())

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    ready.wait(5)
    fake = FakeTracker([("127.0.0.1", box["port"])])
    link = f"magnet:?xt=urn:btih:{t.info_hash.hex()}&dn=demo&tr={urllib.parse.quote(fake.url)}"
    try:
        cli.main(["download", link, "-o", str(tmp_path)])
    finally:
        fake.close()
        box["loop"].call_soon_threadsafe(stop.set)
        thread.join(5)
    for name, content in files.items():
        assert (tmp_path / "demo" / name).read_bytes() == content
    assert "Done: demo" in capsys.readouterr().out
