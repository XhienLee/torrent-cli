import asyncio
import os
import threading
import urllib.parse

import pytest

from btc import bencode, cli, metainfo
from helpers import FakeTracker, fake_peer, make_torrent


def test_info(tmp_path, capsys):
    raw, _ = make_torrent({"a": b"1" * 5, "b": b"2" * 7}, 8)
    (tmp_path / "t.torrent").write_bytes(raw)
    cli.main(["info", str(tmp_path / "t.torrent")])
    out = capsys.readouterr().out
    assert metainfo.parse(raw).info_hash.hex() in out and "12 bytes" in out
    out = out.replace("\\", "/")  # Windows prints demo\a
    assert "     0                5  demo/a" in out and "     1                7  demo/b" in out


def test_files_needs_a_single_torrent(tmp_path, capsys):
    paths = []
    for name in ("one", "two"):
        raw, _ = make_torrent({"a": b"1" * 5}, 8, name=name)
        (tmp_path / f"{name}.torrent").write_bytes(raw)
        paths.append(str(tmp_path / f"{name}.torrent"))
    with pytest.raises(SystemExit, match="--files works with one torrent"):
        cli.main(["download", *paths, "--files", "0", "--port", "0", "--no-dht", "-o", str(tmp_path)])


def test_seed_refuses_missing_files(tmp_path):
    raw, _ = make_torrent({"a": b"1" * 5, "b": b"2" * 7}, 8)
    (tmp_path / "t.torrent").write_bytes(raw)
    with pytest.raises(SystemExit, match="missing in"):
        cli.main(["seed", str(tmp_path / "t.torrent"), "-d", str(tmp_path), "--port", "0", "--no-dht"])


def test_seeding_through_a_proxy_is_refused(tmp_path):
    raw, _ = make_torrent({"a": b"1" * 5}, 8)
    (tmp_path / "t.torrent").write_bytes(raw)
    with pytest.raises(SystemExit, match="can't go through a SOCKS5 proxy"):
        cli.main(["download", str(tmp_path / "t.torrent"), "--seed", "--proxy", "socks5://127.0.0.1:9"])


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
        cli.main(["download", link, "-o", str(tmp_path), "--port", "0", "--no-dht"])
    finally:
        fake.close()
        box["loop"].call_soon_threadsafe(stop.set)
        thread.join(5)
    for name, content in files.items():
        assert (tmp_path / "demo" / name).read_bytes() == content
    assert "Done: demo" in capsys.readouterr().out


def test_info_does_not_print_control_codes(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(metainfo, "WINDOWS", False)  # on Windows the names lose these codes before they're shown
    raw, _ = make_torrent({"a": b"1" * 5, "b\x1b[2J": b"2" * 7}, 8, name="evil\x1b]0;PWNED\x07")
    (tmp_path / "t.torrent").write_bytes(raw)
    cli.main(["info", str(tmp_path / "t.torrent")])
    out = capsys.readouterr().out
    assert "\x1b" not in out and "\x07" not in out
    assert r"evil\x1b]0;PWNED\x07" in out


def test_private_torrent_gets_no_public_trackers(tmp_path, monkeypatch):
    monkeypatch.setattr(cli.tracker, "DEFAULT_TRACKERS", ["udp://public.example:1337/announce"])
    monkeypatch.chdir(tmp_path)
    (tmp_path / "trackers.txt").write_text("udp://from-file.example:1/announce\n")
    args = cli.argparse.Namespace(cmd="download", tracker=["http://mine.example/announce"], no_dht=True, proxy=None)
    loaded = {}
    for private in (False, True):
        raw, _ = make_torrent({"a": b"1" * 5}, 8, private=private)
        (tmp_path / "t.torrent").write_bytes(raw)
        loaded[private] = asyncio.run(cli.load(args, str(tmp_path / "t.torrent"), b"-BJ0001-" + bytes(12))).trackers
    assert "udp://public.example:1337/announce" in loaded[False] and "udp://from-file.example:1/announce" in loaded[False]
    assert loaded[True] == ["http://127.0.0.1:1/announce", "http://mine.example/announce"]
