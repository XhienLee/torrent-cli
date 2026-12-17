import asyncio
import base64
import hashlib
import os

import pytest

from btc import bencode, magnet, metainfo
from helpers import fake_peer, make_torrent

HASH = bytes(range(20))


def test_parse_hex_and_base32():
    assert magnet.parse(f"magnet:?xt=urn:btih:{HASH.hex()}&dn=Debian&tr=udp%3A%2F%2Ft.example%3A1%2Fa") == \
        (HASH, "Debian", ["udp://t.example:1/a"])
    assert magnet.parse(f"magnet:?xt=urn:btih:{base64.b32encode(HASH).decode()}")[0] == HASH


@pytest.mark.parametrize("bad", ["http://x", "magnet:?dn=nohash", "magnet:?xt=urn:btih:abc"])
def test_parse_rejects_bad_links(bad):
    with pytest.raises(ValueError):
        magnet.parse(bad)


def test_fetch_metadata_skips_peers_without_extensions():
    files = {f"f{i}.bin": os.urandom(1000) for i in range(3)}
    raw, data = make_torrent(files, 1024)
    t = metainfo.parse(raw)
    info_raw = bencode.raw_value(raw, b"info")

    async def go():
        good = await fake_peer(t.info_hash, data, 1024, info_raw=info_raw)
        no_ext = await fake_peer(t.info_hash, data, 1024)  # doesn't speak BEP 10, must be skipped
        addrs = [("127.0.0.1", s.sockets[0].getsockname()[1]) for s in (no_ext, good)]
        try:
            return await magnet.fetch_metadata(t.info_hash, addrs, b"-BJ0001-" + bytes(12))
        finally:
            good.close()
            no_ext.close()

    got = asyncio.run(go())
    assert got == info_raw
    assert metainfo.from_info(got, []).files == t.files


def test_fetch_metadata_two_pieces():
    info = {"name": "big", "piece length": 16384, "length": 16384 * 900, "pieces": os.urandom(20 * 900)}
    info_raw = bencode.encode(info)
    assert len(info_raw) > 16384
    ih = hashlib.sha1(info_raw).digest()

    async def go():
        server = await fake_peer(ih, b"", 16384, info_raw=info_raw)
        try:
            return await magnet.fetch_metadata(ih, [("127.0.0.1", server.sockets[0].getsockname()[1])], bytes(20))
        finally:
            server.close()

    assert asyncio.run(go()) == info_raw


def test_fetch_metadata_fails_when_no_peer_has_it():
    async def go():
        server = await fake_peer(HASH, b"", 16384)
        try:
            await magnet.fetch_metadata(HASH, [("127.0.0.1", server.sockets[0].getsockname()[1])], bytes(20))
        finally:
            server.close()

    with pytest.raises(RuntimeError, match="metadata"):
        asyncio.run(go())
