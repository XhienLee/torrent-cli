"""Magnet links: get the info dict from peers (BEP 9 over the BEP 10 extension protocol)."""
import asyncio
import base64
import hashlib
import math
import urllib.parse

from btc import bencode, peer
from btc.download import open_peer

PIECE = 1 << 14              # metadata is sent in 16 KiB pieces
MAX_METADATA = 10 << 20      # refuse a peer claiming a huge info dict
OUR_UT_METADATA = 1          # the id we ask peers to use for ut_metadata messages to us


def parse(uri: str) -> tuple[bytes, str, list[str]]:
    """Return (info hash, display name, trackers) from a magnet URI."""
    if not uri.startswith("magnet:?"):
        raise ValueError("not a magnet link")
    q = urllib.parse.parse_qs(uri[len("magnet:?"):])
    for xt in q.get("xt", []):
        if xt.startswith("urn:btih:"):
            h = xt[len("urn:btih:"):]
            if len(h) == 40:
                return bytes.fromhex(h), q.get("dn", [""])[0], q.get("tr", [])
            if len(h) == 32:
                return base64.b32decode(h.upper()), q.get("dn", [""])[0], q.get("tr", [])
    raise ValueError("magnet link has no BitTorrent info hash (xt=urn:btih:...)")


async def fetch_metadata(info_hash: bytes, peers: list[tuple[str, int]], peer_id: bytes, max_peers: int = 30,
                         proxy: str | None = None) -> bytes:
    """Ask up to max_peers peers at once; return the first info dict whose SHA-1 is the info hash."""
    tasks = [asyncio.create_task(_from_peer(info_hash, addr, peer_id, proxy)) for addr in peers[:max_peers]]
    try:
        for next_done in asyncio.as_completed(tasks):
            try:
                return await next_done
            except (OSError, ValueError, KeyError, TypeError, AttributeError, TimeoutError, asyncio.IncompleteReadError):
                continue
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    raise RuntimeError(f"none of {len(tasks)} peers sent the torrent's metadata")


async def _from_peer(info_hash: bytes, addr: tuple[str, int], peer_id: bytes, proxy: str | None) -> bytes:
    reader, writer = await asyncio.wait_for(open_peer(addr, proxy), 10)
    try:
        return await asyncio.wait_for(_exchange(reader, writer, info_hash, peer_id), 30)
    finally:
        writer.close()


async def _exchange(reader, writer, info_hash: bytes, peer_id: bytes) -> bytes:
    reserved = await peer.handshake(reader, writer, info_hash, peer_id, peer.EXTENSIONS)
    if not reserved[5] & 0x10:
        raise ValueError("peer does not speak the extension protocol")
    writer.write(peer.message(peer.EXTENDED, b"\0" + bencode.encode({"m": {"ut_metadata": OUR_UT_METADATA}})))
    await writer.drain()
    pieces, their_id, size = {}, None, None
    while size is None or len(pieces) < math.ceil(size / PIECE):
        msg = await peer.read_message(reader)
        if not msg or msg[0] != peer.EXTENDED or not msg[1]:
            continue
        ext_id, body = msg[1][0], msg[1]
        if ext_id == 0 and their_id is None:  # their extension handshake
            hello = bencode.decode(body[1:])
            their_id, size = hello[b"m"][b"ut_metadata"], hello[b"metadata_size"]
            if not 0 < size <= MAX_METADATA:
                raise ValueError(f"bad metadata size {size}")
            for i in range(math.ceil(size / PIECE)):
                writer.write(peer.message(peer.EXTENDED, bytes([their_id]) + bencode.encode({"msg_type": 0, "piece": i})))
            await writer.drain()
        elif ext_id == OUR_UT_METADATA and size is not None:
            header, end = bencode.decode_prefix(body, 1)
            if header[b"msg_type"] == 2:
                raise ValueError("peer rejected the metadata request")
            if header[b"msg_type"] == 1 and 0 <= header[b"piece"] < math.ceil(size / PIECE):
                pieces[header[b"piece"]] = body[end:]
    info = b"".join(pieces[i] for i in sorted(pieces))[:size]
    if hashlib.sha1(info).digest() != info_hash:
        raise ValueError("metadata does not match the info hash")
    return info
