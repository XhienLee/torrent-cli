"""Peer wire protocol: handshake and length-prefixed messages (BEP 3)."""
import asyncio
import struct

PSTR = b"\x13BitTorrent protocol"
CHOKE, UNCHOKE, INTERESTED, NOT_INTERESTED, HAVE, BITFIELD, REQUEST, PIECE, CANCEL = range(9)
EXTENDED = 20  # BEP 10
EXTENSIONS = bytes([0, 0, 0, 0, 0, 0x10, 0, 0])  # reserved bytes saying we speak BEP 10
MAX_MESSAGE = 1 << 21  # a piece message is ~16 KiB; anything near this size is a broken or hostile peer


def handshake_bytes(info_hash: bytes, peer_id: bytes, reserved: bytes = bytes(8)) -> bytes:
    return PSTR + reserved + info_hash + peer_id


async def handshake(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, info_hash: bytes, peer_id: bytes,
                    reserved: bytes = bytes(8)) -> bytes:
    """Send ours, check theirs, return their reserved bytes (which say what extensions they speak)."""
    writer.write(handshake_bytes(info_hash, peer_id, reserved))
    await writer.drain()
    reply = await reader.readexactly(68)
    if reply[:20] != PSTR or reply[28:48] != info_hash:
        raise ValueError("bad handshake")
    return reply[20:28]


def message(msg_id: int, payload: bytes = b"") -> bytes:
    return struct.pack(">IB", len(payload) + 1, msg_id) + payload


async def read_message(reader: asyncio.StreamReader):
    """Return (id, payload), or None for a keep-alive. readexactly avoids the half-message TCP bug."""
    (length,) = struct.unpack(">I", await reader.readexactly(4))
    if length == 0:
        return None
    if length > MAX_MESSAGE:
        raise ValueError(f"message too long: {length}")
    body = await reader.readexactly(length)
    return body[0], body[1:]
