"""Peer wire protocol: handshake and length-prefixed messages (BEP 3)."""
import asyncio
import socket
import struct

PSTR = b"\x13BitTorrent protocol"
CHOKE, UNCHOKE, INTERESTED, NOT_INTERESTED, HAVE, BITFIELD, REQUEST, PIECE, CANCEL, PORT = range(10)
EXTENDED = 20  # BEP 10
EXTENSIONS = bytes([0, 0, 0, 0, 0, 0x10, 0, 0])  # reserved bytes saying we speak BEP 10
EXTENSIONS_DHT = bytes([0, 0, 0, 0, 0, 0x10, 0, 0x01])  # BEP 10, plus BEP 5's PORT message for our DHT node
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


def pack_addr(addr: tuple[str, int]) -> bytes:
    """Compact form: 4-byte IPv4 or 16-byte IPv6 address, then a 2-byte port (BEP 23, 7, 11)."""
    return socket.inet_pton(socket.AF_INET6 if ":" in addr[0] else socket.AF_INET, addr[0]) + struct.pack(">H", addr[1])


def unpack_addrs(data: bytes, ipv6: bool = False) -> list[tuple[str, int]]:
    size = 18 if ipv6 else 6
    family = socket.AF_INET6 if ipv6 else socket.AF_INET
    return [(socket.inet_ntop(family, data[i:i + size - 2]), struct.unpack(">H", data[i + size - 2:i + size])[0])
            for i in range(0, len(data) - len(data) % size, size)]


def norm_addr(addr) -> tuple[str, int]:
    """(host, port) from a socket address, with IPv4-mapped IPv6 (::ffff:1.2.3.4) turned back into IPv4."""
    host, port = addr[0], addr[1]
    if host.startswith("::ffff:") and "." in host:
        host = host[7:]
    return host, port
