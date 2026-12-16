"""Test helpers: build a torrent in memory, a fake tracker, and a fake seeding peer."""
import asyncio
import hashlib
import socket
import struct
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from btc import bencode, peer


def make_torrent(files: dict[str, bytes], piece_length: int, announce: str = "http://127.0.0.1:1/announce",
                 name: str = "demo") -> tuple[bytes, bytes]:
    """Return (torrent bytes, all file data joined). One entry in files makes a single-file torrent."""
    data = b"".join(files.values())
    pieces = b"".join(hashlib.sha1(data[i:i + piece_length]).digest() for i in range(0, len(data), piece_length))
    info = {"name": name, "piece length": piece_length, "pieces": pieces}
    if len(files) == 1:
        info["length"] = len(data)
    else:
        info["files"] = [{"path": p.split("/"), "length": len(b)} for p, b in files.items()]
    return bencode.encode({"announce": announce, "info": info}), data


class FakeTracker:
    """Serves one compact peer list over HTTP on a free local port."""

    def __init__(self, peers: list[tuple[str, int]]):
        compact = b"".join(bytes(map(int, ip.split("."))) + struct.pack(">H", port) for ip, port in peers)
        body = bencode.encode({"interval": 1800, "peers": compact})
        self.queries = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.queries.append(self.path)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/announce"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()


class FakeUdpTracker:
    """A BEP 15 tracker on a free local UDP port. drop_first ignores the first packet to test retries."""

    def __init__(self, peers: list[tuple[str, int]], drop_first: bool = False, error: bytes = b""):
        self.compact = b"".join(bytes(map(int, ip.split("."))) + struct.pack(">H", port) for ip, port in peers)
        self.drop_first, self.error = drop_first, error
        self.announces = []
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.url = f"udp://127.0.0.1:{self.sock.getsockname()[1]}/announce"
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        conn_id = 0x1234567890
        while True:
            try:
                packet, addr = self.sock.recvfrom(2048)
            except OSError:
                return
            if self.drop_first:
                self.drop_first = False
                continue
            cid, action, tid = struct.unpack(">QI4s", packet[:16])
            if action == 0 and cid == 0x41727101980:
                self.sock.sendto(struct.pack(">I4sQ", 0, tid, conn_id), addr)
            elif action == 1 and cid == conn_id and self.error:
                self.sock.sendto(struct.pack(">I4s", 3, tid) + self.error, addr)
            elif action == 1 and cid == conn_id:
                self.announces.append(packet)
                self.sock.sendto(struct.pack(">I4sIII", 1, tid, 1800, 0, len(self.compact) // 6) + self.compact, addr)

    def close(self):
        self.sock.close()


async def fake_peer(info_hash: bytes, data: bytes, piece_length: int, corrupt: bool = False, never_unchoke: bool = False):
    """Start a peer that seeds data. Returns the asyncio server; its port is server.sockets[0].getsockname()[1]."""
    n = (len(data) + piece_length - 1) // piece_length

    async def handle(reader, writer):
        try:
            hs = await reader.readexactly(68)
            if hs[28:48] != info_hash:
                return
            writer.write(peer.handshake_bytes(info_hash, b"-FAKE00-" + bytes(12)))
            bits = bytearray((n + 7) // 8)
            for i in range(n):
                bits[i >> 3] |= 0x80 >> (i & 7)
            writer.write(peer.message(peer.BITFIELD, bytes(bits)))
            if not never_unchoke:
                writer.write(peer.message(peer.UNCHOKE))
            while True:
                msg = await peer.read_message(reader)
                if msg and msg[0] == peer.REQUEST:
                    index, begin, length = struct.unpack(">III", msg[1])
                    block = data[index * piece_length + begin:][:length]
                    if corrupt:
                        block = bytes(len(block))
                    writer.write(peer.message(peer.PIECE, struct.pack(">II", index, begin) + block))
                    await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    return await asyncio.start_server(handle, "127.0.0.1", 0)
