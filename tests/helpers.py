"""Test helpers: build a torrent in memory, a fake tracker, and a fake seeding peer."""
import asyncio
import hashlib
import socket
import struct
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from btc import bencode, peer


def make_torrent(files: dict[str, bytes], piece_length: int, announce: str = "http://127.0.0.1:1/announce",
                 name: str = "demo", private: bool = False) -> tuple[bytes, bytes]:
    """Return (torrent bytes, all file data joined). One entry in files makes a single-file torrent."""
    data = b"".join(files.values())
    pieces = b"".join(hashlib.sha1(data[i:i + piece_length]).digest() for i in range(0, len(data), piece_length))
    info = {"name": name, "piece length": piece_length, "pieces": pieces, **({"private": 1} if private else {})}
    if len(files) == 1:
        info["length"] = len(data)
    else:
        info["files"] = [{"path": p.split("/"), "length": len(b)} for p, b in files.items()]
    return bencode.encode({"announce": announce, "info": info}), data


def port_of(server) -> int:
    return server.sockets[0].getsockname()[1]


def ipv6_works() -> bool:
    try:
        with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as s:
            s.bind(("::1", 0))
        return True
    except OSError:
        return False


class FakeTracker:
    """Serves one compact peer list over HTTP on a free local port. IPv6 peers go in peers6 (BEP 7)."""

    def __init__(self, peers: list[tuple[str, int]]):
        compact = b"".join(peer.pack_addr(a) for a in peers if ":" not in a[0])
        compact6 = b"".join(peer.pack_addr(a) for a in peers if ":" in a[0])
        body = bencode.encode({"interval": 1800, "peers": compact, **({"peers6": compact6} if compact6 else {})})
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


async def fake_peer(info_hash: bytes, data: bytes, piece_length: int, corrupt: bool = False,
                    never_unchoke: bool = False, silent: bool = False, info_raw: bytes | None = None,
                    requests: list | None = None, host: str = "127.0.0.1"):
    """Start a peer that seeds data. Returns the asyncio server; its port is server.sockets[0].getsockname()[1].

    corrupt sends zeros, silent never answers requests, info_raw serves metadata for magnet links,
    requests (a list) records every piece index asked for.
    """
    n = (len(data) + piece_length - 1) // piece_length

    async def handle(reader, writer):
        try:
            hs = await reader.readexactly(68)
            if hs[28:48] != info_hash:
                return
            reserved = peer.EXTENSIONS if info_raw else bytes(8)
            writer.write(peer.handshake_bytes(info_hash, b"-FAKE00-" + bytes(12), reserved))
            bits = bytearray((n + 7) // 8)
            for i in range(n):
                bits[i >> 3] |= 0x80 >> (i & 7)
            writer.write(peer.message(peer.BITFIELD, bytes(bits)))
            if not never_unchoke:
                writer.write(peer.message(peer.UNCHOKE))
            their_ut = None
            while True:
                msg = await peer.read_message(reader)
                if msg and msg[0] == peer.REQUEST and not silent:
                    index, begin, length = struct.unpack(">III", msg[1])
                    if requests is not None:
                        requests.append(index)
                    block = data[index * piece_length + begin:][:length]
                    if corrupt:
                        block = bytes(len(block))
                    writer.write(peer.message(peer.PIECE, struct.pack(">II", index, begin) + block))
                elif msg and msg[0] == peer.EXTENDED and info_raw and msg[1][0] == 0:
                    their_ut = bencode.decode(msg[1][1:])[b"m"][b"ut_metadata"]
                    hello = {"m": {"ut_metadata": 3}, "metadata_size": len(info_raw)}
                    writer.write(peer.message(peer.EXTENDED, b"\0" + bencode.encode(hello)))
                elif msg and msg[0] == peer.EXTENDED and info_raw and msg[1][0] == 3:
                    i = bencode.decode(msg[1][1:])[b"piece"]
                    header = bencode.encode({"msg_type": 1, "piece": i, "total_size": len(info_raw)})
                    chunk = info_raw[i * 16384:(i + 1) * 16384]
                    writer.write(peer.message(peer.EXTENDED, bytes([their_ut]) + header + chunk))
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    return await asyncio.start_server(handle, host, 0)


class FakeDhtNode:
    """A DHT node on a free local UDP port that answers get_peers with either nodes or peer values."""

    def __init__(self, nodes: list[tuple[bytes, tuple[str, int]]] = (), values: list[tuple[str, int]] = ()):
        self.reply_nodes = b"".join(nid + socket.inet_aton(ip) + struct.pack(">H", port) for nid, (ip, port) in nodes)
        self.values = [socket.inet_aton(ip) + struct.pack(">H", port) for ip, port in values]
        self.queries = []
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.addr = self.sock.getsockname()
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        while True:
            try:
                packet, addr = self.sock.recvfrom(2048)
            except OSError:
                return
            q = bencode.decode(packet)
            self.queries.append(q)
            r = {"id": b"n" * 20, "token": b"tk"}
            if self.values:
                r["values"] = self.values
            else:
                r["nodes"] = self.reply_nodes
            self.sock.sendto(bencode.encode({"t": q[b"t"], "y": "r", "r": r}), addr)

    def close(self):
        self.sock.close()


class FakeSocks5:
    """A SOCKS5 proxy on a free local port. Records every host:port it connects to; optional user/password."""

    def __init__(self, user: str = "", password: str = ""):
        self.user, self.password = user.encode(), password.encode()
        self.targets = []
        self.server = socket.create_server(("127.0.0.1", 0))
        self.url = f"socks5://127.0.0.1:{self.server.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                client, _ = self.server.accept()
            except OSError:
                return
            threading.Thread(target=self._handle, args=(client,), daemon=True).start()

    def _handle(self, client):
        def recv(n):
            data = b""
            while len(data) < n:
                chunk = client.recv(n - len(data))
                if not chunk:
                    raise OSError("closed")
                data += chunk
            return data

        try:
            methods = recv(recv(2)[1])
            if self.user:
                client.sendall(b"\x05\x02" if 2 in methods else b"\x05\xff")
                user = recv(recv(2)[1])
                password = recv(recv(1)[0])
                ok = (user, password) == (self.user, self.password)
                client.sendall(b"\x01" + (b"\x00" if ok else b"\x01"))
                if not ok:
                    return
            else:
                client.sendall(b"\x05\x00")
            _, _, _, kind = recv(4)
            host = recv(recv(1)[0]).decode() if kind == 3 else socket.inet_ntoa(recv(4))
            (port,) = struct.unpack(">H", recv(2))
            self.targets.append((host, port))
            upstream = socket.create_connection((host, port), 5)
            client.sendall(b"\x05\x00\x00\x01" + bytes(4) + bytes(2))
        except OSError:
            client.close()
            return

        def pump(a, b):
            try:
                while data := a.recv(65536):
                    b.sendall(data)
                b.shutdown(socket.SHUT_WR)  # pass the end of the stream on
            except OSError:
                pass

        threading.Thread(target=pump, args=(client, upstream), daemon=True).start()
        threading.Thread(target=pump, args=(upstream, client), daemon=True).start()

    def close(self):
        self.server.close()
