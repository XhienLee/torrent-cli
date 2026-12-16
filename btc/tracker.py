"""Tracker announce: HTTP (BEP 3, compact peers from BEP 23) and UDP (BEP 15)."""
import ipaddress
import os
import queue
import socket
import struct
import threading
import urllib.parse
import urllib.request

from btc import bencode

UDP_MAGIC = 0x41727101980
UDP_TIMEOUT = 15  # BEP 15: wait 15 * 2**n seconds for try n


def announce(url: str, info_hash: bytes, peer_id: bytes, left: int, port: int = 6881) -> list[tuple[str, int]]:
    query = urllib.parse.urlencode({
        "info_hash": info_hash, "peer_id": peer_id, "port": port,
        "uploaded": 0, "downloaded": 0, "left": left, "compact": 1, "event": "started",
    })
    sep = "&" if "?" in url else "?"
    with urllib.request.urlopen(url + sep + query, timeout=15) as resp:
        reply = bencode.decode(resp.read(1 << 20))
    if b"failure reason" in reply:
        raise RuntimeError("tracker said: " + reply[b"failure reason"].decode(errors="replace"))
    return parse_peers(reply.get(b"peers", b""))


def announce_udp(url: str, info_hash: bytes, peer_id: bytes, left: int, port: int = 6881) -> list[tuple[str, int]]:
    u = urllib.parse.urlsplit(url)
    if not u.hostname or not u.port:
        raise ValueError(f"bad UDP tracker URL {url}")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:  # shortcut: IPv4 only, add AF_INET6 if needed
        sock.connect((u.hostname, u.port))
        conn_id = _udp_call(sock, UDP_MAGIC, 0, b"")
        if len(conn_id) < 8:
            raise ValueError("short UDP connect reply")
        (conn_id,) = struct.unpack(">Q", conn_id[:8])
        key = int.from_bytes(os.urandom(4))
        # downloaded, left, uploaded, event=2 (started), ip=0 (use sender), key, num_want=-1 (default), port
        body = struct.pack(">20s20sQQQIIIiH", info_hash, peer_id, 0, left, 0, 2, 0, key, -1, port)
        reply = _udp_call(sock, conn_id, 1, body)
    if len(reply) < 12:
        raise ValueError("short UDP announce reply")
    return parse_peers(reply[12:])  # skip interval, leechers, seeders


def _udp_call(sock: socket.socket, conn_id: int, action: int, payload: bytes) -> bytes:
    """Send one request and return the reply after its action and transaction id."""
    for n in range(2):  # shortcut: BEP 15 allows 8 retries (over an hour); 2 keeps a CLI responsive
        tid = os.urandom(4)
        sock.send(struct.pack(">QI", conn_id, action) + tid + payload)
        sock.settimeout(UDP_TIMEOUT * 2 ** n)
        try:
            reply = sock.recv(65536)
            while len(reply) < 8 or reply[4:8] != tid:  # ignore stray or late replies
                reply = sock.recv(65536)
        except TimeoutError:
            continue
        (got,) = struct.unpack(">I", reply[:4])
        if got == 3:
            raise RuntimeError("tracker said: " + reply[8:].decode(errors="replace"))
        if got != action:
            raise ValueError(f"UDP tracker sent action {got}, expected {action}")
        return reply[8:]
    raise TimeoutError("no reply from UDP tracker")


def parse_peers(peers) -> list[tuple[str, int]]:
    if isinstance(peers, bytes):  # compact: 4-byte IPv4 + 2-byte port each
        return [(str(ipaddress.IPv4Address(peers[i:i + 4])), struct.unpack(">H", peers[i + 4:i + 6])[0])
                for i in range(0, len(peers) - len(peers) % 6, 6)]
    return [(p[b"ip"].decode(), p[b"port"]) for p in peers]


def find_peers(trackers: list[str], info_hash: bytes, peer_id: bytes, left: int) -> list[tuple[str, int]]:
    """Ask every tracker at once and return the first non-empty peer list, so dead trackers don't hold us up."""
    results = queue.Queue()

    def ask(url):
        try:
            fn = announce_udp if url.startswith("udp://") else announce
            results.put((url, fn(url, info_hash, peer_id, left)))
        except Exception as e:  # any tracker can fail; the others may still answer
            results.put((url, e))

    usable = [u for u in trackers if u.startswith(("http://", "https://", "udp://"))]
    for url in usable:
        threading.Thread(target=ask, args=(url,), daemon=True).start()  # daemon: a dead tracker can't block exit
    errors = []
    for _ in usable:
        url, result = results.get()
        if isinstance(result, Exception):
            errors.append(f"{url}: {str(result) or type(result).__name__}")
        elif result:
            return result
    raise RuntimeError("no peers from any tracker" + "".join("\n  " + e for e in errors))
