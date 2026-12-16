"""Tracker announce: HTTP (BEP 3, compact peers from BEP 23, IPv6 peers from BEP 7) and UDP (BEP 15)."""
import os
import queue
import socket
import struct
import threading
import time
import urllib.parse
import urllib.request

from btc import bencode, dht, peer, proxy as socks

UDP_MAGIC = 0x41727101980
UDP_TIMEOUT = 15  # BEP 15: wait 15 * 2**n seconds for try n
GRACE = 3         # seconds to keep collecting peers after the first source answers
ENOUGH = 50       # stop collecting once we know this many peers
UDP_EVENTS = {"": 0, "completed": 1, "started": 2, "stopped": 3}

# Long-running public trackers, from the ngosang/trackerslist "best" list (checked Dec 2026).
DEFAULT_TRACKERS = [
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://explodie.org:6969/announce",
]


def announce(url: str, info_hash: bytes, peer_id: bytes, left: int, port: int = 6881,
             proxy: str | None = None, uploaded: int = 0, downloaded: int = 0,
             event: str = "started") -> list[tuple[str, int]]:
    fields = {"info_hash": info_hash, "peer_id": peer_id, "port": port,
              "uploaded": uploaded, "downloaded": downloaded, "left": left, "compact": 1}
    if event:
        fields["event"] = event
    query = urllib.parse.urlencode(fields)
    sep = "&" if "?" in url else "?"
    if proxy:
        reply = bencode.decode(socks.http_get(proxy, url + sep + query))
    else:
        with urllib.request.urlopen(url + sep + query, timeout=15) as resp:
            reply = bencode.decode(resp.read(1 << 20))
    if b"failure reason" in reply:
        raise RuntimeError("tracker said: " + reply[b"failure reason"].decode(errors="replace"))
    peers6 = reply.get(b"peers6", b"")
    return parse_peers(reply.get(b"peers", b"")) + (peer.unpack_addrs(peers6, True) if isinstance(peers6, bytes) else [])


def announce_udp(url: str, info_hash: bytes, peer_id: bytes, left: int, port: int = 6881, uploaded: int = 0,
                 downloaded: int = 0, event: str = "started") -> list[tuple[str, int]]:
    u = urllib.parse.urlsplit(url)
    if not u.hostname or not u.port:
        raise ValueError(f"bad UDP tracker URL {url}")
    family, _, _, _, address = socket.getaddrinfo(u.hostname, u.port, 0, socket.SOCK_DGRAM)[0]
    with socket.socket(family, socket.SOCK_DGRAM) as sock:
        sock.connect(address)
        conn_id = _udp_call(sock, UDP_MAGIC, 0, b"")
        if len(conn_id) < 8:
            raise ValueError("short UDP connect reply")
        (conn_id,) = struct.unpack(">Q", conn_id[:8])
        key = int.from_bytes(os.urandom(4))
        # downloaded, left, uploaded, event, ip=0 (use sender), key, num_want=-1 (default), port
        body = struct.pack(">20s20sQQQIIIiH", info_hash, peer_id, downloaded, left, uploaded,
                           UDP_EVENTS.get(event, 0), 0, key, -1, port)
        reply = _udp_call(sock, conn_id, 1, body)
    if len(reply) < 12:
        raise ValueError("short UDP announce reply")
    return peer.unpack_addrs(reply[12:], family == socket.AF_INET6)  # skip interval, leechers, seeders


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
        return peer.unpack_addrs(peers)
    return [(p[b"ip"].decode(), p[b"port"]) for p in peers]


def find_peers(trackers: list[str], info_hash: bytes, peer_id: bytes, left: int,
               port: int = 6881, use_dht: bool = False, proxy: str | None = None, uploaded: int = 0,
               downloaded: int = 0, event: str = "started") -> list[tuple[str, int]]:
    """Ask every tracker (and the DHT) at once and merge their peers.

    Returns GRACE seconds after the first source answers, so dead trackers don't hold us up.
    With a proxy only HTTP trackers are asked: UDP trackers and the DHT would go around it.
    """
    results = queue.Queue()

    def ask(source):
        try:
            if source == "DHT":
                found = dht.get_peers(info_hash)
            elif source.startswith("udp://"):
                found = announce_udp(source, info_hash, peer_id, left, port, uploaded, downloaded, event)
            else:
                found = announce(source, info_hash, peer_id, left, port, proxy, uploaded, downloaded, event)
            results.put((source, found))
        except Exception as e:  # any tracker can fail; the others may still answer
            results.put((source, e))

    schemes = ("http://", "https://") if proxy else ("http://", "https://", "udp://")
    sources = [u for u in trackers if u.startswith(schemes)] + ["DHT"] * (use_dht and not proxy)
    for source in sources:
        threading.Thread(target=ask, args=(source,), daemon=True).start()  # daemon: a dead tracker can't block exit
    peers, errors, first = {}, [], None
    for _ in sources:
        try:
            source, result = results.get(timeout=None if first is None else max(0, first + GRACE - time.monotonic()))
        except queue.Empty:
            break
        if isinstance(result, Exception):
            errors.append(f"{source}: {str(result) or type(result).__name__}")
            continue
        peers.update(dict.fromkeys(result))
        if peers and first is None:
            first = time.monotonic()
        if len(peers) >= ENOUGH:
            break
    if peers:
        return list(peers)
    raise RuntimeError("no peers from any tracker" + " or the DHT" * (use_dht and not proxy) + "".join("\n  " + e for e in errors))
