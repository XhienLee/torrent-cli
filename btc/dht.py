"""Find peers without a tracker: a get_peers lookup on the mainline DHT (BEP 5).

Read-only (BEP 43): we ask other nodes but never answer queries or announce ourselves.
"""
import os
import socket
import time

from btc import bencode

# The same bootstrap routers Transmission uses.
BOOTSTRAP = [("dht.transmissionbt.com", 6881), ("router.bittorrent.com", 6881), ("dht.libtorrent.org", 25401)]
ALPHA = 8          # nodes asked per round
ROUND = 1.0        # seconds to wait for each round's replies
MAX_NODES = 2000   # cap on nodes we remember, so a flood of replies can't eat memory


def get_peers(info_hash: bytes, want: int = 50, timeout: float = 15) -> list[tuple[str, int]]:
    """Walk toward the nodes closest to info_hash, collecting the peers they list."""
    my_id = os.urandom(20)
    target = int.from_bytes(info_hash)
    nodes = {}  # (ip, port) -> XOR distance to info_hash; bootstrap routers go first
    for host, port in BOOTSTRAP:
        try:
            for ai in socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_DGRAM):
                nodes[ai[4][:2]] = -1
        except OSError:
            pass
    asked, peers = set(), {}
    deadline = time.monotonic() + timeout
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        while len(peers) < want and time.monotonic() < deadline:
            batch = sorted((a for a in nodes if a not in asked), key=nodes.get)[:ALPHA]
            if not batch:
                break
            waiting = {}
            for addr in batch:
                tid = os.urandom(2)
                waiting[tid] = addr
                asked.add(addr)
                query = {"t": tid, "y": "q", "q": "get_peers", "ro": 1, "a": {"id": my_id, "info_hash": info_hash}}
                try:
                    sock.sendto(bencode.encode(query), addr)
                except OSError:
                    pass
            end = min(deadline, time.monotonic() + ROUND)
            while waiting and (left := end - time.monotonic()) > 0:
                sock.settimeout(left)
                try:
                    data, addr = sock.recvfrom(65536)
                except TimeoutError:
                    break
                except OSError:  # Windows reports an unreachable node as ConnectionResetError
                    continue
                try:
                    msg = bencode.decode(data)
                    reply, tid = msg[b"r"], msg[b"t"]
                    values, compact = reply.get(b"values", []), reply.get(b"nodes", b"")
                except (ValueError, KeyError, TypeError, AttributeError):
                    continue
                if waiting.get(tid) != addr:
                    continue  # not an answer to a question we asked that node
                del waiting[tid]
                for v in values:
                    if isinstance(v, bytes) and len(v) == 6:
                        peers[_addr(v)] = None
                if isinstance(compact, bytes):
                    for i in range(0, len(compact) - len(compact) % 26, 26):
                        node = _addr(compact[i + 20:i + 26])
                        if node[1] and node not in nodes and len(nodes) < MAX_NODES:
                            nodes[node] = int.from_bytes(compact[i:i + 20]) ^ target
    return [p for p in peers if p[1]]


def _addr(six: bytes) -> tuple[str, int]:
    return socket.inet_ntoa(six[:4]), int.from_bytes(six[4:])
