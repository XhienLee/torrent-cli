"""The mainline DHT (BEP 5, IPv6 from BEP 32): find peers without a tracker, and be a node others can use.

A Node keeps a routing table, answers ping, find_node, get_peers and announce_peer, and announces the torrents we
share. get_peers() at the bottom is a one-off read-only lookup (BEP 43) for commands that don't keep a node running.
"""
import asyncio
import hashlib
import os
import socket
import time

from btc import bencode, peer

# The same bootstrap routers Transmission uses.
BOOTSTRAP = [("dht.transmissionbt.com", 6881), ("router.bittorrent.com", 6881), ("dht.libtorrent.org", 25401)]
K = 8              # nodes per routing table bucket, and nodes returned per answer
ALPHA = 8          # nodes asked per lookup round
ROUND = 1.0        # seconds to wait for each round's replies
MAX_NODES = 2000   # cap on nodes a lookup remembers, so a flood of replies can't eat memory
STALE = 15 * 60    # a node not heard from for this long can be replaced
TOKEN_EVERY = 5 * 60  # announce tokens change this often; the previous one is still accepted
PEER_TTL = 30 * 60    # forget announced peers after this long
MAX_PEERS_STORED = 100_000


def distance(a: bytes, b: bytes) -> int:
    return int.from_bytes(a) ^ int.from_bytes(b)


class Node:
    """One DHT node on one address family. The UDP socket's owner passes every DHT packet to handle()."""

    def __init__(self, family: int = socket.AF_INET, node_id: bytes | None = None, read_only: bool = False):
        self.id = node_id or os.urandom(20)
        self.family, self.read_only = family, read_only
        self.ipv6 = family == socket.AF_INET6
        self.nodes_key = b"nodes6" if self.ipv6 else b"nodes"
        self.entry = 38 if self.ipv6 else 26  # compact node: 20-byte id + address + port
        self.buckets: list[list[list]] = [[] for _ in range(161)]  # by bit length of XOR distance to our id
        self.pending: dict[bytes, tuple[asyncio.Future, tuple]] = {}
        self.stored: dict[bytes, dict[tuple, float]] = {}  # info hash -> {peer address: time announced}
        self.secrets = [os.urandom(16), os.urandom(16)]
        self.transport = None
        self.tasks: list[asyncio.Task] = []

    # routing table -----------------------------------------------------------------------------------------------
    def add(self, node_id: bytes, addr: tuple):
        if node_id == self.id or len(node_id) != 20 or not addr[1]:
            return
        bucket = self.buckets[distance(node_id, self.id).bit_length()]
        for entry in bucket:
            if entry[0] == node_id:
                entry[1], entry[2], entry[3] = addr, time.monotonic(), 0
                bucket.remove(entry)
                bucket.append(entry)  # most recently seen goes last
                return
        if len(bucket) >= K:
            oldest = bucket[0]
            if oldest[3] < 2 and time.monotonic() - oldest[2] < STALE:
                return  # keep long-lived good nodes; they're the most likely to stay up
            bucket.pop(0)
        bucket.append([node_id, addr, time.monotonic(), 0])

    def failed(self, addr: tuple):
        for bucket in self.buckets:
            for entry in bucket:
                if entry[1] == addr:
                    entry[3] += 1

    def closest(self, target: bytes, n: int = K) -> list[tuple[bytes, tuple]]:
        everyone = [(e[0], e[1]) for bucket in self.buckets for e in bucket if e[3] < 2]
        return sorted(everyone, key=lambda e: distance(e[0], target))[:n]

    def size(self) -> int:
        return sum(len(b) for b in self.buckets)

    def compact(self, nodes) -> bytes:
        return b"".join(node_id + peer.pack_addr(addr) for node_id, addr in nodes)

    def parse_nodes(self, raw) -> list[tuple[bytes, tuple]]:
        if not isinstance(raw, bytes):
            return []
        out = []
        for i in range(0, len(raw) - len(raw) % self.entry, self.entry):
            addrs = peer.unpack_addrs(raw[i + 20:i + self.entry], self.ipv6)
            if addrs and addrs[0][1]:
                out.append((raw[i:i + 20], addrs[0]))
        return out

    # messages ----------------------------------------------------------------------------------------------------
    def attach(self, transport):
        self.transport = transport

    def _send(self, msg: dict, addr):
        try:
            self.transport.sendto(bencode.encode(msg), addr)
        except (OSError, AttributeError):
            pass

    async def query(self, addr: tuple, method: str, args: dict, timeout: float = 2 * ROUND) -> dict:
        tid = os.urandom(2)
        while tid in self.pending:
            tid = os.urandom(2)
        future = asyncio.get_running_loop().create_future()
        self.pending[tid] = (future, addr)
        msg = {"t": tid, "y": "q", "q": method, "a": {"id": self.id, **args}}
        if self.read_only:
            msg["ro"] = 1
        self._send(msg, addr)
        try:
            return await asyncio.wait_for(future, timeout)
        except TimeoutError:
            self.failed(addr)
            raise
        finally:
            self.pending.pop(tid, None)

    def handle(self, data: bytes, addr):
        try:
            msg = bencode.decode(data)
            kind, tid = msg[b"y"], msg[b"t"]
        except (ValueError, KeyError, TypeError):
            return
        addr = peer.norm_addr(addr)
        if kind == b"r" and tid in self.pending:
            future, asked = self.pending[tid]
            reply = msg.get(b"r")
            if asked == addr and isinstance(reply, dict) and not future.done():  # an answer from the node we asked
                if isinstance(reply.get(b"id"), bytes) and not msg.get(b"ro"):
                    self.add(reply[b"id"], addr)
                future.set_result(reply)
        elif kind == b"e" and tid in self.pending:
            future, asked = self.pending[tid]
            if asked == addr and not future.done():
                future.set_exception(ValueError(f"DHT error {msg.get(b'e')}"))
                future.exception()
        elif kind == b"q" and not self.read_only:
            self._answer(msg, tid, addr)

    def _token(self, ip: str, secret: bytes) -> bytes:
        return hashlib.sha1(secret + ip.encode()).digest()[:8]

    def _answer(self, msg: dict, tid: bytes, addr: tuple):
        method, args = msg.get(b"q"), msg.get(b"a")
        if not isinstance(args, dict) or not isinstance(args.get(b"id"), bytes):
            return self._send({"t": tid, "y": "e", "e": [203, "missing id"]}, addr)
        if not msg.get(b"ro"):
            self.add(args[b"id"], addr)
        r = {"id": self.id}
        if method == b"ping":
            pass
        elif method == b"find_node" and isinstance(args.get(b"target"), bytes):
            r[self.nodes_key.decode()] = self.compact(self.closest(args[b"target"]))
        elif method == b"get_peers" and isinstance(args.get(b"info_hash"), bytes):
            info_hash = args[b"info_hash"]
            r["token"] = self._token(addr[0], self.secrets[0])
            found = [a for a in self.stored.get(info_hash, {}) if (":" in a[0]) == self.ipv6][:50]
            if found:
                r["values"] = [peer.pack_addr(a) for a in found]
            else:
                r[self.nodes_key.decode()] = self.compact(self.closest(info_hash))
        elif method == b"announce_peer" and isinstance(args.get(b"info_hash"), bytes):
            if args.get(b"token") not in [self._token(addr[0], s) for s in self.secrets]:
                return self._send({"t": tid, "y": "e", "e": [203, "bad token"]}, addr)
            port = addr[1] if args.get(b"implied_port") else args.get(b"port")
            if not isinstance(port, int) or not 0 < port < 65536:
                return self._send({"t": tid, "y": "e", "e": [203, "bad port"]}, addr)
            if sum(len(v) for v in self.stored.values()) < MAX_PEERS_STORED:
                self.stored.setdefault(args[b"info_hash"], {})[(addr[0], port)] = time.monotonic()
        else:
            return self._send({"t": tid, "y": "e", "e": [204, "method unknown"]}, addr)
        self._send({"t": tid, "y": "r", "r": r}, addr)

    # lookups -----------------------------------------------------------------------------------------------------
    async def _resolve(self, hosts) -> list[tuple]:
        loop, out = asyncio.get_running_loop(), []
        for host, port in hosts:
            try:
                for ai in await loop.getaddrinfo(host, port, family=self.family, type=socket.SOCK_DGRAM):
                    out.append(peer.norm_addr(ai[4]))
            except OSError:
                pass
        return out

    async def lookup(self, target: bytes, method: str = "get_peers", want: int = 50, timeout: float = 15,
                     extra: list[tuple] = ()):
        """Walk toward the nodes closest to target. Returns (peers found, closest nodes that answered, with tokens)."""
        nodes = {addr: distance(node_id, target) for node_id, addr in self.closest(target, ALPHA * 2)}
        for addr in extra:
            nodes.setdefault(addr, -1)  # bootstrap routers go first
        if len(nodes) < ALPHA:
            for addr in await self._resolve(BOOTSTRAP):
                nodes.setdefault(addr, -1)
        key = "info_hash" if method == "get_peers" else "target"
        asked, peers, answered = set(), {}, {}
        deadline = time.monotonic() + timeout
        while len(peers) < want and time.monotonic() < deadline:
            batch = sorted((a for a in nodes if a not in asked), key=nodes.get)[:ALPHA]
            if not batch:
                break
            asked.update(batch)
            wait = min(ROUND, max(0.01, deadline - time.monotonic()))
            replies = await asyncio.gather(*(self.query(a, method, {key: target}, wait) for a in batch),
                                           return_exceptions=True)
            for addr, reply in zip(batch, replies):
                if isinstance(reply, BaseException):
                    continue
                node_id = reply.get(b"id")
                if isinstance(node_id, bytes) and len(node_id) == 20 and isinstance(reply.get(b"token"), bytes):
                    answered[addr] = (node_id, reply[b"token"])
                for v in reply.get(b"values", []) if isinstance(reply.get(b"values"), list) else []:
                    if isinstance(v, bytes) and len(v) in (6, 18):
                        peers.update(dict.fromkeys(peer.unpack_addrs(v, len(v) == 18)))
                for node_id, node in self.parse_nodes(reply.get(self.nodes_key)):
                    if node not in nodes and len(nodes) < MAX_NODES:
                        nodes[node] = distance(node_id, target)
        closest = sorted(answered.items(), key=lambda kv: distance(kv[1][0], target))[:K]
        return [p for p in peers if p[1]], closest

    async def get_peers(self, info_hash: bytes, want: int = 50, timeout: float = 15, announce_port: int = 0,
                        extra: list[tuple] = ()) -> list[tuple[str, int]]:
        """Find peers for a torrent. With announce_port, also tell the closest nodes that we have it."""
        peers, closest = await self.lookup(info_hash, "get_peers", want, timeout, extra)
        if announce_port and not self.read_only:
            await asyncio.gather(*(self.query(addr, "announce_peer", {"info_hash": info_hash, "port": announce_port,
                                                                       "token": token})
                                   for addr, (_, token) in closest), return_exceptions=True)
        return peers

    async def bootstrap(self, extra: list[tuple] = ()):
        await self.lookup(self.id, "find_node", want=1, timeout=10, extra=extra)

    def ping(self, addr: tuple):
        """Learn about a node a peer told us about (BEP 5 PORT message)."""
        task = asyncio.get_running_loop().create_task(self.query(addr, "ping", {}))
        task.add_done_callback(lambda t: t.cancelled() or t.exception())

    async def maintain(self):
        """Rotate tokens, forget old peers, and refresh buckets that went quiet."""
        while True:
            await asyncio.sleep(TOKEN_EVERY)
            self.secrets = [os.urandom(16), self.secrets[0]]
            now = time.monotonic()
            for info_hash in list(self.stored):
                self.stored[info_hash] = {a: t for a, t in self.stored[info_hash].items() if now - t < PEER_TTL}
                if not self.stored[info_hash]:
                    del self.stored[info_hash]
            for i, bucket in enumerate(self.buckets):
                if bucket and now - max(e[2] for e in bucket) > STALE:
                    target = (int.from_bytes(self.id) ^ (1 << (i - 1)) if i else int.from_bytes(self.id))
                    try:
                        await self.lookup(target.to_bytes(20), "find_node", want=1, timeout=5)
                    except OSError:
                        pass


class Mux(asyncio.DatagramProtocol):
    """One UDP socket shared by the DHT and uTP: DHT packets are bencoded dicts and start with 'd'."""

    def __init__(self, dht: Node | None = None, utp=None):
        self.dht, self.utp = dht, utp

    def connection_made(self, transport):
        self.transport = transport
        if self.dht:
            self.dht.attach(transport)

    def datagram_received(self, data, addr):
        if data[:1] == b"d":
            if self.dht:
                self.dht.handle(data, addr)
        elif self.utp:
            self.utp.handle(data, addr)

    def error_received(self, exc):
        pass  # an unreachable node or peer; the query or connection times out on its own


async def _one_lookup(info_hash: bytes, want: int, timeout: float) -> list[tuple[str, int]]:
    node = Node(read_only=True)
    transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(lambda: Mux(dht=node),
                                                                             local_addr=("0.0.0.0", 0))
    try:
        peers, _ = await node.lookup(info_hash, "get_peers", want, timeout)
        return peers
    finally:
        transport.close()


def get_peers(info_hash: bytes, want: int = 50, timeout: float = 15) -> list[tuple[str, int]]:
    """A one-off read-only lookup from a throwaway node: we ask other nodes but never answer or announce."""
    return asyncio.run(_one_lookup(info_hash, want, timeout))
