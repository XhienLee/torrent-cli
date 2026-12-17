"""Download and upload a torrent with many peers at once, checking every piece's SHA-1."""
import asyncio
import hashlib
import os
import random
import struct
import sys
import time
from collections import Counter
from pathlib import Path

from btc import bencode, peer, seed
from btc import proxy as socks
from btc.metainfo import Torrent

BLOCK = 1 << 14   # peers drop clients that ask for more than 16 KiB at a time
PIPELINE = 5      # requests kept in flight per peer
MAX_PEERS = 30
MAX_BAD_PIECES = 3
TIMEOUT = 30      # drop a peer we want data from that sends nothing for this long
IDLE_TIMEOUT = 150  # drop any other peer that sends nothing for this long (keep-alives come every 2 minutes)
KEEPALIVE = 90    # send a keep-alive after this long without sending anything
REANNOUNCE = 60   # ask the trackers and DHT for more peers this often
RETRY_DELAY = 5   # wait before asking again when nobody answered at all
RANDOM_FIRST = 4  # pick the first pieces at random so we have something to trade sooner
PEX_EVERY = 60    # BEP 11: at most one peer exchange message a minute
PEX_MAX = 50      # addresses per peer exchange message
OUR_PEX = 1       # the id we ask peers to use for ut_pex messages to us
OUR_METADATA = 2  # and for ut_metadata (BEP 9), so peers with only a magnet link can get the info dict from us
METADATA_PIECE = 1 << 14
STATE_DIR = ".btc"  # in the output folder: resume data, and bytes of files you didn't select
PEER_ID_PREFIX = b"-BJ0300-"  # Azureus style: client code BJ (no known client uses it), version 0.3.0.0


def make_peer_id() -> bytes:
    return PEER_ID_PREFIX + bytes(random.choice(b"0123456789abcdef") for _ in range(12))


async def open_peer(addr: tuple[str, int], proxy: str | None = None):
    """TCP connection to a peer, directly or through a SOCKS5 proxy."""
    if proxy:
        sock = await asyncio.to_thread(socks.connect, proxy, *addr)
        return await asyncio.open_connection(sock=sock)
    return await asyncio.open_connection(*addr)


def has_piece(bits: bytes, i: int) -> bool:
    return bool(bits[i >> 3] >> (7 - (i & 7)) & 1)


def parse_files(spec: str, count: int) -> set[int]:
    """'0,2-4' -> {0, 2, 3, 4}. Numbers are the ones `btc info` prints."""
    chosen = set()
    try:
        for part in spec.split(","):
            lo, _, hi = part.strip().partition("-")
            chosen.update(range(int(lo), int(hi or lo) + 1))
    except ValueError:
        raise ValueError(f"--files wants numbers like 0,2-4, got {spec!r}") from None
    if not chosen or min(chosen) < 0 or max(chosen) >= count:
        raise ValueError(f"--files: this torrent has files 0 to {count - 1}")
    return chosen


class Storage:
    """Maps piece offsets onto the torrent's files, so a piece can span two files.

    Files in `skip` (not selected) never appear in the output folder: the few bytes of them that share a piece
    with a selected file go to a hidden file under .btc/ instead.
    """

    def __init__(self, torrent: Torrent, out_dir: Path, skip: set[int] = frozenset()):
        self.spans = []  # (start offset in torrent, length, path)
        self.existed = False
        offset = 0
        for n, (rel, length) in enumerate(torrent.files):
            path = out_dir / STATE_DIR / torrent.info_hash.hex() / str(n) if n in skip else out_dir / rel
            self.existed |= path.exists() and path.stat().st_size > 0
            if n not in skip:
                self._create(path, length)
            self.spans.append((offset, length, path))
            offset += length

    @staticmethod
    def _create(path: Path, length: int):
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "ab"):
            pass
        if path.stat().st_size != length:  # truncating touches the modification time, which resume data checks
            os.truncate(path, length)

    def _parts(self, offset: int, size: int):
        for start, length, path in self.spans:
            lo, hi = max(offset, start), min(offset + size, start + length)
            if lo < hi:
                yield path, length, lo - start, lo - offset, hi - lo

    def write(self, offset: int, data: bytes):
        for path, length, file_pos, data_pos, n in self._parts(offset, len(data)):
            if not path.exists():
                self._create(path, length)
            with open(path, "r+b") as f:
                f.seek(file_pos)
                f.write(data[data_pos:data_pos + n])

    def read(self, offset: int, size: int) -> bytes:
        out = bytearray()
        for path, _, file_pos, _, n in self._parts(offset, size):
            if not path.exists():
                out += bytes(n)
                continue
            with open(path, "rb") as f:
                f.seek(file_pos)
                out += f.read(n).ljust(n, b"\0")
        return bytes(out)

    def stamp(self) -> list[list[int]]:
        """Size and modification time of every file, so resume data can tell whether anything changed on disk."""
        out = []
        for _, _, path in self.spans:
            st = path.stat() if path.exists() else None
            out.append([st.st_size, st.st_mtime_ns] if st else [-1, 0])
        return out


class Download:
    """Shared state for every peer: which pieces we have, which are being fetched, and how rare each is."""

    def __init__(self, torrent: Torrent, out_dir: Path, proxy: str | None = None, files: set[int] | None = None):
        self.t = torrent
        self.proxy = proxy
        self.n = len(torrent.pieces)
        out_dir = Path(out_dir)
        skip = set(range(len(torrent.files))) - files if files is not None else set()
        self.storage = Storage(torrent, out_dir, skip)
        self.wanted = self._pieces_of(files) if files is not None else set(range(self.n))
        self.wanted_bytes = sum(torrent.piece_size(i) for i in self.wanted)
        self.resume_file = out_dir / STATE_DIR / f"{torrent.info_hash.hex()}.resume"
        self.uploaded_before = 0  # from earlier runs, kept in the resume data for --ratio
        self.have = set()
        self.checked = False      # True when pieces were hashed, False when resume data was trusted
        if self.storage.existed and not self._load_resume():
            self.have = self._check_pieces()
            self.checked = True
        self.missing = self.wanted - self.have  # wanted, not done and nobody fetching
        self.active = Counter()  # piece -> peers fetching it (more than one only in endgame)
        self.avail = [0] * self.n  # how many connected peers have each piece
        self.downloaded = self.uploaded = 0
        self.conns: set[Peer] = set()
        self.connections = Counter()  # (transport, encrypted) of every connection so far
        self.limit: seed.RateLimit | None = None  # shared upload limit, set by whoever runs the torrent
        self.paused = False
        self.port = 0      # where we accept peers, told to peers in the extension handshake (0 = not listening)
        self.dht_port = 0  # our DHT node's port, sent in PORT messages (0 = no DHT)
        self.pool: dict[tuple[str, int], int] = {}  # peers we heard of from other peers (PEX), with their flags
        self.pool_event = asyncio.Event()
        self.dht_nodes: list[tuple[str, int]] = []  # DHT nodes peers told us about in PORT messages
        self.finished = asyncio.Event()
        if self.wanted <= self.have:
            self.finished.set()

    def _pieces_of(self, files: set[int]) -> set[int]:
        pieces, offset = set(), 0
        for n, (_, length) in enumerate(self.t.files):
            if n in files and length:
                pieces.update(range(offset // self.t.piece_length, (offset + length - 1) // self.t.piece_length + 1))
            offset += length
        return pieces

    def _check_pieces(self) -> set[int]:
        t = self.t
        return {i for i in range(self.n) if hashlib.sha1(
            self.storage.read(i * t.piece_length, t.piece_size(i))).digest() == t.pieces[i]}

    def _load_resume(self) -> bool:
        """Trust saved resume data if no file changed since it was written. Returns False to hash instead."""
        try:
            saved = bencode.decode(self.resume_file.read_bytes())
            if saved[b"files"] != self.storage.stamp() or len(saved[b"have"]) != (self.n + 7) // 8:
                return False
        except (OSError, ValueError, KeyError, TypeError):
            return False
        self.have = {i for i in range(self.n) if has_piece(saved[b"have"], i)}
        self.uploaded_before = saved.get(b"uploaded", 0)
        return True

    def save_resume(self):
        try:
            self.resume_file.parent.mkdir(parents=True, exist_ok=True)
            data = {"have": self.bitfield(), "files": self.storage.stamp(), "uploaded": self.total_uploaded}
            self.resume_file.write_bytes(bencode.encode(data))
        except OSError:
            pass  # resume data is a shortcut; without it the next run re-checks the pieces

    @property
    def total_uploaded(self) -> int:
        return self.uploaded_before + self.uploaded

    @property
    def peers(self) -> int:
        return len(self.conns)

    @property
    def done_bytes(self) -> int:
        return sum(self.t.piece_size(i) for i in self.have & self.wanted)

    def bitfield(self) -> bytes:
        bits = bytearray((self.n + 7) // 8)
        for i in self.have:
            bits[i >> 3] |= 0x80 >> (i & 7)
        return bytes(bits)

    def count(self, bits: bytes, sign: int):
        for i in range(self.n):
            if has_piece(bits, i):
                self.avail[i] += sign

    def take(self, bits: bytes):
        """Pick the rarest missing piece this peer has; in endgame, help with one already being fetched."""
        choices = [i for i in self.missing if has_piece(bits, i)]
        if choices:
            if len(self.have) < RANDOM_FIRST:
                i = random.choice(choices)
            else:
                i = min(choices, key=lambda i: (self.avail[i], random.random()))
            self.missing.remove(i)
        else:
            choices = [i for i, n in self.active.items() if n and has_piece(bits, i)]
            if not choices:
                return None
            i = min(choices, key=lambda i: self.active[i])
        self.active[i] += 1
        return i

    def release(self, index: int):
        self.active[index] -= 1
        if not self.active[index] and index not in self.have and index in self.wanted:
            self.missing.add(index)

    def complete(self, index: int, data: bytes):
        if index in self.have:
            return  # another peer won the endgame race
        self.storage.write(index * self.t.piece_length, data)
        self.have.add(index)
        for c in list(self.conns):  # tell everyone, so peers can download it from us right away
            if has_piece(c.bits, index):
                c.useful -= index in self.wanted
            else:
                c.send(peer.HAVE, struct.pack(">I", index))
        if self.wanted <= self.have:
            self.finished.set()

    def add_peers(self, found: dict[tuple[str, int], int]):
        """Peers heard of from other peers. Whoever runs the torrent connects to them."""
        for addr, flags in found.items():
            if addr[1] and len(self.pool) < 500:
                self.pool[addr] = flags
        if found:
            self.pool_event.set()


class Peer:
    """One connection, both ways: we download pieces we lack and upload pieces they lack."""

    def __init__(self, dl: Download, reader, writer, addr: tuple[str, int], outgoing: bool, reserved: bytes,
                 transport: str = "tcp", encrypted: bool = False):
        self.dl, self.reader, self.writer = dl, reader, writer
        self.addr, self.outgoing, self.reserved = addr, outgoing, reserved
        self.transport, self.encrypted = transport, encrypted
        self.listen = addr if outgoing else None  # where this peer accepts connections, for PEX
        self.am_choking, self.am_interested = True, False
        self.peer_choking, self.peer_interested = True, False
        self.bits = bytearray((dl.n + 7) // 8)
        self.pieces = 0   # how many pieces they have
        self.useful = 0   # pieces they have that we still want
        self.sent = self.received = 0  # bytes this choke round, for choking
        self.ext: dict[bytes, int] = {}  # their extension message ids by name
        self.told: set[tuple[str, int]] = set()  # addresses we've sent them in PEX messages
        self.last_sent = time.monotonic()

    @property
    def is_seed(self) -> bool:
        return self.pieces == self.dl.n

    def pex_flags(self) -> int:
        """BEP 11 flags: 0x01 prefers encryption, 0x02 is a seed, 0x04 speaks uTP, 0x10 accepts connections."""
        return self.encrypted | self.is_seed << 1 | (self.transport == "utp") << 2 | self.outgoing << 4

    def send(self, msg_id: int, payload: bytes = b""):
        self.writer.write(peer.message(msg_id, payload))
        self.last_sent = time.monotonic()

    def set_choked(self, choked: bool):
        if choked != self.am_choking:
            self.am_choking = choked
            self.send(peer.CHOKE if choked else peer.UNCHOKE)

    def update_interest(self):
        want = self.useful > 0 and not self.dl.paused
        if want != self.am_interested:
            self.am_interested = want
            self.send(peer.INTERESTED if want else peer.NOT_INTERESTED)

    def _set_bit(self, i: int):
        if not has_piece(self.bits, i):
            self.bits[i >> 3] |= 0x80 >> (i & 7)
            self.pieces += 1
            self.dl.avail[i] += 1
            self.useful += i in self.dl.wanted and i not in self.dl.have

    def _set_bitfield(self, payload: bytes):
        dl = self.dl
        dl.count(self.bits, -1)
        self.bits[:] = payload
        if dl.n % 8:
            self.bits[-1] &= (0xff00 >> (dl.n % 8)) & 0xff  # ignore spare bits past the last piece
        dl.count(self.bits, +1)
        have = [i for i in range(dl.n) if has_piece(self.bits, i)]
        self.pieces = len(have)
        self.useful = sum(i in dl.wanted and i not in dl.have for i in have)

    def _hello(self):
        """Our BEP 10 extension handshake: ut_pex, and the port we accept peers on."""
        private = self.dl.t.private  # BEP 27: private torrents get peers only from their own trackers
        hello = {"m": {} if private else {"ut_pex": OUR_PEX}, "v": "btc 0.3", "reqq": 250}
        if self.dl.t.info_raw and not private:
            hello["m"]["ut_metadata"] = OUR_METADATA
            hello["metadata_size"] = len(self.dl.t.info_raw)
        if self.dl.port:
            hello["p"] = self.dl.port
        self.send(peer.EXTENDED, b"\0" + bencode.encode(hello))

    def _send_pex(self):
        current = {c.listen: c.pex_flags() for c in self.dl.conns if c is not self and c.listen}
        added = [a for a in current if a not in self.told][:PEX_MAX]
        dropped = [a for a in self.told if a not in current][:PEX_MAX]
        if not added and not dropped:
            return
        msg = {}
        for key, ipv6 in ((b"", False), (b"6", True)):
            new = [a for a in added if (":" in a[0]) == ipv6]
            gone = [a for a in dropped if (":" in a[0]) == ipv6]
            msg[b"added" + key] = b"".join(peer.pack_addr(a) for a in new)
            msg[b"added" + key + b".f"] = bytes(current[a] for a in new)
            msg[b"dropped" + key] = b"".join(peer.pack_addr(a) for a in gone)
        self.send(peer.EXTENDED, bytes([self.ext[b"ut_pex"]]) + bencode.encode(msg))
        self.told = (self.told | set(added)) - set(dropped)

    def _on_extended(self, payload: bytes):
        if not payload:
            return
        body, _ = bencode.decode_prefix(payload, 1)  # ut_metadata data messages carry raw bytes after the dict
        if not isinstance(body, dict):
            return
        if payload[0] == 0:  # their extension handshake
            m = body.get(b"m", {})
            if isinstance(m, dict):
                self.ext = {k: v for k, v in m.items() if isinstance(v, int) and 0 < v < 256}
            port = body.get(b"p")
            if not self.outgoing and isinstance(port, int) and 0 < port < 65536:
                self.listen = (self.addr[0], port)
        elif payload[0] == OUR_PEX and not self.dl.t.private:
            found = {}
            for key, ipv6 in ((b"added", False), (b"added6", True)):
                raw, flags = body.get(key, b""), body.get(key + b".f", b"")
                if isinstance(raw, bytes):
                    for n, addr in enumerate(peer.unpack_addrs(raw, ipv6)[:PEX_MAX]):
                        found[addr] = flags[n] if isinstance(flags, bytes) and n < len(flags) else 0
            self.dl.add_peers(found)
        elif (payload[0] == OUR_METADATA and not self.dl.t.private and b"ut_metadata" in self.ext
              and body.get(b"msg_type") == 0):
            raw, piece = self.dl.t.info_raw, body.get(b"piece")
            their_id = bytes([self.ext[b"ut_metadata"]])
            if isinstance(piece, int) and 0 <= piece * METADATA_PIECE < len(raw):
                chunk = raw[piece * METADATA_PIECE:(piece + 1) * METADATA_PIECE]
                header = bencode.encode({"msg_type": 1, "piece": piece, "total_size": len(raw)})
                self.send(peer.EXTENDED, their_id + header + chunk)
            else:
                self.send(peer.EXTENDED, their_id + bencode.encode({"msg_type": 2, "piece": piece or 0}))

    async def run(self):
        """Trade with this peer until it fails, goes silent, or we have nothing left to trade."""
        dl, t = self.dl, self.dl.t
        dl.conns.add(self)
        dl.connections[self.transport, self.encrypted] += 1
        piece = None
        size, todo, inflight, blocks, bad = 0, [], set(), {}, 0
        reading = None
        last_heard = last_pex = time.monotonic()
        try:
            if self.reserved[5] & 0x10:
                self._hello()
            if self.reserved[7] & 0x01 and dl.dht_port:
                self.send(peer.PORT, struct.pack(">H", dl.dht_port))
            if dl.have:
                self.send(peer.BITFIELD, dl.bitfield())
            while True:
                if dl.finished.is_set() and self.is_seed:
                    return  # two seeds have nothing to trade
                if piece is not None and piece in dl.have:  # someone else finished it (endgame)
                    for off in inflight:
                        self.send(peer.CANCEL, struct.pack(">III", piece, off, min(BLOCK, size - off)))
                    dl.release(piece)
                    piece = None
                self.update_interest()
                if piece is None and self.am_interested and not self.peer_choking:
                    if (piece := dl.take(self.bits)) is not None:
                        size = t.piece_size(piece)
                        todo, inflight, blocks = list(range(0, size, BLOCK)), set(), {}
                if piece is not None and not self.peer_choking:
                    while todo and len(inflight) < PIPELINE:
                        off = todo.pop(0)
                        self.send(peer.REQUEST, struct.pack(">III", piece, off, min(BLOCK, size - off)))
                        inflight.add(off)
                now = time.monotonic()
                if b"ut_pex" in self.ext and not t.private and now - last_pex >= PEX_EVERY:
                    self._send_pex()
                    last_pex = now
                if now - self.last_sent >= KEEPALIVE:
                    self.writer.write(struct.pack(">I", 0))
                    self.last_sent = now
                await self.writer.drain()

                if reading is None:  # one read stays pending across timeouts, so a message is never cut in half
                    reading = asyncio.ensure_future(peer.read_message(self.reader))
                wait = min(TIMEOUT, 5)
                if b"ut_pex" in self.ext and not t.private:  # wake up in time for the next peer exchange message
                    wait = max(0.05, min(wait, last_pex + PEX_EVERY - time.monotonic()))
                await asyncio.wait({reading}, timeout=wait)
                if not reading.done():
                    if time.monotonic() - last_heard > (TIMEOUT if self.am_interested else IDLE_TIMEOUT):
                        return
                    continue
                msg, reading = reading.result(), None
                last_heard = time.monotonic()
                if msg is None:
                    continue
                msg_id, payload = msg
                if msg_id == peer.CHOKE:
                    self.peer_choking = True
                    if piece is not None:  # a choke drops our requests; ask again after unchoke
                        todo, inflight = sorted(set(todo) | inflight), set()
                elif msg_id == peer.UNCHOKE:
                    self.peer_choking = False
                elif msg_id == peer.INTERESTED:
                    self.peer_interested = True
                    unchoked = sum(not c.am_choking for c in dl.conns)
                    if not dl.paused and unchoked < seed.UNCHOKE_SLOTS:  # free slot: don't wait for the next round
                        self.set_choked(False)
                elif msg_id == peer.NOT_INTERESTED:
                    self.peer_interested = False
                    self.set_choked(True)
                elif msg_id == peer.HAVE and len(payload) == 4:
                    (i,) = struct.unpack(">I", payload)
                    if i < dl.n:
                        self._set_bit(i)
                elif msg_id == peer.BITFIELD and len(payload) == len(self.bits):
                    self._set_bitfield(payload)
                elif msg_id == peer.REQUEST and len(payload) == 12 and not self.am_choking:
                    index, begin, length = struct.unpack(">III", payload)
                    if index not in dl.have or not 0 < length <= seed.MAX_REQUEST or begin + length > t.piece_size(index):
                        continue
                    if dl.limit:
                        await dl.limit.take(length)
                    block = dl.storage.read(index * t.piece_length + begin, length)
                    self.send(peer.PIECE, struct.pack(">II", index, begin) + block)
                    self.sent += length
                    dl.uploaded += length
                elif msg_id == peer.PIECE and piece is not None and len(payload) >= 8:
                    i, off = struct.unpack(">II", payload[:8])
                    data = payload[8:]
                    if i != piece or off not in inflight or len(data) != min(BLOCK, size - off):
                        continue  # late, cancelled or unasked block
                    inflight.discard(off)
                    blocks[off] = data
                    self.received += len(data)
                    dl.downloaded += len(data)
                    if not todo and not inflight:
                        whole = b"".join(blocks[o] for o in sorted(blocks))
                        if hashlib.sha1(whole).digest() == t.pieces[piece]:
                            dl.complete(piece, whole)
                        else:
                            bad += 1
                        dl.release(piece)
                        piece = None
                        if bad >= MAX_BAD_PIECES:
                            return
                elif msg_id == peer.PORT and len(payload) == 2 and dl.dht_port:
                    (port,) = struct.unpack(">H", payload)
                    if port and len(dl.dht_nodes) < 100:
                        dl.dht_nodes.append((self.addr[0], port))
                elif msg_id == peer.EXTENDED:
                    self._on_extended(payload)
        except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
            pass
        finally:
            if reading is not None:
                reading.cancel()
            if piece is not None:
                dl.release(piece)
            dl.conns.discard(self)
            dl.count(self.bits, -1)
            self.writer.close()


def size_text(n: float) -> str:
    return f"{n / 1048576:.1f} MiB"


async def progress(dl: Download, stream=sys.stderr):
    start = time.monotonic()
    while True:
        await asyncio.sleep(1)
        speed = dl.downloaded / (time.monotonic() - start)
        done = len(dl.have & dl.wanted) / max(1, len(dl.wanted))
        left = dl.wanted_bytes * (1 - done)
        eta = f"{int(left / speed) // 60}m{int(left / speed) % 60:02d}s" if speed else "--"
        stream.write(f"\r{100 * done:5.1f}%  {speed / 1048576:6.2f} MiB/s  "
                     f"{dl.peers:2d} peers  ETA {eta}   ")
        stream.flush()


async def download(torrent: Torrent, out_dir: Path, rounds: int = 5, show_progress: bool = True,
                   use_dht: bool = False, proxy: str | None = None, files: set[int] | None = None,
                   **options) -> Download:
    """Download into out_dir, keeping pieces already there. Gives up after `rounds` rounds with no new pieces.

    Peers can download from us while we download (on a random port). options go to session.Client.
    """
    from btc import session  # session builds on this module

    client = session.Client(port=0, proxy=proxy, dht=use_dht, **options)
    await client.start()
    bar = None
    try:
        s = client.add(torrent, out_dir, files, seed=False, rounds=rounds)
        bar = asyncio.create_task(progress(s.dl)) if show_progress else None
        await s.run()
    finally:
        if bar:
            bar.cancel()
            sys.stderr.write("\n")
        await client.close()
    if s.error:
        raise RuntimeError(s.error)
    return s.dl
