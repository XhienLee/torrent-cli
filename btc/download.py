"""Download a torrent from many peers at once, checking every piece's SHA-1."""
import asyncio
import hashlib
import os
import random
import struct
import sys
import time
from collections import Counter
from pathlib import Path

from btc import peer, tracker
from btc import proxy as socks
from btc.metainfo import Torrent

BLOCK = 1 << 14   # peers drop clients that ask for more than 16 KiB at a time
PIPELINE = 5      # requests kept in flight per peer
MAX_PEERS = 30
MAX_BAD_PIECES = 3
TIMEOUT = 30      # drop a peer that sends nothing for this long
REANNOUNCE = 60   # ask the trackers and DHT for more peers this often
RETRY_DELAY = 5   # wait before asking again when nobody answered at all
RANDOM_FIRST = 4  # pick the first pieces at random so we have something to trade sooner


def make_peer_id() -> bytes:
    return b"-BC0001-" + bytes(random.choice(b"0123456789abcdef") for _ in range(12))


async def open_peer(addr: tuple[str, int], proxy: str | None = None):
    """TCP connection to a peer, directly or through a SOCKS5 proxy."""
    if proxy:
        sock = await asyncio.to_thread(socks.connect, proxy, *addr)
        return await asyncio.open_connection(sock=sock)
    return await asyncio.open_connection(*addr)


def has_piece(bits: bytes, i: int) -> bool:
    return bool(bits[i >> 3] >> (7 - (i & 7)) & 1)


class Storage:
    """Maps piece offsets onto the torrent's files, so a piece can span two files."""

    def __init__(self, torrent: Torrent, out_dir: Path):
        self.spans = []  # (start offset in torrent, length, path)
        self.existed = False
        offset = 0
        for rel, length in torrent.files:
            path = out_dir / rel
            self.existed |= path.exists() and path.stat().st_size > 0
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "ab"):
                pass
            os.truncate(path, length)
            self.spans.append((offset, length, path))
            offset += length

    def _parts(self, offset: int, size: int):
        for start, length, path in self.spans:
            lo, hi = max(offset, start), min(offset + size, start + length)
            if lo < hi:
                yield path, lo - start, lo - offset, hi - lo

    def write(self, offset: int, data: bytes):
        for path, file_pos, data_pos, n in self._parts(offset, len(data)):
            with open(path, "r+b") as f:
                f.seek(file_pos)
                f.write(data[data_pos:data_pos + n])

    def read(self, offset: int, size: int) -> bytes:
        out = bytearray()
        for path, file_pos, _, n in self._parts(offset, size):
            with open(path, "rb") as f:
                f.seek(file_pos)
                out += f.read(n)
        return bytes(out)


class Download:
    """Shared state for every peer: which pieces we have, which are being fetched, and how rare each is."""

    def __init__(self, torrent: Torrent, out_dir: Path, proxy: str | None = None):
        self.t = torrent
        self.proxy = proxy
        self.n = len(torrent.pieces)
        self.storage = Storage(torrent, Path(out_dir))
        self.have = set()
        if self.storage.existed:  # resume: keep every piece already on disk that passes its hash
            self.have = {i for i in range(self.n) if hashlib.sha1(
                self.storage.read(i * torrent.piece_length, torrent.piece_size(i))).digest() == torrent.pieces[i]}
        self.missing = set(range(self.n)) - self.have  # not done and nobody fetching
        self.active = Counter()  # piece -> peers fetching it (more than one only in endgame)
        self.avail = [0] * self.n  # how many connected peers have each piece
        self.downloaded = self.uploaded = 0
        self.peers = 0
        self.finished = asyncio.Event()
        if len(self.have) == self.n:
            self.finished.set()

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
        if not self.active[index] and index not in self.have:
            self.missing.add(index)

    def complete(self, index: int, data: bytes):
        if index in self.have:
            return  # another peer won the endgame race
        self.storage.write(index * self.t.piece_length, data)
        self.have.add(index)
        self.downloaded += len(data)
        if len(self.have) == self.n:
            self.finished.set()


async def run_peer(dl: Download, addr: tuple[str, int], peer_id: bytes):
    """Fetch whole pieces from one peer until the torrent is done or the peer fails."""
    t = dl.t
    try:
        reader, writer = await asyncio.wait_for(open_peer(addr, dl.proxy), 10)
    except (OSError, TimeoutError):
        return
    piece = None
    connected = False
    bits = bytearray((dl.n + 7) // 8)
    try:
        await asyncio.wait_for(peer.handshake(reader, writer, t.info_hash, peer_id), 10)
        dl.peers += 1
        connected = True
        writer.write(peer.message(peer.INTERESTED))
        choked, bad = True, 0
        size, todo, inflight, blocks = 0, [], set(), {}
        while not dl.finished.is_set():
            if piece is not None and piece in dl.have:  # someone else finished it (endgame)
                for off in inflight:
                    writer.write(peer.message(peer.CANCEL, struct.pack(">III", piece, off, min(BLOCK, size - off))))
                dl.release(piece)
                piece = None
            if piece is None and (piece := dl.take(bits)) is not None:
                size = t.piece_size(piece)
                todo, inflight, blocks = list(range(0, size, BLOCK)), set(), {}
            if piece is not None and not choked:
                while todo and len(inflight) < PIPELINE:
                    off = todo.pop(0)
                    writer.write(peer.message(peer.REQUEST, struct.pack(">III", piece, off, min(BLOCK, size - off))))
                    inflight.add(off)
            await writer.drain()

            msg = await asyncio.wait_for(peer.read_message(reader), TIMEOUT)
            if msg is None:
                continue
            msg_id, payload = msg
            if msg_id == peer.CHOKE:
                choked = True
                if piece is not None:  # a choke drops our requests; ask again after unchoke
                    todo, inflight = sorted(set(todo) | inflight), set()
            elif msg_id == peer.UNCHOKE:
                choked = False
            elif msg_id == peer.HAVE and len(payload) == 4:
                (i,) = struct.unpack(">I", payload)
                if i < dl.n and not has_piece(bits, i):
                    bits[i >> 3] |= 0x80 >> (i & 7)
                    dl.avail[i] += 1
            elif msg_id == peer.BITFIELD and len(payload) == len(bits):
                dl.count(bits, -1)
                bits[:] = payload
                dl.count(bits, +1)
            elif msg_id == peer.PIECE and piece is not None and len(payload) >= 8:
                i, off = struct.unpack(">II", payload[:8])
                data = payload[8:]
                if i != piece or off not in inflight or len(data) != min(BLOCK, size - off):
                    continue  # late, cancelled or unasked block
                inflight.discard(off)
                blocks[off] = data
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
    except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
        pass
    finally:
        if piece is not None:
            dl.release(piece)
        if connected:
            dl.peers -= 1
            dl.count(bits, -1)
        writer.close()


def size_text(n: float) -> str:
    return f"{n / 1048576:.1f} MiB"


async def progress(dl: Download, stream=sys.stderr):
    start = time.monotonic()
    while True:
        await asyncio.sleep(1)
        speed = dl.downloaded / (time.monotonic() - start)
        left = dl.t.total_length * (1 - len(dl.have) / dl.n)
        eta = f"{int(left / speed) // 60}m{int(left / speed) % 60:02d}s" if speed else "--"
        stream.write(f"\r{100 * len(dl.have) / dl.n:5.1f}%  {speed / 1048576:6.2f} MiB/s  "
                     f"{dl.peers:2d} peers  ETA {eta}   ")
        stream.flush()


async def download(torrent: Torrent, out_dir: Path, rounds: int = 5, show_progress: bool = True,
                   use_dht: bool = False, proxy: str | None = None) -> Download:
    """Download into out_dir, keeping pieces already there. Gives up after `rounds` rounds with no new pieces."""
    dl = Download(torrent, Path(out_dir), proxy)
    peer_id = make_peer_id()
    bar = asyncio.create_task(progress(dl)) if show_progress else None
    finished = asyncio.create_task(dl.finished.wait())
    active, stalls, last_error = {}, 0, ""
    try:
        while not dl.finished.is_set():
            try:
                peers = await asyncio.to_thread(tracker.find_peers, torrent.trackers, torrent.info_hash, peer_id,
                                                max(0, torrent.total_length - torrent.piece_length * len(dl.have)),
                                                use_dht=use_dht, proxy=proxy)
            except RuntimeError as e:
                peers, last_error = [], f": {e}"
            for addr in peers:
                if addr not in active and len(active) < MAX_PEERS:
                    active[addr] = asyncio.create_task(run_peer(dl, addr, peer_id))
            done_before = len(dl.have)
            if active:
                everyone = asyncio.gather(*active.values(), return_exceptions=True)
                await asyncio.wait([finished, everyone], timeout=REANNOUNCE, return_when=asyncio.FIRST_COMPLETED)
                active = {a: task for a, task in active.items() if not task.done()}
            else:
                await asyncio.sleep(RETRY_DELAY)
            stalls = 0 if len(dl.have) > done_before else stalls + 1
            if stalls >= rounds:
                break
    finally:
        finished.cancel()
        for task in active.values():
            task.cancel()
        await asyncio.gather(*active.values(), return_exceptions=True)
        if bar:
            bar.cancel()
            sys.stderr.write("\n")
    if not dl.finished.is_set():
        raise RuntimeError(f"ran out of peers with {len(dl.have)}/{dl.n} pieces{last_error}")
    return dl
