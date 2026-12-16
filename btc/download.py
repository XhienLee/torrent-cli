"""Download a torrent from many peers at once, checking every piece's SHA-1."""
import asyncio
import hashlib
import os
import random
import struct
import sys
import time
from pathlib import Path

from btc import peer, tracker
from btc.metainfo import Torrent

BLOCK = 1 << 14   # peers drop clients that ask for more than 16 KiB at a time
PIPELINE = 5      # requests kept in flight per peer
MAX_PEERS = 30
MAX_BAD_PIECES = 3
TIMEOUT = 30


def make_peer_id() -> bytes:
    return b"-BC0001-" + bytes(random.choice(b"0123456789abcdef") for _ in range(12))


class Storage:
    """Maps piece offsets onto the torrent's files, so a piece can span two files."""

    def __init__(self, torrent: Torrent, out_dir: Path):
        self.spans = []  # (start offset in torrent, length, path)
        offset = 0
        for rel, length in torrent.files:
            path = out_dir / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "ab"):
                pass
            os.truncate(path, length)
            self.spans.append((offset, length, path))
            offset += length

    def write(self, offset: int, data: bytes):
        end = offset + len(data)
        for start, length, path in self.spans:
            lo, hi = max(offset, start), min(end, start + length)
            if lo < hi:
                with open(path, "r+b") as f:
                    f.seek(lo - start)
                    f.write(data[lo - offset:hi - offset])


class Download:
    def __init__(self, torrent: Torrent, out_dir: Path):
        self.t = torrent
        self.storage = Storage(torrent, out_dir)
        self.missing = set(range(len(torrent.pieces)))  # not done and not being fetched
        self.done = 0
        self.downloaded = 0
        self.peers = 0
        self.finished = asyncio.Event()
        if not torrent.pieces:
            self.finished.set()

    def take(self, bits: bytearray):
        for i in self.missing:
            if bits[i >> 3] >> (7 - (i & 7)) & 1:
                self.missing.remove(i)
                return i
        return None

    def release(self, index: int):
        self.missing.add(index)

    def complete(self, index: int, data: bytes):
        self.storage.write(index * self.t.piece_length, data)
        self.done += 1
        self.downloaded += len(data)
        if self.done == len(self.t.pieces):
            self.finished.set()


async def run_peer(dl: Download, addr: tuple[str, int], peer_id: bytes):
    """Fetch whole pieces from one peer until the torrent is done or the peer fails."""
    t = dl.t
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(*addr), 10)
    except (OSError, TimeoutError):
        return
    piece = None
    connected = False
    try:
        await asyncio.wait_for(peer.handshake(reader, writer, t.info_hash, peer_id), 10)
        dl.peers += 1
        connected = True
        writer.write(peer.message(peer.INTERESTED))
        bits = bytearray((len(t.pieces) + 7) // 8)
        choked, bad = True, 0
        while not dl.finished.is_set():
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
                if i < len(t.pieces):
                    bits[i >> 3] |= 0x80 >> (i & 7)
            elif msg_id == peer.BITFIELD and len(payload) == len(bits):
                bits[:] = payload
            elif msg_id == peer.PIECE and piece is not None and len(payload) >= 8:
                i, off = struct.unpack(">II", payload[:8])
                data = payload[8:]
                if i != piece or off not in inflight or len(data) != min(BLOCK, size - off):
                    continue  # late or unasked block
                inflight.discard(off)
                blocks[off] = data
                if not todo and not inflight:
                    whole = b"".join(blocks[o] for o in sorted(blocks))
                    if hashlib.sha1(whole).digest() == t.pieces[piece]:
                        dl.complete(piece, whole)
                    else:
                        dl.release(piece)
                        bad += 1
                        if bad >= MAX_BAD_PIECES:
                            piece = None
                            return
                    piece = None
    except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
        pass
    finally:
        if piece is not None:
            dl.release(piece)
        if connected:
            dl.peers -= 1
        writer.close()


async def progress(dl: Download, stream=sys.stderr):
    start, total = time.monotonic(), dl.t.total_length
    while True:
        await asyncio.sleep(1)
        elapsed = time.monotonic() - start
        speed = dl.downloaded / elapsed
        left = total - dl.downloaded
        eta = f"{int(left / speed) // 60}m{int(left / speed) % 60:02d}s" if speed else "--"
        stream.write(f"\r{100 * dl.done / len(dl.t.pieces):5.1f}%  {speed / 1048576:6.2f} MiB/s  "
                     f"{dl.peers:2d} peers  ETA {eta}   ")
        stream.flush()


async def download(torrent: Torrent, out_dir: Path, rounds: int = 3, show_progress: bool = True):
    """Download into out_dir. Re-asks the trackers if every peer drops before the end."""
    dl = Download(torrent, Path(out_dir))
    peer_id = make_peer_id()
    bar = asyncio.create_task(progress(dl)) if show_progress else None
    try:
        for _ in range(rounds):
            if dl.finished.is_set():
                break
            peers = await asyncio.to_thread(tracker.find_peers, torrent.trackers, torrent.info_hash, peer_id,
                                            torrent.total_length - dl.downloaded)
            tasks = [asyncio.create_task(run_peer(dl, a, peer_id)) for a in peers[:MAX_PEERS]]
            finished = asyncio.create_task(dl.finished.wait())
            await asyncio.wait([finished, asyncio.gather(*tasks, return_exceptions=True)],
                               return_when=asyncio.FIRST_COMPLETED)
            finished.cancel()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        if bar:
            bar.cancel()
            sys.stderr.write("\n")
    if not dl.finished.is_set():
        raise RuntimeError(f"ran out of peers with {dl.done}/{len(torrent.pieces)} pieces")
    return dl
