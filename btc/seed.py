"""Share pieces we have: answer requests, choke rounds (BEP 3) and an upload limit."""
import asyncio
import random
import struct
import time

from btc import peer
from btc.download import BLOCK, Download

UNCHOKE_SLOTS = 4    # peers we upload to at once
CHOKE_ROUND = 10     # seconds between re-ranking peers
OPTIMISTIC_EVERY = 3  # every 3rd round (30 s) a random peer gets a turn
MAX_REQUEST = 8 * BLOCK  # most clients ask for 16 KiB; refuse anything absurd


class RateLimit:
    """Token bucket shared by every connection. rate is bytes per second; 0 means no limit."""

    def __init__(self, rate: int):
        self.rate, self.tokens, self.last = rate, rate, time.monotonic()

    async def take(self, n: int):
        while self.rate:
            now = time.monotonic()
            self.tokens = min(max(self.rate, MAX_REQUEST), self.tokens + (now - self.last) * self.rate)
            self.last = now
            if self.tokens >= n:
                self.tokens -= n
                return
            await asyncio.sleep((n - self.tokens) / self.rate)


class Conn:
    def __init__(self, writer: asyncio.StreamWriter):
        self.writer = writer
        self.interested = False
        self.choked = True  # we start by choking everyone
        self.sent = 0       # bytes sent this round, used to rank peers

    def set_choked(self, choked: bool):
        if choked != self.choked:
            self.choked = choked
            self.writer.write(peer.message(peer.CHOKE if choked else peer.UNCHOKE))


async def start_seeding(dl: Download, peer_id: bytes, port: int, upload_limit: int = 0, host: str = "0.0.0.0"):
    """Listen for peers. Returns (server, choker task); keep both alive while seeding."""
    t = dl.t
    conns: set[Conn] = set()
    limit = RateLimit(upload_limit)

    async def handle(reader, writer):
        conn = Conn(writer)
        try:
            theirs = await asyncio.wait_for(reader.readexactly(68), 10)
            if theirs[:20] != peer.PSTR or theirs[28:48] != t.info_hash:
                return
            writer.write(peer.handshake_bytes(t.info_hash, peer_id) + peer.message(peer.BITFIELD, dl.bitfield()))
            conns.add(conn)
            while True:
                msg = await asyncio.wait_for(peer.read_message(reader), 150)  # keep-alives come every 2 minutes
                if msg is None:
                    continue
                msg_id, payload = msg
                if msg_id == peer.INTERESTED:
                    conn.interested = True
                    if sum(not c.choked for c in conns) < UNCHOKE_SLOTS:  # free slot: don't wait for the next round
                        conn.set_choked(False)
                elif msg_id == peer.NOT_INTERESTED:
                    conn.interested = False
                    conn.set_choked(True)
                elif msg_id == peer.REQUEST and len(payload) == 12 and not conn.choked:
                    index, begin, length = struct.unpack(">III", payload)
                    if index not in dl.have or not 0 < length <= MAX_REQUEST or begin + length > t.piece_size(index):
                        continue
                    await limit.take(length)
                    block = dl.storage.read(index * t.piece_length + begin, length)
                    writer.write(peer.message(peer.PIECE, struct.pack(">II", index, begin) + block))
                    conn.sent += length
                    dl.uploaded += length
                await writer.drain()
        except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
            pass
        finally:
            conns.discard(conn)
            writer.close()

    async def choke_rounds():
        rounds, optimistic = 0, None
        while True:
            await asyncio.sleep(CHOKE_ROUND)
            rounds += 1
            interested = [c for c in conns if c.interested]
            best = sorted(interested, key=lambda c: c.sent, reverse=True)[:UNCHOKE_SLOTS]
            others = [c for c in interested if c not in best]
            if rounds % OPTIMISTIC_EVERY == 0 or optimistic not in others:
                optimistic = random.choice(others) if others else None
            for c in list(conns):
                c.set_choked(c not in best and c is not optimistic)
                c.sent = 0

    server = await asyncio.start_server(handle, host, port)
    return server, asyncio.create_task(choke_rounds())
