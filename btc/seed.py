"""Uploading: choke rounds (BEP 3) and a shared upload limit. The requests themselves are answered in download.Peer."""
import asyncio
import random
import time

UNCHOKE_SLOTS = 4    # peers we upload to at once
CHOKE_ROUND = 10     # seconds between re-ranking peers
OPTIMISTIC_EVERY = 3  # every 3rd round (30 s) a random peer gets a turn
MAX_REQUEST = 1 << 17  # most clients ask for 16 KiB; refuse anything absurd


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


async def choke_rounds(dl):
    """Every round, keep uploading to the peers that serve us best (or, once we're done, take the most from us).

    While downloading this is tit-for-tat: peers that send us the most get our upload slots.
    """
    rounds, optimistic = 0, None
    while True:
        await asyncio.sleep(CHOKE_ROUND)
        rounds += 1
        done = dl.finished.is_set()
        interested = [c for c in dl.conns if c.peer_interested]
        best = sorted(interested, key=lambda c: c.sent if done else c.received, reverse=True)[:UNCHOKE_SLOTS]
        others = [c for c in interested if c not in best]
        if rounds % OPTIMISTIC_EVERY == 0 or optimistic not in others:
            optimistic = random.choice(others) if others else None
        for c in list(dl.conns):
            c.set_choked(dl.paused or (c not in best and c is not optimistic))
            c.sent = c.received = 0


async def start_seeding(dl, peer_id: bytes, port: int, upload_limit: int = 0, host: str = "0.0.0.0"):
    """Accept peers for one torrent. Returns (server, choker task); keep both alive while seeding."""
    from btc import download, peer, session  # imported here: download imports this module

    dl.limit = RateLimit(upload_limit)

    async def handle(reader, writer):
        try:
            reader, writer, _, theirs, encrypted = await asyncio.wait_for(
                session.accept_handshake(reader, writer, {dl.t.info_hash: dl}, peer_id), 10)
        except (OSError, ValueError, KeyError, TimeoutError, asyncio.IncompleteReadError):
            writer.close()
            return
        addr = peer.norm_addr(writer.get_extra_info("peername"))
        await download.Peer(dl, reader, writer, addr, False, theirs, encrypted=encrypted).run()

    server = await asyncio.start_server(handle, host, port)
    return server, asyncio.create_task(choke_rounds(dl))
