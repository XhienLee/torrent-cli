"""uTP (BEP 29): ordered, reliable streams over UDP, with LEDBAT congestion control that backs off when the
line gets busy, so a big torrent doesn't slow down the rest of your internet.

Each connection gives back an asyncio.StreamReader and a writer-like object, so the peer code can't tell uTP from TCP.
"""
import asyncio
import os
import random
import struct
import time

ST_DATA, ST_FIN, ST_STATE, ST_RESET, ST_SYN = range(5)
VERSION = 1
HEADER = struct.Struct(">BBHIIIHH")
MSS = 1200             # payload per packet, safely under a typical MTU
TARGET = 100_000       # LEDBAT: aim for 100 ms of queueing delay
GAIN = 1
MAX_CWND = 1 << 20
RECV_WINDOW = 1 << 20  # bytes we let a peer have in flight to us
MIN_RTO, MAX_RTO = 0.5, 6.0
MAX_TRIES = 6          # a packet sent this many times without an ack ends the connection
TICK = 0.1             # how often timeouts are checked
HIGH_WATER = 1 << 16   # drain() waits while this much is queued
SACK_BITS = 256        # packets past the gap that one selective ack can describe


def now_us() -> int:
    return int(time.monotonic() * 1_000_000) & 0xFFFFFFFF


def seq_before(a: int, b: int) -> bool:
    """a comes before b, with 16-bit sequence numbers that wrap."""
    return a != b and (b - a) & 0xFFFF < 0x8000


class Connection:
    """One uTP connection. It is also the writer half that the peer code uses."""

    def __init__(self, sock: "Socket", addr, recv_id: int, send_id: int, seq: int):
        self.sock, self.addr = sock, addr
        self.recv_id, self.send_id = recv_id, send_id
        self.seq = seq      # next sequence number to send
        self.ack = 0        # last sequence number received in order
        self.reader = asyncio.StreamReader()
        self.outbuf = bytearray()
        self.inflight = {}  # seq -> [type, payload, last sent, tries]
        self.inflight_bytes = 0
        self.ooo = {}       # packets received out of order: seq -> (type, payload)
        self.cwnd = 2 * MSS
        self.slow_start = True
        self.their_wnd = MSS
        self.rtt = None
        self.rttvar = 0.0
        self.rto = 1.0
        self.reply_micro = 0
        self.base_delay = None
        self.last_ack_seen = None
        self.dup_acks = 0
        self.last_cut = 0.0
        self.connected = asyncio.get_running_loop().create_future()
        self.drained = asyncio.Event()
        self.drained.set()
        self.closing = self.closed = False
        self.fin_seq = None
        self.ack_pending = False

    # writer interface -------------------------------------------------------------------------------------------
    def write(self, data: bytes):
        if self.closing:
            return  # like a closed TCP transport: drop it, drain() reports the error
        self.outbuf += data
        self._flush()

    async def drain(self):
        if self.closed:
            raise ConnectionResetError("uTP connection closed")
        while len(self.outbuf) > HIGH_WATER and not self.closed:
            self.drained.clear()
            await self.drained.wait()

    def close(self):
        if not self.closing:
            self.closing = True
            self._flush()

    def is_closing(self) -> bool:
        return self.closing

    def get_extra_info(self, name, default=None):
        return self.addr if name == "peername" else default

    # sending ----------------------------------------------------------------------------------------------------
    def _packet(self, kind: int, seq: int, payload: bytes = b"") -> bytes:
        window = max(0, RECV_WINDOW - len(self.reader._buffer))
        conn_id = self.recv_id if kind == ST_SYN else self.send_id
        sack = self._sack() if kind == ST_STATE else b""
        header = HEADER.pack(kind << 4 | VERSION, 1 if sack else 0, conn_id, now_us(), self.reply_micro, window, seq,
                             self.ack)
        return header + (bytes([0, len(sack)]) + sack if sack else b"") + payload

    def _sack(self) -> bytes:
        """Selective ack: bit i says we already have packet ack + 2 + i, so the sender only resends the gaps."""
        offsets = [(s - self.ack - 2) & 0xFFFF for s in self.ooo]
        offsets = [o for o in offsets if o < SACK_BITS]
        if not offsets:
            return b""
        mask = bytearray(-(-(max(offsets) + 1) // 32) * 4)
        for o in offsets:
            mask[o >> 3] |= 1 << (o & 7)
        return bytes(mask)

    def _send_new(self, kind: int, payload: bytes = b""):
        seq = self.seq
        self.seq = (self.seq + 1) & 0xFFFF
        self.inflight[seq] = [kind, payload, time.monotonic(), 1]
        self.inflight_bytes += len(payload)
        self.sock.send(self._packet(kind, seq, payload), self.addr)

    def _send_ack(self):
        self.ack_pending = False
        if not self.closed:
            self.sock.send(self._packet(ST_STATE, self.seq), self.addr)

    def _flush(self):
        if self.closed or not self.connected.done():
            return
        window = min(self.cwnd, max(self.their_wnd, MSS))
        while self.outbuf and (self.inflight_bytes + min(MSS, len(self.outbuf)) <= window or not self.inflight):
            chunk = bytes(self.outbuf[:MSS])
            del self.outbuf[:MSS]
            self._send_new(ST_DATA, chunk)
        if self.closing and not self.outbuf and self.fin_seq is None:
            self.fin_seq = self.seq
            self._send_new(ST_FIN)
        if len(self.outbuf) <= HIGH_WATER:
            self.drained.set()

    def _resend(self, seq: int):
        entry = self.inflight[seq]
        entry[2], entry[3] = time.monotonic(), entry[3] + 1
        self.sock.send(self._packet(entry[0], seq, entry[1]), self.addr)

    # receiving --------------------------------------------------------------------------------------------------
    def on_packet(self, kind: int, ts: int, ts_diff: int, wnd: int, seq: int, ack: int, payload: bytes,
                  sack: bytes = b""):
        self.reply_micro = (now_us() - ts) & 0xFFFFFFFF
        self.their_wnd = wnd
        if kind == ST_RESET:
            self._shut(ConnectionResetError("peer reset the uTP connection"))
            return
        if not self.connected.done():
            if kind != ST_STATE:
                return
            self.ack = (seq - 1) & 0xFFFF  # their next data packet carries this STATE's seq
            self.connected.set_result(None)
        self._on_ack(ack, ts_diff, kind == ST_STATE and not payload, sack)
        if kind in (ST_DATA, ST_FIN):
            if seq_before(self.ack, seq) and len(self.ooo) < 1000:
                self.ooo[seq] = (kind, payload)
            while (nxt := (self.ack + 1) & 0xFFFF) in self.ooo:
                kind2, data = self.ooo.pop(nxt)
                self.ack = nxt
                if kind2 == ST_FIN:
                    self.reader.feed_eof()
                elif not self.reader.at_eof():
                    self.reader.feed_data(data)
            if not self.ack_pending:  # one ack for everything that arrives in the same batch
                self.ack_pending = True
                asyncio.get_running_loop().call_soon(self._send_ack)
        self._flush()
        if self.fin_seq is not None and not self.inflight and self.reader.at_eof():
            self._shut(None)

    def _acked(self, seqs) -> int:
        """Forget packets the peer has; time the ones sent only once (Karn). Returns their payload bytes."""
        total = 0
        for s in seqs:
            kind, payload, sent, tries = self.inflight.pop(s)
            total += len(payload)
            if tries == 1:
                sample = time.monotonic() - sent
                if self.rtt is None:
                    self.rtt, self.rttvar = sample, sample / 2
                else:
                    self.rttvar += (abs(self.rtt - sample) - self.rttvar) / 4
                    self.rtt += (sample - self.rtt) / 8
                self.rto = min(MAX_RTO, max(MIN_RTO, self.rtt + 4 * self.rttvar))
        self.inflight_bytes -= total
        return total

    def _cut(self):
        """Halve the window, at most once per round trip, when packets go missing."""
        now = time.monotonic()
        if now - self.last_cut > (self.rtt or MIN_RTO):
            self.last_cut = now
            self.cwnd = max(MSS, self.cwnd // 2)
            self.slow_start = False

    def _on_ack(self, ack: int, ts_diff: int, pure_ack: bool, sack: bytes):
        acked = [s for s in self.inflight if not seq_before(ack, s)]
        sacked = [(ack + 2 + i) & 0xFFFF for i in range(len(sack) * 8) if sack[i >> 3] >> (i & 7) & 1]
        bytes_acked = self._acked(acked + [s for s in sacked if s in self.inflight])
        if sacked:  # anything 3 or more packets older than the newest one they have is lost: resend it
            limit = sacked[-3] if len(sacked) >= 3 else None
            now = time.monotonic()
            lost = [s for s in self.inflight if limit is not None and seq_before(s, limit)
                    and now - self.inflight[s][2] > (self.rtt or MIN_RTO)]
            for s in lost:
                self._resend(s)
            if lost:
                self._cut()
        elif not acked:
            if pure_ack and self.inflight and ack == self.last_ack_seen:
                self.dup_acks += 1
                if self.dup_acks % 3 == 0 and (lost := (ack + 1) & 0xFFFF) in self.inflight:
                    self._resend(lost)  # fast retransmit: the packet after `ack` went missing
                    self._cut()
            self.last_ack_seen = ack
            return
        if acked:
            self.last_ack_seen, self.dup_acks = ack, 0
        if not bytes_acked:
            return
        if ts_diff:  # LEDBAT: grow while the queueing delay is under target, shrink when over
            self.base_delay = ts_diff if self.base_delay is None else min(self.base_delay, ts_diff)
            delay = (ts_diff - self.base_delay) & 0xFFFFFFFF
            if self.slow_start and delay < TARGET:
                self.cwnd += bytes_acked
            else:
                self.slow_start = False
                self.cwnd += GAIN * (TARGET - delay) / TARGET * bytes_acked * MSS / self.cwnd
        else:
            self.cwnd += bytes_acked * MSS / self.cwnd
        self.cwnd = int(min(MAX_CWND, max(MSS, self.cwnd)))

    def tick(self):
        if not self.inflight:
            return
        now = time.monotonic()
        late = [s for s, entry in self.inflight.items() if now - entry[2] >= self.rto]
        if not late:
            return
        if max(self.inflight[s][3] for s in late) >= MAX_TRIES:
            self._shut(TimeoutError("uTP peer stopped answering"))
            return
        self.cwnd, self.slow_start = MSS, False
        self.rto = min(MAX_RTO, self.rto * 2)
        for s in late:  # nothing came back for a whole timeout: everything that old is presumed lost
            self._resend(s)

    def _shut(self, error):
        if self.closed:
            return
        self.closed = self.closing = True
        if error and not self.reader.at_eof():
            self.reader.set_exception(error)
        else:
            self.reader.feed_eof()
        if not self.connected.done():
            self.connected.set_exception(error or ConnectionRefusedError("uTP connect failed"))
            self.connected.exception()  # mark it seen, in case connect() already gave up waiting
        self.drained.set()
        self.sock.forget(self)


class Socket:
    """All uTP connections on one UDP socket. The socket's owner passes every uTP packet to handle()."""

    def __init__(self, transport, on_accept=None):
        self.transport = transport
        self.on_accept = on_accept  # called with (reader, writer, addr) for each incoming connection
        self.conns: dict[tuple, Connection] = {}  # (addr, recv_id) -> connection
        self.ticker = asyncio.get_running_loop().create_task(self._tick())

    def send(self, data: bytes, addr):
        try:
            self.transport.sendto(data, addr)
        except OSError:
            pass

    def forget(self, conn: Connection):
        self.conns.pop((conn.addr, conn.recv_id), None)

    async def _tick(self):
        while True:
            await asyncio.sleep(TICK)
            for conn in list(self.conns.values()):
                conn.tick()

    def close(self):
        self.ticker.cancel()
        for conn in list(self.conns.values()):
            conn._shut(ConnectionResetError("uTP socket closed"))

    async def connect(self, addr, timeout: float = 10):
        """Open a connection. Returns (reader, writer)."""
        addr = addr[:2]
        while True:
            recv_id = int.from_bytes(os.urandom(2))
            if (addr, recv_id) not in self.conns:
                break
        conn = Connection(self, addr, recv_id, (recv_id + 1) & 0xFFFF, 1)
        self.conns[(addr, recv_id)] = conn
        conn._send_new(ST_SYN)
        try:
            await asyncio.wait_for(asyncio.shield(conn.connected), timeout)
        except BaseException:
            conn._shut(None)
            raise
        return conn.reader, conn

    def handle(self, data: bytes, addr) -> bool:
        """Take one packet. Returns False if it isn't uTP."""
        if len(data) < HEADER.size or data[0] & 0x0F != VERSION or data[0] >> 4 > ST_SYN:
            return False
        first, ext, conn_id, ts, ts_diff, wnd, seq, ack = HEADER.unpack_from(data)
        kind, addr, offset = first >> 4, addr[:2], HEADER.size
        sack = b""
        while ext:  # extensions: each is [next type, length, data]; type 1 is a selective ack
            if offset + 2 > len(data):
                return True
            kind_here, (ext, length) = ext, data[offset:offset + 2]
            if kind_here == 1:
                sack = data[offset + 2:offset + 2 + length]
            offset += 2 + length
        payload = data[offset:]
        if kind == ST_SYN:
            key = (addr, (conn_id + 1) & 0xFFFF)
            conn = self.conns.get(key)
            if conn is None:
                if self.on_accept is None or len(self.conns) > 500:
                    return True
                conn = Connection(self, addr, key[1], conn_id, random.randrange(1 << 16))
                conn.ack = seq
                conn.connected.set_result(None)
                self.conns[key] = conn
                self.on_accept(conn.reader, conn, addr)
            conn.reply_micro = (now_us() - ts) & 0xFFFFFFFF
            conn._send_ack()  # also answers a repeated SYN whose first answer got lost
            return True
        conn = self.conns.get((addr, conn_id))
        if conn is not None:
            conn.on_packet(kind, ts, ts_diff, wnd, seq, ack, payload, sack)
        elif kind != ST_RESET:
            self.send(HEADER.pack(ST_RESET << 4 | VERSION, 0, conn_id, now_us(), 0, 0, 0, seq), addr)
        return True
