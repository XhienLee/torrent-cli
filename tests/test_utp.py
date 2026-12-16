import asyncio
import os

from btc import dht, utp


async def endpoint(accepted=None, drop_every=0):
    """A UDP socket on localhost with a uTP layer. drop_every=n loses every nth packet it sends."""
    loop = asyncio.get_running_loop()
    transport, mux = await loop.create_datagram_endpoint(dht.Mux, local_addr=("127.0.0.1", 0))
    if drop_every:
        sent, real = [0], transport.sendto

        def lossy(data, addr):
            sent[0] += 1
            if sent[0] % drop_every:
                real(data, addr)
        transport.sendto = lossy
    on_accept = (lambda r, w, a: accepted.put_nowait((r, w))) if accepted is not None else None
    mux.utp = utp.Socket(transport, on_accept)
    return transport, mux.utp


def transfer(size, drop_every=0):
    async def go():
        accepted = asyncio.Queue()
        t1, server = await endpoint(accepted, drop_every)
        t2, client = await endpoint(drop_every=drop_every)
        try:
            reader, writer = await client.connect(t1.get_extra_info("sockname"), timeout=5)
            their_reader, their_writer = await asyncio.wait_for(accepted.get(), 5)
            up, down = os.urandom(size), os.urandom(size // 3)
            writer.write(up)
            their_writer.write(down)
            got_up, got_down = await asyncio.wait_for(
                asyncio.gather(their_reader.readexactly(size), reader.readexactly(size // 3)), 60)
            writer.close()
            assert await asyncio.wait_for(their_reader.read(), 10) == b""  # FIN arrives as end of stream
            return got_up == up, got_down == down
        finally:
            server.close()
            client.close()
            t1.close()
            t2.close()

    return asyncio.run(go())


def test_stream_both_ways():
    assert transfer(300_000) == (True, True)


def test_stream_survives_lost_packets():
    assert transfer(150_000, drop_every=7) == (True, True)


def test_connect_to_nobody_times_out(monkeypatch):
    async def go():
        silent, _ = await endpoint()  # a UDP socket with no uTP behind it would answer nothing
        silent_addr = silent.get_extra_info("sockname")
        silent.close()
        t, client = await endpoint()
        try:
            await client.connect(silent_addr, timeout=0.5)
        except (TimeoutError, OSError):
            return True
        finally:
            client.close()
            t.close()
        return False

    assert asyncio.run(go())


def test_sequence_numbers_wrap():
    assert utp.seq_before(65535, 0) and utp.seq_before(1, 2) and not utp.seq_before(2, 1)
