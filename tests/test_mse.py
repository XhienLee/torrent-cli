import asyncio

import pytest

from btc import mse

INFO_HASH = b"i" * 20


def test_rc4_known_answer():
    # The classic test vector: key "Key", plaintext "Plaintext", no bytes dropped.
    assert mse.RC4(b"Key", drop=0).crypt(b"Plaintext").hex() == "bbf316e8d940af0ad3"


def test_rc4_round_trip_in_pieces():
    data = bytes(range(256)) * 10
    enc, dec = mse.RC4(b"secret"), mse.RC4(b"secret")
    cipher = enc.crypt(data[:100]) + enc.crypt(data[100:])
    assert cipher != data and dec.crypt(cipher) == data


async def handshake_pair(server_hashes, client_hash):
    """Run both sides of an MSE handshake over a real local socket. Returns (client stream, server result)."""
    got = asyncio.get_running_loop().create_future()

    async def on_connect(reader, writer):
        try:
            got.set_result(await mse.accept(reader, writer, await reader.readexactly(20), server_hashes))
        except Exception as e:
            writer.close()  # like the real client: hang up on a handshake we can't use
            got.set_exception(e)

    server = await asyncio.start_server(on_connect, "127.0.0.1", 0)
    reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
    try:
        stream = await asyncio.wait_for(mse.initiate(reader, writer, client_hash), 5)
        return stream, await asyncio.wait_for(got, 5), server
    except BaseException:
        server.close()
        writer.close()
        raise


def test_handshake_then_encrypted_both_ways():
    async def go():
        client, (theirs, info_hash), server = await handshake_pair([b"x" * 20, INFO_HASH], INFO_HASH)
        client.write(b"hello from A" * 1000)
        theirs.write(b"hello from B")
        await client.drain()
        await theirs.drain()
        out = await theirs.readexactly(12000), await client.readexactly(12), info_hash
        client.close()
        theirs.close()
        server.close()
        return out

    a_to_b, b_to_a, info_hash = asyncio.run(go())
    assert a_to_b == b"hello from A" * 1000 and b_to_a == b"hello from B" and info_hash == INFO_HASH


def test_wire_bytes_are_not_plain():
    async def go():
        seen = bytearray()

        async def on_connect(reader, writer):
            stream, _ = await mse.accept(reader, writer, await reader.readexactly(20), [INFO_HASH])
            seen.extend(await stream.readexactly(19))
            writer.close()

        server = await asyncio.start_server(on_connect, "127.0.0.1", 0)
        reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
        raw = []
        real_write = writer.write
        writer.write = lambda data: (raw.append(data), real_write(data))
        stream = await mse.initiate(reader, writer, INFO_HASH)
        stream.write(b"\x13BitTorrent protocol"[:19])
        await stream.drain()
        await asyncio.sleep(0.2)
        server.close()
        return bytes(seen), b"".join(raw)

    plain, wire = asyncio.run(go())
    assert plain == b"\x13BitTorrent protocol"[:19]
    assert b"BitTorrent protocol" not in wire


def test_unknown_torrent_is_refused():
    async def go():
        got = asyncio.get_running_loop().create_future()

        async def on_connect(reader, writer):
            try:
                await mse.accept(reader, writer, await reader.readexactly(20), [b"x" * 20])
            except ValueError as e:
                writer.close()
                got.set_exception(e)

        server = await asyncio.start_server(on_connect, "127.0.0.1", 0)
        reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
        with pytest.raises((OSError, asyncio.IncompleteReadError)):  # our side just sees the hang-up
            await asyncio.wait_for(mse.initiate(reader, writer, INFO_HASH), 5)
        server.close()
        await got

    with pytest.raises(ValueError, match="torrent we don't have"):
        asyncio.run(go())
