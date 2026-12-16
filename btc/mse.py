"""Message stream encryption (MSE/PE, also called protocol encryption): a Diffie-Hellman key exchange, then RC4.

Hides BitTorrent traffic from ISPs that throttle it. It is obfuscation, not real security: RC4 is weak and nobody
checks who the other side is. The info hash doubles as a shared secret, so only peers who know the torrent connect.
"""
import asyncio
import hashlib
import os
import random

P = int("FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD"
        "3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563", 16)
G = 2
VC = bytes(8)       # verification constant
CRYPTO_RC4 = 0x02   # the only method we offer or accept; 0x01 (plaintext after the handshake) hides nothing
MAX_PAD = 512


def sha1(*parts: bytes) -> bytes:
    return hashlib.sha1(b"".join(parts)).digest()


class RC4:
    """RC4 in pure Python, a few MB/s. MSE throws away the first 1024 bytes of keystream."""

    def __init__(self, key: bytes, drop: int = 1024):
        s, j = list(range(256)), 0
        for i in range(256):
            j = (j + s[i] + key[i % len(key)]) & 255
            s[i], s[j] = s[j], s[i]
        self.s, self.i, self.j = s, 0, 0
        self.crypt(bytes(drop))

    def crypt(self, data: bytes) -> bytes:
        s, i, j = self.s, self.i, self.j
        out = bytearray(data)
        for n in range(len(out)):
            i = (i + 1) & 255
            si = s[i]
            j = (j + si) & 255
            sj = s[j]
            s[i], s[j] = sj, si
            out[n] ^= s[(si + sj) & 255]
        self.i, self.j = i, j
        return bytes(out)


class Stream:
    """Stands in for both the StreamReader and the StreamWriter: decrypts what it reads, encrypts what it writes."""

    def __init__(self, reader, writer, enc: RC4, dec: RC4, buffered: bytes = b""):
        self.reader, self.writer, self.enc, self.dec = reader, writer, enc, dec
        self.buf = bytearray(buffered)  # decrypted bytes not read yet

    async def readexactly(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = await self.reader.read(65536)  # cancelling here loses nothing: read() hands over whole chunks
            if not chunk:
                raise asyncio.IncompleteReadError(bytes(self.buf), n)
            self.buf += self.dec.crypt(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def write(self, data: bytes):
        self.writer.write(self.enc.crypt(data))

    async def drain(self):
        await self.writer.drain()

    def close(self):
        self.writer.close()

    def get_extra_info(self, name, default=None):
        return self.writer.get_extra_info(name, default)


def _keypair() -> tuple[int, bytes]:
    private = int.from_bytes(os.urandom(20))  # 160 bits is plenty against a 768-bit group
    return private, pow(G, private, P).to_bytes(96)


async def initiate(reader, writer, info_hash: bytes) -> Stream:
    """We connected (side A). Returns a stream that encrypts everything after the handshake."""
    private, ours = _keypair()
    writer.write(ours + os.urandom(random.randint(0, MAX_PAD)))
    await writer.drain()
    theirs = int.from_bytes(await reader.readexactly(96))
    if not 1 < theirs < P - 1:
        raise ValueError("bad MSE public key")
    secret = pow(theirs, private, P).to_bytes(96)
    enc, dec = RC4(sha1(b"keyA", secret, info_hash)), RC4(sha1(b"keyB", secret, info_hash))
    req2 = bytes(a ^ b for a, b in zip(sha1(b"req2", info_hash), sha1(b"req3", secret)))
    # VC, crypto_provide, no padding, no initial payload: our BitTorrent handshake follows inside the stream
    writer.write(sha1(b"req1", secret) + req2 + enc.crypt(VC + CRYPTO_RC4.to_bytes(4) + bytes(4)))
    await writer.drain()
    # Their reply starts after up to 512 bytes of padding, so look for the encrypted VC.
    marker = dec.crypt(VC)
    seen = await reader.readexactly(8)
    while seen[-8:] != marker:
        if len(seen) > MAX_PAD + 8:
            raise ValueError("peer does not speak MSE")
        seen += await reader.readexactly(1)
    select = int.from_bytes(dec.crypt(await reader.readexactly(4)))
    pad = int.from_bytes(dec.crypt(await reader.readexactly(2)))
    if select != CRYPTO_RC4 or pad > MAX_PAD:
        raise ValueError("peer chose an encryption method we didn't offer")
    dec.crypt(await reader.readexactly(pad))
    return Stream(reader, writer, enc, dec)


async def accept(reader, writer, prefix: bytes, info_hashes) -> tuple[Stream, bytes]:
    """A peer connected and its first bytes weren't a plain handshake (side B). Returns (stream, info hash)."""
    their_key = int.from_bytes(prefix + await reader.readexactly(96 - len(prefix)))
    if not 1 < their_key < P - 1:
        raise ValueError("bad MSE public key")
    private, ours = _keypair()
    writer.write(ours + os.urandom(random.randint(0, MAX_PAD)))
    await writer.drain()
    secret = pow(their_key, private, P).to_bytes(96)
    req1 = sha1(b"req1", secret)
    seen = await reader.readexactly(20)
    while seen[-20:] != req1:  # skip their padding
        if len(seen) > MAX_PAD + 20:
            raise ValueError("no MSE handshake")
        seen += await reader.readexactly(1)
    target = bytes(a ^ b for a, b in zip(await reader.readexactly(20), sha1(b"req3", secret)))
    info_hash = next((h for h in info_hashes if sha1(b"req2", h) == target), None)
    if info_hash is None:
        raise ValueError("MSE handshake for a torrent we don't have")
    dec, enc = RC4(sha1(b"keyA", secret, info_hash)), RC4(sha1(b"keyB", secret, info_hash))
    if dec.crypt(await reader.readexactly(8)) != VC:
        raise ValueError("bad MSE verification constant")
    provide = int.from_bytes(dec.crypt(await reader.readexactly(4)))
    pad = int.from_bytes(dec.crypt(await reader.readexactly(2)))
    if pad > MAX_PAD:
        raise ValueError("MSE padding too long")
    dec.crypt(await reader.readexactly(pad))
    initial = dec.crypt(await reader.readexactly(int.from_bytes(dec.crypt(await reader.readexactly(2)))))
    if not provide & CRYPTO_RC4:
        raise ValueError("peer offers no RC4")
    writer.write(enc.crypt(VC + CRYPTO_RC4.to_bytes(4) + bytes(2)))
    await writer.drain()
    return Stream(reader, writer, enc, dec, initial), info_hash
