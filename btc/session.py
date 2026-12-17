"""Run one or more torrents at once: listen for peers (TCP and uTP, IPv4 and IPv6), find peers (trackers, DHT,
peer exchange), connect to them (encrypted when they can), and keep trading until each torrent is done."""
import asyncio
import socket
import sys
import time
from pathlib import Path

from btc import dht, download, mse, peer, seed, tracker, upnp, utp
from btc.download import Download, Peer
from btc.metainfo import Torrent

ENCRYPTION = ("allow", "prefer", "require", "off")
SEED_REANNOUNCE = 30 * 60  # seeders announce less often
SAVE_EVERY = 30            # seconds between resume data saves
EXTRA_INCOMING = 20        # incoming connections allowed beyond MAX_PEERS


def encryption_order(mode: str, flags: int = 0) -> tuple[bool, ...]:
    """Which handshakes to try on an outgoing connection, in order: True for encrypted, False for plain.

    allow (the default) goes plain first, because encryption runs in pure Python and caps a connection at a few MB/s,
    but goes encrypted first for a peer that peer exchange says prefers it (flag 0x01). Either way it falls back.
    """
    if mode == "allow":
        return (True, False) if flags & 0x01 else (False, True)
    return {"prefer": (True, False), "require": (True,), "off": (False,)}[mode]


async def accept_handshake(reader, writer, torrents: dict[bytes, Download], peer_id: bytes, encryption="allow"):
    """Read an incoming peer's handshake, plain or encrypted, and answer it.

    Returns (reader, writer, download, their reserved bytes, encrypted). KeyError: not a torrent we have.
    """
    first = await reader.readexactly(20)
    encrypted = first != peer.PSTR
    if encrypted:
        if encryption == "off":
            raise ValueError("encrypted connection refused")
        stream, secret_hash = await mse.accept(reader, writer, first, list(torrents))
        reader = writer = stream
        if await reader.readexactly(20) != peer.PSTR:
            raise ValueError("bad handshake")
    elif encryption == "require":
        raise ValueError("plain connection refused")
    rest = await reader.readexactly(48)
    reserved, info_hash = rest[:8], rest[8:28]
    if encrypted and info_hash != secret_hash:
        raise ValueError("handshake for another torrent")
    dl = torrents[info_hash]
    writer.write(peer.handshake_bytes(info_hash, peer_id, peer.EXTENSIONS_DHT if dl.dht_port else peer.EXTENSIONS))
    await writer.drain()
    return reader, writer, dl, reserved, encrypted


class Client:
    """Everything torrents share: our peer id, listening sockets, DHT nodes, upload limit and port mapping."""

    def __init__(self, port: int = 6881, upload_limit: int = 0, proxy: str | None = None, dht: bool = True,
                 utp: bool = True, encryption: str = "allow", upnp: bool = False, utp_first: bool = False,
                 listen: bool = True):
        if encryption not in ENCRYPTION:
            raise ValueError(f"encryption must be one of {', '.join(ENCRYPTION)}")
        self.peer_id = download.make_peer_id()
        self.port, self.proxy, self.encryption = port, proxy, encryption
        # A proxy only carries outgoing TCP: listening, the DHT, uTP and UPnP would all show our real address.
        self.listen = listen and not proxy
        self.use_dht = dht and self.listen
        self.use_utp = utp and self.listen
        self.use_upnp = upnp and self.listen
        self.utp_first = utp_first
        self.limit = seed.RateLimit(upload_limit)
        self.torrents: dict[bytes, TorrentSession] = {}
        self.servers = []
        self.udp = []      # UDP transports
        self.utp: dict[int, utp.Socket] = {}  # by address family
        self.nodes: dict[int, dht.Node] = {}  # by address family
        self.tasks: list[asyncio.Task] = []
        self.mapping: upnp.Mapping | None = None
        self.upnp_status = "off"
        self.warnings: list[str] = []

    async def start(self):
        if not self.listen:
            self.port = 0
            return
        loop = asyncio.get_running_loop()
        try:
            server = await asyncio.start_server(self._on_tcp, "0.0.0.0", self.port)
        except OSError as e:
            raise OSError(f"can't accept peers on port {self.port} ({e.strerror}); pick another with --port") from e
        self.servers.append(server)
        self.port = server.sockets[0].getsockname()[1]
        try:
            self.servers.append(await asyncio.start_server(self._on_tcp, "::", self.port))
        except OSError:
            pass  # no IPv6 here: IPv4 peers still work
        for family, host in ((socket.AF_INET, "0.0.0.0"), (socket.AF_INET6, "::")):
            if not (self.use_dht or self.use_utp):
                break
            sock = None
            try:
                sock = socket.socket(family, socket.SOCK_DGRAM)
                if family == socket.AF_INET6:
                    sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
                sock.bind((host, self.port))
            except OSError:
                if sock:
                    sock.close()
                if family == socket.AF_INET:
                    self.warnings.append(f"can't use UDP port {self.port}, so no DHT or uTP")
                continue
            node = dht.Node(family) if self.use_dht else None
            transport, mux = await loop.create_datagram_endpoint(lambda: dht.Mux(dht=node), sock=sock)
            self.udp.append(transport)
            if self.use_utp:
                mux.utp = self.utp[family] = utp.Socket(transport, self._on_utp)
            if node:
                self.nodes[family] = node
                self.tasks.append(loop.create_task(self._run_node(node)))
        if self.use_upnp:
            self.upnp_status = "searching"
            self.tasks.append(loop.create_task(self._map_port()))

    async def _run_node(self, node: dht.Node):
        try:
            await node.bootstrap()
        except OSError:
            pass
        await node.maintain()

    async def _map_port(self):
        self.mapping = upnp.Mapping(self.port)
        while True:
            try:
                ok = await asyncio.to_thread(self.mapping.open)
            except OSError:
                ok = False
            self.upnp_status = (f"port {self.port} forwarded" + (f", public IP {self.mapping.external_ip}"
                                                                 if self.mapping.external_ip else "")
                                if ok else "no UPnP router found")
            await asyncio.sleep(upnp.LEASE // 2)  # renew before the lease runs out

    def add(self, torrent: Torrent, out_dir, files: set[int] | None = None, seed: bool = True,
            ratio: float | None = None, rounds: int = 5) -> "TorrentSession":
        if torrent.info_hash in self.torrents:
            raise ValueError(f"{torrent.name} is already running")
        s = TorrentSession(self, torrent, Path(out_dir), files, seed, ratio, rounds)
        self.torrents[torrent.info_hash] = s
        return s

    async def close(self):
        for s in list(self.torrents.values()):
            await s.stop()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        for server in self.servers:
            server.close()
        for sock in self.utp.values():
            sock.close()
        for transport in self.udp:
            transport.close()
        if self.mapping:
            try:
                await asyncio.wait_for(asyncio.to_thread(self.mapping.close), 5)
            except (OSError, TimeoutError):
                pass

    def _accepting(self) -> dict[bytes, Download]:
        return {h: s.dl for h, s in self.torrents.items() if s.accepting}

    async def _on_tcp(self, reader, writer):
        await self._incoming(reader, writer, peer.norm_addr(writer.get_extra_info("peername")), "tcp")

    def _on_utp(self, reader, writer, addr):
        task = asyncio.get_running_loop().create_task(self._incoming(reader, writer, peer.norm_addr(addr), "utp"))
        self.tasks.append(task)
        task.add_done_callback(self.tasks.remove)

    async def _incoming(self, reader, writer, addr, transport):
        try:
            reader, writer, dl, reserved, encrypted = await asyncio.wait_for(
                accept_handshake(reader, writer, self._accepting(), self.peer_id, self.encryption), 10)
        except (OSError, ValueError, KeyError, TimeoutError, asyncio.IncompleteReadError):
            writer.close()
            return
        await self.torrents[dl.t.info_hash].incoming(reader, writer, addr, reserved, transport, encrypted)

    async def _dial(self, addr, transport: str):
        if transport == "tcp":
            return await download.open_peer(addr, self.proxy)
        return await self.utp[socket.AF_INET6 if ":" in addr[0] else socket.AF_INET].connect(addr)

    async def open(self, addr, info_hash: bytes, flags: int = 0, dht: bool = True):
        """Connect to a peer and shake hands, trying TCP and uTP, encrypted and plain, as settings allow.

        Returns (reader, writer, their reserved bytes, transport, encrypted), or None if nothing worked.
        """
        family = socket.AF_INET6 if ":" in addr[0] else socket.AF_INET
        transports = ["tcp"]
        if family in self.utp:
            transports = ["utp", "tcp"] if self.utp_first or flags & 0x04 else ["tcp", "utp"]
        tries = encryption_order(self.encryption, flags)
        reserved = peer.EXTENSIONS_DHT if dht and family in self.nodes else peer.EXTENSIONS
        for transport in transports:
            for encrypt in tries:
                try:
                    reader, writer = await asyncio.wait_for(self._dial(addr, transport), 10)
                except (OSError, TimeoutError):
                    break  # can't reach them this way at all; try the next transport
                try:
                    if encrypt:
                        reader = writer = await asyncio.wait_for(mse.initiate(reader, writer, info_hash), 15)
                    theirs = await asyncio.wait_for(peer.handshake(reader, writer, info_hash, self.peer_id, reserved), 10)
                    return reader, writer, theirs, transport, encrypt
                except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
                    writer.close()  # a peer without MSE hangs up on it; try again in plain
        return None


class TorrentSession:
    """One torrent: finds peers, connects, and keeps going until it's done, stopped or out of peers."""

    def __init__(self, client: Client, torrent: Torrent, out_dir: Path, files, seed: bool, ratio, rounds: int):
        self.client, self.t = client, torrent
        self.dl = Download(torrent, out_dir, client.proxy, files)
        self.dl.limit = client.limit
        self.dl.port = client.port
        self.dl.dht_port = client.port if client.nodes and not torrent.private else 0  # BEP 27: no DHT if private
        self.seed, self.ratio, self.rounds = seed, ratio, rounds
        self.tasks: dict[tuple[str, int], asyncio.Task] = {}
        self.state = "seeding" if self.dl.finished.is_set() else "downloading"
        self.error = ""
        self.stopping = False
        self.wake = asyncio.Event()  # pause, resume and stop cut short whatever the main loop waits for
        self.last_save = time.monotonic()

    @property
    def accepting(self) -> bool:
        return self.state in ("downloading", "seeding") and not self.stopping

    def connect(self, addr: tuple[str, int], flags: int = 0):
        addr = peer.norm_addr(addr)
        if addr in self.tasks or len(self.tasks) >= download.MAX_PEERS or not self.accepting:
            return
        if self.client.proxy is None and addr[1] == self.client.port and addr[0] in ("127.0.0.1", "::1"):
            return  # that's us
        self.tasks[addr] = asyncio.get_running_loop().create_task(self._outgoing(addr, flags))

    async def _outgoing(self, addr, flags):
        try:
            opened = await self.client.open(addr, self.t.info_hash, flags, dht=bool(self.dl.dht_port))
            if opened and self.accepting:
                reader, writer, reserved, transport, encrypted = opened
                await Peer(self.dl, reader, writer, addr, True, reserved, transport, encrypted).run()
            elif opened:
                opened[1].close()
        finally:
            if self.tasks.get(addr) is asyncio.current_task():
                del self.tasks[addr]

    async def incoming(self, reader, writer, addr, reserved, transport, encrypted):
        if addr in self.tasks or len(self.tasks) >= download.MAX_PEERS + EXTRA_INCOMING:
            writer.close()
            return
        self.tasks[addr] = asyncio.current_task()
        try:
            await Peer(self.dl, reader, writer, addr, False, reserved, transport, encrypted).run()
        finally:
            if self.tasks.get(addr) is asyncio.current_task():
                del self.tasks[addr]

    def pause(self):
        if self.state in ("downloading", "seeding"):
            self.dl.paused = True
            self.paused_from, self.state = self.state, "paused"
            self._drop_peers()
            self.dl.save_resume()
            self.wake.set()

    def resume(self):
        if self.state == "paused":
            self.dl.paused = False
            self.state = self.paused_from
            self.wake.set()

    async def stop(self):
        self.stopping = True
        self.wake.set()
        tasks = self._drop_peers()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.dl.save_resume()

    def _drop_peers(self) -> list[asyncio.Task]:
        tasks = list(self.tasks.values())
        for task in tasks:
            if task is not asyncio.current_task():
                task.cancel()
        return tasks

    def ratio_reached(self) -> bool:
        return self.ratio is not None and self.dl.total_uploaded >= self.ratio * self.dl.wanted_bytes

    async def _find_peers(self, event: str) -> list[str]:
        """Ask the trackers and the DHT at once; connect to peers as each source answers. Returns error texts."""
        dl, client = self.dl, self.client
        left = dl.wanted_bytes - dl.done_bytes
        sources = [asyncio.to_thread(tracker.find_peers, self.t.trackers, self.t.info_hash, client.peer_id, left,
                                     client.port or 6881, proxy=client.proxy, uploaded=dl.total_uploaded,
                                     downloaded=dl.downloaded, event=event)]
        for node in client.nodes.values() if not self.t.private else ():
            sources.append(node.get_peers(self.t.info_hash, announce_port=client.port))
        errors, found = [], 0
        for next_done in asyncio.as_completed(sources):
            try:
                peers = await next_done
            except Exception as e:  # any source can fail; the others may still answer
                errors.append(str(e) or type(e).__name__)
                continue
            found += len(peers)
            for addr in peers:
                self.connect(addr)
        return [] if found else errors

    async def _wait_round(self, seconds: float, downloading: bool):
        """Wait for the next announce. Meanwhile connect to peers others tell us about, and save resume data.

        While downloading, the round also ends when the download finishes or every peer has gone.
        """
        dl, end = self.dl, time.monotonic() + seconds
        waits = {"wake": asyncio.ensure_future(self.wake.wait()), "pool": asyncio.ensure_future(dl.pool_event.wait())}
        if downloading:
            waits["done"] = asyncio.ensure_future(dl.finished.wait())
        try:
            while (left := end - time.monotonic()) > 0 and not self.wake.is_set():
                if downloading and (dl.finished.is_set() or not self.tasks):
                    return
                if not downloading and self.ratio_reached():
                    return
                if dl.pool_event.is_set():
                    dl.pool_event.clear()
                    waits["pool"] = asyncio.ensure_future(dl.pool_event.wait())
                    pool, dl.pool = dl.pool, {}
                    for addr, flags in pool.items():
                        self.connect(addr, flags)
                while dl.dht_nodes:
                    addr = dl.dht_nodes.pop()
                    node = self.client.nodes.get(socket.AF_INET6 if ":" in addr[0] else socket.AF_INET)
                    if node:
                        node.ping(addr)
                if time.monotonic() - self.last_save > SAVE_EVERY:
                    self.last_save = time.monotonic()
                    await asyncio.to_thread(dl.save_resume)
                peers = list(self.tasks.values()) if downloading else []
                await asyncio.wait([*waits.values(), *peers], timeout=min(left, 1 if self.ratio else 5),
                                   return_when=asyncio.FIRST_COMPLETED)
        finally:
            for w in waits.values():
                w.cancel()

    async def run(self):
        """The torrent's main loop. Returns when it's done, stopped, or out of peers (then self.error says why)."""
        dl = self.dl
        choker = asyncio.get_running_loop().create_task(seed.choke_rounds(dl))
        stalls, first, told_complete = 0, True, dl.finished.is_set()
        try:
            while not self.stopping:
                if self.state == "paused":
                    self.wake.clear()
                    await self.wake.wait()
                    continue
                self.wake.clear()
                if dl.finished.is_set():
                    if self.state == "downloading":
                        self.state = "seeding"
                    if not self.seed or self.ratio_reached():
                        break
                downloading = not dl.finished.is_set()
                event = "started" if first else "completed" if not downloading and not told_complete else ""
                errors = await self._find_peers(event)
                first, told_complete = False, told_complete or not downloading
                done_before = len(dl.have)
                if downloading and not self.tasks and not dl.pool:
                    await asyncio.sleep(download.RETRY_DELAY)
                else:
                    await self._wait_round(download.REANNOUNCE if downloading else SEED_REANNOUNCE, downloading)
                if downloading and not dl.finished.is_set() and self.state == "downloading":
                    stalls = 0 if len(dl.have) > done_before else stalls + 1
                    if stalls >= self.rounds:
                        detail = ": " + "; ".join(errors) if errors else ""
                        self.error = f"ran out of peers with {len(dl.have & dl.wanted)}/{len(dl.wanted)} pieces{detail}"
                        self.state = "error"
                        break
            if not self.stopping and not self.error:
                self.state = "done"
        finally:
            choker.cancel()
            tasks = self._drop_peers()
            await asyncio.gather(*tasks, choker, return_exceptions=True)
            dl.save_resume()


def warn(text: str):
    print(f"btc: {text}", file=sys.stderr)
