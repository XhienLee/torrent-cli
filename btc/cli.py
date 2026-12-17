"""btc info | peers | download | seed"""
import argparse
import asyncio
import sys
from pathlib import Path

from btc import download, magnet, metainfo, proxy, screen, session, tracker

TRACKERS_FILE = "trackers.txt"  # optional, in the folder you run btc from: one tracker URL per line, # for comments


def extra_trackers(args) -> list[str]:
    path = Path(TRACKERS_FILE)
    lines = path.read_text().splitlines() if path.exists() else []
    from_file = [line.strip() for line in lines if line.strip() and not line.lstrip().startswith("#")]
    return args.tracker + from_file + tracker.DEFAULT_TRACKERS


async def load(args, source: str, peer_id: bytes) -> metainfo.Torrent:
    """Read a .torrent file, or fetch the info dict for a magnet link from peers."""
    use_dht = not getattr(args, "no_dht", False)
    if source.startswith("magnet:"):
        info_hash, name, magnet_trackers = magnet.parse(source)
        trackers = list(dict.fromkeys(magnet_trackers + extra_trackers(args)))
        print(f"Fetching metadata for {screen.clean(name or info_hash.hex())}...", file=sys.stderr)
        peers = await asyncio.to_thread(tracker.find_peers, trackers, info_hash, peer_id, 1,
                                        use_dht=use_dht, proxy=args.proxy)
        info = await magnet.fetch_metadata(info_hash, peers, peer_id, proxy=args.proxy)
        t = metainfo.from_info(info, magnet_trackers)
    else:
        t = metainfo.load(source)
        if args.cmd == "info":
            return t
    # BEP 27: a private torrent only talks to its own trackers (and any you add with -t), never public ones
    extra = args.tracker if t.private else extra_trackers(args)
    t.trackers += [u for u in extra if u not in t.trackers]
    return t


def print_info(t: metainfo.Torrent):
    clean = screen.clean  # every name here comes from whoever made the torrent
    print(f"Name:       {clean(t.name)}")
    print(f"Info hash:  {t.info_hash.hex()}")
    print(f"Size:       {t.total_length:,} bytes")
    print(f"Pieces:     {len(t.pieces)} x {t.piece_length:,} bytes")
    print("Trackers:   " + ("\n            ".join(clean(u) for u in t.trackers) or "none"))
    print("Files (pick some with --files):")
    for n, (path, length) in enumerate(t.files):
        print(f"  {n:>4}  {length:>15,}  {clean(path)}")


async def run_torrents(args, quit_event: asyncio.Event):
    client = session.Client(port=args.port, upload_limit=args.upload_limit * 1024, proxy=args.proxy,
                            dht=not args.no_dht, utp=not args.no_utp, encryption=args.encryption, upnp=args.upnp)
    await client.start()
    for text in client.warnings:
        session.warn(text)
    view = keys = None
    sessions, tasks = [], []
    try:
        torrents = await asyncio.gather(*(load(args, src, client.peer_id) for src in args.torrents))
        if args.files and len(torrents) > 1:
            raise ValueError("--files works with one torrent at a time")
        seeding = args.cmd == "seed"
        for t in torrents:
            files = download.parse_files(args.files, len(t.files)) if args.files else None
            if seeding:
                chosen = range(len(t.files)) if files is None else sorted(files)
                missing = [str(t.files[n][0]) for n in chosen if not (Path(args.dir) / t.files[n][0]).exists()]
                if missing:
                    raise ValueError(f"missing in {args.dir}: {', '.join(missing)}")
            s = client.add(t, args.dir if seeding else args.out, files, seed=seeding or args.seed, ratio=args.ratio)
            if seeding and not s.dl.have & s.dl.wanted:
                raise ValueError(f"no pieces of {t.name} found in {args.dir}")
            sessions.append(s)

        view = screen.Screen(client)
        tasks.append(asyncio.create_task(view.run()))

        def on_key(key):
            if key == "q":
                quit_event.set()
            elif key == "p":
                paused = any(s.state == "paused" for s in sessions)
                for s in sessions:
                    s.resume() if paused else s.pause()

        keys = screen.Keys(on_key)

        async def announce_done(s):
            if not s.dl.finished.is_set():
                await s.dl.finished.wait()
                if not view.tty:
                    print(f"Done: {screen.clean(s.t.name)}", flush=True)

        tasks += [asyncio.create_task(announce_done(s)) for s in sessions]
        runs = [asyncio.create_task(s.run()) for s in sessions]
        stop = asyncio.create_task(quit_event.wait())
        await asyncio.wait([stop, asyncio.gather(*runs)], return_when=asyncio.FIRST_COMPLETED)
        stop.cancel()
        for task in runs:
            task.cancel()
        await asyncio.gather(*runs, return_exceptions=True)
    finally:
        for task in tasks:
            task.cancel()
        if keys:
            keys.close()
        if view and view.tty:
            view.draw()
        await client.close()
    if view and view.tty:
        for s in sessions:
            if s.dl.finished.is_set() and not args.cmd == "seed":
                print(f"Done: {screen.clean(s.t.name)}")
    errors = [f"{s.t.name}: {s.error}" for s in sessions if s.error]
    if errors:
        raise RuntimeError("\n".join(errors))


async def run(args, quit_event: asyncio.Event):
    if args.proxy:
        proxy.check(args.proxy)
        if args.cmd == "seed" or getattr(args, "seed", False):
            raise ValueError("seeding can't go through a SOCKS5 proxy: peers would need to reach you directly")
    if args.cmd in ("download", "seed"):
        return await run_torrents(args, quit_event)
    peer_id = download.make_peer_id()
    t = await load(args, args.torrent, peer_id)
    if args.cmd == "info":
        print_info(t)
    else:
        for ip, port in await asyncio.to_thread(tracker.find_peers, t.trackers, t.info_hash, peer_id,
                                                t.total_length, use_dht=not t.private, proxy=args.proxy):
            print(f"[{ip}]:{port}" if ":" in ip else f"{ip}:{port}")


def main(argv=None):
    p = argparse.ArgumentParser(prog="btc", description="A small command-line BitTorrent client")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("-t", "--tracker", action="append", default=[],
                        help="extra tracker URL (http:// or udp://), can be given more than once")
    common.add_argument("--proxy", metavar="URL",
                        help="send peer and tracker traffic through a SOCKS5 proxy, like socks5://127.0.0.1:9050; "
                             "turns off listening, UDP trackers, the DHT and uTP, which can't use it")
    one = argparse.ArgumentParser(add_help=False)
    one.add_argument("torrent", help=".torrent file or magnet link")
    many = argparse.ArgumentParser(add_help=False)
    many.add_argument("torrents", nargs="+", metavar="torrent", help=".torrent files or magnet links")
    many.add_argument("--files", metavar="LIST", help="only these files, numbered as `btc info` shows, like 0,2-4")
    many.add_argument("--ratio", type=float, metavar="R", help="stop seeding after uploading R times the size")
    many.add_argument("--port", type=int, default=6881, help="port to accept peers on, TCP and UDP (default 6881)")
    many.add_argument("--upload-limit", type=int, default=0, metavar="KIB", help="KiB/s for all torrents, 0 = no limit")
    many.add_argument("--encryption", choices=session.ENCRYPTION, default="allow",
                      help="allow: plain first, encrypted if the peer wants it (default); prefer: encrypted first; "
                           "require: encrypted only; off: plain only")
    many.add_argument("--no-dht", action="store_true", help="don't use or run a DHT node")
    many.add_argument("--no-utp", action="store_true", help="TCP only")
    many.add_argument("--upnp", action="store_true", help="ask your router to forward --port to this computer")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("info", parents=[one, common], help="show what is inside a .torrent")
    sub.add_parser("peers", parents=[one, common], help="ask the trackers and DHT for peers")
    d = sub.add_parser("download", parents=[many, common], help="download torrents (and share them while you do)")
    d.add_argument("-o", "--out", default=".", help="folder to save into (default: here)")
    d.add_argument("--seed", action="store_true", help="keep sharing the files after the download")
    s = sub.add_parser("seed", parents=[many, common], help="share files you already have")
    s.add_argument("-d", "--dir", default=".", help="folder that holds the torrents' files (default: here)")
    args = p.parse_args(argv)

    async def start():
        await run(args, asyncio.Event())

    try:
        asyncio.run(start())
    except KeyboardInterrupt:
        print("\nStopped. Run the same command again to pick up where it left off.", file=sys.stderr)
        sys.exit(130)
    except (OSError, ValueError, KeyError, RuntimeError) as e:
        sys.exit(f"btc: {screen.clean(e, newlines=True)}")


if __name__ == "__main__":
    main()
