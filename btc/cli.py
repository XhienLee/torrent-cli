"""btc info | peers | download | seed"""
import argparse
import asyncio
import sys
from pathlib import Path

from btc import download, magnet, metainfo, proxy, seed, tracker

TRACKERS_FILE = "trackers.txt"  # optional, in the folder you run btc from: one tracker URL per line, # for comments


def extra_trackers(args) -> list[str]:
    path = Path(TRACKERS_FILE)
    lines = path.read_text().splitlines() if path.exists() else []
    from_file = [line.strip() for line in lines if line.strip() and not line.lstrip().startswith("#")]
    return args.tracker + from_file + tracker.DEFAULT_TRACKERS


async def load(args, peer_id: bytes) -> metainfo.Torrent:
    """Read a .torrent file, or fetch the info dict for a magnet link from peers."""
    if args.torrent.startswith("magnet:"):
        info_hash, name, trackers = magnet.parse(args.torrent)
        trackers = list(dict.fromkeys(trackers + extra_trackers(args)))
        print(f"Fetching metadata for {name or info_hash.hex()}...", file=sys.stderr)
        peers = await asyncio.to_thread(tracker.find_peers, trackers, info_hash, peer_id, 1,
                                        use_dht=True, proxy=args.proxy)
        info = await magnet.fetch_metadata(info_hash, peers, peer_id, proxy=args.proxy)
        return metainfo.from_info(info, trackers)
    t = metainfo.load(args.torrent)
    if args.cmd != "info":
        t.trackers += [u for u in extra_trackers(args) if u not in t.trackers]
    return t


def print_info(t: metainfo.Torrent):
    print(f"Name:       {t.name}")
    print(f"Info hash:  {t.info_hash.hex()}")
    print(f"Size:       {t.total_length:,} bytes")
    print(f"Pieces:     {len(t.pieces)} x {t.piece_length:,} bytes")
    print("Trackers:   " + ("\n            ".join(t.trackers) or "none"))
    print("Files:")
    for path, length in t.files:
        print(f"  {length:>15,}  {path}")


async def seed_forever(dl: download.Download, peer_id: bytes, port: int, upload_limit: int):
    server, _choker = await seed.start_seeding(dl, peer_id, port, upload_limit)  # keep the choke task referenced
    t = dl.t
    print(f"Seeding {len(dl.have)}/{dl.n} pieces of {t.name} on port {port}. Ctrl+C stops.", file=sys.stderr)
    async with server:
        while True:
            try:  # announce so peers can find us; left=0 tells trackers we're a seeder
                await asyncio.to_thread(tracker.find_peers, t.trackers, t.info_hash, peer_id, 0, port)
            except RuntimeError:
                pass  # no other peers yet is fine for a seeder
            for _ in range(30 * 60 // 5):  # re-announce every 30 minutes, show uploads every 5 seconds
                sys.stderr.write(f"\rUploaded {download.size_text(dl.uploaded)}   ")
                sys.stderr.flush()
                await asyncio.sleep(5)


async def run(args):
    if args.proxy:
        proxy.check(args.proxy)
        if args.cmd == "seed" or getattr(args, "seed", False):
            raise ValueError("seeding can't go through a SOCKS5 proxy: peers would need to reach you directly")
    peer_id = download.make_peer_id()
    t = await load(args, peer_id)
    if args.cmd == "info":
        print_info(t)
    elif args.cmd == "peers":
        for ip, port in await asyncio.to_thread(tracker.find_peers, t.trackers, t.info_hash, peer_id,
                                                t.total_length, use_dht=True, proxy=args.proxy):
            print(f"{ip}:{port}")
    elif args.cmd == "download":
        dl = await download.download(t, args.out, use_dht=True, proxy=args.proxy)
        print(f"Done: {t.name}")
        if args.seed:
            await seed_forever(dl, peer_id, args.port, args.upload_limit * 1024)
    else:
        missing = [str(p) for p, _ in t.files if not (Path(args.dir) / p).exists()]
        if missing:
            raise ValueError(f"missing in {args.dir}: {', '.join(missing)}")
        dl = download.Download(t, args.dir)
        if not dl.have:
            raise ValueError(f"no pieces of {t.name} found in {args.dir}")
        await seed_forever(dl, peer_id, args.port, args.upload_limit * 1024)


def main(argv=None):
    p = argparse.ArgumentParser(prog="btc", description="A small command-line BitTorrent client")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("torrent", help=".torrent file or magnet link")
    common.add_argument("-t", "--tracker", action="append", default=[],
                        help="extra tracker URL (http:// or udp://), can be given more than once")
    common.add_argument("--proxy", metavar="URL",
                        help="send peer and tracker traffic through a SOCKS5 proxy, like socks5://127.0.0.1:9050; "
                             "turns off UDP trackers and the DHT, which can't use it")
    seeding = argparse.ArgumentParser(add_help=False)
    seeding.add_argument("--port", type=int, default=6881, help="port to accept peers on (default 6881)")
    seeding.add_argument("--upload-limit", type=int, default=0, metavar="KIB", help="KiB/s, 0 = no limit")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("info", parents=[common], help="show what is inside a .torrent")
    sub.add_parser("peers", parents=[common], help="ask the trackers and DHT for peers")
    d = sub.add_parser("download", parents=[common, seeding], help="download the torrent's files")
    d.add_argument("-o", "--out", default=".", help="folder to save into (default: here)")
    d.add_argument("--seed", action="store_true", help="keep sharing the files after the download")
    s = sub.add_parser("seed", parents=[common, seeding], help="share files you already have")
    s.add_argument("-d", "--dir", default=".", help="folder that holds the torrent's files (default: here)")
    args = p.parse_args(argv)

    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        sys.exit(130)
    except (OSError, ValueError, KeyError, RuntimeError) as e:
        sys.exit(f"btc: {e}")


if __name__ == "__main__":
    main()
