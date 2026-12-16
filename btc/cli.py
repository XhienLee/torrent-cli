"""btc info | peers | download"""
import argparse
import asyncio
import sys

from btc import download, metainfo, tracker


def main(argv=None):
    p = argparse.ArgumentParser(prog="btc", description="A small command-line BitTorrent client")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("torrent")
    common.add_argument("-t", "--tracker", action="append", default=[],
                        help="extra tracker URL (http:// or udp://), can be given more than once")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("info", parents=[common], help="show what is inside a .torrent")
    sub.add_parser("peers", parents=[common], help="ask the trackers for peers")
    d = sub.add_parser("download", parents=[common], help="download the torrent's files")
    d.add_argument("-o", "--out", default=".", help="folder to save into (default: here)")
    args = p.parse_args(argv)

    try:
        t = metainfo.load(args.torrent)
        t.trackers += [u for u in args.tracker if u not in t.trackers]
        if args.cmd == "info":
            print(f"Name:       {t.name}")
            print(f"Info hash:  {t.info_hash.hex()}")
            print(f"Size:       {t.total_length:,} bytes")
            print(f"Pieces:     {len(t.pieces)} x {t.piece_length:,} bytes")
            print("Trackers:   " + ("\n            ".join(t.trackers) or "none"))
            print("Files:")
            for path, length in t.files:
                print(f"  {length:>15,}  {path}")
        elif args.cmd == "peers":
            for ip, port in tracker.find_peers(t.trackers, t.info_hash, download.make_peer_id(), t.total_length):
                print(f"{ip}:{port}")
        else:
            asyncio.run(download.download(t, args.out))
            print(f"Done: {t.name}")
    except KeyboardInterrupt:
        sys.exit(130)
    except (OSError, ValueError, KeyError, RuntimeError) as e:
        sys.exit(f"btc: {e}")


if __name__ == "__main__":
    main()
