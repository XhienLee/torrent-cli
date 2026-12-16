"""btc info | peers | download"""
import argparse
import asyncio
import sys

from btc import download, metainfo, tracker


def main(argv=None):
    p = argparse.ArgumentParser(prog="btc", description="A small command-line BitTorrent client")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("info", help="show what is inside a .torrent").add_argument("torrent")
    sub.add_parser("peers", help="ask the trackers for peers").add_argument("torrent")
    d = sub.add_parser("download", help="download the torrent's files")
    d.add_argument("torrent")
    d.add_argument("-o", "--out", default=".", help="folder to save into (default: here)")
    args = p.parse_args(argv)

    try:
        t = metainfo.load(args.torrent)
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
