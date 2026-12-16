# btc

A small command-line BitTorrent client in Python 3.12+, standard library only.

```
python -m btc info   file.torrent            # name, info hash, size, pieces, files
python -m btc peers  file.torrent            # peers from the tracker
python -m btc download file.torrent -o out/  # download, with a progress line
```

Add trackers the .torrent doesn't list with `-t` (repeatable, http:// or udp://):

```
python -m btc download debian.torrent -o out/ -t udp://tracker.opentrackr.org:1337/announce
```

`pip install -e .` also gives you a `btc` command.

Tests run offline against a fake tracker and fake peers:

```
pip install pytest
python -m pytest
```

What v1 does: bencode, .torrent reading (single and multi-file), HTTP and UDP tracker announce
(all trackers asked at once),
peer handshake and messages, up to 30 peers at once with 5 requests in flight each,
SHA-1 check on every piece, drops a peer after 3 bad pieces, re-asks the tracker if all peers drop.

Not yet: IPv6 UDP trackers, DHT, rarest-first, endgame mode, resume, seeding, magnet links.

Download only legal files, like Linux ISOs. Every peer can see your IP address.
