# torrent-cli (btc)

A command-line BitTorrent client in Python 3.12+, using only the standard library.

It reads .torrent files and magnet links, finds peers through HTTP trackers, UDP trackers and the DHT, downloads from up
to 30 peers at once, checks every piece's SHA-1, resumes, and seeds.

## Usage

```
python -m btc info     debian.torrent                 # name, info hash, size, pieces, files
python -m btc peers    debian.torrent                 # peers from trackers and the DHT
python -m btc download debian.torrent -o downloads/   # download with a progress line
python -m btc download "magnet:?xt=urn:btih:..." -o downloads/
python -m btc download debian.torrent -o downloads/ --seed --upload-limit 500
python -m btc seed     debian.torrent -d downloads/ --port 6881
python -m btc download debian.torrent --proxy socks5://127.0.0.1:9050
```

`pip install -e .` also gives you a `btc` command.

**Trackers.** btc asks every tracker the torrent lists, a few well-known public UDP trackers, the DHT, and any tracker
you add with `-t URL` (repeatable) or in a `trackers.txt` file in the folder you run btc from (one URL per line, `#`
for comments). It asks them all at once and merges the peers.

**Resume.** Run the same download again and btc re-checks the pieces already on disk, then fetches only what's
missing or damaged.

**Proxy mode.** `--proxy socks5://host:port` (or `socks5://user:pass@host:port`) sends peer connections and HTTP
trackers through a SOCKS5 proxy, such as Tor or an SSH `-D` tunnel. UDP trackers and the DHT can't use a SOCKS5
proxy, so proxy mode turns them off instead of leaking your IP, and you need at least one HTTP tracker. Seeding is
refused in proxy mode, because peers have to reach you directly.

## How it works

| File | What it does |
|------|--------------|
| `bencode.py` | Encodes and decodes bencode. `raw_value` keeps the info dict's exact bytes for the info hash. |
| `metainfo.py` | Reads a .torrent or a fetched info dict and rejects file names that would escape the output folder. |
| `tracker.py` | HTTP (BEP 3, 23) and UDP (BEP 15) announce. Asks every source in parallel and merges peers. |
| `dht.py` | A read-only get_peers lookup on the mainline DHT (BEP 5, 43), walking toward the info hash by XOR distance. |
| `peer.py` | Handshake and length-prefixed messages, read with `readexactly` so split or joined TCP reads can't confuse it. |
| `download.py` | Piece picking, requests, SHA-1 checks, storage across file boundaries, resume and re-announce. |
| `seed.py` | Answers requests, runs choke rounds and applies an upload limit. |
| `magnet.py` | Parses magnet links and fetches the info dict from peers (BEP 9 over BEP 10). |
| `proxy.py` | A SOCKS5 client (RFC 1928, 1929) for peer connections and HTTP trackers. |
| `cli.py` | The `btc` command. |

**Download rules:**
- **Piece picking:** the first 4 pieces are random, then the rarest piece among connected peers goes first.
- **Requests:** 5 requests of 16 KiB in flight per peer.
- **Endgame:** when nothing is left to start, idle peers help with pieces already in progress, and the loser sends
  cancel.
- **Bad peers:** a peer is dropped after 3 pieces that fail their hash, or 30 seconds of silence.
- **Re-announce:** btc asks the trackers and DHT for more peers every 60 seconds.

**Seeding rules:** 4 upload slots. Every 10 seconds the peers we sent the most to keep their slots, and every 30
seconds one random interested peer gets an optimistic unchoke. A token bucket enforces `--upload-limit`.

## Tests

```
pip install pytest
python -m pytest
```

62 tests run offline in about 12 seconds. They use a fake HTTP tracker, a fake UDP tracker, fake DHT nodes, fake peers
(normal, corrupt, silent, never-unchoking, and serving metadata) and a fake SOCKS5 proxy. One test downloads a
torrent from btc's own seeder. GitHub Actions runs them on Ubuntu and Windows with Python 3.12 and 3.13.

## Limits

- IPv4 only, for peers, UDP trackers and the DHT.
- The DHT is read-only: btc doesn't answer DHT queries or announce itself there.
- No peer exchange (BEP 11), no uTP (BEP 29), no encryption (BEP 6 / MSE).
- Seeding starts after the download finishes. btc doesn't upload while it downloads.
- A UDP tracker that doesn't answer is tried twice (15 s, then 30 s), not the 8 times BEP 15 allows.

## Legal

Download only files you're allowed to, like Linux ISOs. Without a proxy, every peer and tracker sees your IP address.
