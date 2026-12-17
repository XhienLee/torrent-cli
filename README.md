# torrent-cli (btc)

A command-line BitTorrent client in Python 3.12+, using only the standard library.

It reads .torrent files and magnet links, finds peers through HTTP and UDP trackers, the DHT and peer exchange,
connects over TCP or uTP, encrypted or plain, on IPv4 and IPv6, checks every piece's SHA-1, uploads while it
downloads, resumes, and seeds. One run can handle several torrents, and a live screen shows them all.

## Usage

```
python -m btc info     debian.torrent                 # name, info hash, size, pieces, numbered files
python -m btc peers    debian.torrent                 # peers from trackers and the DHT
python -m btc download debian.torrent -o downloads/   # download, sharing pieces as they arrive
python -m btc download "magnet:?xt=urn:btih:..." -o downloads/
python -m btc download a.torrent b.torrent -o downloads/ --seed --ratio 2
python -m btc download debian.torrent --files 0,2-4   # only these files (numbers from `btc info`)
python -m btc seed     a.torrent b.torrent -d downloads/ --port 6881 --upnp
python -m btc download debian.torrent --proxy socks5://127.0.0.1:9050
```

`pip install -e .` also gives you a `btc` command.

**Options for `download` and `seed`:**

| Option | What it does |
|--------|--------------|
| `--seed` | Keep sharing after the download finishes (`download` only). |
| `--ratio R` | Stop seeding a torrent once you've uploaded R times its size. Earlier runs count. |
| `--files LIST` | Download or seed only these files, like `0,2-4`. Works with one torrent at a time. |
| `--port N` | The TCP and UDP port peers reach you on (default 6881). |
| `--upnp` | Ask your router to forward `--port` to this computer. Without a router that answers, btc carries on. |
| `--upload-limit KIB` | Upload limit in KiB/s, shared by all torrents (default: no limit). |
| `--encryption MODE` | `allow` (default) connects in plain first and tries encryption if the peer hangs up (or first, if peer exchange says the peer prefers it), and accepts both; `prefer` tries encryption first; `require` refuses plain peers; `off` never encrypts. |
| `--no-dht`, `--no-utp` | Don't run a DHT node; use TCP only. |

**The screen.** In a terminal, btc draws one line per torrent with its state, progress, speeds, peers and ratio, and
redraws it every second. Press `p` to pause or resume everything, and `q` (or Ctrl+C) to stop. When the output isn't
a terminal, btc prints `Done: name` as each download finishes instead.

**Trackers.** btc asks every tracker the torrent lists, a few well-known public UDP trackers, the DHT, and any tracker
you add with `-t URL` (repeatable) or in a `trackers.txt` file in the folder you run btc from (one URL per line, `#`
for comments). It asks them all at once and merges the peers. Peers also tell btc about other peers (PEX).

**Private torrents.** A torrent marked private (BEP 27), as private trackers make them, only uses its own trackers
and any you add with `-t`. btc doesn't use the DHT, peer exchange, the public trackers or `trackers.txt` for it, and
doesn't hand its metadata to peers.

**Resume.** btc saves its progress in a `.btc` folder inside the output folder. Run the same command again and it
trusts that saved state if no file changed since; otherwise it re-checks the pieces on disk. Either way it fetches
only what's missing or damaged. Pausing keeps connections open but stops requests and uploads.

**Proxy mode.** `--proxy socks5://host:port` (or `socks5://user:pass@host:port`) sends peer connections and HTTP
trackers through a SOCKS5 proxy, such as Tor or an SSH `-D` tunnel. UDP trackers, the DHT and uTP can't use a SOCKS5
proxy, so proxy mode turns them off instead of leaking your IP, and you need at least one HTTP tracker. Proxy mode
doesn't accept incoming peers, and seeding is refused, because peers have to reach you directly.

## How it works

| File | What it does |
|------|--------------|
| `bencode.py` | Encodes and decodes bencode. `raw_value` keeps the info dict's exact bytes for the info hash. |
| `metainfo.py` | Reads a .torrent or a fetched info dict, rejects file names that would escape the output folder, and on Windows makes names Windows can't save (like `C:..`, `CON` or `a?b`) safe. |
| `tracker.py` | HTTP (BEP 3, 23, 7) and UDP (BEP 15) announce over IPv4 and IPv6. Asks every source in parallel. |
| `dht.py` | A full mainline DHT node (BEP 5, 32): a routing table of k-buckets, answers ping, find_node, get_peers and announce_peer, and announces the torrents btc shares. |
| `peer.py` | Handshake and length-prefixed messages, read with `readexactly` so split or joined reads can't confuse it. |
| `download.py` | One connection per peer that both downloads and uploads: piece picking, requests, SHA-1 checks, storage across file boundaries, resume data, PEX (BEP 11) and serving metadata (BEP 9). |
| `session.py` | The client: one listening port for every torrent, incoming peers sent to the right torrent, outgoing connections over TCP or uTP with or without encryption, and each torrent's state. |
| `seed.py` | Choke rounds (tit-for-tat while downloading) and the upload limit. |
| `mse.py` | Message stream encryption (MSE/PE): Diffie-Hellman key exchange and RC4. |
| `utp.py` | uTP (BEP 29) over the same UDP port as the DHT, with LEDBAT congestion control and selective acks. |
| `upnp.py` | Finds the router with SSDP and forwards the port over SOAP. |
| `magnet.py` | Parses magnet links and fetches the info dict from peers (BEP 9 over BEP 10). |
| `proxy.py` | A SOCKS5 client (RFC 1928, 1929) for peer connections and HTTP trackers. |
| `screen.py` | The live terminal screen and key presses, on Linux, macOS and Windows. Control codes in names from torrents and trackers are shown as text like `\x1b`, never sent to the terminal. |
| `cli.py` | The `btc` command. |

**Download rules:**
- **Piece picking:** the first 4 pieces are random, then the rarest piece among connected peers goes first.
- **Requests:** 5 requests of 16 KiB in flight per peer.
- **Endgame:** when nothing is left to start, idle peers help with pieces already in progress, and the loser sends
  cancel.
- **Bad peers:** a peer is dropped after 3 pieces that fail their hash, after 30 seconds of silence while we wait on
  it, or after 150 seconds of silence otherwise.
- **Re-announce:** btc asks the trackers and DHT for more peers every 60 seconds while downloading, and every 30
  minutes while seeding.
- **Connecting:** TCP first, then uTP (uTP first for peers that say they prefer it), each plain first and encrypted if
  that fails, unless `--encryption` says otherwise.

**Upload rules:** 4 upload slots shared fairly. Every 10 seconds, while downloading, the peers that sent us the most
keep their slots (tit-for-tat); once seeding, the peers we sent the most to keep them. Every 30 seconds one random
interested peer gets an optimistic unchoke. A token bucket enforces `--upload-limit`.

## Tests

```
pip install pytest
python -m pytest
```

115 tests run offline in about 35 seconds. They use a fake HTTP tracker, a fake UDP tracker, fake DHT nodes, a fake
UPnP router, fake peers (normal, corrupt, silent, never-unchoking, and serving metadata), a fake SOCKS5 proxy and
bare test peers that speak the wire protocol by hand. Several tests run two copies of btc against each other: over
TCP and uTP, encrypted, with peer exchange, and with several torrents at once. The IPv6 test is skipped on machines
without IPv6. GitHub Actions runs them on Ubuntu and Windows with Python 3.12 and 3.13.

## Limits

- No web interface. The terminal screen is the only view.
- RC4 is written in pure Python, so an encrypted connection tops out at a few MB/s on one core. That's why the
  default connects in plain first and only encrypts for peers that want it.
- uTP is a straightforward version of BEP 29 and LEDBAT. It works, and it backs off when the line is busy, but it
  hasn't been tuned against other clients the way libtorrent's has.
- Fetching a magnet link's metadata uses plain TCP only. The download after it uses everything above.
- UPnP is off unless you pass `--upnp`. There's no NAT-PMP or PCP, and no IPv6 pinhole.
- There's no download speed limit, only an upload limit.
- A UDP tracker that doesn't answer is tried twice (15 s, then 30 s), not the 8 times BEP 15 allows.

## License

MIT. See [LICENSE](LICENSE).

## Legal

Download only files you're allowed to, like Linux ISOs. Without a proxy, every peer and tracker sees your IP address.
