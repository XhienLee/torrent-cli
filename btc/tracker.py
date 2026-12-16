"""HTTP tracker announce (BEP 3, compact peer lists from BEP 23)."""
import ipaddress
import struct
import urllib.parse
import urllib.request

from btc import bencode


def announce(url: str, info_hash: bytes, peer_id: bytes, left: int, port: int = 6881) -> list[tuple[str, int]]:
    query = urllib.parse.urlencode({
        "info_hash": info_hash, "peer_id": peer_id, "port": port,
        "uploaded": 0, "downloaded": 0, "left": left, "compact": 1, "event": "started",
    })
    sep = "&" if "?" in url else "?"
    with urllib.request.urlopen(url + sep + query, timeout=15) as resp:
        reply = bencode.decode(resp.read(1 << 20))
    if b"failure reason" in reply:
        raise RuntimeError("tracker said: " + reply[b"failure reason"].decode(errors="replace"))
    return parse_peers(reply.get(b"peers", b""))


def parse_peers(peers) -> list[tuple[str, int]]:
    if isinstance(peers, bytes):  # compact: 4-byte IPv4 + 2-byte port each
        return [(str(ipaddress.IPv4Address(peers[i:i + 4])), struct.unpack(">H", peers[i + 4:i + 6])[0])
                for i in range(0, len(peers) - len(peers) % 6, 6)]
    return [(p[b"ip"].decode(), p[b"port"]) for p in peers]


def find_peers(trackers: list[str], info_hash: bytes, peer_id: bytes, left: int) -> list[tuple[str, int]]:
    """Ask each HTTP tracker in turn and return the first non-empty peer list."""
    errors = []
    for url in trackers:
        if not url.startswith(("http://", "https://")):
            continue  # shortcut: UDP trackers (BEP 15) are skipped, add them when a torrent only has UDP
        try:
            peers = announce(url, info_hash, peer_id, left)
        except Exception as e:  # any tracker can fail; try the next
            errors.append(f"{url}: {e}")
            continue
        if peers:
            return peers
    raise RuntimeError("no peers from any HTTP tracker" + ("".join("\n  " + e for e in errors)))
