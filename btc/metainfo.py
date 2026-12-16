"""Read a .torrent file into the few fields a download needs."""
import hashlib
import math
from dataclasses import dataclass
from pathlib import Path

from btc import bencode


@dataclass
class Torrent:
    name: str
    trackers: list[str]
    info_hash: bytes
    piece_length: int
    pieces: list[bytes]            # SHA-1 of each piece
    files: list[tuple[Path, int]]  # relative path and length, in torrent order
    total_length: int
    info_raw: bytes = b""          # the info dict's exact bytes, served to peers who come from a magnet link

    def piece_size(self, index: int) -> int:
        return min(self.piece_length, self.total_length - index * self.piece_length)


def load(path) -> Torrent:
    return parse(Path(path).read_bytes())


def parse(data: bytes) -> Torrent:
    try:
        meta = bencode.decode(data)
        trackers = [u.decode() for tier in meta.get(b"announce-list", []) for u in tier]
        if b"announce" in meta and meta[b"announce"].decode() not in trackers:
            trackers.insert(0, meta[b"announce"].decode())
        return from_info(bencode.raw_value(data, b"info"), trackers)
    except (KeyError, TypeError, AttributeError) as e:
        raise ValueError(f"not a valid torrent: missing or wrong field {e}") from e


def from_info(info_raw: bytes, trackers: list[str]) -> Torrent:
    """Build a Torrent from the raw info dict (from a .torrent file or fetched for a magnet link)."""
    try:
        return _from_info(info_raw, trackers)
    except (KeyError, TypeError, AttributeError) as e:
        raise ValueError(f"not a valid torrent: missing or wrong field {e}") from e


def _from_info(info_raw: bytes, trackers: list[str]) -> Torrent:
    info = bencode.decode(info_raw)
    name = _safe_part(info[b"name"])
    piece_length = info[b"piece length"]
    hashes = info[b"pieces"]
    if piece_length <= 0 or len(hashes) % 20:
        raise ValueError("bad piece length or piece hashes")

    if b"files" in info:
        if any(not f[b"path"] for f in info[b"files"]):
            raise ValueError("file with an empty path")
        files = [(Path(name, *(_safe_part(p) for p in f[b"path"])), f[b"length"]) for f in info[b"files"]]
    else:
        files = [(Path(name), info[b"length"])]
    if any(not isinstance(n, int) or n < 0 for _, n in files):
        raise ValueError("bad file list")
    total = sum(n for _, n in files)

    pieces = [hashes[i:i + 20] for i in range(0, len(hashes), 20)]
    if len(pieces) != math.ceil(total / piece_length):
        raise ValueError("piece count does not match total size")

    return Torrent(
        name=name,
        trackers=trackers,
        info_hash=hashlib.sha1(info_raw).digest(),
        piece_length=piece_length,
        pieces=pieces,
        files=files,
        total_length=total,
        info_raw=info_raw,
    )


def _safe_part(raw: bytes) -> str:
    # Names come from strangers; never let them climb out of the output folder.
    part = raw.decode("utf-8", errors="replace")
    if part in ("", ".", "..") or "/" in part or "\\" in part or "\0" in part:
        raise ValueError(f"unsafe file name {part!r}")
    return part
