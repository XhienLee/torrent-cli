import socket
import struct
import time

import pytest

from btc import cli, tracker
from helpers import FakeTracker, FakeUdpTracker, make_torrent

INFO_HASH, PEER_ID = b"h" * 20, b"-BC0001-" + b"p" * 12


@pytest.fixture(autouse=True)
def fast_udp(monkeypatch):
    monkeypatch.setattr(tracker, "UDP_TIMEOUT", 0.3)


def test_parse_compact_peers():
    assert tracker.parse_peers(bytes([10, 0, 0, 1]) + struct.pack(">H", 6881)) == [("10.0.0.1", 6881)]


def test_udp_announce():
    fake = FakeUdpTracker([("10.0.0.1", 6881), ("10.0.0.2", 51413)])
    try:
        assert tracker.announce_udp(fake.url, INFO_HASH, PEER_ID, left=5000) == [("10.0.0.1", 6881), ("10.0.0.2", 51413)]
    finally:
        fake.close()
    req = fake.announces[0]
    assert len(req) == 98
    assert req[16:36] == INFO_HASH and req[36:56] == PEER_ID
    downloaded, left, uploaded, event = struct.unpack(">QQQI", req[56:84])
    assert (downloaded, left, uploaded, event) == (0, 5000, 0, 2)


def test_udp_retries_after_lost_packet():
    fake = FakeUdpTracker([("10.0.0.1", 6881)], drop_first=True)
    try:
        assert tracker.announce_udp(fake.url, INFO_HASH, PEER_ID, left=1) == [("10.0.0.1", 6881)]
    finally:
        fake.close()


def test_udp_tracker_error_message():
    fake = FakeUdpTracker([], error=b"torrent not registered")
    try:
        with pytest.raises(RuntimeError, match="not registered"):
            tracker.announce_udp(fake.url, INFO_HASH, PEER_ID, left=1)
    finally:
        fake.close()


def test_find_peers_does_not_wait_for_dead_tracker():
    dead = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)  # bound but never answers
    dead.bind(("127.0.0.1", 0))
    good = FakeTracker([("10.0.0.3", 6881)])
    try:
        start = time.monotonic()
        peers = tracker.find_peers([f"udp://127.0.0.1:{dead.getsockname()[1]}", good.url], INFO_HASH, PEER_ID, 1)
        assert peers == [("10.0.0.3", 6881)]
        assert time.monotonic() - start < 0.3
    finally:
        good.close()
        dead.close()


def test_find_peers_reports_every_failure():
    dead = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    dead.bind(("127.0.0.1", 0))
    try:
        with pytest.raises(RuntimeError, match="no peers from any tracker") as e:
            tracker.find_peers([f"udp://127.0.0.1:{dead.getsockname()[1]}", "wss://skipped"], INFO_HASH, PEER_ID, 1)
        assert "TimeoutError" in str(e.value) or "no reply" in str(e.value)
    finally:
        dead.close()


def test_cli_tracker_option_adds_udp_tracker(tmp_path, capsys):
    fake = FakeUdpTracker([("10.0.0.4", 6881)])
    raw, _ = make_torrent({"only": b"z" * 5}, piece_length=4)  # its own tracker is unreachable
    (tmp_path / "t.torrent").write_bytes(raw)
    try:
        cli.main(["peers", str(tmp_path / "t.torrent"), "--tracker", fake.url])
    finally:
        fake.close()
    assert capsys.readouterr().out.strip() == "10.0.0.4:6881"
