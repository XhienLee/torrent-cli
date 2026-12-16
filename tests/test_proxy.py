import asyncio
import os

import pytest

from btc import cli, download, metainfo, proxy, tracker
from helpers import FakeSocks5, FakeTracker, FakeUdpTracker, fake_peer, make_torrent


def test_download_goes_through_proxy(tmp_path):
    files = {"only.bin": os.urandom(80_000)}
    socks = FakeSocks5()

    async def go():
        raw, data = make_torrent(files, 16384)
        t = metainfo.parse(raw)
        server = await fake_peer(t.info_hash, data, 16384)
        peer_port = server.sockets[0].getsockname()[1]
        fake = FakeTracker([("127.0.0.1", peer_port)])
        udp = FakeUdpTracker([("127.0.0.1", peer_port)])
        t.trackers = [udp.url, fake.url]
        try:
            await asyncio.wait_for(download.download(t, tmp_path, show_progress=False, use_dht=True,
                                                     proxy=socks.url), 20)
        finally:
            fake.close()
            udp.close()
            server.close()
        return fake, udp, peer_port

    fake, udp, peer_port = asyncio.run(go())
    socks.close()
    assert (tmp_path / "demo").read_bytes() == files["only.bin"]
    tracker_port = int(fake.url.split(":")[2].split("/")[0])
    assert ("127.0.0.1", tracker_port) in socks.targets and ("127.0.0.1", peer_port) in socks.targets
    assert udp.announces == []  # a UDP tracker would go around the proxy


def test_proxy_login():
    socks = FakeSocks5("lou", "secret")
    target = FakeTracker([("10.0.0.1", 1)])
    url = socks.url.replace("//", "//lou:secret@")
    try:
        assert tracker.announce(target.url, b"h" * 20, b"p" * 20, 1, proxy=url) == [("10.0.0.1", 1)]
        with pytest.raises(OSError, match="user name or password"):
            proxy.connect(socks.url.replace("//", "//lou:wrong@"), "127.0.0.1", 1)
    finally:
        socks.close()
        target.close()


@pytest.mark.parametrize("bad", ["http://127.0.0.1:8080", "socks5://nohost", "127.0.0.1:1080"])
def test_bad_proxy_url(bad):
    with pytest.raises(ValueError):
        proxy.check(bad)


def test_seeding_refuses_proxy(tmp_path):
    raw, _ = make_torrent({"only": b"x"}, 4)
    (tmp_path / "t.torrent").write_bytes(raw)
    with pytest.raises(SystemExit, match="seeding"):
        cli.main(["seed", str(tmp_path / "t.torrent"), "--proxy", "socks5://127.0.0.1:1080"])
