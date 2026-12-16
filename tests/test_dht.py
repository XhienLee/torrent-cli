from btc import dht
from helpers import FakeDhtNode

INFO_HASH = b"i" * 20


def test_lookup_follows_nodes_to_peers(monkeypatch):
    holder = FakeDhtNode(values=[("10.0.0.7", 6881), ("10.0.0.8", 51413)])
    router = FakeDhtNode(nodes=[(b"c" * 20, holder.addr)])
    monkeypatch.setattr(dht, "BOOTSTRAP", [router.addr])
    try:
        peers = dht.get_peers(INFO_HASH, timeout=3)
    finally:
        holder.close()
        router.close()
    assert sorted(peers) == [("10.0.0.7", 6881), ("10.0.0.8", 51413)]
    q = holder.queries[0]
    assert q[b"q"] == b"get_peers" and q[b"a"][b"info_hash"] == INFO_HASH and q[b"ro"] == 1


def test_lookup_ends_when_no_one_has_peers(monkeypatch):
    router = FakeDhtNode(nodes=[])
    monkeypatch.setattr(dht, "BOOTSTRAP", [router.addr])
    try:
        assert dht.get_peers(INFO_HASH, timeout=3) == []
    finally:
        router.close()


def test_no_bootstrap_means_no_peers():
    assert dht.get_peers(INFO_HASH, timeout=1) == []
