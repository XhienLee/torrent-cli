import asyncio
import socket

import pytest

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


async def full_node(**options):
    """A full DHT node on a localhost UDP port. Returns (node, transport)."""
    node = dht.Node(**options)
    transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(lambda: dht.Mux(dht=node),
                                                                             local_addr=("127.0.0.1", 0))
    return node, transport


def addr_of(transport):
    return transport.get_extra_info("sockname")[:2]


def test_announced_peer_is_found_by_another_node(monkeypatch):
    monkeypatch.setattr(dht, "BOOTSTRAP", [])

    async def go():
        (router, rt), (seeder, st), (leecher, lt) = [await full_node() for _ in range(3)]
        try:
            await seeder.get_peers(INFO_HASH, timeout=2, announce_port=51413, extra=[addr_of(rt)])
            found = await leecher.get_peers(INFO_HASH, timeout=2, extra=[addr_of(rt)])
            return found, router, seeder
        finally:
            for t in (rt, st, lt):
                t.close()

    found, router, seeder = asyncio.run(go())
    assert found == [("127.0.0.1", 51413)]
    assert router.size() == 2  # both nodes that asked it are now in its routing table
    assert seeder.size() == 1


def test_announce_needs_a_valid_token(monkeypatch):
    monkeypatch.setattr(dht, "BOOTSTRAP", [])

    async def go():
        (node, nt), (other, ot) = await full_node(), await full_node()
        try:
            with pytest.raises(ValueError, match="bad token"):
                await other.query(addr_of(nt), "announce_peer", {"info_hash": INFO_HASH, "port": 1, "token": b"x"})
            reply = await other.query(addr_of(nt), "get_peers", {"info_hash": INFO_HASH})
            await other.query(addr_of(nt), "announce_peer", {"info_hash": INFO_HASH, "implied_port": 1,
                                                            "port": 1, "token": reply[b"token"]})
            with pytest.raises(ValueError, match="204"):
                await other.query(addr_of(nt), "sing", {})
            return node.stored[INFO_HASH], addr_of(ot)
        finally:
            nt.close()
            ot.close()

    stored, other_addr = asyncio.run(go())
    assert list(stored) == [other_addr]  # implied_port: the port the query came from


def test_read_only_nodes_ask_but_are_not_remembered(monkeypatch):
    monkeypatch.setattr(dht, "BOOTSTRAP", [])

    async def go():
        (node, nt), (quiet, qt) = await full_node(), await full_node(read_only=True)
        try:
            await quiet.query(addr_of(nt), "find_node", {"target": INFO_HASH})
            with pytest.raises(TimeoutError):  # read-only nodes don't answer
                await node.query(addr_of(qt), "ping", {}, timeout=0.3)
            return node.size(), quiet.size()
        finally:
            nt.close()
            qt.close()

    assert asyncio.run(go()) == (0, 1)


def test_routing_table_keeps_good_old_nodes():
    node = dht.Node(node_id=bytes(20))
    far = [bytes([0x80, i]) + bytes(18) for i in range(dht.K + 1)]  # all land in the same (farthest) bucket
    for n, node_id in enumerate(far):
        node.add(node_id, ("10.0.0.1", 1000 + n))
    assert node.size() == dht.K and node.closest(far[0], 1)[0][0] == far[0]  # the full bucket kept its old nodes
    node.failed(("10.0.0.1", 1000))
    node.failed(("10.0.0.1", 1000))
    node.add(far[-1], ("10.0.0.1", 2000))  # the oldest has failed twice, so it gives way
    assert far[0] not in [e[0] for e in node.buckets[160]] and node.size() == dht.K


def test_compact_nodes_round_trip_on_ipv6():
    node = dht.Node(family=socket.AF_INET6)
    nodes = [(b"a" * 20, ("2001:db8::1", 6881)), (b"b" * 20, ("::1", 1))]
    assert node.parse_nodes(node.compact(nodes)) == nodes
