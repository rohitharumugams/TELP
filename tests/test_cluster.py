"""Replica assignment / membership."""

from __future__ import annotations

import time

from telp.broker.cluster import BrokerNode, Membership, assign_replicas


def test_assign_replicas_round_robin() -> None:
    mapping = assign_replicas(4, ["n3", "n1", "n2"], replication_factor=2)
    assert mapping[0] == ["n1", "n2"]
    assert mapping[1] == ["n2", "n3"]
    assert mapping[2] == ["n3", "n1"]
    assert mapping[3] == ["n1", "n2"]
    for replicas in mapping.values():
        assert len(replicas) == 2
        assert len(set(replicas)) == 2


def test_assign_replicas_caps_to_cluster_size() -> None:
    mapping = assign_replicas(2, ["a", "b"], replication_factor=9)
    assert mapping[0] == ["a", "b"]
    assert mapping[1] == ["b", "a"]


def test_leader_fails_over_to_next_live_replica() -> None:
    self_node = BrokerNode("n2", "127.0.0.1", 2)
    mem = Membership(self_node, timeout_s=0.2)
    mem.upsert(BrokerNode("n1", "127.0.0.1", 1), seen=True)
    mem.upsert(BrokerNode("n3", "127.0.0.1", 3), seen=True)
    replicas = ["n1", "n2", "n3"]
    assert mem.leader_for(replicas) == "n1"
    mem.peers["n1"].last_seen = time.monotonic() - 1.0
    assert mem.leader_for(replicas) == "n2"
