"""Who is in the cluster and which replica is leader."""

from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass
class BrokerNode:
    node_id: str
    host: str
    port: int
    last_seen: float = field(default_factory=time.monotonic)

    def to_dict(self) -> dict:
        return {"node_id": self.node_id, "host": self.host, "port": self.port}


def assign_replicas(
    num_partitions: int, node_ids: list[str], replication_factor: int
) -> dict[int, list[str]]:
    nodes = sorted({n for n in node_ids if n})
    if not nodes:
        raise ValueError("at least one node is required")
    if num_partitions < 1:
        raise ValueError("num_partitions must be >= 1")
    rf = max(1, min(int(replication_factor), len(nodes)))
    out: dict[int, list[str]] = {}
    for p in range(num_partitions):
        start = p % len(nodes)
        out[p] = [nodes[(start + i) % len(nodes)] for i in range(rf)]
    return out


class Membership:
    """Known brokers. We always count ourselves as live."""

    def __init__(self, node: BrokerNode, *, timeout_s: float = 2.0) -> None:
        self.self = node
        self.timeout_s = timeout_s
        self.peers: dict[str, BrokerNode] = {node.node_id: node}

    def upsert(self, node: BrokerNode, *, seen: bool = True) -> None:
        existing = self.peers.get(node.node_id)
        if existing is None:
            if seen:
                node.last_seen = time.monotonic()
            self.peers[node.node_id] = node
            return
        existing.host = node.host
        existing.port = node.port
        if seen:
            existing.last_seen = time.monotonic()

    def mark_seen(self, node_id: str) -> None:
        node = self.peers.get(node_id)
        if node is not None:
            node.last_seen = time.monotonic()

    def live_ids(self) -> list[str]:
        now = time.monotonic()
        live: list[str] = []
        for node in self.peers.values():
            if node.node_id == self.self.node_id:
                live.append(node.node_id)
                continue
            if (now - node.last_seen) <= self.timeout_s:
                live.append(node.node_id)
        return sorted(live)

    def live_nodes(self) -> list[BrokerNode]:
        ids = set(self.live_ids())
        return [n for n in self.peers.values() if n.node_id in ids]

    def leader_for(self, replicas: list[str]) -> str | None:
        """First replica still in the live set."""
        live = set(self.live_ids())
        for nid in replicas:
            if nid in live:
                return nid
        return None

    def node(self, node_id: str) -> BrokerNode | None:
        return self.peers.get(node_id)

    def snapshot(self) -> list[dict]:
        return [n.to_dict() for n in sorted(self.peers.values(), key=lambda x: x.node_id)]
