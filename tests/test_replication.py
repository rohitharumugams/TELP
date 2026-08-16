"""Replication and leader failover."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from telp.broker.server import BrokerServer
from telp.client import BrokerClient


async def _start_node(tmp_path: Path, node_id: str, join: str | None = None) -> BrokerServer:
    server = BrokerServer(
        data_dir=tmp_path / node_id,
        host="127.0.0.1",
        port=0,
        node_id=node_id,
        join=join,
        cluster_timeout_s=0.6,
    )
    await server.start()
    return server


@pytest.mark.asyncio
async def test_replicate_and_failover(tmp_path: Path) -> None:
    n1 = await _start_node(tmp_path, "n1")
    n2 = await _start_node(tmp_path, "n2", join=f"127.0.0.1:{n1.port}")
    n3 = await _start_node(tmp_path, "n3", join=f"127.0.0.1:{n1.port}")
    try:
        # let membership gossip
        await asyncio.sleep(0.4)

        async with BrokerClient("127.0.0.1", n1.port) as client:
            created = await client.create_topic("purchases", partitions=1, replication_factor=3)
            assert created["replication_factor"] == 3
            replicas = created["replicas"]["0"]
            assert set(replicas) == {"n1", "n2", "n3"}
            leader_id = replicas[0]
            assert leader_id == "n1"

            for i in range(25):
                resp = await client.publish(
                    "purchases",
                    "u_1",
                    {"event_id": f"e{i}", "n": i, "event_type": "purchase"},
                )
                assert resp["replicated"] == 3
                assert resp["offset"] == i

        # follower should already have the log
        async with BrokerClient("127.0.0.1", n2.port) as follower:
            polled = await follower.poll("purchases", 0, 0, max_records=100)
            assert len(polled["records"]) == 25

        t0 = time.perf_counter()
        await n1.stop()
        # wait until n1 drops out of live
        new_leader = None
        for _ in range(30):
            await asyncio.sleep(0.1)
            async with BrokerClient("127.0.0.1", n2.port) as c:
                meta = await c.metadata()
            live = meta["live"]
            if "n1" not in live:
                new_leader = meta["topics"][0]["leaders"][0]
                break
        assert new_leader == "n2"
        failover_ms = (time.perf_counter() - t0) * 1000

        async with BrokerClient("127.0.0.1", n2.port) as client:
            for i in range(25, 40):
                resp = await client.publish(
                    "purchases",
                    "u_1",
                    {"event_id": f"e{i}", "n": i, "event_type": "purchase"},
                )
                assert resp["offset"] == i
            polled = await client.poll("purchases", 0, 0, max_records=100)
            assert [r["value"]["n"] for r in polled["records"]] == list(range(40))

        assert failover_ms < 3000
    finally:
        for node in (n3, n2, n1):
            try:
                await node.stop()
            except Exception:
                pass


@pytest.mark.asyncio
async def test_publish_redirects_to_leader(tmp_path: Path) -> None:
    n1 = await _start_node(tmp_path, "n1")
    n2 = await _start_node(tmp_path, "n2", join=f"127.0.0.1:{n1.port}")
    try:
        await asyncio.sleep(0.4)
        async with BrokerClient("127.0.0.1", n1.port) as bootstrap:
            await bootstrap.create_topic("purchases", partitions=1, replication_factor=2)

        # follower; client should follow not_leader
        async with BrokerClient("127.0.0.1", n2.port) as client:
            resp = await client.publish(
                "purchases", "u_1", {"event_id": "e0", "event_type": "purchase"}
            )
            assert resp["ok"] is True
            assert resp["offset"] == 0
            assert resp["leader"] == "n1"
            assert client.port == n1.port
    finally:
        await n2.stop()
        await n1.stop()
