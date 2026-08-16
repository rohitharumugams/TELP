"""Group assignment and rebalance."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from telp.broker.group import GroupCoordinator, assign_round_robin
from telp.broker.server import BrokerServer
from telp.client import BrokerClient
from telp.consumer import GroupWorker


def test_assign_round_robin_balanced() -> None:
    assignment = assign_round_robin(
        ["m1", "m2", "m3"],
        {"purchases": 8},
    )
    assert sorted(assignment) == ["m1", "m2", "m3"]
    all_parts = []
    for mid in assignment:
        all_parts.extend(assignment[mid]["purchases"])
    assert sorted(all_parts) == list(range(8))
    # roughly even
    sizes = [len(assignment[m]["purchases"]) for m in assignment]
    assert max(sizes) - min(sizes) <= 1


def test_coordinator_rebalance_on_join_leave() -> None:
    parts = {"purchases": 4}

    def count(topic: str) -> int:
        return parts.get(topic, 0)

    coord = GroupCoordinator(count)
    a = coord.join("analytics", ["purchases"], member_id="w1")
    assert a["generation"] == 1
    assert sorted(a["assignment"]["purchases"]) == [0, 1, 2, 3]

    b = coord.join("analytics", ["purchases"], member_id="w2")
    assert b["generation"] == 2
    # heartbeats see rebalance
    hb = coord.heartbeat("analytics", "w1", generation=1)
    assert hb["rebalanced"] is True
    assert hb["generation"] == 2

    owned = set(a["assignment"]["purchases"])  # stale
    owned_now = set(hb["assignment"]["purchases"]) | set(b["assignment"]["purchases"])
    assert owned_now == {0, 1, 2, 3}

    coord.leave("analytics", "w2")
    hb2 = coord.heartbeat("analytics", "w1", generation=2)
    assert hb2["rebalanced"] is True
    assert sorted(hb2["assignment"]["purchases"]) == [0, 1, 2, 3]


def test_session_timeout_reaps_member() -> None:
    coord = GroupCoordinator(lambda t: 4 if t == "purchases" else 0)
    coord.join(
        "analytics",
        ["purchases"],
        member_id="alive",
        session_timeout_ms=10_000,
    )
    coord.join(
        "analytics",
        ["purchases"],
        member_id="dead",
        session_timeout_ms=100,
    )
    # age the dead member
    import time

    coord._groups["analytics"].members["dead"].last_heartbeat = time.monotonic() - 1.0
    removed = coord.reap_expired()
    assert ("analytics", "dead") in removed
    desc = coord.describe("analytics")
    assert [m["member_id"] for m in desc["members"]] == ["alive"]
    assert sorted(desc["assignment"]["alive"]["purchases"]) == [0, 1, 2, 3]


@pytest.fixture
async def broker(tmp_path: Path):
    server = BrokerServer(
        data_dir=tmp_path / "broker",
        host="127.0.0.1",
        port=0,
        session_timeout_ms=2000,
    )
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    yield server, port
    await server.stop()


@pytest.mark.asyncio
async def test_join_heartbeat_leave_over_tcp(broker) -> None:
    server, port = broker
    async with BrokerClient("127.0.0.1", port) as client:
        await client.create_topic("purchases", partitions=4)
        j1 = await client.join_group("analytics", ["purchases"], member_id="w1")
        j2 = await client.join_group("analytics", ["purchases"], member_id="w2")
        assert j2["generation"] > j1["generation"]

        hb = await client.heartbeat("analytics", "w1", j1["generation"])
        assert hb["rebalanced"] is True
        assert hb["generation"] == j2["generation"]

        # partitions disjoint and cover all
        a1 = set(hb["assignment"]["purchases"])
        a2 = set(j2["assignment"]["purchases"])
        assert a1.isdisjoint(a2)
        assert a1 | a2 == {0, 1, 2, 3}

        await client.leave_group("analytics", "w2")
        hb2 = await client.heartbeat("analytics", "w1", hb["generation"])
        assert hb2["rebalanced"] is True
        assert set(hb2["assignment"]["purchases"]) == {0, 1, 2, 3}


@pytest.mark.asyncio
async def test_two_workers_consume_all_partitions(broker) -> None:
    server, port = broker
    async with BrokerClient("127.0.0.1", port) as producer:
        await producer.create_topic("purchases", partitions=4)
        for i in range(100):
            await producer.publish(
                "purchases",
                f"u_{i}",
                {"event_id": f"e{i}", "event_type": "purchase", "n": i},
            )

    c1 = BrokerClient("127.0.0.1", port)
    c2 = BrokerClient("127.0.0.1", port)
    await c1.connect()
    await c2.connect()
    w1 = GroupWorker(
        c1,
        group="analytics",
        topics=["purchases"],
        from_beginning=True,
        heartbeat_interval_s=0.2,
        session_timeout_ms=3000,
        commit_every=10,
    )
    w2 = GroupWorker(
        c2,
        group="analytics",
        topics=["purchases"],
        from_beginning=True,
        heartbeat_interval_s=0.2,
        session_timeout_ms=3000,
        commit_every=10,
    )
    try:
        await w1.start()
        await w2.start()
        # w1 still holds the pre-join assignment until it heartbeats
        await w1._sync_assignment()

        a1 = {(t, p) for t, parts in w1.assignment.items() for p in parts}
        a2 = {(t, p) for t, parts in w2.assignment.items() for p in parts}
        assert a1.isdisjoint(a2)
        assert {p for _, p in a1 | a2} == {0, 1, 2, 3}

        async def run_until_idle(worker: GroupWorker, seconds: float = 1.0) -> int:
            async def runner() -> None:
                await worker.run(limit=0)

            task = asyncio.create_task(runner())
            await asyncio.sleep(seconds)
            worker._stop.set()
            await task
            return worker.records_consumed

        n1, n2 = await asyncio.gather(run_until_idle(w1), run_until_idle(w2))
        assert n1 + n2 == 100

        await w2.stop()
        for _ in range(20):
            hb = await c1.heartbeat("analytics", w1.member_id, w1.generation)
            if hb.get("rebalanced"):
                w1.generation = int(hb["generation"])
                await w1._apply_assignment(hb["assignment"])
                break
            await asyncio.sleep(0.1)
        assert set(w1.assignment.get("purchases", [])) == {0, 1, 2, 3}

        desc = await c1.describe_group("analytics")
        assert len(desc["members"]) == 1
        assert sum(desc["lag"]["purchases"]) == 0
    finally:
        await w1.stop()
        await c2.close()
        await c1.close()


@pytest.mark.asyncio
async def test_metadata_includes_lag(broker) -> None:
    server, port = broker
    async with BrokerClient("127.0.0.1", port) as client:
        await client.create_topic("purchases", partitions=2)
        for i in range(10):
            await client.publish("purchases", f"u_{i}", {"n": i})
        await client.join_group("g1", ["purchases"], member_id="m1")
        meta = await client.metadata()
        assert meta["groups"]
        assert "purchases" in meta["groups"][0]["lag"]
        assert sum(meta["groups"][0]["lag"]["purchases"]) == 10
