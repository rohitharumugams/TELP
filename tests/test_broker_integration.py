"""Broker over TCP."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from telp.broker.server import BrokerServer
from telp.client import BrokerClient


@pytest.fixture
async def broker(tmp_path: Path):
    server = BrokerServer(data_dir=tmp_path / "broker", host="127.0.0.1", port=0)
    await server.start()
    assert server._server is not None
    sock = server._server.sockets[0]
    port = sock.getsockname()[1]
    client = BrokerClient("127.0.0.1", port)
    await client.connect()
    try:
        yield server, client
    finally:
        await client.close()
        await server.stop()


@pytest.mark.asyncio
async def test_publish_poll_commit(broker) -> None:
    server, client = broker
    await client.create_topic("purchases", partitions=4)
    resp = await client.publish(
        "purchases",
        "u_42",
        {
            "event_id": "evt_1",
            "event_type": "purchase",
            "user_id": "u_42",
            "payload": {"amount": 19.99, "currency": "USD"},
        },
    )
    partition = resp["partition"]
    offset = resp["offset"]
    assert offset == 0

    polled = await client.poll("purchases", partition, 0, max_records=10)
    assert len(polled["records"]) == 1
    assert polled["records"][0]["value"]["event_id"] == "evt_1"
    assert polled["next_offset"] == 1

    await client.commit("purchases", partition, 1, group="analytics")
    committed = await client.fetch_committed("purchases", partition, group="analytics")
    assert committed == 1


@pytest.mark.asyncio
async def test_resume_from_committed(broker) -> None:
    server, client = broker
    await client.create_topic("purchases", partitions=1)
    for i in range(5):
        await client.publish("purchases", "u_1", {"event_id": f"e{i}", "n": i})

    # consume first 3 and commit
    polled = await client.poll("purchases", 0, 0, max_records=3)
    assert len(polled["records"]) == 3
    await client.commit("purchases", 0, polled["next_offset"], group="c1")

    start = await client.fetch_committed("purchases", 0, group="c1")
    rest = await client.poll("purchases", 0, start, max_records=10)
    assert [r["value"]["n"] for r in rest["records"]] == [3, 4]


@pytest.mark.asyncio
async def test_broker_restart_preserves_log(tmp_path: Path) -> None:
    data = tmp_path / "broker"

    server = BrokerServer(data_dir=data, host="127.0.0.1", port=0)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    client = BrokerClient("127.0.0.1", port)
    await client.connect()
    await client.create_topic("purchases", partitions=2)
    await client.publish("purchases", "u_9", {"event_id": "persist"})
    await client.commit("purchases", 0, 0, group="g")  # may be wrong partition; commit both
    meta = await client.metadata()
    assert meta["topics"][0]["name"] == "purchases"
    # find which partition got the message
    hw = meta["topics"][0]["high_water"]
    part = hw.index(1)
    await client.commit("purchases", part, 1, group="g")
    await client.close()
    await server.stop()

    server2 = BrokerServer(data_dir=data, host="127.0.0.1", port=0)
    await server2.start()
    port2 = server2._server.sockets[0].getsockname()[1]
    client2 = BrokerClient("127.0.0.1", port2)
    await client2.connect()
    committed = await client2.fetch_committed("purchases", part, group="g")
    assert committed == 1
    polled = await client2.poll("purchases", part, 0, max_records=10)
    assert polled["records"][0]["value"]["event_id"] == "persist"
    await client2.close()
    await server2.stop()


@pytest.mark.asyncio
async def test_same_key_same_partition(broker) -> None:
    server, client = broker
    await client.create_topic("purchases", partitions=8)
    parts = set()
    for _ in range(20):
        resp = await client.publish("purchases", "u_same", {"event_type": "purchase"})
        parts.add(resp["partition"])
    assert len(parts) == 1
