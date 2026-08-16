"""max_lag backpressure."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from telp.broker.server import BrokerServer
from telp.client import BrokerClient, BrokerError


@pytest.fixture
async def broker(tmp_path: Path):
    server = BrokerServer(
        data_dir=tmp_path / "broker",
        host="127.0.0.1",
        port=0,
        max_lag=3,
    )
    await server.start()
    yield server
    await server.stop()


@pytest.mark.asyncio
async def test_publish_rejected_when_lag_hits_cap(broker) -> None:
    server = broker
    async with BrokerClient(
        "127.0.0.1", server.port, backpressure_retries=0
    ) as client:
        await client.create_topic("purchases", partitions=1)
        for i in range(3):
            await client.publish("purchases", "u_1", {"n": i})
        with pytest.raises(BrokerError) as exc:
            await client.publish("purchases", "u_1", {"n": 3})
        assert exc.value.code == "backpressure"
        assert server.backpressure_rejects >= 1
        await client.commit("purchases", 0, 2, group="c")
        # min committed=2, hw=3, lag=1 → under cap
        resp = await client.publish("purchases", "u_1", {"n": 3})
        assert resp["offset"] == 3


@pytest.mark.asyncio
async def test_producer_waits_for_slow_consumer(tmp_path: Path) -> None:
    server = BrokerServer(
        data_dir=tmp_path / "broker",
        host="127.0.0.1",
        port=0,
        max_lag=4,
    )
    await server.start()
    producer = BrokerClient(
        "127.0.0.1",
        server.port,
        backpressure_retries=200,
        backpressure_backoff_s=0.01,
    )
    consumer = BrokerClient("127.0.0.1", server.port)
    await producer.connect()
    await consumer.connect()
    try:
        await producer.create_topic("purchases", partitions=1)
        n = 12

        async def _consume() -> None:
            offset = 0
            for _ in range(n):
                while True:
                    polled = await consumer.poll("purchases", 0, offset, max_records=1)
                    if polled["records"]:
                        break
                    await asyncio.sleep(0.005)
                offset = polled["records"][0]["offset"] + 1
                await consumer.commit("purchases", 0, offset, group="slow")
                await asyncio.sleep(0.01)

        async def _produce() -> None:
            for i in range(n):
                await producer.publish("purchases", "u_1", {"n": i})

        await asyncio.gather(_produce(), _consume())
        assert producer.backpressure_waits > 0
        meta = await consumer.metadata()
        assert meta["backpressure_rejects"] > 0
    finally:
        await producer.close()
        await consumer.close()
        await server.stop()
