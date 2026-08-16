"""Gen -> process -> SQLite."""

from __future__ import annotations

from pathlib import Path

import pytest

from telp.broker.server import BrokerServer
from telp.client import BrokerClient
from telp.processor import LatePolicy, PipelineConfig, ProcessRuntime
from telp.sink import MetricsSink


@pytest.fixture
async def broker(tmp_path: Path):
    server = BrokerServer(data_dir=tmp_path / "broker", host="127.0.0.1", port=0)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    yield server, port, tmp_path
    await server.stop()


@pytest.mark.asyncio
async def test_process_writes_metrics(broker) -> None:
    server, port, tmp_path = broker
    async with BrokerClient("127.0.0.1", port) as client:
        await client.create_topic("purchases", partitions=2)
        base = 1_700_000_000_000
        for i in range(20):
            await client.publish(
                "purchases",
                f"u_{i}",
                {
                    "event_id": f"e{i}",
                    "event_type": "purchase",
                    "user_id": f"u_{i}",
                    "timestamp": base + (i * 500),
                    "region": "us-east" if i % 2 == 0 else "eu-west",
                    "payload": {"amount": 10.0, "currency": "USD", "store_id": "s1"},
                },
            )
        # non-purchase should be ignored for revenue
        await client.publish(
            "purchases",
            "u_x",
            {
                "event_id": "click1",
                "event_type": "click",
                "user_id": "u_x",
                "timestamp": base + 50_000,
                "region": "us-east",
                "payload": {"target": "buy"},
            },
        )

    sqlite_path = tmp_path / "hot.db"
    state_dir = tmp_path / "state"
    lake_dir = tmp_path / "lake"
    async with BrokerClient("127.0.0.1", port) as client:
        runtime = ProcessRuntime(
            client,
            group="revenue",
            topic="purchases",
            state_dir=state_dir,
            sqlite_path=sqlite_path,
            pipeline_config=PipelineConfig(
                window_type="tumbling",
                window_ms=5_000,
                allowed_lateness_ms=0,
                late_policy=LatePolicy.UPDATE,
            ),
            from_beginning=True,
            lake_dir=lake_dir,
            lake_flush_every=8,
        )
        await runtime.start()
        stats = await runtime.run(limit=21)
        await runtime.stop()

    assert stats["purchases"] == 20
    assert stats["windows_emitted"] >= 1
    assert stats["total_revenue"] == 200.0

    sink = MetricsSink(sqlite_path)
    rows = sink.query_recent(limit=50)
    sink.close()
    assert rows
    assert sum(r["event_count"] for r in rows) == 20
    assert abs(sum(r["revenue"] for r in rows) - 200.0) < 0.01

    from telp.query import event_counts, revenue_by_region

    counts = event_counts(lake_dir)
    assert counts["total"] == 21
    assert counts["purchase"] == 20
    assert abs(sum(r["revenue"] for r in revenue_by_region(lake_dir)) - 200.0) < 0.01
