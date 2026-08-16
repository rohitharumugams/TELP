"""Checkpoint write/restore."""

from __future__ import annotations

from pathlib import Path

import pytest

from telp.broker.server import BrokerServer
from telp.client import BrokerClient
from telp.processor import LatePolicy, PipelineConfig, ProcessRuntime
from telp.processor.checkpoint import Checkpoint, CheckpointStore
from telp.sink import MetricsSink


def test_checkpoint_store_roundtrip(tmp_path: Path) -> None:
    store = CheckpointStore(tmp_path / "ckpts")
    ckpt = Checkpoint(
        id=0,
        group="revenue",
        topic="purchases",
        offsets={"purchases": {"0": 10, "1": 7}},
        windows=[{"key": "us-east", "window_start": 0, "window_end": 5000, "count": 3, "revenue": 12.5, "closed": False}],
        watermark={"max_event_time": 4000, "initialized": True, "allowed_lateness_ms": 0},
        sessions={},
        processed_ids=["e1", "e2", "e3"],
        stats={"purchases": 3},
    )
    written = store.write(ckpt)
    assert written.id == 1
    loaded = store.load_latest()
    assert loaded is not None
    assert loaded.id == 1
    assert loaded.offset_map()[("purchases", 0)] == 10
    assert loaded.processed_ids == ["e1", "e2", "e3"]

    store.write(
        Checkpoint(
            id=0,
            group="revenue",
            topic="purchases",
            offsets={"purchases": {"0": 20}},
            windows=[],
            watermark={},
            sessions={},
            processed_ids=[],
        )
    )
    latest = store.load_latest()
    assert latest is not None
    assert latest.id == 2
    assert latest.offsets["purchases"]["0"] == 20


@pytest.fixture
async def broker(tmp_path: Path):
    server = BrokerServer(data_dir=tmp_path / "broker", host="127.0.0.1", port=0)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    yield server, port, tmp_path
    await server.stop()


async def _publish_purchases(port: int, n: int, *, amount: float = 1.0) -> None:
    base = 1_700_000_000_000
    async with BrokerClient("127.0.0.1", port) as client:
        await client.create_topic("purchases", partitions=2)
        for i in range(n):
            await client.publish(
                "purchases",
                f"u_{i}",
                {
                    "event_id": f"e{i}",
                    "event_type": "purchase",
                    "user_id": f"u_{i}",
                    "timestamp": base + i,
                    "region": "us-east",
                    "payload": {"amount": amount, "currency": "USD", "store_id": "s1"},
                },
            )


def _cfg() -> PipelineConfig:
    return PipelineConfig(
        window_type="tumbling",
        window_ms=1_000_000,
        allowed_lateness_ms=1_000_000,
        late_policy=LatePolicy.UPDATE,
        idempotent=True,
    )


@pytest.mark.asyncio
async def test_crash_restore_does_not_double_count(broker) -> None:
    server, port, tmp_path = broker
    await _publish_purchases(port, 100, amount=1.0)

    state_dir = tmp_path / "state"
    sqlite_path = tmp_path / "hot.db"

    async with BrokerClient("127.0.0.1", port) as client:
        runtime = ProcessRuntime(
            client,
            group="revenue",
            topic="purchases",
            state_dir=state_dir,
            sqlite_path=sqlite_path,
            pipeline_config=_cfg(),
            from_beginning=True,
            checkpoint_every=30,
            worker_id="proc-1",
        )
        await runtime.start()
        # checkpoint at 30, then 10 more sitting in memory
        stats1 = await runtime.run(limit=40, finalize="none")
        assert stats1["purchases"] == 40
        assert runtime.last_checkpoint is not None
        assert runtime.last_checkpoint.id >= 1
        await runtime.stop(crash=True)

    async with BrokerClient("127.0.0.1", port) as client:
        runtime2 = ProcessRuntime(
            client,
            group="revenue",
            topic="purchases",
            state_dir=state_dir,
            sqlite_path=sqlite_path,
            pipeline_config=_cfg(),
            from_beginning=True,  # must be ignored when checkpoint exists
            checkpoint_every=50,
            worker_id="proc-1",
        )
        await runtime2.start()
        assert runtime2.last_checkpoint is not None
        assert runtime2.restore_ms is not None
        stats2 = await runtime2.run(limit=0, finalize="eos", idle_timeout_s=0.4)
        await runtime2.stop()

    # Restored ~30, then replayed the rest. Total purchases should be 100.
    assert stats2["purchases"] == 100
    assert stats2["total_revenue"] == 100.0
    assert stats2["duplicates_skipped"] == 0  # replay of uncheckpointed tail is new to restored state

    sink = MetricsSink(sqlite_path)
    rows = sink.query_recent(limit=20)
    sink.close()
    assert abs(sum(r["revenue"] for r in rows) - 100.0) < 0.01
    assert sum(r["event_count"] for r in rows) == 100


@pytest.mark.asyncio
async def test_duplicate_events_are_ignored_after_restore(broker) -> None:
    server, port, tmp_path = broker
    await _publish_purchases(port, 10, amount=2.0)
    # same event_ids again (new offsets)
    async with BrokerClient("127.0.0.1", port) as client:
        base = 1_700_000_000_000
        for i in range(10):
            await client.publish(
                "purchases",
                f"u_{i}",
                {
                    "event_id": f"e{i}",
                    "event_type": "purchase",
                    "user_id": f"u_{i}",
                    "timestamp": base + i,
                    "region": "us-east",
                    "payload": {"amount": 2.0, "currency": "USD", "store_id": "s1"},
                },
            )

    state_dir = tmp_path / "state"
    sqlite_path = tmp_path / "hot.db"
    async with BrokerClient("127.0.0.1", port) as client:
        runtime = ProcessRuntime(
            client,
            group="revenue",
            topic="purchases",
            state_dir=state_dir,
            sqlite_path=sqlite_path,
            pipeline_config=_cfg(),
            from_beginning=True,
            checkpoint_every=5,
            worker_id="proc-1",
        )
        await runtime.start()
        stats = await runtime.run(limit=20, finalize="eos")
        await runtime.stop()

    assert stats["purchases"] == 10
    assert stats["duplicates_skipped"] == 10
    assert stats["total_revenue"] == 20.0
