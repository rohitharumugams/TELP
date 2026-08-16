"""Burst, operators, autoscale, tracer, schema replica, bench H skip."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from telp.broker.server import BrokerServer
from telp.client import BrokerClient
from telp.generator import GeneratorConfig, iter_events
from telp.processor import (
    FilterOp,
    ScaleConfig,
    desired_workers,
    purchase_graph,
    total_lag,
)
from telp.schema import EVENT_SCHEMA
from telp.sink import MetricsSink
from telp.trace import Tracer


def test_burstiness_pauses() -> None:
    off = list(iter_events(GeneratorConfig(events=24, burstiness="off", seed=1)))
    t0 = time.perf_counter()
    on = list(iter_events(GeneratorConfig(events=24, burstiness="high", seed=1)))
    elapsed = time.perf_counter() - t0
    assert len(off) == len(on) == 24
    assert elapsed >= 0.15


def test_purchase_operator_graph() -> None:
    graph = purchase_graph(key_field="region")
    assert graph.names == ["filter_purchase", "map_amount", "key_by"]
    bought = graph.run(
        {
            "event_type": "purchase",
            "region": "us-east",
            "payload": {"amount": 3.5},
        }
    )
    assert bought[0]["_key"] == "us-east"
    assert bought[0]["_amount"] == 3.5
    assert purchase_graph().run({"event_type": "click"}) == []
    assert FilterOp(lambda e: False).apply({"n": 1}) == []


def test_autoscale_plan() -> None:
    cfg = ScaleConfig(min_workers=1, max_workers=4, scale_up_lag=100, scale_down_lag=10)
    assert desired_workers(500, 1, cfg) == 2
    assert desired_workers(5, 3, cfg) == 2
    assert desired_workers(50, 2, cfg) == 2
    assert total_lag({"groups": [{"lag": {"purchases": [10, 20]}}]}) == 30


def test_transactional_sink_rollback(tmp_path: Path) -> None:
    from types import SimpleNamespace

    sink = MetricsSink(tmp_path / "hot.db")
    win = SimpleNamespace(
        window_start=0, window_end=1000, key="us-east", count=1, revenue=9.0
    )
    sink.write(win)
    sink.rollback()
    assert sink.total_revenue() == 0.0
    sink.write(win)
    sink.write_eos("revenue", '{"id": 1}')
    assert sink.total_revenue() == 9.0
    assert sink.load_eos("revenue") == '{"id": 1}'
    sink.close()
    restored = MetricsSink(tmp_path / "hot.db")
    try:
        assert restored.total_revenue() == 9.0
        assert restored.load_eos("revenue") == '{"id": 1}'
    finally:
        restored.close()


def test_tracer_records_span() -> None:
    tr = Tracer()
    with tr.span("publish", topic="purchases"):
        pass
    snap = tr.snapshot()
    assert snap["started"] == 1
    assert snap["by_name"]["publish"] == 1
    assert snap["recent"][0]["name"] == "publish"


@pytest.mark.asyncio
async def test_schema_replicates_to_follower(tmp_path: Path) -> None:
    n1 = BrokerServer(data_dir=tmp_path / "n1", host="127.0.0.1", port=0, node_id="n1")
    await n1.start()
    n2 = BrokerServer(
        data_dir=tmp_path / "n2",
        host="127.0.0.1",
        port=0,
        node_id="n2",
        join=f"127.0.0.1:{n1.port}",
        cluster_timeout_s=0.6,
    )
    await n2.start()
    try:
        await asyncio.sleep(0.35)
        async with BrokerClient("127.0.0.1", n1.port) as client:
            await client.register_schema("purchases-value", EVENT_SCHEMA, topic="purchases")
        await asyncio.sleep(0.15)
        async with BrokerClient("127.0.0.1", n2.port) as follower:
            subjects = await follower.list_subjects()
        names = [s["subject"] for s in subjects["subjects"]]
        assert "purchases-value" in names
    finally:
        await n2.stop()
        await n1.stop()


@pytest.mark.asyncio
async def test_bench_h_skips_without_kafka(tmp_path: Path) -> None:
    from telp.bench.suite import experiment_h

    result = await experiment_h(tmp_path, events=40)
    assert result["telp"]["events"] >= 40
    assert result["telp"]["evt_per_s"] > 0
    if result["kafka"] is None:
        assert result["skipped"]
