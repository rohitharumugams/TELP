"""Prometheus text + scrape server."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from telp.broker.server import BrokerServer
from telp.client import BrokerClient
from telp.metrics import Histogram, Registry
from telp.metrics.http import MetricsHttpServer


def test_counter_and_gauge_exposition() -> None:
    reg = Registry()
    c = reg.counter("telp_events_ingested_total", "Events", ["topic"])
    c.inc(3, topic="purchases")
    g = reg.gauge("telp_up", "up")
    g.set(1)
    text = reg.render()
    assert "# TYPE telp_events_ingested_total counter" in text
    assert 'telp_events_ingested_total{topic="purchases"} 3.0' in text
    assert "telp_up 1.0" in text


def test_histogram_buckets_are_cumulative() -> None:
    h = Histogram("x_seconds", "latency")
    h.observe(0.002)
    h.observe(0.02)
    text = "\n".join(h.render_lines())
    assert 'x_seconds_bucket{le="0.001"} 0' in text
    assert 'x_seconds_bucket{le="0.005"} 1' in text
    assert 'x_seconds_bucket{le="+Inf"} 2' in text
    assert "x_seconds_count 2" in text


@pytest.mark.asyncio
async def test_broker_ingest_and_lag_metrics(tmp_path: Path) -> None:
    server = BrokerServer(data_dir=tmp_path / "broker", host="127.0.0.1", port=0)
    await server.start()
    try:
        async with BrokerClient("127.0.0.1", server.port) as client:
            await client.create_topic("purchases", partitions=1)
            await client.publish("purchases", "u_1", {"n": 1})
            await client.publish("purchases", "u_1", {"n": 2})
        text = server.metrics.render()
        assert 'telp_events_ingested_total{topic="purchases"} 2.0' in text
        assert 'telp_partition_high_water{topic="purchases",partition="0"} 2.0' in text
        assert 'telp_queue_depth{topic="purchases",partition="0"} 2.0' in text
        assert "telp_up 1.0" in text
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_metrics_http_scrape(tmp_path: Path) -> None:
    server = BrokerServer(
        data_dir=tmp_path / "broker",
        host="127.0.0.1",
        port=0,
        metrics_port=0,
    )
    await server.start()
    try:
        assert server.metrics_port and server.metrics_port > 0
        async with BrokerClient("127.0.0.1", server.port) as client:
            await client.create_topic("purchases", partitions=1)
            await client.publish("purchases", "u_1", {"n": 1})
        reader, writer = await asyncio.open_connection("127.0.0.1", server.metrics_port)
        writer.write(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        await writer.drain()
        raw = await reader.read()
        writer.close()
        body = raw.split(b"\r\n\r\n", 1)[1].decode()
        assert "telp_events_ingested_total" in body
        assert "text/plain" in raw.split(b"\r\n\r\n", 1)[0].decode()
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_metrics_http_server_health() -> None:
    reg = Registry()
    reg.gauge("telp_up", "up").set(1)
    http = MetricsHttpServer(reg, host="127.0.0.1", port=0)
    await http.start()
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", http.port)
        writer.write(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        await writer.drain()
        raw = await reader.read()
        writer.close()
        assert b"200 OK" in raw
        assert b"ok" in raw
    finally:
        await http.stop()
