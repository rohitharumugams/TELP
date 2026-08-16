"""Dashboard HTTP."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from telp.dashboard import DashboardServer


@pytest.mark.asyncio
async def test_dashboard_pages(tmp_path: Path) -> None:
    server = DashboardServer(
        host="127.0.0.1",
        port=0,
        sqlite_path=tmp_path / "missing.db",
        lake_dir=tmp_path / "lake",
    )
    await server.start()
    try:
        import asyncio

        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        writer.write(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        await writer.drain()
        raw = await reader.read()
        writer.close()
        assert b"200 OK" in raw
        assert b"TELP" in raw
        assert b"Traces" in raw

        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        writer.write(b"GET /api/snapshot HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        await writer.drain()
        raw = await reader.read()
        writer.close()
        body = raw.split(b"\r\n\r\n", 1)[1]
        snap = json.loads(body)
        assert snap["broker_ok"] is False
        assert snap["hot_total"] == 0.0
        assert snap["traces"]["started"] == 0
        assert snap["lake"]["counts"]["total"] == 0

        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        writer.write(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        await writer.drain()
        raw = await reader.read()
        writer.close()
        assert b"200 OK" in raw
        assert b"telp_dashboard_up 1.0" in raw
    finally:
        await server.stop()
