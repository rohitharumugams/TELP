"""HTTP handler for the dashboard page and /api/snapshot."""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Any

from telp.dashboard.page import PAGE
from telp.sink.sqlite import MetricsSink

logger = logging.getLogger(__name__)


class DashboardServer:
    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 8080,
        broker_host: str = "127.0.0.1",
        broker_port: int = 9092,
        sqlite_path: Path = Path("data/hot.db"),
        lake_dir: Path = Path("data/lake/events"),
    ) -> None:
        self.host = host
        self.port = port
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.sqlite_path = sqlite_path
        self.lake_dir = lake_dir
        self._server: asyncio.Server | None = None

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle, host=self.host, port=self.port
        )
        sockets = self._server.sockets or []
        if sockets:
            _, self.port = sockets[0].getsockname()[:2]
        logger.info("dashboard on http://%s:%s", self.host, self.port)

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def snapshot(self) -> dict[str, Any]:
        from telp.client import BrokerClient, BrokerError
        from telp.query import event_counts, revenue_by_region

        out: dict[str, Any] = {
            "broker_ok": False,
            "node_id": None,
            "live": [],
            "topics": [],
            "groups": [],
            "schemas": [],
            "hot": [],
            "hot_total": 0.0,
            "max_lag": 0,
            "backpressure_rejects": 0,
            "metrics_port": None,
            "traces": {"started": 0, "by_name": {}, "recent": []},
            "lake": {"counts": {"total": 0}},
            "lake_revenue": [],
        }
        try:
            async with BrokerClient(self.broker_host, self.broker_port) as client:
                meta = await asyncio.wait_for(client.metadata(), timeout=2.0)
            out["broker_ok"] = True
            out["node_id"] = meta.get("node_id")
            out["live"] = meta.get("live") or []
            out["topics"] = meta.get("topics") or []
            out["groups"] = meta.get("groups") or []
            out["schemas"] = meta.get("schemas") or []
            out["max_lag"] = meta.get("max_lag") or 0
            out["backpressure_rejects"] = meta.get("backpressure_rejects") or 0
            out["metrics_port"] = meta.get("metrics_port")
            out["traces"] = meta.get("traces") or out["traces"]
        except (OSError, BrokerError, TimeoutError, ConnectionError):
            pass

        if self.sqlite_path.exists():
            sink = MetricsSink(self.sqlite_path)
            try:
                out["hot"] = sink.query_recent(limit=20)
                out["hot_total"] = sink.total_revenue()
            finally:
                sink.close()

        try:
            out["lake"] = {"counts": event_counts(self.lake_dir)}
            out["lake_revenue"] = revenue_by_region(self.lake_dir)
        except Exception:
            logger.debug("lake query failed", exc_info=True)
        return out

    def _prometheus(self, snap: dict[str, Any]) -> str:
        from telp.metrics import Registry

        reg = Registry()
        reg.gauge("telp_dashboard_up", "1 if running").set(1)
        reg.gauge("telp_broker_up", "1 if metadata() worked").set(
            1 if snap.get("broker_ok") else 0
        )
        reg.gauge("telp_hot_revenue", "sqlite revenue").set(
            float(snap.get("hot_total") or 0)
        )
        lake = (snap.get("lake") or {}).get("counts") or {}
        reg.gauge("telp_lake_events", "parquet row count").set(
            float(lake.get("total") or 0)
        )
        reg.gauge(
            "telp_dashboard_backpressure_rejects",
            "backpressure_rejects from last metadata",
        ).set(float(snap.get("backpressure_rejects") or 0))
        return reg.render()

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
        except (TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            writer.close()
            return
        line = raw.split(b"\r\n", 1)[0].decode("latin-1", errors="replace")
        parts = line.split(" ")
        method = parts[0] if parts else "GET"
        path = parts[1] if len(parts) > 1 else "/"
        try:
            if method != "GET":
                await self._send(writer, 405, b"text/plain", b"method not allowed")
            elif path in ("/", "/index.html"):
                await self._send(writer, 200, b"text/html; charset=utf-8", PAGE.encode())
            elif path == "/api/snapshot":
                body = json.dumps(await self.snapshot()).encode()
                await self._send(writer, 200, b"application/json", body)
            elif path == "/metrics":
                body = self._prometheus(await self.snapshot()).encode()
                await self._send(
                    writer, 200, b"text/plain; version=0.0.4; charset=utf-8", body
                )
            elif path == "/health":
                await self._send(writer, 200, b"text/plain", b"ok")
            else:
                await self._send(writer, 404, b"text/plain", b"not found")
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def _send(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        content_type: bytes,
        body: bytes,
    ) -> None:
        reason = {200: b"OK", 404: b"Not Found", 405: b"Method Not Allowed"}.get(
            status, b"OK"
        )
        header = (
            b"HTTP/1.1 "
            + str(status).encode()
            + b" "
            + reason
            + b"\r\nContent-Type: "
            + content_type
            + b"\r\nContent-Length: "
            + str(len(body)).encode()
            + b"\r\nConnection: close\r\n\r\n"
        )
        writer.write(header + body)
        await writer.drain()
