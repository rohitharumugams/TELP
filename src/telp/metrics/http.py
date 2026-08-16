"""GET /metrics in Prometheus text format."""

from __future__ import annotations

import asyncio
import logging

from telp.metrics import Registry

logger = logging.getLogger(__name__)


class MetricsHttpServer:
    def __init__(
        self,
        registry: Registry,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
    ) -> None:
        self.registry = registry
        self.host = host
        self.port = port
        self._server: asyncio.Server | None = None

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, host=self.host, port=self.port)
        sockets = self._server.sockets or []
        if sockets:
            bound = sockets[0].getsockname()
            self.host = bound[0]
            self.port = int(bound[1])
        logger.info("metrics on http://%s:%s/metrics", self.host, self.port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
        except (TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            writer.close()
            return
        line = raw.split(b"\r\n", 1)[0].decode("latin-1", errors="replace")
        parts = line.split(" ")
        method = parts[0] if parts else "GET"
        path = (parts[1] if len(parts) > 1 else "/").split("?", 1)[0]
        try:
            if method != "GET":
                await _send(writer, 405, b"text/plain", b"method not allowed")
            elif path in ("/metrics", "/"):
                body = self.registry.render().encode("utf-8")
                await _send(writer, 200, b"text/plain; version=0.0.4; charset=utf-8", body)
            elif path == "/health":
                await _send(writer, 200, b"text/plain", b"ok")
            else:
                await _send(writer, 404, b"text/plain", b"not found")
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:  # noqa: BLE001, S110
                pass


async def _send(
    writer: asyncio.StreamWriter,
    status: int,
    content_type: bytes,
    body: bytes,
) -> None:
    reason = {200: b"OK", 404: b"Not Found", 405: b"Method Not Allowed"}.get(status, b"OK")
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
