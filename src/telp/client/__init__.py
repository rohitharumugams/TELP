"""TCP client."""

from __future__ import annotations

import asyncio
from typing import Any

from telp.protocol.codec import read_frame, write_frame


class BrokerError(RuntimeError):
    def __init__(
        self,
        message: str,
        code: str = "error",
        extra: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.extra = extra or {}


class BrokerClient:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9092,
        *,
        backpressure_retries: int = 200,
        backpressure_backoff_s: float = 0.02,
    ) -> None:
        self.host = host
        self.port = port
        self.backpressure_retries = backpressure_retries
        self.backpressure_backoff_s = backpressure_backoff_s
        self.backpressure_waits = 0
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        if self._writer is not None:
            return
        self._reader, self._writer = await asyncio.open_connection(self.host, self.port)

    async def reconnect(self, host: str, port: int) -> None:
        await self.close()
        self.host = host
        self.port = port
        await self.connect()

    async def close(self) -> None:
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
        self._reader = None
        self._writer = None

    async def __aenter__(self) -> BrokerClient:
        await self.connect()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def request(self, message: dict[str, Any]) -> dict[str, Any]:
        async with self._lock:
            await self.connect()
            assert self._reader is not None and self._writer is not None
            try:
                await write_frame(self._writer, message)
                resp = await read_frame(self._reader)
            except (ConnectionError, BrokenPipeError, asyncio.IncompleteReadError) as exc:
                await self.close()
                raise BrokerError(str(exc), code="disconnected") from exc
            if not resp.get("ok", False):
                raise BrokerError(
                    str(resp.get("error", "request failed")),
                    code=str(resp.get("code", "error")),
                    extra=resp,
                )
            return resp

    async def ping(self) -> None:
        await self.request({"op": "ping"})

    async def create_topic(
        self,
        name: str,
        partitions: int = 1,
        replication_factor: int = 1,
    ) -> dict[str, Any]:
        return await self.request(
            {
                "op": "create_topic",
                "name": name,
                "partitions": partitions,
                "replication_factor": replication_factor,
            }
        )

    async def publish(self, topic: str, key: str, value: Any) -> dict[str, Any]:
        attempts = 0
        while True:
            try:
                return await self.request(
                    {"op": "publish", "topic": topic, "key": key, "value": value}
                )
            except BrokerError as exc:
                if exc.code == "not_leader":
                    leader = exc.extra.get("leader") or {}
                    host = leader.get("host")
                    port = leader.get("port")
                    if not host or not port:
                        raise
                    await self.reconnect(str(host), int(port))
                    return await self.request(
                        {"op": "publish", "topic": topic, "key": key, "value": value}
                    )
                if exc.code == "backpressure" and attempts < self.backpressure_retries:
                    attempts += 1
                    self.backpressure_waits += 1
                    delay = self.backpressure_backoff_s * min(attempts, 8)
                    await asyncio.sleep(delay)
                    continue
                raise

    async def poll(
        self,
        topic: str,
        partition: int,
        offset: int,
        max_records: int = 100,
    ) -> dict[str, Any]:
        return await self.request(
            {
                "op": "poll",
                "topic": topic,
                "partition": partition,
                "offset": offset,
                "max_records": max_records,
            }
        )

    async def commit(
        self,
        topic: str,
        partition: int,
        offset: int,
        group: str = "default",
    ) -> dict[str, Any]:
        return await self.request(
            {
                "op": "commit",
                "group": group,
                "topic": topic,
                "partition": partition,
                "offset": offset,
            }
        )

    async def fetch_committed(
        self,
        topic: str,
        partition: int,
        group: str = "default",
    ) -> int:
        resp = await self.request(
            {
                "op": "fetch_committed",
                "group": group,
                "topic": topic,
                "partition": partition,
            }
        )
        return int(resp["offset"])

    async def metadata(self, group: str | None = None) -> dict[str, Any]:
        msg: dict[str, Any] = {"op": "metadata"}
        if group:
            msg["group"] = group
        return await self.request(msg)

    async def join_group(
        self,
        group: str,
        topics: list[str],
        *,
        member_id: str | None = None,
        session_timeout_ms: int = 10_000,
    ) -> dict[str, Any]:
        msg: dict[str, Any] = {
            "op": "join_group",
            "group": group,
            "topics": topics,
            "session_timeout_ms": session_timeout_ms,
        }
        if member_id:
            msg["member_id"] = member_id
        return await self.request(msg)

    async def heartbeat(
        self,
        group: str,
        member_id: str,
        generation: int,
    ) -> dict[str, Any]:
        return await self.request(
            {
                "op": "heartbeat",
                "group": group,
                "member_id": member_id,
                "generation": generation,
            }
        )

    async def leave_group(self, group: str, member_id: str) -> dict[str, Any]:
        return await self.request(
            {"op": "leave_group", "group": group, "member_id": member_id}
        )

    async def describe_group(self, group: str) -> dict[str, Any]:
        return await self.request({"op": "describe_group", "group": group})

    async def register_schema(
        self,
        subject: str,
        schema: dict[str, Any],
        *,
        compatibility: str | None = None,
        topic: str | None = None,
    ) -> dict[str, Any]:
        msg: dict[str, Any] = {
            "op": "register_schema",
            "subject": subject,
            "schema": schema,
        }
        if compatibility:
            msg["compatibility"] = compatibility
        if topic:
            msg["topic"] = topic
        return await self.request(msg)

    async def get_schema(self, subject: str, version: int | str = "latest") -> dict[str, Any]:
        return await self.request(
            {"op": "get_schema", "subject": subject, "version": version}
        )

    async def list_subjects(self) -> dict[str, Any]:
        return await self.request({"op": "list_subjects"})

    async def check_compatibility(self, subject: str, schema: dict[str, Any]) -> dict[str, Any]:
        return await self.request(
            {"op": "check_compatibility", "subject": subject, "schema": schema}
        )

    async def set_compatibility(self, subject: str, compatibility: str) -> dict[str, Any]:
        return await self.request(
            {
                "op": "set_compatibility",
                "subject": subject,
                "compatibility": compatibility,
            }
        )

    async def bind_schema(self, topic: str, subject: str) -> dict[str, Any]:
        return await self.request(
            {"op": "bind_schema", "topic": topic, "subject": subject}
        )
