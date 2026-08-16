"""Join a group, heartbeat, poll assigned partitions."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Callable

from telp.client import BrokerClient

logger = logging.getLogger(__name__)


class GroupWorker:
    """Only polls partitions the coordinator gave us."""

    def __init__(
        self,
        client: BrokerClient,
        *,
        group: str,
        topics: list[str],
        session_timeout_ms: int = 10_000,
        heartbeat_interval_s: float = 2.0,
        max_records: int = 100,
        commit_every: int = 50,
        from_beginning: bool = False,
        on_record: Callable[[str, int, dict[str, Any]], None] | None = None,
        initial_offsets: dict[tuple[str, int], int] | None = None,
        member_id: str | None = None,
    ) -> None:
        self.client = client
        self.group = group
        self.topics = topics
        self.session_timeout_ms = session_timeout_ms
        self.heartbeat_interval_s = heartbeat_interval_s
        self.max_records = max_records
        self.commit_every = commit_every
        self.from_beginning = from_beginning
        self.on_record = on_record
        self._initial_offsets = dict(initial_offsets or {})
        self._preferred_member_id = member_id

        self.member_id: str | None = None
        self.generation = 0
        self.assignment: dict[str, list[int]] = {}
        self._offsets: dict[tuple[str, int], int] = {}
        self._since_commit: dict[tuple[str, int], int] = {}
        self._stop = asyncio.Event()
        self.records_consumed = 0
        self._initial_assignment = True

    async def start(self) -> None:
        join = await self.client.join_group(
            self.group,
            self.topics,
            member_id=self._preferred_member_id,
            session_timeout_ms=self.session_timeout_ms,
        )
        self.member_id = join["member_id"]
        self.generation = int(join["generation"])
        await self._apply_assignment(join["assignment"])
        logger.info(
            "joined group=%s member=%s generation=%s assignment=%s",
            self.group,
            self.member_id,
            self.generation,
            self.assignment,
        )

    async def stop(self) -> None:
        self._stop.set()
        if self.member_id:
            try:
                await self._flush_commits()
                await self.client.leave_group(self.group, self.member_id)
            except Exception:
                logger.exception("leave_group failed")

    async def run(
        self,
        *,
        limit: int = 0,
        commit: bool = True,
        idle_timeout_s: float = 0.0,
    ) -> int:
        """Loop until stop / limit / idle. Returns records consumed."""
        assert self.member_id is not None
        await self._sync_assignment()
        hb_task = asyncio.create_task(self._heartbeat_loop(), name="heartbeat")
        idle_started: float | None = None
        try:
            while not self._stop.is_set():
                if limit and self.records_consumed >= limit:
                    break
                did_work = await self._poll_once(limit=limit)
                if did_work:
                    idle_started = None
                    continue
                if idle_timeout_s > 0:
                    now = time.monotonic()
                    if idle_started is None:
                        idle_started = now
                    elif now - idle_started >= idle_timeout_s:
                        break
                await asyncio.sleep(0.05)
            if commit:
                await self._flush_commits()
            return self.records_consumed
        finally:
            hb_task.cancel()
            try:
                await hb_task
            except asyncio.CancelledError:
                pass

    async def _sync_assignment(self) -> None:
        assert self.member_id is not None
        resp = await self.client.heartbeat(
            self.group, self.member_id, self.generation
        )
        if resp.get("rebalanced") or int(resp["generation"]) != self.generation:
            logger.info(
                "rebalance detected gen %s -> %s assignment=%s",
                self.generation,
                resp["generation"],
                resp.get("assignment"),
            )
            await self._flush_commits()
            self.generation = int(resp["generation"])
            await self._apply_assignment(resp["assignment"])

    async def _heartbeat_loop(self) -> None:
        try:
            while not self._stop.is_set():
                await asyncio.sleep(self.heartbeat_interval_s)
                await self._sync_assignment()
        except asyncio.CancelledError:
            raise

    async def _apply_assignment(self, assignment: dict[str, list[int]]) -> None:
        self.assignment = {
            topic: list(parts) for topic, parts in assignment.items() if parts
        }
        for topic, parts in self.assignment.items():
            for p in parts:
                key = (topic, p)
                if key in self._offsets:
                    continue
                if key in self._initial_offsets:
                    self._offsets[key] = self._initial_offsets[key]
                elif self.from_beginning and self._initial_assignment:
                    self._offsets[key] = 0
                else:
                    self._offsets[key] = await self.client.fetch_committed(
                        topic, p, group=self.group
                    )
                self._since_commit[key] = 0

        assigned = {(t, p) for t, parts in self.assignment.items() for p in parts}
        for key in list(self._offsets):
            if key not in assigned:
                self._offsets.pop(key, None)
                self._since_commit.pop(key, None)
        self._initial_assignment = False

    async def _poll_once(self, *, limit: int = 0) -> bool:
        did_work = False
        for topic, parts in list(self.assignment.items()):
            for p in parts:
                if limit and self.records_consumed >= limit:
                    return did_work
                key = (topic, p)
                offset = self._offsets.get(key, 0)
                resp = await self.client.poll(
                    topic, p, offset, max_records=self.max_records
                )
                records = resp["records"]
                if not records:
                    continue
                did_work = True
                for rec in records:
                    self.records_consumed += 1
                    self._offsets[key] = rec["offset"] + 1
                    self._since_commit[key] = self._since_commit.get(key, 0) + 1
                    if self.on_record:
                        self.on_record(topic, p, rec)
                    if (
                        self.commit_every > 0
                        and self._since_commit[key] >= self.commit_every
                    ):
                        await self.client.commit(
                            topic, p, self._offsets[key], group=self.group
                        )
                        self._since_commit[key] = 0
                    if limit and self.records_consumed >= limit:
                        break
        return did_work

    async def _flush_commits(self) -> None:
        for (topic, p), offset in list(self._offsets.items()):
            await self.client.commit(topic, p, offset, group=self.group)
            self._since_commit[(topic, p)] = 0

    def current_offsets(self) -> dict[tuple[str, int], int]:
        return dict(self._offsets)
