"""Consumer groups: join, heartbeat, assign partitions."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable

logger = logging.getLogger(__name__)

DEFAULT_SESSION_TIMEOUT_MS = 10_000


@dataclass
class Member:
    member_id: str
    topics: list[str]
    session_timeout_ms: int
    last_heartbeat: float = field(default_factory=time.monotonic)
    joined_at: float = field(default_factory=time.monotonic)


@dataclass
class GroupState:
    name: str
    generation: int = 0
    members: dict[str, Member] = field(default_factory=dict)
    # member_id -> topic -> [partitions]
    assignment: dict[str, dict[str, list[int]]] = field(default_factory=dict)
    rebalance_count: int = 0
    last_rebalance_ms: float = 0.0


def assign_round_robin(
    member_ids: list[str],
    topic_partitions: dict[str, int],
) -> dict[str, dict[str, list[int]]]:
    """Round-robin over sorted member ids."""
    members = sorted(member_ids)
    result: dict[str, dict[str, list[int]]] = {
        m: {topic: [] for topic in topic_partitions} for m in members
    }
    if not members:
        return result
    for topic, n_parts in topic_partitions.items():
        for p in range(n_parts):
            owner = members[p % len(members)]
            result[owner][topic].append(p)
    return result


class GroupCoordinator:
    """In-memory coordinator. Rebalance on join/leave/timeout."""

    def __init__(
        self,
        topic_partition_count: Callable[[str], int],
    ) -> None:
        self._topic_partition_count = topic_partition_count
        self._groups: dict[str, GroupState] = {}

    def list_groups(self) -> list[str]:
        return sorted(self._groups)

    def describe(self, group: str) -> dict:
        g = self._groups.get(group)
        if g is None:
            return {
                "group": group,
                "generation": 0,
                "members": [],
                "assignment": {},
                "rebalance_count": 0,
                "last_rebalance_ms": 0.0,
            }
        return {
            "group": g.name,
            "generation": g.generation,
            "members": [
                {
                    "member_id": m.member_id,
                    "topics": list(m.topics),
                    "session_timeout_ms": m.session_timeout_ms,
                }
                for m in sorted(g.members.values(), key=lambda x: x.member_id)
            ],
            "assignment": {
                mid: {t: list(parts) for t, parts in topics.items()}
                for mid, topics in g.assignment.items()
            },
            "rebalance_count": g.rebalance_count,
            "last_rebalance_ms": g.last_rebalance_ms,
        }

    def join(
        self,
        group: str,
        topics: list[str],
        *,
        member_id: str | None = None,
        session_timeout_ms: int = DEFAULT_SESSION_TIMEOUT_MS,
    ) -> dict:
        if not group:
            raise ValueError("group name required")
        if not topics:
            raise ValueError("at least one topic required")
        if session_timeout_ms < 100:
            raise ValueError("session_timeout_ms must be >= 100")

        # validate topics exist
        topic_parts: dict[str, int] = {}
        for t in topics:
            n = self._topic_partition_count(t)
            if n < 1:
                raise KeyError(f"unknown topic: {t}")
            topic_parts[t] = n

        g = self._groups.setdefault(group, GroupState(name=group))
        mid = member_id or f"member-{uuid.uuid4().hex[:10]}"
        g.members[mid] = Member(
            member_id=mid,
            topics=sorted(set(topics)),
            session_timeout_ms=session_timeout_ms,
        )
        self._rebalance(g)
        assignment = g.assignment.get(mid, {t: [] for t in topics})
        logger.info(
            "group=%s join member=%s generation=%s assignment=%s",
            group,
            mid,
            g.generation,
            assignment,
        )
        return {
            "group": group,
            "member_id": mid,
            "generation": g.generation,
            "assignment": assignment,
            "members": sorted(g.members),
            "rebalance_ms": g.last_rebalance_ms,
        }

    def heartbeat(self, group: str, member_id: str, generation: int) -> dict:
        g = self._groups.get(group)
        if g is None or member_id not in g.members:
            raise KeyError(f"unknown member {member_id} in group {group}")
        member = g.members[member_id]
        member.last_heartbeat = time.monotonic()

        rebalanced = generation != g.generation
        assignment = g.assignment.get(member_id, {})
        return {
            "group": group,
            "member_id": member_id,
            "generation": g.generation,
            "rebalanced": rebalanced,
            "assignment": assignment,
        }

    def leave(self, group: str, member_id: str) -> dict:
        g = self._groups.get(group)
        if g is None or member_id not in g.members:
            return {"group": group, "member_id": member_id, "left": False}
        del g.members[member_id]
        logger.info("group=%s leave member=%s", group, member_id)
        if g.members:
            self._rebalance(g)
        else:
            g.generation += 1
            g.assignment = {}
            g.rebalance_count += 1
            # drop empty group
            del self._groups[group]
            return {
                "group": group,
                "member_id": member_id,
                "left": True,
                "generation": g.generation,
                "empty": True,
            }
        return {
            "group": group,
            "member_id": member_id,
            "left": True,
            "generation": g.generation,
            "empty": False,
            "rebalance_ms": g.last_rebalance_ms,
        }

    def reap_expired(self) -> list[tuple[str, str]]:
        """Drop members past session timeout. Returns [(group, member_id), ...]."""
        removed: list[tuple[str, str]] = []
        now = time.monotonic()
        for group_name, g in list(self._groups.items()):
            expired = [
                mid
                for mid, m in g.members.items()
                if (now - m.last_heartbeat) * 1000 > m.session_timeout_ms
            ]
            for mid in expired:
                del g.members[mid]
                removed.append((group_name, mid))
                logger.warning("group=%s session timeout member=%s", group_name, mid)
            if expired:
                if g.members:
                    self._rebalance(g)
                else:
                    del self._groups[group_name]
        return removed

    def _rebalance(self, g: GroupState) -> None:
        t0 = time.perf_counter()
        # Assign each topic independently to the members that subscribed to it.
        # If nobody shares a topic, each member just gets its own topics.
        all_topics = sorted({t for m in g.members.values() for t in m.topics})
        topic_parts: dict[str, int] = {}
        for t in all_topics:
            topic_parts[t] = self._topic_partition_count(t)

        # members that asked for this topic
        assignment: dict[str, dict[str, list[int]]] = {
            mid: {t: [] for t in all_topics} for mid in g.members
        }
        for topic, n_parts in topic_parts.items():
            eligible = sorted(
                mid for mid, m in g.members.items() if topic in m.topics
            )
            if not eligible:
                continue
            for p in range(n_parts):
                owner = eligible[p % len(eligible)]
                assignment[owner][topic].append(p)

        g.generation += 1
        g.assignment = assignment
        g.rebalance_count += 1
        g.last_rebalance_ms = (time.perf_counter() - t0) * 1000
        logger.info(
            "group=%s rebalanced generation=%s members=%d rebalance_ms=%.3f",
            g.name,
            g.generation,
            len(g.members),
            g.last_rebalance_ms,
        )
