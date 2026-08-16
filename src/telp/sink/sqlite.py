"""SQLite table for closed-window metrics."""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any, Protocol


class _WindowLike(Protocol):
    window_start: int
    window_end: int
    key: str
    count: int
    revenue: float


class MetricsSink:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS metrics (
                window_start INTEGER NOT NULL,
                window_end INTEGER NOT NULL,
                region TEXT NOT NULL,
                event_count INTEGER NOT NULL,
                revenue REAL NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (window_start, window_end, region)
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS eos_checkpoint (
                group_name TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_metrics_region ON metrics(region, window_start)"
        )
        self._conn.commit()
        self.transactional = True

    def close(self) -> None:
        self._conn.close()

    def write(self, result: _WindowLike) -> None:
        now = int(time.time() * 1000)
        self._conn.execute(
            """
            INSERT INTO metrics(window_start, window_end, region, event_count, revenue, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(window_start, window_end, region) DO UPDATE SET
                event_count=excluded.event_count,
                revenue=excluded.revenue,
                updated_at=excluded.updated_at
            """,
            (
                result.window_start,
                result.window_end,
                result.key,
                result.count,
                result.revenue,
                now,
            ),
        )
        if not self.transactional:
            self._conn.commit()

    def commit(self) -> None:
        self._conn.commit()

    def rollback(self) -> None:
        self._conn.rollback()

    def write_eos(self, group: str, payload: str) -> None:
        """Commit pending metric rows plus the checkpoint JSON."""
        now = int(time.time() * 1000)
        self._conn.execute(
            """
            INSERT INTO eos_checkpoint(group_name, payload, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(group_name) DO UPDATE SET
                payload=excluded.payload,
                updated_at=excluded.updated_at
            """,
            (group, payload, now),
        )
        self._conn.commit()

    def load_eos(self, group: str) -> str | None:
        cur = self._conn.execute(
            "SELECT payload FROM eos_checkpoint WHERE group_name = ?",
            (group,),
        )
        row = cur.fetchone()
        return str(row[0]) if row else None

    def query_recent(self, *, limit: int = 50) -> list[dict[str, Any]]:
        cur = self._conn.execute(
            """
            SELECT window_start, window_end, region, event_count, revenue, updated_at
            FROM metrics
            ORDER BY window_end DESC, region
            LIMIT ?
            """,
            (limit,),
        )
        return [
            {
                "window_start": r[0],
                "window_end": r[1],
                "region": r[2],
                "event_count": r[3],
                "revenue": r[4],
                "updated_at": r[5],
            }
            for r in cur.fetchall()
        ]

    def query_region(self, region: str, *, limit: int = 50) -> list[dict[str, Any]]:
        cur = self._conn.execute(
            """
            SELECT window_start, window_end, region, event_count, revenue, updated_at
            FROM metrics
            WHERE region = ?
            ORDER BY window_end DESC
            LIMIT ?
            """,
            (region, limit),
        )
        return [
            {
                "window_start": r[0],
                "window_end": r[1],
                "region": r[2],
                "event_count": r[3],
                "revenue": r[4],
                "updated_at": r[5],
            }
            for r in cur.fetchall()
        ]

    def total_revenue(self) -> float:
        cur = self._conn.execute("SELECT COALESCE(SUM(revenue), 0) FROM metrics")
        return float(cur.fetchone()[0])
