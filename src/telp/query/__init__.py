"""DuckDB over the Parquet files."""

from __future__ import annotations

from pathlib import Path
from typing import Any


def _connect(lake: Path):
    import duckdb

    glob = str(Path(lake) / "**" / "*.parquet")
    con = duckdb.connect(database=":memory:")
    try:
        con.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet('{glob}')")
    except Exception:
        con.execute(
            """
            CREATE VIEW events AS SELECT
              CAST(NULL AS VARCHAR) AS topic,
              CAST(NULL AS INTEGER) AS partition,
              CAST(NULL AS BIGINT) AS offset,
              CAST(NULL AS VARCHAR) AS event_id,
              CAST(NULL AS VARCHAR) AS event_type,
              CAST(NULL AS VARCHAR) AS user_id,
              CAST(NULL AS VARCHAR) AS session_id,
              CAST(NULL AS BIGINT) AS event_time,
              CAST(NULL AS BIGINT) AS arrival_time,
              CAST(NULL AS VARCHAR) AS region,
              CAST(NULL AS VARCHAR) AS store_id,
              CAST(NULL AS DOUBLE) AS amount,
              CAST(NULL AS VARCHAR) AS currency,
              CAST(NULL AS VARCHAR) AS video_id
            WHERE 1=0
            """
        )
    return con


def revenue_by_region(lake: Path) -> list[dict[str, Any]]:
    con = _connect(lake)
    try:
        rows = con.execute(
            """
            SELECT region, COUNT(*) AS purchases, ROUND(SUM(amount), 2) AS revenue
            FROM events
            WHERE event_type = 'purchase'
            GROUP BY region
            ORDER BY revenue DESC
            """
        ).fetchall()
    finally:
        con.close()
    return [{"region": r[0], "purchases": int(r[1]), "revenue": float(r[2] or 0)} for r in rows]


def traffic_by_hour(lake: Path) -> list[dict[str, Any]]:
    con = _connect(lake)
    try:
        rows = con.execute(
            """
            SELECT
              strftime(epoch_ms(event_time), '%Y-%m-%d') AS date,
              strftime(epoch_ms(event_time), '%H') AS hour,
              COUNT(*) AS events,
              COUNT(*) FILTER (WHERE event_type = 'purchase') AS purchases,
              ROUND(COALESCE(SUM(amount) FILTER (WHERE event_type = 'purchase'), 0), 2) AS revenue
            FROM events
            GROUP BY 1, 2
            ORDER BY 1, 2
            """
        ).fetchall()
    finally:
        con.close()
    return [
        {
            "date": str(r[0]),
            "hour": str(r[1]),
            "events": int(r[2]),
            "purchases": int(r[3]),
            "revenue": float(r[4] or 0),
        }
        for r in rows
    ]


def peak_hour(lake: Path) -> dict[str, Any] | None:
    hours = traffic_by_hour(lake)
    if not hours:
        return None
    return max(hours, key=lambda r: r["events"])


def video_views(lake: Path, *, limit: int = 20) -> list[dict[str, Any]]:
    con = _connect(lake)
    try:
        rows = con.execute(
            """
            SELECT video_id, COUNT(DISTINCT user_id) AS users, COUNT(*) AS views
            FROM events
            WHERE event_type = 'video_view' AND video_id <> ''
            GROUP BY 1
            ORDER BY views DESC
            LIMIT ?
            """,
            [limit],
        ).fetchall()
    finally:
        con.close()
    return [{"video_id": r[0], "users": int(r[1]), "views": int(r[2])} for r in rows]


def event_counts(lake: Path) -> dict[str, int]:
    con = _connect(lake)
    try:
        rows = con.execute(
            """
            SELECT event_type, COUNT(*) FROM events GROUP BY 1 ORDER BY 2 DESC
            """
        ).fetchall()
        total = con.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    finally:
        con.close()
    return {"total": int(total or 0), **{str(r[0]): int(r[1]) for r in rows}}


def sql(lake: Path, query: str) -> list[dict[str, Any]]:
    con = _connect(lake)
    try:
        result = con.execute(query)
        cols = [d[0] for d in result.description]
        return [dict(zip(cols, row, strict=False)) for row in result.fetchall()]
    finally:
        con.close()
