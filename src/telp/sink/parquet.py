"""Parquet files under date=/hour=/partition=."""

from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _event_row(topic: str, partition: int, rec: dict[str, Any]) -> dict[str, Any]:
    value = rec.get("value") if isinstance(rec.get("value"), dict) else {}
    payload = value.get("payload") if isinstance(value.get("payload"), dict) else {}
    ts = int(value.get("timestamp") or 0)
    arrival = int(value.get("arrival_time") or ts)
    return {
        "topic": topic,
        "partition": int(partition),
        "offset": int(rec.get("offset") or 0),
        "event_id": str(value.get("event_id") or ""),
        "event_type": str(value.get("event_type") or ""),
        "user_id": str(value.get("user_id") or rec.get("key") or ""),
        "session_id": str(value.get("session_id") or ""),
        "event_time": ts,
        "arrival_time": arrival,
        "region": str(value.get("region") or ""),
        "store_id": str(payload.get("store_id") or ""),
        "amount": float(payload.get("amount") or 0.0),
        "currency": str(payload.get("currency") or ""),
        "video_id": str(payload.get("video_id") or ""),
    }


def _hive_dir(root: Path, event_time_ms: int, partition: int) -> Path:
    ts = event_time_ms / 1000 if event_time_ms > 0 else time.time()
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return root / f"date={dt.date().isoformat()}" / f"hour={dt.hour:02d}" / f"partition={partition}"


class ParquetSink:
    """Hold events in memory, flush a file every `flush_every` rows."""

    def __init__(self, root: Path, *, flush_every: int = 100) -> None:
        self.root = root
        self.flush_every = max(1, flush_every)
        self.root.mkdir(parents=True, exist_ok=True)
        self._buf: dict[Path, list[dict[str, Any]]] = {}
        self.rows_written = 0
        self.files_written = 0

    def append(self, topic: str, partition: int, rec: dict[str, Any]) -> None:
        row = _event_row(topic, partition, rec)
        dest = _hive_dir(self.root, row["event_time"], partition)
        self._buf.setdefault(dest, []).append(row)
        pending = sum(len(v) for v in self._buf.values())
        if pending >= self.flush_every:
            self.flush()

    def flush(self) -> int:
        import pyarrow as pa
        import pyarrow.parquet as pq

        flushed = 0
        for dest, rows in list(self._buf.items()):
            if not rows:
                continue
            dest.mkdir(parents=True, exist_ok=True)
            table = pa.Table.from_pylist(rows)
            name = f"part-{os.getpid()}-{time.time_ns()}.parquet"
            path = dest / name
            tmp = path.with_suffix(".tmp")
            pq.write_table(table, tmp, compression="zstd")
            os.replace(tmp, path)
            flushed += len(rows)
            self.files_written += 1
        self._buf.clear()
        self.rows_written += flushed
        return flushed

    def close(self) -> None:
        self.flush()

    def glob(self) -> str:
        return str(self.root / "**" / "*.parquet")
