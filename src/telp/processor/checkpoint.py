"""Checkpoint files: offsets, windows, watermark, seen event_ids."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class Checkpoint:
    id: int
    group: str
    topic: str
    offsets: dict[str, dict[str, int]]  # topic -> partition(str) -> next offset
    windows: list[dict[str, Any]]
    watermark: dict[str, Any]
    sessions: dict[str, list[int]]
    processed_ids: list[str]
    stats: dict[str, Any] = field(default_factory=dict)

    def offset_map(self) -> dict[tuple[str, int], int]:
        out: dict[tuple[str, int], int] = {}
        for topic, parts in self.offsets.items():
            for p, off in parts.items():
                out[(topic, int(p))] = int(off)
        return out

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "group": self.group,
            "topic": self.topic,
            "offsets": self.offsets,
            "windows": self.windows,
            "watermark": self.watermark,
            "sessions": self.sessions,
            "processed_ids": self.processed_ids,
            "stats": self.stats,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Checkpoint:
        return cls(
            id=int(raw["id"]),
            group=str(raw["group"]),
            topic=str(raw["topic"]),
            offsets=raw.get("offsets") or {},
            windows=list(raw.get("windows") or []),
            watermark=dict(raw.get("watermark") or {}),
            sessions={k: list(v) for k, v in (raw.get("sessions") or {}).items()},
            processed_ids=list(raw.get("processed_ids") or []),
            stats=dict(raw.get("stats") or {}),
        )


class CheckpointStore:
    """checkpoint_NNNNN.json plus a LATEST pointer."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.mkdir(parents=True, exist_ok=True)
        self._next_id = 1
        latest = self.load_latest()
        if latest is not None:
            self._next_id = latest.id + 1

    @property
    def latest_path(self) -> Path:
        return self.path / "LATEST"

    def _checkpoint_path(self, cid: int) -> Path:
        return self.path / f"checkpoint_{cid:05d}.json"

    def load_latest(self) -> Checkpoint | None:
        if self.latest_path.exists():
            try:
                cid = int(self.latest_path.read_text(encoding="utf-8").strip())
            except (OSError, ValueError):
                cid = None
            if cid is not None:
                path = self._checkpoint_path(cid)
                if path.exists():
                    return self._read(path)
        files = sorted(self.path.glob("checkpoint_*.json"))
        if not files:
            return None
        return self._read(files[-1])

    def write(self, checkpoint: Checkpoint) -> Checkpoint:
        checkpoint.id = self._next_id
        self._next_id += 1
        path = self._checkpoint_path(checkpoint.id)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(checkpoint.to_dict(), indent=2, sort_keys=True),
            encoding="utf-8",
        )
        os.replace(tmp, path)
        latest_tmp = self.latest_path.with_suffix(".tmp")
        latest_tmp.write_text(str(checkpoint.id), encoding="utf-8")
        os.replace(latest_tmp, self.latest_path)
        return checkpoint

    def _read(self, path: Path) -> Checkpoint:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return Checkpoint.from_dict(raw)
