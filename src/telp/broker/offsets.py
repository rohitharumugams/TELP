"""Committed consumer offsets on disk."""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path


class OffsetStore:
    """(group, topic, partition) -> next offset to poll."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._data: dict[str, dict[str, dict[str, int]]] = {}
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            self._data = {}
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            self._data = {}
            return
        if isinstance(raw, dict):
            self._data = raw
        else:
            self._data = {}

    def _save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self._data, indent=2, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self.path)

    def commit(self, group: str, topic: str, partition: int, offset: int) -> None:
        """Store the next offset this consumer should poll."""
        if offset < 0:
            raise ValueError("offset must be >= 0")
        with self._lock:
            self._data.setdefault(group, {}).setdefault(topic, {})[str(partition)] = offset
            self._save()

    def get(self, group: str, topic: str, partition: int) -> int:
        with self._lock:
            return int(self._data.get(group, {}).get(topic, {}).get(str(partition), 0))

    def committed_for(self, topic: str, partition: int) -> list[int]:
        """All groups' committed offsets for this partition."""
        key = str(partition)
        with self._lock:
            out: list[int] = []
            for topics in self._data.values():
                parts = topics.get(topic) or {}
                if key in parts:
                    out.append(int(parts[key]))
            return out
