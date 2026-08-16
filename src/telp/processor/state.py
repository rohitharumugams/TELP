"""Keyed window aggregates on disk (JSON)."""

from __future__ import annotations

import json
import os
import threading
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterator


@dataclass
class AggState:
    key: str
    window_start: int
    window_end: int
    count: int = 0
    revenue: float = 0.0
    closed: bool = False

    def state_key(self) -> str:
        return f"{self.key}|{self.window_start}|{self.window_end}"


@dataclass(frozen=True)
class WindowResult:
    key: str
    window_start: int
    window_end: int
    count: int
    revenue: float
    is_update: bool = False
    late: bool = False


class WindowStateStore:
    """One JSON file of open windows."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._states: dict[str, AggState] = {}
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        for item in raw.get("windows", []):
            st = AggState(
                key=str(item["key"]),
                window_start=int(item["window_start"]),
                window_end=int(item["window_end"]),
                count=int(item.get("count", 0)),
                revenue=float(item.get("revenue", 0.0)),
                closed=bool(item.get("closed", False)),
            )
            self._states[st.state_key()] = st

    def save(self) -> None:
        with self._lock:
            payload = {
                "windows": [asdict(s) for s in self._states.values()],
            }
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
            os.replace(tmp, self.path)

    def get_or_create(self, key: str, window_start: int, window_end: int) -> AggState:
        sk = f"{key}|{window_start}|{window_end}"
        with self._lock:
            st = self._states.get(sk)
            if st is None:
                st = AggState(key=key, window_start=window_start, window_end=window_end)
                self._states[sk] = st
            return st

    def get(self, key: str, window_start: int, window_end: int) -> AggState | None:
        sk = f"{key}|{window_start}|{window_end}"
        with self._lock:
            return self._states.get(sk)

    def mark_closed(self, st: AggState) -> None:
        with self._lock:
            st.closed = True

    def open_windows(self) -> Iterator[AggState]:
        with self._lock:
            for st in list(self._states.values()):
                if not st.closed:
                    yield st

    def all_windows(self) -> list[AggState]:
        with self._lock:
            return list(self._states.values())

    def dump(self) -> list[dict]:
        with self._lock:
            return [asdict(s) for s in self._states.values()]

    def restore(self, windows: list[dict]) -> None:
        with self._lock:
            self._states = {}
            for item in windows:
                st = AggState(
                    key=str(item["key"]),
                    window_start=int(item["window_start"]),
                    window_end=int(item["window_end"]),
                    count=int(item.get("count", 0)),
                    revenue=float(item.get("revenue", 0.0)),
                    closed=bool(item.get("closed", False)),
                )
                self._states[st.state_key()] = st
