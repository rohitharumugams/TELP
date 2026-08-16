"""Named spans kept in memory (publish, process, checkpoint)."""

from __future__ import annotations

import time
import uuid
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any


class Tracer:
    """Start/stop a span and stash it on `recent`."""

    def __init__(self, *, max_spans: int = 256) -> None:
        self.max_spans = max_spans
        self.started = 0
        self.by_name: dict[str, int] = {}
        self.recent: deque[dict[str, Any]] = deque(maxlen=max_spans)

    def new_trace_id(self) -> str:
        return uuid.uuid4().hex[:16]

    @contextmanager
    def span(self, name: str, **attrs: Any) -> Iterator[dict[str, Any]]:
        self.started += 1
        self.by_name[name] = self.by_name.get(name, 0) + 1
        rec: dict[str, Any] = {
            "name": name,
            "trace_id": str(attrs.get("trace_id") or self.new_trace_id()),
            "attrs": {k: v for k, v in attrs.items() if k != "trace_id"},
        }
        t0 = time.perf_counter()
        try:
            yield rec
        finally:
            rec["duration_ms"] = round((time.perf_counter() - t0) * 1000, 3)
            self.recent.append(rec)

    def snapshot(self) -> dict[str, Any]:
        return {
            "started": self.started,
            "by_name": dict(self.by_name),
            "recent": list(self.recent)[-20:],
        }
