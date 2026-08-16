"""Track max event_time minus allowed lateness."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class WatermarkTracker:
    """watermark = max_event_time - allowed_lateness."""

    allowed_lateness_ms: int = 5_000
    max_event_time: int = 0
    initialized: bool = False

    def observe(self, event_time_ms: int) -> int:
        if not self.initialized:
            self.max_event_time = event_time_ms
            self.initialized = True
        elif event_time_ms > self.max_event_time:
            self.max_event_time = event_time_ms
        return self.watermark

    @property
    def watermark(self) -> int:
        if not self.initialized:
            return 0
        return max(0, self.max_event_time - self.allowed_lateness_ms)

    def is_late(self, event_time_ms: int) -> bool:
        """Late if event_time is behind the watermark."""
        return self.initialized and event_time_ms < self.watermark

    def dump(self) -> dict:
        return {
            "allowed_lateness_ms": self.allowed_lateness_ms,
            "max_event_time": self.max_event_time,
            "initialized": self.initialized,
        }

    def restore(self, payload: dict) -> None:
        if not payload:
            return
        self.max_event_time = int(payload.get("max_event_time") or 0)
        self.initialized = bool(payload.get("initialized", False))
        lateness = payload.get("allowed_lateness_ms")
        if lateness is not None:
            self.allowed_lateness_ms = int(lateness)
