"""Tumbling, sliding, session windows."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Window:
    start: int  # inclusive, event-time ms
    end: int  # exclusive

    def contains(self, event_time_ms: int) -> bool:
        return self.start <= event_time_ms < self.end

    def key(self) -> tuple[int, int]:
        return (self.start, self.end)


def tumbling_windows(event_time_ms: int, size_ms: int) -> list[Window]:
    if size_ms <= 0:
        raise ValueError("size_ms must be > 0")
    start = (event_time_ms // size_ms) * size_ms
    return [Window(start=start, end=start + size_ms)]


def sliding_windows(event_time_ms: int, size_ms: int, slide_ms: int) -> list[Window]:
    if size_ms <= 0 or slide_ms <= 0:
        raise ValueError("size_ms and slide_ms must be > 0")
    if slide_ms > size_ms:
        raise ValueError("slide_ms must be <= size_ms")
    max_start = (event_time_ms // slide_ms) * slide_ms
    starts: list[int] = []
    start = max_start
    while start > event_time_ms - size_ms:
        starts.append(start)
        start -= slide_ms
        if start < 0:
            break
    return [Window(start=s, end=s + size_ms) for s in sorted(set(starts))]


@dataclass
class SessionGap:
    gap_ms: int


class SessionTracker:
    """Sessions per key, closed after `gap_ms` of silence."""

    def __init__(self, gap_ms: int) -> None:
        if gap_ms <= 0:
            raise ValueError("gap_ms must be > 0")
        self.gap_ms = gap_ms
        # key -> (session_start, last_event_time)
        self._open: dict[str, tuple[int, int]] = {}

    def assign(self, key: str, event_time_ms: int) -> Window:
        cur = self._open.get(key)
        if cur is None:
            self._open[key] = (event_time_ms, event_time_ms)
            return Window(start=event_time_ms, end=event_time_ms + self.gap_ms)
        start, last = cur
        if event_time_ms - last > self.gap_ms:
            # new session
            self._open[key] = (event_time_ms, event_time_ms)
            return Window(start=event_time_ms, end=event_time_ms + self.gap_ms)
        # extend
        new_last = max(last, event_time_ms)
        new_start = min(start, event_time_ms)
        self._open[key] = (new_start, new_last)
        return Window(start=new_start, end=new_last + self.gap_ms)

    def closable(self, watermark: int) -> list[tuple[str, Window]]:
        """Sessions that ended at or before the watermark."""
        closed: list[tuple[str, Window]] = []
        for key, (start, last) in list(self._open.items()):
            end = last + self.gap_ms
            if end <= watermark:
                closed.append((key, Window(start=start, end=end)))
                del self._open[key]
        return closed

    def dump(self) -> dict[str, list[int]]:
        return {k: [start, last] for k, (start, last) in self._open.items()}

    def restore(self, payload: dict[str, list[int]]) -> None:
        self._open = {}
        for key, pair in (payload or {}).items():
            if len(pair) >= 2:
                self._open[str(key)] = (int(pair[0]), int(pair[1]))
