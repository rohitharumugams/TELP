"""Purchase windows keyed by region (or store)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from telp.processor.late import LatePolicy
from telp.processor.operators import purchase_graph
from telp.processor.state import WindowResult, WindowStateStore
from telp.processor.watermark import WatermarkTracker
from telp.processor.window import (
    SessionTracker,
    Window,
    sliding_windows,
    tumbling_windows,
)


OnResult = Callable[[WindowResult], None]


@dataclass
class PipelineConfig:
    window_type: str = "tumbling"  # tumbling | sliding | session
    window_ms: int = 5_000
    slide_ms: int = 1_000
    session_gap_ms: int = 30_000
    allowed_lateness_ms: int = 5_000
    late_policy: LatePolicy = LatePolicy.UPDATE
    key_field: str = "region"  # region | store_id
    idempotent: bool = True
    max_processed_ids: int = 100_000


@dataclass
class PipelineStats:
    events_seen: int = 0
    purchases: int = 0
    late_events: int = 0
    dropped_late: int = 0
    side_output: int = 0
    windows_emitted: int = 0
    windows_updated: int = 0
    duplicates_skipped: int = 0


@dataclass
class RevenuePipeline:
    """Filter purchases, key them, window, sum revenue."""

    state: WindowStateStore
    config: PipelineConfig = field(default_factory=PipelineConfig)
    on_result: OnResult | None = None
    stats: PipelineStats = field(default_factory=PipelineStats)

    def __post_init__(self) -> None:
        self.watermarks = WatermarkTracker(
            allowed_lateness_ms=self.config.allowed_lateness_ms
        )
        self._sessions = (
            SessionTracker(self.config.session_gap_ms)
            if self.config.window_type == "session"
            else None
        )
        self.side_outputs: list[dict[str, Any]] = []
        self._processed_ids: set[str] = set()
        self._processed_order: list[str] = []
        self.graph = purchase_graph(key_field=self.config.key_field)

    def process_event(self, event: dict[str, Any]) -> list[WindowResult]:
        event_id = str(event.get("event_id") or "")
        if self.config.idempotent and event_id and event_id in self._processed_ids:
            self.stats.duplicates_skipped += 1
            return []
        self.stats.events_seen += 1
        if event_id:
            self._remember(event_id)

        mapped = self.graph.run(event)
        if not mapped:
            ts = int(event.get("timestamp") or 0)
            if ts:
                self.watermarks.observe(ts)
                return self._close_ready()
            return []

        tagged = mapped[0]
        self.stats.purchases += 1
        event_time = int(tagged.get("timestamp") or 0)
        if not event_time:
            return []

        key = str(tagged.get("_key") or self._extract_key(tagged))
        amount = float(tagged.get("_amount") or 0.0)

        late = self.watermarks.is_late(event_time)
        self.watermarks.observe(event_time)

        results: list[WindowResult] = []
        windows = self._windows_for(key, event_time)

        for win in windows:
            st = self._get_state_for_window(key, win)
            if st.closed:
                if not late and event_time >= win.start:
                    late = True
                handled = self._handle_late(st, amount, tagged)
                if handled is not None:
                    results.append(handled)
                continue

            # session windows may extend end
            if st.window_end != win.end:
                st.window_end = win.end
            st.count += 1
            st.revenue = round(st.revenue + amount, 2)

        results.extend(self._close_ready())
        return results

    def _get_state_for_window(self, key: str, win: Window):
        if self.config.window_type == "session":
            for st in self.state.open_windows():
                if st.key == key and st.window_start == win.start:
                    return st
        return self.state.get_or_create(key, win.start, win.end)

    def _extract_key(self, event: dict[str, Any]) -> str:
        if self.config.key_field == "store_id":
            return str((event.get("payload") or {}).get("store_id") or "unknown")
        return str(event.get("region") or "unknown")

    def _windows_for(self, key: str, event_time: int) -> list[Window]:
        wt = self.config.window_type
        if wt == "tumbling":
            return tumbling_windows(event_time, self.config.window_ms)
        if wt == "sliding":
            return sliding_windows(
                event_time, self.config.window_ms, self.config.slide_ms
            )
        if wt == "session":
            assert self._sessions is not None
            return [self._sessions.assign(key, event_time)]
        raise ValueError(f"unknown window_type: {wt}")

    def _handle_late(
        self,
        st: Any,
        amount: float,
        event: dict[str, Any],
    ) -> WindowResult | None:
        self.stats.late_events += 1
        policy = self.config.late_policy
        if policy == LatePolicy.DROP:
            self.stats.dropped_late += 1
            return None
        if policy == LatePolicy.SIDE_OUTPUT:
            self.stats.side_output += 1
            self.side_outputs.append(
                {
                    "event": event,
                    "window_start": st.window_start,
                    "window_end": st.window_end,
                    "key": st.key,
                }
            )
            return None
        # UPDATE
        st.count += 1
        st.revenue = round(st.revenue + amount, 2)
        result = WindowResult(
            key=st.key,
            window_start=st.window_start,
            window_end=st.window_end,
            count=st.count,
            revenue=st.revenue,
            is_update=True,
            late=True,
        )
        self.stats.windows_updated += 1
        self._emit(result)
        return result

    def _close_ready(self) -> list[WindowResult]:
        wm = self.watermarks.watermark
        results: list[WindowResult] = []

        if self._sessions is not None:
            for key, win in self._sessions.closable(wm):
                st = self.state.get_or_create(key, win.start, win.end)
                if st.closed:
                    continue
                if st.window_end != win.end:
                    st.window_end = win.end
                self.state.mark_closed(st)
                result = WindowResult(
                    key=st.key,
                    window_start=st.window_start,
                    window_end=st.window_end,
                    count=st.count,
                    revenue=st.revenue,
                )
                self.stats.windows_emitted += 1
                self._emit(result)
                results.append(result)

        for st in list(self.state.open_windows()):
            if st.window_end <= wm:
                self.state.mark_closed(st)
                result = WindowResult(
                    key=st.key,
                    window_start=st.window_start,
                    window_end=st.window_end,
                    count=st.count,
                    revenue=st.revenue,
                )
                self.stats.windows_emitted += 1
                self._emit(result)
                results.append(result)
        return results

    def flush(self) -> list[WindowResult]:
        """Close leftover open windows."""
        results: list[WindowResult] = []
        for st in list(self.state.open_windows()):
            self.state.mark_closed(st)
            result = WindowResult(
                key=st.key,
                window_start=st.window_start,
                window_end=st.window_end,
                count=st.count,
                revenue=st.revenue,
            )
            self.stats.windows_emitted += 1
            self._emit(result)
            results.append(result)
        self.state.save()
        return results

    def snapshot(self) -> dict[str, Any]:
        return {
            "windows": self.state.dump(),
            "watermark": self.watermarks.dump(),
            "sessions": self._sessions.dump() if self._sessions is not None else {},
            "processed_ids": list(self._processed_order),
            "stats": {
                "events_seen": self.stats.events_seen,
                "purchases": self.stats.purchases,
                "late_events": self.stats.late_events,
                "dropped_late": self.stats.dropped_late,
                "side_output": self.stats.side_output,
                "windows_emitted": self.stats.windows_emitted,
                "windows_updated": self.stats.windows_updated,
                "duplicates_skipped": self.stats.duplicates_skipped,
            },
        }

    def restore(self, payload: dict[str, Any]) -> None:
        self.state.restore(list(payload.get("windows") or []))
        self.watermarks.restore(dict(payload.get("watermark") or {}))
        if self._sessions is not None:
            self._sessions.restore(dict(payload.get("sessions") or {}))
        ids = [str(x) for x in payload.get("processed_ids") or []]
        self._processed_order = ids[-self.config.max_processed_ids :]
        self._processed_ids = set(self._processed_order)
        stats = payload.get("stats") or {}
        for field_name in (
            "events_seen",
            "purchases",
            "late_events",
            "dropped_late",
            "side_output",
            "windows_emitted",
            "windows_updated",
            "duplicates_skipped",
        ):
            if field_name in stats:
                setattr(self.stats, field_name, int(stats[field_name]))

    def _remember(self, event_id: str) -> None:
        if event_id in self._processed_ids:
            return
        self._processed_ids.add(event_id)
        self._processed_order.append(event_id)
        overflow = len(self._processed_order) - self.config.max_processed_ids
        if overflow > 0:
            for old in self._processed_order[:overflow]:
                self._processed_ids.discard(old)
            self._processed_order = self._processed_order[overflow:]

    def _emit(self, result: WindowResult) -> None:
        if self.on_result:
            self.on_result(result)
