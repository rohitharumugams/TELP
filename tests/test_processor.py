"""Windows, watermarks, late policies."""

from __future__ import annotations

from pathlib import Path

from telp.processor.late import LatePolicy
from telp.processor.pipeline import PipelineConfig, RevenuePipeline
from telp.processor.state import WindowStateStore
from telp.processor.watermark import WatermarkTracker
from telp.processor.window import sliding_windows, tumbling_windows


def test_tumbling_windows() -> None:
    wins = tumbling_windows(12_345, 5_000)
    assert len(wins) == 1
    assert wins[0].start == 10_000
    assert wins[0].end == 15_000
    assert wins[0].contains(12_345)
    assert not wins[0].contains(15_000)


def test_sliding_windows() -> None:
    wins = sliding_windows(17, size_ms=10, slide_ms=5)
    assert [(w.start, w.end) for w in wins] == [(10, 20), (15, 25)]
    for w in wins:
        assert w.contains(17)


def test_watermark_and_lateness() -> None:
    wm = WatermarkTracker(allowed_lateness_ms=5_000)
    assert wm.observe(20_000) == 15_000
    assert not wm.is_late(15_000)
    assert wm.is_late(14_999)
    assert wm.observe(21_000) == 16_000


def _purchase(ts: int, region: str, amount: float, event_id: str | None = None) -> dict:
    return {
        "event_id": event_id or f"e_{ts}_{region}_{amount}",
        "event_type": "purchase",
        "user_id": "u_1",
        "timestamp": ts,
        "region": region,
        "payload": {"amount": amount, "currency": "USD", "store_id": "store_1"},
    }


def test_tumbling_revenue_aggregation(tmp_path: Path) -> None:
    store = WindowStateStore(tmp_path / "windows.json")
    pipe = RevenuePipeline(
        store,
        PipelineConfig(
            window_type="tumbling",
            window_ms=10_000,
            allowed_lateness_ms=0,
            late_policy=LatePolicy.DROP,
        ),
    )
    # window [0,10000)
    pipe.process_event(_purchase(1_000, "us-east", 10.0, "a"))
    pipe.process_event(_purchase(2_000, "us-east", 5.5, "b"))
    pipe.process_event(_purchase(3_000, "eu-west", 7.0, "c"))
    # advance watermark past window end via later event
    results = pipe.process_event(_purchase(10_000, "us-east", 1.0, "d"))
    # flush remaining
    results += pipe.flush()

    east = [r for r in results if r.key == "us-east" and r.window_start == 0]
    assert east
    # first window closed with 15.5; the event at 10000 starts new window
    closed_first = [r for r in east if r.window_end == 10_000 and not r.is_update]
    assert closed_first
    assert closed_first[0].count == 2
    assert closed_first[0].revenue == 15.5


def test_late_drop(tmp_path: Path) -> None:
    store = WindowStateStore(tmp_path / "w.json")
    pipe = RevenuePipeline(
        store,
        PipelineConfig(
            window_ms=10_000,
            allowed_lateness_ms=0,
            late_policy=LatePolicy.DROP,
        ),
    )
    pipe.process_event(_purchase(1_000, "us-east", 10.0))
    pipe.process_event(_purchase(10_000, "us-east", 1.0))  # closes [0,10000)
    before = pipe.stats.dropped_late
    pipe.process_event(_purchase(2_000, "us-east", 100.0, "late"))  # late into closed
    assert pipe.stats.dropped_late == before + 1
    st = store.get("us-east", 0, 10_000)
    assert st is not None
    assert st.revenue == 10.0


def test_late_update(tmp_path: Path) -> None:
    store = WindowStateStore(tmp_path / "w.json")
    emitted: list = []
    pipe = RevenuePipeline(
        store,
        PipelineConfig(
            window_ms=10_000,
            allowed_lateness_ms=0,
            late_policy=LatePolicy.UPDATE,
        ),
        on_result=emitted.append,
    )
    pipe.process_event(_purchase(1_000, "us-east", 10.0))
    pipe.process_event(_purchase(10_000, "us-east", 1.0))
    pipe.process_event(_purchase(2_000, "us-east", 5.0, "late"))
    assert pipe.stats.windows_updated == 1
    st = store.get("us-east", 0, 10_000)
    assert st is not None
    assert st.revenue == 15.0
    assert any(r.is_update and r.revenue == 15.0 for r in emitted)


def test_late_side_output(tmp_path: Path) -> None:
    store = WindowStateStore(tmp_path / "w.json")
    pipe = RevenuePipeline(
        store,
        PipelineConfig(
            window_ms=10_000,
            allowed_lateness_ms=0,
            late_policy=LatePolicy.SIDE_OUTPUT,
        ),
    )
    pipe.process_event(_purchase(1_000, "us-east", 10.0))
    pipe.process_event(_purchase(10_000, "us-east", 1.0))
    pipe.process_event(_purchase(2_000, "us-east", 5.0, "late"))
    assert pipe.stats.side_output == 1
    assert len(pipe.side_outputs) == 1
    st = store.get("us-east", 0, 10_000)
    assert st is not None
    assert st.revenue == 10.0


def test_state_persists(tmp_path: Path) -> None:
    path = tmp_path / "w.json"
    store = WindowStateStore(path)
    pipe = RevenuePipeline(store, PipelineConfig(window_ms=10_000, allowed_lateness_ms=0))
    pipe.process_event(_purchase(1_000, "us-east", 10.0))
    store.save()

    store2 = WindowStateStore(path)
    st = store2.get("us-east", 0, 10_000)
    assert st is not None
    assert st.revenue == 10.0
    assert st.count == 1


def test_idempotent_skips_duplicate_event_id(tmp_path: Path) -> None:
    store = WindowStateStore(tmp_path / "w.json")
    pipe = RevenuePipeline(
        store,
        PipelineConfig(window_ms=10_000, allowed_lateness_ms=0, idempotent=True),
    )
    evt = _purchase(1_000, "us-east", 10.0, event_id="same")
    pipe.process_event(evt)
    pipe.process_event(evt)
    assert pipe.stats.purchases == 1
    assert pipe.stats.duplicates_skipped == 1
    st = store.get("us-east", 0, 10_000)
    assert st is not None
    assert st.revenue == 10.0


def test_snapshot_restore_preserves_windows_and_ids(tmp_path: Path) -> None:
    store = WindowStateStore(tmp_path / "w.json")
    pipe = RevenuePipeline(
        store,
        PipelineConfig(window_ms=10_000, allowed_lateness_ms=0),
    )
    pipe.process_event(_purchase(1_000, "us-east", 10.0, event_id="a"))
    snap = pipe.snapshot()

    store2 = WindowStateStore(tmp_path / "w2.json")
    pipe2 = RevenuePipeline(
        store2,
        PipelineConfig(window_ms=10_000, allowed_lateness_ms=0),
    )
    pipe2.restore(snap)
    pipe2.process_event(_purchase(1_000, "us-east", 99.0, event_id="a"))
    assert pipe2.stats.duplicates_skipped == 1
    st = store2.get("us-east", 0, 10_000)
    assert st is not None
    assert st.revenue == 10.0

