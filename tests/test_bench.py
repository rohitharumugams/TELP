"""Bench helpers and a short suite run."""

from __future__ import annotations

import random
from collections import Counter
from pathlib import Path

import pytest

from telp.bench.stats import percentile, summarize
from telp.bench.suite import run_suite
from telp.generator import GeneratorConfig, iter_events, make_event


def test_percentile_interpolation() -> None:
    samples = [1.0, 2.0, 3.0, 4.0]
    assert percentile(samples, 0) == 1.0
    assert percentile(samples, 100) == 4.0
    assert percentile(samples, 50) == 2.5
    summary = summarize(samples)
    assert summary["count"] == 4
    assert summary["min_ms"] == 1.0
    assert summary["max_ms"] == 4.0


def test_zipf_workload_skews_users() -> None:
    rng = random.Random(1)
    ids = [
        make_event(rng, purchase_ratio=1.0, users=200, stores=10, workload="zipf", zipf_s=1.2)[
            "user_id"
        ]
        for _ in range(400)
    ]
    counts = Counter(ids)
    hot = counts.get("u_1", 0) + counts.get("u_2", 0)
    tail = counts.get("u_150", 0) + counts.get("u_180", 0)
    assert hot > tail
    uniform = Counter(
        make_event(random.Random(1), purchase_ratio=1.0, users=200, stores=10, workload="uniform")[
            "user_id"
        ]
        for _ in range(400)
    )
    assert uniform.get("u_1", 0) < counts.get("u_1", 0)


def test_iter_events_zipf_count() -> None:
    events = list(iter_events(GeneratorConfig(events=25, workload="zipf", seed=0)))
    assert len(events) == 25
    assert all("user_id" in e for e in events)


@pytest.mark.asyncio
async def test_bench_subset_writes_report(tmp_path: Path) -> None:
    out = tmp_path / "results"
    results = await run_suite(out, events=40, experiments=["B", "D"])
    assert (out / "BENCHMARK.md").exists()
    assert (out / "latest.json").exists()
    b = results["experiments"]["B"]
    assert b["publish"]["events"] == 40
    assert b["publish"]["latency"]["count"] == 40
    d = results["experiments"]["D"]
    assert d["ok"] is True
    assert d["first_publish_ms"] is not None
    assert d["first_publish_ms"] < 4000
