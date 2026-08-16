"""Percentiles for latency samples."""

from __future__ import annotations

import math
import statistics


def percentile(samples: list[float], p: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    if len(ordered) == 1:
        return ordered[0]
    k = (len(ordered) - 1) * (p / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return ordered[int(k)]
    return ordered[lo] * (hi - k) + ordered[hi] * (k - lo)


def summarize(samples: list[float]) -> dict:
    n = len(samples)
    return {
        "count": n,
        "p50_ms": percentile(samples, 50),
        "p95_ms": percentile(samples, 95),
        "p99_ms": percentile(samples, 99),
        "avg_ms": statistics.fmean(samples) if n else 0.0,
        "max_ms": max(samples) if n else 0.0,
        "min_ms": min(samples) if n else 0.0,
    }
