"""Scale workers from total group lag."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class ScaleConfig:
    min_workers: int = 1
    max_workers: int = 4
    scale_up_lag: int = 400
    scale_down_lag: int = 40
    interval_s: float = 2.0


def total_lag(meta: dict) -> int:
    lag = 0
    for group in meta.get("groups") or []:
        for parts in (group.get("lag") or {}).values():
            lag += sum(int(x) for x in parts)
    if lag:
        return lag
    for topic in meta.get("topics") or []:
        for hw in topic.get("high_water") or []:
            lag += int(hw)
    return lag


def desired_workers(lag: int, current: int, cfg: ScaleConfig) -> int:
    """Return current +/- 1, clamped to min/max."""
    n = max(cfg.min_workers, min(cfg.max_workers, current))
    if lag >= cfg.scale_up_lag and n < cfg.max_workers:
        return n + 1
    if lag <= cfg.scale_down_lag and n > cfg.min_workers:
        return n - 1
    return n
