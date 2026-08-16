"""Synthetic events (mostly purchases)."""

from __future__ import annotations

import random
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass

EVENT_TYPES = ("purchase", "page_view", "login", "click", "search", "video_view")
REGIONS = ("us-east", "us-west", "eu-west", "ap-south")
CURRENCIES = ("USD", "EUR", "GBP")


@dataclass
class GeneratorConfig:
    events: int = 1000
    rate: float = 0.0  # 0 = as fast as possible; else events/sec
    partitions: int = 4
    users: int = 1000
    stores: int = 50
    purchase_ratio: float = 0.7
    seed: int | None = 42
    late_events: float = 0.0  # fraction 0..1
    late_ms: int = 15_000  # how far back late event_times go
    duplicate_events: float = 0.0  # fraction of extras that replay a prior event_id
    workload: str = "uniform"  # uniform | zipf
    zipf_s: float = 1.2
    burstiness: str = "off"  # off | low | high


def _amount(rng: random.Random) -> float:
    return round(rng.lognormvariate(2.5, 0.6), 2)


def _pick_user(rng: random.Random, users: int, workload: str, zipf_s: float) -> str:
    if workload == "zipf":
        # Zipf-ish: small ranks (u_1, u_2, ...) show up more.
        rank = int(rng.paretovariate(max(zipf_s, 1.01)))
        rank = min(users, max(1, rank))
        return f"u_{rank}"
    return f"u_{rng.randint(1, users)}"


def make_event(
    rng: random.Random,
    *,
    purchase_ratio: float,
    users: int,
    stores: int,
    late_events: float = 0.0,
    late_ms: int = 15_000,
    workload: str = "uniform",
    zipf_s: float = 1.2,
) -> dict:
    arrival_ms = int(time.time() * 1000)
    event_time = arrival_ms
    if late_events > 0 and rng.random() < late_events:
        event_time = arrival_ms - rng.randint(late_ms // 5, late_ms)

    user_id = _pick_user(rng, users, workload, zipf_s)
    is_purchase = rng.random() < purchase_ratio
    event_type = "purchase" if is_purchase else rng.choice(EVENT_TYPES[1:])
    event: dict = {
        "event_id": f"evt_{uuid.uuid4().hex[:12]}",
        "event_type": event_type,
        "user_id": user_id,
        "session_id": f"s_{rng.randint(1, users * 3)}",
        "timestamp": event_time,
        "arrival_time": arrival_ms,
        "region": rng.choice(REGIONS),
        "payload": {},
    }
    if event_type == "purchase":
        event["payload"] = {
            "store_id": f"store_{rng.randint(1, stores)}",
            "amount": _amount(rng),
            "currency": rng.choice(CURRENCIES),
            "items": rng.randint(1, 5),
        }
    elif event_type == "video_view":
        event["payload"] = {
            "video_id": f"v_{rng.randint(1, 500)}",
            "duration_ms": rng.randint(1000, 600_000),
        }
    elif event_type == "search":
        event["payload"] = {"query": rng.choice(["shoes", "laptop", "coffee", "books", "phone"])}
    elif event_type == "click":
        event["payload"] = {"target": rng.choice(["buy", "cart", "wishlist", "nav"])}
    return event


def _burst_profile(kind: str) -> tuple[int, float]:
    """How many events in a burst, and how long to sleep after it."""
    k = (kind or "off").lower()
    if k == "low":
        return 32, 0.02
    if k == "high":
        return 8, 0.08
    return 0, 0.0


def iter_events(config: GeneratorConfig) -> Iterator[dict]:
    rng = random.Random(config.seed)
    interval = (1.0 / config.rate) if config.rate and config.rate > 0 else 0.0
    next_t = time.perf_counter()
    recent: list[dict] = []
    produced = 0
    burst_n, burst_pause = _burst_profile(config.burstiness)
    since_burst = 0
    while produced < config.events:
        # maybe replay a recent event_id
        if (
            config.duplicate_events > 0
            and recent
            and rng.random() < config.duplicate_events
        ):
            dup = dict(recent[rng.randint(0, len(recent) - 1)])
            dup["arrival_time"] = int(time.time() * 1000)
            yield dup
            produced += 1
        else:
            event = make_event(
                rng,
                purchase_ratio=config.purchase_ratio,
                users=config.users,
                stores=config.stores,
                late_events=config.late_events,
                late_ms=config.late_ms,
                workload=config.workload,
                zipf_s=config.zipf_s,
            )
            recent.append(event)
            if len(recent) > 64:
                recent.pop(0)
            yield event
            produced += 1

        since_burst += 1
        if burst_n and since_burst >= burst_n:
            time.sleep(burst_pause)
            since_burst = 0

        if interval > 0:
            next_t += interval
            sleep_for = next_t - time.perf_counter()
            if sleep_for > 0:
                time.sleep(sleep_for)
