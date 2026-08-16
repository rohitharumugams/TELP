"""Dump bench results to JSON and markdown."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def _r(value: Any, digits: int = 1) -> Any:
    if isinstance(value, float):
        return round(value, digits)
    return value


def _md_table(headers: list[str], rows: list[list[Any]]) -> str:
    line = "| " + " | ".join(headers) + " |"
    sep = "| " + " | ".join("---" for _ in headers) + " |"
    body = "\n".join("| " + " | ".join(str(c) for c in row) + " |" for row in rows)
    return f"{line}\n{sep}\n{body}"


def render_markdown(results: dict[str, Any]) -> str:
    env = results.get("env") or {}
    parts = [
        "# TELP benchmark results",
        "",
        (
            "Numbers from this machine. Publish is one JSON RPC at a time. "
            "H tries Kafka on 127.0.0.1:9093 and skips if it isn't there."
        ),
        "",
        f"- **Events per experiment:** {results.get('events')}",
        f"- **Python:** {env.get('python')}",
        f"- **Machine:** {env.get('machine')} / {env.get('platform')}",
        f"- **Suite wall time:** {_r(results.get('total_elapsed_s'), 2)}s",
        "",
    ]
    experiments = results.get("experiments") or {}

    if "A" in experiments:
        a = experiments["A"]
        parts += ["## A. Throughput scaling", ""]
        pub_rows = []
        for row in a.get("publish") or []:
            pub_rows.append(
                [
                    row.get("partitions"),
                    row.get("events"),
                    _r(row.get("evt_per_s")),
                    _r((row.get("latency") or {}).get("p50_ms"), 2),
                ]
            )
        if pub_rows:
            parts += [
                "Publish (single producer, RF=1):",
                "",
                _md_table(["partitions", "events", "evt/s", "p50 ms"], pub_rows),
                "",
            ]
        proc_rows = []
        for row in a.get("process") or []:
            proc_rows.append(
                [
                    row.get("workers"),
                    row.get("records"),
                    _r(row.get("evt_per_s")),
                    _r(row.get("elapsed_s"), 3),
                ]
            )
        if proc_rows:
            parts += [
                "Process (4 partitions, checkpointing off):",
                "",
                _md_table(["workers", "records", "evt/s", "elapsed s"], proc_rows),
                "",
                (
                    "One event per publish RPC; the processor batches up to 100 on poll, "
                    "so consume looks faster. Two workers on one broker isn't a speedup at n=1000."
                ),
                "",
            ]

    if "B" in experiments:
        b = experiments["B"]
        lat = ((b.get("publish") or {}).get("latency")) or {}
        parts += [
            "## B. Publish latency",
            "",
            _md_table(
                ["count", "p50 ms", "p95 ms", "p99 ms", "max ms", "evt/s"],
                [
                    [
                        lat.get("count"),
                        _r(lat.get("p50_ms"), 2),
                        _r(lat.get("p95_ms"), 2),
                        _r(lat.get("p99_ms"), 2),
                        _r(lat.get("max_ms"), 2),
                        _r((b.get("publish") or {}).get("evt_per_s")),
                    ]
                ],
            ),
            "",
            "Encode, append, ack.",
            "",
        ]

    if "C" in experiments:
        c = experiments["C"]
        parts += [
            "## C. Consumer lag vs producer burst",
            "",
            "Write everything first, then one processor drains.",
            "",
            _md_table(
                ["produced", "max lag", "time to lag=0 (ms)", "process evt/s"],
                [
                    [
                        (c.get("publish") or {}).get("events"),
                        c.get("max_lag"),
                        _r(c.get("time_to_zero_ms")),
                        _r((c.get("process") or {}).get("evt_per_s")),
                    ]
                ],
            ),
            "",
        ]

    if "D" in experiments:
        d = experiments["D"]
        parts += [
            "## D. Leader failover",
            "",
            "RF=3 cluster, kill n1, publish via n2 after membership timeout.",
            "",
            _md_table(
                ["pre-failover events", "new leader", "first publish ms", "ok"],
                [
                    [
                        d.get("pre_failover_events"),
                        d.get("new_leader"),
                        _r(d.get("first_publish_ms")),
                        d.get("ok"),
                    ]
                ],
            ),
            "",
            (
                "Unacked records on the dead leader can disappear. This is time-to-redirect, not zero-loss."
            ),
            "",
        ]

    if "E" in experiments:
        e = experiments["E"]
        rows = []
        for row in e.get("rows") or []:
            proc = row.get("process") or {}
            rows.append(
                [
                    row.get("late_fraction"),
                    proc.get("late_events"),
                    proc.get("windows_updated"),
                    proc.get("dropped_late"),
                    _r(proc.get("elapsed_s"), 2),
                    _r(proc.get("total_revenue"), 2),
                ]
            )
        parts += [
            "## E. Late events",
            "",
            "Tumbling 5s windows, 2s allowed lateness, UPDATE policy.",
            "",
            _md_table(
                ["late %", "late events", "windows updated", "dropped", "elapsed s", "revenue"],
                rows,
            ),
            "",
            (
                "UPDATE only touches windows that are still open. At this size the extra late events "
                "barely move elapsed time."
            ),
            "",
        ]

    if "F" in experiments:
        f = experiments["F"]
        rows = []
        for row in f.get("intervals") or []:
            rows.append(
                [
                    row.get("checkpoint_every"),
                    row.get("checkpoints"),
                    _r(row.get("elapsed_s"), 2),
                    _r(row.get("evt_per_s")),
                ]
            )
        crash = f.get("crash_restore") or {}
        parts += [
            "## F. Checkpoint interval + crash restore",
            "",
            (
                "`checkpoint_every=0` is the no-snapshot baseline."
            ),
            "",
            _md_table(
                ["every N records", "checkpoints", "elapsed s", "evt/s"],
                rows,
            ),
            "",
            "Crash then restore:",
            "",
            _md_table(
                ["events", "crash after", "restore ms", "purchases", "duplicates skipped"],
                [
                    [
                        crash.get("events"),
                        crash.get("crash_after"),
                        _r(crash.get("restore_ms"), 2),
                        crash.get("purchases"),
                        crash.get("duplicates_skipped"),
                    ]
                ],
            ),
            "",
            (
                "Revenue after restore should match a clean run. Uncheckpointed records replay; "
                "already-seen event_ids are skipped."
            ),
            "",
        ]

    if "G" in experiments:
        g = experiments["G"]
        off = g.get("off") or {}
        on = g.get("on") or {}
        parts += [
            "## G. Backpressure on/off",
            "",
            (
                "Slow consumer (1 record, 8ms sleep). Off = dump the burst. "
                "On = publish blocks once unconsumed records hit max_lag."
            ),
            "",
            _md_table(
                ["mode", "max_lag", "produce s", "produce evt/s", "waits", "rejects"],
                [
                    [
                        "off",
                        off.get("max_lag"),
                        _r(off.get("produce_s"), 3),
                        _r(off.get("produce_evt_per_s")),
                        off.get("backpressure_waits"),
                        off.get("rejects"),
                    ],
                    [
                        "on",
                        on.get("max_lag"),
                        _r(on.get("produce_s"), 3),
                        _r(on.get("produce_evt_per_s")),
                        on.get("backpressure_waits"),
                        on.get("rejects"),
                    ],
                ],
            ),
            "",
            (
                "Each publish already waits for an ack. max_lag is on top of that: it caps unconsumed records."
            ),
            "",
        ]

    if "H" in experiments:
        h = experiments["H"]
        sf = h.get("telp") or {}
        kf = h.get("kafka") or {}
        parts += [
            "## H. Kafka comparison",
            "",
            (
                "Same N publishes. Needs kafka-python and a broker on 127.0.0.1:9093."
            ),
            "",
            _md_table(
                ["system", "events", "elapsed s", "evt/s", "note"],
                [
                    [
                        "telp",
                        sf.get("events"),
                        _r(sf.get("elapsed_s"), 3),
                        _r(sf.get("evt_per_s")),
                        "",
                    ],
                    [
                        "kafka",
                        (kf or {}).get("events") or "—",
                        _r((kf or {}).get("elapsed_s"), 3) if kf else "—",
                        _r((kf or {}).get("evt_per_s")) if kf else "—",
                        h.get("skipped") or "ok",
                    ],
                ],
            ),
            "",
        ]

    parts += [
        "## How to reproduce",
        "",
        "```bash",
        "telp bench --events 1000 --out results",
        "```",
        "",
        "Also writes `latest.json`.",
        "",
    ]
    return "\n".join(parts) + "\n"


def write_report(out_dir: Path, results: dict[str, Any]) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "latest.json").write_text(json.dumps(results, indent=2, default=str) + "\n")
    (out_dir / "BENCHMARK.md").write_text(render_markdown(results))
