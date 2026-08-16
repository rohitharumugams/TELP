"""Parquet lake + DuckDB."""

from __future__ import annotations

from pathlib import Path

from telp.query import event_counts, peak_hour, revenue_by_region, traffic_by_hour
from telp.sink.parquet import ParquetSink


def test_parquet_roundtrip_and_duckdb(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    sink = ParquetSink(lake, flush_every=10)
    base = 1_700_000_000_000
    for i in range(12):
        sink.append(
            "purchases",
            i % 2,
            {
                "offset": i,
                "key": f"u_{i}",
                "value": {
                    "event_id": f"e{i}",
                    "event_type": "purchase" if i % 3 else "click",
                    "user_id": f"u_{i}",
                    "timestamp": base + i * 1000,
                    "region": "us-east" if i % 2 == 0 else "eu-west",
                    "payload": {"amount": 10.0, "currency": "USD", "store_id": "s1"},
                },
            },
        )
    sink.close()
    assert sink.files_written >= 1
    assert sink.rows_written == 12

    counts = event_counts(lake)
    assert counts["total"] == 12
    assert counts["purchase"] == 8
    rev = revenue_by_region(lake)
    assert {r["region"] for r in rev} == {"us-east", "eu-west"}
    assert abs(sum(r["revenue"] for r in rev) - 80.0) < 0.01
    hours = traffic_by_hour(lake)
    assert hours
    peak = peak_hour(lake)
    assert peak is not None
    assert peak["events"] >= 1
