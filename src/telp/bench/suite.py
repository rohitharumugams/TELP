"""Experiments A-H."""

from __future__ import annotations

import asyncio
import logging
import platform
import shutil
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from telp.bench.harness import (
    pipeline_config,
    publish_generated,
    run_processors,
    start_broker,
)
from telp.bench.report import write_report
from telp.broker.server import BrokerServer
from telp.client import BrokerClient, BrokerError
from telp.processor import LatePolicy, ProcessRuntime

logger = logging.getLogger(__name__)


def _env() -> dict[str, Any]:
    return {
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor() or platform.machine(),
    }


async def experiment_a(root: Path, events: int) -> dict[str, Any]:
    """Publish vs partition count, then process vs worker count."""
    publish_rows: list[dict[str, Any]] = []
    for parts in (1, 2, 4):
        work = root / f"a-pub-{parts}"
        async with start_broker(work / "broker") as server:  # noqa: SIM117
            async with BrokerClient("127.0.0.1", server.port) as client:
                row = await publish_generated(
                    client, topic="purchases", partitions=parts, events=events
                )
        publish_rows.append({"partitions": parts, **row})

    process_rows: list[dict[str, Any]] = []
    worker_counts = (1, 2) if events >= 80 else (1,)
    for n_workers in worker_counts:
        work = root / f"a-proc-{n_workers}"
        async with start_broker(work / "broker") as server:
            async with BrokerClient("127.0.0.1", server.port) as client:
                await publish_generated(
                    client, topic="purchases", partitions=4, events=events
                )
            proc = await run_processors(
                server.port,
                work,
                topic="purchases",
                group=f"a-{n_workers}",
                workers=n_workers,
                pipeline=pipeline_config(),
                checkpoint_every=0,
                expected_records=events,
            )
        process_rows.append(proc)
    return {"publish": publish_rows, "process": process_rows}


async def experiment_b(root: Path, events: int) -> dict[str, Any]:
    """p50 / p95 / p99 of publish RTT."""
    work = root / "b-latency"
    async with start_broker(work / "broker") as server:  # noqa: SIM117
        async with BrokerClient("127.0.0.1", server.port) as client:
            pub = await publish_generated(
                client, topic="purchases", partitions=4, events=events
            )
    return {"publish": pub}


async def experiment_c(root: Path, events: int) -> dict[str, Any]:
    """Produce a burst, then time how long lag takes to hit 0."""
    work = root / "c-lag"
    samples: list[dict[str, Any]] = []
    stop = asyncio.Event()

    async with start_broker(work / "broker") as server:
        async with BrokerClient("127.0.0.1", server.port) as client:
            pub = await publish_generated(
                client, topic="purchases", partitions=4, events=events
            )

        async def _sample() -> None:
            async with BrokerClient("127.0.0.1", server.port) as probe:
                t0 = time.perf_counter()
                while not stop.is_set():
                    try:
                        desc = await probe.describe_group("lag")
                    except BrokerError:
                        samples.append(
                            {
                                "t_ms": (time.perf_counter() - t0) * 1000,
                                "lag": events,
                            }
                        )
                    else:
                        lag_map = desc.get("lag") or {}
                        total = sum(sum(v) for v in lag_map.values()) if lag_map else 0
                        samples.append(
                            {
                                "t_ms": (time.perf_counter() - t0) * 1000,
                                "lag": int(total),
                            }
                        )
                    await asyncio.sleep(0.01)

        sampler = asyncio.create_task(_sample())
        try:
            proc = await run_processors(
                server.port,
                work,
                topic="purchases",
                group="lag",
                workers=1,
                pipeline=pipeline_config(),
                checkpoint_every=0,
                expected_records=events,
                finalize="checkpoint",
                crash=False,
            )
        finally:
            stop.set()
            await sampler

    lags = [int(s["lag"]) for s in samples]
    drain_ms = None
    seen_backlog = False
    for sample in samples:
        lag = int(sample["lag"])
        if lag > 0:
            seen_backlog = True
        elif seen_backlog:
            drain_ms = float(sample["t_ms"])
            break
    if drain_ms is None:
        drain_ms = float(proc.get("elapsed_s") or 0.0) * 1000
    return {
        "publish": pub,
        "process": proc,
        "max_lag": max(lags) if lags else events,
        "final_lag": lags[-1] if lags else None,
        "time_to_zero_ms": drain_ms,
        "samples": len(samples),
    }


async def experiment_d(root: Path, events: int) -> dict[str, Any]:
    """Kill n1, see how long until n2 takes a publish."""
    work = root / "d-failover"
    n = max(20, min(events, 80))
    n1 = BrokerServer(
        data_dir=work / "n1",
        host="127.0.0.1",
        port=0,
        node_id="n1",
        cluster_timeout_s=0.5,
    )
    await n1.start()
    n2 = BrokerServer(
        data_dir=work / "n2",
        host="127.0.0.1",
        port=0,
        node_id="n2",
        join=f"127.0.0.1:{n1.port}",
        cluster_timeout_s=0.5,
    )
    await n2.start()
    n3 = BrokerServer(
        data_dir=work / "n3",
        host="127.0.0.1",
        port=0,
        node_id="n3",
        join=f"127.0.0.1:{n1.port}",
        cluster_timeout_s=0.5,
    )
    await n3.start()
    try:
        await asyncio.sleep(0.4)
        async with BrokerClient("127.0.0.1", n1.port) as client:
            await client.create_topic("purchases", partitions=1, replication_factor=3)
            for i in range(n):
                await client.publish(
                    "purchases",
                    "u_1",
                    {"event_id": f"e{i}", "event_type": "purchase", "n": i},
                )
        t0 = time.perf_counter()
        await n1.stop()
        new_leader = None
        first_publish_ms = None
        for _ in range(40):
            await asyncio.sleep(0.05)
            try:
                async with BrokerClient("127.0.0.1", n2.port) as c:
                    meta = await c.metadata()
                    live = meta.get("live") or []
                    if "n1" in live:
                        continue
                    topics = meta.get("topics") or []
                    if topics:
                        new_leader = (topics[0].get("leaders") or [None])[0]
                    await c.publish(
                        "purchases",
                        "u_1",
                        {
                            "event_id": f"post-{uuid.uuid4().hex[:8]}",
                            "event_type": "purchase",
                        },
                    )
                    first_publish_ms = (time.perf_counter() - t0) * 1000
                    break
            except BrokerError:
                continue
        detect_ms = (time.perf_counter() - t0) * 1000
        return {
            "pre_failover_events": n,
            "new_leader": new_leader,
            "failover_detect_ms": detect_ms if first_publish_ms is None else first_publish_ms,
            "first_publish_ms": first_publish_ms,
            "ok": first_publish_ms is not None and new_leader in {"n2", "n3"},
        }
    finally:
        for node in (n3, n2, n1):
            try:
                await node.stop()
            except Exception:
                logger.debug("broker stop failed", exc_info=True)


async def experiment_e(root: Path, events: int) -> dict[str, Any]:
    """Same pipeline, different late-event fractions (UPDATE)."""
    rows: list[dict[str, Any]] = []
    for frac in (0.0, 0.05, 0.25):
        work = root / f"e-late-{frac}"
        async with start_broker(work / "broker") as server:
            async with BrokerClient("127.0.0.1", server.port) as client:
                pub = await publish_generated(
                    client,
                    topic="purchases",
                    partitions=4,
                    events=events,
                    late_events=frac,
                    late_ms=8_000,
                    seed=7,
                )
            proc = await run_processors(
                server.port,
                work,
                topic="purchases",
                group=f"late-{frac}",
                workers=1,
                pipeline=pipeline_config(
                    window_ms=5_000,
                    allowed_lateness_ms=2_000,
                    late_policy=LatePolicy.UPDATE,
                ),
                checkpoint_every=0,
                expected_records=events,
                finalize="eos",
                crash=False,
            )
        rows.append({"late_fraction": frac, "publish": pub, "process": proc})
    return {"rows": rows}


async def experiment_f(root: Path, events: int) -> dict[str, Any]:
    """Checkpoint every N records, then a crash/restore run."""
    interval_rows: list[dict[str, Any]] = []
    for every in (10, 50, 200, 0):
        work = root / f"f-ckpt-{every}"
        async with start_broker(work / "broker") as server:
            async with BrokerClient("127.0.0.1", server.port) as client:
                await publish_generated(
                    client, topic="purchases", partitions=4, events=events
                )
            proc = await run_processors(
                server.port,
                work,
                topic="purchases",
                group=f"ckpt-{every}",
                workers=1,
                pipeline=pipeline_config(),
                checkpoint_every=every,
                expected_records=events,
            )
        interval_rows.append({"checkpoint_every": every, **proc})

    # crash around halfway, restore, finish. revenue should not double.
    work = root / "f-crash"
    half = max(20, events // 2)
    async with start_broker(work / "broker") as server:
        async with BrokerClient("127.0.0.1", server.port) as client:
            await publish_generated(
                client, topic="purchases", partitions=2, events=events, purchase_ratio=1.0
            )
        client = BrokerClient("127.0.0.1", server.port)
        await client.connect()
        cfg = pipeline_config(window_ms=1_000_000, allowed_lateness_ms=1_000_000)
        runtime = ProcessRuntime(
            client,
            group="crash",
            topic="purchases",
            state_dir=work / "state",
            sqlite_path=work / "hot.db",
            pipeline_config=cfg,
            from_beginning=True,
            checkpoint_every=max(10, half // 3),
            worker_id="proc-1",
            heartbeat_interval_s=0.15,
        )
        await runtime.start()
        await runtime.run(limit=half, finalize="none")
        await runtime.stop(crash=True)
        await client.close()

        client2 = BrokerClient("127.0.0.1", server.port)
        await client2.connect()
        runtime2 = ProcessRuntime(
            client2,
            group="crash",
            topic="purchases",
            state_dir=work / "state",
            sqlite_path=work / "hot.db",
            pipeline_config=cfg,
            from_beginning=True,
            checkpoint_every=50,
            worker_id="proc-1",
            heartbeat_interval_s=0.15,
        )
        t0 = time.perf_counter()
        await runtime2.start()
        restore_ms = runtime2.restore_ms
        start_ms = (time.perf_counter() - t0) * 1000
        stats = await runtime2.run(limit=0, finalize="eos", idle_timeout_s=1.5)
        await runtime2.stop()
        await client2.close()
        crash = {
            "events": events,
            "crash_after": half,
            "restore_ms": restore_ms,
            "start_ms": start_ms,
            "purchases": stats["purchases"],
            "duplicates_skipped": stats["duplicates_skipped"],
            "total_revenue": stats["total_revenue"],
        }
    return {"intervals": interval_rows, "crash_restore": crash}


async def experiment_g(root: Path, events: int) -> dict[str, Any]:
    """Slow consumer + max_lag vs dumping the burst with max_lag off."""
    n = min(max(40, events // 10), 80)
    cap = max(8, n // 5)

    async def _run(*, max_lag: int) -> dict[str, Any]:
        work = root / f"g-lag{max_lag}"
        async with start_broker(work / "broker", max_lag=max_lag) as server:
            producer = BrokerClient(
                "127.0.0.1",
                server.port,
                backpressure_retries=400,
                backpressure_backoff_s=0.01,
            )
            consumer = BrokerClient("127.0.0.1", server.port)
            await producer.connect()
            await consumer.connect()
            try:
                await producer.create_topic("purchases", partitions=1)

                async def _consume() -> int:
                    offset = 0
                    got = 0
                    while got < n:
                        polled = await consumer.poll("purchases", 0, offset, max_records=1)
                        recs = polled["records"]
                        if not recs:
                            await asyncio.sleep(0.005)
                            continue
                        offset = recs[0]["offset"] + 1
                        await consumer.commit("purchases", 0, offset, group="slow")
                        got += 1
                        await asyncio.sleep(0.008)
                    return got

                async def _produce() -> None:
                    for i in range(n):
                        await producer.publish(
                            "purchases",
                            "u_1",
                            {"event_id": f"e{i}", "event_type": "purchase", "n": i},
                        )

                t0 = time.perf_counter()
                cons_task = asyncio.create_task(_consume())
                await _produce()
                produce_s = time.perf_counter() - t0
                consumed = await cons_task
                total_s = time.perf_counter() - t0
                return {
                    "max_lag": max_lag,
                    "events": n,
                    "consumed": consumed,
                    "produce_s": produce_s,
                    "total_s": total_s,
                    "produce_evt_per_s": n / produce_s if produce_s else 0.0,
                    "backpressure_waits": producer.backpressure_waits,
                    "rejects": server.backpressure_rejects,
                }
            finally:
                await producer.close()
                await consumer.close()

    off = await _run(max_lag=0)
    on = await _run(max_lag=cap)
    return {"off": off, "on": on, "cap": cap}


async def experiment_h(root: Path, events: int) -> dict[str, Any]:
    """Publish the same N events to TELP and, if present, Kafka on :9093."""
    n = min(max(80, events // 5), 200)
    async with start_broker(root / "sf") as server, BrokerClient(
        "127.0.0.1", server.port
    ) as client:
        await client.create_topic("purchases", partitions=1)
        t0 = time.perf_counter()
        for i in range(n):
            await client.publish(
                "purchases",
                "u_1",
                {"event_id": f"h{i}", "event_type": "purchase", "n": i},
            )
        sf_s = time.perf_counter() - t0
    telp = {
        "events": n,
        "elapsed_s": sf_s,
        "evt_per_s": n / sf_s if sf_s else 0.0,
    }
    kafka: dict[str, Any] | None = None
    skipped = None
    try:
        from kafka import KafkaProducer  # type: ignore[import-untyped]
    except ImportError:
        skipped = "kafka-python not installed (pip install 'telp[kafka]')"
        return {"telp": telp, "kafka": kafka, "skipped": skipped}

    def _kafka() -> dict[str, Any]:
        producer = KafkaProducer(
            bootstrap_servers="127.0.0.1:9093",
            value_serializer=lambda v: str(v).encode(),
            request_timeout_ms=800,
            api_version_auto_timeout_ms=800,
        )
        t1 = time.perf_counter()
        for i in range(n):
            producer.send("purchases", value={"n": i})
        producer.flush(timeout=2)
        elapsed = time.perf_counter() - t1
        producer.close()
        return {"events": n, "elapsed_s": elapsed, "evt_per_s": n / elapsed if elapsed else 0.0}

    try:
        kafka = await asyncio.to_thread(_kafka)
    except Exception as exc:  # noqa: BLE001
        skipped = f"kafka unreachable: {exc}"
    return {"telp": telp, "kafka": kafka, "skipped": skipped}


EXPERIMENTS = {
    "A": ("Throughput scaling", experiment_a),
    "B": ("Publish latency", experiment_b),
    "C": ("Consumer lag drain", experiment_c),
    "D": ("Leader failover", experiment_d),
    "E": ("Late-event fraction", experiment_e),
    "F": ("Checkpoint interval + crash restore", experiment_f),
    "G": ("Backpressure on/off", experiment_g),
    "H": ("Kafka comparison", experiment_h),
}


async def run_suite(
    out_dir: Path,
    *,
    events: int = 1000,
    experiments: list[str] | None = None,
) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    work = out_dir / "_runs"
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True, exist_ok=True)
    wanted = [e.upper() for e in (experiments or list(EXPERIMENTS))]
    results: dict[str, Any] = {
        "events": events,
        "env": _env(),
        "experiments": {},
    }
    t0 = time.perf_counter()
    for key in wanted:
        if key not in EXPERIMENTS:
            raise ValueError(f"unknown experiment {key}; choose from {list(EXPERIMENTS)}")
        title, fn = EXPERIMENTS[key]
        started = time.perf_counter()
        payload = await fn(work / key, events)
        results["experiments"][key] = {
            "title": title,
            "elapsed_s": time.perf_counter() - started,
            **payload,
        }
    results["total_elapsed_s"] = time.perf_counter() - t0
    write_report(out_dir, results)
    return results
