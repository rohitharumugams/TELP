"""Start a broker / processor for a bench run."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from telp.bench.stats import summarize
from telp.broker.server import BrokerServer
from telp.client import BrokerClient
from telp.generator import GeneratorConfig, iter_events
from telp.processor import LatePolicy, PipelineConfig, ProcessRuntime

logger = logging.getLogger(__name__)


@asynccontextmanager
async def start_broker(
    data_dir: Path,
    *,
    node_id: str = "bench",
    join: str | None = None,
    cluster_timeout_s: float = 2.0,
    max_lag: int = 0,
) -> AsyncIterator[BrokerServer]:
    server = BrokerServer(
        data_dir=data_dir,
        host="127.0.0.1",
        port=0,
        node_id=node_id,
        join=join,
        cluster_timeout_s=cluster_timeout_s,
        max_lag=max_lag,
    )
    await server.start()
    try:
        yield server
    finally:
        await server.stop()


async def publish_generated(
    client: BrokerClient,
    *,
    topic: str,
    partitions: int,
    events: int,
    replication_factor: int = 1,
    seed: int = 42,
    late_events: float = 0.0,
    late_ms: int = 8_000,
    duplicate_events: float = 0.0,
    workload: str = "uniform",
    purchase_ratio: float = 0.7,
) -> dict[str, Any]:
    await client.create_topic(topic, partitions, replication_factor=replication_factor)
    cfg = GeneratorConfig(
        events=events,
        partitions=partitions,
        seed=seed,
        late_events=late_events,
        late_ms=late_ms,
        duplicate_events=duplicate_events,
        workload=workload,
        purchase_ratio=purchase_ratio,
    )
    samples_ms: list[float] = []
    t0 = time.perf_counter()
    published = 0
    for event in iter_events(cfg):
        t = time.perf_counter()
        await client.publish(topic, event["user_id"], event)
        samples_ms.append((time.perf_counter() - t) * 1000)
        published += 1
    elapsed = time.perf_counter() - t0
    return {
        "events": published,
        "elapsed_s": elapsed,
        "evt_per_s": published / elapsed if elapsed else 0.0,
        "latency": summarize(samples_ms),
    }


def pipeline_config(
    *,
    window_ms: int = 5_000,
    allowed_lateness_ms: int = 2_000,
    late_policy: LatePolicy = LatePolicy.UPDATE,
) -> PipelineConfig:
    return PipelineConfig(
        window_type="tumbling",
        window_ms=window_ms,
        allowed_lateness_ms=allowed_lateness_ms,
        late_policy=late_policy,
        idempotent=True,
    )


async def run_processors(
    port: int,
    work_dir: Path,
    *,
    topic: str,
    group: str,
    workers: int,
    pipeline: PipelineConfig,
    checkpoint_every: int = 0,
    expected_records: int = 0,
    idle_timeout_s: float = 0.05,
    heartbeat_interval_s: float = 0.15,
    finalize: str = "none",
    crash: bool = True,
) -> dict[str, Any]:
    clients: list[BrokerClient] = []
    runtimes: list[ProcessRuntime] = []
    try:
        for i in range(workers):
            client = BrokerClient("127.0.0.1", port)
            await client.connect()
            clients.append(client)
            runtime = ProcessRuntime(
                client,
                group=group,
                topic=topic,
                state_dir=work_dir / "state",
                sqlite_path=work_dir / f"hot-{i}.db",
                pipeline_config=pipeline,
                from_beginning=True,
                checkpoint_every=checkpoint_every,
                worker_id=f"w{i}",
                heartbeat_interval_s=heartbeat_interval_s,
                session_timeout_ms=8_000,
            )
            await runtime.start()
            runtimes.append(runtime)
        if workers > 1:
            # wait for rebalance before we start polling
            await asyncio.sleep(max(0.25, heartbeat_interval_s * 2))

        t0 = time.perf_counter()
        if workers == 1 and expected_records > 0:
            results = [
                await runtimes[0].run(
                    limit=expected_records,
                    finalize=finalize,
                    idle_timeout_s=idle_timeout_s,
                )
            ]
        else:
            results = await asyncio.gather(
                *[
                    rt.run(limit=0, finalize=finalize, idle_timeout_s=idle_timeout_s)
                    for rt in runtimes
                ]
            )
        elapsed = time.perf_counter() - t0
        records = sum(int(r.get("records") or 0) for r in results)
        purchases = sum(int(r.get("purchases") or 0) for r in results)
        late_events = sum(int(r.get("late_events") or 0) for r in results)
        dropped = sum(int(r.get("dropped_late") or 0) for r in results)
        updated = sum(int(r.get("windows_updated") or 0) for r in results)
        checkpoints = sum(int(r.get("checkpoints") or 0) for r in results)
        revenue = sum(float(r.get("total_revenue") or 0) for r in results)
        return {
            "workers": workers,
            "elapsed_s": elapsed,
            "records": records,
            "purchases": purchases,
            "late_events": late_events,
            "dropped_late": dropped,
            "windows_updated": updated,
            "checkpoints": checkpoints,
            "total_revenue": revenue,
            "evt_per_s": records / elapsed if elapsed else 0.0,
            "restore_ms": runtimes[0].restore_ms if runtimes else None,
        }
    finally:
        for runtime in runtimes:
            try:
                await runtime.stop(crash=crash)
            except Exception:
                logger.debug("processor stop failed", exc_info=True)
        for client in clients:
            await client.close()
