"""telp command line."""

from __future__ import annotations

import asyncio
import logging
import time
from pathlib import Path

import typer
from rich import print as rprint

from telp import __version__

app = typer.Typer(
    name="telp",
    help="TCP Event Log Processor",
    no_args_is_help=True,
    add_completion=False,
)
schema_app = typer.Typer(help="JSON schema registry", no_args_is_help=True)
app.add_typer(schema_app, name="schema")


def _setup_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


@app.callback()
def main(
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Debug logging"),
) -> None:
    _setup_logging(verbose)


@app.command("version")
def version() -> None:
    """Show version."""
    rprint(f"telp {__version__}")


@app.command("broker")
def broker_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    data_dir: Path = typer.Option(Path("data/broker"), "--data-dir"),
    node_id: str = typer.Option("local", "--node-id"),
    join: str = typer.Option("", "--join", help="host:port of an existing broker"),
    max_lag: int = typer.Option(
        0,
        "--max-lag",
        help="Reject publish if unconsumed records >= N (0 = off)",
    ),
    metrics_port: int = typer.Option(
        0,
        "--metrics-port",
        help="Prometheus HTTP port (0 = off)",
    ),
) -> None:
    """Listen for publish/poll/commit."""

    async def _run() -> None:
        from telp.broker.server import BrokerServer

        data_dir.mkdir(parents=True, exist_ok=True)
        server = BrokerServer(
            data_dir=data_dir,
            host=host,
            port=port,
            node_id=node_id,
            join=join or None,
            max_lag=max_lag,
            metrics_port=metrics_port or None,
        )
        extra = f", max_lag={max_lag}" if max_lag else ""
        metrics = f", metrics=http://{host}:{metrics_port}/metrics" if metrics_port else ""
        rprint(
            f"[green]TELP broker[/green] {node_id} on tcp://{host}:{port} "
            f"(data={data_dir}"
            + (f", join={join}" if join else "")
            + extra
            + metrics
            + ")"
        )
        try:
            await server.serve_forever()
        except asyncio.CancelledError:
            await server.stop()

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        rprint("\nshutting down…")


@app.command("gen")
def gen_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    topic: str = typer.Option("purchases", "--topic"),
    partitions: int = typer.Option(4, "--partitions"),
    events: int = typer.Option(1000, "--events"),
    rate: float = typer.Option(0.0, "--rate", help="Events/sec (0 = unlimited)"),
    users: int = typer.Option(1000, "--users"),
    purchase_ratio: float = typer.Option(0.7, "--purchase-ratio"),
    seed: int = typer.Option(42, "--seed"),
    late_events: float = typer.Option(0.0, "--late-events", help="Fraction of late events"),
    late_ms: int = typer.Option(15_000, "--late-ms", help="Max event-time lag for late events"),
    duplicate_events: float = typer.Option(
        0.0, "--duplicate-events", help="Fraction of duplicate event_ids"
    ),
    workload: str = typer.Option("uniform", "--workload", help="uniform | zipf"),
    zipf_s: float = typer.Option(1.2, "--zipf-s", help="Zipf exponent when --workload zipf"),
    burstiness: str = typer.Option("off", "--burstiness", help="off | low | high"),
    replication_factor: int = typer.Option(1, "--replication-factor", "--rf"),
    schema: bool = typer.Option(
        False, "--schema", help="Register EVENT_SCHEMA and reject bad payloads"
    ),
) -> None:
    """Publish generated events."""
    asyncio.run(
        _gen(
            host=host,
            port=port,
            topic=topic,
            partitions=partitions,
            events=events,
            rate=rate,
            users=users,
            purchase_ratio=purchase_ratio,
            seed=seed,
            late_events=late_events,
            late_ms=late_ms,
            duplicate_events=duplicate_events,
            workload=workload,
            zipf_s=zipf_s,
            burstiness=burstiness,
            replication_factor=replication_factor,
            schema=schema,
        )
    )


async def _gen(
    *,
    host: str,
    port: int,
    topic: str,
    partitions: int,
    events: int,
    rate: float,
    users: int,
    purchase_ratio: float,
    seed: int,
    late_events: float,
    late_ms: int,
    duplicate_events: float,
    workload: str,
    zipf_s: float,
    burstiness: str,
    replication_factor: int,
    schema: bool,
) -> None:
    from telp.client import BrokerClient
    from telp.generator import GeneratorConfig, iter_events

    cfg = GeneratorConfig(
        events=events,
        rate=rate,
        partitions=partitions,
        users=users,
        purchase_ratio=purchase_ratio,
        seed=seed,
        late_events=late_events,
        late_ms=late_ms,
        duplicate_events=duplicate_events,
        workload=workload,
        zipf_s=zipf_s,
        burstiness=burstiness,
    )
    async with BrokerClient(host, port) as client:
        await client.create_topic(topic, partitions, replication_factor=replication_factor)
        if schema:
            from telp.schema import EVENT_SCHEMA

            registered = await client.register_schema(
                f"{topic}-value",
                EVENT_SCHEMA,
                compatibility="BACKWARD",
                topic=topic,
            )
            rprint(
                f"schema {registered['subject']} v{registered['version']} "
                f"id={registered['schema_id']} bound to {topic}"
            )
        t0 = time.perf_counter()
        published = 0
        for event in iter_events(cfg):
            key = event["user_id"]
            await client.publish(topic, key, event)
            published += 1
            if published % 500 == 0 or published == events:
                elapsed = time.perf_counter() - t0
                rps = published / elapsed if elapsed > 0 else 0
                rprint(f"published {published}/{events} ({rps:.0f} evt/s)")
        elapsed = time.perf_counter() - t0
        rprint(
            f"[green]done[/green] {published} events in {elapsed:.2f}s "
            f"({published / elapsed if elapsed else 0:.0f} evt/s)"
        )


@app.command("consume")
def consume_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    topic: str = typer.Option("purchases", "--topic"),
    partition: int = typer.Option(0, "--partition"),
    group: str = typer.Option("default", "--group"),
    from_beginning: bool = typer.Option(False, "--from-beginning"),
    max_records: int = typer.Option(100, "--max-records"),
    commit_every: int = typer.Option(50, "--commit-every"),
    follow: bool = typer.Option(True, "--follow/--no-follow"),
    limit: int = typer.Option(0, "--limit", help="Stop after N records (0 = unlimited)"),
) -> None:
    """Read one partition and commit."""
    asyncio.run(
        _consume(
            host=host,
            port=port,
            topic=topic,
            partition=partition,
            group=group,
            from_beginning=from_beginning,
            max_records=max_records,
            commit_every=commit_every,
            follow=follow,
            limit=limit,
        )
    )


async def _consume(
    *,
    host: str,
    port: int,
    topic: str,
    partition: int,
    group: str,
    from_beginning: bool,
    max_records: int,
    commit_every: int,
    follow: bool,
    limit: int,
) -> None:
    from telp.client import BrokerClient

    async with BrokerClient(host, port) as client:
        if from_beginning:
            offset = 0
        else:
            offset = await client.fetch_committed(topic, partition, group=group)

        consumed = 0
        since_commit = 0
        rprint(
            f"consuming {topic}[{partition}] group={group} from offset={offset}"
        )
        while True:
            resp = await client.poll(topic, partition, offset, max_records=max_records)
            records = resp["records"]
            if not records:
                if not follow:
                    break
                await asyncio.sleep(0.2)
                continue
            for rec in records:
                value = rec["value"]
                et = value.get("event_type") if isinstance(value, dict) else "?"
                rprint(
                    f"  offset={rec['offset']} key={rec['key']} type={et}"
                )
                consumed += 1
                since_commit += 1
                offset = rec["offset"] + 1
                if since_commit >= commit_every:
                    await client.commit(topic, partition, offset, group=group)
                    since_commit = 0
                if limit and consumed >= limit:
                    await client.commit(topic, partition, offset, group=group)
                    rprint(f"[green]consumed[/green] {consumed} records (limit)")
                    return
            if since_commit:
                await client.commit(topic, partition, offset, group=group)
                since_commit = 0


@app.command("worker")
def worker_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    topic: str = typer.Option("purchases", "--topic"),
    group: str = typer.Option("analytics", "--group"),
    session_timeout_ms: int = typer.Option(10_000, "--session-timeout-ms"),
    from_beginning: bool = typer.Option(False, "--from-beginning"),
    max_records: int = typer.Option(100, "--max-records"),
    commit_every: int = typer.Option(50, "--commit-every"),
    limit: int = typer.Option(0, "--limit", help="Stop after N records (0 = forever)"),
    quiet: bool = typer.Option(False, "--quiet", help="Do not print each record"),
) -> None:
    """Join a group and poll whatever we get assigned."""
    asyncio.run(
        _worker(
            host=host,
            port=port,
            topic=topic,
            group=group,
            session_timeout_ms=session_timeout_ms,
            from_beginning=from_beginning,
            max_records=max_records,
            commit_every=commit_every,
            limit=limit,
            quiet=quiet,
        )
    )


async def _worker(
    *,
    host: str,
    port: int,
    topic: str,
    group: str,
    session_timeout_ms: int,
    from_beginning: bool,
    max_records: int,
    commit_every: int,
    limit: int,
    quiet: bool,
) -> None:
    from telp.client import BrokerClient
    from telp.consumer import GroupWorker

    def on_record(t: str, p: int, rec: dict) -> None:
        if quiet:
            return
        value = rec["value"]
        et = value.get("event_type") if isinstance(value, dict) else "?"
        rprint(f"  {t}[{p}] offset={rec['offset']} key={rec['key']} type={et}")

    async with BrokerClient(host, port) as client:
        worker = GroupWorker(
            client,
            group=group,
            topics=[topic],
            session_timeout_ms=session_timeout_ms,
            from_beginning=from_beginning,
            max_records=max_records,
            commit_every=commit_every,
            on_record=None if quiet else on_record,
        )
        await worker.start()
        rprint(
            f"[green]worker[/green] group={group} member={worker.member_id} "
            f"generation={worker.generation} assignment={worker.assignment}"
        )
        try:
            n = await worker.run(limit=limit)
            rprint(f"[green]consumed[/green] {n} records")
        except KeyboardInterrupt:
            rprint("\nstopping…")
        finally:
            await worker.stop()


@app.command("group")
def group_cmd(
    group_name: str = typer.Argument(..., metavar="GROUP"),
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
) -> None:
    """Members, assignment, lag."""
    asyncio.run(_group(host, port, group_name))


async def _group(host: str, port: int, group_name: str) -> None:
    from telp.client import BrokerClient

    async with BrokerClient(host, port) as client:
        desc = await client.describe_group(group_name)
        rprint(
            f"group={desc['group']} generation={desc['generation']} "
            f"rebalances={desc['rebalance_count']} "
            f"last_rebalance_ms={desc['last_rebalance_ms']:.3f}"
        )
        for m in desc.get("members", []):
            assigned = desc.get("assignment", {}).get(m["member_id"], {})
            rprint(f"  member={m['member_id']} topics={m['topics']} assignment={assigned}")
        rprint(f"  lag={desc.get('lag', {})}")


@app.command("meta")
def meta_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
) -> None:
    """Topics and groups."""
    asyncio.run(_meta(host, port))


async def _meta(host: str, port: int) -> None:
    from telp.client import BrokerClient

    async with BrokerClient(host, port) as client:
        resp = await client.metadata()
        rprint(f"node={resp.get('node_id')} live={resp.get('live')}")
        for t in resp.get("topics", []):
            rprint(
                f"{t['name']}: partitions={t['partitions']} rf={t.get('replication_factor', 1)} "
                f"leaders={t.get('leaders')} high_water={t['high_water']}"
            )
        for g in resp.get("groups", []):
            rprint(
                f"group {g['group']}: members={len(g.get('members', []))} "
                f"generation={g['generation']} lag={g.get('lag', {})}"
            )


@app.command("process")
def process_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    topic: str = typer.Option("purchases", "--topic"),
    group: str = typer.Option("revenue", "--group"),
    window: str = typer.Option("tumbling", "--window", help="tumbling|sliding|session"),
    window_ms: int = typer.Option(5_000, "--window-ms"),
    slide_ms: int = typer.Option(1_000, "--slide-ms"),
    session_gap_ms: int = typer.Option(30_000, "--session-gap-ms"),
    lateness_ms: int = typer.Option(5_000, "--lateness-ms"),
    late_policy: str = typer.Option("UPDATE", "--late-policy", help="DROP|UPDATE|SIDE_OUTPUT"),
    key_field: str = typer.Option("region", "--key-field", help="region|store_id"),
    state_dir: Path = typer.Option(Path("data/state"), "--state-dir"),
    sqlite: Path = typer.Option(Path("data/hot.db"), "--sqlite"),
    from_beginning: bool = typer.Option(False, "--from-beginning"),
    limit: int = typer.Option(0, "--limit", help="Stop after N records (0 = forever)"),
    checkpoint_every: int = typer.Option(50, "--checkpoint-every"),
    worker_id: str = typer.Option("", "--worker-id", help="Stable member id for restore"),
    eos: bool = typer.Option(True, "--eos/--no-eos", help="Flush open windows at end"),
    idempotent: bool = typer.Option(True, "--idempotent/--no-idempotent"),
    idle_timeout: float = typer.Option(
        0.0, "--idle-timeout", help="Stop after N idle seconds (0 = never)"
    ),
    lake_dir: Path = typer.Option(Path("data/lake/events"), "--lake-dir"),
    no_lake: bool = typer.Option(False, "--no-lake", help="Skip Parquet lake writes"),
    metrics_port: int = typer.Option(
        0,
        "--metrics-port",
        help="Prometheus HTTP port (0 = off)",
    ),
) -> None:
    """Window purchases and write SQLite (and Parquet unless --no-lake)."""
    asyncio.run(
        _process(
            host=host,
            port=port,
            topic=topic,
            group=group,
            window=window,
            window_ms=window_ms,
            slide_ms=slide_ms,
            session_gap_ms=session_gap_ms,
            lateness_ms=lateness_ms,
            late_policy=late_policy,
            key_field=key_field,
            state_dir=state_dir,
            sqlite=sqlite,
            from_beginning=from_beginning,
            limit=limit,
            checkpoint_every=checkpoint_every,
            worker_id=worker_id or None,
            eos=eos,
            idempotent=idempotent,
            idle_timeout=idle_timeout,
            lake_dir=None if no_lake else lake_dir,
            metrics_port=metrics_port or None,
        )
    )


async def _process(
    *,
    host: str,
    port: int,
    topic: str,
    group: str,
    window: str,
    window_ms: int,
    slide_ms: int,
    session_gap_ms: int,
    lateness_ms: int,
    late_policy: str,
    key_field: str,
    state_dir: Path,
    sqlite: Path,
    from_beginning: bool,
    limit: int,
    checkpoint_every: int,
    worker_id: str | None,
    eos: bool,
    idempotent: bool,
    idle_timeout: float,
    lake_dir: Path | None,
    metrics_port: int | None = None,
) -> None:
    from telp.client import BrokerClient
    from telp.processor import LatePolicy, PipelineConfig, ProcessRuntime

    cfg = PipelineConfig(
        window_type=window,
        window_ms=window_ms,
        slide_ms=slide_ms,
        session_gap_ms=session_gap_ms,
        allowed_lateness_ms=lateness_ms,
        late_policy=LatePolicy.parse(late_policy),
        key_field=key_field,
        idempotent=idempotent,
    )
    async with BrokerClient(host, port) as client:
        runtime = ProcessRuntime(
            client,
            group=group,
            topic=topic,
            state_dir=state_dir,
            sqlite_path=sqlite,
            pipeline_config=cfg,
            from_beginning=from_beginning,
            checkpoint_every=checkpoint_every,
            worker_id=worker_id,
            lake_dir=lake_dir,
            metrics_port=metrics_port,
        )
        await runtime.start()
        assert runtime.worker is not None
        restored = (
            f" restored_checkpoint={runtime.last_checkpoint.id}"
            f" restore_ms={runtime.restore_ms:.2f}"
            if runtime.restore_ms is not None and runtime.last_checkpoint
            else ""
        )
        scrape = (
            f" metrics=http://127.0.0.1:{runtime.metrics_port}/metrics"
            if runtime.metrics_port
            else ""
        )
        rprint(
            f"[green]process[/green] group={group} member={runtime.worker.member_id} "
            f"window={window}/{window_ms}ms late={late_policy} "
            f"assignment={runtime.worker.assignment}{restored}{scrape}"
        )
        try:
            finalize = "eos" if eos else "checkpoint"
            stats = await runtime.run(
                limit=limit, finalize=finalize, idle_timeout_s=idle_timeout
            )
            rprint(f"[green]done[/green] {stats}")
        except KeyboardInterrupt:
            rprint("\nstopping…")
        finally:
            await runtime.stop(eos=False)


@app.command("autoscale")
def autoscale_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    topic: str = typer.Option("purchases", "--topic"),
    group: str = typer.Option("revenue", "--group"),
    min_workers: int = typer.Option(1, "--min-workers"),
    max_workers: int = typer.Option(4, "--max-workers"),
    scale_up_lag: int = typer.Option(400, "--scale-up-lag"),
    scale_down_lag: int = typer.Option(40, "--scale-down-lag"),
    interval: float = typer.Option(2.0, "--interval"),
    state_dir: Path = typer.Option(Path("data/state"), "--state-dir"),
    sqlite: Path = typer.Option(Path("data/hot.db"), "--sqlite"),
    from_beginning: bool = typer.Option(True, "--from-beginning/--no-from-beginning"),
    rounds: int = typer.Option(0, "--rounds", help="Stop after N scale checks (0 = forever)"),
) -> None:
    """Spawn or stop processors based on group lag."""
    asyncio.run(
        _autoscale(
            host=host,
            port=port,
            topic=topic,
            group=group,
            min_workers=min_workers,
            max_workers=max_workers,
            scale_up_lag=scale_up_lag,
            scale_down_lag=scale_down_lag,
            interval=interval,
            state_dir=state_dir,
            sqlite=sqlite,
            from_beginning=from_beginning,
            rounds=rounds,
        )
    )


async def _autoscale(
    *,
    host: str,
    port: int,
    topic: str,
    group: str,
    min_workers: int,
    max_workers: int,
    scale_up_lag: int,
    scale_down_lag: int,
    interval: float,
    state_dir: Path,
    sqlite: Path,
    from_beginning: bool,
    rounds: int,
) -> None:
    from telp.client import BrokerClient
    from telp.processor import (
        PipelineConfig,
        ProcessRuntime,
        ScaleConfig,
        desired_workers,
        total_lag,
    )

    cfg = ScaleConfig(
        min_workers=min_workers,
        max_workers=max_workers,
        scale_up_lag=scale_up_lag,
        scale_down_lag=scale_down_lag,
        interval_s=interval,
    )
    pipeline = PipelineConfig()
    workers: list[tuple[BrokerClient, ProcessRuntime]] = []

    async def _add(i: int) -> None:
        client = BrokerClient(host, port)
        await client.connect()
        runtime = ProcessRuntime(
            client,
            group=group,
            topic=topic,
            state_dir=state_dir,
            sqlite_path=sqlite,
            pipeline_config=pipeline,
            from_beginning=from_beginning,
            worker_id=f"auto-{i}",
        )
        await runtime.start()
        workers.append((client, runtime))
        rprint(f"[green]scale-up[/green] workers={len(workers)} member={runtime.worker.member_id}")

    async def _remove() -> None:
        client, runtime = workers.pop()
        await runtime.stop()
        await client.close()
        rprint(f"[yellow]scale-down[/yellow] workers={len(workers)}")

    for i in range(cfg.min_workers):
        await _add(i)
    n = 0
    try:
        async with BrokerClient(host, port) as probe:
            while True:
                meta = await probe.metadata()
                lag = total_lag(meta)
                want = desired_workers(lag, len(workers), cfg)
                while len(workers) < want:
                    await _add(len(workers))
                while len(workers) > want:
                    await _remove()
                rprint(f"lag={lag} workers={len(workers)}")
                n += 1
                if rounds and n >= rounds:
                    break
                await asyncio.sleep(cfg.interval_s)
    finally:
        while workers:
            await _remove()


@app.command("metrics")
def metrics_cmd(
    sqlite: Path = typer.Option(Path("data/hot.db"), "--sqlite"),
    region: str = typer.Option("", "--region", help="Filter by region"),
    limit: int = typer.Option(20, "--limit"),
) -> None:
    """Print recent rows from the SQLite metrics table."""
    from telp.sink import MetricsSink

    sink = MetricsSink(sqlite)
    try:
        rows = (
            sink.query_region(region, limit=limit)
            if region
            else sink.query_recent(limit=limit)
        )
        if not rows:
            rprint("no metrics yet")
            return
        for row in rows:
            rprint(
                f"  [{row['window_start']}→{row['window_end']}] "
                f"{row['region']}: count={row['event_count']} revenue={row['revenue']:.2f}"
            )
        rprint(f"total_revenue={sink.total_revenue():.2f}")
    finally:
        sink.close()


@app.command("query")
def query_cmd(
    lake: Path = typer.Option(Path("data/lake/events"), "--lake"),
    report: str = typer.Option(
        "revenue-by-region",
        "--report",
        help="revenue-by-region | peak-hour | traffic | video-views",
    ),
    sql: str = typer.Option("", "--sql", help="Raw SQL against view `events`"),
) -> None:
    """Run a DuckDB report (or --sql) over the lake."""
    from telp.query import (
        peak_hour,
        revenue_by_region,
        sql as run_sql,
        traffic_by_hour,
        video_views,
    )

    if sql:
        rows = run_sql(lake, sql)
        for row in rows:
            rprint(row)
        return
    if report == "revenue-by-region":
        for row in revenue_by_region(lake):
            rprint(f"  {row['region']}: purchases={row['purchases']} revenue={row['revenue']:.2f}")
        return
    if report == "peak-hour":
        peak = peak_hour(lake)
        rprint(peak or "no events")
        return
    if report == "traffic":
        for row in traffic_by_hour(lake):
            rprint(
                f"  {row['date']} {row['hour']}:00 events={row['events']} "
                f"purchases={row['purchases']} revenue={row['revenue']:.2f}"
            )
        return
    if report == "video-views":
        for row in video_views(lake):
            rprint(f"  {row['video_id']}: users={row['users']} views={row['views']}")
        return
    raise typer.BadParameter(f"unknown report: {report}")


@app.command("dashboard")
def dashboard_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(8080, "--port"),
    broker_host: str = typer.Option("127.0.0.1", "--broker-host"),
    broker_port: int = typer.Option(9092, "--broker-port"),
    sqlite: Path = typer.Option(Path("data/hot.db"), "--sqlite"),
    lake: Path = typer.Option(Path("data/lake/events"), "--lake"),
) -> None:
    """HTTP page that polls broker + SQLite + lake."""

    async def _run() -> None:
        from telp.dashboard import DashboardServer

        server = DashboardServer(
            host=host,
            port=port,
            broker_host=broker_host,
            broker_port=broker_port,
            sqlite_path=sqlite,
            lake_dir=lake,
        )
        await server.start()
        rprint(f"[green]dashboard[/green] http://{host}:{server.port}")
        await server.serve_forever()

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        rprint("\nstopping…")


@app.command("bench")
def bench_cmd(
    events: int = typer.Option(1000, "--events", help="Events per experiment"),
    out: str = typer.Option("results", "--out", help="Directory for BENCHMARK.md + latest.json"),
    experiments: str = typer.Option(
        "A,B,C,D,E,F,G,H",
        "--experiments",
        help="Which experiments, e.g. A,B,C. H needs Kafka on :9093",
    ),
) -> None:
    """Run experiments A-H and write results/BENCHMARK.md."""

    async def _run() -> None:
        from telp.bench import run_suite

        keys = [k.strip() for k in experiments.split(",") if k.strip()]
        out_dir = Path(out)
        rprint(f"experiments {keys}, {events} events -> {out_dir}")
        results = await run_suite(out_dir, events=events, experiments=keys)
        rprint(f"[green]done[/green] {results['total_elapsed_s']:.1f}s")
        rprint(f"  report: {out_dir / 'BENCHMARK.md'}")
        rprint(f"  json:   {out_dir / 'latest.json'}")

    asyncio.run(_run())


def _load_schema_json(builtin: str, file: str) -> dict:
    import json

    from telp.schema import BUILTINS

    if builtin:
        if builtin not in BUILTINS:
            raise typer.BadParameter(f"unknown builtin schema: {builtin}")
        return BUILTINS[builtin]
    if not file:
        raise typer.BadParameter("provide --builtin or --file")
    return json.loads(Path(file).read_text(encoding="utf-8"))


@schema_app.command("register")
def schema_register_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    subject: str = typer.Option(..., "--subject"),
    builtin: str = typer.Option("", "--builtin", help="event"),
    file: str = typer.Option("", "--file", help="JSON schema file"),
    topic: str = typer.Option("", "--topic", help="Bind this subject to a topic"),
    compatibility: str = typer.Option("BACKWARD", "--compat", "--compatibility"),
) -> None:
    """Add a schema version. Fails if it breaks compatibility."""

    async def _run() -> None:
        from telp.client import BrokerClient

        schema = _load_schema_json(builtin, file)
        async with BrokerClient(host, port) as client:
            resp = await client.register_schema(
                subject,
                schema,
                compatibility=compatibility,
                topic=topic or None,
            )
            rprint(
                f"id={resp['schema_id']} {resp['subject']} v{resp['version']} "
                f"compat={resp['compatibility']}"
                + (" (unchanged)" if resp.get("idempotent") else "")
            )

    asyncio.run(_run())


@schema_app.command("get")
def schema_get_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    subject: str = typer.Option(..., "--subject"),
    version: str = typer.Option("latest", "--version"),
) -> None:
    """Print a schema version."""

    async def _run() -> None:
        from telp.client import BrokerClient

        async with BrokerClient(host, port) as client:
            rprint(await client.get_schema(subject, version=version))

    asyncio.run(_run())


@schema_app.command("subjects")
def schema_subjects_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
) -> None:
    """List subjects."""

    async def _run() -> None:
        from telp.client import BrokerClient

        async with BrokerClient(host, port) as client:
            resp = await client.list_subjects()
            for row in resp.get("subjects") or []:
                rprint(
                    f"  {row['subject']} compat={row['compatibility']} "
                    f"versions={row['versions']} latest={row['latest']}"
                )

    asyncio.run(_run())


@schema_app.command("check")
def schema_check_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    subject: str = typer.Option(..., "--subject"),
    builtin: str = typer.Option("", "--builtin"),
    file: str = typer.Option("", "--file"),
) -> None:
    """Check a schema against the latest version without storing it."""

    async def _run() -> None:
        from telp.client import BrokerClient

        schema = _load_schema_json(builtin, file)
        async with BrokerClient(host, port) as client:
            rprint(await client.check_compatibility(subject, schema))

    asyncio.run(_run())


@schema_app.command("bind")
def schema_bind_cmd(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(9092, "--port"),
    topic: str = typer.Option(..., "--topic"),
    subject: str = typer.Option(..., "--subject"),
) -> None:
    """Attach a subject to a topic so publishes get validated."""

    async def _run() -> None:
        from telp.client import BrokerClient

        async with BrokerClient(host, port) as client:
            rprint(await client.bind_schema(topic, subject))

    asyncio.run(_run())
