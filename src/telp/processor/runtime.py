"""Processor that joins a group, windows events, and checkpoints."""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any

from telp.client import BrokerClient
from telp.consumer import GroupWorker
from telp.metrics import Registry
from telp.metrics.http import MetricsHttpServer
from telp.processor.checkpoint import Checkpoint, CheckpointStore
from telp.processor.pipeline import PipelineConfig, RevenuePipeline
from telp.processor.state import WindowStateStore
from telp.sink import MetricsSink, ParquetSink
from telp.trace import Tracer

logger = logging.getLogger(__name__)


class ProcessRuntime:
    """One worker: consume assigned partitions, run RevenuePipeline."""

    def __init__(
        self,
        client: BrokerClient,
        *,
        group: str,
        topic: str,
        state_dir: Path,
        sqlite_path: Path,
        pipeline_config: PipelineConfig,
        from_beginning: bool = False,
        session_timeout_ms: int = 10_000,
        checkpoint_every: int = 50,
        worker_id: str | None = None,
        lake_dir: Path | None = None,
        lake_flush_every: int = 100,
        heartbeat_interval_s: float = 2.0,
        metrics_port: int | None = None,
        transactional: bool = True,
    ) -> None:
        self.client = client
        self.group = group
        self.topic = topic
        self.state_dir = state_dir
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.sqlite_path = sqlite_path
        self.sink = MetricsSink(sqlite_path)
        self.sink.transactional = transactional
        self.transactional = transactional
        self.tracer = Tracer()
        self.pipeline_config = pipeline_config
        self.from_beginning = from_beginning
        self.session_timeout_ms = session_timeout_ms
        self.checkpoint_every = checkpoint_every
        self.worker_id = worker_id
        self.heartbeat_interval_s = heartbeat_interval_s
        self.metrics_port = metrics_port
        self.metrics = Registry()
        self._metrics_http: MetricsHttpServer | None = None
        self._processed = self.metrics.counter(
            "telp_events_processed_total",
            "records processed",
            ["group"],
        )
        self._failed = self.metrics.counter(
            "telp_events_failed_total",
            "payload wasn't an object",
            ["group"],
        )
        self._late = self.metrics.gauge(
            "telp_late_events",
            "late events",
            ["group"],
        )
        self._dupes = self.metrics.gauge(
            "telp_duplicate_events",
            "duplicate event_ids skipped",
            ["group"],
        )
        self._ckpt_total = self.metrics.counter(
            "telp_checkpoints_total",
            "checkpoints",
            ["group"],
        )
        self._ckpt_hist = self.metrics.histogram(
            "telp_checkpoint_duration_seconds",
            "checkpoint write time",
        )
        self._proc_hist = self.metrics.histogram(
            "telp_processing_latency_seconds",
            "time to process one record",
        )
        self.metrics.gauge("telp_up", "1 if running").set(1)
        self.metrics.on_collect(self._collect_gauges)
        self.lake: ParquetSink | None = (
            ParquetSink(lake_dir, flush_every=lake_flush_every) if lake_dir else None
        )

        self.worker: GroupWorker | None = None
        self.pipeline: RevenuePipeline | None = None
        self.checkpoints = CheckpointStore(self.state_dir / group / "checkpoints")
        self.last_checkpoint: Checkpoint | None = None
        self.checkpoint_count = 0
        self.restore_ms: float | None = None
        self._since_checkpoint = 0

    async def start(self) -> None:
        restored = self.checkpoints.load_latest()
        eos_blob = self.sink.load_eos(self.group)
        if eos_blob:
            try:
                restored = Checkpoint.from_dict(json.loads(eos_blob))
            except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                pass
        initial_offsets: dict[tuple[str, int], int] = {}
        resume_from_beginning = self.from_beginning
        if restored is not None:
            initial_offsets = restored.offset_map()
            resume_from_beginning = False
            logger.info(
                "loaded checkpoint id=%s offsets=%s",
                restored.id,
                restored.offsets,
            )

        self.worker = GroupWorker(
            self.client,
            group=self.group,
            topics=[self.topic],
            session_timeout_ms=self.session_timeout_ms,
            from_beginning=resume_from_beginning,
            on_record=self._on_record,
            initial_offsets=initial_offsets,
            member_id=self.worker_id,
            commit_every=0,
            heartbeat_interval_s=self.heartbeat_interval_s,
        )
        await self.worker.start()
        member = self.worker.member_id or "unknown"
        member_state = self.state_dir / self.group / member / "windows.json"
        member_state.parent.mkdir(parents=True, exist_ok=True)
        store = WindowStateStore(member_state)
        self.pipeline = RevenuePipeline(
            state=store,
            config=self.pipeline_config,
            on_result=self.sink.write,
        )
        if restored is not None:
            t0 = time.perf_counter()
            self.pipeline.restore(restored.to_dict())
            self.last_checkpoint = restored
            self.restore_ms = (time.perf_counter() - t0) * 1000
            logger.info(
                "restored checkpoint id=%s in %.2fms",
                restored.id,
                self.restore_ms,
            )
        logger.info(
            "processor started member=%s assignment=%s window=%s late=%s checkpoint_every=%s",
            member,
            self.worker.assignment,
            self.pipeline_config.window_type,
            self.pipeline_config.late_policy.value,
            self.checkpoint_every,
        )
        if self.metrics_port is not None:
            self._metrics_http = MetricsHttpServer(
                self.metrics, host="0.0.0.0", port=self.metrics_port
            )
            await self._metrics_http.start()
            self.metrics_port = self._metrics_http.port

    def _collect_gauges(self) -> None:
        if self.pipeline is None:
            return
        stats = self.pipeline.stats
        self._late.set(stats.late_events, group=self.group)
        self._dupes.set(stats.duplicates_skipped, group=self.group)

    def _on_record(self, topic: str, partition: int, rec: dict[str, Any]) -> None:
        assert self.pipeline is not None and self.worker is not None
        value = rec.get("value")
        if not isinstance(value, dict):
            self._failed.inc(group=self.group)
            return
        skipped = self.pipeline.stats.duplicates_skipped
        t0 = time.perf_counter()
        with self.tracer.span("process", topic=topic, partition=partition):
            self.pipeline.process_event(value)
        self._proc_hist.observe(time.perf_counter() - t0)
        self._processed.inc(group=self.group)
        if self.lake is not None and self.pipeline.stats.duplicates_skipped == skipped:
            self.lake.append(topic, partition, rec)
        self._since_checkpoint += 1
        if self.checkpoint_every > 0 and self._since_checkpoint >= self.checkpoint_every:
            if self.lake is not None:
                self.lake.flush()
            self._write_checkpoint()

    def _write_checkpoint(self) -> Checkpoint:
        assert self.pipeline is not None and self.worker is not None
        snap = self.pipeline.snapshot()
        offsets: dict[str, dict[str, int]] = {}
        for (topic, part), off in self.worker.current_offsets().items():
            offsets.setdefault(topic, {})[str(part)] = off
        ckpt = Checkpoint(
            id=0,
            group=self.group,
            topic=self.topic,
            offsets=offsets,
            windows=snap["windows"],
            watermark=snap["watermark"],
            sessions=snap["sessions"],
            processed_ids=snap["processed_ids"],
            stats=snap["stats"],
        )
        t0 = time.perf_counter()
        with self.tracer.span("checkpoint", group=self.group):
            written = self.checkpoints.write(ckpt)
            self.pipeline.state.save()
            if self.transactional:
                self.sink.write_eos(self.group, json.dumps(written.to_dict()))
            else:
                self.sink.commit()
        self._ckpt_hist.observe(time.perf_counter() - t0)
        self._ckpt_total.inc(group=self.group)
        self.last_checkpoint = written
        self.checkpoint_count += 1
        self._since_checkpoint = 0
        logger.debug("wrote checkpoint id=%s offsets=%s", written.id, offsets)
        return written

    async def checkpoint_and_commit(self) -> Checkpoint | None:
        """Write checkpoint, then commit those offsets to the broker."""
        if self.pipeline is None or self.worker is None:
            return None
        written = self._write_checkpoint()
        if self.lake is not None:
            self.lake.flush()
        for (topic, part), off in self.worker.current_offsets().items():
            await self.client.commit(topic, part, off, group=self.group)
        return written

    async def run(
        self,
        *,
        limit: int = 0,
        finalize: str = "eos",
        idle_timeout_s: float = 0.0,
    ) -> dict[str, Any]:
        """
        Consume until `limit` (0 = no limit).

        finalize:
          eos         flush open windows, checkpoint, commit offsets
          checkpoint  snapshot current state without flushing windows
          none        stop without writing (used by crash tests)
        """
        assert self.worker is not None and self.pipeline is not None
        n = await self.worker.run(
            limit=limit, commit=False, idle_timeout_s=idle_timeout_s
        )
        if finalize == "eos":
            self.pipeline.flush()
            await self.checkpoint_and_commit()
        elif finalize == "checkpoint":
            await self.checkpoint_and_commit()
        elif finalize != "none":
            raise ValueError(f"unknown finalize mode: {finalize}")
        return self.stats_dict(records=n)

    def stats_dict(self, *, records: int | None = None) -> dict[str, Any]:
        assert self.pipeline is not None
        stats = self.pipeline.stats
        return {
            "records": records if records is not None else (self.worker.records_consumed if self.worker else 0),
            "events_seen": stats.events_seen,
            "purchases": stats.purchases,
            "late_events": stats.late_events,
            "dropped_late": stats.dropped_late,
            "side_output": stats.side_output,
            "windows_emitted": stats.windows_emitted,
            "windows_updated": stats.windows_updated,
            "duplicates_skipped": stats.duplicates_skipped,
            "checkpoints": self.checkpoint_count,
            "last_checkpoint_id": self.last_checkpoint.id if self.last_checkpoint else None,
            "restore_ms": self.restore_ms,
            "total_revenue": self.sink.total_revenue(),
            "lake_rows": self.lake.rows_written if self.lake else 0,
            "lake_files": self.lake.files_written if self.lake else 0,
            "graph": self.pipeline.graph.names,
            "transactional": self.transactional,
        }

    async def stop(self, *, crash: bool = False, eos: bool = False) -> None:
        """Leave the group. crash=True skips the checkpoint."""
        if not crash:
            if eos and self.pipeline is not None:
                self.pipeline.flush()
            elif self.pipeline is not None and self.worker is not None:
                await self.checkpoint_and_commit()
        else:
            self.sink.rollback()
        if self.lake is not None and not crash:
            self.lake.close()
        if self.worker is not None:
            if crash:
                self.worker._stop.set()
                self.worker.member_id = None  # skip leave + offset flush
            await self.worker.stop()
        if self._metrics_http is not None:
            await self._metrics_http.stop()
            self._metrics_http = None
        self.sink.close()
