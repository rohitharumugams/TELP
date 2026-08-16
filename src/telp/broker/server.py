"""TCP broker: topics, log, groups, optional replicas."""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Any

from telp import __version__
from telp.broker.cluster import BrokerNode, Membership, assign_replicas
from telp.broker.group import DEFAULT_SESSION_TIMEOUT_MS, GroupCoordinator
from telp.broker.offsets import OffsetStore
from telp.broker.partitioner import partition_for
from telp.broker.store import BrokerStore
from telp.metrics import Registry
from telp.metrics.http import MetricsHttpServer
from telp.protocol import err, ok
from telp.protocol.codec import ProtocolError, read_frame, write_frame
from telp.schema import SchemaError, SchemaRegistry
from telp.trace import Tracer

logger = logging.getLogger(__name__)


def encode_value(value: Any) -> bytes:
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    raise ValueError("value must be object, string, or bytes")


def decode_record(key: bytes, value: bytes) -> tuple[str, Any]:
    try:
        key_s = key.decode("utf-8")
    except UnicodeDecodeError:
        key_s = key.hex()
    try:
        val: Any = json.loads(value.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        val = value.decode("utf-8", errors="replace")
    return key_s, val


class BrokerServer:
    def __init__(
        self,
        data_dir: Path,
        host: str = "127.0.0.1",
        port: int = 9092,
        *,
        node_id: str = "local",
        join: str | None = None,
        session_timeout_ms: int = DEFAULT_SESSION_TIMEOUT_MS,
        cluster_timeout_s: float = 2.0,
        max_lag: int = 0,
        metrics_port: int | None = None,
    ) -> None:
        self.data_dir = data_dir
        self.host = host
        self.port = port
        self.node_id = node_id
        self._join = join
        self.session_timeout_ms = session_timeout_ms
        self.max_lag = max(0, int(max_lag))
        self.backpressure_rejects = 0
        self.store = BrokerStore(data_dir)
        self.schemas = SchemaRegistry(data_dir / "schemas")
        self.offsets = OffsetStore(data_dir / "offsets.json")
        self.groups = GroupCoordinator(self._partition_count)
        self.membership = Membership(
            BrokerNode(node_id=node_id, host=host, port=port),
            timeout_s=cluster_timeout_s,
        )
        self._leo: dict[tuple[str, int, str], int] = {}
        self._server: asyncio.Server | None = None
        self._reaper_task: asyncio.Task[None] | None = None
        self._cluster_task: asyncio.Task[None] | None = None
        self.metrics_port = metrics_port
        self.metrics = Registry()
        self._metrics_http: MetricsHttpServer | None = None
        self._ingested = self.metrics.counter(
            "telp_events_ingested_total",
            "Events appended",
            ["topic"],
        )
        self._fetched = self.metrics.counter(
            "telp_events_fetched_total",
            "Records returned by poll",
            ["topic"],
        )
        self._publish_errors = self.metrics.counter(
            "telp_publish_errors_total",
            "Failed publish RPCs",
            ["code"],
        )
        self._bp_rejects = self.metrics.counter(
            "telp_backpressure_rejects_total",
            "publish rejected by max_lag",
        )
        self._hw = self.metrics.gauge(
            "telp_partition_high_water",
            "next offset",
            ["topic", "partition"],
        )
        self._queue = self.metrics.gauge(
            "telp_queue_depth",
            "unconsumed records",
            ["topic", "partition"],
        )
        self._lag = self.metrics.gauge(
            "telp_consumer_lag",
            "high_water - committed",
            ["group", "topic", "partition"],
        )
        self._rebalances = self.metrics.gauge(
            "telp_rebalance_total",
            "rebalances",
            ["group"],
        )
        self._rebalance_ms = self.metrics.gauge(
            "telp_rebalance_duration_seconds",
            "last rebalance, seconds",
            ["group"],
        )
        self._max_lag_g = self.metrics.gauge(
            "telp_max_lag",
            "max_lag setting (0 = off)",
        )
        self.metrics.gauge("telp_up", "1 if running").set(1)
        self.metrics.gauge(
            "telp_build_info",
            "version",
            ["version"],
        ).set(1, version=__version__)
        self.metrics.on_collect(self._collect_gauges)
        self.tracer = Tracer()
        self._spans = self.metrics.counter(
            "telp_spans_total",
            "spans",
            ["name"],
        )

    def _partition_count(self, topic: str) -> int:
        try:
            return self.store.get_topic(topic).num_partitions
        except KeyError:
            return 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_client,
            host=self.host,
            port=self.port,
        )
        sockets = self._server.sockets or []
        if sockets:
            bound = sockets[0].getsockname()
            self.host = bound[0]
            self.port = int(bound[1])
            self.membership.self.host = self.host
            self.membership.self.port = self.port
            self.membership.upsert(self.membership.self)
        self._reaper_task = asyncio.create_task(self._reap_loop(), name="group-reaper")
        if self._join:
            await self._join_cluster()
        self._cluster_task = asyncio.create_task(self._cluster_loop(), name="cluster-hb")
        if self.metrics_port is not None:
            self._metrics_http = MetricsHttpServer(
                self.metrics, host=self.host, port=self.metrics_port
            )
            await self._metrics_http.start()
            self.metrics_port = self._metrics_http.port
        logger.info(
            "TELP broker %s listening on %s:%s max_lag=%s metrics=%s",
            self.node_id,
            self.host,
            self.port,
            self.max_lag or "off",
            f"{self.host}:{self.metrics_port}" if self.metrics_port else "off",
        )

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        for task in (self._reaper_task, self._cluster_task):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._reaper_task = None
        self._cluster_task = None
        if self._metrics_http is not None:
            await self._metrics_http.stop()
            self._metrics_http = None
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        self.store.close()

    async def _reap_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(0.5)
                self.groups.reap_expired()
        except asyncio.CancelledError:
            raise

    async def _cluster_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(0.3)
                await self._heartbeat_peers()
        except asyncio.CancelledError:
            raise

    async def _join_cluster(self) -> None:
        assert self._join is not None
        host, port_s = self._join.rsplit(":", 1)
        from telp.client import BrokerClient

        client = BrokerClient(host, int(port_s))
        try:
            resp = await asyncio.wait_for(
                client.request(
                    {
                        "op": "cluster_hello",
                        "node_id": self.node_id,
                        "host": self.host,
                        "port": self.port,
                    }
                ),
                timeout=3.0,
            )
            self._ingest_members(resp.get("members") or [])
            for t in resp.get("topics") or []:
                self._install_topic(t)
            if isinstance(resp.get("schemas"), dict):
                self.schemas.install(resp["schemas"])
        finally:
            await client.close()

    async def _heartbeat_peers(self) -> None:
        payload = {
            "op": "cluster_heartbeat",
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "members": self.membership.snapshot(),
        }
        for node in list(self.membership.peers.values()):
            if node.node_id == self.node_id:
                continue
            try:
                resp = await self._peer_request(node.node_id, payload, timeout=1.0)
                self.membership.mark_seen(node.node_id)
                self._ingest_members(resp.get("members") or [])
            except Exception:
                logger.debug("cluster heartbeat to %s failed", node.node_id)

    def _ingest_members(self, members: list[dict[str, Any]]) -> None:
        for raw in members:
            try:
                node = BrokerNode(
                    node_id=str(raw["node_id"]),
                    host=str(raw["host"]),
                    port=int(raw["port"]),
                )
            except (KeyError, TypeError, ValueError):
                continue
            self.membership.upsert(node, seen=node.node_id == self.node_id)

    def _install_topic(self, raw: dict[str, Any]) -> None:
        name = str(raw["name"])
        partitions = int(raw["partitions"])
        rf = int(raw.get("replication_factor") or 1)
        replicas: dict[int, list[str]] = {}
        for k, v in (raw.get("replicas") or {}).items():
            replicas[int(k)] = [str(x) for x in v]
        self.store.create_topic(
            name, partitions, replication_factor=rf, replicas=replicas
        )

    async def _peer_request(
        self,
        node_id: str,
        payload: dict[str, Any],
        *,
        timeout: float = 2.0,
    ) -> dict[str, Any]:
        from telp.client import BrokerClient

        node = self.membership.node(node_id)
        if node is None:
            raise KeyError(f"unknown peer {node_id}")
        async with BrokerClient(node.host, node.port) as client:
            return await asyncio.wait_for(client.request(payload), timeout=timeout)

    def leader_info(self, topic_name: str, partition: int) -> dict[str, Any] | None:
        topic = self.store.get_topic(topic_name)
        replicas = topic.replica_list(partition)
        if not replicas:
            replicas = [self.node_id]
        leader_id = self.membership.leader_for(replicas)
        if leader_id is None:
            return None
        node = self.membership.node(leader_id)
        if node is None:
            return {"node_id": leader_id}
        return {"node_id": node.node_id, "host": node.host, "port": node.port}

    def high_water(self, topic_name: str, partition: int) -> int:
        topic = self.store.get_topic(topic_name)
        replicas = topic.replica_list(partition) or [self.node_id]
        live = set(self.membership.live_ids())
        ends: list[int] = []
        for nid in replicas:
            if nid not in live:
                continue
            if nid == self.node_id:
                ends.append(topic.high_water(partition))
            elif (topic_name, partition, nid) in self._leo:
                ends.append(self._leo[(topic_name, partition, nid)])
        if not ends:
            return topic.high_water(partition)
        return min(ends)

    def _collect_gauges(self) -> None:
        self._hw.clear()
        self._queue.clear()
        self._lag.clear()
        self._rebalances.clear()
        self._rebalance_ms.clear()
        self._max_lag_g.set(self.max_lag)
        for meta in self.store.list_topics():
            for p in range(meta.partitions):
                hw = self.high_water(meta.name, p)
                self._hw.set(hw, topic=meta.name, partition=str(p))
                self._queue.set(
                    self._partition_backlog(meta.name, p),
                    topic=meta.name,
                    partition=str(p),
                )
        for name in self.groups.list_groups():
            desc = self.groups.describe(name)
            self._rebalances.set(desc.get("rebalance_count") or 0, group=name)
            self._rebalance_ms.set(
                (desc.get("last_rebalance_ms") or 0) / 1000.0, group=name
            )
            for topic_name, lags in self._group_lag(name, desc).items():
                for p, lag in enumerate(lags):
                    self._lag.set(lag, group=name, topic=topic_name, partition=str(p))

    def _live_groups_for_topic(self, topic: str) -> set[str]:
        names: set[str] = set()
        for name in self.groups.list_groups():
            desc = self.groups.describe(name)
            for member in desc.get("members") or []:
                if topic in (member.get("topics") or []):
                    names.add(name)
            for assigned in (desc.get("assignment") or {}).values():
                if topic in assigned:
                    names.add(name)
        return names

    def _partition_backlog(self, topic: str, partition: int) -> int:
        """high_water minus the oldest committed offset across groups."""
        hw = self.high_water(topic, partition)
        floors = self.offsets.committed_for(topic, partition)
        for group in self._live_groups_for_topic(topic):
            floors.append(self.offsets.get(group, topic, partition))
        floor = min(floors) if floors else 0
        return max(0, hw - floor)

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        peer = writer.get_extra_info("peername")
        logger.debug("client connected: %s", peer)
        try:
            while True:
                try:
                    req = await read_frame(reader)
                except asyncio.IncompleteReadError:
                    break
                except ProtocolError as exc:
                    await write_frame(writer, err(str(exc), code="protocol"))
                    break
                resp = await self._dispatch(req)
                await write_frame(writer, resp)
        except ConnectionResetError:
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            logger.debug("client disconnected: %s", peer)

    async def _dispatch(self, req: dict[str, Any]) -> dict[str, Any]:
        op = req.get("op")
        if not isinstance(op, str):
            return err("missing op", code="bad_request")
        try:
            if op == "ping":
                return ok(pong=True, node_id=self.node_id)
            if op == "create_topic":
                return await self._create_topic(req)
            if op == "publish":
                return await self._publish(req)
            if op == "poll":
                return self._poll(req)
            if op == "commit":
                return self._commit(req)
            if op == "fetch_committed":
                return self._fetch_committed(req)
            if op == "metadata":
                return self._metadata(req)
            if op == "join_group":
                return self._join_group(req)
            if op == "heartbeat":
                return self._heartbeat(req)
            if op == "leave_group":
                return self._leave_group(req)
            if op == "describe_group":
                return self._describe_group(req)
            if op == "cluster_hello":
                return self._cluster_hello(req)
            if op == "cluster_heartbeat":
                return self._cluster_heartbeat(req)
            if op == "cluster_create_topic":
                return self._cluster_create_topic(req)
            if op == "cluster_schema_sync":
                return self._cluster_schema_sync(req)
            if op == "replicate":
                return self._replicate_in(req)
            if op == "register_schema":
                return await self._register_schema(req)
            if op == "get_schema":
                return self._get_schema(req)
            if op == "list_subjects":
                return self._list_subjects(req)
            if op == "check_compatibility":
                return self._check_compatibility(req)
            if op == "set_compatibility":
                return await self._set_compatibility(req)
            if op == "bind_schema":
                return await self._bind_schema(req)
            return err(f"unknown op: {op}", code="bad_request")
        except SchemaError as exc:
            return err(str(exc), code=exc.code)
        except KeyError as exc:
            return err(str(exc), code="not_found")
        except ValueError as exc:
            return err(str(exc), code="bad_request")
        except Exception as exc:  # noqa: BLE001
            logger.exception("handler error for op=%s", op)
            return err(str(exc), code="internal")

    def _cluster_hello(self, req: dict[str, Any]) -> dict[str, Any]:
        self._ingest_members(
            [
                {
                    "node_id": str(req["node_id"]),
                    "host": str(req.get("host") or "127.0.0.1"),
                    "port": int(req["port"]),
                }
            ]
        )
        self.membership.mark_seen(str(req["node_id"]))
        return ok(
            members=self.membership.snapshot(),
            topics=self._topic_payloads(),
            schemas=self.schemas.snapshot(),
        )

    def _cluster_heartbeat(self, req: dict[str, Any]) -> dict[str, Any]:
        self._ingest_members(
            [
                {
                    "node_id": str(req["node_id"]),
                    "host": str(req.get("host") or "127.0.0.1"),
                    "port": int(req["port"]),
                }
            ]
        )
        self.membership.mark_seen(str(req["node_id"]))
        self._ingest_members(req.get("members") or [])
        return ok(members=self.membership.snapshot())

    def _cluster_create_topic(self, req: dict[str, Any]) -> dict[str, Any]:
        self._install_topic(req)
        return ok(topic=str(req["name"]))

    def _topic_payloads(self) -> list[dict[str, Any]]:
        out = []
        for t in self.store.list_topics():
            out.append(
                {
                    "name": t.name,
                    "partitions": t.partitions,
                    "replication_factor": t.replication_factor,
                    "replicas": {str(p): ids for p, ids in t.replicas.items()},
                }
            )
        return out

    async def _create_topic(self, req: dict[str, Any]) -> dict[str, Any]:
        name = str(req["name"])
        partitions = int(req.get("partitions", 1))
        rf = int(req.get("replication_factor") or req.get("replication") or 1)
        node_ids = self.membership.live_ids() or [self.node_id]
        replicas = assign_replicas(partitions, node_ids, rf)
        meta = self.store.create_topic(
            name,
            partitions,
            replication_factor=min(rf, len(node_ids)),
            replicas=replicas,
        )
        payload = {
            "op": "cluster_create_topic",
            "name": meta.name,
            "partitions": meta.partitions,
            "replication_factor": meta.replication_factor,
            "replicas": {str(p): ids for p, ids in meta.replicas.items()},
        }
        for nid in node_ids:
            if nid == self.node_id:
                continue
            try:
                await self._peer_request(nid, payload, timeout=2.0)
            except Exception:
                logger.warning("failed to sync topic %s to %s", name, nid)
        return ok(
            topic=meta.name,
            partitions=meta.partitions,
            replication_factor=meta.replication_factor,
            replicas={str(p): ids for p, ids in meta.replicas.items()},
        )

    def _cluster_schema_sync(self, req: dict[str, Any]) -> dict[str, Any]:
        snap = req.get("snapshot")
        if isinstance(snap, dict):
            self.schemas.install(snap)
        return ok()

    async def _replicate_schema(self) -> None:
        payload = {"op": "cluster_schema_sync", "snapshot": self.schemas.snapshot()}
        for nid in self.membership.live_ids():
            if nid == self.node_id:
                continue
            try:
                await self._peer_request(nid, payload, timeout=2.0)
            except Exception:
                logger.warning("failed to sync schemas to %s", nid)

    async def _register_schema(self, req: dict[str, Any]) -> dict[str, Any]:
        schema = req.get("schema")
        if not isinstance(schema, dict):
            return err("schema must be an object", code="bad_request")
        result = self.schemas.register(
            str(req["subject"]),
            schema,
            compatibility=str(req["compatibility"]) if req.get("compatibility") else None,
            topic=str(req["topic"]) if req.get("topic") else None,
        )
        await self._replicate_schema()
        return ok(**result)

    def _get_schema(self, req: dict[str, Any]) -> dict[str, Any]:
        version = req.get("version", "latest")
        return ok(**self.schemas.get(str(req["subject"]), version=version))

    def _list_subjects(self, _req: dict[str, Any]) -> dict[str, Any]:
        return ok(subjects=self.schemas.list_subjects())

    def _check_compatibility(self, req: dict[str, Any]) -> dict[str, Any]:
        schema = req.get("schema")
        if not isinstance(schema, dict):
            return err("schema must be an object", code="bad_request")
        return ok(**self.schemas.check(str(req["subject"]), schema))

    async def _set_compatibility(self, req: dict[str, Any]) -> dict[str, Any]:
        mode = self.schemas.set_compatibility(str(req["subject"]), str(req["compatibility"]))
        await self._replicate_schema()
        return ok(subject=str(req["subject"]), compatibility=mode)

    async def _bind_schema(self, req: dict[str, Any]) -> dict[str, Any]:
        self.schemas.bind(str(req["topic"]), str(req["subject"]))
        await self._replicate_schema()
        return ok(topic=str(req["topic"]), subject=str(req["subject"]))

    async def _publish(self, req: dict[str, Any]) -> dict[str, Any]:
        topic_name = str(req["topic"])
        key = str(req.get("key", ""))
        try:
            raw = encode_value(req.get("value"))
        except ValueError as exc:
            self._publish_errors.inc(code="bad_request")
            return err(str(exc), code="bad_request")
        topic = self.store.get_topic(topic_name)
        try:
            schema_id = self.schemas.validate_topic(topic_name, req.get("value"))
        except SchemaError as exc:
            self._publish_errors.inc(code=exc.code)
            return err(str(exc), code=exc.code)
        partition = partition_for(key, topic.num_partitions)
        replicas = topic.replica_list(partition) or [self.node_id]
        leader_id = self.membership.leader_for(replicas) or self.node_id
        if leader_id != self.node_id:
            info = self.leader_info(topic_name, partition) or {"node_id": leader_id}
            self._publish_errors.inc(code="not_leader")
            return err(
                "not leader for {}[{}]; leader={}".format(topic_name, partition, leader_id),
                code="not_leader",
                leader=info,
            )
        if self.max_lag > 0:
            lag = self._partition_backlog(topic_name, partition)
            if lag >= self.max_lag:
                self.backpressure_rejects += 1
                self._bp_rejects.inc()
                self._publish_errors.inc(code="backpressure")
                return err(
                    f"backpressure: {topic_name}[{partition:d}] lag={lag} >= max_lag={self.max_lag}",
                    code="backpressure",
                    lag=lag,
                    max_lag=self.max_lag,
                    partition=partition,
                )
        offset = topic.logs[partition].append(key.encode("utf-8"), raw)
        self._leo[(topic_name, partition, self.node_id)] = offset + 1
        self._ingested.inc(topic=topic_name)
        with self.tracer.span("publish", topic=topic_name, partition=partition):
            self._spans.inc(name="publish")
            replicated = await self._replicate_out(
                topic_name, partition, offset, key, req.get("value"), replicas
            )
        return ok(
            topic=topic_name,
            partition=partition,
            offset=offset,
            leader=self.node_id,
            replicated=replicated,
            schema_id=schema_id,
        )

    async def _replicate_out(
        self,
        topic: str,
        partition: int,
        offset: int,
        key: str,
        value: Any,
        replicas: list[str],
    ) -> int:
        acks = 1
        for nid in replicas:
            if nid == self.node_id:
                continue
            if nid not in set(self.membership.live_ids()):
                continue
            try:
                await self._peer_request(
                    nid,
                    {
                        "op": "replicate",
                        "topic": topic,
                        "partition": partition,
                        "offset": offset,
                        "key": key,
                        "value": value,
                    },
                    timeout=2.0,
                )
                self._leo[(topic, partition, nid)] = offset + 1
                acks += 1
            except Exception:
                logger.warning(
                    "replicate %s[%s] offset=%s to %s failed",
                    topic,
                    partition,
                    offset,
                    nid,
                )
        return acks

    def _replicate_in(self, req: dict[str, Any]) -> dict[str, Any]:
        topic_name = str(req["topic"])
        partition = int(req["partition"])
        offset = int(req["offset"])
        key = str(req.get("key", "")).encode("utf-8")
        try:
            raw = encode_value(req.get("value"))
        except ValueError as exc:
            return err(str(exc), code="bad_request")
        topic = self.store.get_topic(topic_name)
        applied = topic.append_at(partition, offset, key, raw)
        self._leo[(topic_name, partition, self.node_id)] = topic.high_water(partition)
        return ok(topic=topic_name, partition=partition, offset=applied)

    def _poll(self, req: dict[str, Any]) -> dict[str, Any]:
        topic_name = str(req["topic"])
        partition = int(req["partition"])
        offset = int(req.get("offset", 0))
        max_records = int(req.get("max_records", 100))
        max_records = max(1, min(max_records, 10_000))
        topic = self.store.get_topic(topic_name)
        hwm = self.high_water(topic_name, partition)
        records = topic.poll(partition, offset, max_records)
        out = []
        for rec in records:
            if rec.offset >= hwm:
                break
            key_s, value = decode_record(rec.key, rec.value)
            out.append({"offset": rec.offset, "key": key_s, "value": value})
        next_offset = out[-1]["offset"] + 1 if out else offset
        if out:
            self._fetched.inc(len(out), topic=topic_name)
        return ok(
            topic=topic_name,
            partition=partition,
            records=out,
            next_offset=next_offset,
            high_water=hwm,
        )

    def _commit(self, req: dict[str, Any]) -> dict[str, Any]:
        group = str(req.get("group", "default"))
        topic_name = str(req["topic"])
        partition = int(req["partition"])
        offset = int(req["offset"])
        topic = self.store.get_topic(topic_name)
        if partition < 0 or partition >= topic.num_partitions:
            return err(f"invalid partition {partition}", code="bad_request")
        self.offsets.commit(group, topic_name, partition, offset)
        return ok(group=group, topic=topic_name, partition=partition, offset=offset)

    def _fetch_committed(self, req: dict[str, Any]) -> dict[str, Any]:
        group = str(req.get("group", "default"))
        topic_name = str(req["topic"])
        partition = int(req["partition"])
        topic = self.store.get_topic(topic_name)
        if partition < 0 or partition >= topic.num_partitions:
            return err(f"invalid partition {partition}", code="bad_request")
        offset = self.offsets.get(group, topic_name, partition)
        return ok(
            group=group,
            topic=topic_name,
            partition=partition,
            offset=offset,
        )

    def _join_group(self, req: dict[str, Any]) -> dict[str, Any]:
        group = str(req["group"])
        topics = req.get("topics") or []
        if isinstance(topics, str):
            topics = [topics]
        topics = [str(t) for t in topics]
        member_id = req.get("member_id")
        member_id = str(member_id) if member_id else None
        timeout = int(req.get("session_timeout_ms", self.session_timeout_ms))
        result = self.groups.join(
            group,
            topics,
            member_id=member_id,
            session_timeout_ms=timeout,
        )
        return ok(**result)

    def _heartbeat(self, req: dict[str, Any]) -> dict[str, Any]:
        group = str(req["group"])
        member_id = str(req["member_id"])
        generation = int(req.get("generation", 0))
        result = self.groups.heartbeat(group, member_id, generation)
        return ok(**result)

    def _leave_group(self, req: dict[str, Any]) -> dict[str, Any]:
        group = str(req["group"])
        member_id = str(req["member_id"])
        result = self.groups.leave(group, member_id)
        return ok(**result)

    def _describe_group(self, req: dict[str, Any]) -> dict[str, Any]:
        group = str(req["group"])
        desc = self.groups.describe(group)
        lag = self._group_lag(group, desc)
        return ok(**desc, lag=lag)

    def _group_lag(self, group: str, desc: dict[str, Any]) -> dict[str, list[int]]:
        topics_seen: set[str] = set()
        for member in desc.get("members", []):
            topics_seen.update(member.get("topics", []))
        for topic_map in desc.get("assignment", {}).values():
            topics_seen.update(topic_map.keys())

        lag: dict[str, list[int]] = {}
        for topic_name in sorted(topics_seen):
            try:
                topic = self.store.get_topic(topic_name)
            except KeyError:
                continue
            lags = []
            for p in range(topic.num_partitions):
                hw = self.high_water(topic_name, p)
                committed = self.offsets.get(group, topic_name, p)
                lags.append(max(0, hw - committed))
            lag[topic_name] = lags
        return lag

    def _metadata(self, req: dict[str, Any] | None = None) -> dict[str, Any]:
        req = req or {}
        topics = []
        for t in self.store.list_topics():
            topic = self.store.get_topic(t.name)
            leaders = []
            for i in range(t.partitions):
                info = self.leader_info(t.name, i)
                leaders.append(info["node_id"] if info else None)
            topics.append(
                {
                    "name": t.name,
                    "partitions": t.partitions,
                    "replication_factor": t.replication_factor,
                    "replicas": {str(p): ids for p, ids in t.replicas.items()},
                    "leaders": leaders,
                    "high_water": [self.high_water(t.name, i) for i in range(t.partitions)],
                    "log_end": [topic.high_water(i) for i in range(t.partitions)],
                    "schema_subject": self.schemas.subject_for_topic(t.name),
                }
            )
        groups = []
        for name in self.groups.list_groups():
            desc = self.groups.describe(name)
            groups.append({**desc, "lag": self._group_lag(name, desc)})

        group_filter = req.get("group")
        if group_filter:
            groups = [g for g in groups if g["group"] == group_filter]

        return ok(
            node_id=self.node_id,
            members=self.membership.snapshot(),
            live=self.membership.live_ids(),
            topics=topics,
            groups=groups,
            schemas=self.schemas.list_subjects(),
            max_lag=self.max_lag,
            backpressure_rejects=self.backpressure_rejects,
            metrics_port=self.metrics_port,
            traces=self.tracer.snapshot(),
        )
