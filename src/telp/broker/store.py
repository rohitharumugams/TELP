"""Topics and their partitions on disk."""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from pathlib import Path

from telp.broker.log import LogRecord, PartitionLog
from telp.broker.partitioner import partition_for


@dataclass
class TopicMeta:
    name: str
    partitions: int
    replication_factor: int = 1
    replicas: dict[int, list[str]] = field(default_factory=dict)


class Topic:
    def __init__(
        self,
        name: str,
        partitions: int,
        path: Path,
        *,
        replication_factor: int = 1,
        replicas: dict[int, list[str]] | None = None,
    ) -> None:
        self.name = name
        self.num_partitions = partitions
        self.path = path
        self.replication_factor = replication_factor
        self.replicas = replicas or {p: [] for p in range(partitions)}
        self.logs = [PartitionLog(path / f"partition-{i}") for i in range(partitions)]

    def close(self) -> None:
        for log in self.logs:
            log.close()

    def replica_list(self, partition: int) -> list[str]:
        return list(self.replicas.get(partition, []))

    def publish(self, key: str, value: bytes) -> tuple[int, int]:
        part = partition_for(key, self.num_partitions)
        offset = self.logs[part].append(key.encode("utf-8"), value)
        return part, offset

    def append_at(self, partition: int, offset: int, key: bytes, value: bytes) -> int:
        if partition < 0 or partition >= self.num_partitions:
            raise ValueError(f"invalid partition {partition}")
        return self.logs[partition].append_at(offset, key, value)

    def poll(self, partition: int, offset: int, max_records: int) -> list[LogRecord]:
        if partition < 0 or partition >= self.num_partitions:
            raise ValueError(f"invalid partition {partition}")
        return self.logs[partition].read(offset, max_records)

    def high_water(self, partition: int) -> int:
        return self.logs[partition].high_water


class BrokerStore:
    """Create topics, pick leaders, look up partitions."""

    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir
        self.topics_dir = data_dir / "topics"
        self.topics_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._topics: dict[str, Topic] = {}
        self._load_existing()

    def _meta_path(self, name: str) -> Path:
        return self.topics_dir / name / "topic.json"

    def _load_existing(self) -> None:
        for meta_file in self.topics_dir.glob("*/topic.json"):
            try:
                raw = json.loads(meta_file.read_text(encoding="utf-8"))
                meta = _meta_from_dict(raw)
            except (OSError, KeyError, ValueError, json.JSONDecodeError):
                continue
            topic_dir = meta_file.parent
            self._topics[meta.name] = Topic(
                meta.name,
                meta.partitions,
                topic_dir,
                replication_factor=meta.replication_factor,
                replicas=meta.replicas,
            )

    def close(self) -> None:
        with self._lock:
            for topic in self._topics.values():
                topic.close()
            self._topics.clear()

    def create_topic(
        self,
        name: str,
        partitions: int,
        *,
        replication_factor: int = 1,
        replicas: dict[int, list[str]] | None = None,
    ) -> TopicMeta:
        if not name or "/" in name or ".." in name:
            raise ValueError("invalid topic name")
        if partitions < 1:
            raise ValueError("partitions must be >= 1")
        with self._lock:
            if name in self._topics:
                existing = self._topics[name]
                if existing.num_partitions != partitions:
                    raise ValueError(
                        f"topic {name} exists with {existing.num_partitions} partitions"
                    )
                return TopicMeta(
                    name=name,
                    partitions=existing.num_partitions,
                    replication_factor=existing.replication_factor,
                    replicas=dict(existing.replicas),
                )
            topic_dir = self.topics_dir / name
            topic_dir.mkdir(parents=True, exist_ok=True)
            replica_map = replicas or {p: [] for p in range(partitions)}
            topic = Topic(
                name,
                partitions,
                topic_dir,
                replication_factor=replication_factor,
                replicas=replica_map,
            )
            self._topics[name] = topic
            self._write_meta(topic)
            return TopicMeta(
                name=name,
                partitions=partitions,
                replication_factor=replication_factor,
                replicas=dict(replica_map),
            )

    def _write_meta(self, topic: Topic) -> None:
        payload = {
            "name": topic.name,
            "partitions": topic.num_partitions,
            "replication_factor": topic.replication_factor,
            "replicas": {str(p): ids for p, ids in topic.replicas.items()},
        }
        self._meta_path(topic.name).write_text(json.dumps(payload, indent=2), encoding="utf-8")

    def get_topic(self, name: str) -> Topic:
        with self._lock:
            if name not in self._topics:
                raise KeyError(f"unknown topic: {name}")
            return self._topics[name]

    def list_topics(self) -> list[TopicMeta]:
        with self._lock:
            return [
                TopicMeta(
                    name=t.name,
                    partitions=t.num_partitions,
                    replication_factor=t.replication_factor,
                    replicas=dict(t.replicas),
                )
                for t in sorted(self._topics.values(), key=lambda x: x.name)
            ]


def _meta_from_dict(raw: dict) -> TopicMeta:
    name = str(raw["name"])
    partitions = int(raw["partitions"])
    rf = int(raw.get("replication_factor") or 1)
    replicas: dict[int, list[str]] = {}
    raw_replicas = raw.get("replicas") or {}
    if isinstance(raw_replicas, dict):
        for k, v in raw_replicas.items():
            replicas[int(k)] = [str(x) for x in v]
    if not replicas:
        replicas = {p: [] for p in range(partitions)}
    return TopicMeta(name=name, partitions=partitions, replication_factor=rf, replicas=replicas)
