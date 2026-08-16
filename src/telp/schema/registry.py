"""JSON schema subjects on disk, copied to peers."""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Any

from telp.schema.compat import check_compatibility, parse_mode
from telp.schema.types import SchemaError, normalize_schema
from telp.schema.validate import validate


def _canonical(schema: dict[str, Any]) -> str:
    return json.dumps(normalize_schema(schema), sort_keys=True, separators=(",", ":"))


class SchemaRegistry:
    """Versions, ids, and which topic uses which subject."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.mkdir(parents=True, exist_ok=True)
        self._index_path = path / "index.json"
        self._lock = threading.RLock()
        self._next_id = 1
        self._subjects: dict[str, dict[str, Any]] = {}
        self._bindings: dict[str, str] = {}
        self._schemas: dict[int, dict[str, Any]] = {}
        self._load()

    def _load(self) -> None:
        if not self._index_path.exists():
            return
        try:
            raw = json.loads(self._index_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        self._next_id = int(raw.get("next_id") or 1)
        self._bindings = {str(k): str(v) for k, v in (raw.get("bindings") or {}).items()}
        self._schemas = {int(k): dict(v) for k, v in (raw.get("schemas") or {}).items()}
        self._subjects = {}
        for name, spec in (raw.get("subjects") or {}).items():
            versions = {int(v): int(sid) for v, sid in (spec.get("versions") or {}).items()}
            self._subjects[str(name)] = {
                "compatibility": parse_mode(str(spec.get("compatibility") or "BACKWARD")),
                "versions": versions,
            }

    def _flush(self) -> None:
        tmp = self._index_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.snapshot(), indent=2, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self._index_path)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "next_id": self._next_id,
                "bindings": dict(self._bindings),
                "schemas": {str(k): v for k, v in self._schemas.items()},
                "subjects": {
                    name: {
                        "compatibility": spec["compatibility"],
                        "versions": {str(v): sid for v, sid in spec["versions"].items()},
                    }
                    for name, spec in self._subjects.items()
                },
            }

    def install(self, payload: dict[str, Any]) -> None:
        """Overwrite local state from a peer snapshot."""
        with self._lock:
            self._next_id = int(payload.get("next_id") or 1)
            self._bindings = {str(k): str(v) for k, v in (payload.get("bindings") or {}).items()}
            self._schemas = {int(k): dict(v) for k, v in (payload.get("schemas") or {}).items()}
            self._subjects = {}
            for name, spec in (payload.get("subjects") or {}).items():
                versions = {int(v): int(sid) for v, sid in (spec.get("versions") or {}).items()}
                self._subjects[str(name)] = {
                    "compatibility": parse_mode(str(spec.get("compatibility") or "BACKWARD")),
                    "versions": versions,
                }
            self._flush()

    def set_compatibility(self, subject: str, mode: str) -> str:
        mode = parse_mode(mode)
        with self._lock:
            spec = self._subjects.setdefault(
                subject, {"compatibility": mode, "versions": {}}
            )
            spec["compatibility"] = mode
            self._flush()
            return mode

    def bind(self, topic: str, subject: str) -> None:
        if not topic or not subject:
            raise SchemaError("topic and subject are required", code="bad_request")
        with self._lock:
            if subject not in self._subjects or not self._subjects[subject]["versions"]:
                raise SchemaError(f"unknown subject: {subject}", code="not_found")
            self._bindings[topic] = subject
            self._flush()

    def subject_for_topic(self, topic: str) -> str | None:
        with self._lock:
            return self._bindings.get(topic)

    def register(
        self,
        subject: str,
        schema: dict[str, Any],
        *,
        compatibility: str | None = None,
        topic: str | None = None,
    ) -> dict[str, Any]:
        if not subject:
            raise SchemaError("subject is required", code="bad_request")
        normalized = normalize_schema(schema)
        fingerprint = _canonical(normalized)
        with self._lock:
            spec = self._subjects.get(subject)
            if spec is None:
                spec = {
                    "compatibility": parse_mode(compatibility or "BACKWARD"),
                    "versions": {},
                }
                self._subjects[subject] = spec
            elif compatibility:
                spec["compatibility"] = parse_mode(compatibility)

            versions: dict[int, int] = spec["versions"]
            for version in sorted(versions):
                sid = versions[version]
                if _canonical(self._schemas[sid]) == fingerprint:
                    if topic:
                        self._bindings[topic] = subject
                        self._flush()
                    return {
                        "subject": subject,
                        "version": version,
                        "schema_id": sid,
                        "id": sid,
                        "schema": self._schemas[sid],
                        "compatibility": spec["compatibility"],
                        "idempotent": True,
                    }

            if versions:
                latest_ver = max(versions)
                latest = self._schemas[versions[latest_ver]]
                check_compatibility(latest, normalized, spec["compatibility"])

            schema_id = self._next_id
            self._next_id += 1
            version = (max(versions) + 1) if versions else 1
            versions[version] = schema_id
            self._schemas[schema_id] = normalized
            if topic:
                self._bindings[topic] = subject
            self._flush()
            return {
                "subject": subject,
                "version": version,
                "schema_id": schema_id,
                "id": schema_id,
                "schema": normalized,
                "compatibility": spec["compatibility"],
                "idempotent": False,
            }

    def get(self, subject: str, version: int | str = "latest") -> dict[str, Any]:
        with self._lock:
            spec = self._subjects.get(subject)
            if spec is None or not spec["versions"]:
                raise SchemaError(f"unknown subject: {subject}", code="not_found")
            versions: dict[int, int] = spec["versions"]
            if version in ("latest", None, ""):
                ver = max(versions)
            else:
                ver = int(version)
            if ver not in versions:
                raise SchemaError(f"unknown version {ver} for {subject}", code="not_found")
            sid = versions[ver]
            return {
                "subject": subject,
                "version": ver,
                "schema_id": sid,
                "id": sid,
                "schema": self._schemas[sid],
                "compatibility": spec["compatibility"],
            }

    def list_subjects(self) -> list[dict[str, Any]]:
        with self._lock:
            out = []
            for name, spec in sorted(self._subjects.items()):
                versions = spec["versions"]
                out.append(
                    {
                        "subject": name,
                        "compatibility": spec["compatibility"],
                        "versions": sorted(versions),
                        "latest": max(versions) if versions else None,
                    }
                )
            return out

    def check(self, subject: str, schema: dict[str, Any]) -> dict[str, Any]:
        normalized = normalize_schema(schema)
        with self._lock:
            spec = self._subjects.get(subject)
            if spec is None or not spec["versions"]:
                return {"compatible": True, "compatibility": "NONE", "is_first": True}
            latest = self._schemas[spec["versions"][max(spec["versions"])]]
            check_compatibility(latest, normalized, spec["compatibility"])
            return {
                "compatible": True,
                "compatibility": spec["compatibility"],
                "is_first": False,
            }

    def validate_topic(self, topic: str, value: Any) -> int | None:
        """If the topic is bound, validate `value`. Returns schema_id or None."""
        with self._lock:
            subject = self._bindings.get(topic)
            if subject is None:
                return None
            spec = self._subjects.get(subject)
            if spec is None or not spec["versions"]:
                return None
            sid = spec["versions"][max(spec["versions"])]
            schema = self._schemas[sid]
        if not isinstance(value, dict):
            raise SchemaError("bound topics require a JSON object value", code="invalid_schema")
        validate(schema, value)
        return sid
