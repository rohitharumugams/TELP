"""ok() / error() helpers for broker replies."""

from __future__ import annotations

from typing import Any


OPS = frozenset(
    {
        "ping",
        "create_topic",
        "publish",
        "poll",
        "commit",
        "fetch_committed",
        "metadata",
        "join_group",
        "heartbeat",
        "leave_group",
        "describe_group",
        "cluster_hello",
        "cluster_heartbeat",
        "cluster_create_topic",
        "replicate",
        "register_schema",
        "get_schema",
        "list_subjects",
        "check_compatibility",
        "set_compatibility",
        "bind_schema",
    }
)


def ok(**fields: Any) -> dict[str, Any]:
    return {"ok": True, **fields}


def err(message: str, code: str = "error", **fields: Any) -> dict[str, Any]:
    return {"ok": False, "error": message, "code": code, **fields}
