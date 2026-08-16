"""Default schema for generated events."""

from __future__ import annotations

from typing import Any

EVENT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": True,
    "required": ["event_id", "event_type", "user_id"],
    "properties": {
        "event_id": {"type": "string"},
        "event_type": {"type": "string"},
        "user_id": {"type": "string"},
        "session_id": {"type": "string"},
        "timestamp": {"type": "integer"},
        "arrival_time": {"type": "integer"},
        "region": {"type": "string"},
        "payload": {"type": "object", "additionalProperties": True},
    },
}

BUILTINS = {"event": EVENT_SCHEMA}
