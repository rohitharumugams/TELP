"""Schema registry and publish validation."""

from __future__ import annotations

from pathlib import Path

import pytest

from telp.broker.server import BrokerServer
from telp.client import BrokerClient, BrokerError
from telp.schema import (
    EVENT_SCHEMA,
    IncompatibleSchemaError,
    InvalidPayloadError,
    SchemaRegistry,
    check_compatibility,
    validate,
)

V1 = {
    "type": "object",
    "additionalProperties": True,
    "required": ["event_id", "event_type"],
    "properties": {
        "event_id": {"type": "string"},
        "event_type": {"type": "string"},
        "region": {"type": "string"},
    },
}

V2_OPTIONAL_USER = {
    "type": "object",
    "additionalProperties": True,
    "required": ["event_id", "event_type"],
    "properties": {
        "event_id": {"type": "string"},
        "event_type": {"type": "string"},
        "region": {"type": "string"},
        "user_id": {"type": "string"},
    },
}

V2_REQUIRE_USER = {
    "type": "object",
    "additionalProperties": True,
    "required": ["event_id", "event_type", "user_id"],
    "properties": {
        "event_id": {"type": "string"},
        "event_type": {"type": "string"},
        "user_id": {"type": "string"},
    },
}


def test_validate_event_schema() -> None:
    validate(EVENT_SCHEMA, {"event_id": "e1", "event_type": "purchase", "user_id": "u_1"})
    with pytest.raises(InvalidPayloadError, match="missing required"):
        validate(EVENT_SCHEMA, {"event_id": "e1"})
    with pytest.raises(InvalidPayloadError, match="expected string"):
        validate(EVENT_SCHEMA, {"event_id": 1, "event_type": "x", "user_id": "u"})


def test_backward_allows_optional_field() -> None:
    check_compatibility(V1, V2_OPTIONAL_USER, "BACKWARD")


def test_backward_rejects_new_required_field() -> None:
    with pytest.raises(IncompatibleSchemaError, match="cannot require 'user_id'"):
        check_compatibility(V1, V2_REQUIRE_USER, "BACKWARD")


def test_forward_rejects_dropping_required_field() -> None:
    with pytest.raises(IncompatibleSchemaError, match="FORWARD"):
        check_compatibility(V2_REQUIRE_USER, V1, "FORWARD")


def test_full_requires_both_directions() -> None:
    check_compatibility(V1, V2_OPTIONAL_USER, "FULL")
    with pytest.raises(IncompatibleSchemaError):
        check_compatibility(V1, V2_REQUIRE_USER, "FULL")


def test_none_allows_anything() -> None:
    check_compatibility(V1, V2_REQUIRE_USER, "NONE")


def test_integer_to_number_is_backward() -> None:
    old = {
        "type": "object",
        "required": ["n"],
        "properties": {"n": {"type": "integer"}},
    }
    new = {
        "type": "object",
        "required": ["n"],
        "properties": {"n": {"type": "number"}},
    }
    check_compatibility(old, new, "BACKWARD")
    with pytest.raises(IncompatibleSchemaError):
        check_compatibility(old, new, "FORWARD")


def test_registry_idempotent_and_durable(tmp_path: Path) -> None:
    store = SchemaRegistry(tmp_path / "schemas")
    first = store.register("purchases-value", V1, topic="purchases")
    again = store.register("purchases-value", V1)
    assert again["idempotent"] is True
    assert again["schema_id"] == first["schema_id"]
    store.register("purchases-value", V2_OPTIONAL_USER)
    with pytest.raises(IncompatibleSchemaError):
        store.register("purchases-value", V2_REQUIRE_USER)

    reloaded = SchemaRegistry(tmp_path / "schemas")
    got = reloaded.get("purchases-value")
    assert got["version"] == 2
    assert reloaded.subject_for_topic("purchases") == "purchases-value"


@pytest.fixture
async def broker(tmp_path: Path):
    server = BrokerServer(data_dir=tmp_path / "broker", host="127.0.0.1", port=0)
    await server.start()
    port = server.port
    yield server, port
    await server.stop()


@pytest.mark.asyncio
async def test_publish_rejected_until_payload_matches(broker) -> None:
    _server, port = broker
    async with BrokerClient("127.0.0.1", port) as client:
        await client.create_topic("purchases", partitions=1)
        await client.register_schema(
            "purchases-value", EVENT_SCHEMA, topic="purchases", compatibility="BACKWARD"
        )
        ok = await client.publish(
            "purchases",
            "u_1",
            {"event_id": "e1", "event_type": "purchase", "user_id": "u_1"},
        )
        assert ok["schema_id"] == 1
        with pytest.raises(BrokerError, match="missing required") as exc:
            await client.publish("purchases", "u_1", {"event_id": "e2"})
        assert exc.value.code == "invalid_schema"


@pytest.mark.asyncio
async def test_incompatible_register_over_tcp(broker) -> None:
    _server, port = broker
    async with BrokerClient("127.0.0.1", port) as client:
        await client.register_schema("evt", V1, compatibility="BACKWARD")
        with pytest.raises(BrokerError) as exc:
            await client.register_schema("evt", V2_REQUIRE_USER)
        assert exc.value.code == "incompatible"
        check = await client.check_compatibility("evt", V2_OPTIONAL_USER)
        assert check["compatible"] is True
        listed = await client.list_subjects()
        assert listed["subjects"][0]["subject"] == "evt"
