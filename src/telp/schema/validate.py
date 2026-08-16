"""Check an event against a small JSON Schema subset."""

from __future__ import annotations

from typing import Any

from telp.schema.types import InvalidPayloadError, normalize_schema


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def validate(schema: dict[str, Any], value: Any, *, path: str = "$") -> None:
    spec = normalize_schema(schema)
    _check(spec, value, path)


def _check(spec: dict[str, Any], value: Any, path: str) -> None:
    expected = spec["type"]
    if expected == "null":
        if value is not None:
            raise InvalidPayloadError(f"{path}: expected null", path)
        return
    if expected == "string":
        if not isinstance(value, str):
            raise InvalidPayloadError(f"{path}: expected string", path)
        return
    if expected == "integer":
        if not _is_int(value):
            raise InvalidPayloadError(f"{path}: expected integer", path)
        return
    if expected == "number":
        if not _is_number(value):
            raise InvalidPayloadError(f"{path}: expected number", path)
        return
    if expected == "boolean":
        if not isinstance(value, bool):
            raise InvalidPayloadError(f"{path}: expected boolean", path)
        return
    if expected == "array":
        if not isinstance(value, list):
            raise InvalidPayloadError(f"{path}: expected array", path)
        return
    # object
    if not isinstance(value, dict):
        raise InvalidPayloadError(f"{path}: expected object", path)
    props: dict[str, Any] = spec.get("properties") or {}
    required: list[str] = spec.get("required") or []
    for field in required:
        if field not in value:
            raise InvalidPayloadError(f"{path}: missing required field '{field}'", path)
    extra = set(value) - set(props)
    if extra and not spec.get("additionalProperties", True):
        raise InvalidPayloadError(
            f"{path}: unexpected fields {sorted(extra)}",
            path,
        )
    for field, child in props.items():
        if field not in value:
            continue
        child_path = f"{path}.{field}" if path != "$" else field
        _check(child, value[field], child_path)
