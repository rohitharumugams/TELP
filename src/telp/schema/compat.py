"""BACKWARD / FORWARD / FULL / NONE checks."""

from __future__ import annotations

from typing import Any

from telp.schema.types import (
    COMPAT_MODES,
    IncompatibleSchemaError,
    SchemaError,
    normalize_schema,
    type_accepts,
)


def parse_mode(value: str) -> str:
    mode = value.upper()
    if mode not in COMPAT_MODES:
        raise SchemaError(f"unknown compatibility: {value}", code="bad_request")
    return mode


def check_compatibility(previous: dict[str, Any], candidate: dict[str, Any], mode: str) -> None:
    """Raise if `candidate` is not compatible with `previous` under `mode`."""
    mode = parse_mode(mode)
    if mode == "NONE":
        return
    old = normalize_schema(previous)
    new = normalize_schema(candidate)
    problems: list[str] = []
    if mode in ("BACKWARD", "FULL"):
        problems.extend(_reader_can_read_writer(reader=new, writer=old, label="BACKWARD"))
    if mode in ("FORWARD", "FULL"):
        problems.extend(_reader_can_read_writer(reader=old, writer=new, label="FORWARD"))
    if problems:
        raise IncompatibleSchemaError("; ".join(problems))


def _reader_can_read_writer(
    *,
    reader: dict[str, Any],
    writer: dict[str, Any],
    label: str,
    path: str = "$",
) -> list[str]:
    """Can a reader of `reader` decode a value written as `writer`?"""
    problems: list[str] = []
    if not type_accepts(reader["type"], writer["type"]):
        problems.append(
            f"{label} {path}: type {writer['type']} is not readable as {reader['type']}"
        )
        return problems
    if reader["type"] != "object":
        return problems

    reader_props: dict[str, Any] = reader.get("properties") or {}
    writer_props: dict[str, Any] = writer.get("properties") or {}
    reader_req = set(reader.get("required") or [])
    writer_req = set(writer.get("required") or [])
    writer_fields = set(writer_props)

    # New required field: old writers wouldn't have it.
    for field in sorted(reader_req - writer_req):
        problems.append(
            f"{label} {path}: cannot require '{field}' (missing from prior required set)"
        )

    if not reader.get("additionalProperties", True):
        extras = writer_fields - set(reader_props)
        if extras:
            problems.append(
                f"{label} {path}: reader forbids additional fields {sorted(extras)}"
            )

    for field, child_reader in reader_props.items():
        if field not in writer_props:
            continue
        child_path = f"{path}.{field}" if path != "$" else field
        problems.extend(
            _reader_can_read_writer(
                reader=child_reader,
                writer=writer_props[field],
                label=label,
                path=child_path,
            )
        )
    return problems
