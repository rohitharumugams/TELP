"""Object properties, required, string/number/integer/boolean/array."""

from __future__ import annotations

from typing import Any


class SchemaError(Exception):
    def __init__(self, message: str, code: str = "schema_error") -> None:
        super().__init__(message)
        self.code = code


class IncompatibleSchemaError(SchemaError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="incompatible")


class InvalidPayloadError(SchemaError):
    def __init__(self, message: str, path: str = "") -> None:
        super().__init__(message, code="invalid_schema")
        self.path = path


COMPAT_MODES = ("NONE", "BACKWARD", "FORWARD", "FULL")
PRIMITIVE_TYPES = ("string", "number", "integer", "boolean", "object", "array", "null")


def normalize_schema(schema: Any) -> dict[str, Any]:
    if not isinstance(schema, dict):
        raise SchemaError("schema must be a JSON object", code="bad_schema")
    stype = schema.get("type", "object")
    if stype not in PRIMITIVE_TYPES:
        raise SchemaError(f"unsupported type: {stype}", code="bad_schema")
    props = schema.get("properties") or {}
    if not isinstance(props, dict):
        raise SchemaError("properties must be an object", code="bad_schema")
    required = schema.get("required") or []
    if not isinstance(required, list) or any(not isinstance(x, str) for x in required):
        raise SchemaError("required must be a list of strings", code="bad_schema")
    additional = schema.get("additionalProperties", True)
    if not isinstance(additional, bool):
        raise SchemaError("additionalProperties must be a boolean", code="bad_schema")
    out: dict[str, Any] = {
        "type": stype,
        "additionalProperties": additional,
    }
    if stype == "object":
        out["properties"] = {str(k): normalize_schema(v) for k, v in props.items()}
        out["required"] = [str(x) for x in required]
    return out


def type_accepts(reader: str, writer: str) -> bool:
    """Whether a value of type `writer` is ok for a field declared `reader`."""
    if reader == writer:
        return True
    return reader == "number" and writer == "integer"
