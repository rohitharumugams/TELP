"""JSON schema registry."""

from telp.schema.compat import check_compatibility, parse_mode
from telp.schema.event import BUILTINS, EVENT_SCHEMA
from telp.schema.registry import SchemaRegistry
from telp.schema.types import (
    COMPAT_MODES,
    IncompatibleSchemaError,
    InvalidPayloadError,
    SchemaError,
)
from telp.schema.validate import validate

__all__ = [
    "BUILTINS",
    "COMPAT_MODES",
    "EVENT_SCHEMA",
    "IncompatibleSchemaError",
    "InvalidPayloadError",
    "SchemaError",
    "SchemaRegistry",
    "check_compatibility",
    "parse_mode",
    "validate",
]
