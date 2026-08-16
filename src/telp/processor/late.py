"""DROP / UPDATE / SIDE_OUTPUT."""

from __future__ import annotations

from enum import Enum


class LatePolicy(str, Enum):
    DROP = "DROP"
    UPDATE = "UPDATE"
    SIDE_OUTPUT = "SIDE_OUTPUT"

    @classmethod
    def parse(cls, value: str) -> LatePolicy:
        return cls(value.upper())
