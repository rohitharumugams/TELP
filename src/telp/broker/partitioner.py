"""Hash a key onto a partition."""

from __future__ import annotations

import hashlib


def partition_for(key: str | bytes, num_partitions: int) -> int:
    if num_partitions <= 0:
        raise ValueError("num_partitions must be > 0")
    raw = key.encode("utf-8") if isinstance(key, str) else key
    digest = hashlib.md5(raw, usedforsecurity=False).digest()
    return int.from_bytes(digest[:4], "big") % num_partitions
