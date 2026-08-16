"""Append-only log + sparse offset index, one partition."""

from __future__ import annotations

import os
import struct
from dataclasses import dataclass
from pathlib import Path

# on-disk record: offset(u64) key_len(u32) val_len(u32) key val
RECORD_HEADER = struct.Struct("!QII")
# index entry: offset(u64) file_pos(u64)
INDEX_ENTRY = struct.Struct("!QQ")

DEFAULT_SEGMENT_MAX_BYTES = 64 * 1024 * 1024
DEFAULT_INDEX_INTERVAL = 16


@dataclass(frozen=True)
class LogRecord:
    offset: int
    key: bytes
    value: bytes


class PartitionLog:
    """One partition's log on disk."""

    def __init__(
        self,
        path: Path,
        *,
        segment_max_bytes: int = DEFAULT_SEGMENT_MAX_BYTES,
        index_interval: int = DEFAULT_INDEX_INTERVAL,
    ) -> None:
        self.path = path
        self.segment_max_bytes = segment_max_bytes
        self.index_interval = index_interval
        self.path.mkdir(parents=True, exist_ok=True)

        self._segments: list[int] = []  # base offsets
        self._active_base = 0
        self._active_file: Path | None = None
        self._active_index: Path | None = None
        self._fp = None
        self._index_fp = None
        self._next_offset = 0
        self._records_since_index = 0
        self._active_size = 0

        self._recover()

    @property
    def next_offset(self) -> int:
        return self._next_offset

    @property
    def high_water(self) -> int:
        """Next offset that will be written (exclusive end)."""
        return self._next_offset

    def close(self) -> None:
        if self._fp is not None:
            self._fp.flush()
            os.fsync(self._fp.fileno())
            self._fp.close()
            self._fp = None
        if self._index_fp is not None:
            self._index_fp.flush()
            os.fsync(self._index_fp.fileno())
            self._index_fp.close()
            self._index_fp = None

    def append(self, key: bytes, value: bytes) -> int:
        if self._fp is None:
            self._open_segment(self._next_offset, create=True)

        size_needed = RECORD_HEADER.size + len(key) + len(value)
        if self._active_size > 0 and self._active_size + size_needed > self.segment_max_bytes:
            self._rotate()

        offset = self._next_offset
        pos = self._fp.tell()
        self._fp.write(RECORD_HEADER.pack(offset, len(key), len(value)))
        self._fp.write(key)
        self._fp.write(value)
        self._fp.flush()
        os.fsync(self._fp.fileno())

        if self._records_since_index == 0:
            self._write_index(offset, pos)
        self._records_since_index = (self._records_since_index + 1) % self.index_interval

        self._active_size += size_needed
        self._next_offset = offset + 1
        return offset

    def append_at(self, offset: int, key: bytes, value: bytes) -> int:
        """Append from a leader. No-op if we already have this offset."""
        if offset < self._next_offset:
            return offset
        if offset != self._next_offset:
            raise ValueError(
                f"replica gap: expected offset {self._next_offset}, got {offset}"
            )
        return self.append(key, value)

    def read(self, start_offset: int, max_records: int) -> list[LogRecord]:
        if max_records <= 0:
            return []
        if start_offset >= self._next_offset:
            return []
        if start_offset < 0:
            raise ValueError("start_offset must be >= 0")

        records: list[LogRecord] = []
        segment_base = self._find_segment(start_offset)
        while segment_base is not None and len(records) < max_records:
            path = self._segment_path(segment_base)
            file_pos = self._lookup_index(segment_base, start_offset if not records else segment_base)
            with path.open("rb") as fp:
                fp.seek(file_pos)
                while len(records) < max_records:
                    header = fp.read(RECORD_HEADER.size)
                    if len(header) < RECORD_HEADER.size:
                        break
                    offset, key_len, val_len = RECORD_HEADER.unpack(header)
                    key = fp.read(key_len)
                    value = fp.read(val_len)
                    if len(key) < key_len or len(value) < val_len:
                        break
                    if offset < start_offset:
                        continue
                    records.append(LogRecord(offset=offset, key=key, value=value))
                    if offset + 1 >= self._next_offset:
                        return records
            # advance to next segment
            idx = self._segments.index(segment_base)
            if idx + 1 >= len(self._segments):
                break
            segment_base = self._segments[idx + 1]
            start_offset = max(start_offset, segment_base)
        return records

    # --- recovery / segments -------------------------------------------------

    def _recover(self) -> None:
        bases: list[int] = []
        for path in sorted(self.path.glob("segment-*.log")):
            try:
                base = int(path.stem.split("-", 1)[1])
            except (IndexError, ValueError):
                continue
            bases.append(base)
        bases.sort()
        self._segments = bases

        if not self._segments:
            self._open_segment(0, create=True)
            return

        # scan last segment to find next offset and repair partial tail
        last_base = self._segments[-1]
        last_path = self._segment_path(last_base)
        next_offset = last_base
        valid_end = 0
        with last_path.open("rb") as fp:
            while True:
                pos = fp.tell()
                header = fp.read(RECORD_HEADER.size)
                if len(header) < RECORD_HEADER.size:
                    break
                offset, key_len, val_len = RECORD_HEADER.unpack(header)
                needed = key_len + val_len
                body = fp.read(needed)
                if len(body) < needed:
                    break
                next_offset = offset + 1
                valid_end = fp.tell()

        # truncate torn write if any
        size = last_path.stat().st_size
        if valid_end < size:
            with last_path.open("r+b") as fp:
                fp.truncate(valid_end)

        self._next_offset = next_offset
        self._open_segment(last_base, create=False)
        self._active_size = valid_end
        # last index point is stale after a new segment; reset the counter
        self._records_since_index = 0

    def _open_segment(self, base_offset: int, *, create: bool) -> None:
        self.close()
        if base_offset not in self._segments:
            self._segments.append(base_offset)
            self._segments.sort()
        self._active_base = base_offset
        self._active_file = self._segment_path(base_offset)
        self._active_index = self._index_path(base_offset)
        mode = "ab" if self._active_file.exists() and not create else "wb"
        # reopen for append
        if self._active_file.exists() and not create:
            mode = "ab"
            index_mode = "ab"
        else:
            mode = "wb"
            index_mode = "wb"
            self._active_file.parent.mkdir(parents=True, exist_ok=True)

        self._fp = self._active_file.open(mode)
        self._index_fp = self._active_index.open(index_mode)
        self._active_size = self._active_file.stat().st_size
        self._records_since_index = 0

    def _rotate(self) -> None:
        self._open_segment(self._next_offset, create=True)

    def _segment_path(self, base: int) -> Path:
        return self.path / f"segment-{base:06d}.log"

    def _index_path(self, base: int) -> Path:
        return self.path / f"segment-{base:06d}.index"

    def _write_index(self, offset: int, file_pos: int) -> None:
        assert self._index_fp is not None
        self._index_fp.write(INDEX_ENTRY.pack(offset, file_pos))
        self._index_fp.flush()

    def _find_segment(self, offset: int) -> int | None:
        if not self._segments:
            return None
        chosen = self._segments[0]
        for base in self._segments:
            if base <= offset:
                chosen = base
            else:
                break
        if offset >= self._next_offset:
            return None
        return chosen

    def _lookup_index(self, segment_base: int, target_offset: int) -> int:
        """Nearest indexed position at or before target_offset."""
        index_path = self._index_path(segment_base)
        best_pos = 0
        if not index_path.exists():
            return best_pos
        with index_path.open("rb") as fp:
            while True:
                raw = fp.read(INDEX_ENTRY.size)
                if len(raw) < INDEX_ENTRY.size:
                    break
                offset, pos = INDEX_ENTRY.unpack(raw)
                if offset <= target_offset:
                    best_pos = pos
                else:
                    break
        return best_pos
