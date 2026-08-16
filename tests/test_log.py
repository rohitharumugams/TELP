"""Append-only log."""

from __future__ import annotations

from pathlib import Path

from telp.broker.log import PartitionLog
from telp.broker.partitioner import partition_for


def test_partition_for_stable() -> None:
    assert partition_for("u_1", 8) == partition_for("u_1", 8)
    assert partition_for(b"u_1", 8) == partition_for("u_1", 8)
    parts = {partition_for(f"u_{i}", 4) for i in range(200)}
    assert parts == {0, 1, 2, 3}


def test_append_and_read(tmp_path: Path) -> None:
    log = PartitionLog(tmp_path / "p0", segment_max_bytes=1024, index_interval=2)
    offsets = []
    for i in range(20):
        offsets.append(log.append(f"k{i}".encode(), f"v{i}".encode()))
    assert offsets == list(range(20))
    assert log.high_water == 20

    recs = log.read(0, 5)
    assert [r.offset for r in recs] == [0, 1, 2, 3, 4]
    assert recs[0].key == b"k0"
    assert recs[0].value == b"v0"

    recs = log.read(17, 10)
    assert [r.offset for r in recs] == [17, 18, 19]
    log.close()


def test_segment_rotation(tmp_path: Path) -> None:
    log = PartitionLog(tmp_path / "p0", segment_max_bytes=80, index_interval=1)
    for i in range(30):
        log.append(b"key", f"value-{i}".encode())
    assert len(list((tmp_path / "p0").glob("segment-*.log"))) > 1
    recs = log.read(0, 100)
    assert len(recs) == 30
    assert [r.offset for r in recs] == list(range(30))
    log.close()


def test_recover_after_reopen(tmp_path: Path) -> None:
    path = tmp_path / "p0"
    log = PartitionLog(path, segment_max_bytes=10_000, index_interval=4)
    for i in range(10):
        log.append(b"k", f"v{i}".encode())
    log.close()

    log2 = PartitionLog(path, segment_max_bytes=10_000, index_interval=4)
    assert log2.high_water == 10
    off = log2.append(b"k", b"v10")
    assert off == 10
    recs = log2.read(8, 10)
    assert [r.offset for r in recs] == [8, 9, 10]
    log2.close()


def test_truncate_torn_write(tmp_path: Path) -> None:
    path = tmp_path / "p0"
    log = PartitionLog(path, segment_max_bytes=10_000, index_interval=1)
    log.append(b"k", b"good")
    log.close()

    # append torn bytes to segment file
    seg = next(path.glob("segment-*.log"))
    with seg.open("ab") as fp:
        fp.write(b"\x00\x01\x02\x03torn")

    log2 = PartitionLog(path)
    assert log2.high_water == 1
    recs = log2.read(0, 10)
    assert len(recs) == 1
    assert recs[0].value == b"good"
    log2.close()
