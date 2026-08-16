"""SQLite for windows, Parquet for raw events."""

from telp.sink.parquet import ParquetSink
from telp.sink.sqlite import MetricsSink

__all__ = ["MetricsSink", "ParquetSink"]
