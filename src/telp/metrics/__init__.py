"""Counters, gauges, histograms as Prometheus text. No extra package."""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterable
from typing import Any

DEFAULT_BUCKETS = (
    0.0005,
    0.001,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
)


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _label_text(names: tuple[str, ...], values: tuple[str, ...]) -> str:
    if not names:
        return ""
    inner = ",".join(f'{n}="{_escape(v)}"' for n, v in zip(names, values, strict=True))
    return "{" + inner + "}"


class Counter:
    def __init__(self, name: str, help: str, labelnames: tuple[str, ...] = ()) -> None:
        self.name = name
        self.help = help
        self.labelnames = labelnames
        self._lock = threading.Lock()
        self._values: dict[tuple[str, ...], float] = {}

    def inc(self, amount: float = 1.0, **labels: Any) -> None:
        key = tuple(str(labels.get(n, "")) for n in self.labelnames)
        with self._lock:
            self._values[key] = self._values.get(key, 0.0) + float(amount)

    def get(self, **labels: Any) -> float:
        key = tuple(str(labels.get(n, "")) for n in self.labelnames)
        with self._lock:
            return self._values.get(key, 0.0)

    def samples(self) -> list[tuple[tuple[str, ...], float]]:
        with self._lock:
            return list(self._values.items())


class Gauge:
    def __init__(self, name: str, help: str, labelnames: tuple[str, ...] = ()) -> None:
        self.name = name
        self.help = help
        self.labelnames = labelnames
        self._lock = threading.Lock()
        self._values: dict[tuple[str, ...], float] = {}

    def set(self, value: float, **labels: Any) -> None:
        key = tuple(str(labels.get(n, "")) for n in self.labelnames)
        with self._lock:
            self._values[key] = float(value)

    def get(self, **labels: Any) -> float:
        key = tuple(str(labels.get(n, "")) for n in self.labelnames)
        with self._lock:
            return self._values.get(key, 0.0)

    def clear(self) -> None:
        with self._lock:
            self._values.clear()

    def samples(self) -> list[tuple[tuple[str, ...], float]]:
        with self._lock:
            return list(self._values.items())


class Histogram:
    def __init__(
        self,
        name: str,
        help: str,
        labelnames: tuple[str, ...] = (),
        buckets: tuple[float, ...] = DEFAULT_BUCKETS,
    ) -> None:
        self.name = name
        self.help = help
        self.labelnames = labelnames
        self.buckets = buckets
        self._lock = threading.Lock()
        self._data: dict[tuple[str, ...], tuple[list[int], float, int]] = {}

    def observe(self, value: float, **labels: Any) -> None:
        key = tuple(str(labels.get(n, "")) for n in self.labelnames)
        v = float(value)
        with self._lock:
            counts, total, n = self._data.get(key, ([0] * len(self.buckets), 0.0, 0))
            counts = list(counts)
            for i, bound in enumerate(self.buckets):
                if v <= bound:
                    counts[i] += 1
            self._data[key] = (counts, total + v, n + 1)

    def render_lines(self) -> list[str]:
        lines = [
            f"# HELP {self.name} {self.help}",
            f"# TYPE {self.name} histogram",
        ]
        with self._lock:
            items = list(self._data.items())
        for key, (counts, total, n) in sorted(items):
            base = _label_text(self.labelnames, key)
            cumulative = 0
            for bound, c in zip(self.buckets, counts, strict=True):
                cumulative += c
                le = _label_text(
                    self.labelnames + ("le",),
                    key + (str(bound),),
                )
                lines.append(f"{self.name}_bucket{le} {cumulative}")
            inf = _label_text(self.labelnames + ("le",), key + ("+Inf",))
            lines.append(f"{self.name}_bucket{inf} {n}")
            if base:
                lines.append(f"{self.name}_sum{base} {total}")
                lines.append(f"{self.name}_count{base} {n}")
            else:
                lines.append(f"{self.name}_sum {total}")
                lines.append(f"{self.name}_count {n}")
        return lines


class Registry:
    def __init__(self) -> None:
        self._metrics: dict[str, Counter | Gauge | Histogram] = {}
        self._collectors: list[Callable[[], None]] = []

    def on_collect(self, fn: Callable[[], None]) -> None:
        self._collectors.append(fn)

    def counter(self, name: str, help: str, labelnames: Iterable[str] = ()) -> Counter:
        existing = self._metrics.get(name)
        if isinstance(existing, Counter):
            return existing
        metric = Counter(name, help, tuple(labelnames))
        self._metrics[name] = metric
        return metric

    def gauge(self, name: str, help: str, labelnames: Iterable[str] = ()) -> Gauge:
        existing = self._metrics.get(name)
        if isinstance(existing, Gauge):
            return existing
        metric = Gauge(name, help, tuple(labelnames))
        self._metrics[name] = metric
        return metric

    def histogram(
        self,
        name: str,
        help: str,
        labelnames: Iterable[str] = (),
        buckets: tuple[float, ...] = DEFAULT_BUCKETS,
    ) -> Histogram:
        existing = self._metrics.get(name)
        if isinstance(existing, Histogram):
            return existing
        metric = Histogram(name, help, tuple(labelnames), buckets=buckets)
        self._metrics[name] = metric
        return metric

    def render(self) -> str:
        for fn in self._collectors:
            fn()
        parts: list[str] = []
        for name in sorted(self._metrics):
            metric = self._metrics[name]
            if isinstance(metric, Histogram):
                parts.extend(metric.render_lines())
                continue
            kind = "counter" if isinstance(metric, Counter) else "gauge"
            parts.append(f"# HELP {metric.name} {metric.help}")
            parts.append(f"# TYPE {metric.name} {kind}")
            for key, value in sorted(metric.samples()):
                suffix = _label_text(metric.labelnames, key)
                parts.append(f"{metric.name}{suffix} {value}")
        return "\n".join(parts) + ("\n" if parts else "")
