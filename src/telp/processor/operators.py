"""Filter / map / key-by used before windowing."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any


class Operator:
    name: str = "op"

    def apply(self, event: dict[str, Any]) -> list[dict[str, Any]]:
        return [event]


class FilterOp(Operator):
    def __init__(self, pred: Callable[[dict[str, Any]], bool], name: str = "filter") -> None:
        self.pred = pred
        self.name = name

    def apply(self, event: dict[str, Any]) -> list[dict[str, Any]]:
        return [event] if self.pred(event) else []


class MapOp(Operator):
    def __init__(
        self,
        fn: Callable[[dict[str, Any]], dict[str, Any] | None],
        name: str = "map",
    ) -> None:
        self.fn = fn
        self.name = name

    def apply(self, event: dict[str, Any]) -> list[dict[str, Any]]:
        out = self.fn(event)
        return [out] if out is not None else []


class KeyByOp(Operator):
    def __init__(self, field: str = "region", name: str = "key_by") -> None:
        self.field = field
        self.name = name

    def apply(self, event: dict[str, Any]) -> list[dict[str, Any]]:
        if self.field == "store_id":
            key = str((event.get("payload") or {}).get("store_id") or "unknown")
        else:
            key = str(event.get(self.field) or event.get("region") or "unknown")
        tagged = dict(event)
        tagged["_key"] = key
        return [tagged]


class OperatorGraph:
    """Push one event through `stages`."""

    def __init__(self, stages: list[Operator]) -> None:
        self.stages = stages

    @property
    def names(self) -> list[str]:
        return [s.name for s in self.stages]

    def run(self, event: dict[str, Any]) -> list[dict[str, Any]]:
        batch = [event]
        for op in self.stages:
            nxt: list[dict[str, Any]] = []
            for item in batch:
                nxt.extend(op.apply(item))
            batch = nxt
        return batch


def purchase_graph(*, key_field: str = "region") -> OperatorGraph:
    """Keep purchases, copy amount onto `_amount`, set `_key`."""

    def _amount(event: dict[str, Any]) -> dict[str, Any]:
        tagged = dict(event)
        tagged["_amount"] = float((event.get("payload") or {}).get("amount") or 0.0)
        return tagged

    return OperatorGraph(
        [
            FilterOp(lambda e: e.get("event_type") == "purchase", name="filter_purchase"),
            MapOp(_amount, name="map_amount"),
            KeyByOp(key_field, name="key_by"),
        ]
    )
