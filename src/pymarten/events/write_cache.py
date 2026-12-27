"""Remembers aggregates between sessions, so that `fetch_for_writing` need not build them from the beginning."""

from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Protocol

from pydantic import BaseModel

from pymarten.errors import StreamId


@dataclass(frozen=True, slots=True)
class AggregateKey:
    """Which aggregate it is, among those of all stores that share a cache."""

    aggregate_type: type[BaseModel]
    store: str
    """The database and the schema."""
    tenant_id: str
    stream_id: StreamId


@dataclass(frozen=True, slots=True)
class CachedAggregate:
    aggregate: Any
    version: int
    """The version of its stream that it reflects."""


class AggregateWriteCache(Protocol):
    """Keeps aggregates in the memory of a process. It may forget them at any time.

    What it returns need not be up to date, because the version of the stream is always read from the database.
    """

    def take(self, key: AggregateKey) -> CachedAggregate | None:
        """Hand out an aggregate and forget it in one step, because whoever gets it will change it."""

    def store(self, key: AggregateKey, cached: CachedAggregate) -> None:
        """Remember an aggregate, unless a later version of it is there. Sessions can finish in any order."""

    def clear(self) -> None:
        """Forget everything, because the history of streams was changed."""


class RecentlyUsedAggregates:
    """Keeps the aggregates that were used last."""

    def __init__(self, size: int = 1000) -> None:
        if size < 1:
            raise ValueError("a cache needs room for at least one aggregate")
        self._size = size
        self._entries: OrderedDict[AggregateKey, CachedAggregate] = OrderedDict()

    def take(self, key: AggregateKey) -> CachedAggregate | None:
        return self._entries.pop(key, None)

    def store(self, key: AggregateKey, cached: CachedAggregate) -> None:
        known = self._entries.get(key)
        if known is None or known.version <= cached.version:
            self._entries[key] = cached
        self._entries.move_to_end(key)
        while len(self._entries) > self._size:
            self._entries.popitem(last=False)

    def clear(self) -> None:
        self._entries.clear()
