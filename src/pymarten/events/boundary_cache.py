"""Remembers what decisions by tags were based on, so that the next one need not read all events again."""

from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from pydantic import BaseModel

from pymarten.events.tags import VersionKey


@dataclass(frozen=True, slots=True)
class BoundaryKey:
    """Which state it is, among those of all databases of a store."""

    aggregate_type: type[BaseModel]
    store: str
    """The database and the schema."""
    tenant_id: str
    conditions: frozenset[tuple[str, str, type[BaseModel] | None]]
    """The tags, and the types of events that count for each. Their order makes no difference."""


@dataclass(frozen=True, slots=True)
class RememberedBoundary:
    """A state, and the versions of the tags for which it holds. Nobody may change the state: hand out copies."""

    state: Any
    versions: Mapping[VersionKey, int]
    last_sequence: int
    added: tuple[int, ...] = ()
    """Events that this process has appended since. The versions include them, but the state does not."""


@dataclass(slots=True)
class BoundaryCache:
    """Keeps the states that were used last.

    A state only counts as long as each of its tags has the version that it was read with. Whoever adds events with a
    tag, takes some away or gives them the tag also gives it a version that it never had before. A few things change
    events without that, such as rewriting them. This forgets everything then.
    """

    size: int
    generation: int = 0
    """Changes whenever everything is forgotten. What was read before that must not be stored after it."""
    _entries: OrderedDict[BoundaryKey, RememberedBoundary] = field(default_factory=OrderedDict)

    def __post_init__(self) -> None:
        if self.size < 1:
            raise ValueError("a cache needs room for at least one state")

    def get(self, key: BoundaryKey) -> RememberedBoundary | None:
        if (known := self._entries.get(key)) is not None:
            self._entries.move_to_end(key)
        return known

    def store(self, key: BoundaryKey, remembered: RememberedBoundary, generation: int) -> None:
        if generation != self.generation or 0 in remembered.versions.values():
            return  # A tag without a version can have events from before there were any, and nothing tells if they go.
        self._entries[key] = remembered
        self._entries.move_to_end(key)
        while len(self._entries) > self.size:
            self._entries.popitem(last=False)

    def clear(self) -> None:
        self.generation += 1
        self._entries.clear()
