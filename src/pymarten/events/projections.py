"""Aggregates that are kept as documents, and brought up to date from their events."""

from collections.abc import Sequence
from enum import Enum, auto
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from pymarten.documents.changes import DeleteDocument, DocumentChanges, Write, WriteDocument
from pymarten.documents.mapping import DocumentRegistry, field_type
from pymarten.documents.query import Reader
from pymarten.documents.storage import known_version, remember_version
from pymarten.errors import ConfigurationError, StreamId
from pymarten.events.aggregation import Aggregator, aggregator_for
from pymarten.events.model import Event
from pymarten.events.registry import EventRegistry
from pymarten.options import StoreOptions, StreamIdentity


class SnapshotLifecycle(Enum):
    """When the document of an aggregate is brought up to date."""

    INLINE = auto()
    """In the transaction that saves the events."""
    ASYNC = auto()
    """Later, by the async daemon. Only .NET has one so far, so PyMarten reads these documents but never writes them."""


class ProjectionRegistry:
    """The projections of a store."""

    def __init__(self, options: StoreOptions, documents: DocumentRegistry, events: EventRegistry) -> None:
        self._options = options
        self._documents = documents
        self._events = events
        self._snapshots: dict[type[BaseModel], SnapshotLifecycle] = {}

    def snapshot(self, aggregate: type[BaseModel], lifecycle: SnapshotLifecycle) -> None:
        """Keep an aggregate as a document, which can be loaded and queried like any other.

        Call this before anything uses the aggregate, and before `store.documents.register` if it needs an alias or
        indexes. Streams that already exist get their document when a relevant event is next appended to them.
        """
        aggregator = aggregator_for(aggregate)
        expected = UUID if self._options.stream_identity is StreamIdentity.GUID else str
        if field_type(aggregate, "id")[0] is not expected:
            raise ConfigurationError(
                f"{aggregate.__name__}.id must be a {expected.__name__}, like the store's stream ids"
            )
        self._documents.project(aggregate)
        self._snapshots[aggregate] = lifecycle
        self._events.register_missing(aggregator.event_types)

    def lifecycle_of(self, aggregate: type[BaseModel]) -> SnapshotLifecycle | None:
        return self._snapshots.get(aggregate)

    @property
    def inline(self) -> list[type[BaseModel]]:
        return [model for model, lifecycle in self._snapshots.items() if lifecycle is SnapshotLifecycle.INLINE]


def version_of(reader: Reader, snapshot: BaseModel) -> int:
    """The version of the stream that a stored snapshot reflects."""
    version = known_version(reader.storage.registry.mapping_for(type(snapshot)), snapshot)
    return version if isinstance(version, int) else 0


def fold_onto[T: BaseModel](
    reader: Reader, aggregator: Aggregator[T], snapshot: T | None, events: Sequence[Event[Any]]
) -> T | None:
    """Apply later events to a stored snapshot, or build it if there is none."""
    result = aggregator.fold(events, snapshot)
    if result is not None and events:
        remember_version(reader.storage.registry.mapping_for(type(result)), result, events[-1].version)
    return result


def record(changes: DocumentChanges, stream_id: StreamId, before: BaseModel | None, after: BaseModel | None) -> None:
    """Write what became of a snapshot."""
    if after is not None:
        version = known_version(changes.mapping_for(type(after)), after)
        changes.add(WriteDocument(after, Write.OVERWRITE, expected=version))
    elif before is not None:
        changes.add(DeleteDocument(type(before), stream_id))
