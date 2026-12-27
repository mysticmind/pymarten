"""Applies events to projected documents, in a transaction of the caller."""

from collections.abc import Iterator, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any, LiteralString

import psycopg
from psycopg import AsyncConnection
from pydantic import BaseModel

from pymarten.documents.changes import Change, DeleteDocument, Write, WriteDocument
from pymarten.documents.query import Reader
from pymarten.documents.storage import DocumentId, DocumentStorage, check_id, known_version, remember_version
from pymarten.errors import StreamId
from pymarten.events.aggregation import Aggregator
from pymarten.events.flat_tables import FlatTableProjection
from pymarten.events.model import Event, ProjectionDeleted, SyntheticEvent, Updated, without_stream
from pymarten.events.parking import Failure
from pymarten.events.projections import (
    AggregateSource,
    EventProjection,
    MultiStreamProjection,
    Runnable,
    SingleProjection,
    members_of,
)
from pymarten.events.subscriptions import dead_letter
from pymarten.serialization import JsonSerializer

if TYPE_CHECKING:
    from pymarten.session import DocumentSession

_LOCK: LiteralString = (
    "select pg_advisory_xact_lock(key) from unnest(%s::text[]) as name, hashtextextended(name, 0) key"
)


def as_stored(event: Event[Any], serializer: JsonSerializer) -> Event[Any]:
    """The event as it will be read back. A copy, so that projections can keep and change parts of it."""
    if isinstance(event.data, SyntheticEvent):
        return replace(event, data=event.data.model_copy(deep=True))
    return replace(event, data=serializer.loads(type(event.data), serializer.dumps(event.data)))


def version_of(reader: Reader, document: BaseModel) -> int:
    """The version of a projected document. If it is built from one stream, this is how far into it."""
    version = known_version(reader.storage.registry.mapping_for(type(document)), document)
    return version if isinstance(version, int) else 0


def fold_onto[T: BaseModel](
    reader: Reader, aggregator: Aggregator[T], snapshot: T | None, events: Sequence[Event[Any]]
) -> T | None:
    """Apply later events of its stream to a stored snapshot, or build it if there is none."""
    result = aggregator.fold(events, snapshot)
    if result is not None and events:
        remember_version(reader.storage.registry.mapping_for(type(result)), result, events[-1].version)
    return result


async def open_tables(storage: DocumentStorage, projection: Runnable) -> None:
    """Create or check the tables a projection writes to. This cannot be done within its transaction."""
    for member in members_of(projection):
        if isinstance(member, FlatTableProjection):
            await storage.flat_table(member.table)
        for model in member.teardown_documents():
            await storage.table(model)


def outcomes(changes: Sequence[Change], tenant_id: str) -> list[Event[Any]]:
    """What the next stage of a composite projection is told about the changes that an aggregate has made."""
    result: list[Event[Any]] = []
    for change in changes:
        match change:
            case WriteDocument(document):
                model: Any = type(document)
                result.append(without_stream(Updated[model](entity=document), tenant_id))
            case DeleteDocument(model, identity):
                deleted: Any = model
                result.append(without_stream(ProjectionDeleted[deleted](identity=identity), tenant_id))
    return result


class ProjectionRunner:
    """The changes that some events make to projected documents."""

    def __init__(
        self,
        session: DocumentSession,
        reader: Reader,
        connection: AsyncConnection[Any],
        *,
        inline: bool,
        failures: list[Failure] | None = None,
    ) -> None:
        self._session = session
        self._reader = reader
        self._connection = connection
        self._inline = inline
        """Whether the events were appended just now, by this transaction. Otherwise, they come from the daemon."""
        self._failures = failures
        """Collects the failures of single documents, if they are to be parked."""

    async def run(self, projection: SingleProjection, events: Sequence[Event[Any]]) -> list[Change]:
        """Run one projection, and return the changes it asks for. An event projection makes them in the session."""
        serializer = self._reader.storage.serializer
        if isinstance(projection, EventProjection):
            own = [as_stored(event, serializer) for event in events if projection.handles(event)]
            if own:
                await projection.enrich_events(self._session, own)
            for event in own:
                await projection.apply(self._session, event)
            return []
        if isinstance(projection, FlatTableProjection):
            own = [as_stored(event, serializer) for event in events]
            await projection.apply(self._connection, own, serializer, self._reader.storage.options.schema)
            return []
        if projection.grouping is None:
            own = [as_stored(event, serializer) for event in events if not isinstance(event.data, SyntheticEvent)]
            return await self._streams(projection, own)
        own = [as_stored(event, serializer) for event in events]
        return await self._groups(projection, projection.grouping, own)

    async def _streams[T: BaseModel](self, source: AggregateSource[T], events: list[Event[Any]]) -> list[Change]:
        """Documents built from one stream each.

        Nobody else can change these documents until the transaction ends. An append has locked the streams, and the
        daemon has locked the progress of the projection.
        """
        aggregator, streams = source.aggregator, dict[StreamId, list[Event[Any]]]()
        for event in events:
            streams.setdefault(event.stream_id, []).append(event)
        streams = {stream_id: group for stream_id, group in streams.items() if any(map(aggregator.handles, group))}
        existing = [stream_id for stream_id, group in streams.items() if group[0].version > 1 or not self._inline]
        stored = await self._stored(source.aggregate_type, existing)

        changes: list[Change] = []
        for stream_id, group in streams.items():
            before = stored.get(stream_id)
            known = version_of(self._reader, before) if before is not None else 0
            if not self._inline:
                # A document that was inline before can be ahead of the daemon.
                group = [event for event in group if event.version > known]
                if not group:
                    continue
            elif known + 1 < group[0].version:
                # The snapshot lacks earlier events, perhaps because they were saved before it was registered.
                group = await self._session.events.fetch_stream(stream_id, from_version=known + 1)
            started: list[Event[Any]] = []
            try:
                after = aggregator.fold(_noting(group, started), before)
            except Exception as error:
                if self._failures is None or not is_own_fault(error):
                    raise
                self._failures.append(Failure(started[-1], error))
                continue
            if after is not None:
                remember_version(self._reader.storage.registry.mapping_for(type(after)), after, group[-1].version)
            changes += self._change(stream_id, before, after)
        return changes

    async def refold[T: BaseModel](
        self,
        source: AggregateSource[T],
        stream_id: StreamId,
        events: Sequence[Event[Any]],
        unreadable: Sequence[Failure],
        *,
        discard: bool,
    ) -> list[Change]:
        """Build one document again from all of its events. What fails is raised, or else dropped with a dead letter."""
        if unreadable and not discard:
            raise unreadable[0].error
        failures = list(unreadable)
        after: T | None = None
        applied = 0
        for event in events:
            # The method that fails can leave the aggregate half changed.
            before = after.model_copy(deep=True) if discard and after is not None else None
            try:
                after = source.aggregator.fold([as_stored(event, self._reader.storage.serializer)], after)
            except Exception as error:
                if not discard or not is_own_fault(error):
                    raise
                failures.append(Failure(event, error))
                after = before
            else:
                applied = event.version
        self._session.store(*[dead_letter(source.name, failure.event, failure.error) for failure in failures])
        if after is not None:
            remember_version(self._reader.storage.registry.mapping_for(type(after)), after, applied)
        stored = await self._stored(source.aggregate_type, [stream_id])
        return self._change(stream_id, stored.get(stream_id), after)

    async def _groups[T: BaseModel](
        self, source: AggregateSource[T], grouping: MultiStreamProjection[T], events: list[Event[Any]]
    ) -> list[Change]:
        """Documents built from events of many streams."""
        mapping = self._reader.storage.registry.mapping_for(source.aggregate_type)
        groups = {
            document_id: group
            for document_id, group in await grouping.group(self._session, events)
            if any(map(source.aggregator.handles, group))
        }
        for document_id in groups:
            check_id(mapping, document_id)
        # Saves to other streams can change the same documents, which may not exist yet. In .NET, these can overwrite
        # each other. Sorted, so that saves which share several documents do not deadlock.
        if self._inline:
            names = sorted(f"{mapping.table}/{self._session.tenant_id}/{document_id}" for document_id in groups)
            await self._connection.execute(_LOCK, (names,))
        stored = await self._stored(source.aggregate_type, list(groups))

        changes: list[Change] = []
        for document_id, group in groups.items():
            before = stored.get(document_id)
            version = version_of(self._reader, before) + 1 if before is not None else 1
            if not self._inline:
                version = max(version, group[-1].sequence)  # as the daemon in .NET does
            after = source.aggregator.fold_as(document_id, group, before)
            if after is not None:
                remember_version(mapping, after, version)
            changes += self._change(document_id, before, after)
        return changes

    async def _stored[T: BaseModel](self, model: type[T], ids: Sequence[DocumentId]) -> dict[DocumentId, T]:
        mapping = self._reader.storage.registry.mapping_for(model)
        return {mapping.id_of(document): document for document in await self._reader.load(model, ids)}

    def _change(self, document_id: DocumentId, before: BaseModel | None, after: BaseModel | None) -> list[Change]:
        if after is not None:
            return [WriteDocument(after, Write.OVERWRITE, expected=version_of(self._reader, after))]
        return [DeleteDocument(type(before), document_id)] if before is not None else []


def _noting(events: Sequence[Event[Any]], started: list[Event[Any]]) -> Iterator[Event[Any]]:
    for event in events:
        started.append(event)
        yield event


def is_own_fault(error: Exception) -> bool:
    """Whether an event or the code for it is wrong. Trouble with the database concerns all documents."""
    return not isinstance(error, psycopg.Error)
