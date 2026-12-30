"""Applies events to projected documents, in a transaction of the caller."""

import socket
from collections.abc import Iterable, Iterator, Sequence
from typing import TYPE_CHECKING, Any, LiteralString

import psycopg
from psycopg import AsyncConnection, sql
from pydantic import BaseModel

from pymarten.documents.changes import Change, DeleteDocument, Write, WriteDocument
from pymarten.documents.mapping import plain
from pymarten.documents.query import Reader
from pymarten.documents.storage import DocumentId, DocumentStorage, known_version, remember_version
from pymarten.errors import ConfigurationError, StreamId
from pymarten.events.aggregation import Aggregator
from pymarten.events.context import EventStoreContext
from pymarten.events.explicit import ActionType
from pymarten.events.flat_tables import TableProjection
from pymarten.events.model import (
    Archived,
    Event,
    ProjectionDeleted,
    SyntheticEvent,
    Updated,
    blame,
    label,
    without_stream,
)
from pymarten.events.parking import Failure, Isolation
from pymarten.events.projections import (
    AggregateSource,
    EventProjection,
    MultiStreamProjection,
    Runnable,
    SingleProjection,
    members_of,
)
from pymarten.events.side_effects import EventSlice
from pymarten.events.subscriptions import dead_letter
from pymarten.options import DEFAULT_TENANT, TenancyStyle

if TYPE_CHECKING:
    from pymarten.session import ProjectionSession, QuerySession

_LOCK: LiteralString = (
    "select pg_advisory_xact_lock(key) from unnest(%s::text[]) as name, hashtextextended(name, 0) key"
)


def version_of(reader: Reader, document: BaseModel) -> int:
    """The version of a projected document. If it is built from one stream, this is how far into it."""
    version = known_version(reader.storage.registry.mapping_for(type(document)), document)
    return version if isinstance(version, int) else 0


async def find_deleted(reader: Reader, source: AggregateSource[Any], ids: Sequence[DocumentId]) -> set[DocumentId]:
    """The documents that the projection must not continue, because it has deleted them, if only softly."""
    mapping = reader.storage.registry.mapping_for(source.aggregate_type)
    if not ids or not mapping.soft_deleted or source.aggregator.sees_deleted:
        return set()
    return await reader.find_deleted(source.aggregate_type, ids)


async def fold_onto[T: BaseModel](
    session: QuerySession, reader: Reader, aggregator: Aggregator[T], snapshot: T | None, events: Sequence[Event[Any]]
) -> T | None:
    """Apply later events of its stream to a stored snapshot, or build it if there is none."""
    result = await aggregator.fold(session, events, snapshot)
    if result is not None and events:
        remember_version(reader.storage.registry.mapping_for(type(result)), result, events[-1].version)
    return result


async def open_tables(storage: DocumentStorage, projection: Runnable) -> None:
    """Create or check the tables a projection writes to. This cannot be done within its transaction."""
    for member in members_of(projection):
        if isinstance(member, TableProjection):
            await storage.flat_table(member.table, member.hypertable)
        if member.schema_objects:
            await storage.own_objects()
        for model in member.teardown_documents():
            await storage.table(model)


def outcomes(projection: SingleProjection, changes: Sequence[Change], tenant_id: str) -> list[Event[Any]]:
    """What the next stage of a composite projection is told about the changes that an aggregate has made."""
    result: list[Event[Any]] = []

    def named(model: type[BaseModel]) -> Any:  # noqa: ANN401
        # An aggregate can change its class with its state, but is still the same one.
        own = projection.aggregate_type if isinstance(projection, AggregateSource) else model
        return own if issubclass(model, own) else model

    for change in changes:
        match change:
            case WriteDocument(document):
                updated: Any = named(type(document))
                result.append(without_stream(Updated[updated](entity=document), tenant_id))
            case DeleteDocument(model, identity):
                deleted: Any = named(model)
                result.append(without_stream(ProjectionDeleted[deleted](identity=plain(identity)), tenant_id))
    return result


class ProjectionRunner:
    """The changes that some events make to projected documents."""

    def __init__(
        self,
        session: ProjectionSession,
        reader: Reader,
        context: EventStoreContext,
        connection: AsyncConnection[Any],
        *,
        inline: bool,
        isolation: Isolation | None = None,
    ) -> None:
        self._session = session
        self._reader = reader
        self._context = context
        self._connection = connection
        self._inline = inline
        """Whether the events were appended just now, by this transaction. Otherwise, they come from the daemon."""
        self._isolation = isolation or Isolation()
        self._was_read = isolation is not None and not inline
        self._is_own = self._was_read and self._isolation.sole_reader

    def _as_stored(self, event: Event[Any]) -> Event[Any]:
        """The event for a projection that may change it. Only what nobody else gets can be passed on as it is."""
        if self._is_own:
            return event
        return self._context.as_stored(event, was_read=self._was_read)

    async def run(self, projection: SingleProjection, events: Sequence[Event[Any]]) -> list[Change]:
        """Run one projection, and return the changes it asks for. An event projection makes them in the session."""
        serializer = self._reader.storage.serializer
        if isinstance(projection, EventProjection):
            own = [self._as_stored(event) for event in events if projection.handles(event)]
            if own:
                await projection.enrich_events(self._session, own)
            for event in own:
                try:
                    await projection.apply(self._session, event)
                except Exception as error:
                    blame(error, event, f"{projection.name} handled {label(event)}")
                    raise
            return []
        if isinstance(projection, TableProjection):
            own = [self._as_stored(event) for event in events]
            schema = self._reader.storage.options.schema
            await projection.apply(self._session, self._connection, own, serializer, schema)
            return []
        if projection.is_global and self._context.conjoined and self._session.tenant_id != DEFAULT_TENANT:
            # A stream of a tenant can have the id of one that belongs to all.
            return []
        if projection.grouping is None:
            own = [self._as_stored(event) for event in events if not isinstance(event.data, SyntheticEvent)]
            return await self._streams(projection, own)
        own = [self._as_stored(event) for event in events]
        return await self._groups(projection, projection.grouping, own)

    async def _streams[T: BaseModel](self, source: AggregateSource[T], events: list[Event[Any]]) -> list[Change]:
        """Documents built from one stream each.

        Nobody else can change these documents until the transaction ends. An append has locked the streams, and the
        daemon has locked the progress of the projection.
        """
        aggregator, streams = source.aggregator, dict[StreamId, list[Event[Any]]]()
        for event in events:
            streams.setdefault(event.stream_id, []).append(event)
        streams = {stream_id: group for stream_id, group in streams.items() if any(map(source.handles, group))}
        existing = [stream_id for stream_id, group in streams.items() if group[0].version > 1 or not self._inline]
        stored = await self._stored(source.aggregate_type, existing)
        deleted = await find_deleted(self._reader, source, list(stored))
        versions = {
            stream_id: version_of(self._reader, stored[stream_id]) for stream_id in existing if stream_id in stored
        }
        if not self._inline:
            ahead = [stream_id for stream_id, version in versions.items() if version >= streams[stream_id][0].version]
            left_over = await self._left_over(source.aggregate_type, ahead) if ahead else set()
        else:
            left_over = set()

        groups: list[tuple[StreamId, list[Event[Any]], T | None]] = []
        for stream_id, new in streams.items():
            group, before = new, stored.get(stream_id)
            start, known = (None, 0) if stream_id in left_over else (before, versions.get(stream_id, 0))
            if stream_id in deleted:
                start = None
            if not self._inline:
                # A document that was inline before can be ahead of the daemon.
                group = [event for event in group if event.version > known]
                if not group:
                    continue
            elif known + 1 < group[0].version:
                # The snapshot lacks earlier events, perhaps because they were saved before it was registered.
                group = await self._session.events.fetch_stream(stream_id, from_version=known + 1)
            groups.append((stream_id, group, start))
        await aggregator.enrich(self._session, [event for _, group, _ in groups for event in group])

        changes: list[Change] = []
        for stream_id, group, start in groups:
            new, before = streams[stream_id], stored.get(stream_id)
            started: list[Event[Any]] = []
            try:
                outcome = await aggregator.decide(
                    self._session, stream_id, _noting(group, started), start, enriched=True
                )
            except Exception as error:
                self._note_failure(error, started)
                continue
            if outcome.action is ActionType.NOTHING:
                self._archive(stream_id, new, before, before)
                continue
            after = aggregator.at_version(outcome.aggregate, group[-1].version)
            after = await self._raise(source, stream_id, before, after, new if self._inline else group)
            if after is not None:
                remember_version(self._reader.storage.registry.mapping_for(type(after)), after, group[-1].version)
            self._archive(stream_id, new, before, after)
            changes += self._change(stream_id, before, after, outcome.action)
        return changes

    async def refold[T: BaseModel](
        self,
        source: AggregateSource[T],
        document_id: DocumentId,
        events: Sequence[Event[Any]],
        unreadable: Sequence[Failure],
        *,
        discard: bool,
        resume_after: int,
        go_on: bool,
    ) -> list[Change]:
        """Build one document again from all of its events. What fails is raised, or else dropped with a dead letter.

        Only the events after `resume_after` have not had their side effects. If it should `go_on`, these events follow
        those that the stored document has.
        """
        if unreadable and not discard:
            raise unreadable[0].error
        failures = list(unreadable)
        before = (await self._stored(source.aggregate_type, [document_id])).get(document_id)
        after: T | None = None
        if go_on and before is not None and not await find_deleted(self._reader, source, [document_id]):
            after = before.model_copy(deep=True)
        grouping = source.grouping
        every = [self._context.as_stored(event) for event in events]
        if grouping is not None:
            every = await grouping.group_of(self._session, document_id, every)
        if go_on and not every:
            return []
        applied, action = 0, ActionType.STORE
        held: list[Event[Any]] = []
        # One at a time, in order to know which of them fail.
        for event in every if discard else ():
            # The method that fails can leave the aggregate half changed.
            unchanged = after.model_copy(deep=True) if after is not None else None
            try:
                outcome = await source.aggregator.decide(self._session, document_id, [event], after)
            except Exception as error:
                if not is_own_fault(error):
                    raise
                failures.append(Failure(event, error))
                after = unchanged
            else:
                applied, after = _place(source, event), outcome.aggregate
                action = outcome.action if outcome.action is not ActionType.NOTHING else action
                if event.sequence > resume_after:
                    held.append(event)
        if not discard and every:
            outcome = await source.aggregator.decide(self._session, document_id, every, after)
            applied, after, action = _place(source, every[-1]), outcome.aggregate, outcome.action
            held = [event for event in every if event.sequence > resume_after]
        if grouping is None:
            after = source.aggregator.at_version(after, applied)
        elif before is not None:
            applied = max(applied, version_of(self._reader, before) + 1)
        self._session.store(*[dead_letter(source.name, failure.event, failure.error) for failure in failures])
        if held:
            after = await self._raise(source, document_id, before, after, held)
        if after is not None:
            remember_version(self._reader.storage.registry.mapping_for(type(after)), after, applied)
        if grouping is None and events:
            self._archive(events[-1].stream_id, events, before, after)
        return self._change(document_id, before, after, action)

    async def rebuild[T: BaseModel](
        self, source: AggregateSource[T], stream_id: StreamId, events: Sequence[Event[Any]]
    ) -> list[Change]:
        """Build one document again, whatever is stored now. That is not read, because it may be beyond reading."""
        stored = [self._context.as_stored(event) for event in events]
        outcome = await source.aggregator.decide(self._session, stream_id, stored)
        after = source.aggregator.at_version(outcome.aggregate, events[-1].version) if events else None
        if after is None or outcome.action is ActionType.NOTHING:
            return [DeleteDocument(source.aggregate_type, stream_id, outcome.action is ActionType.HARD_DELETE)]
        remember_version(self._reader.storage.registry.mapping_for(type(after)), after, events[-1].version)
        return self._change(stream_id, None, after, outcome.action)

    async def lock_documents(self, source: AggregateSource[Any], ids: Iterable[DocumentId]) -> None:
        """Wait for other saves that change these documents, and hold up later ones."""
        mapping = self._reader.storage.registry.mapping_for(source.aggregate_type)
        owner = self._session.tenant_id if mapping.conjoined else DEFAULT_TENANT
        # Sorted, so that saves which share several documents do not deadlock.
        names = sorted(f"{mapping.table}/{owner}/{document_id}" for document_id in ids)
        await self._connection.execute(_LOCK, (names,))

    async def rebuild_group[T: BaseModel](
        self,
        source: AggregateSource[T],
        grouping: MultiStreamProjection[T],
        document_id: DocumentId,
        events: Sequence[Event[Any]],
    ) -> list[Change]:
        """Build one document of many streams again, whatever is stored now."""
        stored = [self._context.as_stored(event) for event in events]
        group = await grouping.group_of(self._session, document_id, stored)
        outcome = await source.aggregator.decide(self._session, document_id, group)
        after = outcome.aggregate
        if after is None or outcome.action is ActionType.NOTHING:
            return [DeleteDocument(source.aggregate_type, document_id, outcome.action is ActionType.HARD_DELETE)]
        remember_version(self._reader.storage.registry.mapping_for(type(after)), after, group[-1].sequence)
        return self._change(document_id, None, after, outcome.action)

    async def _groups[T: BaseModel](
        self, source: AggregateSource[T], grouping: MultiStreamProjection[T], events: list[Event[Any]]
    ) -> list[Change]:
        """Documents built from events of many streams."""
        mapping = self._reader.storage.registry.mapping_for(source.aggregate_type)
        with self._isolation.grouping():
            found = await grouping.group(self._session, events)
        groups = {document_id: group for document_id, group in found if any(map(source.handles, group))}
        for document_id in groups:
            if not mapping.is_own_id(document_id):
                raise ConfigurationError(f"{document_id!r} cannot be the id of a {mapping.model.__name__}")
        tenant, isolation = self._session.tenant_id, self._isolation
        if isolation.index is not None:
            # Also for those that are parked, because this is how their events are found again.
            rows = [(document_id, event.sequence) for document_id, group in groups.items() for event in group]
            await isolation.index.add(self._connection, tenant, [row for row in rows if row[1]])
        isolation.documents |= {(tenant, str(document_id)) for document_id in groups}
        held = [document_id for document_id in groups if (tenant, str(document_id)) in isolation.parked]
        isolation.held_events += sum(len(groups.pop(document_id)) for document_id in held)
        # Saves to other streams can change the same documents, which may not exist yet. In .NET, these can overwrite
        # each other. The daemon can apply the events of several tenants at once, if each has a sequence of its own.
        if self._inline or grouping.spans_tenants:
            await self.lock_documents(source, groups)
        stored = await self._stored(source.aggregate_type, list(groups))
        deleted = await find_deleted(self._reader, source, list(stored))
        await source.aggregator.enrich(self._session, [event for group in groups.values() for event in group])

        changes: list[Change] = []
        for document_id, group in groups.items():
            before = stored.get(document_id)
            version = version_of(self._reader, before) + 1 if before is not None else 1
            if not self._inline:
                version = max(version, group[-1].sequence)  # as the daemon in .NET does
            started: list[Event[Any]] = []
            start = None if document_id in deleted else before
            try:
                outcome = await source.aggregator.decide(
                    self._session, document_id, _noting(group, started), start, enriched=True
                )
            except Exception as error:
                self._note_failure(error, started, document_id)
                continue
            if outcome.action is ActionType.NOTHING:
                continue
            after = await self._raise(source, document_id, before, outcome.aggregate, group)
            if after is not None:
                remember_version(mapping, after, version)
            changes += self._change(document_id, before, after, outcome.action)
        return changes

    def _note_failure(
        self, error: Exception, started: Sequence[Event[Any]], document_id: DocumentId | None = None
    ) -> None:
        """Remember to park a document. Raises the error if that is not possible, or would not help."""
        if self._isolation.failures is None or not is_own_fault(error) or not started:
            raise error
        self._isolation.failures.append(Failure(started[-1], error, document_id))

    async def _raise[T: BaseModel](
        self,
        source: AggregateSource[T],
        document_id: DocumentId,
        before: T | None,
        after: T | None,
        events: Sequence[Event[Any]],
    ) -> T | None:
        """Let the projection have its side effects, and return the document as it has left it."""
        effects = self._session.side_effects
        if source.raise_side_effects is None or effects is None or (before is None and after is None):
            return after
        changes = EventSlice(document_id, after, events, self._session.tenant_id)
        await source.raise_side_effects(self._session, changes)
        if changes.raised and not effects.may_append:
            raise ConfigurationError(f"{source.name} runs inline, so its side effects cannot append events")
        if changes.snapshot is not None:
            mapping = self._reader.storage.registry.mapping_for(source.aggregate_type)
            if mapping.id_of(changes.snapshot) != document_id:
                raise ConfigurationError(f"the side effects of {source.name} changed the id of {document_id}")
        self._session.raised += changes.raised
        effects.messages += changes.messages
        return changes.snapshot

    async def _left_over(self, model: type[BaseModel], stream_ids: list[StreamId]) -> set[StreamId]:
        """Which documents were built from a deleted stream, whose id a new stream has taken."""
        table = await self._reader.storage.table(model)
        if "mt_last_modified" not in table.columns:
            return set()  # As in .NET, which does not look for these.
        options = self._reader.storage.options
        query = sql.SQL(
            "select s.id from {streams} s join {documents} d on d.id = s.id"
            " where s.id = any(%(ids)s) and d.mt_last_modified < s.created{stream_tenant}{document_tenant}"
        ).format(
            streams=self._context.table("mt_streams"),
            documents=sql.Identifier(*table.mapping.location),
            stream_tenant=sql.SQL(" and s.tenant_id = %(tenant)s" if options.tenancy is TenancyStyle.CONJOINED else ""),
            document_tenant=sql.SQL(" and d.tenant_id = %(tenant)s" if table.mapping.conjoined else ""),
        )
        cursor = await self._connection.execute(query, {"ids": stream_ids, "tenant": self._session.tenant_id})
        return {stream_id for (stream_id,) in await cursor.fetchall()}

    async def _stored[T: BaseModel](self, model: type[T], ids: Sequence[DocumentId]) -> dict[DocumentId, T]:
        mapping = self._reader.storage.registry.mapping_for(model)
        return {mapping.id_of(document): document for document in await self._reader.load(model, ids)}

    def _archive(
        self, stream_id: StreamId, events: Sequence[Event[Any]], before: BaseModel | None, after: BaseModel | None
    ) -> None:
        """Archive the stream if an event asks for it, once all projections are done with these events."""
        # A composite projection shows each stream to all of its members. As in .NET, only one with a document may.
        has_document = before is not None or after is not None
        if has_document and any(isinstance(event.data, Archived) for event in events):
            self._session.events.archive_stream(stream_id)

    def _change(
        self, document_id: DocumentId, before: BaseModel | None, after: BaseModel | None, action: ActionType
    ) -> list[Change]:
        if after is None:
            hard = action is ActionType.HARD_DELETE
            return [DeleteDocument(type(before), document_id, hard)] if before is not None else []
        if action in (ActionType.STORE_THEN_SOFT_DELETE, ActionType.UNDELETE_AND_STORE):
            mapping = self._reader.storage.registry.mapping_for(type(after))
            if not mapping.soft_deleted:
                raise ConfigurationError(f"{action} needs soft deletes, which {mapping.model.__name__} does not have")
        # Storing a document also brings it back if it was soft-deleted.
        changes: list[Change] = [WriteDocument(after, Write.OVERWRITE, expected=version_of(self._reader, after))]
        if action is ActionType.STORE_THEN_SOFT_DELETE:
            changes.append(DeleteDocument(type(after), document_id))
        return changes


def _place(source: AggregateSource[Any], event: Event[Any]) -> int:
    """What the version of a document is after an event."""
    return event.version if source.grouping is None else event.sequence


def _noting(events: Sequence[Event[Any]], started: list[Event[Any]]) -> Iterator[Event[Any]]:
    for event in events:
        started.append(event)
        yield event


_ELSEWHERE = (psycopg.Error, ConnectionError, TimeoutError, socket.gaierror)


def is_own_fault(error: BaseException) -> bool:
    """Whether an event or the code for it is wrong. Trouble with the database or network concerns all documents."""
    if isinstance(error, _ELSEWHERE):
        return False
    causes = [*error.exceptions] if isinstance(error, BaseExceptionGroup) else []
    if error.__cause__ is not None:
        causes.append(error.__cause__)
    return all(map(is_own_fault, causes))
