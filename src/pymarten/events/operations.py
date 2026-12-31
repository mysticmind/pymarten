"""The event store as a session sees it."""

import re
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import replace
from datetime import datetime
from functools import partial
from itertools import groupby
from typing import TYPE_CHECKING, Any, LiteralString, NoReturn, overload
from uuid import UUID, uuid7

from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.errors import (
    CheckViolation,
    DatabaseError,
    UndefinedTable,
    UniqueViolation,
)
from psycopg.rows import DictRow, dict_row
from psycopg.types.string import TextLoader
from pydantic import BaseModel, RootModel

from pymarten.connection import SessionConnection
from pymarten.documents.expressions import Criterion, Predicate, checked
from pymarten.documents.mapping import plain
from pymarten.documents.query import Reader, only_one
from pymarten.documents.storage import DocumentId
from pymarten.errors import (
    NO_PARTITION,
    ArchivedStreamError,
    ConfigurationError,
    EmptyEventStreamError,
    SnapshotWithoutStreamError,
    StreamAlreadyExistsError,
    StreamId,
    StreamLockedError,
    StreamTypeMissingError,
    StreamVersionError,
    TagConcurrencyError,
    UnknownTenantError,
)
from pymarten.events.aggregation import Aggregator
from pymarten.events.boundaries import EventBoundary, route, with_inferred_tags
from pymarten.events.boundary_cache import BoundaryKey, RememberedBoundary
from pymarten.events.bulk import BulkEvents
from pymarten.events.compacting import Compaction, check_progress, write_compaction
from pymarten.events.context import EventStoreContext
from pymarten.events.deciders import Decide, events_of
from pymarten.events.document_events import DocumentEvents, find_events, slice_index_of
from pymarten.events.key_lookup import FoundStream, KeyLookup, open_lookups
from pymarten.events.model import Event, NewEvent, PendingAppend, PendingStream, StreamState
from pymarten.events.notifications import appended_notice, notify_appended
from pymarten.events.projections import AggregateSource, IdentityAccess, MultiStreamProjection, ProjectionLifecycle
from pymarten.events.query import EventQuery, StreamQuery
from pymarten.events.rewriting import EventChange, write_change
from pymarten.events.runner import find_deleted, fold_onto, open_tables, version_of
from pymarten.events.stepping import AggregateStep, step_through
from pymarten.events.tag_storage import (
    NEVER,
    BoundaryRead,
    Captured,
    TagStore,
    hstore_text,
    is_refusal,
)
from pymarten.events.tags import Tag, TagQuery, VersionKey, text_of
from pymarten.events.write_cache import AggregateKey, CachedAggregate
from pymarten.listeners import ChangeLog
from pymarten.naming import aggregate_alias, type_alias
from pymarten.options import DEFAULT_TENANT, StreamIdentity, TagStorage
from pymarten.pipelines import send_together
from pymarten.retries import repeatable
from pymarten.schema.tags import HSTORE_PARAMETER
from pymarten.schema.validation import APPEND_FUNCTION
from pymarten.telemetry import measure_fetch

# Raised by the append function itself.
# Like .NET, without events that are archived or that the daemon was told to skip.
_OF_STREAM = sql.SQL("stream_id = %(id)s and not is_archived and not is_skipped")
_LIVE_STREAM = "MT004"
_ARCHIVED_STREAM = "MT001"
_UNKNOWN_TENANT = "MT002"
_VERSION_MISMATCH = "MT003"

_NO_END = 2**63 - 1

_replayed = ContextVar("replayed", default=0)
"""How many events of streams were read, for telemetry. Several fetches can be under way at the same time."""

if TYPE_CHECKING:
    from pymarten.session import DocumentSession, QuerySession

type StreamReference = StreamId | int | RootModel[Any]
"""The id of a stream, maybe as the type that ids of the aggregate have, or a natural key of the aggregate."""

_LOCK_TIMEOUT = "30s"
_EMPTY = UUID(int=0)
_STREAM_IDENTITIES = "mt_streams_identity"
"""Only there with strict stream ids."""
"""Those of which one refuses a stream that is there already."""


class QueryEventStore:
    """Reads streams for one tenant."""

    def __init__(
        self, context: EventStoreContext, connection: SessionConnection, reader: Reader, session: QuerySession
    ) -> None:
        self._context = context
        self._connection = connection
        self._reader = reader
        self._session = session

    @property
    def _tenant_id(self) -> str:
        if self._context.conjoined:
            self._reader.require_one_tenant()
        return self._reader.tenant_id

    @property
    def _tags(self) -> TagStore:
        return TagStore(self._context, self._tenant_id)

    @property
    def reads_with(self) -> SessionConnection:
        return self._connection

    async def fetch_stream(
        self,
        stream_id: StreamId,
        *,
        version: int | None = None,
        timestamp: datetime | None = None,
        from_version: int | None = None,
    ) -> list[Event[Any]]:
        """The stream's events in order, or an empty list if there is no such stream.

        They can be limited to those up to and including a `version` or `timestamp`, and to those from `from_version`.
        """
        self._check_identity(stream_id)
        conditions = [
            _OF_STREAM,
            *([sql.SQL("version <= %(version)s")] if version is not None else []),
            *([sql.SQL("timestamp <= %(timestamp)s")] if timestamp is not None else []),
            *([sql.SQL("version >= %(from_version)s")] if from_version is not None else []),
        ]
        rows = await self._fetch_events(
            conditions,
            {"id": stream_id, "version": version, "timestamp": timestamp, "from_version": from_version},
            across=True,
        )
        return await self._read_stream(stream_id, rows)

    async def _read_stream(self, stream_id: StreamId, rows: list[DictRow]) -> list[Event[Any]]:
        only_one(list({row["tenant_id"] for row in rows}), "stream", stream_id)
        _replayed.set(_replayed.get() + len(rows))
        return [await self._context.read_event(row) for row in rows]

    async def fetch_stream_state(self, stream_id: StreamId) -> StreamState | None:
        """A summary of the stream, or `None` if there is no such stream."""
        self._check_identity(stream_id)
        row = await self._fetch_stream_row(stream_id)
        return self._context.describe_stream(row) if row is not None else None

    def query_all_raw_events(self) -> EventQuery[Event[Any]]:
        """Search the events of all streams::

            e = fields(Event)
            await session.events.query_all_raw_events().where(e.timestamp > yesterday).to_page(1, size=50)

        Archived events are left out unless you ask for them. This can be slow in a large store, unless a condition on
        the sequence or stream narrows it down.
        """
        return EventQuery(self._reader, self._context, self._session)

    def query_raw_event_data_only[E: BaseModel](self, event_type: type[E]) -> EventQuery[E]:
        """Search the events of one type by their data, and get only that data.

        Conditions can use the fields of the event type, and those of `Event`. Older events that are read as this type
        because of an `upcast` are not found, because the database does not have these fields for them.
        """
        return EventQuery(self._reader, self._context, self._session, event_type)

    def query_stream_states(self) -> StreamQuery:
        """Search the streams, including archived ones. Conditions use the fields of `StreamState`."""
        return StreamQuery(self._reader, self._context)

    async def query_by_tags(self, query: TagQuery, *, include_tags: bool = False) -> list[Event[Any]]:
        """The events that have any of these tags, from all streams, in the order of the event store::

            await session.events.query_by_tags(TagQuery(student_id, course_id))

        With `include_tags`, `Event.tags` has all tags of each event, not only those that it was found by.
        """
        return await self._read_tagged(query, (), include_tags=include_tags)

    async def aggregate_by_tags[T: BaseModel](self, aggregate_type: type[T], query: TagQuery) -> T | None:
        """Build an aggregate from the events that have any of these tags, or `None` if there are none for it.

        The aggregate does not need an id, and may be of a type that is not registered.
        """
        aggregator = self._context.projections.aggregator_of(aggregate_type)
        return await aggregator.fold_query(self._session, await self._read_tagged(query, self._relevant(aggregator)))

    @repeatable
    async def events_exist(self, query: TagQuery) -> bool:
        """Whether any event has one of these tags."""
        await self._context.prepare()
        async with self._connection(single=True) as connection, connection.cursor() as cursor:
            return await self._tags.exists(cursor, query)

    def _relevant(self, aggregator: Aggregator[Any]) -> list[str]:
        """The names of the events that an aggregate is built from, or none if it wants all."""
        kinds = aggregator.handled_types
        if any(kind in (object, BaseModel) for kind in kinds):
            return []
        return self._context.registry.aliases_of(tuple(kinds))

    @repeatable
    async def _read_tagged(
        self, query: TagQuery, event_types: Sequence[str], *, include_tags: bool = False
    ) -> list[Event[Any]]:
        await self._context.prepare()
        async with (
            self._connection(single=not include_tags) as connection,
            connection.cursor(row_factory=dict_row) as cursor,
        ):
            events = [await self._context.read_event(row) for row in await self._tags.fetch(cursor, query, event_types)]
            return await self._tags.read_tags(cursor, events) if include_tags else events

    @overload
    async def load(self, event_id: UUID) -> Event[Any] | None: ...
    @overload
    async def load[E: BaseModel](self, event_id: UUID, event_type: type[E]) -> Event[E] | None: ...
    async def load(self, event_id: UUID, event_type: type[BaseModel] = BaseModel) -> Event[Any] | None:
        """One event by its own id, or `None` if there is no such event of that type."""
        for row in await self._fetch_events([sql.SQL("id = %(id)s")], {"id": event_id}):
            event = await self._context.read_event(row)
            if isinstance(event.data, event_type):
                return event
        return None

    async def aggregate_stream[T: BaseModel](
        self,
        aggregate_type: type[T],
        stream_id: StreamReference,
        *,
        version: int | None = None,
        timestamp: datetime | None = None,
        state: T | None = None,
        from_version: int | None = None,
    ) -> T | None:
        """Build an aggregate from the stream's events, optionally as it was at a version or time.

        The result is `None` if the stream has not reached that version. To go on from an earlier `state`, give the
        first version that is not part of it as `from_version`. That state may be changed. If there are no such events,
        it is the result.
        """
        if (home := self._home_of(aggregate_type)) is not self:
            return await home.aggregate_stream(
                aggregate_type, stream_id, version=version, timestamp=timestamp, state=state, from_version=from_version
            )
        aggregator = self._aggregator(aggregate_type)  # This also makes its events known.
        own_id = self._check_identity(self._own_id(aggregate_type, stream_id))
        events = await self.fetch_stream(own_id, version=version, timestamp=timestamp, from_version=from_version)
        if events and version is not None and version > events[-1].version:
            return None
        return await aggregator.fold(self._session, events, state)

    async def aggregate_stream_to_last_known[T: BaseModel](
        self,
        aggregate_type: type[T],
        stream_id: StreamReference,
        *,
        version: int | None = None,
        timestamp: datetime | None = None,
    ) -> T | None:
        """Build an aggregate as it was before its events deleted it, optionally up to a version or time.

        Like `aggregate_stream`, this is `None` if the stream has not reached that version.
        """
        if (home := self._home_of(aggregate_type)) is not self:
            return await home.aggregate_stream_to_last_known(
                aggregate_type, stream_id, version=version, timestamp=timestamp
            )
        aggregator = self._aggregator(aggregate_type)  # This also makes its events known.
        own_id = self._check_identity(self._own_id(aggregate_type, stream_id))
        events = await self.fetch_stream(own_id, version=version, timestamp=timestamp)
        if events and version is not None and version > events[-1].version:
            return None
        return await aggregator.fold_to_last_known(self._session, events)

    async def fetch_document_events(
        self,
        model: type[BaseModel],
        document_id: DocumentId,
        *,
        after: int = 0,
        limit: int | None = None,
        scan_window: int | None = None,
    ) -> DocumentEvents:
        """The events that a projection builds a document from, even if they are of many streams::

            found = await session.events.fetch_document_events(Department, "engineering")
            steps = await session.events.step_through_all(Department, found.events)

        They can be limited to those after a sequence number, and to the first few of them. A projection that builds
        documents from many streams must be able to find the events of one, for which it may need a slice index; see
        `IdentityAccess`. Otherwise, give a `scan_window`: how many events to look at.
        """
        if (home := self._home_of(model)) is not self:
            return await home.fetch_document_events(
                model, document_id, after=after, limit=limit, scan_window=scan_window
            )
        source = self._context.projections.registered_source_of(model)
        identity = plain(document_id)
        if not self._reader.storage.registry.mapping_for(model).is_own_id(identity):
            raise ConfigurationError(f"{document_id!r} is not an id of {model.__name__}")
        archived = source.include_archived_events
        only, stream_type = self._context.only_streams_of(source.stream_type)
        if source.grouping is None:
            own: list[sql.Composable] = [sql.SQL("stream_id = %(id)s and not is_skipped{}").format(only)]
            if not archived:
                own.append(sql.SQL("not is_archived"))
            rows = await self._fetch_events(own, {"id": identity, **stream_type}, order="seq_id")
            events = [event for event in [await self._context.read_event(row) for row in rows] if source.handles(event)]
            return DocumentEvents([event for event in events if event.sequence > after][:limit], is_complete=True)
        await self._context.prepare()
        if source.identity_access is IdentityAccess.SCAN_ONLY and scan_window is not None:
            types = self._context.registry.aliases_of(tuple(source.event_types) or (BaseModel,))
            in_range = sql.SQL("seq_id > %(after)s and type = any(%(types)s) and not is_skipped{}").format(only)
            conditions: list[sql.Composable] = [in_range] if archived else [in_range, sql.SQL("not is_archived")]
            values = {"after": after, "types": types, **stream_type}
            rows = await self._fetch_events(conditions, values, order="seq_id", limit=scan_window)
            events = [await self._context.read_event(row) for row in rows]
            if source.grouping.tag_types:
                async with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
                    events = await TagStore(self._context, self._reader.tenant_id).read_tags(cursor, events)
            chosen = await self._chosen(source.grouping, identity, events)
            return DocumentEvents(chosen[:limit], is_complete=len(rows) < scan_window)
        index = slice_index_of(
            self._context, self._reader.storage.registry, source, self._context.partition_of(self._tenant_id)
        )
        by_index = index is not None and not source.grouping.can_be_reversed
        if by_index and index is not None:
            await self._reader.storage.slice_index(index.name, self._reader.storage.registry.mapping_for(model).id_type)
        async with self._connection() as connection:
            found = await find_events(
                self._context,
                connection,
                source,
                source.grouping,
                index,
                identity,
                self._tenant_id,
                after=after,
                up_to=_NO_END,
            )
            # What the index has is what the projection has applied.
            start = await index.starts_after(connection) if by_index and index is not None else 0
        chosen = await self._chosen(source.grouping, identity, found)
        return DocumentEvents(chosen[:limit], is_complete=start is not None and start <= after)

    async def _chosen(
        self, grouping: MultiStreamProjection[Any], document_id: DocumentId, events: Sequence[Event[Any]]
    ) -> list[Event[Any]]:
        """Those of the stored events that belong to a document."""
        stored = [self._context.as_stored(event) for event in events]
        sequences = {event.sequence for event in await grouping.group_of(self._session, document_id, stored)}
        return [event for event in events if event.sequence in sequences]

    async def step_through[T: BaseModel](
        self, aggregate_type: type[T], events: Sequence[Event[Any]], *, start: T | None = None
    ) -> list[AggregateStep[T]]:
        """Apply events to one aggregate, and return its state before and after each. Nothing is stored::

            for step in await session.events.step_through(Order, await session.events.fetch_stream(order_id)):
                print(step.event.type_name, step.after)

        This shows which event is to blame for a wrong document. `start` is the state to begin with, and stays as it
        is. Use `step_through_all` for aggregates that are built from many streams.
        """
        source = self._source(aggregate_type)
        if not events:
            return []
        return await step_through(self._session, source, events[-1].stream_id, events, start)

    async def step_through_all[T: BaseModel](
        self, aggregate_type: type[T], events: Sequence[Event[Any]]
    ) -> dict[DocumentId, list[AggregateStep[T]]]:
        """Like `step_through`, but for all aggregates that the events belong to, by their ids."""
        source = self._context.projections.source_of(aggregate_type, grouped=True)
        groups: dict[DocumentId, list[Event[Any]]] = {}
        if source.grouping is not None:
            groups = dict(await source.grouping.group(self._session, events))
        else:
            for event in events:
                groups.setdefault(event.stream_id, []).append(event)
        groups = {identity: group for identity, group in groups.items() if any(map(source.handles, group))}
        await source.aggregator.enrich(self._session, [event for group in groups.values() for event in group])
        return {
            identity: await step_through(self._session, source, identity, group, enriched=True)
            for identity, group in groups.items()
        }

    async def fetch_latest[T: BaseModel](self, aggregate_type: type[T], stream_id: StreamReference) -> T | None:
        """The current state of an aggregate, for reading only. The stream can be given by a `NaturalKey` too.

        This is the stored document if the aggregate has an inline snapshot. An async one is completed with the events
        that it does not reflect yet.
        """
        if (home := self._home_of(aggregate_type)) is not self:
            return await home.fetch_latest(aggregate_type, stream_id)
        while found := await self._find_stream(aggregate_type, stream_id):
            aggregate, reached = await self._read_current(aggregate_type, found.id, None)
            if await self._still_has_key(aggregate_type, stream_id, found, reached):
                return aggregate
        return None

    async def fetch_latest_json(self, aggregate_type: type[BaseModel], stream_id: StreamReference) -> str | None:
        """Like `fetch_latest`, but as JSON, for a web API that passes it on.

        An inline snapshot is returned as it is stored, without making an object of it.
        """
        if (home := self._home_of(aggregate_type)) is not self:
            return await home.fetch_latest_json(aggregate_type, stream_id)
        source = self._source(aggregate_type)
        if source.lifecycle is ProjectionLifecycle.INLINE:
            while found := await self._find_stream(aggregate_type, stream_id):
                if await find_deleted(self._reader, source, [found.id]):
                    return None
                text = await self._reader.load_json(aggregate_type, found.id)
                if await self._still_has_key(aggregate_type, stream_id, found, None):
                    return text
            return None
        aggregate = await self.fetch_latest(aggregate_type, stream_id)
        return self._context.serializer.dumps(aggregate) if aggregate is not None else None

    @repeatable
    async def _find_stream(self, aggregate_type: type[BaseModel], reference: StreamReference) -> FoundStream | None:
        """The stream with a natural key, if there is one. An id stands for itself."""
        # First, because this checks the type.
        key = self._source(aggregate_type).natural_keys.lookups.get(type(reference))
        if key is None:
            self._context.projections.check_key_is_registered(aggregate_type, type(reference))
            return FoundStream(self._check_identity(self._own_id(aggregate_type, reference)), None)
        await self._context.prepare()
        await open_lookups(self._context, self._reader.storage)
        async with self._connection() as connection:
            return await KeyLookup(self._context, key).find(connection, self._tenant_id, plain(reference))

    def _own_id(self, aggregate_type: type[BaseModel], reference: StreamReference) -> StreamReference:
        """The id of a stream, also if it is given as the type that ids of the aggregate have."""
        if isinstance(reference, RootModel):
            source = self._source(aggregate_type)
            if type(reference) is self._context.projections.typed_id_of(source):
                return plain(reference)  # type: ignore[no-any-return]
        return reference

    async def _still_has_key(
        self, aggregate_type: type[BaseModel], reference: StreamReference, found: FoundStream, reached: int | None
    ) -> bool:
        """Whether a stream that was found by its natural key still had that when it was read.

        Only another event can take the key away, or archiving. So this asks again only if there may be one after the
        version that the stream was found at. `reached` is the version that was read, if that is known.
        """
        if found.version is None or (reached and reached <= found.version):
            return True
        now = await self._find_stream(aggregate_type, reference)
        return now is not None and now.id == found.id

    async def _current[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamId, stream_version: int | None
    ) -> T | None:
        """An aggregate from its snapshot, if it has one, and the events after that."""
        aggregate, _ = await self._read_current(aggregate_type, stream_id, stream_version)
        return aggregate

    async def _read_current[T: BaseModel](
        self,
        aggregate_type: type[T],
        stream_id: StreamId,
        stream_version: int | None,
        rows: list[DictRow] | None = None,
    ) -> tuple[T | None, int | None]:
        """Like `_current`, with the version of the last event in it. That is unknown if the aggregate is gone.

        The rows of a live aggregate can be given, if they were read already.
        """
        source = self._source(aggregate_type)
        aggregator = source.aggregator
        if source.lifecycle is ProjectionLifecycle.LIVE:
            events = await (self.fetch_stream(stream_id) if rows is None else self._read_stream(stream_id, rows))
            return await aggregator.fold(self._session, events), events[-1].version if events else None
        snapshot = next(iter(await self._reader.load(aggregate_type, [stream_id])), None)
        known = version_of(self._reader, snapshot) if snapshot is not None else 0
        is_deleted = snapshot is not None and bool(await find_deleted(self._reader, source, [stream_id]))
        if snapshot is not None and (
            source.lifecycle is ProjectionLifecycle.INLINE if stream_version is None else known >= stream_version
        ):
            return (snapshot, known) if not is_deleted else (None, None)
        if is_deleted:
            snapshot = None
        events = await self.fetch_stream(stream_id, from_version=known + 1)
        if snapshot is not None and not events and stream_version is None:
            await self._check_stream_of_snapshot(aggregate_type, stream_id)
        aggregate = await fold_onto(self._session, self._reader, aggregator, snapshot, events)
        return aggregate, events[-1].version if events else known

    async def _check_stream_of_snapshot(self, aggregate_type: type[BaseModel], stream_id: StreamId) -> None:
        if await self._fetch_stream_row(stream_id) is None:
            raise SnapshotWithoutStreamError(aggregate_type, stream_id)

    async def _check_no_snapshot(self, aggregate_type: type[BaseModel], stream_id: StreamId) -> None:
        """Refuse to start a stream if an async snapshot of an earlier one is left, which would be continued."""
        source = self._source(aggregate_type)
        if source.lifecycle is not ProjectionLifecycle.ASYNC:
            return
        if await self._reader.load(aggregate_type, [stream_id]) and not await find_deleted(
            self._reader, source, [stream_id]
        ):
            # If the stream was started and projected in between, the save finds that out.
            await self._check_stream_of_snapshot(aggregate_type, stream_id)

    def _home_of(self, aggregate_type: type[BaseModel]) -> QueryEventStore:
        """Where the streams of an aggregate are, which is elsewhere if it is global."""
        is_elsewhere = self._context.conjoined and self._reader.tenant_id != DEFAULT_TENANT
        if is_elsewhere and aggregate_type in self._context.projections.global_aggregates:
            return self._session.for_tenant(DEFAULT_TENANT).events
        return self

    def _aggregator[T: BaseModel](self, aggregate_type: type[T]) -> Aggregator[T]:
        return self._source(aggregate_type).aggregator

    def _source[T: BaseModel](self, aggregate_type: type[T]) -> AggregateSource[T]:
        return self._context.projections.source_of(aggregate_type)

    def _selecting_stream(self, stream_id: StreamId, *, lock: bool = False) -> tuple[sql.Composed, dict[str, object]]:
        query = sql.SQL("select * from {table} where id = %(id)s{tenant} order by is_archived limit 1{lock}").format(
            table=self._context.table("mt_streams"),
            tenant=sql.SQL(" and tenant_id = %(tenant)s" if self._context.conjoined else ""),
            lock=sql.SQL(" for update" if lock else ""),
        )
        return query, {"id": stream_id, "tenant": self._tenant_id}

    @repeatable
    async def _fetch_stream_row(self, stream_id: StreamId, *, lock: bool = False) -> DictRow | None:
        await self._context.prepare()
        async with self._connection(single=not lock) as connection, connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(*self._selecting_stream(stream_id, lock=lock))
            return await cursor.fetchone()

    @repeatable
    async def _fetch_stream_row_and_events(self, stream_id: StreamId) -> tuple[DictRow | None, list[DictRow]]:
        """Ask for the row and then the events of a stream, without waiting in between.

        The order matters: if events arrive meanwhile, the row must be the older one, so that a save is refused.
        """
        await self._context.prepare()
        async with (
            self._connection(single=True) as connection,
            connection.cursor(row_factory=dict_row) as stream,
            connection.cursor(row_factory=dict_row) as events,
        ):
            async with connection.pipeline():
                await stream.execute(*self._selecting_stream(stream_id))
                events.adapters.register_loader("jsonb", TextLoader)  # The data is read from its text.
                await events.execute(*self._selecting_events([_OF_STREAM], {"id": stream_id}, across=True))
            return await stream.fetchone(), await events.fetchall()

    @repeatable
    async def _fetch_events(
        self,
        conditions: Sequence[sql.Composable],
        values: dict[str, object],
        *,
        order: LiteralString = "version",
        limit: int | None = None,
        across: bool = False,
    ) -> list[DictRow]:
        """The rows of events. With `across`, a session for several tenants finds those of each."""
        await self._context.prepare()
        async with self._connection(single=True) as connection, connection.cursor(row_factory=dict_row) as cursor:
            cursor.adapters.register_loader("jsonb", TextLoader)  # The data is read from its text.
            await cursor.execute(*self._selecting_events(conditions, values, order=order, limit=limit, across=across))
            return await cursor.fetchall()

    def _selecting_events(
        self,
        conditions: Sequence[sql.Composable],
        values: dict[str, object],
        *,
        order: LiteralString = "version",
        limit: int | None = None,
        across: bool = False,
    ) -> tuple[sql.Composed, dict[str, object]]:
        if self._context.conjoined:
            scope = self._reader.scope if across else None
            tenants = [self._tenant_id] if scope is None else scope.tenants
            if tenants is not None:
                conditions = [*conditions, sql.SQL("tenant_id = any(%(tenants)s)")]
                values = {**values, "tenants": list(tenants)}
        # The JSON is read as text, to keep numbers exact.
        query = sql.SQL(
            "select e.*, data::text as json from {table} e where {conditions} order by {order} limit %(limit)s"
        ).format(
            table=self._context.table("mt_events"),
            conditions=sql.SQL(" and ").join(conditions),
            order=sql.SQL(order),
        )
        return query, {**values, "limit": limit}

    def _check_identity(self, stream_id: StreamReference) -> StreamId:
        identity = self._context.options.stream_identity
        expected = UUID if identity is StreamIdentity.GUID else str
        if not isinstance(stream_id, expected):
            raise ConfigurationError(
                f"this store has {identity.name} stream ids (StoreOptions.stream_identity),"
                f" so {stream_id!r} must be a {expected.__name__}"
            )
        return stream_id

    def _check_writable(self, stream_id: StreamReference) -> StreamId:
        """An empty id mostly comes from a variable that was never set, so nothing is stored under it."""
        checked = self._check_identity(stream_id)
        if checked in ("", _EMPTY):
            raise ValueError("a stream cannot have an empty id")
        return checked


class EventStream[T: BaseModel]:
    """A stream fetched for writing: its aggregate, and a guard on its version."""

    def __init__(
        self,
        pending: PendingStream,
        aggregate: T | None,
        starting_version: int,
        complete: Callable[[BaseModel | NewEvent[Any]], NewEvent[Any]],
        reopen: Callable[[StreamId], PendingStream] = PendingStream,
    ) -> None:
        self._pending = pending
        self._complete = complete
        self._reopen = reopen
        self.aggregate = aggregate
        """The aggregate as it was when fetched, or `None` if it does not exist."""
        self.starting_version = starting_version
        """The stream's version when it was fetched, or 0 for a new stream."""

    @property
    def id(self) -> StreamId:
        return self._pending.id

    @property
    def current_version(self) -> int:
        """The version the stream will have when saved."""
        return self.starting_version + len(self._pending.events)

    @property
    def events(self) -> tuple[NewEvent[Any], ...]:
        """The events waiting to be saved."""
        return tuple(self._pending.events)

    @property
    def always_enforce_consistency(self) -> bool:
        """Whether saving checks the version even if nothing was appended."""
        return self._pending.always_enforce_consistency

    @always_enforce_consistency.setter
    def always_enforce_consistency(self, value: bool) -> None:
        self._pending.always_enforce_consistency = value

    def append(self, *events: BaseModel | NewEvent[Any]) -> None:
        """Append events. Saving them fails with `ConcurrencyError` if the stream has changed since it was fetched."""
        if not self._pending.is_open:
            raise ConfigurationError(
                f"stream {str(self.id)!r} was already saved or ejected; fetch it again, or use fast_forward()"
            )
        self._pending.events.extend([self._complete(event) for event in events])
        if events and self._pending.expected_version is not None:
            # If the stream was fetched again since, these events are still based on what this one says.
            self._pending.expected_version = min(self._pending.expected_version, self.starting_version)

    def fast_forward(self) -> None:
        """Go on with this stream after the session was saved, without fetching it again.

        More events can be appended then. Saving them fails with `ConcurrencyError` if anyone else has changed the
        stream since the last save. The aggregate stays as it was. Before the session is saved, this does nothing.
        """
        if self._pending.is_open:
            return
        if not self._pending.is_saved:
            raise ConfigurationError(
                f"stream {str(self.id)!r} was ejected, so its events were not saved; fetch it again"
            )
        version, checks = self.current_version, self.always_enforce_consistency
        self._pending = self._reopen(self.id)
        if self._pending.expected_version is None:
            self._pending.expected_version = version
        self._pending.always_enforce_consistency |= checks
        self.starting_version = version


class EventStore(QueryEventStore):
    """Reads streams, and collects events to append when the session is saved."""

    def __init__(
        self,
        context: EventStoreContext,
        connection: SessionConnection,
        reader: Reader,
        session: DocumentSession,
    ) -> None:
        super().__init__(context, connection, reader, session)
        self._metadata = session.metadata
        self._writer = session
        self._save = session.save_changes
        self._pending: list[PendingStream] = []
        self._archiving: dict[StreamId, bool] = {}
        """The streams to archive, or with `False` to make active again."""
        self._doomed: set[StreamId] = set()
        self._changes: list[EventChange] = []
        self._compactions: list[Compaction] = []
        self._captured: dict[VersionKey, Captured] = {}
        """What `fetch_for_writing_by_tags` depends on."""
        self._reads: list[BoundaryRead] = []
        self._assignments: list[tuple[Tag, tuple[Predicate, ...]]] = []
        self._fetched: dict[AggregateKey, CachedAggregate] = {}
        """What goes into the cache once this is saved."""
        self._has_rewritten = False
        self._has_compacted = False
        self._boundaries: list[tuple[BoundaryKey, RememberedBoundary, int]] = []
        """What was read for decisions whose state is remembered, and the generation of the cache at that time."""
        self._checked: tuple[Mapping[VersionKey, int | None], tuple[int, ...]] = ({}, ())
        """The versions of tags after the last save, and the events that it has appended."""
        self._shared: set[StreamId] = set()
        """The streams that were fetched here, but belong to all tenants."""
        self._origins: dict[UUID, str] = {}
        """The tenants that have appended events to streams that belong to all, by the ids of the events."""
        self._has_handed_over = False

    def start_stream(
        self,
        stream_id: StreamId | None,
        *events: BaseModel | NewEvent[Any],
        aggregate: type[BaseModel] | None = None,
    ) -> StreamId:
        """Start a stream, and return its id. Pass `None` to have one generated.

        Saving fails with `StreamAlreadyExistsError` if the id is in use.
        """
        if stream_id is None:
            stream_id = self._new_stream_id()
        self._check_writable(stream_id)
        if not events:
            raise EmptyEventStreamError(stream_id)
        if aggregate is None and self._context.options.mandatory_stream_types:
            raise StreamTypeMissingError(stream_id)
        self._pending.append(
            PendingStream(
                id=stream_id,
                events=[self._new_event(event) for event in events],
                is_new=True,
                aggregate_type=aggregate_alias(aggregate) if aggregate else None,
                expected_version=0,
            )
        )
        return stream_id

    def _new_stream_id(self) -> StreamId:
        guid = uuid7()
        return guid if self._context.options.stream_identity is StreamIdentity.GUID else str(guid)

    def append(self, stream_id: StreamId, *events: BaseModel | NewEvent[Any]) -> None:
        """Append events, starting the stream if it does not exist."""
        self._check_writable(stream_id)
        if events:
            home = self._home if stream_id in self._shared else self
            home._pending_stream(stream_id).events.extend([self._new_event_for(home, event) for event in events])

    def archive_stream(self, stream_id: StreamId) -> None:
        """Set a stream aside: its events are kept, but are no longer read or projected, and none can be appended.

        Documents that were built from it stay as they are, until the projection is rebuilt. This happens before
        events are appended, so a save cannot both append to a stream and archive it. Append an `Archived` event for
        that.
        """
        self._check_identity(stream_id)
        self._archiving[stream_id] = True

    def unarchive_stream(self, stream_id: StreamId) -> None:
        """Make an archived stream active again. Async projections do not go back for events they passed by."""
        self._check_identity(stream_id)
        self._archiving[stream_id] = False

    def tombstone_stream(self, stream_id: StreamId) -> None:
        """Delete a stream and all of its events for good, including those that are appended in the same save.

        Documents that were built from it stay; delete them too if they should go.
        """
        self._check_identity(stream_id)
        self._doomed.add(stream_id)

    def overwrite_event(self, event: Event[Any]) -> None:
        """Replace the data and headers of a stored event by those of this one, which has the same sequence number::

            session.events.overwrite_event(replace(event, data=corrected))

        This rewrites history. What was built from the event stays as it is until you rebuild it. Properties in the
        JSON that the class of the event does not have are lost.
        """
        self._changes.append(EventChange(event.sequence, event.data, event.headers, tenant_id=event.tenant_id))

    def completely_replace_event(self, sequence: int, data: BaseModel) -> UUID:
        """Put another event in the place of a stored one, of which only the stream and version remain.

        Returns its id. The same warnings as for `overwrite_event` apply.
        """
        new_id = uuid7()
        self._changes.append(EventChange(sequence, data, new_id=new_id))
        return new_id

    async def compact_stream[T: BaseModel](
        self,
        aggregate_type: type[T],
        stream_id: StreamReference,
        *,
        version: int | None = None,
        timestamp: datetime | None = None,
        archive: Callable[[DocumentSession, Sequence[Event[Any]]], Awaitable[None]] | None = None,
    ) -> bool:
        """Replace the events of a stream by one with a snapshot of its aggregate, once the session is saved::

            await session.events.compact_stream(Equipment, equipment_id, timestamp=a_month_ago)

        This deletes events for good, but only those up to the `version` or `timestamp`, if given. To keep them
        elsewhere, pass a function as `archive`. It gets the session, and all events that are about to be replaced.
        If it raises an error, nothing is compacted. The aggregate continues from the snapshot. Other
        aggregates that are built from the same stream must handle the `Compacted` event, or they lose their past.

        The result is `False` if there is nothing to compact, or if the aggregate does not exist at that point. This
        fails with `CompactingTooEarlyError` while an async projection or subscription of this store has not read the
        events. Those that only a .NET application knows are not checked. To read the stream, such an application needs
        ``opts.Events.AddEventType<Compacted<Order>>()``.
        """
        stream_id = self._check_writable(self._own_id(aggregate_type, stream_id))
        if self._is_global(aggregate_type):
            return await self._home.compact_stream(
                aggregate_type, stream_id, version=version, timestamp=timestamp, archive=archive
            )
        aggregator = self._aggregator(aggregate_type)
        events = await self.fetch_stream(stream_id, version=version, timestamp=timestamp)
        if not events or (len(events) == 1 and isinstance(events[0].data, aggregator.compacted)):
            return False
        last = events[-1]
        if (snapshot := await aggregator.fold(self._session, events)) is None:
            return False
        if type(snapshot) is not aggregate_type:
            # The event does not say which class it was.
            raise ConfigurationError(
                f"the stream {stream_id} cannot be compacted, because its {aggregate_type.__name__} is a"
                f" {type(snapshot).__name__}"
            )
        async with self._connection() as connection:
            await check_progress(self._context, connection, aggregate_type, events)
        if archive is not None:
            await archive(self._writer, events)
        origin = {"previous_stream_id" if isinstance(stream_id, UUID) else "previous_stream_key": stream_id}
        self.completely_replace_event(last.sequence, aggregator.compacted(snapshot=snapshot, **origin))
        self._compactions.append(Compaction(stream_id, last.version, [event.sequence for event in events[:-1]]))
        return True

    async def fetch_for_writing[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamReference, *, expected_version: int | None = None
    ) -> EventStream[T]:
        """Load an aggregate in order to append to its stream, which can be given by a `NaturalKey` too.

        If there is no such stream, this starts one. With a natural key, the first event must set that.

        Saving fails with `ConcurrencyError` if the stream has changed in the meantime. If the caller already knows
        which version it means to change, `expected_version` makes this fail at once when that is not the current one.
        """
        return await self._fetch_for_writing(aggregate_type, stream_id, expected_version, lock=False)

    async def decide[C, T: BaseModel](
        self,
        state_type: type[T],
        stream_id: StreamReference,
        decide: Decide[C, T],
        command: C,
        *,
        expected_version: int | None = None,
    ) -> EventStream[T]:
        """Append the events that a pure function decides on, given a command and the current state of the stream::

            def ship(command: ShipOrder, order: Order | None) -> OrderShipped | None: ...

            await session.events.decide(Order, order_id, ship, ShipOrder(carrier="DHL"))
            await session.save_changes()

        This is `fetch_for_writing` for the decider pattern, so saving fails with `ConcurrencyError` if the stream has
        changed in the meantime. If the session does nothing else, use `DocumentStore.decide`, which then decides again.
        """
        stream = await self.fetch_for_writing(state_type, stream_id, expected_version=expected_version)
        stream.append(*events_of(decide, command, stream.aggregate))
        return stream

    async def decide_by_tags[C, T: BaseModel](
        self, state_type: type[T], query: TagQuery, decide: Decide[C, T], command: C
    ) -> EventBoundary[T]:
        """Like `decide`, for a decision that depends on the events with some tags; see `fetch_for_writing_by_tags`."""
        boundary = await self.fetch_for_writing_by_tags(state_type, query)
        boundary.append(*events_of(decide, command, boundary.aggregate))
        return boundary

    async def fetch_many_for_writing[T: BaseModel](
        self, aggregate_type: type[T], stream_ids: Iterable[StreamReference]
    ) -> list[EventStream[T]]:
        """Like `fetch_for_writing` for several streams, in the order of their ids. Each keeps its own version."""
        ids = list(stream_ids)
        if len({plain(stream_id) for stream_id in ids}) < len(ids):
            raise ValueError("a stream cannot be fetched more than once")
        if self._connection.is_batching or len(ids) < 2:
            return [await self.fetch_for_writing(aggregate_type, stream_id) for stream_id in ids]
        home = self._home if self._is_global(aggregate_type) else self
        before = len(home._pending)
        streams = await self._connection.batch([self.fetch_for_writing(aggregate_type, stream_id) for stream_id in ids])
        # They were found in any order, but their events should be saved in this one.
        places = {stream.id: place for place, stream in enumerate(streams)}
        home._pending[before:] = sorted(home._pending[before:], key=lambda stream: places[stream.id])
        return streams

    async def project_latest[T: BaseModel](self, aggregate_type: type[T], stream_id: StreamReference) -> T | None:
        """The aggregate as it will be once this session is saved. A `NaturalKey` finds a stream that has it already.

        If it takes metadata from its events, and that has to match as well, use `project_latest_for_commit`.
        """
        if self._is_global(aggregate_type):
            if (shared := await self._home._find_stream(aggregate_type, stream_id)) is None:
                return None
            self._share(shared.id)
            return await self._home.project_latest(aggregate_type, shared.id)
        if (found := await self._find_stream(aggregate_type, stream_id)) is None:
            return None
        stream_id = found.id
        pending = [event for stream in self._pending if stream.id == stream_id for event in stream.events]
        if not pending:
            return await self.fetch_latest(aggregate_type, stream_id)
        row = await self._fetch_stream_row(stream_id)
        version = row["version"] if row else 0
        current = await self._current(aggregate_type, stream_id, version) if row else None
        events = [
            self._context.as_stored(self._as_event(stream_id, event, version + i, 0))
            for i, event in enumerate(pending, 1)
        ]
        return await self._aggregator(aggregate_type).fold(self._session, self._with_origins(events), current)

    async def project_latest_for_commit[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamReference
    ) -> T | None:
        """The aggregate exactly as the save will leave it, for a response or a document that has to match it::

            stream = await session.events.fetch_for_writing(Order, order_id)
            stream.append(OrderShipped())
            order = await session.events.project_latest_for_commit(Order, order_id)
            session.store(Receipt(id=order_id, order_version=order.version))
            await session.save_changes()

        The pending events keep the user name, correlation id, causation id and headers that the session has now. What
        it does not have yet can still be added until it is saved. Events that are appended later are not part of the
        result.

        The version must be known, so fetch the stream for writing, or start it. If another save changes it first, that
        of this session fails with `ConcurrencyError`, and so does this, if it is already the case.
        """
        stream_id = self._check_identity(self._own_id(aggregate_type, stream_id))
        if self._is_global(aggregate_type):
            self._share(stream_id)
            return await self._home.project_latest_for_commit(aggregate_type, stream_id)
        streams = [stream for stream in self._pending if stream.id == stream_id and stream.events]
        if any(stream.expected_version is None and not stream.is_new for stream in streams):
            raise ConfigurationError(
                f"it is not known which version stream {str(stream_id)!r} will have when this is saved; append to it"
                " with fetch_for_writing(), or start it with start_stream()"
            )
        if streams:
            row = await self._fetch_stream_row(stream_id)
            version = row["version"] if row else 0
            for stream in streams:
                if stream.is_new and row is not None:
                    raise StreamAlreadyExistsError(stream_id)
                if stream.expected_version not in (None, version):
                    raise StreamVersionError(stream_id, stream.expected_version, version)
        for stream in streams:
            stream.events[:] = [self._with_metadata(event) for event in stream.events]
        return await self.project_latest(aggregate_type, stream_id)

    def _with_metadata(self, event: NewEvent[Any]) -> NewEvent[Any]:
        metadata = self._metadata
        return replace(
            event,
            correlation_id=event.correlation_id or metadata.correlation_id,
            causation_id=event.causation_id or metadata.causation_id,
            user_name=event.user_name or metadata.last_modified_by,
            headers={**metadata.headers, **event.headers},
        )

    async def fetch_for_exclusive_writing[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamReference
    ) -> EventStream[T]:
        """Like `fetch_for_writing`, but make other writers of this stream wait until this session is done.

        Fails with `StreamLockedError` if another session keeps the stream locked for too long.
        """
        await self._context.prepare()
        await self._connection.begin()
        return await self._fetch_for_writing(aggregate_type, stream_id, None, lock=True)

    @asynccontextmanager
    async def write_to_aggregate[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamReference, *, expected_version: int | None = None
    ) -> AsyncGenerator[EventStream[T]]:
        """Fetch a stream for writing, and save the whole session at the end of the block, unless that fails::

        async with session.events.write_to_aggregate(Order, order_id) as stream:
            if stream.aggregate and not stream.aggregate.shipped:
                stream.append(OrderShipped(carrier="DHL"))
        """
        yield await self.fetch_for_writing(aggregate_type, stream_id, expected_version=expected_version)
        await self._save()

    @asynccontextmanager
    async def write_exclusively_to_aggregate[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamReference
    ) -> AsyncGenerator[EventStream[T]]:
        """Like `write_to_aggregate`, but other writers of the stream wait. See `fetch_for_exclusive_writing`."""
        yield await self.fetch_for_exclusive_writing(aggregate_type, stream_id)
        await self._save()

    async def _fetch_for_writing[T: BaseModel](
        self, aggregate_type: type[T], reference: StreamReference, expected_version: int | None, *, lock: bool
    ) -> EventStream[T]:
        if self._is_global(aggregate_type):
            if isinstance(reference, UUID | str):
                self._share(reference)
            home = self._home
            fetched = await home._fetch_for_writing(aggregate_type, reference, expected_version, lock=lock)
            self._share(fetched.id)
            fetched._complete = partial(self._new_event_for, home)
            return fetched
        found = await self._find_stream(aggregate_type, reference)
        stream_id = self._check_writable(found.id) if found is not None else self._new_stream_id()
        try:
            if lock:
                async with self._connection() as connection:
                    await connection.execute(sql.SQL("set local lock_timeout = {}").format(_LOCK_TIMEOUT))
            # The version first: if events arrive in between, the save is refused rather than based on old state.
            rows: list[DictRow] | None = None
            if found is not None and not lock and self._reads_at_once(aggregate_type, found):
                row, rows = await self._fetch_stream_row_and_events(stream_id)
            else:
                row = await self._fetch_row_for_writing(stream_id, lock=lock)
            # The stream may have lost its natural key in between, above all while this waited for the lock.
            while _may_have_moved(found, row, lock=lock):
                now = await self._find_stream(aggregate_type, reference)
                if (now and now.id) == (found and found.id):
                    break
                found, stream_id = now, now.id if now is not None else self._new_stream_id()
                row = await self._fetch_row_for_writing(stream_id, lock=lock)
        except StreamLockedError:
            await self._connection.rollback()
            raise
        version = row["version"] if row else 0
        if expected_version is not None and expected_version != version:
            raise StreamVersionError(plain(reference), expected_version, version)
        _replayed.set(0)
        aggregate, reached = await self._load_for_writing(aggregate_type, stream_id, row, rows)
        while not lock and reached is not None and reached > version:
            # An event has arrived between the two reads, or this is a snapshot with a version of its own.
            row, before = await self._fetch_stream_row(stream_id), version
            version = row["version"] if row else 0
            if expected_version is not None and expected_version != version:
                raise StreamVersionError(plain(reference), expected_version, version)
            is_cached = aggregate_type in self._context.registry.cached_for_writing
            if version == before or (version == reached and not is_cached):
                break
            # To remember an aggregate, it is read together with its version.
            aggregate, reached = await self._load_for_writing(aggregate_type, stream_id, row)
        if self._context.options.telemetry.fetch_for_writing_metrics:
            plan = self._source(aggregate_type).lifecycle.name.capitalize()
            measure_fetch(aggregate_type, plan, _replayed.get())

        pending = self._pending_stream(stream_id)
        # Fetched again, this is about the stream as it is now, unless something was already decided on its older state.
        if pending.expected_version is None or not (pending.events or pending.always_enforce_consistency):
            pending.expected_version = version
        if pending.aggregate_type is None and version == 0:
            pending.aggregate_type = aggregate_alias(aggregate_type)
        return EventStream(pending, aggregate, version, self._new_event, self._pending_stream)

    def _reads_at_once(self, aggregate_type: type[BaseModel], found: FoundStream) -> bool:
        """Whether all events of the stream will be needed, whatever its row says, and the stream is sure."""
        return (
            found.version is None  # Otherwise, it was found by a natural key, which may have moved.
            and self._source(aggregate_type).lifecycle is ProjectionLifecycle.LIVE
            and aggregate_type not in self._context.registry.cached_for_writing
            and not self._connection.is_batching
        )

    async def _fetch_row_for_writing(self, stream_id: StreamId, *, lock: bool) -> DictRow | None:
        if not lock:
            return await self._fetch_stream_row(stream_id)
        with self._connection.locking(stream_id):
            return await self._fetch_stream_row(stream_id, lock=True)

    async def _load_for_writing[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamId, row: DictRow | None, rows: list[DictRow] | None = None
    ) -> tuple[T | None, int | None]:
        """The aggregate of a stream, from the cache if possible, and the version of the last event in it, if known."""
        version = row["version"] if row else 0
        if row is None:
            await self._check_no_snapshot(aggregate_type, stream_id)
        if aggregate_type not in self._context.registry.cached_for_writing:
            return await self._read_current(aggregate_type, stream_id, version, rows) if row else (None, None)
        key = AggregateKey(aggregate_type, self._context.name, self._tenant_id, stream_id)
        # Even if there is no stream, or an entry could outlive it and be taken for that of a new one with this id.
        cached = self._context.options.aggregate_write_cache.take(key)
        self._fetched.pop(key, None)
        if row is None:
            return None, None
        if row["is_archived"]:
            return await self._read_current(aggregate_type, stream_id, version)
        reached: int | None = version
        source = self._source(aggregate_type)
        aggregate = await self._continue(source, stream_id, cached, version) if cached is not None else None
        if source.lifecycle is ProjectionLifecycle.LIVE:
            if aggregate is None:
                aggregate, reached = await self._read_current(aggregate_type, stream_id, version)
            is_current = aggregate is not None and reached == version
        else:
            if aggregate is None:
                aggregate, reached = await self._read_current(aggregate_type, stream_id, version)
            # A snapshot that was patched has another version, which says nothing about its stream.
            is_current = aggregate is not None and version_of(self._reader, aggregate) == version
        if is_current:
            # A copy, because the caller can change the aggregate.
            self._fetched[key] = CachedAggregate(deepcopy(aggregate), version)
        return aggregate, reached

    async def _continue[T: BaseModel](
        self, source: AggregateSource[T], stream_id: StreamId, cached: CachedAggregate, version: int
    ) -> T | None:
        """Bring an aggregate from the cache up to date, or return `None` if it has to be loaded."""
        aggregate: T = cached.aggregate
        if cached.version == version:
            return aggregate
        if source.lifecycle is ProjectionLifecycle.INLINE:
            return None  # The stored one is up to date, and loading that takes no longer than loading events.
        events = await self.fetch_stream(stream_id, from_version=cached.version + 1, version=version)
        if not events:
            return None  # The stream was deleted, or restored to an earlier state.
        if source.lifecycle is ProjectionLifecycle.LIVE:
            return await source.aggregator.fold(self._session, events, aggregate)
        return await fold_onto(self._session, self._reader, source.aggregator, aggregate, events)

    def remember(self, log: ChangeLog) -> None:
        """Put the aggregates that were fetched into the cache, now that this is saved."""
        self._remember_boundaries()
        cache, fetched = self._context.options.aggregate_write_cache, self._fetched
        self._fetched = {}
        if self._has_rewritten:
            self._has_rewritten = False
            cache.clear()
            return
        for key, cached in fetched.items():
            if self._source(key.aggregate_type).lifecycle is ProjectionLifecycle.INLINE:
                place = (key.tenant_id, key.aggregate_type, key.stream_id)
                if key.aggregate_type in log.altered or (document := log.last.get(place, cached.aggregate)) is None:
                    continue
                if document is not cached.aggregate:  # The projection has written a newer one.
                    cache.store(key, CachedAggregate(deepcopy(document), version_of(self._reader, document)))
                    continue
            cache.store(key, cached)

    def _remember_boundaries(self) -> None:
        """Bring the states that this save was based on up to date, instead of reading all of their events again.

        The save has made sure that nothing was added since they were read, and kept everybody else out until its end.
        So only its own events are new. If it has done more, such as archiving streams, the tags have got other versions
        since, and nobody will find these.
        """
        (versions, added), read = self._checked, self._boundaries
        self._checked, self._boundaries = ({}, ()), []
        cache = self._context.registry.boundaries
        if self._has_rewritten or self._has_compacted:
            self._has_compacted = False
            cache.clear()
            return
        for key, known, generation in read:
            now = {name: version for name in known.versions if (version := versions.get(name)) is not None}
            if now.keys() == known.versions.keys():
                cache.store(key, replace(known, versions=now, added=added), generation)

    async def _recall[T: BaseModel](
        self, aggregate_type: type[T], query: TagQuery, relevant: Sequence[str]
    ) -> tuple[EventBoundary[T], dict[VersionKey, int], int]:
        """Like `_read_boundary`, but going on from the state in memory if the tags still have the same versions."""
        cache, key = self._context.registry.boundaries, self._tags.boundary_key(aggregate_type, query)
        generation, known = cache.generation, cache.get(key)
        versions, events = await self._read_boundary(query, relevant, known)
        aggregator = self._context.projections.aggregator_of(aggregate_type)
        # Copies, because the caller can change the aggregate, and so can its methods.
        if known is None or versions != known.versions:
            aggregate = await aggregator.fold_query(self._session, events)
            last = events[-1].sequence if events else 0
            known = RememberedBoundary(deepcopy(aggregate), versions, last)
        elif events:
            aggregate = await aggregator.fold_query(self._session, events, deepcopy(known.state))
            known = RememberedBoundary(deepcopy(aggregate), versions, events[-1].sequence)
        else:
            aggregate = deepcopy(known.state)
            known = replace(known, added=())
        cache.store(key, known, generation)
        self._boundaries.append((key, known, generation))
        boundary = EventBoundary(query, aggregate, None, self._append_to_boundary, last_sequence=known.last_sequence)
        return boundary, versions, len(events)

    async def _read_boundary(
        self, query: TagQuery, relevant: Sequence[str], known: RememberedBoundary | None = None
    ) -> tuple[dict[VersionKey, int], list[Event[Any]]]:
        """The versions of the tags, and the events, or only those that are missing in what is `known`."""
        at_once = not self._connection.is_batching  # A batch does not wait anyway.
        async with self._connection(single=at_once) as connection:
            versions, rows = await self._tags.read_boundary(
                connection,
                query,
                relevant,
                at_once=at_once,
                known=None if known is None else known.versions,
                added=() if known is None else known.added,
            )
            return versions, [await self._context.read_event(row) for row in rows]

    async def fetch_for_writing_by_tags[T: BaseModel](
        self, aggregate_type: type[T], query: TagQuery
    ) -> EventBoundary[T]:
        """Load an aggregate that is built from all events with some tags, in order to append others::

            boundary = await session.events.fetch_for_writing_by_tags(CourseLoad, TagQuery(course_id))
            if boundary.aggregate is None or boundary.aggregate.students < 30:
                boundary.append(NewEvent(StudentEnrolled(name="Ann"), tags=[student_id, course_id]))
            await session.save_changes()

        Saving events, whether with the boundary or not, fails with `TagConcurrencyError` if somebody has saved other
        events in the meantime that the query finds, or has archived or deleted some. A save without events checks
        nothing.
        """
        aggregator = self._context.projections.aggregator_of(aggregate_type)
        relevant = tuple(self._relevant(aggregator))
        await self._context.prepare()
        if aggregate_type in self._context.registry.cached_by_tags:
            boundary, versions, count = await self._recall(aggregate_type, query, relevant)
        else:
            versions, events = await self._read_boundary(query, relevant)
            aggregate, count = await aggregator.fold_query(self._session, events), len(events)
            last = events[-1].sequence if events else 0
            boundary = EventBoundary(query, aggregate, events, self._append_to_boundary, last_sequence=last)
        for key, version in versions.items():
            known = self._captured.get(key)
            if known is None:
                self._captured[key] = Captured(version, query, boundary.last_sequence)
            elif known.version != version:
                self._captured[key] = replace(known, version=NEVER)
        if count and 0 in versions.values():
            # Events without a version: from before there were any. If they are deleted, no version tells.
            self._reads.append(BoundaryRead(query, relevant, boundary.last_sequence, count))
        return boundary

    def _append_to_boundary(self, event: BaseModel | NewEvent[Any]) -> None:
        known = self._context.tag_types
        new = with_inferred_tags(self._new_event(event), known)
        owner = route(new, known, self._context.options.stream_identity)
        stream_id, aggregate = owner if owner is not None else (self._new_stream_id(), None)
        stream = self._pending_stream(self._check_writable(stream_id))
        stream.events.append(new)
        if aggregate is not None and stream.aggregate_type is None:
            stream.aggregate_type = type_alias(aggregate)

    def assign_tag_where(self, tag: Tag, *conditions: Criterion) -> None:
        """Give a tag to all stored events that meet these conditions, when the session is saved::

            e = fields(Event)
            session.events.assign_tag_where(RegionId(east), e.stream_id == stream_id)

        This includes archived events.
        """
        if not conditions:
            raise ConfigurationError("say which events get the tag")
        self._context.tag_types.of(tag)
        self._assignments.append((tag, checked(conditions)))

    def _new_event(self, event: BaseModel | NewEvent[Any]) -> NewEvent[Any]:
        return self._context.complete(event if isinstance(event, NewEvent) else NewEvent(event))

    @property
    def _home(self) -> EventStore:
        """Where the streams are that belong to all tenants."""
        return self._writer.for_tenant(DEFAULT_TENANT).events if self._context.conjoined else self

    def _is_global(self, aggregate_type: type[BaseModel]) -> bool:
        return self._home_of(aggregate_type) is not self

    def _new_event_for(self, home: EventStore, event: BaseModel | NewEvent[Any]) -> NewEvent[Any]:
        new = self._new_event(event)
        if home is not self:
            home._origins[new.id] = self._tenant_id
        return new

    def _share(self, stream_id: StreamId) -> None:
        """Go on with a stream as one that belongs to all tenants."""
        self._shared.add(stream_id)
        self._hand_over([stream for stream in self._pending if stream.id == stream_id])

    def hand_over_global(self) -> None:
        """Let the streams that belong to all tenants be saved as such."""
        if self._context.conjoined and self._reader.tenant_id != DEFAULT_TENANT:
            is_global = self._context.projections.is_global
            self._hand_over(
                [
                    stream
                    for stream in self._pending
                    if stream.events and is_global(stream.aggregate_type, [type(event.data) for event in stream.events])
                ]
            )

    def _hand_over(self, streams: Sequence[PendingStream]) -> None:
        if not streams:
            return
        home, moved = self._home, {id(stream) for stream in streams}
        self._pending = [stream for stream in self._pending if id(stream) not in moved]
        self._has_handed_over = True
        for stream in streams:
            home._pending.append(stream)
            home._origins |= {event.id: self._tenant_id for event in stream.events}

    def _with_origins(self, events: list[Event[Any]]) -> list[Event[Any]]:
        """Events that were just appended, with the tenants that did so. These are not stored."""
        if not self._origins:
            return events
        return [replace(event, tenant_id=self._origins.get(event.id, event.tenant_id)) for event in events]

    def _pending_stream(self, stream_id: StreamId) -> PendingStream:
        for stream in self._pending:
            if stream.id == stream_id:
                return stream
        self._pending.append(stream := PendingStream(id=stream_id))
        return stream

    async def prepare(self) -> None:
        """Do what cannot be done within the transaction of a save."""
        if self.is_pending:
            await self._context.prepare()
        if self._pending:
            await open_lookups(self._context, self._reader.storage)
            for projection in self._context.projections.inline:
                await open_tables(self._reader.storage, projection)

    async def flush(
        self, connection: AsyncConnection[Any], drawn: list[int], *, may_commit: bool = False
    ) -> list[Event[Any]]:
        """Archive streams and write the pending events in the caller's transaction. Returns the events as stored.

        The sequence numbers they take are added to `drawn` as they are known, because the caller needs them most when
        this fails halfway.

        With `may_commit`, nothing comes after this in the transaction, which is then ended together with the last
        statements if that is safe. See `is_committed`.
        """
        commit = may_commit and self._is_decided_by_database()
        async with connection.cursor() as cursor:
            await self._lock_all(cursor)
            await self._write_changes(cursor)
            await self._write_archiving(cursor)
            if self._can_check_at_once():
                appended = await self._append_and_check(cursor, drawn, commit=commit)
            elif commit and not self._has_tags:
                await self._append_together(cursor, self._pending, appended := [], drawn, commit=True)
            else:
                appended = await self._append_all(cursor, drawn)
                await self._write_tags(cursor, appended)
            return self._with_origins(appended)

    async def _write_changes(self, cursor: AsyncCursor[Any]) -> None:
        self._has_rewritten |= bool(self._changes)
        self._has_compacted |= bool(self._compactions)
        for change in self._changes:
            await write_change(cursor, self._context, self._tenant_id, change)
        for compaction in self._compactions:
            sequences: dict[str, object] = {"sequences": compaction.sequences}
            await self._tags.delete_rows(cursor, sql.SQL("select unnest(%(sequences)s::bigint[])"), sequences)
            await write_compaction(cursor, self._context, self._tenant_id, compaction)

    async def _lock_all(self, cursor: AsyncCursor[Any]) -> None:
        streams = {stream.id for stream in self._pending if stream.events}
        compacted = {compaction.stream_id for compaction in self._compactions}
        if len(ids := streams | self._archiving.keys() | self._doomed | compacted) > 1:
            await self._lock_streams(cursor, list(ids))

    async def _append_all(self, cursor: AsyncCursor[Any], drawn: list[int]) -> list[Event[Any]]:
        appended: list[Event[Any]] = []
        for has_events, group in groupby(self._pending, key=lambda stream: bool(stream.events)):
            if has_events:
                await self._append_streams(cursor, list(group), appended, drawn)
                continue
            for stream in group:
                if stream.always_enforce_consistency:
                    await self._check_version(cursor, stream)
        for key in self._context.projections.natural_keys:
            await KeyLookup(self._context, key).claim(cursor, appended)
        if appended and self._context.options.notify_daemons:
            await notify_appended(cursor)
        return appended

    async def _append_streams(
        self, cursor: AsyncCursor[Any], streams: list[PendingStream], appended: list[Event[Any]], drawn: list[int]
    ) -> None:
        """Append to several streams at once if possible, and otherwise to one after the other."""
        self._context.check_can_append()
        reuses_ids = self._context.schema.partitioned and not self._context.options.has_strict_stream_ids
        if len(streams) > 1 and not reuses_ids:
            await self._append_together(cursor, streams, appended, drawn)
            return
        for stream in streams:
            try:
                if reuses_ids and (beside := await self._append_beside_archived(cursor, stream)):
                    result = [beside[-1].version, *(event.sequence for event in beside)]
                else:
                    await cursor.execute(*self._append_statement(cursor, stream))
                    [[result]] = await cursor.fetchall()
            except DatabaseError as error:
                if translated := _translate(error, stream, self._tenant_id):
                    raise translated from error
                raise
            self._take(stream, result, appended, drawn)

    async def _append_together(
        self,
        cursor: AsyncCursor[Any],
        streams: list[PendingStream],
        appended: list[Event[Any]],
        drawn: list[int],
        *,
        commit: bool = False,
    ) -> None:
        """Send all appends before waiting for the first answer."""
        self._context.check_can_append()
        # What cannot be written has to fail before any sequence number is taken.
        statements = [self._append_statement(cursor, stream) for stream in streams]
        last = [appended_notice()] if commit and self._context.options.notify_daemons else []
        cursors, failure = await send_together(cursor.connection, [*statements, *last], commit=commit)
        for stream, each in zip(streams, cursors, strict=False):
            if failure is not None and each.pgresult is None:  # The first without an answer is the one that failed.
                if isinstance(failure, DatabaseError) and (translated := _translate(failure, stream, self._tenant_id)):
                    raise translated from failure
                raise failure
            [[result]] = await each.fetchall()
            self._take(stream, result, appended, drawn)
        if failure is not None:
            raise failure

    @property
    def _has_tags(self) -> bool:
        return bool(self._captured or any(event.tags for stream in self._pending for event in stream.events))

    def _is_decided_by_database(self) -> bool:
        """Whether all that is pending are appends that only the database can refuse, and not we by its answers."""
        options = self._context.options
        others = (self._changes, self._compactions, self._archiving, self._doomed, self._reads, self._assignments)
        return (
            bool(self._pending)
            and all(stream.events for stream in self._pending)
            and not any(others)
            and not self._has_handed_over
            and not self._context.projections.natural_keys
            and (not self._context.schema.partitioned or options.has_strict_stream_ids)
            and (not options.mandatory_stream_types or all(stream.aggregate_type for stream in self._pending))
        )

    def _can_check_at_once(self) -> bool:
        """Whether the checks of tags can be sent together with the append, because nothing has to happen in between."""
        if len(self._pending) != 1 or not (events := self._pending[0].events):
            return False
        return (
            self._has_tags
            and not any(self._tags.has_surplus(event.tags) for event in events)
            and not self._context.projections.natural_keys
            and (not self._context.schema.partitioned or self._context.options.has_strict_stream_ids)
        )

    async def _append_and_check(self, cursor: AsyncCursor[Any], drawn: list[int], *, commit: bool) -> list[Event[Any]]:
        """Append to one stream and check the tags, in the same order as otherwise, but without waiting in between."""
        self._context.check_can_append()
        [stream] = self._pending
        name_of = self._context.registry.alias_for
        moves = self._tags.moves_for((name_of(type(event.data)), event.tags) for event in stream.events)
        keys, checks = self._tags.checks(self._captured, moves, refuse=commit)
        notice = [appended_notice()] if self._context.options.notify_daemons else []
        [append, *answers], failure = await send_together(
            cursor.connection, [self._append_statement(cursor, stream), *checks, *notice], commit=commit
        )
        if failure is not None and append.pgresult is None:
            if isinstance(failure, DatabaseError) and (translated := _translate(failure, stream, self._tenant_id)):
                raise translated from failure
            raise failure
        appended: list[Event[Any]] = []
        [[result]] = await append.fetchall()
        self._take(stream, result, appended, drawn)
        checks_done = answers[: len(checks)]
        if failure is not None:
            if not is_refusal(failure):
                raise failure
            # The transaction has failed, so look for the reason in a new one.
            await cursor.connection.rollback()
            first = next(key for key, answer in zip(keys, checks_done, strict=True) if answer.pgresult is None)
            lost = await self._tags.find_lost(cursor, self._captured)
            await self._refuse(cursor, lost if first in lost else [first, *lost], own=[])
        versions = await self._tags.checked(keys, checks_done)
        if not commit:
            await self._finish_tags(cursor, appended, [key for key, version in versions.items() if version is None])
        self._checked = versions, tuple(event.sequence for event in appended)
        return appended

    def _take(self, stream: PendingStream, result: list[int], appended: list[Event[Any]], drawn: list[int]) -> None:
        """Note what the append function has returned: the new version, and the sequence number of each event."""
        version, *sequences = result
        drawn += sequences
        if (
            version == len(stream.events)
            and stream.aggregate_type is None
            and self._context.options.mandatory_stream_types
        ):
            raise StreamTypeMissingError(stream.id)
        first = version - len(sequences) + 1
        appended.extend(
            self._as_event(stream.id, event, first + i, sequence)
            for i, (event, sequence) in enumerate(zip(stream.events, sequences, strict=True))
        )

    async def _write_tags(self, cursor: AsyncCursor[Any], appended: list[Event[Any]]) -> None:
        """Write what the append function does not, and make sure that nothing has changed that boundaries have read."""
        await self._tags.add_surplus(cursor, appended)
        moves = self._tags.moves_for((event.type_name, event.tags or ()) for event in appended)
        captured = self._captured if appended or self._has_handed_over else {}
        versions = await self._tags.check_and_move(cursor, captured, moves)
        await self._finish_tags(cursor, appended, [key for key, version in versions.items() if version is None])
        if captured:
            self._checked = versions, tuple(event.sequence for event in appended)

    async def _finish_tags(self, cursor: AsyncCursor[Any], appended: list[Event[Any]], lost: list[VersionKey]) -> None:
        """Refuse the save if versions were lost, and otherwise do what comes after checking them."""
        own = [event.sequence for event in appended]
        saves_events = bool(appended) or self._has_handed_over
        if lost:
            await self._refuse(cursor, lost, own)
        archived = [stream_id for stream_id, is_archived in self._archiving.items() if is_archived]
        for read in self._reads if saves_events else ():
            if await self._tags.has_lost_events(cursor, read, own, archived):
                raise TagConcurrencyError(read.query, read.last_sequence)
        # The save itself does not invalidate what it is based on, so this comes last.
        for stream_id in self._archiving:
            await self._tags.move_stream(cursor, stream_id)
        for tag, conditions in self._assignments:
            events, values = await self.query_all_raw_events().include_archived().where(*conditions).positions()
            await self._tags.assign(cursor, tag, events, values)

    async def _refuse(self, cursor: AsyncCursor[Any], lost: list[VersionKey], own: list[int]) -> NoReturn:
        known = self._captured[lost[0]]
        # Whoever changed this has committed it, so it can be seen here.
        found = await self._tags.find_conflict(cursor, known, lost, own)
        raise TagConcurrencyError(known.query, known.last_sequence, *found)

    async def finish(self, connection: AsyncConnection[Any]) -> None:
        """Delete streams, once projections have seen what was appended."""
        async with connection.cursor() as cursor:
            for stream_id in self._doomed:
                await self._delete_stream(cursor, stream_id)

    async def finish_projections(self, connection: AsyncConnection[Any], drawn: list[int]) -> list[Event[Any]]:
        """Append, archive and delete what projections or subscriptions asked for. Returns the new events.

        As in .NET, a stream can be archived together with such an event, which is then still projected.
        """
        async with connection.cursor() as cursor:
            await self._lock_all(cursor)
            await self._write_changes(cursor)
            appended = await self._append_all(cursor, drawn)
            await self._write_archiving(cursor)
            if appended and self._archiving and not self._context.schema.partitioned:
                query = sql.SQL(
                    "update {} set is_archived = false where seq_id = any(%s) and tenant_id = %s and is_archived"
                )
                table, own = self._context.table("mt_events"), [event.sequence for event in appended]
                await cursor.execute(query.format(table), (own, self._tenant_id))
            await self._write_tags(cursor, appended)
        await self.finish(connection)
        appended = self._with_origins(appended)
        self.clear(saved=False)
        return appended

    async def _write_archiving(self, cursor: AsyncCursor[Any]) -> None:
        for stream_id, archived in self._archiving.items():
            query = sql.SQL("select {function}(%(id)s{tenant})").format(
                function=self._context.table("mt_archive_stream" if archived else "mt_unarchive_stream"),
                tenant=sql.SQL(", %(tenant)s::varchar" if self._context.conjoined else ""),
            )
            try:
                await cursor.execute(query, {"id": stream_id, "tenant": self._tenant_id})
            except DatabaseError as error:
                # Without strict ids, a stream can have the id of an archived one.
                if error.sqlstate == _LIVE_STREAM or isinstance(error, UniqueViolation):
                    raise StreamAlreadyExistsError(stream_id) from error
                raise

    async def _delete_stream(self, cursor: AsyncCursor[Any], stream_id: StreamId) -> None:
        await self._tags.forget_stream(cursor, stream_id)
        tables = [("mt_events", "stream_id"), ("mt_streams", "id")]
        if await self._context.has_table(cursor.connection, _STREAM_IDENTITIES):
            tables.append((_STREAM_IDENTITIES, "id"))
        for table, column in tables:
            query = sql.SQL("delete from {table} where {column} = %(id)s{tenant}").format(
                table=self._context.table(table),
                column=sql.Identifier(column),
                tenant=sql.SQL(" and tenant_id = %(tenant)s" if self._context.conjoined else ""),
            )
            await cursor.execute(query, {"id": stream_id, "tenant": self._tenant_id})

    def _as_event(self, stream_id: StreamId, event: NewEvent[Any], version: int, sequence: int) -> Event[Any]:
        # Only what is recorded, or an inline projection would know more than it does when it is rebuilt.
        event, recorded = self._with_metadata(event), self._context.schema.append_parameters
        return Event(
            id=event.id,
            sequence=sequence,
            version=version,
            stream_id=stream_id,
            type_name=self._context.registry.alias_for(type(event.data)),
            data=event.data,
            timestamp=event.timestamp or self._context.options.clock(),
            tenant_id=self._tenant_id,
            correlation_id=event.correlation_id if "correlation_ids" in recorded else None,
            causation_id=event.causation_id if "causation_ids" in recorded else None,
            user_name=event.user_name if "user_names" in recorded else None,
            headers=(event.headers or None) if "headers" in recorded else None,
            tags=tuple(event.tags),
        )

    @property
    def pending_appends(self) -> list[PendingAppend]:
        return [
            PendingAppend(stream.id, tuple(stream.events), is_new=stream.is_new, tenant_id=self._tenant_id)
            for stream in self._pending
            if stream.events
        ]

    @property
    def is_pending(self) -> bool:
        own = self._pending or self._archiving or self._doomed or self._changes or self._assignments
        return bool(own or self._has_handed_over)

    @property
    def has_work(self) -> bool:
        """Whether `flush` or `finish` has anything to do."""
        return self.is_pending or bool(self._compactions)

    @property
    def only_appends(self) -> bool:
        """Whether `finish` has nothing to do."""
        return not self._doomed

    @property
    def has_appends(self) -> bool:
        return any(stream.events for stream in self._pending)

    def clear(self, *, saved: bool) -> None:
        for stream in self._pending:
            stream.is_open, stream.is_saved = False, saved
        self._pending.clear()
        self._archiving.clear()
        self._doomed.clear()
        self._changes.clear()
        self._compactions.clear()
        self._captured.clear()
        self._reads.clear()
        self._assignments.clear()
        self._shared.clear()
        self._origins.clear()
        self._has_handed_over = False

    async def _check_version(self, cursor: AsyncCursor[Any], stream: PendingStream) -> None:
        query = sql.SQL("select version from {table} where id = %(id)s{tenant} order by is_archived limit 1").format(
            table=self._context.table("mt_streams"),
            tenant=sql.SQL(" and tenant_id = %(tenant)s" if self._context.conjoined else ""),
        )
        await cursor.execute(query, {"id": stream.id, "tenant": self._tenant_id})
        row = await cursor.fetchone()
        if (version := row[0] if row else 0) != stream.expected_version:
            raise StreamVersionError(stream.id, stream.expected_version, version)

    async def _lock_streams(self, cursor: AsyncCursor[Any], ids: list[StreamId]) -> None:
        # In the same order as .NET, so that saves touching the same streams wait for each other, not deadlock.
        query = sql.SQL("select 1 from {table} where id = any(%s){tenant} order by id for no key update").format(
            table=self._context.table("mt_streams"),
            tenant=sql.SQL(" and tenant_id = %s" if self._context.conjoined else ""),
        )
        await cursor.execute(query, (ids, self._tenant_id) if self._context.conjoined else (ids,))

    def _append_statement(self, cursor: AsyncCursor[Any], stream: PendingStream) -> tuple[bytes, dict[str, object]]:
        events, metadata = stream.events, self._metadata
        contents = [self._context.write_data(event.data) for event in events]
        arguments: dict[str, tuple[str, object]] = {
            "stream": (self._context.options.stream_identity.value, stream.id),
            "stream_type": ("varchar", stream.aggregate_type),
            "tenantid": ("varchar", self._tenant_id),
            "event_ids": ("uuid[]", [event.id for event in events]),
            "event_types": ("varchar[]", [self._context.registry.alias_for(type(event.data)) for event in events]),
            # .NET only looks at this for events that it has not registered, or whose name is that of others too.
            "dotnet_types": (
                "varchar[]",
                [self._context.registry.dotnet_type_of(type(event.data)) for event in events],
            ),
            "bodies": ("jsonb[]", [text for text, _ in contents]),
            "bdatas": ("bytea[]", [binary for _, binary in contents]),
            "causation_ids": ("varchar[]", [event.causation_id or metadata.causation_id for event in events]),
            "correlation_ids": ("varchar[]", [event.correlation_id or metadata.correlation_id for event in events]),
            "headers": ("jsonb[]", [self._headers(event) for event in events]),
            "user_names": ("varchar[]", [event.user_name or metadata.last_modified_by for event in events]),
            "timestamps": ("timestamptz[]", [event.timestamp for event in events]),
            "expected_version": ("bigint", stream.expected_version),
        }
        arguments |= self._tag_arguments(events)
        used = {name: value for name, value in arguments.items() if name in self._context.schema.append_parameters}
        names = tuple(used)
        if (query := self._context.append_queries.get(names)) is None:
            query = self._context.append_queries[names] = (
                sql.SQL("select {function}({arguments})")
                .format(
                    function=self._context.table(APPEND_FUNCTION),
                    arguments=sql.SQL(", ").join(
                        sql.SQL("{} => {}::{}").format(sql.Identifier(name), sql.Placeholder(name), sql.SQL(sql_type))
                        for name, (sql_type, _) in used.items()
                    ),
                )
                .as_bytes(cursor)
            )
        return query, {name: value for name, (_, value) in used.items()}

    async def _append_beside_archived(self, cursor: AsyncCursor[Any], stream: PendingStream) -> list[Event[Any]]:
        """Append to a stream if there is an archived one with its id. The append function cannot tell them apart."""
        query = sql.SQL("select is_archived, version from {} where id = %(id)s{} for no key update").format(
            self._context.table("mt_streams"),
            sql.SQL(" and tenant_id = %(tenant)s" if self._context.conjoined else ""),
        )
        await cursor.execute(query, {"id": stream.id, "tenant": self._tenant_id})
        versions: dict[bool, int] = dict(await cursor.fetchall())
        if True not in versions:
            return []
        live = versions.get(False)
        if stream.is_new and live is not None:
            raise StreamAlreadyExistsError(stream.id)
        if live is None and not stream.is_new:
            raise ArchivedStreamError(stream.id)
        first = (live or 0) + 1
        if stream.expected_version not in (None, first - 1):
            raise StreamVersionError(stream.id, stream.expected_version, live or 0)
        events = [self._as_event(stream.id, event, first + i, 0) for i, event in enumerate(stream.events)]
        bulk = BulkEvents(self._context, cursor.connection, self._tenant_id)
        events = await bulk.append(events, stream.aggregate_type, is_new=live is None)
        await self._tags.add_all(cursor, events)
        return events

    def _tag_arguments(self, events: Sequence[NewEvent[Any]]) -> dict[str, tuple[str, object]]:
        """The first tag of each type for each event, or `None`."""
        types = self._context.tag_types
        tags = [{types.of(tag): text_of(tag) for tag in reversed(event.tags)} for event in events]
        if self._context.options.tag_storage is TagStorage.HSTORE:
            texts = [hstore_text({kind.suffix: text for kind, text in found.items()}) or None for found in tags]
            return {HSTORE_PARAMETER: ("hstore[]", texts)}
        return {kind.parameter: ("varchar[]", [found.get(kind) for found in tags]) for kind in types}

    def _headers(self, event: NewEvent[Any]) -> str | None:
        headers = {**self._metadata.headers, **event.headers}
        return self._context.serializer.dumps(headers) if headers else None


def _translate(error: DatabaseError, stream: PendingStream, tenant: str) -> Exception | None:
    # Without its partitions or sequence, the tenant is removed at this moment.
    is_gone = isinstance(error, CheckViolation) or (
        isinstance(error, UndefinedTable) and "mt_events_sequence_" in str(error)
    )
    if error.sqlstate == _UNKNOWN_TENANT or is_gone:
        return UnknownTenantError(tenant, NO_PARTITION)
    if error.sqlstate == _ARCHIVED_STREAM:
        return ArchivedStreamError(stream.id)
    # Two sessions can both find the id free. The later one then fails on the primary key instead, maybe of a partition.
    lost_race = isinstance(error, UniqueViolation) and (error.diag.table_name or "").startswith("mt_streams")
    # If the stream has a wrong version, only the index on the events notices. A partition names that by itself.
    is_taken = (
        isinstance(error, UniqueViolation)
        and (error.diag.table_name or "").startswith("mt_events")
        and "stream_id, version" in (error.diag.message_detail or "")
    )
    if error.sqlstate == _VERSION_MISMATCH or lost_race or is_taken:
        if stream.is_new:
            return StreamAlreadyExistsError(stream.id)
        found = re.search(r"actual (\d+)$", error.diag.message_primary or "")
        return StreamVersionError(stream.id, stream.expected_version, int(found[1]) if found else None)
    return None


def _may_have_moved(found: FoundStream | None, row: DictRow | None, *, lock: bool) -> bool:
    """Whether a natural key may lead to another stream than when it was looked up, now that the stream was read."""
    if found is None:
        return lock
    if found.version is None:
        return False
    return lock or row is None or row["is_archived"] or row["version"] != found.version
