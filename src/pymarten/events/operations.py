"""The event store as a session sees it."""

from collections.abc import Iterable
from dataclasses import replace
from datetime import datetime
from typing import Any, overload
from uuid import UUID, uuid7

from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.errors import DatabaseError, LockNotAvailable, UniqueViolation
from psycopg.rows import DictRow, dict_row
from pydantic import BaseModel

from pymarten.connection import SessionConnection
from pymarten.documents.changes import DocumentChanges
from pymarten.documents.query import Reader
from pymarten.errors import (
    ArchivedStreamError,
    ConfigurationError,
    EmptyEventStreamError,
    StreamAlreadyExistsError,
    StreamId,
    StreamLockedError,
    StreamVersionError,
)
from pymarten.events.aggregation import Aggregator, aggregator_for
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event, NewEvent, PendingStream, StreamState
from pymarten.events.projections import SnapshotLifecycle, fold_onto, record, version_of
from pymarten.metadata import SessionMetadata
from pymarten.naming import type_alias
from pymarten.options import StreamIdentity
from pymarten.schema.validation import APPEND_FUNCTION

# Raised by the append function itself.
_ARCHIVED_STREAM = "MT001"
_VERSION_MISMATCH = "MT003"

_LOCK_TIMEOUT = "30s"


class QueryEventStore:
    """Reads streams for one tenant."""

    def __init__(self, context: EventStoreContext, connection: SessionConnection, reader: Reader) -> None:
        self._context = context
        self._connection = connection
        self._reader = reader
        self._tenant_id = reader.tenant_id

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
        # Like .NET, without events that are archived or that the daemon was told to skip.
        conditions = [
            sql.SQL("stream_id = %(id)s and not is_archived and not is_skipped"),
            *([sql.SQL("version <= %(version)s")] if version is not None else []),
            *([sql.SQL("timestamp <= %(timestamp)s")] if timestamp is not None else []),
            *([sql.SQL("version >= %(from_version)s")] if from_version is not None else []),
        ]
        rows = await self._fetch_events(
            conditions, {"id": stream_id, "version": version, "timestamp": timestamp, "from_version": from_version}
        )
        return [self._read_event(row) for row in rows]

    async def fetch_stream_state(self, stream_id: StreamId) -> StreamState | None:
        """A summary of the stream, or `None` if there is no such stream."""
        self._check_identity(stream_id)
        row = await self._fetch_stream_row(stream_id)
        if row is None:
            return None
        return StreamState(
            id=row["id"],
            version=row["version"],
            aggregate_type=row["type"],
            last_timestamp=row["timestamp"],
            created=row["created"],
            is_archived=row["is_archived"],
        )

    @overload
    async def load(self, event_id: UUID) -> Event[Any] | None: ...
    @overload
    async def load[E: BaseModel](self, event_id: UUID, event_type: type[E]) -> Event[E] | None: ...
    async def load(self, event_id: UUID, event_type: type[BaseModel] = BaseModel) -> Event[Any] | None:
        """One event by its own id, or `None` if there is no such event of that type."""
        for row in await self._fetch_events([sql.SQL("id = %(id)s")], {"id": event_id}):
            event = self._read_event(row)
            if isinstance(event.data, event_type):
                return event
        return None

    async def aggregate_stream[T: BaseModel](
        self,
        aggregate_type: type[T],
        stream_id: StreamId,
        *,
        version: int | None = None,
        timestamp: datetime | None = None,
    ) -> T | None:
        """Build an aggregate from the stream's events, optionally as it was at a version or time."""
        aggregator = self._aggregator(aggregate_type)
        return aggregator.fold(await self.fetch_stream(stream_id, version=version, timestamp=timestamp))

    async def aggregate_stream_to_last_known[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamId
    ) -> T | None:
        """Build an aggregate as it was before its events deleted it."""
        aggregator = self._aggregator(aggregate_type)
        return aggregator.fold_to_last_known(await self.fetch_stream(stream_id))

    async def fetch_latest[T: BaseModel](self, aggregate_type: type[T], stream_id: StreamId) -> T | None:
        """The current state of an aggregate, for reading only.

        This is the stored document if the aggregate has an inline snapshot. An async one is completed with the events
        that it does not reflect yet.
        """
        self._check_identity(stream_id)
        return await self._current(aggregate_type, stream_id, None)

    async def _current[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamId, stream_version: int | None
    ) -> T | None:
        """An aggregate from its snapshot, if it has one, and the events after that."""
        aggregator = self._aggregator(aggregate_type)
        lifecycle = self._context.projections.lifecycle_of(aggregate_type)
        if lifecycle is None:
            return aggregator.fold(await self.fetch_stream(stream_id))
        snapshot = next(iter(await self._reader.load(aggregate_type, [stream_id])), None)
        known = version_of(self._reader, snapshot) if snapshot is not None else 0
        if snapshot is not None and (
            lifecycle is SnapshotLifecycle.INLINE if stream_version is None else known >= stream_version
        ):
            return snapshot
        return fold_onto(self._reader, aggregator, snapshot, await self.fetch_stream(stream_id, from_version=known + 1))

    def _aggregator[T: BaseModel](self, aggregate_type: type[T]) -> Aggregator[T]:
        aggregator = aggregator_for(aggregate_type)
        self._context.registry.register_missing(aggregator.event_types)
        return aggregator

    async def _fetch_stream_row(self, stream_id: StreamId, *, lock: bool = False) -> DictRow | None:
        query = sql.SQL("select * from {table} where id = %(id)s{tenant}{lock}").format(
            table=self._context.table("mt_streams"),
            tenant=sql.SQL(" and tenant_id = %(tenant)s" if self._context.conjoined else ""),
            lock=sql.SQL(" for update" if lock else ""),
        )
        await self._context.prepare()
        async with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(query, {"id": stream_id, "tenant": self._tenant_id})
            return await cursor.fetchone()

    async def _fetch_events(self, conditions: list[sql.SQL], values: dict[str, object]) -> list[DictRow]:
        if self._context.conjoined:
            conditions = [*conditions, sql.SQL("tenant_id = %(tenant)s")]
        # The JSON is read as text, to keep numbers exact.
        query = sql.SQL("select *, data::text as json from {table} where {conditions} order by version").format(
            table=self._context.table("mt_events"), conditions=sql.SQL(" and ").join(conditions)
        )
        await self._context.prepare()
        async with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(query, {**values, "tenant": self._tenant_id})
            return await cursor.fetchall()

    def _read_event(self, row: DictRow) -> Event[Any]:
        if row["bdata"] is not None:
            raise ConfigurationError(f"event {row['seq_id']} has a binary payload, which is not supported yet")
        event_type = self._context.registry.type_for(row["type"])
        return Event(
            id=row["id"],
            sequence=row["seq_id"],
            version=row["version"],
            stream_id=row["stream_id"],
            type_name=row["type"],
            data=self._context.serializer.loads(event_type, row["json"]),
            timestamp=row["timestamp"],
            tenant_id=row["tenant_id"],
            correlation_id=row["correlation_id"],
            causation_id=row["causation_id"],
            user_name=row["user_name"],
            headers=row["headers"],
            is_archived=row["is_archived"],
        )

    def _check_identity(self, stream_id: StreamId) -> None:
        identity = self._context.options.stream_identity
        expected = UUID if identity is StreamIdentity.GUID else str
        if not isinstance(stream_id, expected):
            raise ConfigurationError(
                f"this store has {identity.name} stream ids, so {stream_id!r} must be a {expected.__name__}"
            )


class EventStream[T: BaseModel]:
    """A stream fetched for writing: its aggregate, and a guard on its version."""

    def __init__(self, pending: PendingStream, aggregate: T | None, starting_version: int) -> None:
        self._pending = pending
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
            raise ConfigurationError(f"stream {str(self.id)!r} was already saved or ejected; fetch it again")
        self._pending.events.extend(map(_new_event, events))


class EventStore(QueryEventStore):
    """Reads streams, and collects events to append when the session is saved."""

    def __init__(
        self, context: EventStoreContext, connection: SessionConnection, reader: Reader, metadata: SessionMetadata
    ) -> None:
        super().__init__(context, connection, reader)
        self._metadata = metadata
        self._pending: list[PendingStream] = []
        self._snapshots = DocumentChanges(reader, metadata)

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
            guid = uuid7()
            stream_id = guid if self._context.options.stream_identity is StreamIdentity.GUID else str(guid)
        self._check_identity(stream_id)
        if not events:
            raise EmptyEventStreamError(stream_id)
        self._pending.append(
            PendingStream(
                id=stream_id,
                events=[_new_event(event) for event in events],
                is_new=True,
                aggregate_type=type_alias(aggregate.__name__) if aggregate else None,
                expected_version=0,
            )
        )
        return stream_id

    def append(self, stream_id: StreamId, *events: BaseModel | NewEvent[Any]) -> None:
        """Append events, starting the stream if it does not exist."""
        self._check_identity(stream_id)
        if events:
            self._pending_stream(stream_id).events.extend(map(_new_event, events))

    async def fetch_for_writing[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamId, *, expected_version: int | None = None
    ) -> EventStream[T]:
        """Load an aggregate in order to append to its stream.

        Saving fails with `ConcurrencyError` if the stream has changed in the meantime. If the caller already knows
        which version it means to change, `expected_version` makes this fail at once when that is not the current one.
        """
        return await self._fetch_for_writing(aggregate_type, stream_id, expected_version, lock=False)

    async def fetch_many_for_writing[T: BaseModel](
        self, aggregate_type: type[T], stream_ids: Iterable[StreamId]
    ) -> list[EventStream[T]]:
        """Like `fetch_for_writing` for several streams, in the order of their ids. Each keeps its own version."""
        ids = list(stream_ids)
        if len(set(ids)) < len(ids):
            raise ValueError("a stream can only be fetched once")
        return [await self.fetch_for_writing(aggregate_type, stream_id) for stream_id in ids]

    async def project_latest[T: BaseModel](self, aggregate_type: type[T], stream_id: StreamId) -> T | None:
        """The aggregate as it will be once this session is saved."""
        self._check_identity(stream_id)
        pending = [event for stream in self._pending if stream.id == stream_id for event in stream.events]
        if not pending:
            return await self.fetch_latest(aggregate_type, stream_id)
        row = await self._fetch_stream_row(stream_id)
        version = row["version"] if row else 0
        current = await self._current(aggregate_type, stream_id, version) if row else None
        events = [
            replace(self._as_event(stream_id, event, version + i, 0), data=self._reread(event.data))
            for i, event in enumerate(pending, 1)
        ]
        return self._aggregator(aggregate_type).fold(events, current)

    async def fetch_for_exclusive_writing[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamId
    ) -> EventStream[T]:
        """Like `fetch_for_writing`, but make other writers of this stream wait until this session is done.

        Fails with `StreamLockedError` if another session keeps the stream locked for too long.
        """
        await self._context.prepare()
        await self._connection.begin()
        return await self._fetch_for_writing(aggregate_type, stream_id, None, lock=True)

    async def _fetch_for_writing[T: BaseModel](
        self, aggregate_type: type[T], stream_id: StreamId, expected_version: int | None, *, lock: bool
    ) -> EventStream[T]:
        self._check_identity(stream_id)
        self._aggregator(aggregate_type)  # fails now if the type is not an aggregate
        try:
            if lock:
                async with self._connection() as connection:
                    await connection.execute(sql.SQL("set local lock_timeout = {}").format(_LOCK_TIMEOUT))
            # The version first: if events arrive in between, the save is refused rather than based on old state.
            row = await self._fetch_stream_row(stream_id, lock=lock)
        except LockNotAvailable as error:
            await self._connection.rollback()
            raise StreamLockedError(stream_id) from error
        version = row["version"] if row else 0
        if expected_version is not None and expected_version != version:
            raise StreamVersionError(stream_id)
        aggregate = await self._current(aggregate_type, stream_id, version) if row else None

        pending = self._pending_stream(stream_id)
        if pending.expected_version is None:
            pending.expected_version = version
        if pending.aggregate_type is None and version == 0:
            pending.aggregate_type = type_alias(aggregate_type.__name__)
        return EventStream(pending, aggregate, version)

    def _pending_stream(self, stream_id: StreamId) -> PendingStream:
        for stream in self._pending:
            if stream.id == stream_id:
                return stream
        self._pending.append(stream := PendingStream(id=stream_id))
        return stream

    async def prepare(self) -> None:
        """Do what cannot be done within the transaction of a save."""
        if self._pending:
            await self._context.prepare()
            for aggregate_type in self._context.projections.inline:
                await self._reader.table(aggregate_type)

    async def flush(self, connection: AsyncConnection[Any], drawn: list[int]) -> None:
        """Write the pending events in the caller's transaction.

        The sequence numbers they take are added to `drawn` as they are known, because the caller needs them most when
        this fails halfway.
        """
        streams = [stream for stream in self._pending if stream.events]
        appended: dict[StreamId, list[Event[Any]]] = {}
        async with connection.cursor() as cursor:
            if len({stream.id for stream in streams}) > 1:
                await self._lock_streams(cursor, [stream.id for stream in streams])
            for stream in self._pending:
                if not stream.events:
                    if stream.always_enforce_consistency:
                        await self._check_version(cursor, stream)
                    continue
                try:
                    version, sequences = await self._append(cursor, stream)
                except DatabaseError as error:
                    if translated := _translate(error, stream):
                        raise translated from error
                    raise
                drawn += sequences
                first = version - len(sequences) + 1
                appended.setdefault(stream.id, []).extend(
                    self._as_event(stream.id, event, first + i, sequence)
                    for i, (event, sequence) in enumerate(zip(stream.events, sequences, strict=True))
                )
        for aggregate_type in self._context.projections.inline:
            await self._project(connection, aggregate_type, appended)

    async def _project(
        self,
        connection: AsyncConnection[Any],
        aggregate_type: type[BaseModel],
        appended: dict[StreamId, list[Event[Any]]],
    ) -> None:
        """Bring the snapshots of these streams up to date.

        The append has locked the streams, so nobody else can change their snapshots until this transaction ends.
        """
        aggregator = self._aggregator(aggregate_type)
        streams = {stream_id: events for stream_id, events in appended.items() if any(map(aggregator.handles, events))}
        mapping = self._snapshots.mapping_for(aggregate_type)
        stored = {
            mapping.id_of(document): document
            for document in await self._reader.load(
                aggregate_type, [stream_id for stream_id, events in streams.items() if events[0].version > 1]
            )
        }
        self._snapshots.clear()
        for stream_id, events in streams.items():
            before = stored.get(stream_id)
            known = version_of(self._reader, before) if before is not None else 0
            if known + 1 < events[0].version:
                # The snapshot lacks earlier events, perhaps because they were saved before it was registered.
                later = await self.fetch_stream(stream_id, from_version=known + 1)
            else:
                # Each aggregate gets events of its own, in case it keeps and changes parts of them.
                later = [replace(event, data=self._reread(event.data)) for event in events]
            record(self._snapshots, stream_id, before, fold_onto(self._reader, aggregator, before, later))
        await self._snapshots.flush(connection)
        self._snapshots.clear()

    def _reread[E: BaseModel](self, data: E) -> E:
        """An event's data as it will be read back."""
        serializer = self._context.serializer
        return serializer.loads(type(data), serializer.dumps(data))

    def _as_event(self, stream_id: StreamId, event: NewEvent[Any], version: int, sequence: int) -> Event[Any]:
        metadata = self._metadata
        return Event(
            id=event.id,
            sequence=sequence,
            version=version,
            stream_id=stream_id,
            type_name=self._context.registry.alias_for(type(event.data)),
            data=event.data,
            timestamp=event.timestamp,
            tenant_id=self._tenant_id,
            correlation_id=event.correlation_id or metadata.correlation_id,
            causation_id=event.causation_id or metadata.causation_id,
            user_name=event.user_name or metadata.last_modified_by,
            headers={**metadata.headers, **event.headers} or None,
        )

    def clear(self) -> None:
        for stream in self._pending:
            stream.is_open = False
        self._pending.clear()

    async def _check_version(self, cursor: AsyncCursor[Any], stream: PendingStream) -> None:
        query = sql.SQL("select version from {table} where id = %(id)s{tenant}").format(
            table=self._context.table("mt_streams"),
            tenant=sql.SQL(" and tenant_id = %(tenant)s" if self._context.conjoined else ""),
        )
        await cursor.execute(query, {"id": stream.id, "tenant": self._tenant_id})
        row = await cursor.fetchone()
        if (row[0] if row else 0) != stream.expected_version:
            raise StreamVersionError(stream.id)

    async def _lock_streams(self, cursor: AsyncCursor[Any], ids: list[StreamId]) -> None:
        # In the same order as .NET, so that saves touching the same streams wait for each other, not deadlock.
        query = sql.SQL("select 1 from {table} where id = any(%s){tenant} order by id for no key update").format(
            table=self._context.table("mt_streams"),
            tenant=sql.SQL(" and tenant_id = %s" if self._context.conjoined else ""),
        )
        await cursor.execute(query, (ids, self._tenant_id) if self._context.conjoined else (ids,))

    async def _append(self, cursor: AsyncCursor[Any], stream: PendingStream) -> tuple[int, list[int]]:
        """Append one stream's events. Returns its new version, and the sequence number of each event."""
        events, metadata = stream.events, self._metadata
        empty = [None] * len(events)
        arguments: dict[str, tuple[str, object]] = {
            "stream": (self._context.options.stream_identity.value, stream.id),
            "stream_type": ("varchar", stream.aggregate_type),
            "tenantid": ("varchar", self._tenant_id),
            "event_ids": ("uuid[]", [event.id for event in events]),
            "event_types": ("varchar[]", [self._context.registry.alias_for(type(event.data)) for event in events]),
            # .NET falls back to this only for event types it has not registered.
            "dotnet_types": ("varchar[]", empty),
            "bodies": ("jsonb[]", [self._context.serializer.dumps(event.data) for event in events]),
            "bdatas": ("bytea[]", empty),
            "causation_ids": ("varchar[]", [event.causation_id or metadata.causation_id for event in events]),
            "correlation_ids": ("varchar[]", [event.correlation_id or metadata.correlation_id for event in events]),
            "headers": ("jsonb[]", [self._headers(event) for event in events]),
            "user_names": ("varchar[]", [event.user_name or metadata.last_modified_by for event in events]),
            "timestamps": ("timestamptz[]", [event.timestamp for event in events]),
            "expected_version": ("bigint", stream.expected_version),
        }
        used = {name: value for name, value in arguments.items() if name in self._context.schema.append_parameters}
        query = sql.SQL("select {function}({arguments})").format(
            function=self._context.table(APPEND_FUNCTION),
            arguments=sql.SQL(", ").join(
                sql.SQL("{} => {}::{}").format(sql.Identifier(name), sql.Placeholder(name), sql.SQL(sql_type))
                for name, (sql_type, _) in used.items()
            ),
        )
        await cursor.execute(query, {name: value for name, (_, value) in used.items()})
        [[result]] = await cursor.fetchall()
        version, *sequences = result
        return version, sequences

    def _headers(self, event: NewEvent[Any]) -> str | None:
        headers = {**self._metadata.headers, **event.headers}
        return self._context.serializer.dumps(headers) if headers else None


def _new_event(event: BaseModel | NewEvent[Any]) -> NewEvent[Any]:
    return event if isinstance(event, NewEvent) else NewEvent(event)


def _translate(error: DatabaseError, stream: PendingStream) -> Exception | None:
    if error.sqlstate == _ARCHIVED_STREAM:
        return ArchivedStreamError(stream.id)
    # Two sessions can both find the id free. The later one then fails on the primary key instead.
    lost_race = isinstance(error, UniqueViolation) and error.diag.table_name == "mt_streams"
    if error.sqlstate == _VERSION_MISMATCH or lost_race:
        return StreamAlreadyExistsError(stream.id) if stream.is_new else StreamVersionError(stream.id)
    return None
