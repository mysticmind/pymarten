"""Stores many events at once, with `COPY`: those of an import, or to test with."""

from collections.abc import AsyncIterable, Iterable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID, uuid7

from psycopg import AsyncConnection, sql
from psycopg.errors import UniqueViolation
from psycopg.rows import scalar_row
from pydantic import BaseModel

from pymarten.batching import batches
from pymarten.errors import (
    ConfigurationError,
    EmptyEventStreamError,
    StreamAlreadyExistsError,
    StreamId,
    StreamTypeMissingError,
)
from pymarten.events.context import EventStoreContext
from pymarten.events.high_water import HighWaterDetector
from pymarten.events.model import Event, NewEvent, StreamState
from pymarten.events.notifications import notify_appended
from pymarten.events.tag_storage import TagStore, hstore_text
from pymarten.events.tags import text_of
from pymarten.metadata import EVENT_METADATA
from pymarten.naming import aggregate_alias
from pymarten.options import DEFAULT_TENANT, StreamIdentity, TagStorage
from pymarten.schema.tenants import hold_tenant


@dataclass(frozen=True, slots=True, kw_only=True)
class NewStream:
    """A stream for `DocumentStore.bulk_insert_streams`."""

    events: Sequence[BaseModel | NewEvent[Any]]
    id: StreamId | None = None
    """One is generated without this."""
    aggregate: type[BaseModel] | None = None


@dataclass(frozen=True, slots=True)
class _Header:
    id: StreamId
    version: int
    aggregate_type: str | None = None
    is_archived: bool = False
    compacted_version: int = 0
    created: datetime | None = None
    last_timestamp: datetime | None = None


@dataclass(slots=True)
class BulkEvents:
    """Writes streams and events for one tenant, in the transaction of its connection."""

    context: EventStoreContext
    connection: AsyncConnection[Any]
    tenant: str
    _now: datetime | None = field(default=None, init=False)

    async def insert_streams(self, streams: Iterable[NewStream] | AsyncIterable[NewStream]) -> int:
        self.context.check_can_append()
        if self.context.options.partition_events_by_tenant:
            await hold_tenant(self.connection, self.context.options, self.tenant)
        guids = self.context.options.stream_identity is StreamIdentity.GUID
        count = 0
        async for batch in batches(streams, 200):
            headers, events = [], []
            for stream in batch:
                stream_id = stream.id if stream.id is not None else (uuid7() if guids else str(uuid7()))
                if not stream.events:
                    raise EmptyEventStreamError(stream_id)
                self._check_id(stream_id)
                aggregate = aggregate_alias(stream.aggregate) if stream.aggregate else None
                if aggregate is None and self.context.options.mandatory_stream_types:
                    raise StreamTypeMissingError(stream_id)
                headers.append(_Header(stream_id, len(stream.events), aggregate))
                added = [event if isinstance(event, NewEvent) else NewEvent(event) for event in stream.events]
                self._check_tenant(stream_id, aggregate, added)
                events += [self._event(new, stream_id, version) for version, new in enumerate(added, 1)]
            await self._write_streams(headers)
            for start in range(0, len(events), 1000):
                await self._add_events(await self._number(events[start : start + 1000]))
            count += len(events)
        await self._notify(count)
        return count

    async def import_events(
        self,
        streams: Iterable[StreamState] | AsyncIterable[StreamState],
        events: Iterable[Event[Any]] | AsyncIterable[Event[Any]],
        *,
        keep_sequences: bool,
    ) -> int:
        self.context.check_can_append()
        if self.context.options.partition_events_by_tenant:
            await hold_tenant(self.connection, self.context.options, self.tenant)
        async for states in batches(streams):
            for state in states:
                self._check_id(state.id)
            await self._write_streams(
                [
                    _Header(
                        state.id,
                        state.version,
                        state.aggregate_type,
                        state.is_archived,
                        state.compacted_version,
                        state.created,
                        state.last_timestamp,
                    )
                    for state in states
                ]
            )
        count = last = 0
        async for batch in batches(events):
            own = [self._own(event) for event in batch]
            if keep_sequences:
                for event in own:
                    if event.sequence <= last:
                        raise ValueError(
                            f"to keep their sequence numbers, the events must be in that order, but {event.sequence}"
                            f" comes after {last}"
                        )
                    last = event.sequence
            else:
                own = await self._number(own)
            await self._add_events(own)
            count += len(own)
        if keep_sequences and count:
            await self._go_on_after(last)
        await self._notify(count)
        return count

    async def _notify(self, count: int) -> None:
        if count and self.context.options.notify_daemons:
            await notify_appended(self.connection)

    def _check_id(self, stream_id: StreamId) -> None:
        expected = UUID if self.context.options.stream_identity is StreamIdentity.GUID else str
        if not isinstance(stream_id, expected):
            raise ConfigurationError(f"{stream_id!r} is no stream id of this store, which uses {expected.__name__}")

    def _check_tenant(self, stream_id: StreamId, aggregate: str | None, events: Sequence[NewEvent[Any]]) -> None:
        is_elsewhere = self.context.conjoined and self.tenant != DEFAULT_TENANT
        if is_elsewhere and self.context.projections.is_global(aggregate, [type(event.data) for event in events]):
            raise ConfigurationError(
                f"stream {str(stream_id)!r} has events of a global projection, so write it with tenant=DEFAULT_TENANT"
            )

    async def append(
        self, events: Sequence[Event[Any]], aggregate_type: str | None, *, is_new: bool
    ) -> list[Event[Any]]:
        """Write events of one stream, which the caller has locked. Returns them with their sequence numbers.

        Tags are only written if they are in the table of events.
        """
        stream_id, version = events[-1].stream_id, events[-1].version
        if is_new:
            await self._write_streams([_Header(stream_id, version, aggregate_type)])
        else:
            update = sql.SQL("update {} set version = %s, timestamp = now() where id = %s and not is_archived{}")
            own = sql.SQL(" and tenant_id = %s" if self.context.conjoined else "")
            values = (version, stream_id, self.tenant) if self.context.conjoined else (version, stream_id)
            await self.connection.execute(update.format(self.context.table("mt_streams"), own), values)
        events = await self._number(list(events))
        await self._write_events(events)
        return events

    def _event(self, new: NewEvent[Any], stream_id: StreamId, version: int) -> Event[Any]:
        return Event(
            id=new.id,
            sequence=0,
            version=version,
            stream_id=stream_id,
            type_name=self.context.registry.alias_for(type(new.data)),
            data=new.data,
            timestamp=new.timestamp or self.context.options.clock(),
            tenant_id=self.tenant,
            correlation_id=new.correlation_id,
            causation_id=new.causation_id,
            user_name=new.user_name,
            headers=new.headers or None,
            tags=self._tags_of(new),
        )

    def _own(self, event: Event[Any]) -> Event[Any]:
        """An event of another store as one of this store, with the type and the tags that it has here."""
        self._check_id(event.stream_id)
        return replace(
            event,
            type_name=self.context.registry.alias_for(type(event.data)),
            tags=self._tags_of(NewEvent(event.data, tags=event.tags or ())),
        )

    def _tags_of(self, new: NewEvent[Any]) -> tuple[Any, ...]:
        tags = {(type(tag), text_of(tag)): tag for tag in self.context.complete(new).tags}
        return tuple(tags.values())

    async def _number(self, events: list[Event[Any]]) -> list[Event[Any]]:
        sequence = await self.context.sequence_of(self.connection, self.tenant)
        query = sql.SQL("select nextval({}::regclass) from generate_series(1, %s)").format(
            sql.Literal(sequence.as_string())
        )
        async with self.connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, (len(events),))
            numbers = await cursor.fetchall()
        return [replace(event, sequence=number) for event, number in zip(events, numbers, strict=True)]

    async def _write_streams(self, streams: Sequence[_Header]) -> None:
        if self._now is None:
            async with self.connection.cursor(row_factory=scalar_row) as cursor:
                await cursor.execute("select now()")
                self._now = await cursor.fetchone()
        columns = ("tenant_id", "id", "type", "version", "is_archived", "compacted_version", "created", "timestamp")
        try:
            async with self._copy("mt_streams", columns) as copy:
                for each in streams:
                    times = (each.created or self._now, each.last_timestamp or self._now)
                    state = (each.version, each.is_archived, each.compacted_version, *times)
                    await copy.write_row((self.tenant, each.id, each.aggregate_type, *state))
            if await self.context.has_table(self.connection, "mt_streams_identity"):
                # .NET with strict stream ids needs these.
                own = ("tenant_id", "id") if self.context.conjoined else ("id",)
                async with self._copy("mt_streams_identity", own) as copy:
                    for each in streams:
                        await copy.write_row((self.tenant, each.id) if self.context.conjoined else (each.id,))
        except UniqueViolation as error:
            # The error only tells which one it was in the language of the server.
            detail = error.diag.message_detail or ""
            taken = [each.id for each in streams if f"{each.id})" in detail]
            raise StreamAlreadyExistsError(taken[0] if taken else streams[0].id) from error

    def _copy(self, table: str, columns: Sequence[str]) -> AbstractAsyncContextManager[Any]:
        names = sql.SQL(", ").join(map(sql.Identifier, columns))
        query = sql.SQL("copy {} ({}) from stdin").format(self.context.table(table), names)
        return self.connection.cursor().copy(query)

    async def _write_events(self, events: Sequence[Event[Any]]) -> None:
        recorded = self.context.schema.append_parameters
        optional = [column for parameter, column in EVENT_METADATA.values() if parameter in recorded]
        hstore = self.context.options.tag_storage is TagStorage.HSTORE and bool(self.context.tag_types)
        columns = [
            *("seq_id", "id", "stream_id", "version", "data", "bdata", "type", "timestamp", "tenant_id"),
            *("is_archived", "is_skipped", "mt_dotnet_type"),
            *optional,
            *(["tags"] if hstore else []),
        ]
        dumps = self.context.serializer.dumps
        async with self._copy("mt_events", columns) as copy:
            for event in events:
                place = (event.sequence, event.id, event.stream_id, event.version)
                about = (event.type_name, event.timestamp, self.tenant, event.is_archived, event.is_skipped)
                dotnet_type = self.context.registry.dotnet_type_of(type(event.data))
                metadata = {
                    "causation_id": event.causation_id,
                    "correlation_id": event.correlation_id,
                    "headers": dumps(event.headers) if event.headers is not None else None,
                    "user_name": event.user_name,
                }
                row = [*place, *self.context.write_data(event.data), *about, dotnet_type]
                row += [metadata[name] for name in optional]
                if hstore:
                    types = self.context.tag_types
                    row.append(hstore_text({types.of(tag).suffix: text_of(tag) for tag in event.tags or ()}) or None)
                await copy.write_row(row)

    async def _add_events(self, events: Sequence[Event[Any]]) -> None:
        await self._write_events(events)
        if self.context.tag_types:
            tags = TagStore(self.context, self.tenant)
            async with self.connection.cursor() as cursor:
                await tags.add_all(cursor, events)
                await tags.move(cursor, tags.moves_for((event.type_name, event.tags or ()) for event in events))

    async def _go_on_after(self, last: int) -> None:
        """Number new events after those that kept their numbers, and do not wait for those that are missing."""
        sequence = await self.context.sequence_of(self.connection, self.tenant)
        name = sql.Literal(sequence.as_string())
        query = sql.SQL("select setval({}::regclass, %(last)s) from {} where last_value <= %(last)s").format(
            name, sequence
        )
        await self.connection.execute(query, {"last": last})
        partition = self.context.partition_of(self.tenant)
        await HighWaterDetector(self.context, timedelta(0), [], tenant=partition).advance(self.connection, last)
