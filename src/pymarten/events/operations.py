"""The event store as a session sees it."""

from typing import Any, LiteralString
from uuid import UUID, uuid7

from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.errors import DatabaseError, UniqueViolation
from psycopg.rows import DictRow, dict_row
from pydantic import BaseModel

from pymarten.errors import (
    ArchivedStreamError,
    ConfigurationError,
    EmptyEventStreamError,
    StreamAlreadyExistsError,
    StreamId,
    StreamVersionError,
)
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event, PendingEvent, PendingStream, StreamState
from pymarten.naming import type_alias
from pymarten.options import StreamIdentity
from pymarten.schema.validation import APPEND_FUNCTION

# Raised by the append function itself.
_ARCHIVED_STREAM = "MT001"
_VERSION_MISMATCH = "MT003"


class QueryEventStore:
    """Reads streams for one tenant."""

    def __init__(self, context: EventStoreContext, tenant_id: str) -> None:
        self._context = context
        self._tenant_id = tenant_id

    async def fetch_stream(self, stream_id: StreamId) -> list[Event[Any]]:
        """The stream's events in order, or an empty list if there is no such stream."""
        self._check_identity(stream_id)
        # Like .NET, without events that are archived or that the daemon was told to skip.
        rows = await self._fetch_all(
            "mt_events", "stream_id", stream_id, order_by="version", where=" and not is_archived and not is_skipped"
        )
        return [self._read_event(row) for row in rows]

    async def fetch_stream_state(self, stream_id: StreamId) -> StreamState | None:
        """A summary of the stream, or `None` if there is no such stream."""
        self._check_identity(stream_id)
        rows = await self._fetch_all("mt_streams", "id", stream_id, order_by="id")
        if not rows:
            return None
        [row] = rows
        return StreamState(
            id=row["id"],
            version=row["version"],
            aggregate_type=row["type"],
            last_timestamp=row["timestamp"],
            created=row["created"],
            is_archived=row["is_archived"],
        )

    async def _fetch_all(
        self, table: str, id_column: str, stream_id: StreamId, *, order_by: str, where: LiteralString = ""
    ) -> list[DictRow]:
        query = sql.SQL("select {columns} from {table} where {id} = %(id)s{tenant}{where} order by {order}").format(
            # The JSON is read as text, to keep numbers exact.
            columns=sql.SQL("*, data::text as json" if table == "mt_events" else "*"),
            table=self._context.table(table),
            id=sql.Identifier(id_column),
            tenant=sql.SQL(" and tenant_id = %(tenant)s" if self._context.conjoined else ""),
            where=sql.SQL(where),
            order=sql.Identifier(order_by),
        )
        async with self._context.connect() as connection, connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(query, {"id": stream_id, "tenant": self._tenant_id})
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


class EventStore(QueryEventStore):
    """Reads streams, and collects events to append when the session is saved."""

    def __init__(self, context: EventStoreContext, tenant_id: str) -> None:
        super().__init__(context, tenant_id)
        self._pending: list[PendingStream] = []

    def start_stream(
        self, stream_id: StreamId | None, *events: BaseModel, aggregate: type[BaseModel] | None = None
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
                events=[PendingEvent(event) for event in events],
                is_new=True,
                aggregate_type=type_alias(aggregate.__name__) if aggregate else None,
            )
        )
        return stream_id

    def append(self, stream_id: StreamId, *events: BaseModel) -> None:
        """Append events, starting the stream if it does not exist."""
        self._check_identity(stream_id)
        added = [PendingEvent(event) for event in events]
        if not added:
            return
        for stream in self._pending:
            if stream.id == stream_id:
                stream.events.extend(added)
                return
        self._pending.append(PendingStream(id=stream_id, events=added))

    async def flush(self, connection: AsyncConnection[Any], drawn: list[int]) -> None:
        """Write the pending events in the caller's transaction.

        The sequence numbers they take are added to `drawn` as they are known, because the caller needs them most when
        this fails halfway.
        """
        async with connection.cursor() as cursor:
            if len({stream.id for stream in self._pending}) > 1:
                await self._lock_streams(cursor)
            for stream in self._pending:
                try:
                    drawn += await self._append(cursor, stream)
                except DatabaseError as error:
                    if translated := _translate(error, stream):
                        raise translated from error
                    raise

    def clear(self) -> None:
        self._pending.clear()

    async def _lock_streams(self, cursor: AsyncCursor[Any]) -> None:
        # In the same order as .NET, so that saves touching the same streams wait for each other, not deadlock.
        query = sql.SQL("select 1 from {table} where id = any(%s){tenant} order by id for no key update").format(
            table=self._context.table("mt_streams"),
            tenant=sql.SQL(" and tenant_id = %s" if self._context.conjoined else ""),
        )
        ids = [stream.id for stream in self._pending]
        await cursor.execute(query, (ids, self._tenant_id) if self._context.conjoined else (ids,))

    async def _append(self, cursor: AsyncCursor[Any], stream: PendingStream) -> list[int]:
        """Append one stream's events, and return their sequence numbers."""
        events = stream.events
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
            "causation_ids": ("varchar[]", empty),
            "correlation_ids": ("varchar[]", empty),
            "headers": ("jsonb[]", empty),
            "user_names": ("varchar[]", empty),
            "timestamps": ("timestamptz[]", [event.timestamp for event in events]),
            "expected_version": ("bigint", 0 if stream.is_new else None),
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
        # The stream's new version, then a sequence number for each event.
        [[result]] = await cursor.fetchall()
        _version, *sequences = result
        return list(sequences)


def _translate(error: DatabaseError, stream: PendingStream) -> Exception | None:
    if error.sqlstate == _ARCHIVED_STREAM:
        return ArchivedStreamError(stream.id)
    # Two sessions can both find the id free. The later one then fails on the primary key instead.
    lost_race = isinstance(error, UniqueViolation) and error.diag.table_name == "mt_streams"
    if error.sqlstate == _VERSION_MISMATCH or lost_race:
        return StreamAlreadyExistsError(stream.id) if stream.is_new else StreamVersionError(stream.id)
    return None
