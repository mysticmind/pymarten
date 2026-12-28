"""Reads and writes the tables that map natural keys to streams, with the same statements as .NET."""

from collections.abc import Iterable, Sequence
from dataclasses import replace
from typing import Any, NamedTuple
from uuid import UUID

from psycopg import AsyncConnection, AsyncCursor, sql

from pymarten.documents.storage import DocumentStorage
from pymarten.errors import DuplicateNaturalKeyError, StreamId
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event
from pymarten.events.natural_keys import LookupKey
from pymarten.events.parking import ParkedIdentity
from pymarten.schema.natural_keys import stream_column

# Whether a stream is archived is only recorded with the stream.
_FIND = """
select nk.{stream}, s.version from {table} nk join {streams} s on s.id = nk.{stream}{join}
where nk.natural_key_value = %(value)s and not nk.is_archived and not s.is_archived{own}
"""

# Always updates the row, so that it is locked and returned. A key of a live stream stays with that.
_CLAIM = """
insert into {table} as nk (natural_key_value, {stream}{tenant_column}, is_archived)
values (%(value)s, %(stream)s{tenant_value}, false)
on conflict (natural_key_value{tenant_column}{archived}) do update set is_archived = false, {stream} = case
    when nk.{stream} = excluded.{stream} or nk.is_archived or exists (
        select from {streams} s where s.id = nk.{stream} and s.is_archived{join}
    ) then excluded.{stream} else nk.{stream} end
returning {stream}
"""

_REPLACE = """
insert into {table} (natural_key_value, {stream}{tenant_column}, is_archived)
values (%(value)s, %(stream)s{tenant_value}, false)
on conflict (natural_key_value{tenant_column}{archived}) do update set is_archived = false, {stream} = excluded.{stream}
"""

# The row of a live stream comes last.
_NAMES = """
select {tenant}, nk.{stream}, nk.natural_key_value::text from {table} nk
where nk.{stream} = any(%(streams)s) order by nk.is_archived desc
"""

_RETIRE = "delete from {table} nk where nk.{stream} = %(stream)s{own}"


class FoundStream(NamedTuple):
    id: StreamId
    version: int | None
    """What it was when the stream was found by a key. A stream that is given by its id cannot become another."""


class KeyLookup:
    """The table of one natural key."""

    def __init__(self, context: EventStoreContext, key: LookupKey) -> None:
        self._context = context
        self._key = key
        self._name = context.table(key.table)

    async def find(self, connection: AsyncConnection[Any], tenant: str, value: object) -> FoundStream | None:
        """The active stream that has a key, and the version it has at that moment."""
        cursor = await connection.execute(self._statement(_FIND), {"value": value, "tenant": tenant})
        row: tuple[StreamId, int] | None = await cursor.fetchone()
        return FoundStream(*row) if row else None

    async def names(
        self, connection: AsyncConnection[Any], streams: Iterable[StreamId]
    ) -> dict[tuple[str | None, object], str]:
        """The keys of streams as text, by the tenant, which is `None` without tenants, and the id of the stream."""
        if not await self._context.has_table(connection, self._key.table):
            return {}
        cursor = await connection.execute(self._statement(_NAMES), {"streams": list(streams)})
        return {(tenant, stream): value for tenant, stream, value in await cursor.fetchall()}

    async def claim(self, cursor: AsyncCursor[Any], events: Iterable[Event[Any]]) -> None:
        """Give streams the keys in events that were just appended, or fail if another one has them."""
        for event in events:
            changes, value = self._key.change(event)
            if not changes:
                continue
            await self._retire(cursor, event, value)
            if value is not None:
                await cursor.execute(self._statement(_CLAIM), _values(event, value))
                [[owner]] = await cursor.fetchall()
                if owner != event.stream_id:
                    raise DuplicateNaturalKeyError(self._key.aggregate_type, value, owner, event.stream_id)

    async def clear(self, connection: AsyncConnection[Any], tenant: str | None = None) -> None:
        """Empty the table, or forget the keys of one tenant. Nobody else can write to it until the transaction ends."""
        await connection.execute(sql.SQL("lock table {} in share row exclusive mode").format(self._name))
        query = sql.SQL("delete from {}").format(self._name)
        if tenant is not None:
            query += sql.SQL(" where tenant_id = %(tenant)s")
        await connection.execute(query, {"tenant": tenant})

    async def replay(self, connection: AsyncConnection[Any], events: Iterable[Event[Any]]) -> None:
        """Do again what stored events did. If two streams have the same key, the last one gets it."""
        async with connection.pipeline(), connection.cursor() as cursor:
            for event in events:
                if isinstance(event.data, self._key.compacted):
                    value = self._key.in_snapshot(event)
                    changes = value is not None
                else:
                    changes, value = self._key.change(event)
                if changes:
                    await self._retire(cursor, event, value)
                    if value is not None:
                        await cursor.execute(self._statement(_REPLACE), _values(event, value))

    async def _retire(self, cursor: AsyncCursor[Any], event: Event[Any], value: object) -> None:
        """Take from a stream every key but this one."""
        other = " and nk.natural_key_value <> %(value)s" if value is not None else ""
        await cursor.execute(self._statement(_RETIRE + other), _values(event, value))

    def _statement(self, statement: str) -> sql.Composed:
        conjoined = self._context.conjoined
        return sql.SQL(statement).format(
            table=self._name,
            streams=self._context.table("mt_streams"),
            tenant=sql.SQL("nk.tenant_id" if conjoined else "null"),
            stream=sql.Identifier(stream_column(self._context.options)),
            tenant_column=sql.SQL(", tenant_id" if conjoined else ""),
            archived=sql.SQL(", is_archived" if self._context.schema.partitioned else ""),
            tenant_value=sql.SQL(", %(tenant)s" if conjoined else ""),
            join=sql.SQL(" and s.tenant_id = nk.tenant_id" if conjoined else ""),
            own=sql.SQL(" and nk.tenant_id = %(tenant)s" if conjoined else ""),
        )


def _values(event: Event[Any], value: object) -> dict[str, object]:
    return {"value": value, "stream": event.stream_id, "tenant": event.tenant_id}


async def with_natural_keys(
    context: EventStoreContext, connection: AsyncConnection[Any], parked: Sequence[ParkedIdentity]
) -> list[ParkedIdentity]:
    """Add the natural keys of the streams whose documents are parked."""
    lookups: dict[str, tuple[LookupKey, set[StreamId]]] = {}
    tables = []
    for each in parked:
        key = context.projections.key_of_streams(each.projection_name, each.projection_version)
        if key is not None and isinstance(each.identity, UUID | str):
            lookups.setdefault(key.table, (key, set()))[1].add(each.identity)
        tables.append(key.table if key is not None else None)
    names: dict[tuple[str | None, str | None, object], str] = {
        (table, tenant, stream): name
        for table, (key, streams) in lookups.items()
        for (tenant, stream), name in (await KeyLookup(context, key).names(connection, streams)).items()
    }
    return [
        replace(each, natural_key=names.get((table, each.tenant_id if context.conjoined else None, each.identity)))
        for table, each in zip(tables, parked, strict=True)
    ]


async def open_lookups(context: EventStoreContext, storage: DocumentStorage) -> None:
    """Create or check the tables of all natural keys. This cannot be done within the transaction of a save."""
    for key in context.projections.natural_keys:
        await storage.key_table(key.table, key.column_type)
