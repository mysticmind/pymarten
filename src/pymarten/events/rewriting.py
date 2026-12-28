"""Changes to events that are stored already."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.rows import DictRow, dict_row, tuple_row
from pydantic import BaseModel

from pymarten.errors import ConfigurationError, EventNotFoundError, UnknownEventTypeError
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event

type Transform = Callable[[Any], BaseModel]

# The name of the .NET class belongs to the type that the event had.
_DOTNET_TYPE = "coalesce({own}, case when {table}type = {new} then {table}mt_dotnet_type end)"


@dataclass(frozen=True, slots=True)
class EventChange:
    """Replaces the data of a stored event."""

    sequence: int
    data: BaseModel
    headers: Mapping[str, Any] | None = None
    new_id: UUID | None = None
    """Makes this another event, which happens now and has no metadata yet."""
    tenant_id: str | None = None
    """Whose event it must be, if that is known. Tenants can have events with the same number."""


async def write_change(cursor: AsyncCursor[Any], context: EventStoreContext, tenant: str, change: EventChange) -> None:
    if context.conjoined and change.tenant_id not in (None, tenant):
        raise EventNotFoundError(change.sequence)
    recorded = context.schema.append_parameters
    changes = [f"mt_dotnet_type = {_DOTNET_TYPE.format(own='%(dotnet)s::varchar', table='', new='%(type)s')}"]
    if "headers" in recorded:
        changes.append("headers = %(headers)s::jsonb")
    if change.new_id is not None:
        changes += ["id = %(id)s", "timestamp = now()"]
        columns = {"causation_ids": "causation_id", "correlation_ids": "correlation_id", "user_names": "user_name"}
        changes += [f"{column} = null" for parameter, column in columns.items() if parameter in recorded]
    query = sql.SQL(
        "update {table} set data = %(data)s::jsonb, bdata = %(bdata)s, {changes}, type = %(type)s"
        " where seq_id = %(sequence)s{tenant}"
    ).format(
        table=context.table("mt_events"),
        changes=sql.SQL(", ").join(map(sql.SQL, changes)),
        tenant=sql.SQL(" and tenant_id = %(tenant)s" if context.conjoined else ""),
    )
    headers = {} if change.new_id is not None else change.headers
    text, binary = context.write_data(change.data)
    await cursor.execute(
        query,
        {
            "data": text,
            "bdata": binary,
            "type": context.registry.alias_for(type(change.data)),
            "dotnet": context.registry.dotnet_type_of(type(change.data)),
            "headers": None if headers is None else context.serializer.dumps(dict(headers)),
            "id": change.new_id,
            "sequence": change.sequence,
            "tenant": tenant,
        },
    )
    if cursor.rowcount == 0:
        raise EventNotFoundError(change.sequence)


@dataclass(frozen=True, slots=True, order=True)
class RewriteCursor:
    """The last event that a rewrite has looked at."""

    sequence: int
    tenant_id: str = ""


@dataclass(frozen=True, slots=True, kw_only=True)
class RewriteProgress:
    """What a rewrite has done so far."""

    cursor: RewriteCursor
    visited: int = 0
    rewritten: int = 0
    """How many events have changed, or would have changed in a dry run."""
    skipped: int = 0
    """How many events somebody else changed at the same time. Run the rewrite again for these."""
    unknown_types: int = 0
    """How many events were left as they are, because their type is not registered."""
    bytes_before: int = 0
    bytes_after: int = 0
    completed: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class Rewrite:
    event_types: tuple[type[BaseModel], ...]
    transforms: Mapping[type[BaseModel], Transform]
    tenant: str | None
    stop_after: int | None
    batch_size: int
    pause: timedelta
    dry_run: bool
    only_json: bool
    on_progress: Callable[[RewriteProgress], Awaitable[None]] | None

    def __post_init__(self) -> None:
        if not self.event_types and not self.transforms:
            raise ConfigurationError("name the types of the events to rewrite, or BaseModel for all")
        if self.batch_size < 1:
            raise ValueError("the batch size starts at 1")

    def apply(self, data: BaseModel) -> BaseModel:
        for event_type, transform in self.transforms.items():
            if isinstance(data, event_type):
                data = transform(data)
                if not isinstance(data, BaseModel):
                    raise ConfigurationError(f"the transform for {event_type.__name__} must return an event")
        return data

    async def run(
        self, context: EventStoreContext, connection: AsyncConnection[Any], start: RewriteCursor
    ) -> RewriteProgress:
        """Go through the events, page by page. The connection must commit each statement by itself."""
        progress = RewriteProgress(cursor=start)
        while True:
            rows = await self._read(context, connection, progress.cursor)
            events: list[tuple[Event[Any], str]] = []
            for row in rows:
                try:
                    events.append((await context.read_event(row), row["row_version"]))
                except UnknownEventTypeError:
                    continue
            rewritten, changed, before, after = await self._write(context, connection, events) if events else _NOTHING
            progress = replace(
                progress,
                cursor=RewriteCursor(rows[-1]["seq_id"], rows[-1]["tenant_id"]) if rows else progress.cursor,
                visited=progress.visited + len(rows),
                rewritten=progress.rewritten + rewritten,
                skipped=progress.skipped + changed - rewritten,
                unknown_types=progress.unknown_types + len(rows) - len(events),
                bytes_before=progress.bytes_before + before,
                bytes_after=progress.bytes_after + after,
                completed=len(rows) < self.batch_size,
            )
            if self.on_progress:
                await self.on_progress(progress)
            if progress.completed:
                return progress
            await asyncio.sleep(self.pause.total_seconds())

    async def _read(
        self, context: EventStoreContext, connection: AsyncConnection[Any], after: RewriteCursor
    ) -> list[DictRow]:
        types = (*self.event_types, *self.transforms)
        conditions = ["(seq_id, tenant_id) > (%(sequence)s, %(after_tenant)s)", "type <> 'tombstone'"]
        if BaseModel not in types:
            conditions.append("type = any(%(types)s)")
        if self.tenant is not None:
            conditions.append("tenant_id = %(tenant)s")
        if self.only_json:
            conditions.append("bdata is null")
        if self.stop_after is not None:
            conditions.append("seq_id <= %(stop_after)s")
        query = sql.SQL(
            "select *, data::text as json, xmin::text as row_version from {} where {}"
            " order by seq_id, tenant_id limit %(limit)s"
        ).format(
            context.table("mt_events"),
            sql.SQL(" and ").join(map(sql.SQL, conditions)),
        )
        values = {
            "sequence": after.sequence,
            "after_tenant": after.tenant_id,
            "types": context.registry.aliases_of(types),
            "tenant": self.tenant,
            "stop_after": self.stop_after,
            "limit": self.batch_size,
        }
        async with connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(query, values)
            return await cursor.fetchall()

    async def _write(
        self, context: EventStoreContext, connection: AsyncConnection[Any], events: list[tuple[Event[Any], str]]
    ) -> tuple[int, int, int, int]:
        """Write what has changed. Returns how many that were, how many should have been, and the sizes."""
        new = [self.apply(event.data) for event, _ in events]
        contents = [context.write_data(data) for data in new]
        # A row that somebody has changed since it was read has another xmin, also if this waits for them.
        query = sql.SQL(_DRY_RUN if self.dry_run else _WRITE).format(events=context.table("mt_events"))
        values = {
            "sequences": [event.sequence for event, _ in events],
            "tenants": [event.tenant_id for event, _ in events],
            "versions": [version for _, version in events],
            "types": [context.registry.alias_for(type(data)) for data in new],
            "dotnets": [context.registry.dotnet_type_of(type(data)) for data in new],
            "data": [text for text, _ in contents],
            "bdata": [binary for _, binary in contents],
        }
        async with connection.cursor(row_factory=tuple_row) as cursor:
            await cursor.execute(query, values)
            [[rewritten, changed, before, after]] = await cursor.fetchall()
        return rewritten, changed, before, after


_NOTHING = (0, 0, 0, 0)
_CHANGED = """
with changed as (
    select n.*, e.xmin::text = n.version as is_current,
        pg_column_size(e.data) + coalesce(pg_column_size(e.bdata), 0) as bytes_before,
        pg_column_size(n.data) + coalesce(pg_column_size(n.bdata), 0) as bytes_after
    from unnest(%(sequences)s::bigint[], %(tenants)s::varchar[], %(versions)s::text[], %(types)s::varchar[],
            %(dotnets)s::varchar[], %(data)s::jsonb[], %(bdata)s::bytea[])
            as n(seq_id, tenant_id, version, type, dotnet, data, bdata)
        join {events} e on e.seq_id = n.seq_id and e.tenant_id = n.tenant_id
    where e.type <> n.type or e.data <> n.data or e.bdata is distinct from n.bdata
        or e.mt_dotnet_type <> n.dotnet or (e.mt_dotnet_type is null and n.dotnet is not null)
)"""
_SIZES = """, (select count(*) from changed),
    (select coalesce(sum(bytes_before), 0)::bigint from changed where is_current),
    (select coalesce(sum(bytes_after), 0)::bigint from changed where is_current)
"""
_DRY_RUN = f"{_CHANGED} select (select count(*) from changed where is_current){_SIZES}"  # noqa: S608
_WRITE = f"""{_CHANGED}, written as (
    update {{events}} e
    set type = c.type, data = c.data, bdata = c.bdata,
        mt_dotnet_type = {_DOTNET_TYPE.format(own="c.dotnet", table="e.", new="c.type")}
    from changed c where e.seq_id = c.seq_id and e.tenant_id = c.tenant_id and e.xmin::text = c.version
    returning 1
) select (select count(*) from written){_SIZES}"""  # noqa: S608
