"""How far projections and subscriptions have come, and how they are doing.

Daemons note this in ``mt_event_progression``, where those of .NET and its monitoring tools find it too.
"""

import asyncio
import time
import traceback
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import Any, Self
from urllib.parse import quote, unquote

from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row, scalar_row

from pymarten.errors import (
    ConfigurationError,
    ParkedLimitReachedError,
    ProjectionsBehindError,
    SerializationError,
    UnknownEventTypeError,
)
from pymarten.events.base import Versioned, parse_shard_name
from pymarten.events.context import EventStoreContext
from pymarten.events.high_water import INTERNAL
from pymarten.events.model import blamed_event
from pymarten.events.projections import ProjectionLifecycle
from pymarten.events.shard_layout import REPORTED
from pymarten.events.shards import shard_names
from pymarten.schema.tenants import registered_tenants

_POLLING = 0.1
_FLOORS = "mt_event_projection_floors"
_MARKS = "mt_event_range_marks"


@dataclass(frozen=True, slots=True)
class EventPosition:
    """A place in the event sequence, to wait for with `DocumentStore.wait_for_projections`.

    It can travel in a header as text, which .NET understands too::

        response.headers["X-Position"] = str(session.last_appended_position)
        position = EventPosition.parse(request.headers["X-Position"])
    """

    sequence: int
    tenant_id: str | None = None
    database: str | None = None
    """Which one, if the store has several."""

    def __str__(self) -> str:
        return f"{quote(self.database or '', safe='')}/{quote(self.tenant_id or '', safe='')}/{self.sequence}"

    @classmethod
    def parse(cls, text: str) -> Self:
        """The position from its text."""
        try:
            database, tenant, sequence = text.split("/")
            return cls(int(sequence), unquote(tenant) or None, unquote(database) or None)
        except ValueError:
            raise ValueError(f"{text!r} is not the position of an event") from None


@dataclass(frozen=True, slots=True)
class EventSpan:
    """The events after one sequence number, up to and including another."""

    after: int
    up_to: int
    tenant_id: str | None = None
    """Only those of this tenant."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ProjectionFailure:
    """Why a projection or subscription does not go on."""

    category: str
    """One of the names that .NET uses, such as ``ApplyEvent``, ``EventSerialization`` or ``Other``."""
    event_sequence: int | None
    event_type: str | None
    tenant_id: str | None


@dataclass(frozen=True, slots=True, kw_only=True)
class ProjectionProgress:
    """How far an async projection, or the high water mark, has come."""

    name: str
    sequence: int
    last_updated: datetime | None
    status: str | None = None
    """What the daemon that runs it last said about it: ``Running``, ``Paused`` or ``Stopped``.

    What was paused when the daemon stopped stays so, because it would fail again.
    If the process has crashed, this is no longer true. See `DaemonOptions.status_heartbeat`.
    """
    heartbeat: datetime | None = None
    """When the daemon said so."""
    pause_reason: str | None = None
    failure: ProjectionFailure | None = None
    parked: int | None = None
    """The number of its documents that are parked, if any ever were."""

    @property
    def projection(self) -> str:
        """The name of the projection or subscription, or ``HighWaterMark``."""
        return parse_shard_name(self.name).name

    @property
    def version(self) -> int:
        return parse_shard_name(self.name).version

    @property
    def tenant_id(self) -> str | None:
        """Whose events this is about, if each tenant has a sequence of its own."""
        return parse_shard_name(self.name).tenant_id


class ShardState(Enum):
    """What the daemon of this process does with a projection."""

    RUNNING = "Running"
    PAUSED = "Paused"
    """It failed, and will be tried again."""
    REBUILDING = "Rebuilding"
    STOPPED = "Stopped"
    UNKNOWN = "Unknown"
    """No daemon in this process runs it. Another one may."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ProjectionStatus:
    """A registered projection, as `DocumentStore.projection_statuses` describes it."""

    name: str
    lifecycle: ProjectionLifecycle
    shard_name: str
    """The name under which its progress is recorded."""
    state: ShardState
    processed_sequence: int
    """The last event that it has seen, or 0. For projections that are not async it is always 0."""
    event_store_sequence: int
    """The last event in the store."""
    error: Exception | None
    tenant_id: str | None = None
    """Whose events this is about, if each tenant has a sequence of its own."""


class WaitOutcome(Enum):
    REACHED = auto()
    TIMED_OUT = auto()
    PAUSED = auto()
    """One of the projections is behind and has failed, so waiting longer would not help."""
    REBUILDING = auto()
    """This process rebuilds one of the projections that are behind."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ProjectionWait:
    """How waiting for projections has ended. The events are saved in any case."""

    outcome: WaitOutcome
    position: EventPosition
    sequences: Mapping[str, int | None]
    """How far each has come, by the name of its progress, or `None` if it never ran."""
    elapsed: timedelta

    @property
    def reached(self) -> bool:
        return self.outcome is WaitOutcome.REACHED


async def read_progress(context: EventStoreContext) -> list[ProjectionProgress]:
    await context.prepare()
    query = sql.SQL("select * from {} where not name = any(%s) and {} order by name").format(
        context.table("mt_event_progression"), REPORTED
    )
    async with context.connect() as connection, connection.cursor(row_factory=dict_row) as cursor:
        await cursor.execute(query, (INTERNAL,))
        return [
            ProjectionProgress(
                name=row["name"],
                sequence=row["last_seq_id"] or 0,
                last_updated=row["last_updated"],
                status=row["agent_status"],
                heartbeat=row["heartbeat"],
                pause_reason=row["pause_reason"],
                failure=ProjectionFailure(
                    category=category,
                    event_sequence=row["failure_event_sequence"],
                    event_type=row["failure_event_type"],
                    tenant_id=row["failure_event_tenant_id"],
                )
                if (category := row["failure_category"])
                else None,
                parked=row["parked_count"],
            )
            for row in await cursor.fetchall()
        ]


async def correct_progress(context: EventStoreContext) -> list[str]:
    """Move back what claims to have seen events that do not exist yet. Returns the names of these."""
    await context.prepare()
    table = context.table("mt_event_progression")
    corrected = []
    async with context.connect() as connection:
        # Daemons must not go on meanwhile, or what they have just noted would look wrong.
        query = sql.SQL("select name, last_seq_id from {} where not name = any(%s) and {} order by name for update")
        rows = await (await connection.execute(query.format(table, REPORTED), (INTERNAL,))).fetchall()
        for tenant in await partitions(context, connection):
            last = await last_issued(context, connection, tenant)
            is_partitioned = context.options.partition_events_by_tenant
            names = [
                name
                for name, sequence in rows
                if (sequence or 0) > last and (not is_partitioned or parse_shard_name(name).tenant_id == tenant)
            ]
            update = sql.SQL("update {} set last_seq_id = %s, last_updated = clock_timestamp() where name = any(%s)")
            await connection.execute(update.format(table), (last, names))
            corrected += names
    return corrected


async def partitions(context: EventStoreContext, connection: AsyncConnection[Any]) -> list[str | None]:
    """The tenants whose events have a sequence of their own, or only `None`, which stands for all events."""
    if not context.options.partition_events_by_tenant:
        return [None]
    return [*await registered_tenants(connection, context.options)]


async def wait_for_all(
    context: EventStoreContext,
    limit: timedelta,
    projections: Iterable[Versioned] | None = None,
    tenants: Collection[str] | None = None,
) -> None:
    """Wait until async projections, or only some of them, have applied the events that are stored now.

    With an event sequence for each tenant, that can be limited to the events of some.
    """
    projections = context.projections.asynchronous if projections is None else [*projections]
    if not projections:
        return
    wanted = None if tenants is None else {context.partition_of(tenant) for tenant in tenants}
    await context.prepare()  # The first time, this creates tables, so it is not a part of the wait.
    behind: dict[str, int] = {}
    targets: dict[str, int] = {}
    try:
        async with asyncio.timeout(limit.total_seconds()):
            async with context.connect() as connection:
                targets = {
                    name: last
                    for tenant in await partitions(context, connection)
                    if wanted is None or tenant in wanted
                    for last in [await last_event(context, connection, tenant)]
                    for projection in projections
                    for name in shard_names(projection, tenant)
                }
            while True:
                progress = {row.name: row.sequence for row in await read_progress(context)}
                behind = {
                    name: progress.get(name, 0) for name in sorted(targets) if progress.get(name, 0) < targets[name]
                }
                if not behind:
                    return
                await asyncio.sleep(_POLLING)
    except TimeoutError as error:
        if not behind:
            raise TimeoutError("the database did not say in time how far projections are") from error
        raise ProjectionsBehindError(max(targets[name] for name in behind), behind) from None


async def wait_for_position(
    context: EventStoreContext,
    position: EventPosition,
    names: Collection[str],
    limit: timedelta,
    states: Callable[[], Mapping[str, ShardState]],
) -> ProjectionWait:
    """Wait until these have seen the event at a position, or until that is not to be expected.

    What daemons in this process do is asked for every time.
    """
    started = time.monotonic()
    while True:
        progress = {row.name: row for row in await read_progress(context)}
        sequences = {name: progress[name].sequence if name in progress else None for name in names}
        elapsed = timedelta(seconds=time.monotonic() - started)
        behind = [name for name, sequence in sequences.items() if (sequence or 0) < position.sequence]
        known = states()
        outcome: WaitOutcome | None = None
        if not behind:
            outcome = WaitOutcome.REACHED
        elif any(known.get(name) is ShardState.REBUILDING for name in behind):
            outcome = WaitOutcome.REBUILDING
        elif any(_is_paused(known.get(name), progress.get(name)) for name in behind):
            outcome = WaitOutcome.PAUSED
        elif elapsed >= limit:
            outcome = WaitOutcome.TIMED_OUT
        if outcome is not None:
            return ProjectionWait(outcome=outcome, position=position, sequences=sequences, elapsed=elapsed)
        await asyncio.sleep(min(_POLLING, max((limit - elapsed).total_seconds(), 0)))


def _is_paused(state: ShardState | None, progress: ProjectionProgress | None) -> bool:
    """This process knows best about its own daemon. Of others, only what they noted is known."""
    if state is not None:
        return state is ShardState.PAUSED
    return progress is not None and progress.status == ShardState.PAUSED.value


async def note_state(
    context: EventStoreContext,
    connection: AsyncConnection[Any],
    name: str,
    state: ShardState,
    error: Exception | None = None,
) -> None:
    """Note what a daemon does with a projection, and why it does not go on.

    This never changes how far it has come. As in .NET, a row that does not exist yet is only created for a failure.
    """
    event = blamed_event(error) if error is not None else None
    values = {
        "name": name,
        "status": state.value,
        "reason": _describe(error) if error is not None else None,
        "category": _categorize(error) if error is not None else None,
        "sequence": event.sequence if event is not None else None,
        "type": event.type_name if event is not None else None,
        "tenant": event.tenant_id if event is not None else None,
    }
    table = context.table("mt_event_progression")
    if error is not None:
        create = sql.SQL("insert into {} (name, last_seq_id) values (%s, 0) on conflict do nothing").format(table)
        await connection.execute(create, (name,))
    query = sql.SQL(
        "update {} set heartbeat = clock_timestamp(), agent_status = %(status)s, pause_reason = %(reason)s,"
        " running_on_node = null, failure_category = %(category)s, failure_event_sequence = %(sequence)s,"
        " failure_event_type = %(type)s, failure_event_tenant_id = %(tenant)s where name = %(name)s"
    ).format(table)
    await connection.execute(query, values)


async def beat(context: EventStoreContext, connection: AsyncConnection[Any], names: Sequence[str]) -> None:
    """Note that these are still being looked after. Those that are just being updated need no such sign."""
    table = context.table("mt_event_progression")
    query = sql.SQL(
        "update {0} set heartbeat = clock_timestamp()"
        " where name in (select name from {0} where name = any(%s) for update skip locked)"
    ).format(table)
    await connection.execute(query, (list(names),))


def _describe(error: Exception) -> str:
    """All that is known about an error. PostgreSQL has no text with null characters."""
    return "".join(traceback.format_exception(error)).replace("\0", "")


def _categorize(error: Exception) -> str:
    """The name that .NET has for this kind of failure."""
    if isinstance(error, ParkedLimitReachedError):
        return "ParkedLimitReached"
    if isinstance(error, UnknownEventTypeError):
        return "UnknownEventType"
    if (event := blamed_event(error)) is None:
        return "Other"
    return "EventSerialization" if event.data is None and isinstance(error, SerializationError) else "ApplyEvent"


async def first_events_after(context: EventStoreContext, positions: Sequence[EventPosition]) -> list[datetime | None]:
    """When the first event after each position was appended, or `None` if there is none."""
    await context.prepare()
    query = sql.SQL(
        "select (select e.timestamp from {} e where e.seq_id > p.sequence and not e.is_archived"
        " and (p.tenant is null or e.tenant_id = p.tenant) order by e.seq_id limit 1)"
        " from unnest(%s::bigint[], %s::text[]) with ordinality as p(sequence, tenant, place) order by p.place"
    ).format(context.table("mt_events"))
    values = [each.sequence for each in positions], [each.tenant_id for each in positions]
    async with context.connect() as connection, connection.cursor(row_factory=scalar_row) as cursor:
        await cursor.execute(query, values)
        return await cursor.fetchall()


async def count_events(context: EventStoreContext, spans: Sequence[EventSpan]) -> list[int]:
    await context.prepare()
    query = sql.SQL(
        "select (select count(*) from {} e where e.seq_id > s.after and e.seq_id <= s.up_to and not e.is_archived"
        " and (s.tenant is null or e.tenant_id = s.tenant))"
        " from unnest(%s::bigint[], %s::bigint[], %s::text[]) with ordinality as s(after, up_to, tenant, place)"
        " order by s.place"
    ).format(context.table("mt_events"))
    values = [each.after for each in spans], [each.up_to for each in spans], [each.tenant_id for each in spans]
    async with context.connect() as connection, connection.cursor(row_factory=scalar_row) as cursor:
        await cursor.execute(query, values)
        return await cursor.fetchall()


async def read_floor(
    context: EventStoreContext, connection: AsyncConnection[Any], name: str, tenant: str | None = None
) -> int | None:
    """The event after which a projection starts, if someone stored that in the database."""
    if not await context.has_table(connection, _FLOORS):
        return None
    query = sql.SQL("select floor from {} where name = %s and tenant_id = %s").format(context.table(_FLOORS))
    async with connection.cursor(row_factory=scalar_row) as cursor:
        await cursor.execute(query, (name, tenant or ""))
        floor: int | None = await cursor.fetchone()
    return floor


async def pin_floor(
    context: EventStoreContext, connection: AsyncConnection[Any], name: str, floor: int, tenant: str | None = None
) -> int | None:
    """Store where a projection starts, unless that is known. Returns the result, which can be from another process."""
    query = sql.SQL("insert into {} (name, tenant_id, floor) values (%s, %s, %s) on conflict do nothing")
    await connection.execute(query.format(context.table(_FLOORS)), (name, tenant or "", floor))
    # Not in one statement, which would not see the floor of another process that was faster.
    return await read_floor(context, connection, name, tenant)


async def pin_mark(
    context: EventStoreContext, connection: AsyncConnection[Any], key: str, mark: int, tenant: str | None = None
) -> int:
    """Store a place in the event sequence under a name, unless there is one. Returns the one that is stored."""
    if not await context.has_table(connection, _MARKS):
        raise ConfigurationError(f"the event store has no table {_MARKS}; update it with a current version of .NET")
    table = context.table(_MARKS)
    query = sql.SQL("insert into {} (name, tenant_id, mark) values (%s, %s, %s) on conflict do nothing").format(table)
    await connection.execute(query, (key, tenant or "", mark))
    async with connection.cursor(row_factory=scalar_row) as cursor:
        find = sql.SQL("select mark from {} where name = %s and tenant_id = %s").format(table)
        await cursor.execute(find, (key, tenant or ""))
        return int(await cursor.fetchone() or 0)


async def read_mark(
    context: EventStoreContext, connection: AsyncConnection[Any], key: str, tenant: str | None = None
) -> int | None:
    """The place in the event sequence that is stored under a name."""
    if not await context.has_table(connection, _MARKS):
        return None
    query = sql.SQL("select mark from {} where name = %s and tenant_id = %s").format(context.table(_MARKS))
    async with connection.cursor(row_factory=scalar_row) as cursor:
        await cursor.execute(query, (key, tenant or ""))
        mark = await cursor.fetchone()
        return None if mark is None else int(mark)


async def write_mark(
    context: EventStoreContext, connection: AsyncConnection[Any], key: str, mark: int, tenant: str | None = None
) -> None:
    """Store a place in the event sequence under a name, in the place of any other."""
    await pin_mark(context, connection, key, mark, tenant)
    query = sql.SQL("update {} set mark = %s where name = %s and tenant_id = %s").format(context.table(_MARKS))
    await connection.execute(query, (mark, key, tenant or ""))


async def write_floor(
    context: EventStoreContext,
    connection: AsyncConnection[Any],
    name: str,
    floor: int | None,
    tenant: str | None = None,
) -> None:
    if not await context.has_table(connection, _FLOORS):
        raise ConfigurationError(f"the event store has no table {_FLOORS}; update it with a current version of .NET")
    table = context.table(_FLOORS)
    if floor is None:
        forget = sql.SQL("delete from {} where name = %s and tenant_id = %s").format(table)
        await connection.execute(forget, (name, tenant or ""))
        return
    query = sql.SQL(
        "insert into {} (name, tenant_id, floor) values (%s, %s, %s) on conflict (name, tenant_id)"
        " do update set floor = excluded.floor, last_updated = transaction_timestamp()"
    )
    await connection.execute(query.format(table), (name, tenant or "", floor))


async def last_issued(context: EventStoreContext, connection: AsyncConnection[Any], tenant: str | None = None) -> int:
    """The last number that the event sequence has given out, even if the event was never saved."""
    sequence = context.table("mt_events_sequence") if tenant is None else await context.sequence_of(connection, tenant)
    query = sql.SQL("select case when is_called then last_value else 0 end from {}")
    async with connection.cursor(row_factory=scalar_row) as cursor:
        await cursor.execute(query.format(sequence))
        return int(await cursor.fetchone() or 0)


async def last_event(context: EventStoreContext, connection: AsyncConnection[Any], tenant: str | None = None) -> int:
    """The number of the last event in the store, or of a tenant."""
    query = sql.SQL("select coalesce(max(seq_id), 0) from {}").format(context.table("mt_events"))
    if tenant is not None:
        query += sql.SQL(" where tenant_id = %(tenant)s")
    async with connection.cursor(row_factory=scalar_row) as cursor:
        await cursor.execute(query, {"tenant": tenant})
        return int(await cursor.fetchone() or 0)
