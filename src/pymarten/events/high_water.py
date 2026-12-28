"""The high water mark: the sequence number up to which every event is known, so that the daemon can apply it.

With partitions for tenants, each tenant has a sequence and a mark of its own.

Sequence numbers are drawn before their events are committed. A number that is missing can therefore still turn up, and
an event that the daemon has already gone past would be lost. So the mark waits at a gap, until no transaction is left
that could fill it. This follows ``HighWaterDetector`` in Marten, and shares its rows in the database.
"""

import logging
from collections import deque
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row, scalar_row

from pymarten.events.context import EventStoreContext
from pymarten.schema.creation import table_exists
from pymarten.schema.tenants import TENANTS_TABLE, tenant_registry
from pymarten.telemetry import high_water_span, note_high_water

logger = logging.getLogger(__name__)

HIGH_WATER_MARK = "HighWaterMark"
FENCE = "HighWaterAllocationFence"
"""The row with what the detector knows of transactions in flight. It is not the progress of anything."""
_STUCK = "HighWaterStuckGap"
INTERNAL = [FENCE, _STUCK]
"""What the search for missing events notes among the progress of projections."""
_STEP = 10_000

# The time is that of the start of the statement, so it is never later than the reading of the sequence. The fence is
# the last time at which no number after the mark was drawn. An older one, or one for a lower mark, is just as true.
_READING = """
select coalesce(mark.last_seq_id, 0) as mark, transaction_timestamp() as now, fence.last_updated as fence,
       (select case when is_called then last_value else last_value - 1 end from {sequence}) as allocated
from (select 1) as one
left join {progression} as mark on mark.name = %(mark_name)s
left join {progression} as fence on fence.name = %(fence_name)s and fence.last_seq_id <= coalesce(mark.last_seq_id, 0)
"""

# The same for all tenants at once. Tenants that share a partition share its sequence, and the numbers of one are gaps
# for the others, so they are looked at together. Imported events may have numbers that the sequence never gave out.
_TENANT_READINGS = """
with tenants as (
    select partition_value as tenant, coalesce(partition_suffix, partition_value) as suffix from {registry}
)
select t.tenant, coalesce(mark.last_seq_id, 0) as mark, transaction_timestamp() as now, null::timestamptz as fence,
       greatest(coalesce(e.last, 0), coalesce(pg_sequence_last_value(to_regclass(
           format('%%I.%%I', %(schema)s::text, 'mt_events_sequence_' || t.suffix))), 0)) as allocated,
       (select array_agg(other.tenant) from tenants other where lower(other.suffix) = lower(t.suffix)) as sharing
from tenants t
left join {progression} as mark on mark.name = %(mark_name)s || ':' || t.tenant
left join lateral (select max(seq_id) as last from {events} where tenant_id = t.tenant) as e on true
where %(tenants)s::text[] is null or t.tenant = any(%(tenants)s)
order by t.tenant
"""

_TOUCH_TENANTS = """
update {progression} set last_updated = transaction_timestamp()
where name in (select %(mark_name)s || ':' || tenant from unnest(%(tenants)s::text[]) as tenant)
"""

# The last event before the first gap. Those before it have consecutive numbers.
_CONTIGUOUS = """
select coalesce(max(seq_id), %(mark)s)
from (select seq_id, dense_rank() over (order by seq_id) as position
      from {events} where seq_id > %(mark)s{own} order by seq_id limit %(step)s) as following
where seq_id = %(mark)s + position
"""

# Other daemons may have moved the mark further already.
_ADVANCE = """
insert into {progression} as p (name, last_seq_id, last_updated)
select %(mark_name)s, %(mark)s, transaction_timestamp(){held}
on conflict (name) do update set last_seq_id = greatest(p.last_seq_id, excluded.last_seq_id),
                                 last_updated = excluded.last_updated
returning last_seq_id
"""

_TOUCH = "update {progression} set last_updated = transaction_timestamp() where name = %(mark_name)s"

_REMEMBER_FENCE = """
insert into {progression} as p (name, last_seq_id, last_updated)
select %(fence_name)s, allocated.high, transaction_timestamp()
from (select case when is_called then last_value else last_value - 1 end as high from {sequence}) as allocated
where allocated.high <= %(mark)s
on conflict (name) do update set last_seq_id = excluded.last_seq_id, last_updated = excluded.last_updated
where excluded.last_updated > p.last_updated
"""

_SKIP = "select {skip}(%(mark_name)s, %(target)s, %(mark)s)"

# What was missing when it was skipped, so that .NET can notice if it turns up after all.
_EXPLAIN_SKIP = """
update {skips} set reason = %(reason)s, gaps = (
    select coalesce(array_agg(bound.number order by gap.low, bound.place), '{{}}'::bigint[])
    from (select previous + 1 as low, seq_id - 1 as high
          from (select seq_id, coalesce(lag(seq_id) over (order by seq_id), %(mark)s::bigint) as previous
                from (select seq_id from {events} where seq_id > %(mark)s and seq_id <= %(target)s{own}
                      union all select %(target)s::bigint + 1) as present) as pairs
          where seq_id - previous > 1) as gap
    cross join lateral (values (gap.low, 0), (gap.high, 1)) as bound (number, place))
where ending_sequence = %(target)s and tenant_id = %(tenant)s and starting_sequence = %(mark)s and gaps is null
"""

_RECORD_SKIP = """
insert into {skips} (ending_sequence, tenant_id, starting_sequence) values (%(target)s, %(tenant)s, %(mark)s)
on conflict (ending_sequence, tenant_id) do nothing
"""

# Since when the mark has not moved, whatever daemon has noticed it.
_REMEMBER_STUCK = """
insert into {progression} as p (name, last_seq_id, last_updated)
values (%(stuck_name)s, %(mark)s, transaction_timestamp())
on conflict (name) do update set
    last_updated = case when p.last_seq_id = excluded.last_seq_id then p.last_updated else excluded.last_updated end,
    last_seq_id = excluded.last_seq_id
returning transaction_timestamp() - p.last_updated > %(limit)s::interval
"""

_OBSERVE = "select clock_timestamp() as since, pg_snapshot_xmax(pg_current_snapshot())::text::bigint as xmax"

# How many transactions could still fill a gap that was first seen at a certain time. They hold a lock on the events,
# they began before that time, or their id is older. The last one finds transactions of other roles, whose start
# Postgres hides. Prepared transactions have no session, and may have got their id after the gap was seen. Nothing tells
# when they began, so all of them count.
# Two kinds of sessions are left out: those that did nothing since before the gap existed, and those that hold a lock
# for a daemon and have written nothing.
_CANDIDATES = """
with activity as (
    select pid, backend_xid, state, state_change, xact_start, backend_type from pg_stat_activity
    where datname = current_database() and pid <> pg_backend_pid()
),
excluded as (
    select pid, backend_xid from activity
    where state in ('idle in transaction', 'idle in transaction (aborted)') and state_change < %(fence)s::timestamptz
    union
    select a.pid, a.backend_xid from activity a join pg_locks l using (pid)
    where l.locktype = 'advisory' and l.granted and l.objsubid = 1 and a.backend_xid is null
      and l.database = (select oid from pg_database where datname = current_database())
      and ((l.classid::bigint << 32) | l.objid::bigint) = any(%(lock_ids)s::bigint[])
),
local_transactions as (
    select l.transactionid::text::bigint as xid from activity join pg_locks l using (pid)
    where l.locktype = 'transactionid' and l.granted and l.mode = 'ExclusiveLock'
      and pid not in (select pid from excluded)
)
select (
    select count(*) from activity
    where xact_start <= %(since)s and pid not in (select pid from excluded)
      and (backend_type = 'client backend' or exists (
          select from pg_locks l where l.pid = activity.pid and l.locktype = 'relation' and l.granted
             and l.mode = 'RowExclusiveLock' and l.relation = %(events)s::regclass))
) + (
    select count(*) from pg_snapshot_xip(pg_current_snapshot()) as running (xid)
    where running.xid::text::bigint < %(xmax)s
      and mod(running.xid::text::bigint, 4294967296) in (select xid from local_transactions)
) + (
    select count(*) from pg_prepared_xacts where database = current_database()
)
"""


# Only what is committed counts: a number after it can still belong to an event that is being saved.
_PREVIEW = """
select coalesce((select last_seq_id from {progression} where name = %(mark_name)s), 0) as mark, max(seq_id) as ceiling,
       count(*) filter (where seq_id > coalesce(
           (select last_seq_id from {progression} where name = %(mark_name)s), 0)) as present
from {events} where true{own}
"""

# A tenant that is removed meanwhile must not get a mark again. Removing locks this row first too.
_HELD = " from {registry} where partition_value = %(tenant)s for key share"

_HOLD = "select 1{held}"

_LOCK_MARK = "select last_seq_id from {progression} where name = %(mark_name)s for update"


@dataclass(frozen=True, slots=True)
class HighWaterPreview:
    """What `DocumentStore.advance_high_water_mark_to_latest` would do."""

    mark: int
    """The event up to which daemons know every event, or 0."""
    ceiling: int
    """The last event in the store, or 0."""
    missing: int
    """How many sequence numbers between these belong to no event, at least not yet."""
    tenant_id: str | None = None
    """Whose mark this is, if each tenant has one."""

    @property
    def would_advance(self) -> bool:
        return self.ceiling > self.mark


class AdvanceOutcome(Enum):
    ADVANCED = auto()
    ALREADY_THERE = auto()
    REFUSED = auto()
    """The mark was not the expected one."""


@dataclass(frozen=True, slots=True)
class HighWaterAdvance:
    outcome: AdvanceOutcome
    previous: int
    mark: int
    """Where it is now."""
    skipped: int
    """How many sequence numbers it has passed that belong to no event."""
    tenant_id: str | None = None
    """Whose mark this is, if each tenant has one."""


@dataclass(frozen=True, slots=True)
class _Gap:
    """A gap that the mark waits for."""

    mark: int
    since: datetime
    xmax: int
    ceiling: int
    """The highest number drawn when the gap was found. Later ones belong to transactions we know nothing about."""


class HighWaterDetector:
    """Moves the mark forward. Any number of daemons can do so at once, because each only relies on what it saw."""

    def __init__(
        self,
        context: EventStoreContext,
        stale_after: timedelta,
        lock_ids: list[int],
        skip_live_after: timedelta | None = None,
        *,
        tenant: str | None = None,
        sharing: Sequence[str] = (),
    ) -> None:
        """The mark of a tenant, if there is one for each. `sharing` are all tenants with the same sequence."""
        self._tenant = tenant
        self._stale_after = stale_after
        self._skip_live_after = skip_live_after
        self._database = context.uri
        self._gap: _Gap | None = None
        self._readings: deque[tuple[datetime, int]] = deque(maxlen=128)
        self._events = f"{context.options.schema_of_events}.mt_events"
        self._values: dict[str, Any] = {
            "mark_name": HIGH_WATER_MARK if tenant is None else f"{HIGH_WATER_MARK}:{tenant}",
            "tenant": tenant or "",
            "sharing": list(sharing) or [tenant],
            "fence_name": FENCE,
            "stuck_name": _STUCK,
            "lock_ids": lock_ids,
            "events": self._events,
            "step": _STEP,
        }
        self._names = {
            "progression": context.table("mt_event_progression"),
            "events": context.table("mt_events"),
            "sequence": context.table("mt_events_sequence"),
            "skips": context.table("mt_high_water_skips"),
            "skip": context.table("mt_mark_progression_with_skip"),
            "own": sql.SQL("" if tenant is None else " and tenant_id = any(%(sharing)s)"),
            "held": sql.SQL(""),
        }
        if tenant is not None:
            [schema] = tenant_registry(context.options)
            self._names["held"] = sql.SQL(_HELD).format(registry=sql.Identifier(schema, TENANTS_TABLE))

    async def detect(self, connection: AsyncConnection[Any]) -> int:
        """Move the mark as far as is safe, and return it. The connection must commit each statement by itself."""
        with high_water_span(self._database):
            return await self._detect(connection)

    async def _detect(self, connection: AsyncConnection[Any]) -> int:
        [reading] = await self._fetch(connection, _READING)
        return await self.go_on(connection, reading)

    async def go_on(self, connection: AsyncConnection[Any], reading: Mapping[str, Any]) -> int:
        """Move the mark, given where it is and which numbers have been drawn."""
        mark, allocated = reading["mark"], reading["allocated"]
        self._readings.append((reading["now"], allocated))
        if allocated <= mark:
            self._gap = None
            if mark and self._tenant is None:
                await self._execute(connection, _TOUCH)
                await self._execute(connection, _REMEMBER_FENCE, mark=mark)
            note_high_water("CaughtUp", allocated, mark)
            return int(mark)

        reached = mark
        while (following := await self._scalar(connection, _CONTIGUOUS, mark=reached)) > reached:
            reached = following
        if reached > mark:
            self._gap = None
            advanced = await self._scalar(connection, _ADVANCE, mark=reached)
            if not advanced:
                return 0  # The tenant has just been removed.
            note_high_water("CaughtUp" if advanced >= allocated else "Changed", allocated, advanced)
            return advanced

        if self._gap is None or self._gap.mark != mark:
            # After the reading, so that every transaction that drew one of its numbers began before this time.
            [seen] = await self._fetch(connection, _OBSERVE)
            self._gap = _Gap(mark, seen["since"], seen["xmax"], allocated)
        elif reading["now"] - self._gap.since >= self._stale_after:
            reached = await self._try_to_skip(connection, self._gap, reading["fence"])
            if reached > mark:
                note_high_water("Changed", allocated, reached, skipped_from=mark)
                return reached
        note_high_water("Stale", allocated, mark)
        return int(mark)

    async def preview(self, connection: AsyncConnection[Any]) -> HighWaterPreview:
        [row] = await self._fetch(connection, _PREVIEW)
        ceiling = row["ceiling"] or 0
        missing = max(ceiling - row["mark"] - row["present"], 0)
        return HighWaterPreview(row["mark"], ceiling, missing, self._tenant)

    async def jump(self, connection: AsyncConnection[Any], expected: int | None) -> HighWaterAdvance:
        """Move the mark to the last event, whatever may still be missing before it."""
        self._gap = None
        async with connection.transaction():
            await self._fetch(connection, _HOLD)
            await self._fetch(connection, _LOCK_MARK)
            seen = await self.preview(connection)
            if expected is not None and expected != seen.mark:
                return HighWaterAdvance(AdvanceOutcome.REFUSED, seen.mark, seen.mark, 0, self._tenant)
            if not seen.would_advance:
                return HighWaterAdvance(AdvanceOutcome.ALREADY_THERE, seen.mark, seen.mark, 0, self._tenant)
            mark = await self._scalar(connection, _ADVANCE, mark=seen.ceiling)
            if seen.missing:
                await self._execute(connection, _RECORD_SKIP, mark=seen.mark, target=seen.ceiling)
                await self._execute(connection, _EXPLAIN_SKIP, mark=seen.mark, target=seen.ceiling, reason="Manual")
            return HighWaterAdvance(AdvanceOutcome.ADVANCED, seen.mark, mark, seen.missing, self._tenant)

    async def advance(self, connection: AsyncConnection[Any], to: int) -> None:
        """Move the mark at least this far, in the transaction of the caller."""
        await self._scalar(connection, _ADVANCE, mark=to)

    async def _try_to_skip(self, connection: AsyncConnection[Any], gap: _Gap, stored_fence: datetime | None) -> int:
        fences = [moment for moment, allocated in self._readings if allocated <= gap.mark]
        fence = max([*fences, *([stored_fence] if stored_fence else [])], default=None)
        candidates = await self._scalar(connection, _CANDIDATES, since=gap.since, xmax=gap.xmax, fence=fence)
        reason = "Proven"
        if candidates and self._skip_live_after is not None:
            too_long = await self._is_stuck(connection, gap, self._skip_live_after)
            reason = "LiveTransaction" if too_long else reason
        if candidates and reason == "Proven":
            logger.warning(
                "The daemon waits for a gap after event %s%s, which %s open transactions could still fill, since %s",
                gap.mark,
                self._whose,
                candidates,
                gap.since,
            )
            return gap.mark
        # Every number that was drawn by then has now been committed, or never will be, if this is proven.
        logger.warning(
            "The daemon skips a gap after event %s%s, up to %s at most (%s)", gap.mark, self._whose, gap.ceiling, reason
        )
        async with connection.transaction():
            if self._tenant is None:
                mark = await self._scalar(connection, _SKIP, mark=gap.mark, target=gap.ceiling)
            else:
                mark = await self._scalar(connection, _ADVANCE, mark=gap.ceiling)
                if not mark:
                    return 0  # The tenant has just been removed.
                await self._execute(connection, _RECORD_SKIP, mark=gap.mark, target=gap.ceiling)
            await self._execute(connection, _EXPLAIN_SKIP, mark=gap.mark, target=gap.ceiling, reason=reason)
        self._gap = None
        return mark

    async def _is_stuck(self, connection: AsyncConnection[Any], gap: _Gap, limit: timedelta) -> bool:
        if self._tenant is None:
            return bool(await self._scalar(connection, _REMEMBER_STUCK, mark=gap.mark, limit=limit))
        # As in .NET, only this process remembers since when a tenant waits.
        return self._readings[-1][0] - gap.since > limit

    @property
    def _whose(self) -> str:
        return "" if self._tenant is None else f" of tenant {self._tenant}"

    def _query(self, query: str) -> sql.Composed:
        return sql.SQL(query).format(**self._names)

    async def _fetch(self, connection: AsyncConnection[Any], query: str) -> list[dict[str, Any]]:
        async with connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(self._query(query), self._values)
            return await cursor.fetchall()

    async def _scalar(self, connection: AsyncConnection[Any], query: str, **values: object) -> int:
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(self._query(query), {**self._values, **values})
            return int(await cursor.fetchone() or 0)

    async def _execute(self, connection: AsyncConnection[Any], query: str, **values: object) -> None:
        await connection.execute(self._query(query), {**self._values, **values})


class TenantMarks:
    """Moves the marks of all tenants forward, if each has its own."""

    def __init__(
        self,
        context: EventStoreContext,
        stale_after: timedelta,
        lock_ids: list[int],
        skip_live_after: timedelta | None = None,
    ) -> None:
        self._context = context
        self._settings = stale_after, lock_ids, skip_live_after
        self._detectors: dict[str, tuple[frozenset[str], HighWaterDetector]] = {}

    async def detect(self, connection: AsyncConnection[Any], tenants: Collection[str] | None = None) -> dict[str, int]:
        """Move the marks of these tenants, or of all that are registered, and return them.

        Tenants without partitions are left out. The connection must commit each statement by itself.
        """
        marks: dict[str, int] = {}
        settled = []
        with high_water_span(self._context.uri):
            for reading in await self._read(connection, tenants):
                tenant, sharing = reading["tenant"], frozenset(reading["sharing"])
                known = self._detectors.get(tenant)
                if known is None or known[0] != sharing:
                    known = self._detectors[tenant] = sharing, self.detector(tenant, sharing)
                marks[tenant] = await known[1].go_on(connection, reading)
                if reading["mark"] and reading["allocated"] <= reading["mark"]:
                    settled.append(tenant)
            if settled:
                values = {"mark_name": HIGH_WATER_MARK, "tenants": settled}
                await connection.execute(self._query(_TOUCH_TENANTS), values)
        if tenants is None:
            self._detectors = {tenant: self._detectors[tenant] for tenant in marks}
        return marks

    def detector(self, tenant: str, sharing: Collection[str] = ()) -> HighWaterDetector:
        stale_after, lock_ids, skip_live_after = self._settings
        return HighWaterDetector(
            self._context, stale_after, lock_ids, skip_live_after, tenant=tenant, sharing=sorted(sharing)
        )

    async def _read(self, connection: AsyncConnection[Any], tenants: Collection[str] | None) -> list[dict[str, Any]]:
        for schema in tenant_registry(self._context.options):
            if not await table_exists(connection, schema, TENANTS_TABLE):
                return []
        values = {
            "mark_name": HIGH_WATER_MARK,
            "schema": self._context.options.schema_of_events,
            "tenants": None if tenants is None else list(tenants),
        }
        async with connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(self._query(_TENANT_READINGS), values)
            return await cursor.fetchall()

    def _query(self, query: str) -> sql.Composed:
        [schema] = tenant_registry(self._context.options)
        return sql.SQL(query).format(
            registry=sql.Identifier(schema, TENANTS_TABLE),
            progression=self._context.table("mt_event_progression"),
            events=self._context.table("mt_events"),
        )
