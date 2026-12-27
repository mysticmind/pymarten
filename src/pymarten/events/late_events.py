"""Finds events that turn up where the high water mark has already passed.

A daemon goes past sequence numbers that are missing once no transaction can fill them, or if it was told not to wait
any longer. It notes what was missing, in rows that it shares with .NET. This follows ``LateEventRecovery`` in Marten.
"""

import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.rows import class_row, dict_row

from pymarten.events.context import EventStoreContext
from pymarten.telemetry import note_late_event

logger = logging.getLogger(__name__)

_SKIPS, _LATE = "mt_high_water_skips", "mt_high_water_late_events"

# The gaps are pairs of numbers, and each is looked up by itself. `offset 0` keeps Postgres from joining them with all
# events at once.
_RECORD = """
with s as materialized (
    select s.tenant_id, s.starting_sequence, s.ending_sequence, s.reason, s.gaps[i.n] as low, s.gaps[i.n + 1] as high
    from {skips} s cross join lateral generate_series(1, cardinality(s.gaps) - 1, 2) as i (n)
    where s.closed_at is null and cardinality(s.gaps) >= 2
)
insert into {late} (seq_id, tenant_id, stream_id, event_type, skip_starting_sequence, skip_ending_sequence, skip_reason)
select e.seq_id, e.tenant_id, e.stream_id::varchar, e.type, s.starting_sequence, s.ending_sequence, s.reason
from s join lateral (
    select e.seq_id, e.tenant_id, e.stream_id, e.type from {events} e
    where e.seq_id >= s.low and e.seq_id <= s.high and (s.tenant_id = '' or e.tenant_id = s.tenant_id) offset 0
) e on true
where exists (select 1 from {skips} where closed_at is null and cardinality(gaps) >= 2 limit 1)
on conflict do nothing
returning seq_id, tenant_id, stream_id, event_type, skip_starting_sequence as low, skip_ending_sequence as high,
          skip_reason as reason
"""

_CLOSE = """
update {skips} set closed_at = transaction_timestamp()
where closed_at is null
  and (gaps is null or cardinality(gaps) < 2 or timestamp < transaction_timestamp() - %(window)s::interval)
"""

_OWED = """
select seq_id as sequence, tenant_id, stream_id, event_type,
       coalesce(repaired_projections, '{{}}')::text[] as repaired
from {late} where not coalesce(repaired_projections, '{{}}') @> %(names)s::varchar[]
order by seq_id limit 500
"""

_REPAIRED = """
update {late} set repaired_projections = array_append(coalesce(repaired_projections, '{{}}'), %(name)s::varchar)
where seq_id = any(%(sequences)s) and tenant_id = %(tenant)s
  and not (%(name)s = any(coalesce(repaired_projections, '{{}}')))
"""

# Those that would be found again are kept, so that they are not reported twice.
_PURGE_LATE = """
delete from {late} l
where l.detected_at < transaction_timestamp() - %(retention)s::interval
  and coalesce(l.repaired_projections, '{{}}') @> %(names)s::varchar[]
  and not exists (select from {skips} s where s.closed_at is null and l.seq_id > s.starting_sequence
                  and l.seq_id <= s.ending_sequence and s.tenant_id in ('', l.tenant_id))
"""

# Without detection, nothing ever closes a skip.
_PURGE_SKIPS = """
delete from {skips} where case when %(detects)s then closed_at else coalesce(closed_at, timestamp) end
                          < transaction_timestamp() - %(retention)s::interval
"""

_COVERING = """
select s.starting_sequence, s.ending_sequence, array_agg(distinct d.seq order by d.seq) as sequences
from {skips} s
cross join lateral generate_series(1, coalesce(cardinality(s.gaps), 0) - 1, 2) as i (n)
join unnest(%(sequences)s::bigint[]) as d (seq) on d.seq >= s.gaps[i.n] and d.seq <= s.gaps[i.n + 1]
where s.closed_at is null and s.tenant_id in ('', %(tenant)s)
group by s.starting_sequence, s.ending_sequence order by s.ending_sequence limit 1
"""


@dataclass(frozen=True, slots=True, kw_only=True)
class OwedRepair:
    """A late event that some projections of this store may still lack."""

    sequence: int
    tenant_id: str
    stream_id: str
    event_type: str
    repaired: list[str]


@dataclass(frozen=True, slots=True)
class OpenSkip:
    """A range that the mark has skipped, and in which late events are still looked for."""

    starting_sequence: int
    ending_sequence: int
    sequences: list[int]
    """The events in question that were missing."""


class LateEventLog:
    """Works with the rows that daemons share."""

    def __init__(self, context: EventStoreContext) -> None:
        self._context = context
        self._names = {
            "skips": context.table(_SKIPS),
            "late": context.table(_LATE),
            "events": context.table("mt_events"),
        }

    async def exists(self, connection: AsyncConnection[Any]) -> bool:
        """Whether there are such rows. .NET leaves them out without advanced async tracking."""
        return await self._context.has_table(connection, _LATE)

    async def find(self, connection: AsyncConnection[Any], window: timedelta) -> None:
        """Note and report events that have turned up, and stop looking where that has been done long enough."""
        async with connection.transaction(), connection.cursor(row_factory=dict_row) as cursor:
            # Postgres would take longer to compile this than to run it.
            await cursor.execute("set local jit = off")
            await cursor.execute(self._query(_RECORD))
            found = await cursor.fetchall()
            await cursor.execute(self._query(_CLOSE), {"window": window})
        for late in found:
            reason = late["reason"] or "Unknown"
            note_late_event(late["event_type"], late["tenant_id"], reason)
            proven = reason == "Proven"
            logger.log(
                logging.ERROR if proven else logging.WARNING,
                "Event %s (%s) of stream %s and tenant %s was committed after daemons had gone from %s to %s without"
                " it (%s).%s Async projections of single streams will take it in. Others lack it until they are"
                " rebuilt",
                *(late[name] for name in ("seq_id", "event_type", "stream_id", "tenant_id", "low", "high")),
                reason,
                " No transaction seemed left that could do this, so this is a bug." if proven else "",
            )

    async def owed(self, connection: AsyncConnection[Any], names: Sequence[str]) -> list[OwedRepair]:
        """The late events that at least one of these projections has not taken in."""
        async with connection.cursor(row_factory=class_row(OwedRepair)) as cursor:
            await cursor.execute(self._query(_OWED), {"names": list(names)})
            return await cursor.fetchall()

    async def note_repaired(
        self, connection: AsyncConnection[Any], name: str, tenant: str, sequences: Iterable[int]
    ) -> None:
        values = {"name": name, "tenant": tenant, "sequences": list(sequences)}
        await connection.execute(self._query(_REPAIRED), values)

    async def purge(
        self, connection: AsyncConnection[Any], names: Sequence[str], retention: timedelta, *, detects: bool
    ) -> None:
        """Forget what is old and settled."""
        values = {"names": list(names), "retention": retention, "detects": detects}
        async with connection.transaction():
            # Late events first, as they can depend on the skips.
            for query in (_PURGE_LATE, _PURGE_SKIPS):
                await connection.execute(self._query(query), values)

    async def open_skip_of(
        self, connection: AsyncConnection[Any], sequences: Sequence[int], tenant: str
    ) -> OpenSkip | None:
        """A skip that could be the reason why projections have not seen one of these events."""
        async with connection.cursor(row_factory=class_row(OpenSkip)) as cursor:
            await cursor.execute(self._query(_COVERING), {"sequences": list(sequences), "tenant": tenant})
            return await cursor.fetchone()

    def _query(self, query: str) -> sql.Composed:
        return sql.SQL(query).format(**self._names)
