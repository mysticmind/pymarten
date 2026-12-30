"""Replaces the events of a stream by a snapshot of its aggregate."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection, AsyncCursor, sql
from pydantic import BaseModel

from pymarten.errors import CompactingTooEarlyError, OpenSkipError, StreamId
from pymarten.events.context import EventStoreContext
from pymarten.events.late_events import LateEventLog
from pymarten.events.model import Event
from pymarten.events.projections import AggregateSource
from pymarten.events.shards import name_of_shard, range_of


@dataclass(frozen=True, slots=True)
class Compaction:
    """What goes away once the last event has become the snapshot."""

    stream_id: StreamId
    version: int
    sequences: list[int]


async def write_compaction(
    cursor: AsyncCursor[Any], context: EventStoreContext, tenant: str, compaction: Compaction
) -> None:
    own = sql.SQL(" and tenant_id = %(tenant)s" if context.conjoined else "")
    values = {
        "sequences": compaction.sequences,
        "stream": compaction.stream_id,
        "version": compaction.version,
        "tenant": tenant,
    }
    delete = sql.SQL("delete from {} where seq_id = any(%(sequences)s){}")
    await cursor.execute(delete.format(context.table("mt_events"), own), values)
    record = sql.SQL(
        "update {} set compacted_version = greatest(compacted_version, %(version)s) where id = %(stream)s"
        " and not is_archived{}"
    )
    await cursor.execute(record.format(context.table("mt_streams"), own), values)


async def check_progress(
    context: EventStoreContext,
    connection: AsyncConnection[Any],
    aggregate_type: type[BaseModel],
    events: Sequence[Event[Any]],
) -> None:
    """Refuse to delete events that an async projection or subscription still has to see."""
    last = events[-1]
    if context.options.late_events is not None:
        sequences = [event.sequence for event in events]
        skip = await LateEventLog(context).open_skip_of(connection, sequences, last.tenant_id)
        if skip is not None:
            raise OpenSkipError(last.stream_id, skip.sequences, skip.starting_sequence, skip.ending_sequence)
    names = [
        name_of_shard(projection, context.partition_of(last.tenant_id), range_of(projection, last.stream_id))
        for projection in context.projections.asynchronous
        # This one can start from the snapshot.
        if not (
            isinstance(projection, AggregateSource)
            and projection.grouping is None
            and projection.aggregate_type is aggregate_type
        )
    ]
    if not names:
        return
    query = sql.SQL("select name, last_seq_id from {} where name = any(%s)")
    cursor = await connection.execute(query.format(context.table("mt_event_progression")), (names,))
    progress = dict(await cursor.fetchall())
    behind = {name: progress.get(name) or 0 for name in names if (progress.get(name) or 0) < last.sequence}
    if behind:
        raise CompactingTooEarlyError(last.stream_id, last.sequence, behind)
