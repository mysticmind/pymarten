"""Fills the gaps that failed saves leave in the event sequence.

Postgres does not take back a sequence number when a transaction rolls back. The .NET async daemon reads events in
sequence order and stops at a gap, in case an event is still on its way. So, like .NET, PyMarten writes a "tombstone"
event for every number a failed save drew.
"""

import asyncio
import logging
from collections.abc import Sequence
from uuid import uuid7

from psycopg import sql

from pymarten.errors import StreamId
from pymarten.events.context import EventStoreContext
from pymarten.options import StreamIdentity

logger = logging.getLogger(__name__)

_STREAM_KEY = "mt_tombstone"
_DOTNET_TYPE = "JasperFx.Events.Tombstone, JasperFx.Events"
_RETRY_DELAYS = (0.05, 0.1, 0.25)


class TombstoneWriter:
    """Writes tombstones in the background, so that a failed save raises its error at once."""

    def __init__(self, context: EventStoreContext) -> None:
        self._context = context
        # Like .NET, one tombstone stream per process where ids are Guids.
        self._stream_id: StreamId = uuid7() if context.options.stream_identity is StreamIdentity.GUID else _STREAM_KEY
        self._pending: set[asyncio.Task[None]] = set()

    def enqueue(self, sequences: Sequence[int], tenant_id: str) -> None:
        """Start writing a tombstone for each sequence number. Call it once the failed transaction has ended."""
        if not sequences:
            return
        task = asyncio.create_task(self._write_with_retries(tuple(sequences), tenant_id))
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)

    async def drain(self) -> None:
        """Wait for the tombstones that are still being written."""
        while self._pending:
            await asyncio.wait(self._pending)

    async def _write_with_retries(self, sequences: tuple[int, ...], tenant_id: str) -> None:
        for delay in (*_RETRY_DELAYS, None):
            try:
                await self._write(sequences, tenant_id)
            except Exception:
                if delay is None:
                    logger.exception("Could not write tombstones for event sequence numbers %s", sequences)
                    return
                await asyncio.sleep(delay)
            else:
                return

    async def _write(self, sequences: tuple[int, ...], tenant_id: str) -> None:
        values = {
            "stream": self._stream_id,
            "tenant": tenant_id,
            "ids": [uuid7() for _ in sequences],
            "sequences": list(sequences),
            "dotnet_type": _DOTNET_TYPE,
        }
        add_stream = sql.SQL(
            "insert into {} (id, tenant_id, version, is_archived) values (%(stream)s, %(tenant)s, 0, false)"
            " on conflict do nothing"
        ).format(self._context.table("mt_streams"))
        # The version is the sequence number, which keeps it unique in the stream. A number is only taken already if the
        # connection broke during a commit that in fact succeeded, and then there is no gap to fill.
        add_events = sql.SQL(
            """
            insert into {} (seq_id, id, stream_id, version, data, type, timestamp, tenant_id, mt_dotnet_type)
            select seq, id, %(stream)s, seq, '{{}}', 'tombstone', '-infinity', %(tenant)s, %(dotnet_type)s
            from unnest(%(sequences)s::bigint[], %(ids)s::uuid[]) as drawn (seq, id)
            on conflict (seq_id) do nothing
            """
        ).format(self._context.table("mt_events"))
        async with self._context.connect() as connection, connection.transaction():
            await connection.execute(add_stream, values)
            await connection.execute(add_events, values)
