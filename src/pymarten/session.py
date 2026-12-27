"""Sessions: the unit of work."""

import asyncio

import psycopg

from pymarten.connection import SessionConnection
from pymarten.events.context import EventStoreContext
from pymarten.events.operations import EventStore, QueryEventStore
from pymarten.events.tombstones import TombstoneWriter
from pymarten.metadata import SessionMetadata

_RETRY_DELAYS = (0.05, 0.1, 0.2)

# The same errors as .NET: Postgres itself reported them, so the save is known to be undone, and trying again can help.
# Broken connections are not here, because the save may have succeeded. Neither are serialization failures, because the
# changes were based on data that is no longer true.
_RETRYABLE = frozenset(
    {
        "40000",  # transaction_rollback
        "40P01",  # deadlock_detected
        "53000",  # insufficient_resources
        "53100",  # disk_full
        "53200",  # out_of_memory
        "53300",  # too_many_connections
        "53400",  # configuration_limit_exceeded
        "55000",  # object_not_in_prerequisite_state
        "55006",  # object_in_use
        "55P03",  # lock_not_available
        "57P03",  # cannot_connect_now
        "58000",  # system_error
        "58030",  # io_error
    }
)


class QuerySession:
    """Reads for one tenant."""

    def __init__(self, context: EventStoreContext, tenant_id: str) -> None:
        self._events = QueryEventStore(context, SessionConnection(context.connect), tenant_id)
        self._tenant_id = tenant_id

    @property
    def tenant_id(self) -> str:
        return self._tenant_id

    @property
    def events(self) -> QueryEventStore:
        return self._events


class DocumentSession:
    """Reads for one tenant, and collects changes until `save_changes`."""

    def __init__(self, context: EventStoreContext, tombstones: TombstoneWriter, tenant_id: str) -> None:
        self._connection = SessionConnection(context.connect)
        self._tombstones = tombstones
        self._tenant_id = tenant_id
        self.metadata = SessionMetadata()
        """Recorded with every change this session saves."""
        self._events = EventStore(context, self._connection, tenant_id, self.metadata)

    @property
    def tenant_id(self) -> str:
        return self._tenant_id

    @property
    def events(self) -> EventStore:
        return self._events

    async def save_changes(self) -> None:
        """Write every pending change in one transaction. If it fails, nothing is written and the changes stay."""
        # A transaction that is already open cannot be repeated.
        for delay in () if self._connection.in_transaction else _RETRY_DELAYS:
            try:
                await self._save_once()
            except psycopg.Error as error:
                if error.sqlstate not in _RETRYABLE:
                    raise
                await asyncio.sleep(delay)
            else:
                return
        await self._save_once()

    async def _save_once(self) -> None:
        drawn: list[int] = []
        try:
            await self._connection.begin()
            async with self._connection() as connection:
                await self._events.flush(connection, drawn)
            await self._connection.commit()
        except BaseException:  # A cancelled save leaves gaps too.
            await self._connection.rollback()
            self._tombstones.enqueue(drawn, self._tenant_id)
            raise
        self._events.clear()

    def eject_all_pending_changes(self) -> None:
        """Forget every change that has not been saved."""
        self._events.clear()

    async def close(self) -> None:
        """Release what the session holds, such as locks on streams."""
        await self._connection.rollback()
