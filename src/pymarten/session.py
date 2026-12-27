"""Sessions: the unit of work."""

from pymarten.events.context import EventStoreContext
from pymarten.events.operations import EventStore, QueryEventStore
from pymarten.events.tombstones import TombstoneWriter


class QuerySession:
    """Reads for one tenant."""

    def __init__(self, context: EventStoreContext, tenant_id: str) -> None:
        self._events = QueryEventStore(context, tenant_id)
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
        self._context = context
        self._tombstones = tombstones
        self._events = EventStore(context, tenant_id)
        self._tenant_id = tenant_id

    @property
    def tenant_id(self) -> str:
        return self._tenant_id

    @property
    def events(self) -> EventStore:
        return self._events

    async def save_changes(self) -> None:
        """Write every pending change in one transaction. If it fails, nothing is written and the changes stay."""
        drawn: list[int] = []
        try:
            async with self._context.connect() as connection, connection.transaction():
                await self._events.flush(connection, drawn)
        except BaseException:  # A cancelled save leaves gaps too.
            self._tombstones.enqueue(drawn, self._tenant_id)
            raise
        self._events.clear()

    def eject_all_pending_changes(self) -> None:
        """Forget every change that has not been saved."""
        self._events.clear()
