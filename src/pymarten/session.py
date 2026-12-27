"""Sessions: the unit of work."""

from pymarten.events.operations import EventStore, EventStoreContext, QueryEventStore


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

    def __init__(self, context: EventStoreContext, tenant_id: str) -> None:
        self._context = context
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
        async with self._context.connect() as connection, connection.transaction():
            await self._events.flush(connection)
        self._events.clear()

    def eject_all_pending_changes(self) -> None:
        """Forget every change that has not been saved."""
        self._events.clear()
