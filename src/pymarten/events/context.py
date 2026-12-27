"""What every session of a store shares about events."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from psycopg import sql
from psycopg.rows import DictRow

from pymarten.connection import Connect
from pymarten.errors import ConfigurationError
from pymarten.events.model import Event
from pymarten.events.projections import ProjectionRegistry
from pymarten.events.registry import EventRegistry
from pymarten.options import StoreOptions, TenancyStyle
from pymarten.schema.validation import EventSchema
from pymarten.serialization import JsonSerializer


@dataclass(slots=True)
class EventStoreContext:
    options: StoreOptions
    registry: EventRegistry
    projections: ProjectionRegistry
    serializer: JsonSerializer
    connect: Connect
    open_schema: Callable[[], Awaitable[EventSchema]]
    """Finds the event store, or creates it if the options allow."""
    found: EventSchema | None = None
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def prepare(self) -> None:
        """Make sure there is an event store. A store that only holds documents need not have one."""
        if self.found is None:
            async with self._lock:
                self.found = self.found or await self.open_schema()

    @property
    def schema(self) -> EventSchema:
        if self.found is None:
            raise ConfigurationError("the event store was not prepared")
        return self.found

    @property
    def conjoined(self) -> bool:
        return self.options.tenancy is TenancyStyle.CONJOINED

    def table(self, name: str) -> sql.Identifier:
        return sql.Identifier(self.options.schema, name)

    def read_event(self, row: DictRow) -> Event[Any]:
        """An event from its row, which must also have the data as text in a column called ``json``."""
        if row["bdata"] is not None:
            raise ConfigurationError(f"event {row['seq_id']} has a binary payload, which is not supported yet")
        event_type = self.registry.type_for(row["type"])
        return Event(
            id=row["id"],
            sequence=row["seq_id"],
            version=row["version"],
            stream_id=row["stream_id"],
            type_name=row["type"],
            data=self.serializer.loads(event_type, row["json"]),
            timestamp=row["timestamp"],
            tenant_id=row["tenant_id"],
            correlation_id=row["correlation_id"],
            causation_id=row["causation_id"],
            user_name=row["user_name"],
            headers=row["headers"],
            is_archived=row["is_archived"],
        )
