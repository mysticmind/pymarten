"""What every session of a store shares about events."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

from psycopg import sql

from pymarten.connection import Connect
from pymarten.errors import ConfigurationError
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
