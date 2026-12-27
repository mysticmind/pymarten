"""What every session of a store shares about events."""

import asyncio
import inspect
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.rows import DictRow
from pydantic import BaseModel

from pymarten.connection import Connect
from pymarten.errors import ConfigurationError, MartenError, SerializationError
from pymarten.events.model import Event, StreamState, label
from pymarten.events.projections import ProjectionRegistry
from pymarten.events.registry import EventRegistry
from pymarten.options import StoreOptions, TenancyStyle
from pymarten.schema.creation import table_exists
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
    _tables: set[str] = field(default_factory=set)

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

    async def has_table(self, connection: AsyncConnection[Any], name: str) -> bool:
        """Whether the schema has a table that early versions of Marten 10 did not create."""
        if name not in self._tables:
            if not await table_exists(connection, self.options.schema, name):
                return False
            self._tables.add(name)
        return True

    async def read_event(self, row: DictRow) -> Event[Any]:
        """An event from its row, which must also have the data as text in a column called ``json``."""
        try:
            data = await self._read_data(row)
        except MartenError as error:
            error.add_note(f"while reading {label(self.describe_event(row, None))}")
            raise
        return self.describe_event(row, data)

    async def _read_data(self, row: DictRow) -> BaseModel:
        if row["bdata"] is not None:
            raise ConfigurationError(f"event {row['seq_id']} has a binary payload, which is not supported yet")
        upcaster = self.registry.upcaster_for(row["type"])
        if upcaster is None:
            return self.serializer.loads(self.registry.type_for(row["type"]), row["json"])
        old: Any = json.loads(row["json"], parse_float=Decimal)
        if upcaster.source is not None:
            old = self.serializer.loads(upcaster.source, row["json"])
        try:
            data = upcaster.transform(old)
            if inspect.isawaitable(data):
                data = await data
        except Exception as error:
            raise SerializationError(f"the upcast to {upcaster.target.__name__} failed: {error!r}") from error
        if not isinstance(data, upcaster.target):
            raise SerializationError(f"the upcast to {upcaster.target.__name__} returned {data!r}")
        return data

    def describe_event(self, row: DictRow, data: BaseModel | None) -> Event[Any]:
        """An event from its row, with data that was read elsewhere, or could not be read."""
        return Event(
            id=row["id"],
            sequence=row["seq_id"],
            version=row["version"],
            stream_id=row["stream_id"],
            type_name=row["type"],
            data=data,
            timestamp=row["timestamp"],
            tenant_id=row["tenant_id"],
            correlation_id=row["correlation_id"],
            causation_id=row["causation_id"],
            user_name=row["user_name"],
            headers=row["headers"],
            is_archived=row["is_archived"],
            is_skipped=bool(row["is_skipped"]),
        )

    def describe_stream(self, row: DictRow) -> StreamState:
        """A summary of a stream from its row."""
        return StreamState(
            id=row["id"],
            version=row["version"],
            aggregate_type=row["type"],
            last_timestamp=row["timestamp"],
            created=row["created"],
            is_archived=row["is_archived"],
            tenant_id=row["tenant_id"],
            compacted_version=row["compacted_version"],
        )
