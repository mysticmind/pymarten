"""What every session of a store shares about events."""

import asyncio
import inspect
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.rows import DictRow
from pydantic import BaseModel

from pymarten.connection import Connect
from pymarten.errors import ConfigurationError, MartenError, SerializationError
from pymarten.events.model import Event, StreamState, SyntheticEvent, label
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

    def write_data(self, data: BaseModel) -> tuple[str, bytes | None]:
        """What to store for the data of an event: as JSON, and as bytes if it is binary."""
        serializer = self.registry.binary_serializer_for(type(data))
        if serializer is None:
            return self.serializer.dumps(data), None
        try:
            return "{}", serializer.serialize(data)
        except Exception as error:
            raise SerializationError(f"cannot write a {type(data).__name__} as bytes: {error!r}") from error

    def as_stored(self, event: Event[Any]) -> Event[Any]:
        """The event as it will be read back. A copy, so that projections can keep and change parts of it."""
        if isinstance(event.data, SyntheticEvent):
            return replace(event, data=event.data.model_copy(deep=True))
        return replace(event, data=self._load(type(event.data), *self.write_data(event.data)))

    def _load(self, event_type: type[BaseModel], text: str, binary: bytes | None) -> BaseModel:
        if binary is None:
            return self.serializer.loads(event_type, text)
        serializer = self.registry.binary_serializer_for(event_type)
        if serializer is None:
            raise ConfigurationError(
                f"the event is binary, but nothing can read that as {event_type.__name__}; call"
                " store.events.use_binary_serializer()"
            )
        try:
            data = serializer.deserialize(event_type, binary)
        except Exception as error:
            raise SerializationError(f"the binary data is no {event_type.__name__}: {error!r}") from error
        if not isinstance(data, event_type):
            raise SerializationError(f"the binary serializer returned {data!r} for a {event_type.__name__}")
        return data

    async def _read_data(self, row: DictRow) -> BaseModel:
        upcaster = self.registry.upcaster_for(row["type"])
        if upcaster is None:
            return self._load(self.registry.type_for(row["type"]), row["json"], row["bdata"])
        old: Any
        if upcaster.source is not None:
            old = self._load(upcaster.source, row["json"], row["bdata"])
        elif row["bdata"] is not None:
            raise ConfigurationError(
                f"{row['type']!r} is stored as bytes, so its upcast needs the class of the old event"
            )
        else:
            old = json.loads(row["json"], parse_float=Decimal)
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
