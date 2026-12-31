"""What every session of a store shares about events."""

import asyncio
import inspect
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from functools import cached_property
from types import NoneType
from typing import TYPE_CHECKING, Any
from uuid import UUID

from psycopg import AsyncConnection, sql
from psycopg.rows import DictRow
from pydantic import BaseModel

from pymarten.connection import Connect
from pymarten.errors import (
    NO_PARTITION,
    ConfigurationError,
    MartenError,
    SchemaMismatchError,
    SerializationError,
    UnknownTenantError,
)
from pymarten.events.model import Event, NewEvent, StreamState, SyntheticEvent, blame, label
from pymarten.events.projections import ProjectionRegistry
from pymarten.events.registry import EventRegistry
from pymarten.events.tags import Tag, TagTypes, tag_fields, text_of
from pymarten.naming import aggregate_alias
from pymarten.options import StoreOptions, TagStorage, TenancyStyle
from pymarten.schema.creation import table_exists
from pymarten.schema.partitions import tenant_sequence
from pymarten.schema.tags import HSTORE_PARAMETER
from pymarten.schema.tenants import registered_tenants
from pymarten.schema.validation import EventSchema, unknown_tags
from pymarten.serialization import JsonSerializer

if TYPE_CHECKING:
    from pymarten.events.definition_tracking import DefinitionTracker
    from pymarten.events.tag_storage import Selection


def find_tag_types(options: StoreOptions, registry: EventRegistry, projections: ProjectionRegistry) -> TagTypes:
    """The tag types that a store should have."""
    discovered: list[tuple[type[Tag], type[BaseModel] | None]] = []
    if options.auto_discover_tag_types:
        discovered += projections.typed_ids
        discovered += [(tag_type, None) for kind in registry.types for tag_type in tag_fields(kind).values()]
    found = registry.tags.all(discovered)
    for needed, name in projections.grouping_tags.items():
        if needed not in found:
            raise ConfigurationError(
                f"{name} groups events by {needed.__name__}, which is not a registered tag type; call"
                f" store.events.register_tag({needed.__name__}) first"
            )
        found.require(needed)
    for tag_type in found:
        if tag_type.stream_identity and not tag_type.names_stream(options.stream_identity):
            raise ConfigurationError(
                f"{tag_type.python_type.__name__} cannot identify streams, because this store has"
                f" {options.stream_identity.name} stream ids"
            )
    return found


_UNCHANGEABLE = frozenset({str, int, float, bool, NoneType, UUID, Decimal, datetime, date, time, timedelta, bytes})


def _is_flat(data: BaseModel) -> bool:
    """Whether a model has nothing but values that cannot change, so that a simple copy shares nothing with it."""
    return (
        not data.__pydantic_extra__
        and not data.__pydantic_private__
        and _UNCHANGEABLE.issuperset(map(type, data.__dict__.values()))
    )


@dataclass
class EventStoreContext:
    options: StoreOptions
    registry: EventRegistry
    projections: ProjectionRegistry
    serializer: JsonSerializer
    connect: Connect
    open_schema: Callable[[], Awaitable[EventSchema]]
    """Finds the event store, or creates it if the options allow."""
    session_tenant: Callable[[str | None], str]
    """The tenant of a session that was asked for with this one. Refuses those of other databases."""
    found: EventSchema | None = None
    name: str = ""
    """Tells the database and schema from those of other stores that use the same cache."""
    database: str | None = None
    """Which one this is, if the store has several."""
    uri: str = ""
    """The database and schema in traces and metrics."""
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    _tables: set[str] = field(default_factory=set)
    append_queries: dict[tuple[str, ...], bytes] = field(default_factory=dict, init=False)
    """The statement that appends events, by the parameters it has."""
    tag_queries: dict[str, bytes] = field(default_factory=dict, init=False)
    """Statements for the versions of tags, by their text before the names of this store were filled in."""
    tag_selections: dict[Selection, bytes] = field(default_factory=dict, init=False)
    """Queries for events by tags, by all that their text depends on."""
    _tag_types: tuple[object, TagTypes] | None = None

    @cached_property
    def definitions(self) -> DefinitionTracker:
        from pymarten.events.definition_tracking import DefinitionTracker

        return DefinitionTracker(self)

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
    def tag_types(self) -> TagTypes:
        """Those that the store has. One that was only discovered does not count if the database lacks it."""
        state = (len(self.registry.types), self.registry.tags.size, len(self.projections.typed_ids), id(self.found))
        if self._tag_types is None or self._tag_types[0] != state:
            types = find_tag_types(self.options, self.registry, self.projections)
            if self.found is not None:
                types = self._stored(types, self.found.tag_parameters)
            self._tag_types = state, types
        return self._tag_types[1]

    def _stored(self, types: TagTypes, parameters: frozenset[str]) -> TagTypes:
        hstore = self.options.tag_storage is TagStorage.HSTORE
        stored = [tag for tag in types if (HSTORE_PARAMETER if hstore else tag.parameter) in parameters]
        if missing := [tag for tag in types if tag not in stored and not tag.discovered]:
            names = ", ".join(tag.python_type.__name__ for tag in missing)
            raise SchemaMismatchError(
                f"the event store has no place for tags of type {names}; register tag types before the store is first"
                " used, and create what they need, or let PyMarten do so with"
                " StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)"
            )
        return TagTypes(stored)

    def check_can_append(self) -> None:
        """Refuse to append events without tags that others of this store expect."""
        if problem := unknown_tags(self.schema.tag_parameters, self.tag_types, self.options):
            raise SchemaMismatchError(problem)

    @property
    def conjoined(self) -> bool:
        return self.options.tenancy is TenancyStyle.CONJOINED

    def _stream(self) -> sql.Composable:
        """Finds the stream `s` of an event `e`."""
        return sql.SQL("from {} s where s.id = e.stream_id and s.is_archived = e.is_archived{}").format(
            self.table("mt_streams"), sql.SQL(" and s.tenant_id = e.tenant_id" if self.conjoined else "")
        )

    @property
    def type_of_stream(self) -> sql.Composable:
        """An expression for the aggregate type of the stream of an event `e`."""
        return sql.SQL("(select s.type {})").format(self._stream())

    def only_streams_of(self, stream_type: type[BaseModel] | None) -> tuple[sql.Composable, dict[str, str]]:
        """A condition for a query of events `e`, with its parameter, or nothing if streams of all types will do."""
        if stream_type is None:
            return sql.SQL(""), {}
        condition = sql.SQL(" and exists (select {} and s.type = %(stream_type)s)").format(self._stream())
        return condition, {"stream_type": aggregate_alias(stream_type)}

    def partition_of(self, tenant: str) -> str | None:
        """The tenant, if its events have their own sequence, and projections their own progress for it."""
        return tenant if self.options.partition_events_by_tenant else None

    def table(self, name: str) -> sql.Identifier:
        return sql.Identifier(self.options.schema_of_events, name)

    async def sequence_of(self, connection: AsyncConnection[Any], tenant: str) -> sql.Identifier:
        """The sequence that numbers the events of a tenant."""
        if not self.options.partition_events_by_tenant:
            return self.table("mt_events_sequence")
        suffix = (await registered_tenants(connection, self.options)).get(tenant)
        if suffix is None:
            raise UnknownTenantError(tenant, NO_PARTITION)
        return self.table(tenant_sequence(suffix))

    async def has_table(self, connection: AsyncConnection[Any], name: str) -> bool:
        """Whether the schema has a table that early versions of Marten 10 did not create."""
        if name not in self._tables:
            if not await table_exists(connection, self.options.schema_of_events, name):
                return False
            self._tables.add(name)
        return True

    async def read_event(self, row: DictRow) -> Event[Any]:
        """An event from its row, which must also have the data as text in a column called ``json``."""
        try:
            data = await self._read_data(row)
        except MartenError as error:
            event = self.describe_event(row, None)
            blame(error, event, f"reading {label(event)}")
            raise
        return self.describe_event(row, data)

    def complete(self, event: NewEvent[Any]) -> NewEvent[Any]:
        """The event with its time and all of its tags."""
        new = self.registry.tags.complete(event, self.tag_types)
        if new.timestamp is None:
            new = replace(new, timestamp=self.options.clock())
        if self.options.tag_storage is TagStorage.HSTORE:
            for kind in {type(tag) for tag in new.tags}:
                if len({text_of(tag) for tag in new.tags if type(tag) is kind}) > 1:
                    raise ConfigurationError(
                        f"{type(new.data).__name__} has several tags of type {kind.__name__}, which"
                        " TagStorage.HSTORE cannot store"
                    )
        return new

    def write_data(self, data: BaseModel) -> tuple[str, bytes | None]:
        """What to store for the data of an event: as JSON, and as bytes if it is binary."""
        serializer = self.registry.binary_serializer_for(type(data))
        if serializer is None:
            return self.serializer.dumps(data), None
        try:
            return "{}", serializer.serialize(data)
        except Exception as error:
            raise SerializationError(f"cannot write a {type(data).__name__} as bytes: {error!r}") from error

    def as_stored(self, event: Event[Any], *, was_read: bool = False) -> Event[Any]:
        """The event as it will be read back. A copy, so that projections can keep and change parts of it.

        If it `was_read` from the database just now, only what can change needs to be read again.
        """
        if isinstance(event.data, SyntheticEvent):
            return replace(event, data=event.data.model_copy(deep=True))
        if was_read and _is_flat(event.data):
            return replace(event, data=event.data.model_copy())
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
            return self._load(self.registry.type_for(row["type"], row["mt_dotnet_type"]), row["json"], row["bdata"])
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
            headers=json.loads(headers) if isinstance(headers := row["headers"], str) else headers,
            is_archived=row["is_archived"],
            is_skipped=bool(row["is_skipped"]),
            aggregate_type=row.get("stream_type"),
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
