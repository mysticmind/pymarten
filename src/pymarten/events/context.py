"""What every session of a store shares."""

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection, sql

from pymarten.events.registry import EventRegistry
from pymarten.options import StoreOptions, TenancyStyle
from pymarten.schema.validation import EventSchema
from pymarten.serialization import JsonSerializer

type Connect = Callable[[], AbstractAsyncContextManager[AsyncConnection[Any]]]


@dataclass(frozen=True, slots=True)
class EventStoreContext:
    options: StoreOptions
    schema: EventSchema
    registry: EventRegistry
    serializer: JsonSerializer
    connect: Connect

    @property
    def conjoined(self) -> bool:
        return self.options.tenancy is TenancyStyle.CONJOINED

    def table(self, name: str) -> sql.Identifier:
        return sql.Identifier(self.options.schema, name)
