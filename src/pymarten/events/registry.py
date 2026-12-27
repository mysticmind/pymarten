"""The event types a store knows, and their stored names."""

from collections.abc import Iterable

from pydantic import BaseModel

from pymarten.errors import ConfigurationError, UnknownEventTypeError
from pymarten.events.model import Archived, SyntheticEvent
from pymarten.naming import type_alias


class EventRegistry:
    def __init__(self) -> None:
        self._by_alias: dict[str, type[BaseModel]] = {}
        self._by_type: dict[type[BaseModel], str] = {}
        self.register(Archived)

    @property
    def has_own_types(self) -> bool:
        """Whether there are other events than those that every store has."""
        return self._by_type.keys() > {Archived}

    def register(self, *types: type[BaseModel]) -> None:
        """Register event types under the names Marten would give them."""
        for event_type in types:
            self.register_as(type_alias(event_type.__name__), event_type)

    def register_as(self, alias: str, event_type: type[BaseModel]) -> None:
        """Register an event type under the name it has in a .NET store."""
        if issubclass(event_type, SyntheticEvent):
            raise ConfigurationError(f"{event_type.__name__} only exists within a composite projection")
        if self._by_alias.get(alias, event_type) is not event_type:
            raise ConfigurationError(f"event type {alias!r} is already registered as {self._by_alias[alias].__name__}")
        if self._by_type.get(event_type, alias) != alias:
            raise ConfigurationError(f"{event_type.__name__} is already registered as {self._by_type[event_type]!r}")
        self._by_alias[alias] = event_type
        self._by_type[event_type] = alias

    def register_missing(self, types: Iterable[type[BaseModel]]) -> None:
        """Register the event types an aggregate uses, unless their names are taken."""
        for event_type in types:
            if issubclass(event_type, SyntheticEvent):
                continue
            if event_type not in self._by_type and type_alias(event_type.__name__) not in self._by_alias:
                self.register(event_type)

    def alias_for(self, event_type: type[BaseModel]) -> str:
        """The stored name of an event type, registering it on first use as Marten does."""
        if event_type not in self._by_type:
            self.register(event_type)
        return self._by_type[event_type]

    def aliases_of(self, types: tuple[type, ...]) -> list[str]:
        """The stored names of all registered event types that derive from any of these."""
        return [alias for alias, event_type in self._by_alias.items() if issubclass(event_type, types)]

    def type_for(self, alias: str) -> type[BaseModel]:
        try:
            return self._by_alias[alias]
        except KeyError:
            raise UnknownEventTypeError(alias) from None
