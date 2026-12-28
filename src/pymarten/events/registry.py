"""The event types a store knows, and their stored names."""

from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from types import UnionType
from typing import Any, TypeAliasType, overload

from pydantic import BaseModel

from pymarten.errors import ConfigurationError, UnknownEventTypeError
from pymarten.events.binary import EventBinarySerializer, is_binary
from pymarten.events.model import Archived, SyntheticEvent
from pymarten.events.signatures import members_of_union
from pymarten.events.tags import Tag, TagRegistry
from pymarten.naming import event_alias


@dataclass(frozen=True, slots=True)
class Upcaster:
    """How to read events of an old type as another one."""

    source: type[BaseModel] | None
    """The class of the old events, unless the function takes their JSON."""
    target: type[BaseModel]
    transform: Callable[[Any], BaseModel | Awaitable[BaseModel]]


type EventNames = Callable[[type[BaseModel]], str]


class EventRegistry:
    def __init__(self, name_of: EventNames = event_alias) -> None:
        self._name_of = name_of
        self._upcasters: dict[str, Upcaster] = {}
        self._masking_rules: list[tuple[type, Callable[[Any], BaseModel | None]]] = []
        self.default_binary_serializer: EventBinarySerializer | None = None
        """Writes the events whose class has the decorator `binary_event`."""
        self._binary_serializers: dict[type[BaseModel], EventBinarySerializer] = {}
        self._by_alias: dict[str, type[BaseModel]] = {}
        self._by_type: dict[type[BaseModel], str] = {}
        self.tags = TagRegistry()
        self.cached_for_writing: set[type[BaseModel]] = set()
        self.register_as(event_alias(Archived), Archived)

    def register_tag(
        self,
        tag_type: type[Tag],
        suffix: str | None = None,
        *,
        aggregate: type[BaseModel] | None = None,
        stream_identity: bool = False,
        primary: bool = False,
    ) -> None:
        """Let events have tags of this type, a `RootModel` of a `UUID`, `str`, `int`, `Int64` or `date`::

            store.events.register_tag(StudentId, "student")

        The `suffix` is that of the table, ``mt_event_tag_student``. By default, it is the name of the class. .NET
        applications that append to the same store must register the same types with the same suffixes.

        A boundary appends an event to the stream that has a tag of this type as its id if the type is a
        `stream_identity`, or if it has an `aggregate`, which is what new streams are started for. If an event has
        several tags with a `stream_identity`, only one of their types may be the `primary` one, and that counts.
        """
        self.tags.register(tag_type, suffix, aggregate=aggregate, stream_identity=stream_identity, primary=primary)

    def tag_with[E](self, event_type: type[E], rule: Callable[[E], Tag | Iterable[Tag] | None]) -> None:
        """Give each event of this type, or derived from it, the tags that a function returns for it::

            store.events.tag_with(InvoiceEvent, lambda event: InvoiceId(event.invoice))

        It can return one tag, several, or `None`. An event that already has a tag of the same type keeps that one.
        Use `BaseModel` for a function that knows about all events.
        """
        self.tags.add_rule(event_type, rule)

    def cache_for_writing(self, *aggregate_types: type[BaseModel]) -> None:
        """Remember aggregates of these types in this process, for the next time they are fetched for writing::

            store.events.cache_for_writing(Order)

        This makes it faster to append to the same streams again and again. The version of the stream and newer events
        still come from the database, so conflicts are found as without this. An inline snapshot is only used from
        memory if it is that of the current version. Do not use this for snapshots that something else than its
        projection changes.

        `StoreOptions.aggregate_write_cache` says how many are kept.
        """
        self.cached_for_writing.update(aggregate_types)

    @property
    def types(self) -> list[type[BaseModel]]:
        return list(self._by_type)

    @property
    def has_own_types(self) -> bool:
        """Whether there are other events than those that every store has."""
        return self._by_type.keys() > {Archived}

    def register(self, *types: type[BaseModel] | UnionType | TypeAliasType) -> None:
        """Register event types under the names Marten would give them. For a union, these are all types in it::

        type AccountEvent = AccountOpened | AccountClosed

        store.events.register(AccountEvent)
        """
        for event_type in [member for given in types for member in members_of_union(given)]:
            if not (isinstance(event_type, type) and issubclass(event_type, BaseModel)):
                raise ConfigurationError(f"{event_type!r} is not an event type, which is a Pydantic model")
            self.register_as(self._name_of(event_type), event_type)

    def register_as(self, alias: str, event_type: type[BaseModel]) -> None:
        """Register an event type under the name it has in a .NET store."""
        if issubclass(event_type, SyntheticEvent):
            raise ConfigurationError(f"{event_type.__name__} only exists within a composite projection")
        if alias in self._upcasters and self._upcasters[alias].source is not event_type:
            raise ConfigurationError(
                f"stored events of type {alias!r} are the old form of {self._upcasters[alias].target.__name__}, so"
                f" {event_type.__name__} needs another name; register it with register_as()"
            )
        if self._by_alias.get(alias, event_type) is not event_type:
            raise ConfigurationError(f"event type {alias!r} is already registered as {self._by_alias[alias].__name__}")
        if self._by_type.get(event_type, alias) != alias:
            raise ConfigurationError(f"{event_type.__name__} is already registered as {self._by_type[event_type]!r}")
        self._by_alias[alias] = event_type
        self._by_type[event_type] = alias

    @overload
    def upcast[Old: BaseModel, New: BaseModel](
        self,
        old: type[Old],
        new: type[New],
        transform: Callable[[Old], New | Awaitable[New]],
        *,
        alias: str | None = None,
    ) -> None: ...
    @overload
    def upcast[New: BaseModel](
        self, old: str, new: type[New], transform: Callable[[dict[str, Any]], New | Awaitable[New]]
    ) -> None: ...
    def upcast(
        self,
        old: type[BaseModel] | str,
        new: type[BaseModel],
        transform: Callable[[Any], Any],
        *,
        alias: str | None = None,
    ) -> None:
        """Read stored events of an old type as a new one::

            store.events.upcast(CartOpened, CartStarted, lambda old: CartStarted(id=old.id, status="open"))

        The old events stay as they are, and nothing else sees them any more. If their class is gone, give the name that
        they are stored under instead. The function then receives their JSON::

            store.events.upcast("cart_opened", CartStarted, lambda old: CartStarted(id=old["Id"], status="open"))

        The function can be async, but it is called for every event that is read, so it should be fast. If both
        classes have the same name, store the new one under another: ``register_as("cart_opened_v2", CartOpened)``.
        The `alias` is the name that the old events are stored under, if that is not the usual one for their class.
        """
        source = None if isinstance(old, str) else old
        name = old if isinstance(old, str) else alias or self._by_type.get(old) or event_alias(old)
        if name in self._upcasters:
            raise ConfigurationError(f"there is already an upcast for event type {name!r}")
        if self._by_alias.get(name, source) is not source:
            raise ConfigurationError(
                f"event type {name!r} is already registered as {self._by_alias[name].__name__}; use register_as() to"
                " give that another name"
            )
        self._upcasters[name] = Upcaster(source, new, transform)
        self.register_missing([new])

    def upcaster_for(self, alias: str) -> Upcaster | None:
        return self._upcasters.get(alias)

    def use_binary_serializer(self, event_type: type[BaseModel], serializer: EventBinarySerializer) -> None:
        """Store events of one type in a binary format, which can be smaller and faster than JSON.

        Events that were stored as JSON before can still be read. Queries cannot look into binary data.
        """
        self._binary_serializers[event_type] = serializer
        self.register_missing([event_type])

    def binary_serializer_for(self, event_type: type[BaseModel]) -> EventBinarySerializer | None:
        """What writes events of this type, or `None` if they are stored as JSON."""
        serializer = self._binary_serializers.get(event_type)
        if serializer is None and is_binary(event_type):
            serializer = self.default_binary_serializer
            if serializer is None:
                raise ConfigurationError(
                    f"{event_type.__name__} is a binary event, but there is nothing to write it with; set"
                    " store.events.default_binary_serializer or call store.events.use_binary_serializer()"
                )
        return serializer

    def add_masking_rule[E: BaseModel](self, event_type: type[E], rule: Callable[[E], E | None]) -> None:
        """Say how to remove protected information from events of this type, or derived from it::

            def forget_name(event: AccountOpened) -> None:
                event.name = "****"

            store.events.add_masking_rule(AccountOpened, forget_name)

        The rule can change the event, or return another one. Rules only apply when you call
        `DocumentStore.apply_event_data_masking`. All that fit an event then do.
        """
        self._masking_rules.append((event_type, rule))

    def mask(self, data: BaseModel) -> BaseModel | None:
        """The data without what must be hidden, or `None` if there is no rule for it."""
        rules = [rule for event_type, rule in self._masking_rules if isinstance(data, event_type)]
        if not rules:
            return None
        for rule in rules:
            data = rule(data) or data
        return data

    def register_missing(self, types: Iterable[type[BaseModel]]) -> None:
        """Register the event types an aggregate uses, unless their names are taken."""
        for event_type in types:
            if issubclass(event_type, SyntheticEvent):
                continue
            alias = self._name_of(event_type)
            if event_type not in self._by_type and alias not in self._by_alias and alias not in self._upcasters:
                self.register(event_type)

    def alias_for(self, event_type: type[BaseModel]) -> str:
        """The stored name of an event type, registering it on first use as Marten does."""
        if event_type not in self._by_type:
            self.register(event_type)
        return self._by_type[event_type]

    def aliases_of(self, types: tuple[type, ...]) -> list[str]:
        """The stored names of all event types that are read as one that derives from any of these."""
        known = self._by_alias | {alias: upcaster.target for alias, upcaster in self._upcasters.items()}
        return [alias for alias, event_type in known.items() if issubclass(event_type, types)]

    def type_for(self, alias: str) -> type[BaseModel]:
        try:
            return self._by_alias[alias]
        except KeyError:
            raise UnknownEventTypeError(alias) from None
