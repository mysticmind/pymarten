"""Natural keys: names from the business, such as an order number, that identify a stream as its id does::

    class OrderNumber(RootModel[str]): ...

    class Order(BaseModel):
        id: UUID
        number: Annotated[OrderNumber, NaturalKey()]

        @natural_key_source
        @classmethod
        def create(cls, event: Event[OrderPlaced]) -> Order:
            return cls(id=event.stream_id, number=event.data.number)

        @natural_key_source
        @applies
        def on_renumbered(self, event: OrderRenumbered) -> None:
            self.number = event.number

    order = await session.events.fetch_latest(Order, OrderNumber("2026-0001"))

A table maps the keys to streams. It is updated in the transaction that appends the events, before any projection has
run, so a key must follow from an event alone.
"""

import inspect
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

from pydantic import BaseModel

from pymarten.documents.mapping import markers, plain, unwrap, value_type_of
from pymarten.errors import ConfigurationError
from pymarten.events.aggregation import Aggregator, is_applier
from pymarten.events.model import Event
from pymarten.events.signatures import signature_of
from pymarten.naming import MAX_IDENTIFIER

_SOURCE = "__pymarten_natural_key_source__"


@dataclass(frozen=True, slots=True)
class NaturalKey:
    """Marks the field of an aggregate that identifies its stream: ``number: Annotated[OrderNumber, NaturalKey()]``.

    This is an `int`, `Int64` or `str`, or a `RootModel` of one. Methods marked with `natural_key_source` set it. It can
    be `None`, and it can change. No two streams of an aggregate type can have the same key.
    """


@dataclass(frozen=True, slots=True)
class MappedNaturalKey:
    """Marks a field with the natural key of another aggregate that is built from the same stream::

        class OrderSummary(BaseModel):
            id: UUID
            number: Annotated[OrderNumber, MappedNaturalKey(Order)]

    That aggregate must be registered first. An aggregate can have several of these, each of a different type.
    """

    owner: type
    """The aggregate that has the `NaturalKey`, or the class of its projection."""


def natural_key_source[F: Callable[..., Any]](method: F) -> F:
    """Mark a method that shows which natural key an event gives to its stream.

    On `create` or an `@applies` method, the key is the field of its type that the event has. If there is not exactly
    one, or if the key has no type of its own, the method is called with an empty aggregate to find out. Then it can
    only use the event. If it leaves the key empty, the stream keeps the one it has.

    For anything else, write a static method that returns the key. If that returns `None`, the stream loses its key::

        @natural_key_source
        @staticmethod
        def number_from(event: OrderRenumbered) -> OrderNumber | None:
            return event.new_number

    A projection class can have these methods too, and there the last one is an ordinary method.
    """
    setattr(method, _SOURCE, True)
    return method


@dataclass(frozen=True, slots=True)
class _KeyType:
    wrapper: type | None
    """The `RootModel`, unless the key is a plain value."""
    base: type
    big: bool

    @property
    def outer(self) -> type:
        return self.wrapper or self.base

    def fits(self, annotation: Any) -> bool:  # noqa: ANN401
        """Whether an annotation stands for this type, possibly with `None`."""
        if self.wrapper is not None:
            return value_type_of(annotation) is self.wrapper
        return value_type_of(annotation) is None and unwrap(annotation)[0] is self.base


@dataclass(frozen=True, slots=True)
class _Source:
    find: Callable[[Event[Any]], object]
    explicit: bool
    """Whether `None` means that the stream loses its key."""
    event_field: str | None = None


@dataclass(frozen=True, slots=True)
class LookupKey:
    """A natural key with a table of its own."""

    aggregate_type: type[BaseModel]
    field: str
    key_type: _KeyType
    compacted: type[BaseModel]
    """The event with a snapshot of the aggregate."""
    sources: Mapping[type, _Source]

    @property
    def table(self) -> str:
        return f"mt_natural_key_{self.aggregate_type.__name__.lower()}"[:MAX_IDENTIFIER]

    @property
    def column_type(self) -> str:
        if self.key_type.base is str:
            return "varchar(200)"
        return "bigint" if self.key_type.big else "integer"

    @property
    def event_types(self) -> tuple[type, ...]:
        """Everything the keys can be found in."""
        return (*self.sources, self.compacted)

    def change(self, event: Event[Any]) -> tuple[bool, object]:
        """Whether an event changes the key of its stream, and the plain value it then has."""
        for base in type(event.data).__mro__:
            if source := self.sources.get(base):
                value = plain(source.find(event))
                return value is not None or source.explicit, value
        return False, None

    def in_snapshot(self, event: Event[Any]) -> object:
        """The plain key in the snapshot of a compacted stream."""
        snapshot = event.data.snapshot
        return plain(getattr(snapshot, self.field)) if snapshot is not None else None


@dataclass(frozen=True, slots=True)
class NaturalKeys:
    """The natural keys that an aggregate can be fetched by."""

    own: LookupKey | None = None
    lookups: Mapping[type, LookupKey] = field(default_factory=dict)
    """Whose table to use for a key of each type."""


def find_key_field(model: type[BaseModel], key_type: type) -> str | None:
    """The natural key of a model that has this type, if any."""
    for name, info in model.model_fields.items():
        is_key = any(
            isinstance(marker, NaturalKey | MappedNaturalKey) for marker in markers(info.annotation, info.metadata)
        )
        if is_key and _key_type(model, name).outer is key_type:
            return name
    return None


def read_natural_keys(
    aggregator: Aggregator[Any],
    model: type[BaseModel],
    projection: object | None,
    owner_of: Callable[[type], LookupKey],
) -> NaturalKeys:
    """Find and check the natural keys of an aggregate. `owner_of` finds the key that a mapped one stands for."""
    own: LookupKey | None = None
    fields: dict[type, str] = {}
    lookups: dict[type, LookupKey] = {}
    methods = list(_marked_methods(model, projection))
    for name, info in model.model_fields.items():
        for marker in markers(info.annotation, info.metadata):
            if marker is NaturalKey or marker is MappedNaturalKey:
                raise ConfigurationError(f"{model.__name__}.{name} must be marked with an object: {marker.__name__}(…)")
            if not isinstance(marker, NaturalKey | MappedNaturalKey):
                continue
            key_type = _key_type(model, name)
            if other := fields.get(key_type.outer):
                raise ConfigurationError(
                    f"natural keys {other} and {name} of {model.__name__} are both a {key_type.outer.__name__}; give"
                    " each a type of its own"
                )
            fields[key_type.outer] = name
            if isinstance(marker, MappedNaturalKey):
                lookup = owner_of(marker.owner)
                if lookup.key_type != key_type:
                    raise ConfigurationError(
                        f"{model.__name__}.{name} is a {key_type.outer.__name__}, but the natural key of"
                        f" {marker.owner.__name__} is a {lookup.key_type.outer.__name__}"
                    )
            elif own is not None:
                raise ConfigurationError(
                    f"{model.__name__} can have one NaturalKey, not both {own.field} and {name}; the others can be a"
                    " MappedNaturalKey of another aggregate"
                )
            else:
                sources = _sources(aggregator, model, name, key_type, methods)
                own = lookup = LookupKey(model, name, key_type, aggregator.compacted, sources)
            lookups[key_type.outer] = lookup
    if methods and own is None:
        problem = "only has mapped natural keys, which their owner sets" if lookups else "has no natural key"
        raise ConfigurationError(f"{methods[0].where} is a natural_key_source, but {model.__name__} {problem}")
    return NaturalKeys(own, lookups)


def _key_type(model: type[BaseModel], name: str) -> _KeyType:
    info = model.model_fields[name]
    base, big = unwrap(info.annotation, info.metadata)
    if base not in (int, str):
        raise ConfigurationError(f"natural key {model.__name__}.{name} must be an int or a str, or a RootModel of one")
    return _KeyType(value_type_of(info.annotation), base, big)


@dataclass(frozen=True, slots=True)
class _Method:
    name: str
    owner: type
    call: Callable[..., Any]
    function: Callable[..., Any]
    is_static: bool

    @property
    def where(self) -> str:
        return f"{self.owner.__name__}.{self.name}"


def _marked_methods(model: type[BaseModel], projection: object | None) -> Iterator[_Method]:
    owners = [(model, model)] if projection is None else [(type(projection), projection), (model, model)]
    for owner, instance in owners:
        for name in dir(owner):
            member = inspect.getattr_static(owner, name)
            function = getattr(member, "__func__", member)
            is_static = isinstance(member, staticmethod)
            if not (getattr(member, _SOURCE, False) or getattr(function, _SOURCE, False)):
                continue
            # The projection replaces the other methods of the aggregate.
            if projection is None or owner is not model or is_static:
                yield _Method(name, owner, getattr(instance, name), function, is_static)


def _sources(
    aggregator: Aggregator[Any], model: type[BaseModel], name: str, key_type: _KeyType, methods: list[_Method]
) -> dict[type, _Source]:
    sources: dict[type, _Source] = {}
    for method in methods:
        creates = method.name == "create"
        builds = not method.is_static and (creates or is_applier(method.function))
        extra = (0, 1) if builds else (0,)
        signature = signature_of(method.function, method.owner, extra, bound=not method.is_static)
        if not builds and not key_type.fits(signature.returns):
            raise ConfigurationError(
                f"{method.where} is a natural_key_source, so it must return a {key_type.outer.__name__}, or be create"
                " or an @applies method"
            )
        for event_type, wants_metadata in signature.event_types:
            if builds:
                source = _inferred(aggregator, name, key_type, event_type, method, creates=creates)
            else:
                source = _Source(_explicit(method.call, wants_metadata=wants_metadata), explicit=True)
            known = sources.setdefault(event_type, source)
            if known is not source and (source.event_field is None or known.event_field != source.event_field):
                raise ConfigurationError(
                    f"{model.__name__} has two sources of its natural key for {event_type.__name__}; keep one"
                )
    if not sources:
        raise ConfigurationError(
            f"no event sets the natural key {model.__name__}.{name}; mark the methods that do with @natural_key_source"
        )
    return sources


def _explicit(call: Callable[..., Any], *, wants_metadata: bool) -> Callable[[Event[Any]], object]:
    return lambda event: call(event if wants_metadata else event.data)


def _inferred(
    aggregator: Aggregator[Any], name: str, key_type: _KeyType, event_type: type, method: _Method, *, creates: bool
) -> _Source:
    # Only a type of its own shows that a field has the key.
    if key_type.wrapper is not None and issubclass(event_type, BaseModel):
        found = [field for field, info in event_type.model_fields.items() if key_type.fits(info.annotation)]
        if len(found) == 1:
            [event_field] = found
            return _Source(lambda event: getattr(event.data, event_field), explicit=False, event_field=event_field)
    if not creates and (missing := aggregator.required_fields - {"id", name}):
        raise ConfigurationError(
            f"{method.where} cannot be tried out to find the natural key, because {', '.join(sorted(missing))} of the"
            " aggregate have no default; write a static method that returns the key"
        )
    attempt = aggregator.attempt(event_type, creates=creates)

    def find(event: Event[Any]) -> object:
        aggregate = attempt(event)
        return getattr(aggregate, name) if aggregate is not None and name in aggregate.model_fields_set else None

    return _Source(find, explicit=False)
