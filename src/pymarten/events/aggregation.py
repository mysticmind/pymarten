"""Builds aggregates from events, by Marten's conventions.

An aggregate is a Pydantic model with any of these methods. The type of the event parameter decides which events a
method receives. Annotate it with `Event[OrderPlaced]` instead of `OrderPlaced` to receive the metadata too::

    class Order(BaseModel):
        id: UUID
        total: Decimal
        shipped: bool = False

        @classmethod
        def create(cls, event: Event[OrderPlaced]) -> Order:
            return cls(id=event.stream_id, total=event.data.total)

        @applies
        def on_shipped(self, event: OrderShipped) -> None:
            self.shipped = True

        def should_delete(self, event: OrderCancelled) -> bool:
            return not self.shipped

A method that returns an aggregate replaces the current one, which suits frozen models. If its return type includes
`None`, returning `None` deletes the aggregate.
"""

import inspect
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from functools import cache, partial
from types import NoneType, UnionType
from typing import Any, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel, ValidationError

from pymarten.documents.mapping import as_declared, plain
from pymarten.errors import ConfigurationError
from pymarten.events.model import Compacted, Event, blame, label

_APPLIES = "__pymarten_applies__"


def applies[F: Callable[..., Any]](method: F) -> F:
    """Mark a method of an aggregate that applies an event."""
    setattr(method, _APPLIES, True)
    return method


def is_applier(method: object) -> bool:
    return hasattr(method, _APPLIES)


@dataclass(frozen=True, slots=True)
class _Handler:
    call: Callable[..., Any]
    """Takes the aggregate, unless it creates one, and the event."""
    wants_metadata: bool
    returns_aggregate: bool

    def argument(self, event: Event[Any]) -> object:
        return event if self.wants_metadata else event.data


type _Handlers = dict[type, _Handler]


def _options(annotation: Any) -> Iterator[Any]:  # noqa: ANN401
    if get_origin(annotation) in (Union, UnionType):
        for option in get_args(annotation):
            yield from _options(option)
    else:
        yield annotation


def event_option(annotation: Any) -> tuple[Any, bool]:  # noqa: ANN401
    """The event type an annotation stands for, and whether it asks for the metadata too: ``Event[OrderPlaced]``."""
    wants_metadata = annotation is Event or get_origin(annotation) is Event
    event_type = next(iter(get_args(annotation)), Any) if wants_metadata else annotation
    return object if event_type is Any else event_type, wants_metadata


@dataclass(frozen=True, slots=True)
class Signature:
    """What a method that receives events takes and returns."""

    event_types: list[tuple[type, bool]]
    extra: int
    """How many parameters follow the event."""
    returns: Any


def signature_of(
    function: Callable[..., Any], owner: type, extra: tuple[int, ...] = (0,), then: str = "", *, bound: bool = True
) -> Signature:
    """Read the signature of a method whose first parameter is an event, after `self` or `cls` if it is bound."""
    where = f"{owner.__name__}.{function.__name__}"
    parameters = list(inspect.signature(function).parameters)[1 if bound else 0 :]
    hints = get_type_hints(function)
    if len(parameters) - 1 not in extra or parameters[0] not in hints:
        raise ConfigurationError(f"{where} must take one event, with a type annotation{then}")
    event_types = []
    for option in _options(hints[parameters[0]]):
        event_type, wants_metadata = event_option(option)
        if not isinstance(event_type, type):
            raise ConfigurationError(f"{where} has an event parameter of type {option}, which is not a class")
        event_types.append((event_type, wants_metadata))
    return Signature(event_types, len(parameters) - 1, hints.get("return", NoneType))


def _register(handlers: _Handlers, signature: Signature, call: Callable[..., Any], owner: type) -> None:
    for event_type, wants_metadata in signature.event_types:
        if event_type in handlers:
            raise ConfigurationError(f"{owner.__name__} handles {event_type.__name__} twice")
        handlers[event_type] = _Handler(call, wants_metadata, returns_aggregate=signature.returns is not NoneType)


def _find(handlers: _Handlers, event: Event[Any]) -> _Handler | None:
    """The handler for the event's type, or else for its closest base class."""
    return next((handlers[base] for base in type(event.data).__mro__ if base in handlers), None)


def _swapped(method: Callable[..., Any], projection: object, extra: int) -> Callable[..., Any]:
    if extra:
        return lambda aggregate, event: method(projection, event, aggregate)
    return lambda _, event: method(projection, event)


class Aggregator[T: BaseModel]:
    """Folds a stream into an aggregate."""

    def __init__(self, aggregate_type: type[T], projection: object | None = None) -> None:
        self._type = aggregate_type
        self.compacted: type[BaseModel] = Compacted[aggregate_type]  # type: ignore[valid-type]
        """The event that has a snapshot of this aggregate."""
        self._create: _Handlers = {}
        self._apply: _Handlers = {}
        self._delete: _Handlers = {}
        if projection is None:
            self._read_aggregate(aggregate_type)
        else:
            self._read_projection(projection)
        if not self._create and not self._apply:
            owner = type(projection) if projection is not None else aggregate_type
            problem = "cannot be built from events" if projection is None else "builds nothing"
            raise ConfigurationError(f"{owner.__name__} {problem}: it has no create or @applies method")

    def _read_aggregate(self, owner: type[T]) -> None:
        for name in dir(owner):
            member = inspect.getattr_static(owner, name)
            if name == "create" and isinstance(member, classmethod):
                create = member.__func__
                _register(self._create, signature_of(create, owner), partial(create, owner), owner)
            elif name == "should_delete" and inspect.isfunction(member):
                _register(self._delete, signature_of(member, owner), member, owner)
            elif is_applier(member):
                _register(self._apply, signature_of(member, owner), member, owner)

    def _read_projection(self, projection: object) -> None:
        """The same methods, but on a class of their own, so that they take the aggregate after the event."""
        owner = type(projection)
        then = f", and then the {self._type.__name__}"
        for name in dir(owner):
            member = inspect.getattr_static(owner, name)
            if name == "create" and inspect.isfunction(member):
                _register(self._create, signature_of(member, owner), partial(member, projection), owner)
            elif name == "should_delete" and inspect.isfunction(member):
                signature = signature_of(member, owner, (0, 1), then)
                _register(self._delete, signature, _swapped(member, projection, signature.extra), owner)
            elif is_applier(member):
                signature = signature_of(member, owner, (1,), then)
                _register(self._apply, signature, _swapped(member, projection, 1), owner)

    @property
    def event_types(self) -> list[type[BaseModel]]:
        """The event types that are named by the aggregate's methods."""
        named = {**self._create, **self._apply, **self._delete}
        return [
            self.compacted,
            *(kind for kind in named if issubclass(kind, BaseModel) and kind is not BaseModel),
        ]

    @property
    def handled_types(self) -> list[type]:
        """Everything the aggregate is built from. This can be a base class of events."""
        return [self.compacted, *{**self._create, **self._apply, **self._delete}]

    def handles(self, event: Event[Any]) -> bool:
        """Whether this event can change the aggregate."""
        return isinstance(event.data, self.compacted) or any(
            _find(handlers, event) for handlers in (self._create, self._apply, self._delete)
        )

    @property
    def required_fields(self) -> set[str]:
        """The fields that an aggregate cannot be without."""
        return {name for name, info in self._type.model_fields.items() if info.is_required()}

    def attempt(self, event_type: type, *, creates: bool) -> Callable[[Event[Any]], T | None]:
        """What the method for this event type makes of an empty aggregate, or creates."""
        handler = (self._create if creates else self._apply)[event_type]

        def attempt(event: Event[Any]) -> T | None:
            argument = handler.argument(event)
            if creates:
                return handler.call(argument)  # type: ignore[no-any-return]
            aggregate = self._type.model_construct(id=event.stream_id)
            result = handler.call(aggregate, argument)
            return result if handler.returns_aggregate else aggregate

        return attempt

    def fold_as(self, identity: object, events: Iterable[Event[Any]], start: T | None = None) -> T | None:
        """Apply events of any streams to the aggregate with this id."""
        aggregate = start
        for event in events:
            aggregate = self._step(aggregate, event, identity)
        return aggregate

    def fold(self, events: Iterable[Event[Any]], start: T | None = None) -> T | None:
        """Apply a stream's events. The result is `None` if they never created the aggregate, or deleted it."""
        aggregate, version = start, 0
        for event in events:
            aggregate, version = self._step(aggregate, event, event.stream_id), event.version
        if aggregate is not None and version:
            aggregate = self._stamp(aggregate, "version", version)
        return aggregate

    def fold_query(self, events: Sequence[Event[Any]], start: T | None = None) -> T | None:
        """Apply events of any streams. As in .NET, the aggregate gets the id of the last one's stream."""
        if not events:
            return None
        aggregate = self.fold(events, start)
        return self._stamp(aggregate, "id", events[-1].stream_id) if aggregate is not None else None

    def fold_to_last_known(self, events: Sequence[Event[Any]]) -> T | None:
        """Like `fold`, but ignoring a deletion at the end."""
        for end in range(len(events), 0, -1):
            if (aggregate := self.fold(events[:end])) is not None:
                return aggregate
        return None

    def _step(self, aggregate: T | None, event: Event[Any], identity: object) -> T | None:
        try:
            return self._take(aggregate, event, identity)
        except Exception as error:
            blame(error, event, f"applying {label(event)} to {self._type.__name__} {identity}")
            raise

    def _take(self, aggregate: T | None, event: Event[Any], identity: object) -> T | None:
        if isinstance(event.data, self.compacted):
            snapshot: T | None = event.data.snapshot  # type: ignore[attr-defined]
            return self._stamp(snapshot, "id", identity) if snapshot is not None else None
        if aggregate is None:
            if creator := _find(self._create, event):
                return self._stamp(creator.call(creator.argument(event)), "id", identity)
            if _find(self._apply, event) is None:
                return None
            aggregate = self._default(event, identity)

        if (deleter := _find(self._delete, event)) and deleter.call(aggregate, deleter.argument(event)):
            return None
        if handler := _find(self._apply, event):
            result = handler.call(aggregate, handler.argument(event))
            if handler.returns_aggregate:
                return result  # type: ignore[no-any-return]
        return aggregate

    def _default(self, event: Event[Any], identity: object) -> T:
        try:
            known = {"id": identity} if "id" in self._type.model_fields else {}
            return self._type.model_validate(known, by_name=True)
        except ValidationError as error:
            raise ConfigurationError(
                f"{self._type.__name__} cannot start from {event.type_name!r}: add it to create, or give every field"
                " except id a default"
            ) from error

    def _stamp(self, aggregate: T, field: str, value: object) -> T:
        if field in self._type.model_fields and plain(getattr(aggregate, field)) != value:
            # Directly, because the model may be frozen.
            object.__setattr__(aggregate, field, as_declared(self._type, field, value))
        return aggregate


@cache
def aggregator_for[T: BaseModel](aggregate_type: type[T]) -> Aggregator[T]:
    return Aggregator(aggregate_type)
