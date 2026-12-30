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

Or it has only one method for all events, which suits `match`. The annotation says which events it receives::

    class Order(BaseModel):
        ...

        def evolve(self, event: Event[OrderPlaced | OrderShipped]) -> None:
            match event.data:
                case OrderPlaced(total=total):
                    self.total = total
                case OrderShipped():
                    self.shipped = True

Best make the state frozen, and let a class method return the next one. That is a pure function, as in the decider
pattern; see `pymarten.events.deciders`. The state is `None` before the first event, and after a deletion::

    class Order(BaseModel, frozen=True):
        ...

        @classmethod
        def evolve(cls, order: Order | None, event: Event[OrderPlaced | OrderShipped]) -> Order | None:
            match event.data:
                case OrderPlaced(total=total):
                    return cls(id=event.stream_id, total=total)
                case OrderShipped() if order:
                    return order.model_copy(update={"shipped": True})
            return order

If it needs to look something up, write ``async def evolve_async(self, event, session)`` instead.

A method that returns an aggregate replaces the current one, which suits frozen models. If its return type includes
`None`, returning `None` deletes the aggregate.
"""

import inspect
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from functools import cache, partial
from types import NoneType
from typing import TYPE_CHECKING, Any, get_origin

from pydantic import BaseModel, ValidationError

from pymarten.documents.mapping import as_declared, plain
from pymarten.errors import ConfigurationError
from pymarten.events.explicit import Annotate, ExplicitCode, Outcome, code_of_model
from pymarten.events.model import Compacted, Event, References, blame, label
from pymarten.events.signatures import Signature, members_of_union, signature_of

if TYPE_CHECKING:
    from pymarten.session import QuerySession

type Enrichment = Callable[[QuerySession, Sequence[Event[Any]]], Awaitable[None]]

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


def _can_be(annotation: Any, aggregate_type: type[BaseModel]) -> bool:  # noqa: ANN401
    """Whether an annotation can stand for the aggregate, perhaps as a base class or a type variable."""
    kind = get_origin(annotation) or annotation
    return not isinstance(kind, type) or issubclass(kind, aggregate_type) or issubclass(aggregate_type, kind)


def _check(signature: Signature, aggregate_type: type[BaseModel], *, decides: bool = False) -> Signature:
    """Refuse a method that cannot do what it is for. Those that decide about deletion return a `bool`."""
    where, name = signature.where, aggregate_type.__name__
    if signature.is_async:
        raise ConfigurationError(f"{where} cannot be async: use evolve_async() or enrich_with() to look something up")
    for annotation in signature.extra_types:
        if not any(_can_be(option, aggregate_type) for option in members_of_union(annotation)):
            raise ConfigurationError(
                f"{where} receives the {name} after the event, not {inspect.formatannotation(annotation)}"
            )
    returned = [option for option in members_of_union(signature.returns) if option is not NoneType]
    if not all(option in (bool, Any) if decides else _can_be(option, aggregate_type) for option in returned):
        expected = "a bool" if decides else f"the {name} or nothing"
        raise ConfigurationError(f"{where} must return {expected}, not {inspect.formatannotation(signature.returns)}")
    return signature


def _register(handlers: _Handlers, signature: Signature, call: Callable[..., Any], owner: type) -> None:
    for event_type, wants_metadata in signature.event_types:
        if event_type in handlers:
            raise ConfigurationError(f"{owner.__name__} handles {event_type.__name__} twice")
        handlers[event_type] = _Handler(call, wants_metadata, returns_aggregate=signature.returns is not NoneType)


def _find(handlers: _Handlers, event: Event[Any]) -> _Handler | None:
    """The handler for the event's type, or else for its closest base class."""
    return next((handlers[base] for base in type(event.data).__mro__ if base in handlers), None)


def _with_references(events: Iterable[Event[Any]]) -> Iterator[Event[Any]]:
    for event in events:
        yield event
        for reference in event.references:
            yield replace(event, data=reference, references=())


def _swapped(method: Callable[..., Any], projection: object, extra: int) -> Callable[..., Any]:
    if extra:
        return lambda aggregate, event: method(projection, event, aggregate)
    return lambda _, event: method(projection, event)


class Aggregator[T: BaseModel]:
    """Folds a stream into an aggregate."""

    def __init__(
        self,
        aggregate_type: type[T],
        projection: object | None = None,
        *,
        code: ExplicitCode | None = None,
        enrich: Enrichment | None = None,
        enriched_types: Sequence[type] = (),
        annotate: Annotate | None = None,
    ) -> None:
        self._type = aggregate_type
        self.compacted: type[BaseModel] = Compacted[aggregate_type]  # type: ignore[valid-type]
        """The event that has a snapshot of this aggregate."""
        self._create: _Handlers = {}
        self._apply: _Handlers = {}
        self._delete: _Handlers = {}
        self._enrich = enrich
        self._enriched_types = tuple(enriched_types)
        """The types of events that refer to other documents. They matter even if nothing else handles them."""
        self._annotate = annotate
        """Called after each event by the methods for single types. Explicit code has its own."""
        self._code = code_of_model(aggregate_type) if projection is None else code
        if projection is None:
            self._read_aggregate(aggregate_type)
        else:
            self._read_projection(projection)
        owner = type(projection) if projection is not None else aggregate_type
        if self._code is not None:
            if self._apply or self._delete or (self._create and not self._code.of_model):
                others = "@applies or should_delete" if self._code.of_model else "create, @applies or should_delete"
                raise ConfigurationError(f"{self._code.name} takes all events, so there can be no {others} method")
        elif not self._create and not self._apply:
            problem = "cannot be built from events" if projection is None else "builds nothing"
            raise ConfigurationError(f"{owner.__name__} {problem}: it has no create, @applies or evolve method")

    def _read_aggregate(self, owner: type[T]) -> None:
        for name in dir(owner):
            member = inspect.getattr_static(owner, name)
            if name == "create" and isinstance(member, classmethod):
                create = member.__func__
                _register(self._create, _check(signature_of(create, owner), owner), partial(create, owner), owner)
            elif name == "should_delete" and inspect.isfunction(member):
                _register(self._delete, _check(signature_of(member, owner), owner, decides=True), member, owner)
            elif is_applier(member):
                _register(self._apply, _check(signature_of(member, owner), owner), member, owner)

    def _read_projection(self, projection: object) -> None:
        """The same methods, but on a class of their own, so that they take the aggregate after the event."""
        owner = type(projection)
        then = f", and then the {self._type.__name__}"
        for name in dir(owner):
            member = inspect.getattr_static(owner, name)
            if name == "create" and inspect.isfunction(member):
                signature = _check(signature_of(member, owner), self._type)
                _register(self._create, signature, partial(member, projection), owner)
            elif name == "should_delete" and inspect.isfunction(member):
                signature = _check(signature_of(member, owner, (0, 1), then), self._type, decides=True)
                _register(self._delete, signature, _swapped(member, projection, signature.extra), owner)
            elif is_applier(member):
                signature = _check(signature_of(member, owner, (1,), then), self._type)
                _register(self._apply, signature, _swapped(member, projection, 1), owner)

    @property
    def event_types(self) -> list[type[BaseModel]]:
        """The event types that are named by the aggregate's methods."""
        return [kind for kind in self.handled_types if issubclass(kind, BaseModel) and kind is not BaseModel]

    @property
    def handled_types(self) -> list[type]:
        """Everything the aggregate is built from. This can be a base class of events."""
        return [kind for kind in self._handled() if not issubclass(kind, References)]

    @property
    def handlers(self) -> Iterator[tuple[type, str]]:
        """Everything that is handled, and how."""
        for how, handlers in (("Create", self._create), ("Apply", self._apply), ("ShouldDelete", self._delete)):
            yield from ((kind, how) for kind in handlers)
        if self._code is not None:
            yield from ((kind, "handled") for kind in self._code.handled)

    @property
    def referenced_types(self) -> list[type]:
        """The `References` it receives."""
        return [kind for kind in self._handled() if issubclass(kind, References)]

    def _handled(self) -> dict[type, None]:
        code = self._code.handled if self._code is not None else ()
        kinds = [self.compacted, *self._create, *self._apply, *self._delete, *code, *self._enriched_types]
        return dict.fromkeys(kinds)

    def handles(self, event: Event[Any]) -> bool:
        """Whether this event can change the aggregate."""
        if self._code is not None and self._code.handles(event):
            return True
        return isinstance(event.data, (self.compacted, *self._enriched_types)) or any(
            _find(handlers, event) for handlers in (self._create, self._apply, self._delete)
        )

    @property
    def sees_deleted(self) -> bool:
        """Whether it continues from a document that is soft-deleted, rather than begin anew."""
        return self._code is not None and self._code.takes_all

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

    async def enrich(self, session: QuerySession, events: Iterable[Event[Any]]) -> None:
        """Let the projection add to the data of events. What builds many aggregates at once does this only once."""
        if self._enrich is not None and (own := [event for event in events if self.handles(event)]):
            await self._enrich(session, own)

    async def decide(
        self,
        session: QuerySession,
        identity: object,
        events: Iterable[Event[Any]],
        start: T | None = None,
        *,
        enriched: bool = False,
    ) -> Outcome[T]:
        """Apply events of any streams to the aggregate with this id, and tell what should happen to its document."""
        if not enriched and self._enrich is not None:
            events = list(events)
            await self.enrich(session, events)
        if self._enriched_types:
            events = _with_references(events)
        aggregate = start
        if self._code is None:
            for event in events:
                aggregate = self._step(aggregate, event, identity)
            return Outcome(aggregate)
        if self._code.of_model:
            for event in events:
                aggregate = await self._evolve(self._code, aggregate, event, identity, session)
            return Outcome(aggregate)
        events = list(events)
        for i in range(len(events) - 1, -1, -1):
            if isinstance(events[i].data, self.compacted):
                # What came before is in the snapshot.
                aggregate, events = self._step(aggregate, events[i], identity), events[i + 1 :]
                if not any(map(self._code.handles, events)):
                    return Outcome(aggregate)
                break
        outcome: Outcome[T] = await self._code(aggregate, identity, session, events)
        if outcome.aggregate is not None:
            self._stamp(outcome.aggregate, "id", identity)
        return outcome

    async def fold_as(
        self, session: QuerySession, identity: object, events: Iterable[Event[Any]], start: T | None = None
    ) -> T | None:
        """Apply events of any streams to the aggregate with this id."""
        return (await self.decide(session, identity, events, start)).aggregate

    async def fold(self, session: QuerySession, events: Sequence[Event[Any]], start: T | None = None) -> T | None:
        """Apply a stream's events. The result is `None` if they never created the aggregate, or deleted it."""
        if not events:
            return start
        return self.at_version(await self.fold_as(session, events[-1].stream_id, events, start), events[-1].version)

    def at_version(self, aggregate: T | None, version: int) -> T | None:
        """The aggregate with the version of its stream, if it has a field for that."""
        return self._stamp(aggregate, "version", version) if aggregate is not None and version else aggregate

    async def fold_query(self, session: QuerySession, events: Sequence[Event[Any]], start: T | None = None) -> T | None:
        """Apply events of any streams. As in .NET, the aggregate gets the id of the last one's stream."""
        if not events:
            return None
        aggregate = await self.fold(session, events, start)
        return self._stamp(aggregate, "id", events[-1].stream_id) if aggregate is not None else None

    async def fold_to_last_known(self, session: QuerySession, events: Sequence[Event[Any]]) -> T | None:
        """Like `fold`, but ignoring a deletion at the end."""
        if (aggregate := await self.fold(session, events)) is not None:
            return aggregate
        # Once forward to find the last event that leaves an aggregate, and once more for that.
        end = 0
        for i, event in enumerate(events, 1):
            aggregate = await self.fold(session, [event], aggregate)
            end = end if aggregate is None else i
        return await self.fold(session, events[:end])

    async def _evolve(
        self, code: ExplicitCode, aggregate: T | None, event: Event[Any], identity: object, session: QuerySession
    ) -> T | None:
        """Apply an event with the method of the aggregate itself, which needs an aggregate to begin with."""
        if isinstance(event.data, self.compacted) or (aggregate is None and _find(self._create, event)):
            return self._step(aggregate, event, identity)
        if not code.handles(event):
            return aggregate
        if aggregate is None and not code.from_nothing:
            try:
                aggregate = self._default(event, identity)
            except Exception as error:
                self._blame(error, event, identity)
                raise
        result: T | None = (await code(aggregate, identity, session, [event])).aggregate
        return self._stamp(result, "id", identity) if result is not None else None

    def _blame(self, error: Exception, event: Event[Any], identity: object) -> None:
        blame(error, event, f"applying {label(event)} to {self._type.__name__} {identity}")

    def _step(self, aggregate: T | None, event: Event[Any], identity: object) -> T | None:
        try:
            aggregate = self._take(aggregate, event, identity)
            if aggregate is None or self._annotate is None or not self.handles(event):
                return aggregate
            if isinstance(event.data, (self.compacted, References)):
                # The snapshot has been through this already, and a reference belongs to the event before it.
                return aggregate
            return self._stamp(self._annotate(aggregate, event), "id", identity)
        except Exception as error:
            self._blame(error, event, identity)
            raise

    def _take(self, aggregate: T | None, event: Event[Any], identity: object) -> T | None:
        if isinstance(event.data, self.compacted):
            snapshot: T | None = event.data.snapshot  # type: ignore[attr-defined]
            # A copy, because the event may be applied again after later ones have changed the aggregate.
            return self._stamp(snapshot.model_copy(deep=True), "id", identity) if snapshot is not None else None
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
                return self._stamp(result, "id", identity) if result is not None else None
            if result is not None and result is not aggregate:
                raise ConfigurationError(f"what is returned for {label(event)} needs a return type to be used")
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
