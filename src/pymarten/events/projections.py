"""Projections: documents that are built from events.

Three base classes hold the methods that do so. Aggregates can also have those methods themselves, which needs no class;
see `ProjectionRegistry.snapshot`.
"""

import inspect
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import Enum, auto
from types import get_original_bases
from typing import TYPE_CHECKING, Any, get_args, get_origin, override
from uuid import UUID, uuid7

from pydantic import BaseModel

from pymarten.documents.mapping import DocumentRegistry, field_type
from pymarten.documents.storage import DocumentId
from pymarten.errors import ConfigurationError
from pymarten.events.aggregation import Aggregator, aggregator_for, event_option, signature_of
from pymarten.events.model import Event
from pymarten.events.registry import EventRegistry
from pymarten.events.subscriptions import Subscription
from pymarten.naming import type_alias
from pymarten.options import StoreOptions, StreamIdentity

if TYPE_CHECKING:
    from pymarten.session import DocumentSession, QuerySession

_PROJECTS = "__pymarten_projects__"


class SnapshotLifecycle(Enum):
    """When the document of an aggregate is brought up to date."""

    INLINE = auto()
    """In the transaction that saves the events."""
    ASYNC = auto()
    """Later, by the async daemon: `ProjectionDaemon`, or the one in .NET."""


class ProjectionLifecycle(Enum):
    """When a projection runs."""

    INLINE = auto()
    """In the transaction that saves the events."""
    ASYNC = auto()
    """Later, by the async daemon: `ProjectionDaemon`, or the one in .NET."""
    LIVE = auto()
    """Only when asked for, storing nothing. For single-stream projections."""


class Projection:
    """What all projections have in common."""

    @property
    def name(self) -> str:
        """Must be unique in the store, and the same as in .NET if both run the projection."""
        return type(self).__name__


class _AggregateProjection[T: BaseModel](Projection):
    @property
    @override
    def name(self) -> str:
        """The name of the document type, as in .NET."""
        return self.aggregate_type.__name__

    @property
    def aggregate_type(self) -> type[T]:
        for cls in type(self).__mro__:
            for base in get_original_bases(cls):
                origin = get_origin(base)
                if isinstance(origin, type) and issubclass(origin, _AggregateProjection):
                    [model] = get_args(base)
                    if isinstance(model, type) and issubclass(model, BaseModel):
                        return model  # type: ignore[return-value]
        raise ConfigurationError(
            f"{type(self).__name__} must name its document type, as in SingleStreamProjection[Order]"
        )


class SingleStreamProjection[T: BaseModel](_AggregateProjection[T]):
    """Builds one document from each stream, with methods that are not part of the document::

        class TripProjection(SingleStreamProjection[Trip]):
            def create(self, event: Event[TripStarted]) -> Trip:
                return Trip(id=event.stream_id, started_on=event.data.day)

            @applies
            def on_arrival(self, event: Arrival, trip: Trip) -> None:
                trip.state = event.state

            def should_delete(self, event: TripAborted) -> bool:
                return True

    The methods follow the rules of self-aggregating models, except that the aggregate comes after the event.
    """


@dataclass(frozen=True, slots=True)
class _Rule:
    """How to find something in the events of one type."""

    event_type: type
    wants_metadata: bool
    find: Callable[[Any], Any]

    def __call__(self, event: Event[Any]) -> Any:  # noqa: ANN401
        return self.find(event if self.wants_metadata else event.data)

    def matches(self, event: Event[Any]) -> bool:
        return isinstance(event.data, self.event_type)


def _rule(event_type: Any, find: Callable[[Any], Any]) -> _Rule:  # noqa: ANN401
    actual, wants_metadata = event_option(event_type)
    if not isinstance(actual, type):
        raise ConfigurationError(f"{event_type} is not an event type")
    return _Rule(actual, wants_metadata, find)


class EventGrouping:
    """The events that belong to each document."""

    def __init__(self) -> None:
        self._groups: dict[DocumentId, dict[UUID, Event[Any]]] = {}

    def add_event(self, document_id: DocumentId, event: Event[Any] | BaseModel) -> None:
        """Give an event to a document.

        A model that is not a stored event is wrapped in one. It is applied before all stored events, wherever it was
        added, because it has no place in the sequence.
        """
        if not isinstance(event, Event):
            event = Event(
                id=uuid7(),
                sequence=0,
                version=0,
                stream_id="",
                type_name=type_alias(type(event).__name__),
                data=event,
                timestamp=datetime.now(UTC),
                tenant_id="",
            )
        self._groups.setdefault(document_id, {})[event.id] = event

    def add_events(self, document_id: DocumentId, events: Iterable[Event[Any]]) -> None:
        for event in events:
            self.add_event(document_id, event)

    def __iter__(self) -> Iterator[tuple[DocumentId, list[Event[Any]]]]:
        for document_id, events in self._groups.items():
            yield document_id, sorted(events.values(), key=lambda event: event.sequence)


type Grouper = Callable[[QuerySession, Sequence[Event[Any]], EventGrouping], Awaitable[None]]


class MultiStreamProjection[T: BaseModel](_AggregateProjection[T]):
    """Builds documents from the events of any streams. Rules decide which documents an event belongs to::

        class DepartmentProjection(MultiStreamProjection[Department]):
            def __init__(self) -> None:
                super().__init__()
                self.identity(EmployeeHired, lambda event: event.department)

            @applies
            def on_hired(self, event: EmployeeHired, department: Department) -> None:
                department.head_count += 1

    A rule for a base class covers all events derived from it. One for ``Event[EmployeeHired]`` receives the metadata.
    The rules add up. Apart from them, this works like `SingleStreamProjection`.
    """

    def __init__(self) -> None:
        self._identities: list[_Rule] = []
        self._groupers: list[Grouper] = []
        self._fan_outs: dict[bool, list[_Rule]] = {True: [], False: []}

    def identity[E](self, event_type: type[E], rule: Callable[[E], DocumentId | None]) -> None:
        """Give each event of this type to one document, or to none if the rule returns `None`."""
        self._identities.append(_rule(event_type, lambda event: [rule(event)]))

    def identities[E](self, event_type: type[E], rule: Callable[[E], Iterable[DocumentId]]) -> None:
        """Give each event of this type to several documents."""
        self._identities.append(_rule(event_type, rule))

    def identity_from_stream(self, event_type: type[Any]) -> None:
        """Give each event of this type to the document with the id of its stream."""
        actual, _ = event_option(event_type)
        self._identities.append(_Rule(actual, True, lambda event: [event.stream_id]))

    def custom_grouping(self, grouper: Grouper) -> None:
        """Group events with a function of your own, which can read from the database."""
        self._groupers.append(grouper)

    def fan_out[E](
        self, event_type: type[E], children: Callable[[E], Iterable[BaseModel]], *, before_grouping: bool = False
    ) -> None:
        """Follow each event of this type with others that it contains.

        They belong to the documents of the original event, or are grouped by rules of their own if this happens
        `before_grouping`.
        """
        self._fan_outs[before_grouping].append(_rule(event_type, children))

    async def group(
        self, session: QuerySession, events: Sequence[Event[Any]]
    ) -> list[tuple[DocumentId, list[Event[Any]]]]:
        """The documents that these events belong to, with their events in order."""
        events = self._expand(events, before_grouping=True)
        grouping = EventGrouping()
        for event in events:
            for rule in self._identities:
                if rule.matches(event):
                    for document_id in rule(event):
                        if document_id is not None:
                            grouping.add_event(document_id, event)
        for grouper in self._groupers:
            await grouper(session, events, grouping)
        return [(document_id, self._expand(group, before_grouping=False)) for document_id, group in grouping]

    @property
    def event_types(self) -> list[type]:
        """What the rules need to see. A function that groups events may look at any of them."""
        rules = [*self._identities, *self._fan_outs[True], *self._fan_outs[False]]
        return [BaseModel] if self._groupers else [rule.event_type for rule in rules]

    def _expand(self, events: Sequence[Event[Any]], *, before_grouping: bool) -> list[Event[Any]]:
        result = []
        for event in events:
            result.append(event)
            for rule in self._fan_outs[before_grouping]:
                if rule.matches(event):
                    # An id of their own, because a group holds each event once.
                    result += [replace(event, id=uuid7(), data=child) for child in rule(event)]
        return result


def projects[F: Callable[..., Any]](method: F) -> F:
    """Mark a method of an `EventProjection` that handles an event."""
    setattr(method, _PROJECTS, True)
    return method


@dataclass(frozen=True, slots=True)
class _EventHandler:
    rule: _Rule
    call: Callable[..., Any]
    wants_session: bool
    returns: Any


class EventProjection(Projection):
    """Does something for each event, such as storing a document::

        class Monsters(EventProjection):
            @projects
            def slain(self, event: Event[MonsterSlain]) -> DefeatedMonster:
                return DefeatedMonster(id=event.id, name=event.data.name)

            @projects
            async def revived(self, event: MonsterRevived, session: DocumentSession) -> None:
                session.delete(DefeatedMonster, event.monster_id)

    A document that is returned is stored. Methods can be async, and can take a session for other work. It belongs to
    the save that is under way, so it cannot be saved itself, and cannot append events. Every method that accepts
    the type of an event receives it, in the order in which they were written.
    """

    async def enrich_events(self, session: QuerySession, events: Sequence[Event[Any]]) -> None:
        """Override this to add to the data of the events before they are handled, such as from other documents.

        The changes are only seen by this projection. They are not stored.
        """

    def teardown_documents(self) -> list[type[BaseModel]]:
        """The document types that a rebuild empties first. Override this if some must survive, or are missing.

        These are the types that the `@projects` methods declare to return. Types they only store in the session are
        not known here.
        """
        return list(dict.fromkeys(handler.returns for handler in self.handlers() if _is_event(handler.returns)))

    @property
    def event_types(self) -> list[type]:
        return [handler.rule.event_type for handler in self.handlers()]

    async def apply(self, session: DocumentSession, event: Event[Any]) -> None:
        """Handle one event."""
        for handler in self.handlers():
            if handler.rule.matches(event):
                argument = handler.rule(event)
                result = (
                    handler.call(self, argument, session) if handler.wants_session else handler.call(self, argument)
                )
                if inspect.isawaitable(result):
                    result = await result
                if result is not None:
                    session.store(result)

    def handles(self, event: Event[Any]) -> bool:
        return any(handler.rule.matches(event) for handler in self.handlers())

    def handlers(self) -> list[_EventHandler]:
        return _event_handlers(type(self))


def _event_handlers(owner: type[EventProjection]) -> list[_EventHandler]:
    if (known := _EVENT_HANDLERS.get(owner)) is not None:
        return known
    # Base classes first. A method that is overridden keeps its place.
    names = dict.fromkeys(name for cls in reversed(owner.__mro__) for name in vars(cls))
    result = []
    for name in names:
        method = inspect.getattr_static(owner, name)
        if hasattr(method, _PROJECTS):
            signature = signature_of(method, owner, (0, 1), ", and perhaps a session")
            for event_type, wants_metadata in signature.event_types:
                rule = _Rule(event_type, wants_metadata, lambda event: event)
                result.append(_EventHandler(rule, method, signature.extra == 1, signature.returns))
    if not result:
        raise ConfigurationError(f"{owner.__name__} does nothing: it has no @projects method")
    return _EVENT_HANDLERS.setdefault(owner, result)


_EVENT_HANDLERS: dict[type[EventProjection], list[_EventHandler]] = {}


@dataclass(frozen=True, slots=True)
class AggregateSource[T: BaseModel]:
    """Where the documents of one type come from."""

    name: str
    aggregate_type: type[T]
    aggregator: Aggregator[T]
    lifecycle: ProjectionLifecycle
    grouping: MultiStreamProjection[T] | None = None
    """How events are grouped, unless it is by stream."""
    projection_type: type | None = None
    """The class that holds the methods, unless the aggregate has them itself."""

    @property
    def event_types(self) -> list[type]:
        return [*self.aggregator.event_types, *(self.grouping.event_types if self.grouping else [])]

    @property
    def can_park(self) -> bool:
        """Whether one document can be set aside, because its events can be found again."""
        return self.grouping is None

    def teardown_documents(self) -> list[type[BaseModel]]:
        return [self.aggregate_type]


type Runnable = AggregateSource[Any] | EventProjection
"""A projection that stores something."""


class ProjectionRegistry:
    """The projections of a store."""

    def __init__(self, options: StoreOptions, documents: DocumentRegistry, events: EventRegistry) -> None:
        self._options = options
        self._documents = documents
        self._events = events
        self._aggregates: dict[type[BaseModel], AggregateSource[Any]] = {}
        self._names: set[str] = set()
        self.inline: list[Runnable] = []
        """What runs with every save, in the order of registration."""
        self.asynchronous: list[Runnable | Subscription] = []
        """What the daemon runs."""

    def snapshot(self, aggregate: type[BaseModel], lifecycle: SnapshotLifecycle) -> None:
        """Keep an aggregate as a document, which can be loaded and queried like any other.

        Call this before anything uses the aggregate, and before `store.documents.register` if it needs an alias or
        indexes. Streams that already exist get their document when a relevant event is next appended to them.
        """
        name, lifecycle_ = aggregate.__name__, ProjectionLifecycle[lifecycle.name]
        self._add_aggregate(AggregateSource(name, aggregate, aggregator_for(aggregate), lifecycle_))

    def add(self, projection: Projection, lifecycle: ProjectionLifecycle) -> None:
        """Run a projection. The rules for `snapshot` apply to its documents as well."""
        match projection:
            case EventProjection():
                if lifecycle is ProjectionLifecycle.LIVE:
                    raise ConfigurationError(f"{projection.name} cannot be live, because it builds no aggregate")
                handlers = projection.handlers()
                self._claim(projection.name)
                self._events.register_missing(
                    handler.rule.event_type for handler in handlers if _is_event(handler.rule.event_type)
                )
                self._schedule(projection, lifecycle)
            case SingleStreamProjection() | MultiStreamProjection():
                model: type[BaseModel] = projection.aggregate_type
                grouping = projection if isinstance(projection, MultiStreamProjection) else None
                if grouping and lifecycle is ProjectionLifecycle.LIVE:
                    raise ConfigurationError(f"{projection.name} cannot be live, because it has many streams")
                self._add_aggregate(
                    AggregateSource(
                        projection.name, model, Aggregator(model, projection), lifecycle, grouping, type(projection)
                    )
                )
            case _:
                raise ConfigurationError(f"{projection.name} must derive from one of the projection classes")

    def subscribe(self, subscription: Subscription) -> None:
        """Let the daemon hand events to a subscription."""
        self._claim(subscription.versioned_name)
        self._events.register_missing(kind for kind in subscription.event_types if _is_event(kind))
        self.asynchronous.append(subscription)

    def _add_aggregate(self, source: AggregateSource[Any]) -> None:
        model = source.aggregate_type
        if source.grouping is None:
            expected = UUID if self._options.stream_identity is StreamIdentity.GUID else str
            if field_type(model, "id")[0] is not expected:
                raise ConfigurationError(f"{model.__name__}.id must be a {expected.__name__}, as stream ids are")
        if model in self._aggregates:
            raise ConfigurationError(f"{model.__name__} already has a projection")
        self._claim(source.name)
        if source.lifecycle is not ProjectionLifecycle.LIVE:
            self._documents.project(model)
        self._aggregates[model] = source
        self._events.register_missing(source.aggregator.event_types)
        self._schedule(source, source.lifecycle)

    def _schedule(self, projection: Runnable, lifecycle: ProjectionLifecycle) -> None:
        if lifecycle is ProjectionLifecycle.INLINE:
            self.inline.append(projection)
        elif lifecycle is ProjectionLifecycle.ASYNC:
            self.asynchronous.append(projection)

    def find(self, projection: str | type) -> Runnable:
        """A projection that stores something, by its name, its class or the type of its documents."""
        for runnable in (*self.inline, *self.asynchronous):
            if isinstance(runnable, Subscription):
                continue
            if isinstance(projection, str):
                found = runnable.name == projection
            elif isinstance(runnable, EventProjection):
                found = type(runnable) is projection
            else:
                found = projection in (runnable.aggregate_type, runnable.projection_type)
            if found:
                return runnable
        raise ConfigurationError(f"there is no inline or async projection for {projection!r}")

    def find_subscription(self, subscription: str | type) -> Subscription:
        """A subscription by its name or class."""
        for each in self.asynchronous:
            if isinstance(each, Subscription) and subscription in (each.versioned_name, type(each)):
                return each
        raise ConfigurationError(f"there is no subscription {subscription!r}")

    def _claim(self, name: str) -> None:
        if name in self._names:
            raise ConfigurationError(f"there is already a projection called {name!r}")
        self._names.add(name)

    def source_of[T: BaseModel](self, aggregate: type[T]) -> AggregateSource[T]:
        """How to build an aggregate. One that is not registered is built from its stream whenever it is needed."""
        source = self._aggregates.get(aggregate)
        if source is None:
            source = AggregateSource(aggregate.__name__, aggregate, aggregator_for(aggregate), ProjectionLifecycle.LIVE)
        elif source.grouping is not None:
            raise ConfigurationError(f"{aggregate.__name__} is built from many streams; load it as a document instead")
        self._events.register_missing(source.aggregator.event_types)
        return source

    @property
    def inline_documents(self) -> list[type[BaseModel]]:
        """The document types that inline projections are known to write."""
        return [model for projection in self.inline for model in projection.teardown_documents()]


def _is_event(value: object) -> bool:
    return isinstance(value, type) and issubclass(value, BaseModel) and value is not BaseModel
