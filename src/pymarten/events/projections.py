"""Projections: documents that are built from events.

Three base classes hold the methods that do so. Aggregates can also have those methods themselves, which needs no class;
see `ProjectionRegistry.snapshot`.
"""

import inspect
from collections import defaultdict
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field, replace
from datetime import timedelta
from enum import Enum, auto
from types import get_original_bases
from typing import TYPE_CHECKING, Any, get_args, get_origin, override
from uuid import UUID, uuid7

import sqlalchemy as sa
from pydantic import BaseModel, RootModel

from pymarten.documents.mapping import DocumentRegistry, field_type, plain, value_type_of
from pymarten.documents.storage import DocumentId
from pymarten.errors import ConfigurationError
from pymarten.events.aggregation import Aggregator, aggregator_for
from pymarten.events.base import Projection
from pymarten.events.explicit import ActionType, Annotate, ExplicitCode, code_of_projection
from pymarten.events.flat_tables import TableProjection
from pymarten.events.model import Archived, Event, References, SyntheticEvent, blame, label, without_stream
from pymarten.events.natural_keys import LookupKey, NaturalKeys, find_key_field, read_natural_keys
from pymarten.events.registry import EventRegistry
from pymarten.events.shards import check_shard_count
from pymarten.events.side_effects import EventSlice
from pymarten.events.signatures import event_option, signature_of
from pymarten.events.starting import FROM_BEGINNING, RebuildStrategy, StartFrom, StartKind
from pymarten.events.subscriptions import Subscription
from pymarten.naming import aggregate_alias
from pymarten.options import StoreOptions, StreamIdentity

if TYPE_CHECKING:
    from pymarten.session import DocumentSession, QuerySession

_PROJECTS = "__pymarten_projects__"
_WEEK, _HOUR = timedelta(days=7), timedelta(hours=1)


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


@dataclass(frozen=True, slots=True)
class _Rule:
    """How to find something in the events of one type."""

    event_type: type
    wants_metadata: bool
    find: Callable[[Any], Any]
    by_stream: bool = False

    def __call__(self, event: Event[Any]) -> Any:  # noqa: ANN401
        return self.find(event if self.wants_metadata else event.data)

    def matches(self, event: Event[Any]) -> bool:
        return isinstance(event.data, self.event_type)


def _rule(event_type: Any, find: Callable[[Any], Any]) -> _Rule:  # noqa: ANN401
    actual, wants_metadata = event_option(event_type)
    if not isinstance(actual, type):
        raise ConfigurationError(f"{event_type} is not an event type")
    return _Rule(actual, wants_metadata, find)


@dataclass(frozen=True, slots=True)
class _Lookup:
    """Which documents some events refer to."""

    model: type[BaseModel]
    rule: _Rule


async def _refer(session: QuerySession, lookups: Sequence[_Lookup], events: Sequence[Event[Any]]) -> None:
    """Attach the documents that events refer to. Each event has copies of its own, so that nobody changes those."""
    wanted: list[tuple[Event[Any], type[BaseModel], list[DocumentId]]] = []
    missing = defaultdict[tuple[str, type[BaseModel]], set[DocumentId]](set)
    for event in events:
        for lookup in lookups:
            if lookup.rule.matches(event):
                try:
                    ids = [plain(id_) for id_ in dict.fromkeys(lookup.rule(event))]
                except Exception as error:
                    blame(error, event, f"finding the {lookup.model.__name__} for {label(event)}")
                    raise
                wanted.append((event, lookup.model, ids))
                missing[event.tenant_id, lookup.model].update(ids)
    found = dict[tuple[str, type[BaseModel], DocumentId], BaseModel]()
    for (tenant, model), ids_of_all in missing.items():
        reader = session if tenant == session.tenant_id else session.for_stored_tenant(tenant)
        for document in await reader.load_many(model, ids_of_all):
            found[tenant, model, plain(document.id)] = document  # type: ignore[attr-defined]
    references = defaultdict[UUID, list[References[Any]]](list)
    for event, model, ids in wanted:
        kind: Any = model
        references[event.id] += [
            References[kind](entity=known.model_copy(deep=True))
            for id_ in ids
            if (known := found.get((event.tenant_id, model, id_))) is not None
        ]
    for event in events:
        object.__setattr__(event, "references", tuple(references[event.id]))


class IdentityAccess(Enum):
    """How the events of one document can be found again.

    This decides whether a document that fails is parked, or whether the whole projection waits.
    """

    SINGLE_STREAM = auto()
    """They are its stream."""
    STREAM = auto()
    """Like that, for a projection of many streams with no rules but `identity_from_stream`."""
    TAG = auto()
    """By their tags, because `identity_from_tag` is the rule."""
    SLICE_INDEX = auto()
    """The daemon notes them; see `MultiStreamProjection.use_slice_index`."""
    SCAN_ONLY = auto()
    """Only by reading the events of all documents, so none is parked."""


class _AggregateProjection[T: BaseModel](Projection):
    """Instead of methods for single types of events, override one of the first four methods below."""

    def evolve(self, snapshot: T | None, identity: Any, event: Event[Any], /) -> T | None:  # noqa: ANN401
        """Override this to build the document with one method for all events::

            def evolve(self, trip: Trip | None, trip_id: UUID, event: Event[TripEvent]) -> Trip | None:
                match event.data:
                    case TripStarted(day=day):
                        return Trip(id=trip_id, started_on=day)
                    case Arrival(state=state) if trip:
                        trip.state = state
                    case TripAborted():
                        return None
                return trip

        It gets the document so far, or `None`, and returns the new one, or `None` to delete it. It only receives the
        events that its annotation names, which can be a union such as ``type TripEvent = TripStarted | Arrival``.
        """
        raise NotImplementedError

    async def evolve_async(
        self,
        snapshot: T | None,
        identity: Any,  # noqa: ANN401
        session: QuerySession,
        event: Event[Any],
        /,
    ) -> T | None:
        """Like `evolve`, for code that has to look something up. See also `enrich_events`."""
        raise NotImplementedError

    def determine_action(
        self,
        snapshot: T | None,
        identity: Any,  # noqa: ANN401
        events: Sequence[Event[Any]],
        /,
    ) -> tuple[T | None, ActionType]:
        """Override this to take all new events of a document at once, and to decide what happens to it.

        This suits documents that are soft-deleted and can come back. The annotation, such as
        ``Sequence[Event[TripEvent]]``, says which events it receives.
        """
        raise NotImplementedError

    async def determine_action_async(
        self,
        snapshot: T | None,
        identity: Any,  # noqa: ANN401
        session: QuerySession,
        events: Sequence[Event[Any]],
        /,
    ) -> tuple[T | None, ActionType]:
        """Like `determine_action`, for code that has to look something up."""
        raise NotImplementedError

    _lookups: tuple[_Lookup, ...] = ()

    def enrich_with[E](
        self, model: type[BaseModel], event_type: type[E], rule: Callable[[E], DocumentId | None]
    ) -> None:
        """Look up the document that each event of this type refers to. It arrives as an event of its own::

            class OrderProjection(SingleStreamProjection[Order]):
                def __init__(self) -> None:
                    super().__init__()
                    self.enrich_with(Customer, OrderPlaced, lambda event: event.customer_id)

                @applies
                def on_customer(self, event: References[Customer], order: Order) -> None:
                    order.customer_name = event.entity.name

        It comes right after the event that refers to it, unless there is no such document. The daemon looks up those
        of many events at once. In a composite projection, these can be documents that an earlier stage writes.
        """
        self.enrich_with_many(model, event_type, lambda event: () if (id_ := rule(event)) is None else (id_,))

    def enrich_with_many[E](
        self, model: type[BaseModel], event_type: type[E], rule: Callable[[E], Iterable[DocumentId]]
    ) -> None:
        """Like `enrich_with`, for events that refer to several documents. They arrive in the order of the ids."""
        self._lookups = (*self._lookups, _Lookup(model, _rule(event_type, rule)))

    @property
    def enriched_types(self) -> list[type]:
        return [lookup.rule.event_type for lookup in self._lookups]

    async def enrich(self, session: QuerySession, events: Sequence[Event[Any]]) -> None:
        """What `enrich_events` does, and then what `enrich_with` asks for."""
        await self.enrich_events(session, events)
        if self._lookups:
            await _refer(session, self._lookups, events)

    async def enrich_events(self, session: QuerySession, events: Sequence[Event[Any]], /) -> None:
        """Override this to add to the data of events before they are applied, such as from other documents.

        The daemon calls this once for many documents, so one query can serve them all. The changes are only seen by
        this projection. They are not stored. To look up documents by their ids, `enrich_with` is easier.
        """

    def apply_metadata(self, snapshot: T, event: Event[Any], /) -> T:
        """Override this to note something about every event, in addition to what the methods for its type do::

            def apply_metadata(self, trip: Trip, event: Event[Any]) -> Trip:
                trip.changed_at, trip.changed_by = event.timestamp, event.user_name
                return trip

        It is called after each event that the projection handles, as long as there is a document. `determine_action`
        takes several events at once, so then it is called for each of them at the end.
        """
        raise NotImplementedError

    @property
    def annotate(self) -> Annotate | None:
        """`apply_metadata`, if it does anything."""
        if type(self).apply_metadata is _AggregateProjection.apply_metadata:
            return None

        def annotate(snapshot: T, event: Event[Any]) -> T:
            result: T | None = self.apply_metadata(snapshot, event)
            if result is None:
                raise ConfigurationError(f"{type(self).__name__}.apply_metadata must return the document")
            return result

        return annotate

    def explicit_code(self) -> ExplicitCode | None:
        """The method that builds the whole document, if there is one."""
        return code_of_projection(self, _AggregateProjection, self.annotate)

    @property
    def enriches(self) -> bool:
        return bool(self._lookups) or type(self).enrich_events is not _AggregateProjection.enrich_events

    async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[T], /) -> None:
        """Override this to append events, publish messages or store other documents when a document was built::

            async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[Trip], /) -> None:
                if changes.snapshot is None:
                    changes.publish_message(TripCancelled(changes.id))

        It is called for every document that is written or deleted, but not while the projection is rebuilt. All of it
        happens in the transaction that saves the document. If this fails, so does that transaction.
        """

    @property
    def has_side_effects(self) -> bool:
        return type(self).raise_side_effects is not _AggregateProjection.raise_side_effects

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

    The methods follow the rules of self-aggregating models, except that the aggregate comes after the event. You can
    also override one method for all events; see `evolve` and `determine_action`.
    """


@dataclass(frozen=True, slots=True)
class SliceIndexOptions:
    """How a projection keeps its slice index. See `MultiStreamProjection.use_slice_index`."""

    retention: timedelta | None
    group_again: bool
    prune_interval: timedelta


class EventGrouping:
    """The events that belong to each document."""

    def __init__(self) -> None:
        self._groups: dict[DocumentId, dict[tuple[UUID, int], Event[Any]]] = {}

    def add_event(self, document_id: DocumentId, event: Event[Any] | BaseModel) -> None:
        """Give an event to a document.

        A model that is not a stored event is wrapped in one. It is applied before all stored events, wherever it was
        added, because it has no place in the sequence. To put it right after a stored event, give that other data::

            grouping.add_event("all", replace(event, data=Shipped()))

        An event that is added to a document twice only counts once.
        """
        if not isinstance(event, Event):
            event = without_stream(event)
        # The data belongs to the key, because a copy with other data is another event.
        self._groups.setdefault(plain(document_id), {})[event.id, id(event.data)] = event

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
        self._tag_types: list[type[RootModel[Any]]] = []
        self._fan_outs: dict[bool, list[_Rule]] = {True: [], False: []}
        self.spans_tenants = False
        """See `across_tenants`."""
        self.rolls_up_tenants = False
        """See `roll_up_by_tenant`."""
        self.slice_index: SliceIndexOptions | None = None
        """See `use_slice_index`."""

    def identity[E](self, event_type: type[E], rule: Callable[[E], DocumentId | None]) -> None:
        """Give each event of this type to one document, or to none if the rule returns `None`."""
        self._identities.append(_rule(event_type, lambda event: [rule(event)]))

    def identities[E](self, event_type: type[E], rule: Callable[[E], Iterable[DocumentId]]) -> None:
        """Give each event of this type to several documents."""
        self._identities.append(_rule(event_type, rule))

    def identity_from_stream(self, event_type: type[Any]) -> None:
        """Give each event of this type to the document with the id of its stream.

        Prefer this to a rule of your own, because it can be followed backwards; see `IdentityAccess`.
        """
        actual, _ = event_option(event_type)
        self._identities.append(_Rule(actual, True, lambda event: [event.stream_id], by_stream=True))

    def identity_from_tag(self, tag_type: type[RootModel[Any]]) -> None:
        """Give each event to the documents whose ids are its tags of this type, or the values of these.

        This rule can be followed backwards; see `IdentityAccess`.
        """
        self._tag_types.append(tag_type)

    def across_tenants(self) -> None:
        """Let events of all tenants build the same documents, instead of others for each tenant.

        The documents then belong to no tenant, so sessions of all tenants see them.
        """
        self.spans_tenants = True

    def roll_up_by_tenant(self) -> None:
        """Build one document for each tenant from all of its events. Its id is that of the tenant.

        This needs no other rules. The documents themselves belong to no tenant, so sessions of all tenants see them.
        """
        self.rolls_up_tenants = True

    @property
    def shares_documents(self) -> bool:
        """Whether the documents belong to no tenant."""
        return self.spans_tenants or self.rolls_up_tenants

    def check_rules(self, name: str) -> None:
        """Refuse what cannot work together."""
        if self.rolls_up_tenants and (
            self.spans_tenants or self._identities or self._groupers or self._tag_types or self._fan_outs[True]
        ):
            raise ConfigurationError(f"{name} rolls up by tenant, so it cannot have other rules")
        if self.shares_documents and self.slice_index is not None:
            raise ConfigurationError(f"{name} cannot have a slice index, because tenants share its documents")
        if self.rolls_up_tenants or self._groupers or self._tag_types:
            return  # Any event can have a document.
        for fan_out in self._fan_outs[False]:
            types = [(fan_out.event_type, rule.event_type) for rule in self._identities]
            if not any(issubclass(one, other) or issubclass(other, one) for one, other in types):
                raise ConfigurationError(
                    f"{name} loses what {fan_out.event_type.__name__} contains, because no rule gives that event to a"
                    " document; add one, or let the fan-out happen with before_grouping=True"
                )

    @property
    def tag_types(self) -> tuple[type[RootModel[Any]], ...]:
        """The types of the tags that events are grouped by."""
        return tuple(self._tag_types)

    def use_slice_index(
        self,
        *,
        retention: timedelta | None = _WEEK,
        group_again: bool = False,
        prune_interval: timedelta = _HOUR,
    ) -> None:
        """Let the daemon note which documents each event went to, so that one can be parked whatever the rules are.

        This takes one more write for each batch, and a row for each event of a document. They are kept for this long,
        and as long as a parked document needs them. That is not enough to rebuild a single document. For that, keep
        them forever with ``retention=None``.

        A replay gives a document the events that it had, without calling the functions of `custom_grouping`, unless
        it should `group_again`.
        """
        self.slice_index = SliceIndexOptions(retention, group_again, prune_interval)

    @property
    def groups_by_stream(self) -> bool:
        return any(rule.by_stream for rule in self._identities)

    @property
    def groups_only_by_tag(self) -> bool:
        return self.can_be_reversed and not self._identities

    @property
    def can_be_reversed(self) -> bool:
        """Whether the rules alone tell which events a document has."""
        if self.shares_documents or self._groupers or self._fan_outs[True] or not (self._identities or self._tag_types):
            return False
        return all(rule.by_stream for rule in self._identities)

    @property
    def identity_access(self) -> IdentityAccess:
        """How the events of a single document can be found again."""
        if self.can_be_reversed:
            return IdentityAccess.TAG if self._tag_types else IdentityAccess.STREAM
        # Such a function saw events that are not stored, so the index cannot tell which of them it chose.
        lost = bool(self._groupers and self._fan_outs[True])
        return IdentityAccess.SCAN_ONLY if self.slice_index is None or lost else IdentityAccess.SLICE_INDEX

    async def group_of(
        self, session: QuerySession, document_id: DocumentId, events: Sequence[Event[Any]]
    ) -> list[Event[Any]]:
        """What a document gets of events that may belong to it."""
        if self._groupers and self.slice_index is not None and not self.slice_index.group_again:
            return self._expand(events, before_grouping=False)
        return dict(await self.group(session, events)).get(document_id, [])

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
            if self.rolls_up_tenants:
                grouping.add_event(event.tenant_id, event)
            for rule in self._identities:
                if rule.matches(event):
                    for document_id in rule(event):
                        if document_id is not None:
                            grouping.add_event(document_id, event)
            for tag in event.tags or ():
                if type(tag) in self._tag_types:
                    grouping.add_event(plain(tag), event)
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


def rules_of(projection: MultiStreamProjection[Any]) -> Iterator[tuple[type | str, str]]:
    """What each rule is for, and its kind."""
    for rule in projection._identities:
        yield rule.event_type, "IdentityFromStream" if rule.by_stream else "Identity"
    for before, rules in projection._fan_outs.items():
        for rule in rules:
            yield rule.event_type, "FanOutBeforeGrouping" if before else "FanOut"
    for tag_type in projection._tag_types:
        yield f"tag:{tag_type.__module__}.{tag_type.__qualname__}", "IdentityFromTag"
    if projection._groupers:
        yield "custom", "CustomGrouping"
    if projection.shares_documents:
        yield "tenancy", "RollUpByTenant" if projection.rolls_up_tenants else "AcrossTenants"


def projects[F: Callable[..., Any]](method: F) -> F:
    """Mark a method of an `EventProjection` that handles an event."""
    setattr(method, _PROJECTS, True)
    return method


def is_projecting(method: object) -> bool:
    return hasattr(method, _PROJECTS)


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

    A document that a method stores is written once the events that were read together are handled. Set
    `tracks_documents` if a method for a later event has to load it. Documents built from events that way are usually
    better off as a `SingleStreamProjection` or `MultiStreamProjection`.
    """

    tracks_documents: bool = False
    """Whether `session.load` returns what methods have stored for earlier events, which takes more memory."""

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
        if is_projecting(method):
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
    raise_side_effects: Callable[[DocumentSession, EventSlice[T]], Awaitable[None]] | None = None
    version: int = 1
    gate_side_effects_behind_prior_version: bool = True
    natural_keys: NaturalKeys = field(default_factory=NaturalKeys)
    start_from: StartFrom = FROM_BEGINNING
    include_archived_events: bool = False
    stream_type: type[BaseModel] | None = None
    is_global: bool = False
    """Whether the streams belong to all tenants."""
    batch_size: int | None = None
    schema_objects: Sequence[sa.Table | str] = ()
    shard_count: int = 1
    rebuild_strategy: RebuildStrategy = RebuildStrategy.BY_SEQUENCE
    rebuild_page_size: int = 100

    @property
    def event_types(self) -> list[type]:
        return [*self.aggregator.handled_types, *(self.grouping.event_types if self.grouping else [Archived])]

    def handles(self, event: Event[Any]) -> bool:
        """Whether an event concerns the document. `Archived` always concerns one that is built from a stream."""
        return self.aggregator.handles(event) or (self.grouping is None and isinstance(event.data, Archived))

    @property
    def can_park(self) -> bool:
        """Whether one document can be set aside, because its events can be found again."""
        return self.identity_access is not IdentityAccess.SCAN_ONLY

    @property
    def identity_access(self) -> IdentityAccess:
        return IdentityAccess.SINGLE_STREAM if self.grouping is None else self.grouping.identity_access

    def teardown_documents(self) -> list[type[BaseModel]]:
        return [self.aggregate_type]


class CompositeProjection(Projection):
    """Runs several projections together, in stages. Get one from `ProjectionRegistry.composite`.

    All of them have applied the same events at any time. Those of a later stage see what the earlier ones have stored,
    and can handle `Updated[Order]` and `ProjectionDeleted[Order]`, which tell them what happened to the documents
    of aggregates. These events come before all stored ones.
    """

    def __init__(self, name: str, registry: ProjectionRegistry, version: int, *, gate: bool) -> None:
        self._name = name
        self.version = version
        self.gate_side_effects_behind_prior_version = gate
        self._registry = registry
        self._stages: dict[int, list[SingleProjection]] = {}

    @property
    @override
    def name(self) -> str:
        return self._name

    def snapshot(
        self, aggregate: type[BaseModel], *, stage: int = 1, by_tag: type[RootModel[Any]] | None = None
    ) -> None:
        """Keep an aggregate as a document. See `ProjectionRegistry.snapshot`."""
        source = self._registry.snapshot_source(aggregate, ProjectionLifecycle.ASYNC, self.version, by_tag)
        self._add_member(source, stage)

    def add(self, projection: Projection, *, stage: int = 1) -> None:
        """Add any kind of projection. It has the version of the composite projection."""
        if projection.version not in (1, self.version):
            raise ConfigurationError(f"{projection.name} is a part of {self.name}; give that the version instead")
        runnable = self._registry.prepare(
            projection, ProjectionLifecycle.ASYNC, version=self.version, synthetic=stage > 1
        )
        self._add_member(runnable, stage)

    def _add_member(self, member: SingleProjection, stage: int) -> None:
        if isinstance(member, AggregateSource) and member.natural_keys.own:
            raise ConfigurationError(
                f"{member.aggregate_type.__name__} has a natural key, so its projection cannot be a part of"
                f" {self.name}; register it on its own, or use a MappedNaturalKey"
            )
        if member.stream_type is not None:
            raise ConfigurationError(f"{member.name} has a stream_type, so it cannot be a part of {self.name}")
        if member.shard_count != 1:
            raise ConfigurationError(f"{member.name} has a shard_count, so it cannot be a part of {self.name}")
        if isinstance(member, AggregateSource):
            _check_start(self.name, member, self.start_from)
        self._stages.setdefault(stage, []).append(member)

    @property
    def stages(self) -> list[list[SingleProjection]]:
        if not self._stages:
            raise ConfigurationError(f"{self.name} has no projections")
        return [members for _, members in sorted(self._stages.items())]

    @property
    def event_types(self) -> list[type]:
        return [event_type for stage in self.stages for member in stage for event_type in member.event_types]


type SingleProjection = AggregateSource[Any] | EventProjection | TableProjection
type Runnable = SingleProjection | CompositeProjection
"""A projection that stores something."""


def check_batch_size(name: str, size: int | None) -> int | None:
    if size is not None and size < 1:
        raise ConfigurationError(f"the batch_size of {name} must be at least 1")
    return size


def _check_start(name: str, source: AggregateSource[Any], start: StartFrom) -> None:
    if start.kind is StartKind.PRIOR_VERSION and source.version > 1:
        raise ConfigurationError(
            f"{name} cannot start where its prior version is, because the documents of version {source.version} of"
            f" {source.aggregate_type.__name__} are in a new table, and would lack the events before that"
        )


def members_of(projection: Runnable) -> list[SingleProjection]:
    """The parts of a composite projection, or the projection itself."""
    if isinstance(projection, CompositeProjection):
        return [member for stage in projection.stages for member in stage]
    return [projection]


class ProjectionRegistry:
    """The projections of a store."""

    def __init__(self, options: StoreOptions, documents: DocumentRegistry, events: EventRegistry) -> None:
        self._options = options
        self._documents = documents
        self._events = events
        self._aggregates: dict[type[BaseModel], AggregateSource[Any]] = {}
        self._names: set[str] = set()
        self.inline: list[SingleProjection] = []
        """What runs with every save, in the order of registration."""
        self.asynchronous: list[Runnable | Subscription] = []
        """What the daemon runs."""

    def snapshot(
        self,
        aggregate: type[BaseModel],
        lifecycle: SnapshotLifecycle,
        *,
        version: int = 1,
        by_tag: type[RootModel[Any]] | None = None,
        start_from: StartFrom = FROM_BEGINNING,
        include_archived_events: bool = False,
        batch_size: int | None = None,
        shard_count: int = 1,
        rebuild_strategy: RebuildStrategy = RebuildStrategy.BY_SEQUENCE,
        is_global: bool = False,
    ) -> None:
        """Keep an aggregate as a document, which can be loaded and queried like any other.

        Call this before anything uses the aggregate, and before `store.documents.register` if it needs an alias or
        indexes. Streams that already exist get their document when a relevant event is next appended to them.

        Raise the `version` when the aggregate changes, to build new documents next to those of the deployed version.

        There is one document for each stream, or else for each tag of the type `by_tag`, whose value is then its id::

            store.events.register_tag(RoomNumber, "room")
            store.projections.snapshot(Room, SnapshotLifecycle.INLINE, by_tag=RoomNumber)

        If it is async, `start_from` says which events are the first, and `include_archived_events` whether it also
        handles those of streams that have been archived in the meantime. `batch_size` is the most events in one
        transaction, if not as many as `DaemonOptions.batch_size` says. `shard_count` lets several processes share the
        work; see `Projection.shard_count`. `rebuild_strategy` says how `ProjectionDaemon.rebuild` works.

        In a multi-tenant store, `is_global` lets all tenants share the streams and documents of this aggregate. See
        `add`.
        """
        source = self.snapshot_source(
            aggregate,
            ProjectionLifecycle[lifecycle.name],
            version,
            by_tag,
            start_from,
            archived=include_archived_events,
            batch_size=batch_size,
            shard_count=shard_count,
            rebuild_strategy=rebuild_strategy,
            is_global=is_global,
        )
        self._schedule(source, lifecycle)

    def live_stream_aggregation(self, aggregate: type[BaseModel], *, is_global: bool = False) -> None:
        """Announce an aggregate that is only built when it is asked for, and never stored.

        That is not required, but it finds mistakes at once, and lets the aggregate be `is_global`; see `add`.
        """
        self.snapshot_source(aggregate, ProjectionLifecycle.LIVE, 1, is_global=is_global)

    def add(self, projection: Projection, lifecycle: ProjectionLifecycle, *, is_global: bool = False) -> None:
        """Run a projection. The rules for `snapshot` apply to its documents as well.

        In a multi-tenant store, a `SingleStreamProjection` can be `is_global`. Sessions of all tenants then share its
        streams and documents. To that end, every stream that gets one of its events, or was started for its aggregate,
        is stored for `DEFAULT_TENANT`. So do not use these events in other streams. An inline projection still sees
        which tenant has appended an event, but stored events do not tell. Methods that only take the id of a stream,
        such as `fetch_stream` and `archive_stream`, need ``session.for_tenant(DEFAULT_TENANT)``.
        """
        source = self.prepare(projection, lifecycle, version=projection.version, is_global=is_global)
        self._schedule(source, lifecycle)

    def composite(
        self,
        name: str,
        *,
        version: int = 1,
        gate_side_effects_behind_prior_version: bool = True,
        start_from: StartFrom = FROM_BEGINNING,
        include_archived_events: bool = False,
        batch_size: int | None = None,
    ) -> CompositeProjection:
        """Let the daemon run several projections together. Add them to the result.

        The name must be the same as in .NET if both run it. The other settings apply to all parts; see `Projection`.
        """
        _check_version(name, version)
        self._claim(name)
        composite = CompositeProjection(name, self, version, gate=gate_side_effects_behind_prior_version)
        composite.start_from = start_from
        composite.include_archived_events = include_archived_events
        composite.batch_size = check_batch_size(name, batch_size)
        self.asynchronous.append(composite)
        return composite

    def snapshot_source(
        self,
        aggregate: type[BaseModel],
        lifecycle: ProjectionLifecycle,
        version: int,
        by_tag: type[RootModel[Any]] | None = None,
        start_from: StartFrom = FROM_BEGINNING,
        *,
        archived: bool = False,
        batch_size: int | None = None,
        shard_count: int = 1,
        rebuild_strategy: RebuildStrategy = RebuildStrategy.BY_SEQUENCE,
        is_global: bool = False,
    ) -> AggregateSource[Any]:
        """Register an aggregate, without deciding what runs it."""
        if issubclass(aggregate, Projection):
            raise ConfigurationError(f"{aggregate.__name__} is a projection, so use add({aggregate.__name__}(), ...)")
        grouping: MultiStreamProjection[Any] | None = None
        if by_tag is not None:
            grouping = MultiStreamProjection()
            grouping.identity_from_tag(by_tag)
        source = AggregateSource(
            aggregate.__name__,
            aggregate,
            aggregator_for(aggregate),
            lifecycle,
            grouping,
            version=version,
            start_from=start_from,
            include_archived_events=archived,
            is_global=is_global,
            batch_size=check_batch_size(aggregate.__name__, batch_size),
            shard_count=shard_count,
            rebuild_strategy=rebuild_strategy,
        )
        self._check_shard_count(source, lifecycle)
        return self._add_aggregate(source, None, synthetic=False)

    def prepare(
        self,
        projection: Projection,
        lifecycle: ProjectionLifecycle,
        *,
        version: int,
        synthetic: bool = False,
        is_global: bool = False,
    ) -> SingleProjection:
        """Register a projection, without deciding what runs it. Only some can receive synthetic events."""
        _check_version(projection.name, version)
        check_batch_size(projection.name, projection.batch_size)
        if projection.rebuild_page_size < 1:
            raise ConfigurationError(f"the rebuild_page_size of {projection.name} must be at least 1")
        if is_global and not isinstance(projection, SingleStreamProjection):
            raise ConfigurationError(f"{projection.name} cannot be global; only a SingleStreamProjection can")
        if not isinstance(projection, SingleStreamProjection | MultiStreamProjection) and projection.shard_count != 1:
            raise ConfigurationError(f"{projection.name} cannot have a shard_count, because it builds no aggregates")
        if projection.stream_type is not None and lifecycle is not ProjectionLifecycle.ASYNC:
            raise ConfigurationError(f"{projection.name} must be async, because it has a stream_type")
        match projection:
            case TableProjection():
                if lifecycle is ProjectionLifecycle.LIVE:
                    raise ConfigurationError(f"{projection.name} cannot be live, because it builds no aggregate")
                projection.prepare(self._options)
                _check_synthetic(projection.name, projection.event_types, synthetic=synthetic)
                self._claim(projection.name)
                self._events.register_missing(projection.event_types)
                return projection
            case EventProjection():
                if lifecycle is ProjectionLifecycle.LIVE:
                    raise ConfigurationError(f"{projection.name} cannot be live, because it builds no aggregate")
                handlers = projection.handlers()
                _check_synthetic(projection.name, projection.event_types, synthetic=synthetic)
                self._claim(projection.name)
                self._events.register_missing(
                    handler.rule.event_type for handler in handlers if _is_event(handler.rule.event_type)
                )
                self._documents.expect(projection.teardown_documents())
                return projection
            case SingleStreamProjection() | MultiStreamProjection():
                model: type[BaseModel] = projection.aggregate_type
                grouping = projection if isinstance(projection, MultiStreamProjection) else None
                if grouping and lifecycle is ProjectionLifecycle.LIVE:
                    raise ConfigurationError(f"{projection.name} cannot be live, because it has many streams")
                source = AggregateSource(
                    projection.name,
                    model,
                    Aggregator(
                        model,
                        projection,
                        code=projection.explicit_code(),
                        enrich=projection.enrich if projection.enriches else None,
                        enriched_types=projection.enriched_types,
                        annotate=projection.annotate,
                    ),
                    lifecycle,
                    grouping,
                    type(projection),
                    projection.raise_side_effects if projection.has_side_effects else None,
                    version,
                    projection.gate_side_effects_behind_prior_version,
                    start_from=projection.start_from,
                    include_archived_events=projection.include_archived_events,
                    stream_type=projection.stream_type,
                    is_global=is_global,
                    schema_objects=projection.schema_objects,
                    batch_size=projection.batch_size,
                    shard_count=projection.shard_count,
                    rebuild_strategy=projection.rebuild_strategy,
                    rebuild_page_size=projection.rebuild_page_size,
                )
                self._check_shard_count(source, lifecycle)
                return self._add_aggregate(source, projection, synthetic=synthetic and grouping is not None)
            case _:
                raise ConfigurationError(f"{projection.name} must derive from one of the projection classes")

    def _check_shard_count(self, source: AggregateSource[Any], lifecycle: ProjectionLifecycle) -> None:
        if check_shard_count(source.name, source.shard_count) == 1:
            return
        if lifecycle is not ProjectionLifecycle.ASYNC:
            raise ConfigurationError(f"{source.name} must be async, because it has a shard_count")
        if self._options.partition_events_by_tenant:
            raise ConfigurationError(f"{source.name} cannot have a shard_count with partition_events_by_tenant=True")
        by_stream = source.identity_access in (IdentityAccess.SINGLE_STREAM, IdentityAccess.STREAM)
        if not by_stream or (source.grouping is not None and source.grouping.slice_index is not None):
            raise ConfigurationError(
                f"{source.name} cannot have a shard_count, because its documents do not have the ids of their streams"
            )

    def subscribe(self, subscription: Subscription) -> None:
        """Let the daemon hand events to a subscription."""
        check_batch_size(subscription.name, subscription.batch_size)
        self._claim(subscription.versioned_name)
        self._events.register_missing(kind for kind in subscription.event_types if _is_event(kind))
        self.asynchronous.append(subscription)

    def _add_aggregate(
        self, source: AggregateSource[Any], projection: Projection | None, *, synthetic: bool
    ) -> AggregateSource[Any]:
        model = source.aggregate_type
        lookups = projection._lookups if isinstance(projection, _AggregateProjection) else ()
        referred: list[Any] = [lookup.model for lookup in lookups]
        for kind in source.aggregator.referenced_types:
            if not any(issubclass(References[each], kind) for each in referred):  # type: ignore[valid-type]
                raise ConfigurationError(f"{source.name} receives {kind.__name__}, but no enrich_with() looks it up")
        _check_version(source.name, source.version)
        if source.lifecycle is ProjectionLifecycle.ASYNC:
            _check_start(source.name, source, source.start_from)
        _check_synthetic(source.name, source.event_types, synthetic=synthetic)
        # What is never stored does not need an id.
        is_nameless = source.lifecycle is ProjectionLifecycle.LIVE and "id" not in model.model_fields
        if source.grouping is None and not is_nameless:
            expected = UUID if self._options.stream_identity is StreamIdentity.GUID else str
            if field_type(model, "id")[0] is not expected:
                raise ConfigurationError(f"{model.__name__}.id must be a {expected.__name__}, as stream ids are")
        if source.grouping is not None and source.is_global:
            raise ConfigurationError(f"{model.__name__} is built from many streams, so it cannot be global")
        if model in self._aggregates:
            raise ConfigurationError(f"{model.__name__} already has a projection")
        keys = read_natural_keys(source.aggregator, model, projection, self._owned_key)
        self._check_natural_keys(source, keys)
        source = replace(source, natural_keys=keys)
        self._claim(source.name)
        if source.lifecycle is not ProjectionLifecycle.LIVE:
            shared = source.is_global or (source.grouping is not None and source.grouping.shares_documents)
            self._documents.project(model, source.version, is_shared=shared)
        if source.grouping is not None:
            source.grouping.check_rules(source.name)
            id_field = self._documents.id_field_of(model)
            if source.grouping.rolls_up_tenants and field_type(model, id_field)[0] is not str:
                raise ConfigurationError(f"{model.__name__}.{id_field} must be a str, as the ids of tenants are")
            for tag_type in source.grouping.tag_types:
                if field_type(tag_type, "root")[0] is not field_type(model, id_field)[0]:
                    raise ConfigurationError(
                        f"{model.__name__}.{id_field} must be a {tag_type.__name__}, or what that holds"
                    )
        self._aggregates[model] = source
        self._events.register_missing(source.aggregator.event_types)
        return source

    def _owned_key(self, owner: type) -> LookupKey:
        for source in self._aggregates.values():
            if owner in (source.aggregate_type, source.projection_type):
                if source.natural_keys.own is None:
                    raise ConfigurationError(f"{owner.__name__} has no NaturalKey, so none can be mapped to it")
                return source.natural_keys.own
        raise ConfigurationError(f"register the projection of {owner.__name__} before those that map its natural key")

    def _check_natural_keys(self, source: AggregateSource[Any], keys: NaturalKeys) -> None:
        name = source.aggregate_type.__name__
        if keys.lookups and source.grouping is not None:
            raise ConfigurationError(f"{name} is built from many streams, so it cannot have a natural key")
        if str in keys.lookups and self._options.stream_identity is StreamIdentity.STRING:
            raise ConfigurationError(
                f"the natural key of {name} cannot be told from a stream id: both are a str; make it a RootModel"
            )
        for lookup in keys.lookups.values():
            if lookup is not keys.own and self._aggregates[lookup.aggregate_type].is_global is not source.is_global:
                raise ConfigurationError(
                    f"{name} uses the key of {lookup.aggregate_type.__name__}, so both must be global, or neither"
                )
        for other in self.natural_keys:
            if keys.own and keys.own.table == other.table:
                raise ConfigurationError(
                    f"{name} and {other.aggregate_type.__qualname__} would keep their natural keys in the same table"
                )

    @property
    def global_aggregates(self) -> list[type[BaseModel]]:
        """Those whose streams belong to all tenants."""
        return [aggregate for aggregate, source in self._aggregates.items() if source.is_global]

    def is_global(self, aggregate_type: str | None, event_types: Iterable[type]) -> bool:
        """Whether a stream belongs to all tenants, because of the alias of its aggregate or one of its events."""
        sources = [source for source in self._aggregates.values() if source.is_global]
        if not sources:
            return False
        if aggregate_type in {aggregate_alias(source.aggregate_type) for source in sources}:
            return True
        kinds = tuple(kind for source in sources for kind in source.aggregator.event_types)
        # Any stream can end with `Archived`, so that does not tell, even if one of these aggregates handles it.
        return any(issubclass(event_type, kinds) for event_type in event_types if not issubclass(event_type, Archived))

    @property
    def schema_objects(self) -> list[sa.Table | str]:
        """What the projections need, without that of the store."""
        found: list[sa.Table | str] = []
        for runnable in (*self.inline, *self.asynchronous):
            for member in () if isinstance(runnable, Subscription) else members_of(runnable):
                # Several can use the same.
                found += [each for each in member.schema_objects if not any(each is other for other in found)]
        return found

    @property
    def natural_keys(self) -> list[LookupKey]:
        """Those that have a table."""
        return [source.natural_keys.own for source in self._aggregates.values() if source.natural_keys.own]

    def key_of_streams(self, name: str, version: int) -> LookupKey | None:
        """The natural key of the streams that a projection builds its documents from: its own, or the first it uses."""
        for source in self._aggregates.values():
            if (source.name, source.version) == (name, version) and source.grouping is None:
                return source.natural_keys.own or next(iter(source.natural_keys.lookups.values()), None)
        return None

    def _schedule(self, projection: SingleProjection, lifecycle: ProjectionLifecycle | SnapshotLifecycle) -> None:
        if lifecycle in (ProjectionLifecycle.INLINE, SnapshotLifecycle.INLINE):
            self.inline.append(projection)
        elif lifecycle in (ProjectionLifecycle.ASYNC, SnapshotLifecycle.ASYNC):
            self.asynchronous.append(projection)

    def find(self, projection: str | type) -> Runnable:
        """A projection that stores something, by its name, its class or the type of its documents."""
        for runnable in (*self.inline, *self.asynchronous):
            if isinstance(runnable, Subscription):
                continue
            if _is_named(runnable, projection):
                return runnable
            if isinstance(runnable, CompositeProjection):
                for member in members_of(runnable):
                    if _is_named(member, projection):
                        raise ConfigurationError(f"{member.name} is a part of {runnable.name}; name that instead")
        raise ConfigurationError(f"there is no inline or async projection for {projection!r}")

    def find_member(self, projection: str | type) -> SingleProjection:
        """Like `find`, but also a part of a composite projection."""
        for runnable in (*self.inline, *self.asynchronous):
            if not isinstance(runnable, Subscription):
                for member in members_of(runnable):
                    if _is_named(member, projection):
                        return member
        raise ConfigurationError(f"there is no inline or async projection for {projection!r}")

    @property
    def stored(self) -> list[tuple[ProjectionLifecycle, Runnable]]:
        """The projections that write something."""
        asynchronous = [each for each in self.asynchronous if not isinstance(each, Subscription)]
        return [
            *((ProjectionLifecycle.INLINE, each) for each in self.inline),
            *((ProjectionLifecycle.ASYNC, each) for each in asynchronous),
        ]

    @property
    def aggregate_types(self) -> list[type[BaseModel]]:
        """What the registered projections of all lifecycles build from events, one type each."""
        return list(self._aggregates)

    def async_builders_of(self, model: type[BaseModel]) -> list[Runnable]:
        """The async projections that store documents of this type, or of one derived from it."""

        def builds(projection: Runnable) -> bool:
            built = [each for member in members_of(projection) for each in member.teardown_documents()]
            return any(issubclass(each, model) or issubclass(model, each) for each in built)

        if not any(builds(projection) for _, projection in self.stored):
            raise ConfigurationError(
                f"no projection says that it stores {model.__name__}, so use store.wait_for_projections()"
            )
        return [each for each in self.asynchronous if not isinstance(each, Subscription) and builds(each)]

    def find_async(self, name: str | type) -> Runnable | Subscription:
        """An async projection or subscription, by its name or class, or by what one of its parts builds."""
        for each in self.asynchronous:
            if isinstance(each, Subscription):
                if name in (each.versioned_name, type(each)):
                    return each
            elif _is_named(each, name) or any(_is_named(member, name) for member in members_of(each)):
                return each
        raise ConfigurationError(f"there is no async projection or subscription for {name!r}")

    def _claim(self, name: str) -> None:
        if name in self._names:
            raise ConfigurationError(f"there is already a projection called {name!r}")
        self._names.add(name)

    def registered_source_of[T: BaseModel](self, aggregate: type[T]) -> AggregateSource[T]:
        """The projection that builds this type, whatever it builds it from."""
        source = self._aggregates.get(aggregate)
        if source is None:
            raise ConfigurationError(f"no registered projection builds {aggregate.__name__}")
        self._events.register_missing(source.aggregator.event_types)
        return source

    def aggregator_of[T: BaseModel](self, aggregate: type[T]) -> Aggregator[T]:
        """What builds an aggregate from events of any streams."""
        source = self._aggregates.get(aggregate)
        aggregator: Aggregator[T] = source.aggregator if source is not None else aggregator_for(aggregate)
        self._events.register_missing(aggregator.event_types)
        return aggregator

    @property
    def typed_ids(self) -> list[tuple[type[RootModel[Any]], type[BaseModel] | None]]:
        """The types that ids of aggregates have of their own, with the aggregate if such an id can name a stream."""
        found: list[tuple[type[RootModel[Any]], type[BaseModel] | None]] = []
        for aggregate, source in self._aggregates.items():
            if value_type := self.typed_id_of(source):
                by_tag = source.grouping is not None and source.grouping.groups_only_by_tag
                found.append((value_type, None if by_tag else aggregate))
        return found

    def typed_id_of(self, source: AggregateSource[Any]) -> type[RootModel[Any]] | None:
        """The type that ids of an aggregate have of their own, if they do."""
        is_live = source.lifecycle is ProjectionLifecycle.LIVE  # and no document, which mapping_for would make it
        name = "id" if is_live else self._documents.mapping_for(source.aggregate_type).id_field
        field = source.aggregate_type.model_fields.get(name)
        return value_type_of(field.annotation) if field is not None else None

    @property
    def grouping_tags(self) -> dict[type[RootModel[Any]], str]:
        """The types of the tags that projections need, each with the name of one that does."""
        return {
            tag_type: source.name
            for source in self._aggregates.values()
            if source.grouping is not None
            for tag_type in source.grouping.tag_types
        }

    def check_key_is_registered(self, aggregate: type[BaseModel], key_type: type) -> None:
        """Refuse a natural key of an aggregate without a projection: nobody would have written it with the events."""
        is_id = key_type is (UUID if self._options.stream_identity is StreamIdentity.GUID else str)
        if aggregate not in self._aggregates and not is_id and (name := find_key_field(aggregate, key_type)):
            raise ConfigurationError(
                f"the natural key {aggregate.__name__}.{name} is only stored if {aggregate.__name__} has a projection;"
                f" register it, for example with store.projections.live_stream_aggregation({aggregate.__name__})"
            )

    def source_of[T: BaseModel](self, aggregate: type[T], *, grouped: bool = False) -> AggregateSource[T]:
        """How to build an aggregate. One that is not registered is built from its stream whenever it is needed.

        Those that are built from many streams are refused, unless they may be `grouped`.
        """
        source = self._aggregates.get(aggregate)
        if source is None:
            source = AggregateSource(aggregate.__name__, aggregate, aggregator_for(aggregate), ProjectionLifecycle.LIVE)
        elif source.grouping is not None and not grouped:
            raise ConfigurationError(f"{aggregate.__name__} is built from many streams; load it as a document instead")
        self._events.register_missing(source.aggregator.event_types)
        return source


def _is_named(runnable: Runnable, name: str | type) -> bool:
    if isinstance(name, str):
        return runnable.name == name
    if isinstance(runnable, AggregateSource):
        return name in (runnable.aggregate_type, runnable.projection_type)
    return type(runnable) is name


def _check_version(name: str, version: int) -> None:
    if version < 1:
        raise ConfigurationError(f"the version of {name} must be at least 1")


def _check_synthetic(name: str, event_types: Iterable[type], *, synthetic: bool) -> None:
    for event_type in event_types:
        if issubclass(event_type, SyntheticEvent) and not synthetic:
            raise ConfigurationError(
                f"{name} cannot receive {event_type.__name__}; only the later stages of a composite projection do, and"
                " not those that build a document from one stream"
            )


def _is_event(value: object) -> bool:
    return isinstance(value, type) and issubclass(value, BaseModel) and value is not BaseModel
