"""Events, streams and the work waiting to be saved."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID, uuid7

from pydantic import BaseModel, RootModel

from pymarten.errors import StreamId
from pymarten.naming import type_alias


class SyntheticEvent(BaseModel):
    """An event that is never stored. A composite projection passes it from one stage to the next."""


class Updated[T: BaseModel](SyntheticEvent):
    """An earlier stage of a composite projection has written this document."""

    entity: T


class ProjectionDeleted[T: BaseModel](SyntheticEvent):
    """An earlier stage of a composite projection has deleted a document of this type."""

    identity: UUID | str | int | date


class References[T: BaseModel](SyntheticEvent):
    """A document that the event before this one refers to. See `enrich_with` of the projections."""

    entity: T


@dataclass(frozen=True, slots=True, kw_only=True)
class Event[T: BaseModel]:
    """A stored event: its data, and what Marten recorded about it."""

    id: UUID
    sequence: int
    """Position in the whole event store."""
    version: int
    """Position in the stream, from 1."""
    stream_id: Any
    """A `UUID` or a `str`, as `StoreOptions.stream_identity` says. Type checkers accept it for either."""
    type_name: str
    data: T
    timestamp: datetime
    tenant_id: str
    correlation_id: str | None = None
    causation_id: str | None = None
    user_name: str | None = None
    headers: Mapping[str, Any] | None = None
    is_archived: bool = False
    is_skipped: bool = False
    """Whether the daemon was told to pass over this event."""
    aggregate_type: str | None = field(default=None, compare=False)
    """The alias of the aggregate type its stream was started with, if any. Only the daemon tells this, to projections
    and subscriptions."""
    tags: tuple[RootModel[Any], ...] | None = None
    """All tags of the event, or `None` if they were not read. Queries only do that if you ask for it."""
    references: tuple[References[Any], ...] = ()
    """What a projection has looked up for this event. The projection receives them as events of their own."""


def blame(error: Exception, event: Event[Any], doing: str) -> None:
    """Say which event an error is about: to people in a note, and to `blamed_event`."""
    error.add_note(f"while {doing}")
    vars(error).setdefault(_BLAMED, event)


def blamed_event(error: Exception) -> Event[Any] | None:
    """The stored event that an error is about, if that is known."""
    event: Event[Any] | None = vars(error).get(_BLAMED)
    return event if event is not None and event.sequence else None


_BLAMED = "_pymarten_event"


def label(event: Event[Any]) -> str:
    """Names an event in the notes of errors."""
    if isinstance(event.data, SyntheticEvent):
        return type(event.data).__name__
    return f"event {event.sequence} ({event.type_name}), version {event.version} of stream {event.stream_id}"


@dataclass(frozen=True, slots=True, kw_only=True)
class StreamState:
    """A summary of a stream, without its events."""

    id: StreamId
    version: int
    aggregate_type: str | None
    """The alias of the aggregate type the stream was started with, if any."""
    last_timestamp: datetime
    created: datetime
    is_archived: bool
    tenant_id: str
    compacted_version: int = 0
    """The version up to which `compact_stream` has replaced the events by a snapshot, or 0."""


@dataclass(frozen=True, slots=True, kw_only=True)
class NewEvent[T: BaseModel]:
    """An event to append, with metadata of its own. Metadata given here wins over the session's::

    session.events.append(order_id, NewEvent(OrderShipped(carrier="DHL"), headers={"source": "import"}))
    """

    data: T = field(kw_only=False)
    id: UUID = field(default_factory=uuid7)
    timestamp: datetime | None = None
    """By default, the time at which it is given to the session, by `StoreOptions.clock`."""
    correlation_id: str | None = None
    causation_id: str | None = None
    user_name: str | None = None
    headers: Mapping[str, object] = field(default_factory=dict)
    tags: Sequence[RootModel[Any]] = ()
    """Tags of registered types, for example the ids of everything that the event is about."""

    def __post_init__(self) -> None:
        if not isinstance(self.data, BaseModel):
            raise TypeError(f"an event must be a Pydantic model, not {type(self.data).__name__}")


class Archived(BaseModel):
    """Append this event to archive its stream, for instance as the last one of an order that is done.

    A projection that builds a document from the stream does so when it gets to the event. Without one, or before there
    is a document, it is an event like any other.
    """

    reason: str | None = None


class Compacted[T: BaseModel](BaseModel):
    """The event that `compact_stream` leaves in the place of older ones: the aggregate that they resulted in.

    The aggregate continues from the snapshot by itself. Another one that is built from the same stream can handle
    ``Compacted[Order]`` like any event.
    """

    snapshot: T | None
    """Only `None` if an early .NET Marten 10 has compacted a stream whose aggregate was deleted."""
    previous_stream_id: UUID = UUID(int=0)
    previous_stream_key: str | None = ""


@dataclass(frozen=True, slots=True)
class PendingAppend:
    """The events that a session will append to one stream when it is saved."""

    stream_id: StreamId
    events: tuple[NewEvent[Any], ...]
    is_new: bool = field(kw_only=True)
    """Whether `start_stream` was called for it. An append starts the stream too if there is none."""
    tenant_id: str = field(kw_only=True)


@dataclass(slots=True)
class PendingStream:
    """Events to append to one stream when the session is saved."""

    id: StreamId
    events: list[NewEvent[Any]] = field(default_factory=list)
    is_new: bool = False
    aggregate_type: str | None = None
    expected_version: int | None = None
    """The version the stream must have before these events, if that matters."""
    always_enforce_consistency: bool = False
    """Check the version even if there are no events to append."""
    is_open: bool = True
    """False once the session no longer holds this."""
    is_saved: bool = False


def without_stream(data: BaseModel, tenant_id: str = "") -> Event[Any]:
    """An event that was not stored. It has no place in the sequence, so it comes before those that were."""
    return Event(
        id=uuid7(),
        sequence=0,
        version=0,
        stream_id="",
        type_name=type_alias(type(data).__name__),
        data=data,
        timestamp=datetime.now(UTC),
        tenant_id=tenant_id,
    )
