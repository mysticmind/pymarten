"""Subscriptions: code of the application that the async daemon hands all events to, in order."""

from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum, auto
from typing import TYPE_CHECKING, Any, Self
from uuid import UUID, uuid7

from pydantic import BaseModel

from pymarten.errors import ConfigurationError
from pymarten.events.base import versioned_name
from pymarten.events.model import Event

if TYPE_CHECKING:
    from pymarten.session import SubscriptionSession


class StartKind(Enum):
    BEGINNING = auto()
    PRESENT = auto()
    FIRST_RUN = auto()
    SEQUENCE = auto()
    TIME = auto()


@dataclass(frozen=True, slots=True)
class StartFrom:
    """Where a subscription begins. One that has been further than that goes on from there."""

    kind: StartKind
    after: int = 0
    since: datetime | None = None

    @classmethod
    def beginning(cls) -> Self:
        """With the first event in the store."""
        return cls(StartKind.BEGINNING)

    @classmethod
    def present(cls) -> Self:
        """With the events that are appended while a daemon runs it. Those of any other time are never seen.

        `ProjectionDaemon.catch_up` does this only the first time, and later goes on from there.
        """
        return cls(StartKind.PRESENT)

    @classmethod
    def first_run(cls) -> Self:
        """With the events that are appended after it runs for the first time.

        The database remembers where that was, also for later versions of the subscription.
        """
        return cls(StartKind.FIRST_RUN)

    @classmethod
    def sequence(cls, after: int) -> Self:
        """With the events after this sequence number."""
        return cls(StartKind.SEQUENCE, after=after)

    @classmethod
    def time(cls, since: datetime) -> Self:
        """With the first event that was appended at this time or later."""
        if since.tzinfo is None:
            raise ConfigurationError("the time to start from needs a time zone")
        return cls(StartKind.TIME, since=since)


@dataclass(frozen=True, slots=True)
class EventRange:
    """The events that a subscription receives at once."""

    sequence_floor: int
    """The sequence number before this range."""
    sequence_ceiling: int
    """The last sequence number that this range covers. It may belong to an event that was filtered out."""
    events: Sequence[Event[Any]]
    """In order, and of all tenants."""


class DeadLetterEvent(BaseModel):
    """A document about an event that was skipped because it could not be processed. .NET uses the same ones."""

    id: UUID
    projection_name: str
    shard_name: str
    timestamp: datetime
    event_sequence: int
    tenant_id: str
    exception_type: str
    exception_message: str


def dead_letter(projection: str, event: Event[Any], error: Exception) -> DeadLetterEvent:
    data_type = event.type_name if event.data is None else type(event.data).__name__
    kind = type(error).__name__
    return DeadLetterEvent(
        id=uuid7(),
        projection_name=projection,
        shard_name="All",
        timestamp=datetime.now(UTC),
        event_sequence=event.sequence,
        tenant_id=event.tenant_id,
        exception_type=kind,
        exception_message=f"Failure to apply event #{event.sequence} Id({event.id}) ({data_type}): {kind}: {error}",
    )


class ChangeListener:
    """Learns when the work on a range of events is saved. Override what you need."""

    async def before_commit(self, session: SubscriptionSession) -> None:
        """Called once the events are processed. The session can still take changes."""

    async def after_commit(self, session: SubscriptionSession) -> None:
        """Called after the changes and the progress were saved. The session can only be read from.

        This is not repeated if the process stops at the wrong moment.
        """


class SubscriptionController:
    """How a subscription reports what went wrong, without giving up the work on the other events."""

    def __init__(self, subscription: Subscription, session: SubscriptionSession, page: EventRange) -> None:
        self._subscription = subscription
        self._session = session
        self._page = page
        self.failure: tuple[Exception, int] | None = None
        """The critical failure, and the last event before it."""

    def record_dead_letter_event(self, event: Event[Any], error: Exception) -> None:
        """Skip an event, and store a `DeadLetterEvent` about it."""
        self._session.store(dead_letter(self._subscription.name, event, error))

    def report_critical_failure(self, error: Exception, last_processed: int) -> None:
        """Stop after the event with this sequence number, and save what was done until then.

        Return right after this. The daemon reports the error, and later tries again with the next event.
        """
        if not self._page.sequence_floor <= last_processed <= self._page.sequence_ceiling:
            raise ConfigurationError(f"event {last_processed} is not in the range that is being processed")
        self.failure = error, last_processed


class Subscription(ABC):
    """Receives events in the background, to do something with them other than building documents::

        class Invoicing(Subscription):
            event_types = (OrderPlaced,)
            start_from = StartFrom.first_run()

            def __init__(self, client: InvoiceClient) -> None:
                self._client = client

            async def process_events(
                self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
            ) -> None:
                for event in page.events:
                    await self._client.send(event.id, event.data)

        store.projections.subscribe(Invoicing(client))

    Progress is saved in one transaction with the changes that were made in the session. If that fails, or
    `process_events` raises an error, the same events come again. So what is done elsewhere must bear repetition.
    """

    version: int = 1
    """Raise this to start anew, as a subscription without progress."""
    event_types: Sequence[type[BaseModel]] = ()
    """Receive only events of these types, or derived from them. Without any, all known types are received."""
    stream_type: type[BaseModel] | None = None
    """Receive only events of streams that were started for this aggregate."""
    include_archived_events: bool = False
    batch_size: int | None = None
    """The most events in one range, if it is not that of the daemon."""
    start_from: StartFrom = StartFrom.beginning()

    @property
    def name(self) -> str:
        """Must be unique in the store. Progress is recorded under this name."""
        return type(self).__name__

    @property
    def versioned_name(self) -> str:
        return versioned_name(self)

    @abstractmethod
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> ChangeListener | None:
        """Handle some events. Return a listener to learn when the changes in the session are saved.

        The session belongs to the default tenant. Use `session.for_tenant` for others.
        """
