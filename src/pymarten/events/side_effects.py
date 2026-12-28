"""What projections do besides building documents: appending events, and publishing messages."""

from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Self
from uuid import UUID

from pydantic import BaseModel

from pymarten.documents.storage import DocumentId
from pymarten.errors import ConfigurationError, StreamId
from pymarten.events.model import Event, NewEvent

if TYPE_CHECKING:
    from pymarten.session import DocumentSession, ProjectionSession


@dataclass(frozen=True, slots=True, kw_only=True)
class MessageMetadata:
    """What a `MessageOutbox` is told about a message."""

    tenant_id: str
    correlation_id: str | None = None
    causation_id: str | None = None
    user_name: str | None = None
    headers: Mapping[str, object] = field(default_factory=dict)

    @classmethod
    def of(cls, event: Event[Any]) -> Self:
        """For a message that one event has caused: its tenant and correlation id."""
        return cls(tenant_id=event.tenant_id, correlation_id=event.correlation_id)


class MessageBatch(ABC):
    """The messages of one transaction."""

    @abstractmethod
    async def publish(self, message: object, metadata: MessageMetadata) -> None:
        """Take a message. It must not be sent yet, because the transaction can still fail."""

    async def before_commit(self, session: DocumentSession) -> None:  # noqa: B027
        """Called when everything else is written. What is stored in the session becomes part of the transaction."""

    async def after_commit(self, session: DocumentSession) -> None:  # noqa: B027
        """Called once the transaction has succeeded. The session can only be read from.

        This is not repeated if the process stops at the wrong moment. To lose no message, store them in
        `before_commit`.
        """


class MessageOutbox(ABC):
    """Sends the messages that projections and sessions publish. Set it as `StoreOptions.message_outbox`::

    class Outbox(MessageOutbox):
        async def create_batch(self, session: DocumentSession) -> MessageBatch:
            return Batch()
    """

    @abstractmethod
    async def create_batch(self, session: DocumentSession) -> MessageBatch:
        """Called when a transaction that has messages is about to be committed.

        If the transaction is repeated, because of a deadlock for instance, there is a new batch.
        """


class EventSlice[T: BaseModel]:
    """A document that a projection has just built, and the events that it applied to do so."""

    def __init__(
        self,
        document_id: DocumentId,
        snapshot: T | None,
        events: Sequence[Event[Any]],
        tenant_id: str,
    ) -> None:
        self.id = document_id
        self.snapshot = snapshot
        """The document as it will be stored, or `None` if it is deleted. It can be changed or replaced."""
        self.events = events
        """The events since the last time, in order."""
        self.tenant_id = tenant_id
        self.raised: list[tuple[StreamId, NewEvent[Any]]] = []
        self.messages: list[tuple[object, MessageMetadata]] = []

    def append_event(self, event: BaseModel | NewEvent[Any], *, stream_id: StreamId | None = None) -> None:
        """Append an event in the same transaction, to the stream with the id of the document or to another one.

        The document is not changed by it now, but when the daemon gets to the event. Make sure that this ends: do not
        append another event in response to that one. Projections that run inline cannot append events.
        """
        if stream_id is None:
            if not isinstance(self.id, UUID | str):
                raise ConfigurationError(f"there is no stream with the id {self.id}; name the one to append to")
            stream_id = self.id
        self.raised.append((stream_id, event if isinstance(event, NewEvent) else NewEvent(event)))

    def publish_message(self, message: object, metadata: MessageMetadata | None = None) -> None:
        """Give a message to `StoreOptions.message_outbox`. Without one, it is discarded.

        Unless there is other metadata, it has the correlation id that all events of the slice share, if they do.
        """
        if metadata is None:
            [shared, *others] = {event.correlation_id for event in self.events} or {None}
            metadata = MessageMetadata(tenant_id=self.tenant_id, correlation_id=None if others else shared)
        self.messages.append((message, metadata))


@dataclass(slots=True)
class SideEffects:
    """The side effects of one transaction."""

    outbox: MessageOutbox | None
    may_append: bool = True
    messages: list[tuple[object, MessageMetadata]] = field(default_factory=list)
    drawn: dict[str, list[int]] = field(default_factory=lambda: defaultdict(list))
    """The sequence numbers that each tenant's events have taken. They need tombstones if the transaction fails."""
    callbacks: list[Callable[[], Awaitable[None]]] = field(default_factory=list)
    """What to call when the transaction is committed."""
    _batch: tuple[MessageBatch, DocumentSession] | None = None

    async def before_commit(self, session: ProjectionSession) -> None:
        """Hand over the messages, and save what the outbox stores in the session."""
        if self.outbox is None or not self.messages:
            return
        batch = await self.outbox.create_batch(session)
        for message, metadata in self.messages:
            await batch.publish(message, metadata)
        await batch.before_commit(session)
        await session.complete()
        self._batch = batch, session

    async def after_commit(self) -> None:
        for callback in self.callbacks:
            await callback()
        if self._batch is not None:
            batch, session = self._batch
            await batch.after_commit(session)
