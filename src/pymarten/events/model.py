"""Events, streams and the work waiting to be saved."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid7

from pydantic import BaseModel

from pymarten.errors import StreamId


@dataclass(frozen=True, slots=True, kw_only=True)
class Event[T: BaseModel]:
    """A stored event: its data, and what Marten recorded about it."""

    id: UUID
    sequence: int
    """Position in the whole event store."""
    version: int
    """Position in the stream, from 1."""
    stream_id: StreamId
    type_name: str
    data: T
    timestamp: datetime
    tenant_id: str
    correlation_id: str | None = None
    causation_id: str | None = None
    user_name: str | None = None
    headers: Mapping[str, Any] | None = None
    is_archived: bool = False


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


@dataclass(frozen=True, slots=True)
class PendingEvent:
    data: BaseModel
    id: UUID = field(default_factory=uuid7)
    timestamp: datetime = field(default_factory=lambda: datetime.now(UTC))


@dataclass(slots=True)
class PendingStream:
    """Events to append to one stream when the session is saved."""

    id: StreamId
    events: list[PendingEvent]
    is_new: bool = False
    aggregate_type: str | None = None
