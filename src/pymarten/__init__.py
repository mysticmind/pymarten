"""Marten for Python: a document database and event store on PostgreSQL."""

from pymarten.errors import (
    ArchivedStreamError,
    ConcurrencyError,
    ConfigurationError,
    EmptyEventStreamError,
    MartenError,
    SchemaMismatchError,
    SerializationError,
    StreamAlreadyExistsError,
    StreamLockedError,
    StreamVersionError,
    UnknownEventTypeError,
)
from pymarten.events.aggregation import applies
from pymarten.events.model import Event, NewEvent, StreamState
from pymarten.events.operations import EventStream
from pymarten.options import (
    DEFAULT_TENANT,
    Casing,
    EnumStorage,
    JsonOptions,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
)
from pymarten.session import DocumentSession, QuerySession
from pymarten.store import DocumentStore

__all__ = [
    "DEFAULT_TENANT",
    "ArchivedStreamError",
    "Casing",
    "ConcurrencyError",
    "ConfigurationError",
    "DocumentSession",
    "DocumentStore",
    "EmptyEventStreamError",
    "EnumStorage",
    "Event",
    "EventStream",
    "JsonOptions",
    "MartenError",
    "NewEvent",
    "QuerySession",
    "SchemaMismatchError",
    "SerializationError",
    "StoreOptions",
    "StreamAlreadyExistsError",
    "StreamIdentity",
    "StreamLockedError",
    "StreamState",
    "StreamVersionError",
    "TenancyStyle",
    "UnknownEventTypeError",
    "applies",
]
