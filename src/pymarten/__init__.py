"""Marten for Python: a document database and event store on PostgreSQL."""

from pymarten.documents.expressions import fields
from pymarten.documents.mapping import Concurrency, Index, Int64
from pymarten.documents.query import DocumentMetadata, Page, Query
from pymarten.errors import (
    ArchivedStreamError,
    ConcurrencyError,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentNotFoundError,
    DocumentVersionError,
    EmptyEventStreamError,
    MartenError,
    MultipleDocumentsError,
    NoDocumentError,
    ProjectionsBehindError,
    SchemaMismatchError,
    SerializationError,
    StreamAlreadyExistsError,
    StreamLockedError,
    StreamVersionError,
    UnknownEventTypeError,
)
from pymarten.events.aggregation import applies
from pymarten.events.daemon import DaemonMode, DaemonOptions, ProjectionDaemon, ProjectionProgress
from pymarten.events.model import Event, NewEvent, StreamState
from pymarten.events.operations import EventStream
from pymarten.events.projections import (
    EventGrouping,
    EventProjection,
    MultiStreamProjection,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    projects,
)
from pymarten.options import (
    DEFAULT_TENANT,
    AutoCreate,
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
    "AutoCreate",
    "Casing",
    "Concurrency",
    "ConcurrencyError",
    "ConfigurationError",
    "DaemonMode",
    "DaemonOptions",
    "DocumentAlreadyExistsError",
    "DocumentMetadata",
    "DocumentNotFoundError",
    "DocumentSession",
    "DocumentStore",
    "DocumentVersionError",
    "EmptyEventStreamError",
    "EnumStorage",
    "Event",
    "EventGrouping",
    "EventProjection",
    "EventStream",
    "Index",
    "Int64",
    "JsonOptions",
    "MartenError",
    "MultiStreamProjection",
    "MultipleDocumentsError",
    "NewEvent",
    "NoDocumentError",
    "Page",
    "ProjectionDaemon",
    "ProjectionLifecycle",
    "ProjectionProgress",
    "ProjectionsBehindError",
    "Query",
    "QuerySession",
    "SchemaMismatchError",
    "SerializationError",
    "SingleStreamProjection",
    "SnapshotLifecycle",
    "StoreOptions",
    "StreamAlreadyExistsError",
    "StreamIdentity",
    "StreamLockedError",
    "StreamState",
    "StreamVersionError",
    "TenancyStyle",
    "UnknownEventTypeError",
    "applies",
    "fields",
    "projects",
]
