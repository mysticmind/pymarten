"""Marten for Python: a document database and event store on PostgreSQL."""

from pymarten.documents.indexes import FullTextIndex, GinIndex, Index, IndexCasing, IndexMethod, NgramIndex, TextWeight
from pymarten.documents.mapping import CascadeAction, Concurrency, ForeignKey, Int64
from pymarten.documents.patching import Patch
from pymarten.documents.query import DocumentMetadata, Page, Query
from pymarten.documents.search import TextSearch, text_search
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
    ParkedLimitReachedError,
    ProjectionRunningElsewhereError,
    ProjectionsBehindError,
    SchemaMigrationError,
    SchemaMismatchError,
    SerializationError,
    StreamAlreadyExistsError,
    StreamLockedError,
    StreamVersionError,
    UnknownEventTypeError,
)
from pymarten.events.aggregation import applies
from pymarten.events.daemon import DaemonMode, DaemonOptions, ProjectionDaemon, ProjectionProgress
from pymarten.events.flat_tables import FlatTableProjection, RowChanges
from pymarten.events.model import Archived, Event, NewEvent, ProjectionDeleted, StreamState, Updated
from pymarten.events.operations import EventStream
from pymarten.events.parking import ParkedIdentity, ParkedOutcome, ParkedResult
from pymarten.events.projections import (
    CompositeProjection,
    EventGrouping,
    EventProjection,
    MultiStreamProjection,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    projects,
)
from pymarten.events.query import EventQuery, StreamQuery
from pymarten.events.side_effects import EventSlice, MessageBatch, MessageMetadata, MessageOutbox
from pymarten.events.subscriptions import (
    DeadLetterEvent,
    EventRange,
    StartFrom,
    Subscription,
    SubscriptionController,
)
from pymarten.expressions import each, fields
from pymarten.listeners import ChangeListener, ChangeSet, DeletedDocument, SessionListener
from pymarten.metadata import Metadata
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
from pymarten.schema.migration import Migration
from pymarten.schema.storage import MartenStorage
from pymarten.session import DocumentSession, QuerySession, SubscriptionSession, TransactionParticipant
from pymarten.store import DocumentStore

__all__ = [
    "DEFAULT_TENANT",
    "Archived",
    "ArchivedStreamError",
    "AutoCreate",
    "CascadeAction",
    "Casing",
    "ChangeListener",
    "ChangeSet",
    "CompositeProjection",
    "Concurrency",
    "ConcurrencyError",
    "ConfigurationError",
    "DaemonMode",
    "DaemonOptions",
    "DeadLetterEvent",
    "DeletedDocument",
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
    "EventQuery",
    "EventRange",
    "EventSlice",
    "EventStream",
    "FlatTableProjection",
    "ForeignKey",
    "FullTextIndex",
    "GinIndex",
    "Index",
    "IndexCasing",
    "IndexMethod",
    "Int64",
    "JsonOptions",
    "MartenError",
    "MartenStorage",
    "MessageBatch",
    "MessageMetadata",
    "MessageOutbox",
    "Metadata",
    "Migration",
    "MultiStreamProjection",
    "MultipleDocumentsError",
    "NewEvent",
    "NgramIndex",
    "NoDocumentError",
    "Page",
    "ParkedIdentity",
    "ParkedLimitReachedError",
    "ParkedOutcome",
    "ParkedResult",
    "Patch",
    "ProjectionDaemon",
    "ProjectionDeleted",
    "ProjectionLifecycle",
    "ProjectionProgress",
    "ProjectionRunningElsewhereError",
    "ProjectionsBehindError",
    "Query",
    "QuerySession",
    "RowChanges",
    "SchemaMigrationError",
    "SchemaMismatchError",
    "SerializationError",
    "SessionListener",
    "SingleStreamProjection",
    "SnapshotLifecycle",
    "StartFrom",
    "StoreOptions",
    "StreamAlreadyExistsError",
    "StreamIdentity",
    "StreamLockedError",
    "StreamQuery",
    "StreamState",
    "StreamVersionError",
    "Subscription",
    "SubscriptionController",
    "SubscriptionSession",
    "TenancyStyle",
    "TextSearch",
    "TextWeight",
    "TransactionParticipant",
    "UnknownEventTypeError",
    "Updated",
    "applies",
    "each",
    "fields",
    "projects",
    "text_search",
]
