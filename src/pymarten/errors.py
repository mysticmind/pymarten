"""Every error PyMarten raises on purpose derives from `MartenError`."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any
from uuid import UUID

from pydantic import BaseModel, RootModel

if TYPE_CHECKING:
    import psycopg

    from pymarten.events.tags import TagQuery

type StreamId = UUID | str


class MartenError(Exception):
    """Base class for PyMarten errors."""


class ConfigurationError(MartenError):
    """The store options are invalid, or used in a way they do not allow."""


NO_PARTITION = "There is no partition for tenant {!r}. Add it with store.storage.add_tenants()."


class UnknownTenantError(MartenError):
    """No database is known for a tenant, or no partition."""

    def __init__(self, tenant: str, missing: str = "There is no database for tenant {!r}.") -> None:
        super().__init__(missing.format(tenant))
        self.tenant = tenant


class DisabledTenantError(MartenError):
    """A tenant has been disabled, so that it cannot be used for now."""

    def __init__(self, tenant: str) -> None:
        super().__init__(f"Tenant {tenant!r} is disabled.")
        self.tenant = tenant


class DefaultTenantError(ConfigurationError):
    """With `StoreOptions.allow_default_tenant=False`, sessions and bulk inserts need a tenant of their own."""

    def __init__(self) -> None:
        super().__init__("this store does not allow the default tenant, so give the session another one")


class WrongDatabaseError(MartenError):
    """A tenant is not in the database that a session or store is for, as far as this process knows."""

    def __init__(self, tenant: str, database: str) -> None:
        super().__init__(
            f"Tenant {tenant!r} is not known to be in database {database!r}. Open a session of the MultiDatabaseStore"
            " for it."
        )
        self.tenant = tenant
        self.database = database


class ShardCountError(ConfigurationError):
    """The documents of a projection were built with another `shard_count`."""


class RebuildIncompleteError(MartenError):
    """A rebuild by identity has not finished, here or in .NET, so some documents have events that others lack."""

    def __init__(self, name: str) -> None:
        super().__init__(
            f"a rebuild of {name} was started and has not finished, so its documents are incomplete. Resume it,"
            " or rebuild the projection anew"
        )


class RebuildReplacedError(MartenError):
    """Somebody else has started a rebuild anew, abandoned it, or brought it to its end."""

    def __init__(self, name: str) -> None:
        super().__init__(f"the rebuild of {name} was finished, abandoned or started anew by somebody else")


class ProjectionDefinitionChangedError(MartenError):
    """A projection has changed, but not its version, and `DefinitionTracking.REFUSE` keeps it from running."""

    def __init__(self, name: str, reason: str) -> None:
        super().__init__(reason)
        self.name = name


class SchemaMismatchError(MartenError):
    """The database does not have the schema these store options need."""


class SchemaMigrationError(MartenError):
    """The database could not be changed to the schema these store options need, and is as it was."""


class SerializationError(MartenError):
    """A value could not be written to, or read from, its stored JSON."""


class UnknownEventTypeError(MartenError):
    """A stored event has a type that is not registered with the store."""

    def __init__(self, type_name: str) -> None:
        super().__init__(f"Unknown event type {type_name!r}. Register it with store.events.register().")
        self.type_name = type_name


class EventNotFoundError(MartenError):
    """An event that should be changed does not exist, or belongs to another tenant."""

    def __init__(self, sequence: int) -> None:
        super().__init__(f"There is no event with the sequence number {sequence}.")
        self.sequence = sequence


class EmptyEventStreamError(MartenError):
    """A stream cannot be started without events."""

    def __init__(self, stream_id: StreamId) -> None:
        super().__init__(f"Stream {str(stream_id)!r} cannot be started without events.")
        self.stream_id = stream_id


class StreamTypeMissingError(MartenError):
    """With `StoreOptions.mandatory_stream_types`, streams can only be started for an aggregate."""

    def __init__(self, stream_id: StreamId) -> None:
        super().__init__(
            f"Stream {str(stream_id)!r} does not exist, and can only be started with"
            " session.events.start_stream(..., aggregate=...)."
        )
        self.stream_id = stream_id


class StreamAlreadyExistsError(MartenError):
    """A stream was started with an id that is already in use."""

    def __init__(self, stream_id: StreamId) -> None:
        super().__init__(
            f"Stream {str(stream_id)!r} already exists. Add events to it with session.events.append() or"
            " fetch_for_writing(), or start one with another id."
        )
        self.stream_id = stream_id


class ConcurrencyError(MartenError):
    """Another save changed the same data first. Load it again and retry."""


class StreamVersionError(ConcurrencyError):
    """A stream was not at the version an append needed. The id can be a natural key, if that was used to find it."""

    def __init__(self, stream_id: StreamId | int, expected: int | None = None, actual: int | None = None) -> None:
        versions = "" if actual is None else f" It is at version {actual}, not {expected}."
        super().__init__(f"Another save changed stream {str(stream_id)!r} first.{versions}")
        self.stream_id = stream_id
        self.expected = expected
        self.actual = actual
        """The version of the stream now, 0 without a stream, and `None` if that is not known."""


class TagConcurrencyError(ConcurrencyError):
    """The events that a decision was based on have changed. Fetch the boundary again and retry."""

    def __init__(
        self,
        query: TagQuery,
        last_sequence: int,
        conflicting_tags: Sequence[RootModel[Any]] = (),
        conflicting_sequence: int | None = None,
        conflicting_event_type: str | None = None,
    ) -> None:
        tags = " and ".join(map(repr, conflicting_tags)) or repr(query)
        if conflicting_sequence is not None:
            problem = f"An event with {tags} ({conflicting_event_type}, sequence {conflicting_sequence}) was appended"
        else:
            problem = f"The events with {tags} have changed"
        super().__init__(f"{problem} after sequence {last_sequence}.")
        self.query = query
        self.last_sequence = last_sequence
        """The last event that the decision was based on, or 0."""
        self.conflicting_tags = tuple(conflicting_tags)
        """Those tags of the query that others have used in the meantime."""
        self.conflicting_sequence = conflicting_sequence
        """The first event that was appended in the meantime, if that is the reason."""
        self.conflicting_event_type = conflicting_event_type


class AmbiguousTagError(MartenError):
    """The tags of an event name several streams that it could belong to."""

    def __init__(self, event_type: type[BaseModel], candidates: Sequence[RootModel[Any]]) -> None:
        super().__init__(
            f"{event_type.__name__} could belong to the stream of {' or '.join(map(repr, candidates))}; register one of"
            " these tag types with primary=True, or append the event to a stream yourself"
        )
        self.event_type = event_type
        self.candidates = tuple(candidates)


class StreamLockedError(ConcurrencyError):
    """Another session holds the stream for exclusive writing."""

    def __init__(self, stream_id: StreamId) -> None:
        super().__init__(f"Stream {str(stream_id)!r} is locked by another session.")
        self.stream_id = stream_id


class SnapshotWithoutStreamError(MartenError):
    """An async snapshot is stored, but its stream is gone, so neither the snapshot nor a new aggregate is right.

    This is how `store.clean.delete_all_event_data()` leaves them. Delete the document, or restore the stream.
    """

    def __init__(self, aggregate_type: type[BaseModel], stream_id: StreamId) -> None:
        super().__init__(
            f"The snapshot of {aggregate_type.__name__} {str(stream_id)!r} exists, but its stream does not. Delete the"
            " document, or restore the stream."
        )
        self.aggregate_type = aggregate_type
        self.stream_id = stream_id


class ArchivedStreamError(MartenError):
    """Events cannot be appended to an archived stream."""

    def __init__(self, stream_id: StreamId) -> None:
        super().__init__(f"Stream {str(stream_id)!r} is archived.")
        self.stream_id = stream_id


class DuplicateNaturalKeyError(MartenError):
    """An event gives a stream a natural key that another active stream has. Nothing was saved."""

    def __init__(
        self, aggregate_type: type[BaseModel], key: object, existing_stream_id: StreamId, claiming_stream_id: StreamId
    ) -> None:
        super().__init__(
            f"Stream {str(claiming_stream_id)!r} cannot have the natural key {key!r} of {aggregate_type.__name__},"
            f" because stream {str(existing_stream_id)!r} has it."
        )
        self.aggregate_type = aggregate_type
        self.key = key
        """The plain value, even if the key has a type of its own."""
        self.existing_stream_id = existing_stream_id
        self.claiming_stream_id = claiming_stream_id


class ProjectionsBehindError(MartenError, TimeoutError):
    """The async projections did not reach the last event in time."""

    def __init__(self, target: int, behind: dict[str, int]) -> None:
        positions = ", ".join(f"{name} at {position}" for name, position in behind.items())
        super().__init__(f"Async projections did not reach event {target} in time: {positions}. Is a daemon running?")
        self.target = target
        self.behind = behind


class CompactingTooEarlyError(MartenError):
    """Async projections or subscriptions have not seen the events yet that compacting would delete."""

    def __init__(self, stream_id: StreamId, sequence: int, behind: dict[str, int]) -> None:
        positions = ", ".join(f"{name} at {position}" for name, position in behind.items())
        super().__init__(
            f"Stream {str(stream_id)!r} cannot be compacted until all have read event {sequence}: {positions}"
        )
        self.stream_id = stream_id
        self.behind = behind


class EventMigrationError(MartenError):
    """The events of a tenant could not be copied into another event store."""


class OpenSkipError(MartenError):
    """Compacting would delete events that async projections may have missed, before a daemon has looked for them."""

    def __init__(self, stream_id: StreamId, sequences: Sequence[int], starting: int, ending: int) -> None:
        super().__init__(
            f"Stream {str(stream_id)!r} cannot be compacted yet: its events {', '.join(map(str, sequences))} may have"
            f" been committed after daemons had gone from {starting} to {ending} without them. A daemon stops looking"
            " for such events after the time set by LateEventDetection.window"
        )
        self.stream_id = stream_id
        self.sequences = tuple(sequences)


class ParkedLimitReachedError(MartenError):
    """So many documents of a projection failed that the projection itself must be wrong. It stops instead."""

    def __init__(self, projection: str, reason: str) -> None:
        super().__init__(f"{projection} {reason}. Fix it, or replay or discard what is parked.")
        self.projection = projection


class ProjectionRunningElsewhereError(MartenError):
    """Another process runs a projection, so this one cannot change its documents."""

    def __init__(self, projection: str) -> None:
        super().__init__(f"Another process runs {projection}. Do this there, or stop its daemon first.")
        self.projection = projection


class DocumentAlreadyExistsError(MartenError):
    """A document was inserted with an id, or another unique value, that is already in use."""

    def __init__(self, model: type[BaseModel], document_id: object, constraint: str | None = None) -> None:
        reason = f"breaks the unique index {constraint}" if constraint else f"{str(document_id)!r} already exists"
        super().__init__(f"{model.__name__} {reason}.")
        self.model = model
        self.document_id = document_id


class DocumentNotFoundError(MartenError):
    """A document was updated that does not exist."""

    def __init__(self, model: type[BaseModel], document_id: object) -> None:
        super().__init__(f"{model.__name__} {str(document_id)!r} does not exist.")
        self.model = model
        self.document_id = document_id


class DocumentVersionError(ConcurrencyError):
    """A document was not at the version a save needed."""

    def __init__(self, model: type[BaseModel], document_id: object) -> None:
        super().__init__(f"Another save changed {model.__name__} {str(document_id)!r} first.")
        self.model = model
        self.document_id = document_id


class NoDocumentError(MartenError):
    """A query that needs exactly one result has none."""

    def __init__(self, model: type[BaseModel]) -> None:
        super().__init__(f"The query for {model.__name__} has no result.")


class MultipleDocumentsError(MartenError):
    """A query that needs at most one result has more."""

    def __init__(self, model: type[BaseModel]) -> None:
        super().__init__(f"The query for {model.__name__} has more than one result.")


class SessionUnusableError(MartenError):
    """A session that keeps one transaction cannot go on, because something in it failed before.

    That is the `__cause__`. Open another session and do everything again: what this one has read may be outdated.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(f"This session cannot be used any more, because {reason}. Open another one.")


_TEMPORARY = frozenset(
    {
        "40000",  # transaction_rollback
        "40P01",  # deadlock_detected
        "53000",  # insufficient_resources
        "53100",  # disk_full
        "53200",  # out_of_memory
        "53300",  # too_many_connections
        "53400",  # configuration_limit_exceeded
        "55000",  # object_not_in_prerequisite_state
        "55006",  # object_in_use
        "55P03",  # lock_not_available
        "57P03",  # cannot_connect_now
        "58000",  # system_error
        "58030",  # io_error
    }
)


def is_temporary(error: psycopg.Error) -> bool:
    """Whether PostgreSQL says that it could not do something for now."""
    return error.sqlstate in _TEMPORARY
