"""Every error PyMarten raises on purpose derives from `MartenError`."""

from uuid import UUID

from pydantic import BaseModel

type StreamId = UUID | str


class MartenError(Exception):
    """Base class for PyMarten errors."""


class ConfigurationError(MartenError):
    """The store options are invalid, or used in a way they do not allow."""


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


class StreamAlreadyExistsError(MartenError):
    """A stream was started with an id that is already in use."""

    def __init__(self, stream_id: StreamId) -> None:
        super().__init__(f"Stream {str(stream_id)!r} already exists.")
        self.stream_id = stream_id


class ConcurrencyError(MartenError):
    """Another save changed the same data first. Load it again and retry."""


class StreamVersionError(ConcurrencyError):
    """A stream was not at the version an append needed. The id can be a natural key, if that was used to find it."""

    def __init__(self, stream_id: StreamId | int) -> None:
        super().__init__(f"Another save changed stream {str(stream_id)!r} first.")
        self.stream_id = stream_id


class StreamLockedError(ConcurrencyError):
    """Another session holds the stream for exclusive writing."""

    def __init__(self, stream_id: StreamId) -> None:
        super().__init__(f"Stream {str(stream_id)!r} is locked by another session.")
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
