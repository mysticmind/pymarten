"""Every error PyMarten raises on purpose derives from `MartenError`."""

from uuid import UUID

type StreamId = UUID | str


class MartenError(Exception):
    """Base class for PyMarten errors."""


class ConfigurationError(MartenError):
    """The store options are invalid, or used in a way they do not allow."""


class SchemaMismatchError(MartenError):
    """The database does not have the schema these store options need."""


class SerializationError(MartenError):
    """A value could not be written to, or read from, its stored JSON."""


class UnknownEventTypeError(MartenError):
    """A stored event has a type that is not registered with the store."""

    def __init__(self, type_name: str) -> None:
        super().__init__(f"Unknown event type {type_name!r}. Register it with store.events.register().")
        self.type_name = type_name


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
    """A stream was not at the version an append needed."""

    def __init__(self, stream_id: StreamId) -> None:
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
