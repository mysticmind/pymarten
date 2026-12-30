"""Where projections and subscriptions begin."""

from dataclasses import dataclass
from datetime import datetime
from enum import Enum, auto
from typing import Self

from pymarten.errors import ConfigurationError


class StartKind(Enum):
    BEGINNING = auto()
    PRESENT = auto()
    FIRST_RUN = auto()
    SEQUENCE = auto()
    TIME = auto()
    AFTER_INLINE = auto()
    PRIOR_VERSION = auto()


@dataclass(frozen=True, slots=True)
class StartFrom:
    """Where a projection or subscription begins. One that has been further than that goes on from there.

    Documents that are built from many events only know those after this place.
    """

    kind: StartKind
    after: int = 0
    since: datetime | None = None
    name: str = ""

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

        The database remembers where that was, also for later versions and rebuilds.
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

    @classmethod
    def after_inline(cls) -> Self:
        """With the events that are appended after the daemon first runs it.

        This is for a projection that was inline before, and has not changed otherwise, so that it need not be rebuilt.
        Stop the processes that still run it inline first.
        """
        return cls(StartKind.AFTER_INLINE)

    @classmethod
    def prior_version(cls, name: str) -> Self:
        """After the last event that the version before this one has handled when this one first runs.

        The database remembers that under this name. Documents of aggregates cannot start there, because each version
        has documents of its own, which would lack all that was before.
        """
        return cls(StartKind.PRIOR_VERSION, name=name)


FROM_BEGINNING = StartFrom.beginning()


class RebuildStrategy(Enum):
    """In which order `ProjectionDaemon.rebuild` goes through the events of a projection."""

    BY_SEQUENCE = auto()
    """As they were appended, in one transaction. Others see the old documents until it is done."""
    BY_IDENTITY = auto()
    """One document after the other, starting with those that changed last.

    Each is written only once, which is faster for documents with many events. A rebuild that is interrupted can go
    on later. But the old documents are deleted first, and until it is done, some are missing.
    """
