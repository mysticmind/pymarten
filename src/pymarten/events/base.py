"""What all projections have in common."""

from typing import Protocol

from pymarten.events.starting import StartFrom


class Projection:
    version: int = 1
    """Raise this to start anew next to the version that is deployed, which goes on with documents of its own.

    Set it on the class. The documents of version 2 and later are in tables of their own, such as `mt_doc_trip_2`, until
    the old ones are no longer needed and can be dropped.
    """
    gate_side_effects_behind_prior_version: bool = True
    """Whether a new version has no side effects for the events that the previous one has handled."""

    start_from: StartFrom = StartFrom.beginning()
    """Which events are the first, if the daemon runs the projection."""
    include_archived_events: bool = False
    """Whether the daemon also handles events of streams that have been archived in the meantime."""

    @property
    def name(self) -> str:
        """Must be unique in the store, and the same as in .NET if both run the projection."""
        return type(self).__name__


class Versioned(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def version(self) -> int: ...


def versioned_name(projection: Versioned) -> str:
    """The name under which progress is recorded, except for the part about shards."""
    return projection.name if projection.version == 1 else f"{projection.name}:V{projection.version}"


def shard_name(projection: Versioned, tenant: str | None = None) -> str:
    """The name under which .NET records progress. With a tenant, it is that of its own events."""
    name = f"{versioned_name(projection)}:All"
    return name if tenant is None else f"{name}:{tenant}"
