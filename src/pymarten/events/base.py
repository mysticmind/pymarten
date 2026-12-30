"""What all projections have in common."""

import re
from collections.abc import Sequence
from typing import NamedTuple, Protocol

import sqlalchemy as sa
from pydantic import BaseModel

from pymarten.events.starting import RebuildStrategy, StartFrom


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
    stream_type: type[BaseModel] | None = None
    """Only handle events of streams that were started for this aggregate: ``start_stream(..., aggregate=Order)``.

    As in .NET, this is for the daemon, so not for inline or live projections, nor for parts of a composite one.
    """

    batch_size: int | None = None
    """The most events that the daemon handles at once, if not as many as `DaemonOptions.batch_size` says."""

    shard_count: int = 1
    """How many parts the daemon runs the projection in, each with a share of the streams: a power of two up to 1024.

    Processes with `DaemonMode.HOT_COLD` can then share the work. This is for async projections whose documents have the
    ids of their streams. Rebuild the projection when you change this.
    """

    rebuild_strategy: RebuildStrategy = RebuildStrategy.BY_SEQUENCE
    """How to rebuild the projection. `BY_IDENTITY` needs an async one whose documents belong to streams or tags."""
    rebuild_page_size: int = 100
    """How many documents such a rebuild builds at once. All of their events are in memory."""

    schema_objects: Sequence[sa.Table | str] = ()
    """Tables and other things that this projection needs for SQL of its own, as in `StoreOptions.schema_objects`."""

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


def shard_name(projection: Versioned, tenant: str | None = None, key: str = "All") -> str:
    """The name under which .NET records progress. With a tenant, it is that of its own events."""
    name = f"{versioned_name(projection)}:{key}"
    return name if tenant is None else f"{name}:{tenant}"


class ShardParts(NamedTuple):
    name: str
    version: int
    shard_key: str | None
    tenant_id: str | None


def parse_shard_name(name: str) -> ShardParts:
    """Take apart `HighWaterMark:acme`, `Orders:All:acme` or `Orders:V2:All:acme`.

    In `Orders:acme`, which .NET can write too, `acme` is a part of the projection, not a tenant.
    """
    if found := _HIGH_WATER.fullmatch(name):
        return ShardParts("HighWaterMark", 1, None, found[1])
    if found := _SHARD.fullmatch(name):
        return ShardParts(found[1], int(found[2] or 1), found[3], found[4])
    return ShardParts(name, 1, None, None)


_HIGH_WATER = re.compile(r"HighWaterMark(?::(.+))?", re.DOTALL)
_SHARD = re.compile(r"([^:]+)(?::V(\d+))?:(?!V\d+:)([^:]+)(?::(.+))?", re.DOTALL)
