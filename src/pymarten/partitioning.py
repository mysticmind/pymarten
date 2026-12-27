"""Splitting the table of a document type into partitions."""

import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum
from itertools import pairwise
from typing import ClassVar

from pymarten.errors import ConfigurationError
from pymarten.metadata import Metadata

_SUFFIX = re.compile(r"[a-z0-9_]+")


class PartitionOwner(Enum):
    """Who decides which partitions there are."""

    STORE = "store"
    """The store. A migration makes them as they are configured."""
    CLOCK = "clock"
    """The store, but the ones of earlier times stay until they are dropped explicitly."""
    TENANTS = "tenants"
    """The store, for the tenants that are registered."""
    OTHERS = "others"
    """Something else, such as pg_partman. The store only creates the table."""


@dataclass(frozen=True, slots=True)
class ListPartitions:
    """Partitions for some values of a field, and one for all others::

        store.documents.register(
            Issue, partition_by=ListPartitions("status", {"new": Status.NEW, "done": [Status.FIXED, Status.REJECTED]})
        )

    The table of ``new`` is `mt_doc_issue_new`. Without `partitions`, something other than the store manages them.
    """

    strategy: ClassVar = "LIST"
    field: str | Metadata
    """A field of the document, or `Metadata.TENANT_ID`, or `Metadata.DELETED`."""
    partitions: Mapping[str, object] | None = None
    """What belongs there, by the ends of their names: a value, or a list of values."""

    def __post_init__(self) -> None:
        _check_names(self.partitions or {})

    @property
    def owner(self) -> PartitionOwner:
        return PartitionOwner.OTHERS if self.partitions is None else PartitionOwner.STORE

    def bounds(self, literal: Callable[[object], str]) -> dict[str, str]:
        """What belongs into each partition, by the end of its name, as PostgreSQL wants it."""
        result = {}
        for name, value in (self.partitions or {}).items():
            values = [value] if isinstance(value, str) or not isinstance(value, Collection) else value
            result[name.lower()] = f"FOR VALUES IN ({', '.join(map(literal, values))})"
        return {**result, "default": "DEFAULT"}


@dataclass(frozen=True, slots=True)
class RangePartitions:
    """Partitions for ranges of a field, and one for what is in none of them::

        store.documents.register(Person, partition_by=RangePartitions("age", {"young": (0, 20), "older": (20, 70)}))

    A range has its first value, but not its last. Without `partitions`, something other than the store manages them.
    """

    strategy: ClassVar = "RANGE"
    field: str | Metadata
    """A field of the document, or `Metadata.TENANT_ID`."""
    partitions: Mapping[str, tuple[object, object]] | None = None
    """The ranges, by the ends of the names of their partitions."""

    def __post_init__(self) -> None:
        _check_names(self.partitions or {})

    @property
    def owner(self) -> PartitionOwner:
        return PartitionOwner.OTHERS if self.partitions is None else PartitionOwner.STORE

    def bounds(self, literal: Callable[[object], str]) -> dict[str, str]:
        ranges = {
            name.lower(): f"FOR VALUES FROM ({literal(first)}) TO ({literal(end)})"
            for name, (first, end) in (self.partitions or {}).items()
        }
        return {**ranges, "default": "DEFAULT"}


@dataclass(frozen=True, slots=True)
class HashPartitions:
    """Partitions that all get about the same number of documents::

        store.documents.register(Customer, partition_by=HashPartitions("id", ["one", "two", "three"]))

    Without `partitions`, something other than the store manages them.
    """

    strategy: ClassVar = "HASH"
    field: str | Metadata
    """A field of the document, or `Metadata.TENANT_ID`."""
    partitions: Sequence[str] | None = None
    """The ends of their names."""

    def __post_init__(self) -> None:
        _check_names(self.partitions or ())

    @property
    def owner(self) -> PartitionOwner:
        return PartitionOwner.OTHERS if self.partitions is None else PartitionOwner.STORE

    def bounds(self, _: Callable[[object], str]) -> dict[str, str]:
        names = self.partitions or ()
        return {name.lower(): f"FOR VALUES WITH (modulus {len(names)}, remainder {i})" for i, name in enumerate(names)}


class Period(Enum):
    """How long the partitions of `RollingPartitions` are. All are in UTC, and weeks start on Monday."""

    HOUR = "h%Y%m%d%H"
    DAY = "d%Y%m%d"
    WEEK = "w%Y%m%d"
    MONTH = "m%Y%m"
    YEAR = "y%Y"

    def start_of(self, moment: datetime) -> datetime:
        moment = moment.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        match self:
            case Period.HOUR:
                return moment
            case Period.DAY:
                return moment.replace(hour=0)
            case Period.WEEK:
                return moment.replace(hour=0) - timedelta(days=moment.weekday())
            case Period.MONTH:
                return moment.replace(hour=0, day=1)
            case Period.YEAR:
                return moment.replace(hour=0, day=1, month=1)

    def move(self, start: datetime, periods: int) -> datetime:
        """The start of the period that is so many periods later, or earlier."""
        match self:
            case Period.HOUR:
                return start + timedelta(hours=periods)
            case Period.DAY:
                return start + timedelta(days=periods)
            case Period.WEEK:
                return start + timedelta(weeks=periods)
            case Period.MONTH:
                years, month = divmod(start.month - 1 + periods, 12)
                return start.replace(year=start.year + years, month=month + 1)
            case Period.YEAR:
                return start.replace(year=start.year + periods)

    def start_in(self, name: str) -> datetime | None:
        """When the period of a partition with this name starts, if it is the name of one."""
        try:
            start = datetime.strptime(name, self.value).replace(tzinfo=UTC)
        except ValueError:
            return None
        return start if start.strftime(self.value) == name and self.start_of(start) == start else None


@dataclass(frozen=True, slots=True)
class RollingPartitions:
    """A partition for each month, or another period, from some time ago until some time from now::

        store.documents.register(Reading, partition_by=RollingPartitions("taken_at", Period.MONTH, ahead=3, behind=12))

    Each migration adds those that are missing. `store.storage.apply_rolling_partitions()` does so too, and drops those
    that have become too old, with all their documents. That is much faster than deleting them one by one, so call it
    regularly. Documents of other times are in a partition for all the rest, and are not dropped.
    """

    strategy: ClassVar = "RANGE"
    owner: ClassVar = PartitionOwner.CLOCK
    field: str
    """A field of the document with a time."""
    period: Period
    ahead: int
    """How many periods there are after the current one. Have at least one, so that no document comes too early."""
    behind: int
    """How many periods to keep before the current one."""
    now: Callable[[], datetime] = lambda: datetime.now(UTC)
    """The clock."""

    def __post_init__(self) -> None:
        if self.ahead < 0 or self.behind < 0:
            raise ConfigurationError("rolling partitions cannot be a negative number of periods ahead or behind")

    @property
    def oldest(self) -> datetime:
        """When the first period starts that is kept."""
        return self.period.move(self.period.start_of(self.now()), -self.behind)

    def bounds(self, literal: Callable[[object], str]) -> dict[str, str]:
        starts = [self.period.move(self.oldest, i) for i in range(self.behind + self.ahead + 2)]
        ranges = {
            start.strftime(self.period.value): f"FOR VALUES FROM ({literal(start)}) TO ({literal(end)})"
            for start, end in pairwise(starts)
        }
        return {**ranges, "default": "DEFAULT"}


@dataclass(frozen=True, slots=True)
class ManagedTenantPartitions:
    """A partition for each tenant, for `StoreOptions.partition_tenants`. Tenants can be added at any time::

        await store.storage.add_tenants(["acme", "globex"])

    What other tenants store is refused with `UnknownTenantError`. The table `mt_tenant_partitions` lists the tenants,
    and .NET can use it as well.
    """

    strategy: ClassVar = "LIST"
    field: ClassVar = Metadata.TENANT_ID
    owner: ClassVar = PartitionOwner.TENANTS
    schema: str | None = None
    """The schema with that table. By default, it is that of the store."""


type Partitions = ListPartitions | RangePartitions | HashPartitions | RollingPartitions | ManagedTenantPartitions


def _check_names(names: Collection[str]) -> None:
    lowered = [name.lower() for name in names]
    if len(set(lowered)) < len(lowered) or "default" in lowered:
        raise ConfigurationError(f"the partitions {', '.join(names)} need different names, other than 'default'")
    for name in lowered:
        if not _SUFFIX.fullmatch(name):
            raise ConfigurationError(f"{name!r} cannot be the name of a partition; use letters, digits and _")


BY_DELETION = ListPartitions(Metadata.DELETED, {"deleted": True})
