"""Splits a projection into shards that share the streams, so that several processes can run it.

A stream belongs to one of 1,024 slices, for good: the first ten bits of the SHA-256 of its id. A shard has a range of
slices, and the range is a part of the name of its progress. All of this is as in .NET Marten, so that daemons on both
sides can share the work.
"""

from dataclasses import dataclass
from hashlib import sha256
from typing import Self
from uuid import UUID

from psycopg import sql

from pymarten.errors import ConfigurationError, StreamId
from pymarten.events.base import Versioned, shard_name

SLICES = 1024


@dataclass(frozen=True, slots=True, order=True)
class SliceRange:
    """The slices of one shard."""

    first: int
    last: int

    @property
    def key(self) -> str:
        """Its part of the name of a shard."""
        return f"{self.first:04}-{self.last:04}"

    @property
    def shard_count(self) -> int:
        return SLICES // (self.last - self.first + 1)

    @classmethod
    def all(cls, count: int) -> list[Self]:
        width = SLICES // count
        return [cls(first, first + width - 1) for first in range(0, SLICES, width)]

    @classmethod
    def of(cls, stream_id: StreamId, count: int) -> Self:
        """The one that has a stream."""
        width = SLICES // count
        first = slice_of(stream_id) // width * width
        return cls(first, first + width - 1)

    def condition(self, *, is_uuid: bool) -> sql.SQL:
        """Whether an event `e` is in one of these streams.

        PostgreSQL knows nothing about how often that is true. In a `case`, it expects every second row to match, and
        reads the events in order until there are enough.
        """
        # All slices of a range have the same first bits. Comparing those needs the hash only once.
        bits = self.shard_count.bit_length() - 1
        digest = "sha256(uuid_send(e.stream_id))" if is_uuid else "sha256(convert_to(e.stream_id, 'UTF8'))"
        parts = [_first_bits(f"get_byte({digest}, 0)", self.first >> 2, min(bits, 8))]
        if bits > 8:
            parts.append(_first_bits(f"get_byte({digest}, 1)", (self.first & 3) << 6, bits - 8))
        # There is nothing in it but numbers and the names of functions.
        return sql.SQL(f"case when {' and '.join(parts)} then true else false end")


def _first_bits(byte: str, value: int, bits: int) -> str:
    return f"{byte} = {value}" if bits == 8 else f"({byte} & {256 - (1 << (8 - bits))}) = {value}"


def slice_of(stream_id: StreamId) -> int:
    """This can never change."""
    digest = sha256(stream_id.bytes if isinstance(stream_id, UUID) else stream_id.encode()).digest()
    return (digest[0] << 2) | (digest[1] >> 6)


def check_shard_count(name: str, count: int) -> int:
    if not 1 <= count <= SLICES or count.bit_count() != 1:
        raise ConfigurationError(f"the shard_count of {name} must be a power of two from 1 to {SLICES}")
    return count


def ranges_of(projection: Versioned) -> list[SliceRange | None]:
    """The parts that a projection is run in. `None` stands for all of it."""
    count = getattr(projection, "shard_count", 1)
    return [None] if count == 1 else [*SliceRange.all(count)]


def range_of(projection: Versioned, identity: object) -> SliceRange | None:
    """The part that has a document, whose id is that of its stream."""
    count = getattr(projection, "shard_count", 1)
    return SliceRange.of(identity, count) if count > 1 and isinstance(identity, UUID | str) else None


def name_of_shard(projection: Versioned, tenant: str | None, slices: SliceRange | None) -> str:
    return shard_name(projection, tenant, "All" if slices is None else slices.key)


def shard_names(projection: Versioned, tenant: str | None = None) -> list[str]:
    """The names of the progress of all its parts."""
    return [name_of_shard(projection, tenant, slices) for slices in ranges_of(projection)]
