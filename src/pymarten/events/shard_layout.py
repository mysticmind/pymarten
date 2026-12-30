"""Keeps a projection from being run in two different numbers of shards at once, or one after the other."""

import re
from collections.abc import Mapping
from typing import Any

from psycopg import AsyncConnection, sql

from pymarten.errors import RebuildIncompleteError, ShardCountError
from pymarten.events.base import Versioned, versioned_name
from pymarten.events.context import EventStoreContext
from pymarten.events.shards import SliceRange, ranges_of

_FENCE = 9223372036854775807
"""The position of the one shard that a projection would have without ranges, if it has some. Nobody runs it then."""
_REBUILD_FENCE = _FENCE - 1
"""The same while a daemon of .NET rebuilds the projection."""
_RANGE = "[0-9]{4}-[0-9]{4}"


def is_fence(position: int) -> bool:
    """Whether a position is none, but keeps a projection from being run as a single shard."""
    return position >= _REBUILD_FENCE


REPORTED = sql.SQL("coalesce(last_seq_id, 0) < {}").format(sql.Literal(_REBUILD_FENCE))
"""Leaves out the rows that are only fences."""


class ShardLayout:
    """What the shards of a projection have to agree on. Otherwise events would be applied twice."""

    def __init__(self, context: EventStoreContext, projection: Versioned) -> None:
        self._name = projection.name
        self._ranges = [each for each in ranges_of(projection) if each is not None]
        self._prefix = f"{versioned_name(projection)}:"
        self._table = context.table("mt_event_progression")

    async def fence(self, connection: AsyncConnection[Any]) -> None:
        """With ranges, keep others from beginning with a single shard.

        This locks a row until the transaction ends, so that two that begin at once see each other in `check`.
        """
        if not self._ranges:
            return
        query = sql.SQL(
            "insert into {} as p (name, last_seq_id) values (%s, %s) on conflict (name) do update"
            " set last_seq_id = excluded.last_seq_id, last_updated = transaction_timestamp()"
            " where p.last_seq_id = 0"
        ).format(self._table)
        await connection.execute(query, (f"{self._prefix}All", _FENCE))

    async def check(self, connection: AsyncConnection[Any]) -> None:
        """Refuse to go on beside the shards of another number, or while .NET rebuilds the projection."""
        progress = await self._read(connection)
        if _REBUILD_FENCE in progress.values():
            raise RebuildIncompleteError(self._name)
        ours = {each.key for each in self._ranges} or {"All"}
        for key, position in progress.items():
            if key in ours and position != _FENCE:
                continue
            if self._ranges and key == "All" and position == _FENCE:
                continue
            count = len(self._ranges) or 1
            raise ShardCountError(
                f"{self._name} is registered with shard_count={count}, but its documents were built with another"
                f" number of shards: {self._prefix}{key} has progress. The number cannot change in place,"
                " because events would be applied a second time. Rebuild the projection with this configuration,"
                " after it is the same everywhere, give it a new version, or set shard_count back"
            )

    async def _read(self, connection: AsyncConnection[Any]) -> Mapping[str, int]:
        """The progress of the shards of any number, by their part of the name."""
        query = sql.SQL("select name, last_seq_id from {} where last_seq_id > 0 and starts_with(name, %s)")
        rows = await (await connection.execute(query.format(self._table), (self._prefix,))).fetchall()
        found = {name.removeprefix(self._prefix): position for name, position in rows}
        return {key: position for key, position in found.items() if re.fullmatch(f"All|{_RANGE}", key)}

    async def forget_others(self, connection: AsyncConnection[Any]) -> None:
        """Forget the progress of shards of other numbers, for a rebuild. This waits for what they are doing."""
        ours = [f"{self._prefix}{each.key}" for each in self._ranges] or [f"{self._prefix}All"]
        query = sql.SQL(
            "delete from {} where starts_with(name, %(prefix)s) and not name = any(%(ours)s)"
            " and substr(name, char_length(%(prefix)s) + 1) ~ %(keys)s"
        ).format(self._table)
        values = {"prefix": self._prefix, "ours": ours, "keys": f"^(All|{_RANGE})$"}
        await connection.execute(query, values)


async def prior_progress(
    context: EventStoreContext, connection: AsyncConnection[Any], projection: Versioned
) -> int | None:
    """How far the last version before this one has come with all of its shards, if there is one."""
    query = sql.SQL("select name, last_seq_id from {} where starts_with(name, %s)")
    cursor = await connection.execute(query.format(context.table("mt_event_progression")), (f"{projection.name}:",))
    progress = dict(await cursor.fetchall())
    for version in range(projection.version - 1, 0, -1):
        prefix = f"{projection.name}:" if version == 1 else f"{projection.name}:V{version}:"
        single = progress.get(f"{prefix}All")
        parts = {name: at or 0 for name, at in progress.items() if re.fullmatch(re.escape(prefix) + _RANGE, name)}
        if parts and (single is None or single == 0 or is_fence(single)):
            first, last = map(int, next(iter(parts)).removeprefix(prefix).split("-"))
            names = [f"{prefix}{each.key}" for each in SliceRange.all(SliceRange(first, last).shard_count)]
            return min(parts.get(name, 0) for name in names)
        if single is not None:
            return 0 if is_fence(single) else single
    return None


async def check_no_rebuild(context: EventStoreContext, connection: AsyncConnection[Any], name: str) -> None:
    """Refuse to go on beside documents of a rebuild by identity of .NET, which can be interrupted halfway.

    Those that are done have all events, although the progress is still 0. An abandoned rebuild leaves nothing, and the
    side effects of all events would be repeated.
    """
    query = sql.SQL("select from {} where shard_name = %s and status <> 'completed' limit 1")
    cursor = await connection.execute(query.format(context.table("mt_rebuild_plan")), (name,))
    if await cursor.fetchone() is not None:
        raise RebuildIncompleteError(name)


async def forget_rebuild(context: EventStoreContext, connection: AsyncConnection[Any], name: str) -> None:
    """Another rebuild takes the place of such a one. Whoever is still at it cannot save another page."""
    # In the order of .NET, so that neither waits for the other.
    for table in ("mt_rebuild_queue", "mt_rebuild_plan"):
        query = sql.SQL("delete from {} where shard_name = %s").format(context.table(table))
        await connection.execute(query, (name,))
