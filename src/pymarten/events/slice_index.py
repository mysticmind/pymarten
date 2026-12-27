"""The slice index: which documents each event went to, for projections whose rules cannot be followed backwards."""

import re
from collections.abc import Iterable
from datetime import timedelta
from typing import Any

from psycopg import AsyncConnection, sql
from psycopg.rows import scalar_row

from pymarten.events.base import Versioned
from pymarten.events.context import EventStoreContext
from pymarten.events.progress import read_mark, write_mark
from pymarten.naming import shorten

_FOREIGN = re.compile("[^a-z0-9_]")
_ARRAYS = {"uuid": "uuid[]", "integer": "integer[]", "bigint": "bigint[]", "date": "date[]", "varchar": "varchar[]"}


def slice_index_name(projection: Versioned) -> str:
    """The name of the table, as in .NET."""
    return shorten(f"mt_slice_index_{_FOREIGN.sub('_', projection.name.lower())}_v{projection.version}")


class SliceIndex:
    """The table of one version of a projection. All methods work within the caller's transaction.

    It has every event that the projection has applied after the mark, which is 0 if none is missing.
    """

    def __init__(self, context: EventStoreContext, projection: Versioned, id_type: str) -> None:
        self._context = context
        self._id_type = id_type
        self.name = slice_index_name(projection)
        self.mark_key = f"slice-index:{projection.name}:{projection.version}"

    @property
    def table(self) -> sql.Identifier:
        return self._context.table(self.name)

    async def add(self, connection: AsyncConnection[Any], tenant: str, rows: Iterable[tuple[object, int]]) -> None:
        """Note which events went to which documents."""
        if not (found := sorted(set(rows), key=lambda row: row[1])):
            return
        query = sql.SQL(
            "insert into {} (tenant_id, identity, seq_id) select %s, * from unnest(%s::{}, %s::bigint[])"
            " on conflict do nothing"
        ).format(self.table, sql.SQL(_ARRAYS[self._id_type]))
        identities, sequences = zip(*found, strict=True)
        await connection.execute(query, (tenant, list(identities), list(sequences)))

    async def clear(self, connection: AsyncConnection[Any]) -> None:
        """Forget everything, because the projection is about to apply all of its events again."""
        await connection.execute(sql.SQL("delete from {}").format(self.table))
        await write_mark(self._context, connection, self.mark_key, 0)

    async def starts_after(self, connection: AsyncConnection[Any]) -> int | None:
        """The mark, or `None` if the projection has never run with this index."""
        return await read_mark(self._context, connection, self.mark_key)

    async def prune(self, connection: AsyncConnection[Any], up_to: int, older_than: timedelta) -> None:
        """Forget events of this age, but none after a sequence number."""
        query = sql.SQL(
            "with deleted as (delete from {} i where i.seq_id <= %s and not exists"
            " (select from {} e where e.seq_id = i.seq_id and e.timestamp >= transaction_timestamp() - %s)"
            " returning i.seq_id) select max(seq_id) from deleted"
        ).format(self.table, self._context.table("mt_events"))
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, (up_to, older_than))
            highest = await cursor.fetchone()
        if highest is not None:
            mark = await self.starts_after(connection) or 0
            await write_mark(self._context, connection, self.mark_key, max(mark, highest))
