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

    def __init__(
        self, context: EventStoreContext, projection: Versioned, id_type: str, partition: str | None = None
    ) -> None:
        """Only for one tenant if there is a `partition`, because its events have their own numbers."""
        self._partition = partition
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
        query = sql.SQL("delete from {} where %(tenant)s::text is null or tenant_id = %(tenant)s").format(self.table)
        await connection.execute(query, {"tenant": self._partition})
        await write_mark(self._context, connection, self.mark_key, 0, self._partition)

    async def exists(self, connection: AsyncConnection[Any]) -> bool:
        return await self._context.has_table(connection, self.name)

    async def rewind(self, connection: AsyncConnection[Any], after: int) -> None:
        """Forget the events after a sequence number, because the projection is about to apply them again."""
        query = sql.SQL(
            "delete from {} where seq_id > %(after)s and (%(tenant)s::text is null or tenant_id = %(tenant)s)"
        ).format(self.table)
        await connection.execute(query, {"tenant": self._partition, "after": after})
        if (mark := await self.starts_after(connection)) is not None and mark > after:
            await write_mark(self._context, connection, self.mark_key, after, self._partition)

    async def starts_after(self, connection: AsyncConnection[Any]) -> int | None:
        """The mark, or `None` if the projection has never run with this index."""
        return await read_mark(self._context, connection, self.mark_key, self._partition)

    async def prune(self, connection: AsyncConnection[Any], up_to: int, older_than: timedelta) -> None:
        """Forget events of this age, but none after a sequence number."""
        query = sql.SQL(
            "with deleted as (delete from {} i where i.seq_id <= %(up_to)s"
            " and (%(tenant)s::text is null or i.tenant_id = %(tenant)s) and not exists"
            " (select from {} e where e.seq_id = i.seq_id and e.tenant_id = i.tenant_id"
            " and e.timestamp >= transaction_timestamp() - %(age)s)"
            " returning i.seq_id) select max(seq_id) from deleted"
        ).format(self.table, self._context.table("mt_events"))
        async with connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(query, {"up_to": up_to, "tenant": self._partition, "age": older_than})
            highest = await cursor.fetchone()
        if highest is not None:
            mark = await self.starts_after(connection) or 0
            await write_mark(self._context, connection, self.mark_key, max(mark, highest), self._partition)
