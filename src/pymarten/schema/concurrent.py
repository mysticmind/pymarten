"""Builds indexes on tables that are in use, without blocking those who write to them.

PostgreSQL cannot do so in a transaction, and waits for every transaction that is older than the build. So this comes
after all other changes, and only when somebody asks for these: a session that needs a table would wait for itself.
"""

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import AsyncConnection, sql

from pymarten.errors import SchemaMigrationError
from pymarten.naming import shorten

logger = logging.getLogger("pymarten.schema")

_LOCK = "select pg_try_advisory_lock(hashtextextended(%s, 0))"
_UNLOCK = "select pg_advisory_unlock(hashtextextended(%s, 0))"
_WAIT = 0.25
_IS_BUILT = """
select from pg_index where indexrelid = to_regclass(%s) and indisvalid and pg_get_indexdef(indexrelid) = %s
"""


@dataclass(frozen=True, slots=True)
class ConcurrentIndex:
    """An index that is missing, or that PostgreSQL has not finished."""

    schema: str
    """Quoted, like the other names."""
    name: str
    table: str
    definition: str
    """The statement that would create it at once."""
    partitions: tuple[str, ...] | None = None
    """Those of the table, if it is partitioned."""

    @property
    def full_name(self) -> str:
        return f"{self.schema}.{self.name}"

    @property
    def drop(self) -> tuple[str, ...]:
        """Remove what an earlier attempt has left."""
        if self.partitions is None:
            return (f"drop index concurrently if exists {self.full_name}",)
        return (
            f"drop index if exists {self.full_name}",
            *(f"drop index concurrently if exists {self.schema}.{self._part(name)}" for name in self.partitions),
        )

    @property
    def create(self) -> tuple[str, ...]:
        if self.partitions is None:
            return (self._create("index concurrently", self.name, self.table),)
        # PostgreSQL refuses to do it for all partitions at once. The index is valid when the last one is attached.
        return (
            self._create("index", self.name, self.table, only="only "),
            *(
                statement
                for name in self.partitions
                for statement in (
                    self._create("index concurrently", self._part(name), name),
                    f"alter index {self.full_name} attach partition {self.schema}.{self._part(name)}",
                )
            ),
        )

    def _part(self, partition: str) -> str:
        plain = "_".join(name.strip('"').replace('""', '"') for name in (self.name, partition))
        return f'"{shorten(plain).replace('"', '""')}"'

    def _create(self, what: str, name: str, table: str, *, only: str = "") -> str:
        _, _, rest = self.definition.partition(f" ON {self.schema}.{self.table} ")
        unique = "unique " if self.definition.startswith("CREATE UNIQUE ") else ""
        return f"create {unique}{what} {name} on {only}{self.schema}.{table} {rest}"


async def build(connection: AsyncConnection[Any], indexes: Sequence[ConcurrentIndex], role: str | None) -> None:
    """Build the indexes one after the other. The connection must commit each statement by itself."""
    if role is not None:
        await connection.execute(t"set role {role:i}")
    for index in indexes:
        # Not with a lock that PostgreSQL waits for: whoever builds the index would wait for that statement in turn.
        while await (await connection.execute(_LOCK, (index.full_name,))).fetchone() != (True,):  # noqa: ASYNC110
            await asyncio.sleep(_WAIT)
        try:
            await _build(connection, index)
        finally:
            if not connection.closed:
                await connection.execute(_UNLOCK, (index.full_name,))


async def _build(connection: AsyncConnection[Any], index: ConcurrentIndex) -> None:
    async with connection.transaction():
        # So that PostgreSQL describes it with the names of schemas.
        await connection.execute("set local search_path to pg_catalog")
        cursor = await connection.execute(_IS_BUILT, (index.full_name, index.definition))
        if await cursor.fetchone() is not None:
            return  # Somebody else has done it meanwhile.
    logger.info("Building the index %s", index.full_name)
    logger.debug("%s", ";\n".join((*index.drop, *index.create)))
    try:
        await _run(connection, (*index.drop, *index.create))
    except psycopg.OperationalError:
        raise
    except psycopg.DatabaseError as error:
        # An index that is not valid would still slow down writing.
        await _run(connection, index.drop)
        raise SchemaMigrationError(
            f"the index {index.full_name} could not be built, unlike all else: {error}"
        ) from error


async def _run(connection: AsyncConnection[Any], statements: Sequence[str]) -> None:
    for statement in statements:
        # Not user input: made from what PostgreSQL says about the schema.
        query = sql.SQL(statement)
        if " concurrently " in statement.partition('"')[0]:
            await connection.execute(query)
            continue
        while True:
            # This is quick, but needs a moment without writers. All new ones would wait behind it for the old ones.
            try:
                async with connection.transaction():
                    await connection.execute("set local lock_timeout to '200ms'")
                    await connection.execute(query)
                break
            except psycopg.errors.LockNotAvailable:
                await asyncio.sleep(_WAIT * 4)
