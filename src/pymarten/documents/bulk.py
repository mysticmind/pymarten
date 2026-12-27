"""Stores many documents at once, with `COPY`."""

from collections.abc import Iterable
from enum import Enum, auto
from itertools import groupby
from typing import Any

from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.errors import UniqueViolation
from pydantic import BaseModel

from pymarten.documents.changes import DocumentChanges, Write, WriteDocument
from pymarten.documents.mapping import Concurrency
from pymarten.documents.table import DocumentTable
from pymarten.errors import DocumentAlreadyExistsError


class BulkInsertMode(Enum):
    """What `DocumentStore.bulk_insert` does with a document that is already there."""

    INSERTS_ONLY = auto()
    """Fail with `DocumentAlreadyExistsError`, and store nothing. This is the fastest."""
    IGNORE_DUPLICATES = auto()
    """Leave it as it is."""
    OVERWRITE_EXISTING = auto()
    OVERWRITE_IF_VERSION_MATCHES = auto()
    """Overwrite it if the new document has the version that is stored, and leave it as it is otherwise.

    A type without versions is always overwritten.
    """


class BulkInsert:
    """One call of `DocumentStore.bulk_insert`, in the transaction of its connection."""

    def __init__(self, changes: DocumentChanges, connection: AsyncConnection[Any], mode: BulkInsertMode) -> None:
        self._changes = changes
        self._connection = connection
        self._mode = mode
        self._staging: dict[str, sql.Identifier] = {}
        """The temporary tables for those of the documents."""

    async def add(self, documents: Iterable[BaseModel]) -> int:
        """Store some documents, and return how many that were."""
        self._changes.clear()
        self._changes.add(*(WriteDocument(document, Write.INSERT) for document in documents))
        await self._changes.prepare()
        count = 0
        # Those that others refer to come first.
        writes = [change for change in self._changes.in_order() if isinstance(change, WriteDocument)]
        for _, group in groupby(writes, key=lambda change: self._changes.mapping_for(type(change.document)).table):
            changes = list(group)
            table = await self._changes.table_for(type(changes[0].document))
            count += await self._store(table, changes)
        self._changes.saved()
        return count

    async def _store(self, table: DocumentTable[Any], changes: list[WriteDocument]) -> int:
        async with self._connection.cursor() as cursor:
            if self._mode is BulkInsertMode.INSERTS_ONLY and table.mapping.moving_column is None:
                try:
                    await self._copy(cursor, sql.SQL(table.name), table, changes)
                except UniqueViolation as error:
                    constraint = error.diag.constraint_name
                    raise DocumentAlreadyExistsError(table.mapping.model, None, constraint) from error
                return len(changes)
            staging = await self._staging_for(cursor, table)
            if self._mode not in (BulkInsertMode.IGNORE_DUPLICATES, BulkInsertMode.INSERTS_ONLY):
                # One statement cannot overwrite a row twice, so only the last document with an id counts.
                changes = list(
                    {(change.tenant, self._changes.id_of(change.document)): change for change in changes}.values()
                )
            await self._copy(cursor, staging, table, changes)
            if self._mode is BulkInsertMode.INSERTS_ONLY:
                # PostgreSQL does not notice if the other one is in another partition.
                await cursor.execute(table.find_present.format(staging=staging))
                if present := await cursor.fetchone():
                    raise DocumentAlreadyExistsError(table.mapping.model, present[0])
            merge = {
                BulkInsertMode.INSERTS_ONLY: table.merge_new,
                BulkInsertMode.IGNORE_DUPLICATES: table.merge_new,
                BulkInsertMode.OVERWRITE_EXISTING: table.merge_all,
                BulkInsertMode.OVERWRITE_IF_VERSION_MATCHES: table.merge_matching,
            }[self._mode]
            move = {
                BulkInsertMode.OVERWRITE_EXISTING: table.move_all,
                BulkInsertMode.OVERWRITE_IF_VERSION_MATCHES: table.move_matching,
            }.get(self._mode)
            try:
                for preparation in (table.forget_all_old, move) if move else ():
                    if preparation:
                        await cursor.execute(preparation.format(staging=staging))
                await cursor.execute(merge.format(staging=staging))
            except UniqueViolation as error:  # Of an index other than that of the ids
                constraint = error.diag.constraint_name
                raise DocumentAlreadyExistsError(table.mapping.model, None, constraint) from error
            stored = cursor.rowcount
            await cursor.execute(sql.SQL("truncate {}").format(staging))
            return stored

    async def _staging_for(self, cursor: AsyncCursor[Any], table: DocumentTable[Any]) -> sql.Identifier:
        if table.name not in self._staging:
            name = f"mt_bulk_{len(self._staging)}"
            staging = sql.Identifier("pg_temp", name)
            # The transaction may have had an earlier one.
            await cursor.execute(sql.SQL("drop table if exists {}").format(staging))
            definition = "create temporary table {} (like {} including defaults, mt_expected_version {}) on commit drop"
            expected = "bigint" if table.mapping.concurrency is Concurrency.REVISIONS else "uuid"
            await cursor.execute(
                sql.SQL(definition).format(sql.Identifier(name), sql.SQL(table.name), sql.SQL(expected))
            )
            self._staging[table.name] = staging
        return self._staging[table.name]

    async def _copy(
        self, cursor: AsyncCursor[Any], target: sql.Composable, table: DocumentTable[Any], changes: list[WriteDocument]
    ) -> None:
        columns = dict(table.copied)
        if self._mode is not BulkInsertMode.INSERTS_ONLY:
            columns["mt_expected_version"] = "expected"
        copy_from = sql.SQL("copy {} ({}) from stdin").format(target, sql.SQL(", ").join(map(sql.Identifier, columns)))
        async with cursor.copy(copy_from) as copy:
            for change in changes:
                mapping = self._changes.mapping_for(type(change.document))
                values = {**self._changes.values(mapping, change), "first_revision": 1}
                if self._mode is BulkInsertMode.INSERTS_ONLY and mapping.concurrency is not Concurrency.NONE:
                    change.saved = values[columns["mt_version"]]
                await copy.write_row([values[name] for name in columns.values()])
