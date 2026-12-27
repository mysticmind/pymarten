"""Changes to documents that wait for `save_changes`."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date
from enum import Enum, auto
from itertools import groupby
from typing import Any
from uuid import UUID, uuid7

import sqlalchemy as sa
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.errors import UniqueViolation
from psycopg.rows import tuple_row
from pydantic import BaseModel

from pymarten.documents.mapping import Concurrency, DocumentMapping, plain
from pymarten.documents.patching import Patch
from pymarten.documents.query import Query, Reader, table_clause
from pymarten.documents.storage import DocumentId, has_numeric_id, known_version, remember_version, set_id
from pymarten.documents.table import DocumentTable
from pymarten.errors import (
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentNotFoundError,
    DocumentVersionError,
)
from pymarten.metadata import SessionMetadata


class Write(Enum):
    STORE = auto()
    INSERT = auto()
    UPDATE = auto()
    OVERWRITE = auto()
    """Save whatever the stored version is. Only for a caller that keeps others from writing."""


class Deletion(Enum):
    DELETE = auto()
    HARD_DELETE = auto()
    UNDO_DELETE = auto()


@dataclass(slots=True)
class WriteDocument:
    document: BaseModel
    write: Write
    expected: UUID | int | None = None
    """The version to expect, or the revision to become, instead of the document's own."""
    ignore_conflict: bool = False
    saved: UUID | int | None = field(default=None, init=False)
    """The version in the database, once written."""


@dataclass(frozen=True, slots=True)
class DeleteDocument:
    model: type[BaseModel]
    id: DocumentId
    hard: bool = False


@dataclass(frozen=True, slots=True)
class DeleteWhere:
    query: Query[Any]
    model: type[BaseModel]
    deletion: Deletion


@dataclass(frozen=True, slots=True)
class PatchWhere:
    query: Query[Any]
    model: type[BaseModel]
    patch: Patch[Any]


type Change = WriteDocument | DeleteDocument | DeleteWhere | PatchWhere


class DocumentChanges:
    """The pending changes of one session, in the order they were made."""

    def __init__(self, reader: Reader, metadata: SessionMetadata) -> None:
        self._reader = reader
        self._metadata = metadata
        self._pending: list[Change] = []
        # A document that is written twice expects, the second time, the version that the first gave it.
        self._given: dict[int, UUID] = {}

    def mapping_for[T: BaseModel](self, model: type[T]) -> DocumentMapping[T]:
        return self._reader.storage.registry.mapping_for(model)

    def add(self, *changes: Change) -> None:
        for change in changes:
            if isinstance(change, WriteDocument):
                self._assign_id(change.document)
        self._pending.extend(changes)

    @property
    def pending(self) -> Sequence[Change]:
        return self._pending

    def id_of(self, document: BaseModel) -> DocumentId | None:
        document_id: DocumentId | None = self.mapping_for(type(document)).id_of(document)
        return document_id

    def clear(self) -> None:
        self._pending.clear()

    def _assign_id(self, document: BaseModel) -> None:
        mapping = self._reader.storage.registry.mapping_for(type(document))
        current = mapping.id_of(document)
        if has_numeric_id(mapping):
            return  # Reserving a number needs the database, so that waits for the save.
        if mapping.id_type == "uuid" and (current is None or current == UUID(int=0)):
            set_id(mapping, document, uuid7())
        elif not current or current == date.min:
            raise ConfigurationError(f"{type(document).__name__} needs an id before it can be stored")

    async def prepare(self) -> None:
        """Do what cannot be done within the transaction: find or create tables, and reserve numeric ids."""
        for change in self._pending:
            model = type(change.document) if isinstance(change, WriteDocument) else change.model
            table = await self._reader.table(model)
            if isinstance(change, WriteDocument) and has_numeric_id(table.mapping):
                current = table.mapping.id_of(change.document)
                if current is None or current <= 0:
                    set_id(table.mapping, change.document, await self._reader.storage.next_id(table.mapping))

    async def flush(self, connection: AsyncConnection[Any]) -> None:
        """Write the changes in the caller's transaction."""
        self._given.clear()
        async with connection.cursor(row_factory=tuple_row) as cursor:
            # Neighbours that use the same SQL are sent together.
            for (kind, model), group in groupby(self._pending, key=_kind):
                if kind == "where":
                    for change in group:
                        if isinstance(change, DeleteWhere):
                            await self._delete_where(cursor, change)
                        elif isinstance(change, PatchWhere) and change.patch:
                            await self._patch(cursor, change)
                    continue
                table = await self._reader.table(model)
                changes = list(group)
                writes = [change for change in changes if isinstance(change, WriteDocument)]
                if writes:
                    await self._write(cursor, table, writes)
                else:
                    deletes = [change for change in changes if isinstance(change, DeleteDocument)]
                    query = table.hard_delete if deletes[0].hard else table.delete
                    values = [{"id": change.id, "tenant": self._reader.tenant_id} for change in deletes]
                    await cursor.executemany(query, values)

    def saved(self) -> None:
        """Tell the documents their new versions, now that the transaction is committed."""
        for change in self._pending:
            if isinstance(change, WriteDocument) and change.saved is not None:
                mapping = self._reader.storage.registry.mapping_for(type(change.document))
                remember_version(mapping, change.document, change.saved)
        self._pending.clear()

    async def _write(self, cursor: AsyncCursor[Any], table: DocumentTable[Any], changes: list[WriteDocument]) -> None:
        mapping = table.mapping
        write = changes[0].write
        query: sql.SQL = {
            Write.STORE: table.upsert,
            Write.INSERT: table.insert,
            Write.UPDATE: table.update,
            Write.OVERWRITE: table.overwrite,
        }[write]
        try:
            versions = await self._execute(cursor, query, table, changes)
        except UniqueViolation as error:
            raise DocumentAlreadyExistsError(mapping.model, None, error.diag.constraint_name) from error
        for change, version in versions:
            document_id = mapping.id_of(change.document)
            if version is not None:
                change.saved = version if mapping.concurrency is not Concurrency.NONE else None
            elif write is Write.INSERT:
                raise DocumentAlreadyExistsError(mapping.model, document_id)
            elif mapping.concurrency is not Concurrency.NONE:
                if not change.ignore_conflict:
                    raise DocumentVersionError(mapping.model, document_id)
            else:
                raise DocumentNotFoundError(mapping.model, document_id)

    async def _execute(
        self, cursor: AsyncCursor[Any], query: sql.SQL, table: DocumentTable[Any], changes: list[WriteDocument]
    ) -> list[tuple[WriteDocument, Any]]:
        """Run one statement for each change. The result has what it returned, or `None` if it did nothing."""
        values = []
        for change in changes:
            row = self._values(table.mapping, change)
            if change.expected is None and id(change.document) in self._given:
                row["expected"] = self._given[id(change.document)]
            self._given[id(change.document)] = row["version"]
            values.append(row)
        await cursor.executemany(query, values, returning=True)
        results = []
        for change in changes:
            row_returned = await cursor.fetchone()
            results.append((change, row_returned[0] if row_returned else None))
            cursor.nextset()
        return results

    def _values(self, mapping: DocumentMapping[Any], change: WriteDocument) -> dict[str, Any]:
        document, metadata, serializer = change.document, self._metadata, self._reader.storage.serializer
        expected = change.expected if change.expected is not None else known_version(mapping, document)
        # Without a version field, .NET does not check revisions either.
        revision = expected if change.expected is not None or mapping.version_field else 0
        return {
            "tenant": self._reader.tenant_id,
            "id": mapping.id_of(document),
            "data": serializer.dumps(document),
            "version": uuid7(),
            "expected": expected,
            "revision": revision or 0,
            "dotnet_type": mapping.dotnet_type,
            "doc_type": mapping.stored_type,
            "correlation_id": metadata.correlation_id,
            "causation_id": metadata.causation_id,
            "last_modified_by": metadata.last_modified_by,
            "headers": serializer.dumps(metadata.headers) if metadata.headers else None,
            **{column: self._field(document, path) for column, path in mapping.duplicated_columns.items()},
        }

    def _field(self, document: BaseModel, path: str) -> object:
        value: Any = document
        for name in path.split("."):
            if value is None:
                return None
            value = plain(getattr(value, name, None))  # It may be a field of another subclass.
        return self._reader.storage.serializer.enum_value(value) if isinstance(value, Enum) else value

    async def _delete_where(self, cursor: AsyncCursor[Any], change: DeleteWhere) -> None:
        table = await self._reader.table(change.model)
        target = table_clause(table.mapping, table.schema)
        conditions = change.query.where_clauses(target, table.mapping)
        statement: sa.Delete | sa.Update
        if change.deletion is Deletion.UNDO_DELETE:
            statement = sa.update(target).values(mt_deleted=sa.false(), mt_deleted_at=sa.null()).where(*conditions)
        elif change.deletion is Deletion.DELETE and table.mapping.soft_deleted:
            statement = sa.update(target).values(mt_deleted=sa.true(), mt_deleted_at=sa.func.now()).where(*conditions)
        else:
            statement = sa.delete(target).where(*conditions)
        await cursor.execute(*self._reader.compile(statement, table.mapping))

    async def _patch(self, cursor: AsyncCursor[Any], change: PatchWhere) -> None:
        table = await self._reader.table(change.model)
        mapping, metadata = table.mapping, self._metadata
        target = table_clause(mapping, table.schema)
        revisions = mapping.concurrency is Concurrency.REVISIONS
        values = {
            "data": change.patch.expression(table.schema),
            "mt_last_modified": sa.func.transaction_timestamp(),
            "mt_version": target.c.mt_version + sa.literal_column("1") if revisions else sa.literal(uuid7()),
            "correlation_id": sa.literal(metadata.correlation_id, sa.String()),
            "causation_id": sa.literal(metadata.causation_id, sa.String()),
            "last_modified_by": sa.literal(metadata.last_modified_by, sa.String()),
        }
        statement = (
            sa.update(target)
            .values({column: value for column, value in values.items() if column in table.columns})
            .where(*change.query.where_clauses(target, mapping))
            .returning(target.c.id)
        )
        await cursor.execute(*self._reader.compile(statement, mapping))
        if mapping.duplicated and (ids := [document_id for (document_id,) in await cursor.fetchall()]):
            await cursor.execute(
                table.refresh(self._reader.storage.serializer),
                {
                    "ids": ids,
                    "tenant": self._reader.tenant_id,
                },
            )


def _kind(change: Change) -> tuple[object, type[BaseModel]]:
    match change:
        case WriteDocument():
            return change.write, type(change.document)
        case DeleteDocument():
            return ("delete", change.hard), change.model
        case DeleteWhere() | PatchWhere():
            return "where", change.model


def writes(documents: Iterable[BaseModel], write: Write) -> list[WriteDocument]:
    return [WriteDocument(document, write) for document in documents]
