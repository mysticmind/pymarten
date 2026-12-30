"""Changes to documents that wait for `save_changes`."""

from collections import defaultdict
from collections.abc import Callable, Generator, Iterable, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date
from enum import Enum, auto
from heapq import heapify, heappop, heappush
from itertools import groupby
from string.templatelib import Template
from typing import Any
from uuid import UUID, uuid7

import sqlalchemy as sa
from psycopg import AsyncConnection, AsyncCursor, sql
from psycopg.errors import CheckViolation, UniqueViolation
from psycopg.rows import tuple_row
from pydantic import BaseModel

from pymarten.documents.expressions import JSON_TYPES, column_type
from pymarten.documents.mapping import Concurrency, DocumentMapping, DocumentRegistry, plain
from pymarten.documents.patching import Patch
from pymarten.documents.query import Query, Reader, check_tenant, table_clause
from pymarten.documents.rows import with_tables
from pymarten.documents.storage import (
    DocumentId,
    assign_number,
    has_numeric_id,
    known_version,
    remember_version,
    set_id,
    show_metadata,
)
from pymarten.documents.table import DocumentTable
from pymarten.errors import (
    NO_PARTITION,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentNotFoundError,
    DocumentVersionError,
    UnknownTenantError,
)
from pymarten.metadata import SessionMetadata
from pymarten.partitioning import ManagedTenantPartitions
from pymarten.pipelines import Statement, send_together
from pymarten.serialization import TEXT_LIKE, JsonSerializer


class Write(Enum):
    STORE = auto()
    INSERT = auto()
    UPDATE = auto()
    OVERWRITE = auto()
    """Save whatever the stored version is."""
    REPLACE = auto()
    """Update whatever the stored version is."""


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
    tenant: str = field(default="", init=False)
    """The tenant of the session that made the change."""


@dataclass(slots=True)
class DeleteDocument:
    model: type[BaseModel]
    id: DocumentId
    hard: bool = False
    tenant: str = field(default="", init=False)
    """The tenant of the session that made the change."""


@dataclass(slots=True)
class CheckVersion:
    """Fails if a document has changed or is gone. Nothing else can change it until the transaction ends."""

    model: type[BaseModel]
    id: DocumentId
    expected: UUID | int
    tenant: str = field(default="", init=False)
    """The tenant of the session that made the change."""


@dataclass(slots=True)
class DeleteWhere:
    query: Query[Any]
    model: type[BaseModel]
    deletion: Deletion
    tenant: str = field(default="", init=False)
    """The tenant of the session that made the change."""


@dataclass(slots=True)
class PatchWhere:
    query: Query[Any]
    model: type[BaseModel]
    patch: Patch[Any]
    tenant: str = field(default="", init=False)
    """The tenant of the session that made the change."""


@dataclass(frozen=True, slots=True)
class RunSql:
    """SQL of the user, which can be about anything."""

    statement: Template


type DocumentChange = WriteDocument | DeleteDocument | CheckVersion | DeleteWhere | PatchWhere
type Change = DocumentChange | RunSql


class DocumentChanges:
    """The pending changes of one session, in the order they were made."""

    def __init__(
        self,
        reader: Reader,
        metadata: SessionMetadata,
        shared: DocumentChanges | None = None,
        *,
        check_versions: bool = True,
    ) -> None:
        self._check_versions: bool = shared._check_versions if shared else check_versions
        self._reader = reader
        self._metadata = metadata
        self._pending: list[Change] = shared._pending if shared else []
        self._written: dict[tuple[str, int], WriteDocument] = shared._written if shared else {}
        """The last pending write of each document."""
        # A document that is written twice expects, the second time, the version that the first gave it.
        self._given: dict[tuple[str, int], UUID] = {}
        self._column_types: dict[tuple[type[BaseModel], str], str] = {}

    def for_reader(self, reader: Reader) -> DocumentChanges:
        """The same pending changes, for a session of another tenant that adds to them."""
        return DocumentChanges(reader, self._metadata, self)

    def mapping_for[T: BaseModel](self, model: type[T]) -> DocumentMapping[T]:
        return self._reader.storage.registry.mapping_for(model)

    async def table_for[T: BaseModel](self, model: type[T]) -> DocumentTable[T]:
        return await self._reader.storage.table(model)

    def add(self, *changes: Change) -> None:
        for change in changes:
            if isinstance(change, WriteDocument):
                self.assign_id(change.document)
                if not self._check_versions and change.expected is None:
                    change.write = self._unchecked(change)
            if not isinstance(change, RunSql):
                change.tenant = self._reader.tenant_id
            if isinstance(change, WriteDocument):
                key = self._key(change.document, change.tenant)
                if (earlier := self._written.get(key)) and (earlier.expected is None or change.expected is not None):
                    self._replace(earlier)
                self._written[key] = change
            self._pending.append(change)

    def _key(self, document: BaseModel, tenant: str) -> tuple[str, int]:
        # Without tenants in its table, a document is the same whichever tenant it is stored for.
        return tenant if self.mapping_for(type(document)).conjoined else "", id(document)

    def _unchecked(self, change: WriteDocument) -> Write:
        # As in .NET, updates still check revisions.
        is_optimistic = self.mapping_for(type(change.document)).concurrency is Concurrency.OPTIMISTIC
        return {Write.STORE: Write.OVERWRITE, **({Write.UPDATE: Write.REPLACE} if is_optimistic else {})}.get(
            change.write, change.write
        )

    def _replace(self, earlier: WriteDocument) -> None:
        """Forget a write that a later one of the same document makes useless, unless something may depend on it."""
        for i in range(len(self._pending) - 1, -1, -1):
            if self._pending[i] is earlier:
                del self._pending[i]
                return
            if not isinstance(self._pending[i], WriteDocument):
                return

    def is_written(self, document: BaseModel) -> bool:
        """Whether this very object is going to be saved."""
        return self._key(document, self._reader.tenant_id) in self._written

    def eject(self, unwanted: Callable[[BaseModel], bool]) -> None:
        """Do not write these documents."""
        tenants = "", self._reader.tenant_id
        self._pending[:] = [
            change
            for change in self._pending
            if not isinstance(change, WriteDocument)
            or self._key(change.document, change.tenant)[0] not in tenants
            or not unwanted(change.document)
        ]
        for key, change in [*self._written.items()]:
            if key[0] in tenants and unwanted(change.document):
                del self._written[key]

    @property
    def pending(self) -> Sequence[Change]:
        return self._pending

    def id_of(self, document: BaseModel) -> DocumentId | None:
        document_id: DocumentId | None = self.mapping_for(type(document)).id_of(document)
        return document_id

    def clear(self) -> None:
        self._pending.clear()
        self._written.clear()

    def assign_id(self, document: BaseModel) -> None:
        mapping = self._reader.storage.registry.mapping_for(type(document))
        current = mapping.id_of(document)
        if has_numeric_id(mapping) or mapping.identity_key:
            return  # Reserving a number needs the database, so that waits for the save.
        if mapping.id_type == "uuid" and (current is None or current == UUID(int=0)):
            set_id(mapping, document, uuid7())
        elif not current or current == date.min:
            raise ConfigurationError(f"{type(document).__name__} needs an id before it can be stored")

    async def prepare(self) -> None:
        """Do what cannot be done within the transaction: find or create tables, and reserve numeric ids."""
        for change in self._pending:
            if isinstance(change, RunSql):
                await self._reader.storage.own_objects()
                await with_tables(self._reader, change.statement)
                continue
            table = await self._reader.storage.table(_model(change))
            check_tenant(table.mapping, change.tenant)
            # A projection knows the ids of its documents, and 0 is one like any other.
            if isinstance(change, WriteDocument) and change.write is not Write.OVERWRITE:
                await assign_number(self._reader.storage, table.mapping, change.document)

    async def flush(self, connection: AsyncConnection[Any], *, may_commit: bool = False) -> None:
        """Write the changes in the caller's transaction.

        With `may_commit`, nothing comes after this in the transaction, which is then ended together with the last
        statements if that is safe. See `is_committed`.
        """
        self._given.clear()
        if may_commit and self._pending and all(map(self._is_decided_by_database, self._pending)):
            await self._flush_and_commit(connection)
            return
        async with connection.cursor(row_factory=tuple_row) as cursor:
            settings = self._reader.storage.registry.tenant_settings
            for tenants, changes in groupby(self.in_order(), key=self._tenants_of if settings else lambda _: ()):
                async with self._reader.of_tenants(tenants).connection.acting():
                    await self._flush(cursor, changes)

    def _tenants_of(self, change: Change) -> tuple[str, ...] | None:
        if isinstance(change, DeleteWhere | PatchWhere) and self.mapping_for(change.model).conjoined:
            return change.query.tenants
        return (self._reader.tenant_id if isinstance(change, RunSql) else change.tenant,)

    async def _flush(self, cursor: AsyncCursor[Any], pending: Iterable[Change]) -> None:
        # Neighbours that use the same SQL are sent together.
        for (_, model), group in groupby(pending, key=_kind):
            if model is None:
                for change in group:
                    if isinstance(change, CheckVersion):
                        await self._check_version(cursor, change)
                    elif isinstance(change, DeleteWhere):
                        await self._delete_where(cursor, change)
                    elif isinstance(change, PatchWhere) and change.patch:
                        await self._patch(cursor, change)
                    elif isinstance(change, RunSql):
                        await cursor.execute(await with_tables(self._reader, change.statement))
                continue
            table = await self._reader.storage.table(model)
            changes = list(group)
            writes = [change for change in changes if isinstance(change, WriteDocument)]
            if writes:
                await self._write(cursor, table, writes)
            else:
                deletes = [change for change in changes if isinstance(change, DeleteDocument)]
                query = table.hard_delete if deletes[0].hard else table.delete
                values = [{"id": change.id, "tenant": change.tenant} for change in deletes]
                if table.forget_old and not deletes[0].hard:
                    await cursor.executemany(table.forget_old, values)
                await cursor.executemany(query, values)

    def _is_decided_by_database(self, change: Change) -> bool:
        """Whether only the database can refuse a change, and not we by its answer."""
        if self._reader.storage.registry.tenant_settings or not isinstance(change, WriteDocument | DeleteDocument):
            return False
        mapping = self.mapping_for(_model(change))
        if mapping.moving_column:
            return False
        if isinstance(change, DeleteDocument) or change.write is Write.OVERWRITE:
            return True
        if change.write is not Write.STORE:
            return False
        if mapping.concurrency is Concurrency.REVISIONS:
            return self._revision(mapping, change) == 0  # Then it becomes the next one, whatever that is.
        return mapping.concurrency is Concurrency.NONE

    async def _flush_and_commit(self, connection: AsyncConnection[Any]) -> None:
        """Send all changes and the end of the transaction before waiting for the first answer."""
        statements: list[Statement] = []
        writes: list[tuple[int, list[WriteDocument]]] = []
        """The statements that write documents, and which."""
        for (_, model), group in groupby(self.in_order(), key=_kind):
            assert model is not None  # noqa: S101
            table = await self._reader.storage.table(model)
            changes = list(group)
            documents = [change for change in changes if isinstance(change, WriteDocument)]
            if not documents:
                deletes = [change for change in changes if isinstance(change, DeleteDocument)]
                query = table.hard_delete if deletes[0].hard else table.delete
                statements.append((query, [{"id": change.id, "tenant": change.tenant} for change in deletes]))
                continue
            query = table.upsert if documents[0].write is Write.STORE else table.overwrite
            rows = self._rows(table.mapping, documents)
            if table.mapping.concurrency is Concurrency.NONE:
                writes.append((len(statements), documents))
                statements.append((query, rows))
            else:  # The new version is in the answer.
                for change, row in zip(documents, rows, strict=True):
                    writes.append((len(statements), [change]))
                    statements.append((query, row))
        cursors, failure = await send_together(connection, statements, commit=True)
        for place, documents in writes:
            mapping, cursor = self.mapping_for(type(documents[0].document)), cursors[place]
            if failure is not None:
                if cursor.rowcount < len(documents):  # Each of them writes a row, so this is the one that failed.
                    with refusals(mapping, documents[0].tenant):
                        raise failure
            elif mapping.concurrency is not Concurrency.NONE:
                [[documents[0].saved]] = await cursor.fetchall()
        if failure is not None:
            raise failure

    def in_order(self) -> Iterable[Change]:
        """The changes in an order that foreign keys allow, and otherwise that in which they were made."""
        # It is not known what the user's SQL needs, so everything stays on its side of that.
        for is_sql, group in groupby(self._pending, key=lambda change: isinstance(change, RunSql)):
            changes = list(group)
            yield from changes if is_sql else self._sorted([c for c in changes if not isinstance(c, RunSql)])

    def _sorted(self, changes: Sequence[DocumentChange]) -> Sequence[DocumentChange]:
        registry = self._reader.storage.registry
        roots = {model: registry.mapping_for(model).root for model in {_model(change) for change in changes}}
        present = set(roots.values())
        needs = {root: _needs(registry, root) & present for root in present}
        if not any(needs.values()):
            return changes
        order = _Order(len(changes))
        last: dict[tuple[type[BaseModel], object], int] = {}
        since: dict[type[BaseModel], list[int]] = defaultdict(list)
        for i, change in enumerate(changes):
            root = roots[_model(change)]
            deletes = _deletes(change)
            # Changes to the same document stay in order, and those with conditions can be about any document.
            document_id = None
            if isinstance(change, WriteDocument):
                document_id = self.id_of(change.document)
            elif isinstance(change, DeleteDocument | CheckVersion):
                document_id = plain(change.id)
            before = since[root] if document_id is None else [last.get((root, key), i) for key in (document_id, None)]
            for other in before:
                order.add(other, i)
            if document_id is None:
                since[root] = []
            last[root, document_id] = i
            since[root].append(i)
            if isinstance(change, CheckVersion):
                continue
            # What it needs is written first, and deleted last.
            for other_type in needs[root]:
                if not deletes:
                    order.add(("written", other_type), i)
                order.add(i, ("done", root, other_type))
                order.add(("done", root, other_type), ("deletable", other_type))
            order.add(("deletable", root), i) if deletes else order.add(i, ("written", root))
        return [changes[i] for i in order.sorted()]

    def saved(self) -> None:
        """Tell the documents their new versions, now that the transaction is committed."""
        for change in self._pending:
            if isinstance(change, WriteDocument) and change.saved is not None:
                mapping = self._reader.storage.registry.mapping_for(type(change.document))
                remember_version(mapping, change.document, change.saved)
        self.clear()

    async def _write(self, cursor: AsyncCursor[Any], table: DocumentTable[Any], changes: list[WriteDocument]) -> None:
        mapping = table.mapping
        write = changes[0].write
        query: sql.SQL = {
            Write.STORE: table.upsert,
            Write.INSERT: table.insert,
            Write.UPDATE: table.update,
            Write.OVERWRITE: table.overwrite,
            Write.REPLACE: table.replace,
        }[write]
        move = {Write.STORE: table.move, Write.OVERWRITE: table.move_always}.get(write)
        ids = {(change.tenant, mapping.id_of(change.document)) for change in changes}
        if move and len(ids) < len(changes):
            # Each of them has to move the document from where the one before has put it.
            for change in changes:
                await self._write(cursor, table, [change])
            return
        with refusals(mapping, changes[0].tenant):
            versions = await self._execute(cursor, query, table, changes, move)
        for change, version in versions:
            document_id = mapping.id_of(change.document)
            if version is not None:
                change.saved = version if mapping.concurrency is not Concurrency.NONE else None
            elif write is Write.INSERT:
                raise DocumentAlreadyExistsError(mapping.model, document_id)
            elif mapping.concurrency is not Concurrency.NONE and write is not Write.REPLACE:
                if not change.ignore_conflict:
                    raise DocumentVersionError(mapping.model, document_id)
            else:
                raise DocumentNotFoundError(mapping.model, document_id)

    async def _execute(
        self,
        cursor: AsyncCursor[Any],
        query: sql.SQL,
        table: DocumentTable[Any],
        changes: list[WriteDocument],
        move: sql.SQL | None,
    ) -> list[tuple[WriteDocument, Any]]:
        """Run one statement for each change. The result has what it returned, or `None` if it did nothing."""
        values = self._rows(table.mapping, changes)
        for preparation in (table.forget_old, move):
            if preparation:
                await cursor.executemany(preparation, values)
        await cursor.executemany(query, values, returning=True)
        results = []
        for change in changes:
            row_returned = await cursor.fetchone()
            results.append((change, row_returned[0] if row_returned else None))
            cursor.nextset()
        return results

    def _rows(self, mapping: DocumentMapping[Any], changes: Iterable[WriteDocument]) -> list[dict[str, Any]]:
        """The values of each statement. A document that is written twice expects the version from before."""
        rows = []
        for change in changes:
            row = self.values(mapping, change)
            key = self._key(change.document, change.tenant)
            if change.expected is None and key in self._given:
                row["expected"] = self._given[key]
            self._given[key] = row["version"]
            rows.append(row)
        return rows

    @staticmethod
    def _revision(mapping: DocumentMapping[Any], change: WriteDocument) -> object:
        """What a document with revisions becomes. If that is 0, it is the next one."""
        if change.write is Write.OVERWRITE and change.expected is None:
            return 0  # Whatever the document says, or it could go back to an old one.
        # Without a version field, .NET does not check revisions either.
        if change.expected is not None:
            return change.expected
        return (known_version(mapping, change.document) if mapping.version_field else 0) or 0

    def values(self, mapping: DocumentMapping[Any], change: WriteDocument) -> dict[str, Any]:
        document, metadata, serializer = change.document, self._metadata, self._reader.storage.serializer
        recorded = {
            "correlation_id": metadata.correlation_id,
            "causation_id": metadata.causation_id,
            "last_modified_by": metadata.last_modified_by,
        }
        # .NET reads the headers only from the JSON.
        show_metadata(mapping, document, {**recorded, "headers": dict(metadata.headers) or None})
        expected = change.expected if change.expected is not None else known_version(mapping, document)
        return {
            "tenant": change.tenant,
            "id": mapping.id_of(document),
            "data": serializer.dump_document(document, mapping.binary_field),
            "binary": getattr(document, mapping.binary_field) if mapping.binary_field else None,
            "version": uuid7(),
            "expected": expected,
            "revision": self._revision(mapping, change),
            "dotnet_type": mapping.dotnet_type,
            "doc_type": mapping.stored_type,
            **recorded,
            "headers": serializer.dumps(metadata.headers) if metadata.headers else None,
            **{column: self._field(mapping, document, path) for column, path in mapping.duplicated_columns.items()},
        }

    def _field(self, mapping: DocumentMapping[Any], document: BaseModel, path: str) -> object:
        value: Any = document
        for name in path.split("."):
            if value is None:
                return None
            value = plain(getattr(value, name, None))  # It may be a field of another subclass.
        serializer = self._reader.storage.serializer
        if (mapping.model, path) not in self._column_types:
            self._column_types[mapping.model, path] = column_type(mapping, path, serializer)
        column = self._column_types[mapping.model, path]
        if column in JSON_TYPES:
            return None if value is None else serializer.dumps(value)
        if column.endswith("[]") and value is not None:
            return [_column_value(plain(item), serializer) for item in value]
        return _column_value(value, serializer)

    async def _check_version(self, cursor: AsyncCursor[Any], change: CheckVersion) -> None:
        table = await self._reader.storage.table(change.model)
        await cursor.execute(table.check, {"id": change.id, "tenant": change.tenant, "expected": change.expected})
        if await cursor.fetchone() is None:
            raise DocumentVersionError(change.model, change.id)

    async def _delete_where(self, cursor: AsyncCursor[Any], change: DeleteWhere) -> None:
        table = await self._reader.storage.table(change.model)
        target = table_clause(table.mapping, table.schema)
        conditions = change.query.where_clauses(target, table.mapping)
        statement: sa.Delete | sa.Update
        if table.mapping.moving_column == "mt_deleted" and change.deletion is not Deletion.HARD_DELETE:
            # .NET may have left a deleted copy of a document that was stored again.
            copy: Any = target.alias("o")
            same = [
                copy.c.id == target.c.id,
                *([copy.c.tenant_id == target.c.tenant_id] if table.mapping.conjoined else []),
            ]
            if change.deletion is Deletion.UNDO_DELETE:
                conditions = [*conditions, ~sa.exists().where(*same, copy.c.mt_deleted == sa.false())]
            else:
                forget = sa.delete(copy).where(copy.c.mt_deleted == sa.true(), sa.exists().where(*same, *conditions))
                await cursor.execute(*self._reader.compile(forget, table.mapping))
        if change.deletion is Deletion.UNDO_DELETE:
            statement = sa.update(target).values(mt_deleted=sa.false(), mt_deleted_at=sa.null()).where(*conditions)
        elif change.deletion is Deletion.DELETE and table.mapping.soft_deleted:
            statement = sa.update(target).values(mt_deleted=sa.true(), mt_deleted_at=sa.func.now()).where(*conditions)
        else:
            statement = sa.delete(target).where(*conditions)
        await cursor.execute(*self._reader.compile(statement, table.mapping))

    async def _patch(self, cursor: AsyncCursor[Any], change: PatchWhere) -> None:
        table = await self._reader.storage.table(change.model)
        mapping, metadata = table.mapping, self._metadata
        target = table_clause(mapping, table.schema)
        revisions = mapping.concurrency is Concurrency.REVISIONS
        values = {
            "data": change.patch.expression(mapping.functions_schema),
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
            .returning(target.c.tenant_id if mapping.conjoined else sa.literal_column("''"), target.c.id)
        )
        await cursor.execute(*self._reader.compile(statement, mapping))
        if mapping.duplicated:
            patched: dict[str, list[object]] = {}
            for tenant, document_id in await cursor.fetchall():
                patched.setdefault(tenant, []).append(document_id)
            for tenant, ids in patched.items():
                await cursor.execute(table.refresh(self._reader.storage.serializer), {"ids": ids, "tenant": tenant})


def _column_value(value: object, serializer: JsonSerializer) -> object:
    if isinstance(value, TEXT_LIKE):
        return str(value)
    return serializer.enum_in_column(value) if isinstance(value, Enum) else value


@contextmanager
def refusals(mapping: DocumentMapping[Any], tenant: str) -> Generator[None]:
    """Tell what it means when the database refuses a document."""
    try:
        yield
    except UniqueViolation as error:
        raise DocumentAlreadyExistsError(mapping.model, None, error.diag.constraint_name) from error
    except CheckViolation as error:
        if isinstance(mapping.partitions, ManagedTenantPartitions):
            raise UnknownTenantError(tenant, NO_PARTITION) from error
        raise


def _model(change: DocumentChange) -> type[BaseModel]:
    return type(change.document) if isinstance(change, WriteDocument) else change.model


def _deletes(change: DocumentChange) -> bool:
    if isinstance(change, DeleteWhere):
        return change.deletion is not Deletion.UNDO_DELETE
    return isinstance(change, DeleteDocument)


def _needs(registry: DocumentRegistry, model: type[BaseModel]) -> set[type[BaseModel]]:
    """The types that a type refers to, directly or not. Those that also refer to it do not help to find an order."""

    def reachable(start: type[BaseModel]) -> set[type[BaseModel]]:
        found: set[type[BaseModel]] = set()
        waiting = [start]
        while waiting:
            for mapping in registry.referenced_by(registry.mapping_for(waiting.pop())):
                if mapping.model not in found:
                    found.add(mapping.model)
                    waiting.append(mapping.model)
        return found

    return {other for other in reachable(model) if model not in reachable(other)}


def referring_last(registry: DocumentRegistry, models: Sequence[type[BaseModel] | None]) -> list[int]:
    """The positions of these types, with each type after those that it refers to. `None` stays where it is."""
    if None in models:
        # What stores documents of unknown types may be there for the others to read, so nothing passes it.
        at = models.index(None)
        rest = referring_last(registry, models[at + 1 :])
        return [*referring_last(registry, models[:at]), at, *(at + 1 + i for i in rest)]
    roots = [registry.mapping_for(model).root for model in models if model is not None]
    order = _Order(len(roots))
    for i, root in enumerate(roots):
        needed = _needs(registry, root)
        for j, other in enumerate(roots):
            if other in needed:
                order.add(j, i)
    return order.sorted()


def is_referred_to(registry: DocumentRegistry, model: type[BaseModel]) -> bool:
    root = registry.mapping_for(model).root
    return any(
        registry.table_of(key.references).model is root
        for each in registry.registered
        for key in each.foreign_keys
        if not isinstance(key.references, str)
    )


class _Order:
    """Sorts numbers by what must come before what, keeping them in their own order wherever that allows it."""

    def __init__(self, count: int) -> None:
        self._count = count
        self._after: dict[object, list[object]] = defaultdict(list)
        self._waiting: dict[object, int] = dict.fromkeys(range(count), 0)

    def add(self, first: object, then: object) -> None:
        if first != then:
            self._after[first].append(then)
            self._waiting.setdefault(first, 0)
            self._waiting[then] = self._waiting.get(then, 0) + 1

    def sorted(self) -> list[int]:
        result: list[int] = []
        ready = [i for i in range(self._count) if not self._waiting[i]]
        heapify(ready)
        others = [node for node, waiting in self._waiting.items() if not waiting and not isinstance(node, int)]
        while ready or others:
            node = others.pop() if others else heappop(ready)
            if isinstance(node, int):
                result.append(node)
            for then in self._after[node]:
                self._waiting[then] -= 1
                if not self._waiting[then]:
                    if isinstance(then, int):
                        heappush(ready, then)
                    else:
                        others.append(then)
        # Nothing fits if the changes depend on each other, so then the caller's order has to do.
        return result if len(result) == self._count else list(range(self._count))


def _kind(change: Change) -> tuple[object, type[BaseModel] | None]:
    """What changes that can be sent together have in common, with their type if they are about single documents."""
    match change:
        case WriteDocument():
            return change.write, type(change.document)
        case DeleteDocument():
            return ("delete", change.hard), change.model
        case CheckVersion() | DeleteWhere() | PatchWhere() | RunSql():
            return "one by one", None


def writes(documents: Iterable[BaseModel], write: Write) -> list[WriteDocument]:
    return [WriteDocument(document, write) for document in documents]
