"""Sessions: the unit of work."""

import asyncio
import random
from collections.abc import Iterable, Sequence
from string.templatelib import Template
from typing import Any, overload, override
from uuid import UUID

import psycopg
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row, tuple_row
from pydantic import BaseModel

from pymarten.connection import SessionConnection
from pymarten.documents.changes import (
    DeleteDocument,
    DeleteWhere,
    Deletion,
    DocumentChanges,
    Write,
    WriteDocument,
    writes,
)
from pymarten.documents.expressions import Predicate
from pymarten.documents.mapping import Concurrency
from pymarten.documents.query import DocumentMetadata, Query, Reader
from pymarten.documents.storage import DocumentId, DocumentStorage, check_id
from pymarten.errors import ConfigurationError, StreamId
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event
from pymarten.events.operations import EventStore, QueryEventStore
from pymarten.events.parking import Failure
from pymarten.events.projections import AggregateSource, SingleProjection
from pymarten.events.runner import ProjectionRunner, outcomes
from pymarten.events.tombstones import TombstoneWriter
from pymarten.metadata import SessionMetadata

_RETRY_DELAYS = (0.05, 0.1, 0.2, 0.4)

# The same errors as .NET: Postgres itself reported them, so the save is known to be undone, and trying again can help.
# Broken connections are not here, because the save may have succeeded. Neither are serialization failures, because the
# changes were based on data that is no longer true.
_RETRYABLE = frozenset(
    {
        "40000",  # transaction_rollback
        "40P01",  # deadlock_detected
        "53000",  # insufficient_resources
        "53100",  # disk_full
        "53200",  # out_of_memory
        "53300",  # too_many_connections
        "53400",  # configuration_limit_exceeded
        "55000",  # object_not_in_prerequisite_state
        "55006",  # object_in_use
        "55P03",  # lock_not_available
        "57P03",  # cannot_connect_now
        "58000",  # system_error
        "58030",  # io_error
    }
)


class QuerySession:
    """Reads for one tenant."""

    def __init__(
        self, context: EventStoreContext, storage: DocumentStorage, connection: SessionConnection, tenant_id: str
    ) -> None:
        self._connection = connection
        self._tenant_id = tenant_id
        self._reader = Reader(storage, connection, tenant_id)
        self._events = QueryEventStore(context, connection, self._reader)

    @property
    def tenant_id(self) -> str:
        return self._tenant_id

    @property
    def events(self) -> QueryEventStore:
        return self._events

    async def load[T: BaseModel](self, model: type[T], document_id: DocumentId) -> T | None:
        """A document by its id, or `None` if there is none.

        As in .NET, this also finds documents that are soft-deleted. Queries do not.
        """
        documents = await self.load_many(model, [document_id])
        return documents[0] if documents else None

    async def load_many[T: BaseModel](self, model: type[T], document_ids: Iterable[DocumentId]) -> list[T]:
        """The documents with these ids, in no particular order. Ids that do not exist are left out."""
        ids = list(document_ids)
        for document_id in ids:
            check_id(self._reader.storage.registry.mapping_for(model), document_id)
        return await self._reader.load(model, ids)

    def query[T: BaseModel](self, model: type[T]) -> Query[T]:
        """Search the documents of one type. Use `fields` to refer to their fields."""
        return Query(self._reader, model)

    async def query_sql[T: BaseModel](self, model: type[T], clauses: Template | None = None) -> list[T]:
        """Search documents with your own SQL. It follows the `from` clause, in which the table is called `d`::

            await session.query_sql(Order, t"where d.data ->> 'Carrier' = {carrier} order by d.id limit 10")

        Values in braces are sent as parameters. The results include soft-deleted documents, as in .NET, but never those
        of other tenants.
        """
        table = await self._reader.table(model)
        columns = sql.SQL(", ").join([sql.SQL("d.data::text"), *(sql.Identifier("d", c) for c in table.selected)])
        source = sql.SQL("{}").format(sql.Identifier(table.schema, table.mapping.table))
        if table.mapping.conjoined:
            source = sql.SQL("(select * from {} where tenant_id = {})").format(source, sql.Literal(self._tenant_id))
        clauses = t"" if clauses is None else clauses
        async with self._connection() as connection, connection.cursor(row_factory=tuple_row) as cursor:
            await cursor.execute(t"select {columns:q} from {source:q} as d {clauses:q}")
            return [self._reader.storage.read(table, row) for row in await cursor.fetchall()]

    async def metadata_for(self, document: BaseModel) -> DocumentMetadata | None:
        """What Marten recorded about a document, or `None` if it is not stored."""
        table = await self._reader.table(type(document))
        query = sql.SQL("select * from {} where id = %(id)s{}").format(
            sql.Identifier(table.schema, table.mapping.table),
            sql.SQL(" and tenant_id = %(tenant)s" if table.mapping.conjoined else ""),
        )
        async with self._connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            await cursor.execute(query, {"id": table.mapping.id_of(document), "tenant": self._tenant_id})
            row = await cursor.fetchone()
        if row is None:
            return None
        return DocumentMetadata(
            id=row["id"],
            version=row.get("mt_version"),
            last_modified=row.get("mt_last_modified"),
            created_at=row.get("mt_created_at"),
            tenant_id=row.get("tenant_id"),
            dotnet_type=row.get("mt_dotnet_type"),
            correlation_id=row.get("correlation_id"),
            causation_id=row.get("causation_id"),
            last_modified_by=row.get("last_modified_by"),
            headers=row.get("headers"),
            deleted=row.get("mt_deleted") or False,
            deleted_at=row.get("mt_deleted_at"),
        )


class DocumentSession(QuerySession):
    """Reads for one tenant, and collects changes until `save_changes`."""

    def __init__(
        self,
        context: EventStoreContext,
        storage: DocumentStorage,
        tombstones: TombstoneWriter,
        tenant_id: str,
        *,
        connection: SessionConnection | None = None,
        metadata: SessionMetadata | None = None,
    ) -> None:
        super().__init__(context, storage, connection or SessionConnection(context.connect), tenant_id)
        self._context = context
        self._tombstones = tombstones
        self.metadata = metadata or SessionMetadata()
        """Recorded with every change this session saves."""
        self._events: EventStore = EventStore(context, self._connection, self._reader, self.metadata)
        self._changes = DocumentChanges(self._reader, self.metadata)

    @property
    @override
    def events(self) -> EventStore:
        return self._events

    def store(self, *documents: BaseModel) -> None:
        """Save documents, whether or not they exist.

        A UUID id that is not set is assigned now, and an integer id when the session is saved.
        """
        self._changes.add(*writes(documents, Write.STORE))

    def insert(self, *documents: BaseModel) -> None:
        """Save new documents. Fails with `DocumentAlreadyExistsError` if one exists."""
        self._changes.add(*writes(documents, Write.INSERT))

    def update(self, *documents: BaseModel) -> None:
        """Save existing documents. Fails with `DocumentNotFoundError` if one does not exist."""
        self._changes.add(*writes(documents, Write.UPDATE))

    def update_expected_version(self, document: BaseModel, version: UUID) -> None:
        """Save a document only if it is still at this version, and fail with `ConcurrencyError` otherwise."""
        self._require(type(document), Concurrency.OPTIMISTIC)
        self._changes.add(WriteDocument(document, Write.STORE, expected=version))

    def update_revision(self, document: BaseModel, revision: int) -> None:
        """Save a document as this revision. Fails with `ConcurrencyError` unless it is higher than the stored one."""
        self._require(type(document), Concurrency.REVISIONS)
        self._changes.add(WriteDocument(document, Write.STORE, expected=revision))

    def try_update_revision(self, document: BaseModel, revision: int) -> None:
        """Like `update_revision`, but do nothing if the stored revision is not lower."""
        self._require(type(document), Concurrency.REVISIONS)
        self._changes.add(WriteDocument(document, Write.STORE, expected=revision, ignore_conflict=True))

    @overload
    def delete(self, target: BaseModel, /) -> None: ...
    @overload
    def delete(self, target: type[BaseModel], document_id: DocumentId, /) -> None: ...
    def delete(self, target: BaseModel | type[BaseModel], document_id: DocumentId | None = None, /) -> None:
        """Delete a document: ``delete(order)`` or ``delete(Order, order_id)``. It need not exist.

        Types that use soft deletes are only marked as deleted.
        """
        self._changes.add(self._deletion(target, document_id, hard=False))

    @overload
    def hard_delete(self, target: BaseModel, /) -> None: ...
    @overload
    def hard_delete(self, target: type[BaseModel], document_id: DocumentId, /) -> None: ...
    def hard_delete(self, target: BaseModel | type[BaseModel], document_id: DocumentId | None = None, /) -> None:
        """Remove a document, even if its type uses soft deletes."""
        self._changes.add(self._deletion(target, document_id, hard=True))

    def delete_where(self, model: type[BaseModel], *conditions: Predicate) -> None:
        """Delete every document that meets all of these conditions."""
        self._where(self.query(model), model, conditions, Deletion.DELETE)

    def hard_delete_where(self, model: type[BaseModel], *conditions: Predicate) -> None:
        """Remove every document that meets all of these conditions, including those that are soft-deleted."""
        query = self.query(model)
        soft_deleted = self._reader.storage.registry.mapping_for(model).soft_deleted
        self._where(query.include_deleted() if soft_deleted else query, model, conditions, Deletion.HARD_DELETE)

    def undo_delete_where(self, model: type[BaseModel], *conditions: Predicate) -> None:
        """Bring back the soft-deleted documents that meet all of these conditions."""
        self._where(self.query(model).only_deleted(), model, conditions, Deletion.UNDO_DELETE)

    def _where(
        self, query: Query[Any], model: type[BaseModel], conditions: tuple[Predicate, ...], deletion: Deletion
    ) -> None:
        if not conditions:
            raise ConfigurationError("give at least one condition; use sqlalchemy.true() for every document")
        self._changes.add(DeleteWhere(query.where(*conditions), model, deletion))

    def _deletion(
        self, target: BaseModel | type[BaseModel], document_id: DocumentId | None, *, hard: bool
    ) -> DeleteDocument:
        model = target if isinstance(target, type) else type(target)
        mapping = self._reader.storage.registry.mapping_for(model)
        if not isinstance(target, type):
            document_id = mapping.id_of(target)
        if document_id is None:
            raise ConfigurationError(f"{model.__name__} needs an id to be deleted")
        check_id(mapping, document_id)
        return DeleteDocument(model, document_id, hard)

    def _require(self, model: type[BaseModel], concurrency: Concurrency) -> None:
        if self._reader.storage.registry.mapping_for(model).concurrency is not concurrency:
            raise ConfigurationError(f"{model.__name__} is not registered with Concurrency.{concurrency.name}")

    async def save_changes(self) -> None:
        """Write every pending change in one transaction, and bring inline snapshots up to date in it.

        If it fails, nothing is written and the changes stay.
        """
        await self._changes.prepare()
        await self._events.prepare()
        # A transaction that is already open cannot be repeated.
        for delay in () if self._connection.in_transaction else _RETRY_DELAYS:
            try:
                await self._save_once()
            except psycopg.Error as error:
                if error.sqlstate not in _RETRYABLE:
                    raise
                # Not all equally long, or saves that got in each other's way would do so again.
                await asyncio.sleep(delay * random.uniform(0.5, 1.5))  # noqa: S311
            else:
                return
        await self._save_once()

    async def _save_once(self) -> None:
        drawn: list[int] = []
        try:
            await self._connection.begin()
            async with self._connection() as connection:
                await self._changes.flush(connection)
                if (events := await self._events.flush(connection, drawn)) and self._context.projections.inline:
                    await self._project(connection, events)
                await self._events.finish(connection)
            await self._connection.commit()
        except BaseException:  # A cancelled save leaves gaps too.
            await self._connection.rollback()
            self._tombstones.enqueue(drawn, self._tenant_id)
            raise
        self._changes.saved()
        self._events.clear()

    async def _project(self, connection: AsyncConnection[Any], events: list[Event[Any]]) -> None:
        session = ProjectionSession(
            self._context,
            self._reader.storage,
            self._tombstones,
            self._tenant_id,
            connection=self._connection,
            metadata=self.metadata,
        )
        for projection in self._context.projections.inline:
            await session.project(connection, projection, events, inline=True)
        await session.finish(connection)

    def eject_all_pending_changes(self) -> None:
        """Forget every change that has not been saved."""
        self._changes.clear()
        self._events.clear()

    async def close(self) -> None:
        """Release what the session holds, such as locks on streams."""
        await self._connection.rollback()


class ProjectionSession(DocumentSession):
    """What a projection works with, inside a transaction that someone else commits."""

    @override
    async def save_changes(self) -> None:
        raise ConfigurationError(
            "projections and subscriptions cannot save the session; that happens when they are done"
        )

    async def project(
        self,
        connection: AsyncConnection[Any],
        projection: SingleProjection,
        events: Sequence[Event[Any]],
        *,
        inline: bool,
        failures: list[Failure] | None = None,
    ) -> list[Event[Any]]:
        """Run one projection and write what it asks for, so that the next one can read it.

        Returns what a later stage of a composite projection is told about it.
        """
        runner = ProjectionRunner(self, self._reader, connection, inline=inline, failures=failures)
        changes = await runner.run(projection, events)
        self._changes.add(*changes)
        await self.flush(connection)
        return outcomes(changes, self._tenant_id)

    async def refold(
        self,
        connection: AsyncConnection[Any],
        source: AggregateSource[Any],
        stream_id: StreamId,
        events: Sequence[Event[Any]],
        unreadable: Sequence[Failure],
        *,
        discard: bool,
    ) -> None:
        """Build one document again, and write it."""
        runner = ProjectionRunner(self, self._reader, connection, inline=False)
        self._changes.add(*await runner.refold(source, stream_id, events, unreadable, discard=discard))
        await self.flush(connection)

    async def flush(self, connection: AsyncConnection[Any]) -> None:
        """Write the pending changes, without ending the transaction."""
        if self._events.has_appends:
            raise ConfigurationError("projections and subscriptions cannot append events to the session they are given")
        await self._changes.prepare()
        await self._changes.flush(connection)
        self._changes.saved()

    async def finish(self, connection: AsyncConnection[Any]) -> None:
        """Archive or delete streams, which has to wait until every projection has read what it needs from them."""
        await self._events.finish_projections(connection)


class SubscriptionSession(ProjectionSession):
    """What a subscription works with. Its changes are saved together with the progress of the subscription."""

    def __init__(self, *args: Any, **settings: Any) -> None:  # noqa: ANN401
        super().__init__(*args, **settings)
        self._tenants: dict[str, ProjectionSession] = {}

    def for_tenant(self, tenant: str) -> DocumentSession:
        """A session for another tenant, whose changes are saved with those of this one."""
        if tenant == self._tenant_id:
            return self
        if tenant not in self._tenants:
            self._tenants[tenant] = ProjectionSession(
                self._context,
                self._reader.storage,
                self._tombstones,
                tenant,
                connection=self._connection,
                metadata=self.metadata,
            )
        return self._tenants[tenant]

    @override
    async def flush(self, connection: AsyncConnection[Any]) -> None:
        await super().flush(connection)
        await self.finish(connection)
        for session in self._tenants.values():
            await session.flush(connection)
            await session.finish(connection)
