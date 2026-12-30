"""Sessions: the unit of work."""

from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Iterable, Sequence
from dataclasses import replace
from datetime import timedelta
from enum import Enum
from string.templatelib import Template
from typing import Any, overload, override
from uuid import UUID

import psycopg
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row, scalar_row, tuple_row
from pydantic import BaseModel

from pymarten.connection import SessionConnection
from pymarten.documents.changes import (
    Change,
    CheckVersion,
    DeleteDocument,
    DeleteWhere,
    Deletion,
    DocumentChanges,
    PatchWhere,
    RunSql,
    Write,
    WriteDocument,
    is_referred_to,
    referring_last,
    writes,
)
from pymarten.documents.expressions import Criterion
from pymarten.documents.indexes import VectorDistance
from pymarten.documents.mapping import Concurrency
from pymarten.documents.patching import Patch
from pymarten.documents.query import DocumentMetadata, Query, Reader, TenantScope, only_one
from pymarten.documents.rows import RowQuery, is_condition, with_tables
from pymarten.documents.storage import DocumentId, DocumentStorage, check_id, known_version, show_deleted
from pymarten.documents.tracking import Tracker, Tracking
from pymarten.errors import ConcurrencyError, ConfigurationError, StreamId
from pymarten.events.context import EventStoreContext
from pymarten.events.model import Event, NewEvent, PendingAppend
from pymarten.events.operations import EventStore, QueryEventStore
from pymarten.events.parking import Failure, Isolation
from pymarten.events.progress import EventPosition, wait_for_all
from pymarten.events.projections import AggregateSource, EventProjection, MultiStreamProjection, SingleProjection
from pymarten.events.runner import ProjectionRunner, outcomes
from pymarten.events.side_effects import MessageMetadata, SideEffects
from pymarten.events.tombstones import TombstoneWriter
from pymarten.events.vectors import VectorProjection, VectorTextMatch
from pymarten.listeners import ChangeLog, ChangeSet, SessionListener, describe_saved
from pymarten.metadata import SessionMetadata
from pymarten.pipelines import is_committed
from pymarten.retries import SAVE_DELAYS, can_save_again, is_disconnected, pause, repeatable
from pymarten.telemetry import count_events

type TransactionParticipant = Callable[[AsyncConnection[Any]], Awaitable[None]]
"""Work of the application that belongs in the transaction of a save."""


class SessionTenant(Enum):
    OWN = "own"
    """The tenant of the session."""


type Tenants = Collection[str] | SessionTenant | None


class QuerySession:
    """Reads for one tenant."""

    def __init__(
        self,
        context: EventStoreContext,
        storage: DocumentStorage,
        connection: SessionConnection,
        tenant_id: str,
        *,
        listeners: Sequence[SessionListener] = (),
        scope: TenantScope | None = None,
        tracking: Tracking = Tracking.NONE,
        parent: QuerySession | None = None,
    ) -> None:
        tenants = (tenant_id,) if scope is None else scope.tenants
        connection = connection.for_tenants(tenants, storage.registry.tenant_settings)
        self._connection = connection
        self._tenant_id = tenant_id
        self._listeners = tuple(listeners)
        self._tracker: Tracker = Tracker(storage, tracking, None if parent is None else parent._tracker)
        self._reader = Reader(storage, connection, tenant_id, self._loaded, scope, self._tracker)
        self._events = QueryEventStore(context, connection, self._reader.untracked, self)
        self._context = context
        self._readers: dict[str, QuerySession] = {}

    @property
    def tenant_id(self) -> str:
        return self._tenant_id

    @property
    def database(self) -> str | None:
        """Which database this session uses, if the store has several."""
        return self._context.database

    @property
    def request_count(self) -> int:
        """How many statements this session has sent to PostgreSQL, unless it uses a connection of yours."""
        return self._connection.request_count

    @property
    def reads_with(self) -> SessionConnection:
        return self._connection

    def _loaded(self, document: BaseModel) -> None:
        for listener in self._listeners:
            listener.document_loaded(document)

    @property
    def events(self) -> QueryEventStore:
        return self._events

    def for_tenant(self, tenant: str) -> QuerySession:
        """Read the data of another tenant, over the same connection."""
        return self.for_stored_tenant(self._context.session_tenant(tenant))

    def for_stored_tenant(self, tenant: str) -> QuerySession:
        """The same for a tenant that has data in this database, so that this needs no check."""
        if tenant not in self._readers:
            self._readers[tenant] = QuerySession(
                self._context, self._reader.storage, self._connection, tenant, listeners=self._listeners
            )
        return self._readers[tenant]

    async def load[T: BaseModel](self, model: type[T], document_id: DocumentId) -> T | None:
        """A document by its id, or `None` if there is none.

        As in .NET, this also finds documents that are soft-deleted. Queries do not.
        """
        return only_one(await self.load_many(model, [document_id]), model.__name__, document_id)

    async def load_many[T: BaseModel](self, model: type[T], document_ids: Iterable[DocumentId]) -> list[T]:
        """The documents with these ids, in no particular order. Ids that do not exist are left out."""
        mapping = self._reader.storage.registry.mapping_for(model)
        ids = [check_id(mapping, document_id) for document_id in document_ids]
        return await self._reader.load(model, ids, across=True)

    async def load_json(self, model: type[BaseModel], document_id: DocumentId) -> str | None:
        """The stored JSON of a document, or `None` if there is none. As in `load`, it can be soft-deleted."""
        document_id = check_id(self._reader.storage.registry.mapping_for(model), document_id)
        return await self._reader.load_json(model, document_id)

    async def next_sequence_value(self, name: str) -> int:
        """The next number of a sequence of yours, such as ``"billing.invoice_numbers"``."""
        async with self._connection() as connection, connection.cursor(row_factory=scalar_row) as cursor:
            await cursor.execute(t"select nextval({name}::text::regclass)")
            number: int = (await cursor.fetchall())[0]
            return number

    async def check_exists(self, model: type[BaseModel], document_id: DocumentId) -> bool:
        """Whether there is a document with this id, without loading it. As in `load`, it can be soft-deleted."""
        document_id = check_id(self._reader.storage.registry.mapping_for(model), document_id)
        return await self._reader.exists(model, document_id)

    @overload
    async def batch[A, B](self, a: Awaitable[A], b: Awaitable[B], /) -> tuple[A, B]: ...
    @overload
    async def batch[A, B, C](self, a: Awaitable[A], b: Awaitable[B], c: Awaitable[C], /) -> tuple[A, B, C]: ...
    @overload
    async def batch[A, B, C, D](
        self, a: Awaitable[A], b: Awaitable[B], c: Awaitable[C], d: Awaitable[D], /
    ) -> tuple[A, B, C, D]: ...
    @overload
    async def batch[A, B, C, D, E](
        self, a: Awaitable[A], b: Awaitable[B], c: Awaitable[C], d: Awaitable[D], e: Awaitable[E], /
    ) -> tuple[A, B, C, D, E]: ...
    @overload
    async def batch[T](self, *reads: Awaitable[T]) -> tuple[T, ...]: ...
    async def batch(self, *reads: Awaitable[Any]) -> tuple[Any, ...]:
        """Do several reads of this session at once, to save round trips to the database::

            customer, orders, count = await session.batch(
                session.load(Customer, customer_id),
                session.query(Order).where(o.customer_id == customer_id).to_list(),
                session.query(Order).count(),
            )

        If one of them fails, they all do.
        """
        return tuple(await self._connection.batch(reads))

    def query[T: BaseModel](self, model: type[T]) -> Query[T]:
        """Search the documents of one type. Use `fields` to refer to their fields."""
        return Query(self._reader, model)

    def query_for_non_stale_data[T: BaseModel](
        self, model: type[T], timeout: timedelta, *, or_stale: bool = False
    ) -> Query[T]:
        """Like `query`, for documents that async projections build. It waits until they have seen all events::

            await session.query_for_non_stale_data(Trip, timedelta(seconds=5)).where(t.active).to_list()

        These are the events that are stored when the query runs, which needs a daemon in any process. If that takes
        longer than the `timeout`, it raises `ProjectionsBehindError`, or takes what there is if you allow `or_stale`
        data. To see only what you have just written yourself, `store.wait_for_projections` waits for less.
        """
        projections = self._context.projections.async_builders_of(model)

        async def wait(tenants: Sequence[str] | None) -> None:
            try:
                await wait_for_all(self._context, timeout, projections, tenants)
            except TimeoutError:
                if not or_stale:
                    raise

        return self.query(model).after(wait)

    async def query_sql[T: BaseModel](self, model: type[T], clauses: Template | None = None) -> list[T]:
        """Search documents with your own SQL. It follows the `from` clause, in which the table is called `d`::

            await session.query_sql(Order, t"where d.data ->> 'Carrier' = {carrier} order by d.id limit 10")

        If it begins with a condition, you can leave out the `where`.
        Values in braces are sent as parameters, and ``{Customer}`` stands for the table of another document type. The
        results include soft-deleted documents, as in .NET, but never those of other tenants. A table that you join has
        the documents of all tenants, so compare its `tenant_id`.
        """
        table = await self._reader.table(model)
        columns = sql.SQL(", ").join([sql.SQL("d.data::text"), *(sql.Identifier("d", c) for c in table.selected)])
        source = sql.SQL("{}").format(sql.Identifier(table.schema, table.mapping.table))
        conditions: list[sql.Composable] = [sql.SQL(table.narrowing)] if table.narrowing else []
        if table.mapping.conjoined:
            scope = self._reader.scope
            tenants = [self._tenant_id] if scope is None else scope.tenants
            if tenants is not None:
                conditions.append(sql.SQL("d.tenant_id = any({})").format(sql.Literal(list(tenants))))
        if conditions:
            source = sql.SQL("(select * from {} as d where {})").format(source, sql.SQL(" and ").join(conditions))
        clauses = await with_tables(self._reader, t"" if clauses is None else clauses)
        if is_condition(clauses):
            clauses = t"where {clauses:q}"
        async with self._connection() as connection, connection.cursor(row_factory=tuple_row) as cursor:
            await cursor.execute(t"select {columns:q} from {source:q} as d {clauses:q}")
            return [self._reader.read(table, row) for row in await cursor.fetchall()]

    @overload
    async def query_rows[A](self, types: type[A], query: Template) -> list[A]: ...
    @overload
    async def query_rows[A](self, types: tuple[type[A]], query: Template) -> list[tuple[A]]: ...
    @overload
    async def query_rows[A, B](self, types: tuple[type[A], type[B]], query: Template) -> list[tuple[A, B]]: ...
    @overload
    async def query_rows[A, B, C](
        self, types: tuple[type[A], type[B], type[C]], query: Template
    ) -> list[tuple[A, B, C]]: ...
    @overload
    async def query_rows(self, types: tuple[Any, ...], query: Template) -> list[tuple[Any, ...]]: ...
    async def query_rows(self, types: Any, query: Template) -> list[Any]:
        """Run a whole query of your own, and say what each column of the result is::

            await session.query_rows(
                (Customer, Order, int),
                t"select {Customer:c}, {Order:o}, count(*) over () "
                t"from {Customer} c join {Order} o on o.data ->> 'CustomerId' = c.id::text "
                t"where o.data ->> 'Carrier' = {carrier}",
            )

        ``{Order}`` stands for the table of a document type, and ``{Order:o}`` for a document from it, where the query
        calls the table ``o``. The tables of events are ``{Event}`` and ``{StreamState}``. Other models and lists are
        read from a column with JSON. Other values in braces are sent as parameters. With a single type instead of a
        tuple, the result has its values themselves.

        The query gets no conditions of its own, so it has to leave out other tenants and deleted documents itself.
        """
        return await RowQuery(self._reader, types if isinstance(types, tuple) else (types,), query).fetch(
            bare=not isinstance(types, tuple)
        )

    @overload
    def stream_rows[A](self, types: type[A], query: Template, batch_size: int = 1000) -> AsyncGenerator[A]: ...
    @overload
    def stream_rows[A](
        self, types: tuple[type[A]], query: Template, batch_size: int = 1000
    ) -> AsyncGenerator[tuple[A]]: ...
    @overload
    def stream_rows[A, B](
        self, types: tuple[type[A], type[B]], query: Template, batch_size: int = 1000
    ) -> AsyncGenerator[tuple[A, B]]: ...
    @overload
    def stream_rows[A, B, C](
        self, types: tuple[type[A], type[B], type[C]], query: Template, batch_size: int = 1000
    ) -> AsyncGenerator[tuple[A, B, C]]: ...
    @overload
    def stream_rows(
        self, types: tuple[Any, ...], query: Template, batch_size: int = 1000
    ) -> AsyncGenerator[tuple[Any, ...]]: ...
    def stream_rows(self, types: Any, query: Template, batch_size: int = 1000) -> AsyncGenerator[Any]:
        """Like `query_rows`, but while more rows are still being read, so that not all have to be in memory::

            async for customer, total in session.stream_rows((Customer, Decimal), t"select {Customer:c}, ..."):
                ...

        As with `Query.stream`, this uses a connection until the loop ends. The query has to be a ``select``.
        """
        is_tuple = isinstance(types, tuple)
        rows = RowQuery(self._reader, types if is_tuple else (types,), query)
        return rows.stream(batch_size, bare=not is_tuple)

    async def vector_projection_search(
        self,
        projection: str | type[VectorProjection],
        vector: Iterable[float],
        *,
        limit: int = 10,
        distance: VectorDistance = VectorDistance.COSINE,
    ) -> list[VectorTextMatch]:
        """The texts of a `VectorProjection` that are the closest to a vector, the closest first."""
        found = self._context.projections.find_member(projection)
        if not isinstance(found, VectorProjection):
            raise ConfigurationError(f"{found.name} is no VectorProjection")
        if self._context.conjoined:
            self._reader.require_one_tenant()
        await self._reader.storage.flat_table(found.table)
        schema = self._reader.storage.options.schema
        async with self._connection() as connection:
            return await found.search(connection, schema, self._tenant_id, vector, limit, distance)

    def version_for(self, document: BaseModel) -> UUID | int | None:
        """The version or revision a document was loaded or saved with, without asking the database.

        It is `None` for new documents, and for types that check neither.
        """
        mapping = self._reader.storage.registry.mapping_for(type(document))
        return None if mapping.concurrency is Concurrency.NONE else known_version(mapping, document)

    @repeatable
    async def metadata_for(self, document: BaseModel) -> DocumentMetadata | None:
        """What Marten recorded about a document, or `None` if it is not stored."""
        table = await self._reader.table_of_tenant(type(document))
        query = sql.SQL("select * from {} where id = %(id)s{}").format(
            sql.Identifier(table.schema, table.mapping.table),
            sql.SQL(" and tenant_id = %(tenant)s" if table.mapping.conjoined else ""),
        )
        async with self._connection(single=True) as connection, connection.cursor(row_factory=dict_row) as cursor:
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
            stored_type=row.get("mt_doc_type"),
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
        listeners: Sequence[SessionListener] = (),
        log: ChangeLog | None = None,
        tracking: Tracking = Tracking.NONE,
        check_versions: bool = True,
        parent: DocumentSession | None = None,
    ) -> None:
        super().__init__(
            context,
            storage,
            connection or SessionConnection(context.connect),
            tenant_id,
            listeners=listeners,
            tracking=tracking,
            parent=parent,
        )
        self._log = log or ChangeLog()
        self._tombstones = tombstones
        self.metadata = metadata or SessionMetadata()
        """Recorded with every change this session saves."""
        self._events: EventStore = EventStore(context, self._connection, self._reader.untracked, self)
        self._changes = DocumentChanges(self._reader, self.metadata, check_versions=check_versions)
        self._messages: list[tuple[object, MessageMetadata]] = []
        self._participants: list[tuple[TransactionParticipant, Callable[[], Awaitable[None]] | None]] = []
        self._last_appended: EventPosition | None = None
        self._nested: dict[str, DocumentSession] = {}
        """Sessions of other tenants that are saved with this one."""

    @property
    @override
    def events(self) -> EventStore:
        return self._events

    @override
    def for_tenant(self, tenant: str) -> DocumentSession:
        """Read and change the data of another tenant. `save_changes` of this session also saves those changes::

        session.for_tenant("acme").store(order)
        await session.save_changes()
        """
        return self.for_stored_tenant(self._context.session_tenant(tenant))

    @override
    def for_stored_tenant(self, tenant: str) -> DocumentSession:
        if tenant == self._tenant_id:
            return self
        if tenant not in self._nested:
            self._nested[tenant] = _TenantSession(self, tenant)
        return self._nested[tenant]

    def store(self, *documents: BaseModel) -> None:
        """Save documents, whether or not they exist.

        A UUID id that is not set is assigned now, and an integer id when the session is saved.
        """
        self._add(*writes(documents, Write.STORE))

    def insert(self, *documents: BaseModel) -> None:
        """Save new documents. Fails with `DocumentAlreadyExistsError` if one exists."""
        self._add(*writes(documents, Write.INSERT))

    def update(self, *documents: BaseModel) -> None:
        """Save existing documents. Fails with `DocumentNotFoundError` if one does not exist."""
        self._add(*writes(documents, Write.UPDATE))

    def update_expected_version(self, document: BaseModel, version: UUID) -> None:
        """Save a document only if it is still at this version, and fail with `ConcurrencyError` otherwise."""
        self._require(type(document), Concurrency.OPTIMISTIC)
        self._add(WriteDocument(document, Write.STORE, expected=version))

    def update_revision(self, document: BaseModel, revision: int) -> None:
        """Save a document as this revision. Fails with `ConcurrencyError` unless it is higher than the stored one."""
        self._require(type(document), Concurrency.REVISIONS)
        self._add(WriteDocument(document, Write.STORE, expected=revision))

    def try_update_revision(self, document: BaseModel, revision: int) -> None:
        """Like `update_revision`, but do nothing if the stored revision is not lower."""
        self._require(type(document), Concurrency.REVISIONS)
        self._add(WriteDocument(document, Write.STORE, expected=revision, ignore_conflict=True))

    @overload
    def delete(self, target: BaseModel, /) -> None: ...
    @overload
    def delete(self, target: type[BaseModel], document_id: DocumentId, /) -> None: ...
    def delete(self, target: BaseModel | type[BaseModel], document_id: DocumentId | None = None, /) -> None:
        """Delete a document: ``delete(order)`` or ``delete(Order, order_id)``. It need not exist.

        Types that use soft deletes are only marked as deleted, and so is the given document itself.
        """
        self._delete(self._deletion(target, document_id, hard=False))
        if not isinstance(target, type):
            mapping = self._reader.storage.registry.mapping_for(type(target))
            if mapping.soft_deleted:
                show_deleted(mapping, target)

    @overload
    def hard_delete(self, target: BaseModel, /) -> None: ...
    @overload
    def hard_delete(self, target: type[BaseModel], document_id: DocumentId, /) -> None: ...
    def hard_delete(self, target: BaseModel | type[BaseModel], document_id: DocumentId | None = None, /) -> None:
        """Remove a document, even if its type uses soft deletes."""
        self._delete(self._deletion(target, document_id, hard=True))

    @overload
    def delete_expected_version(self, document: BaseModel, version: UUID | int, /) -> None: ...
    @overload
    def delete_expected_version(
        self, model: type[BaseModel], document_id: DocumentId, version: UUID | int, /
    ) -> None: ...
    def delete_expected_version(self, target: BaseModel | type[BaseModel], *given: Any) -> None:
        """Delete a document only if it is still at this version or revision::

            session.delete_expected_version(order, version)
            session.delete_expected_version(Order, order_id, version)

        Otherwise, or if it is gone already, `save_changes` fails with `ConcurrencyError`.
        """
        self._check_version(target, *given)
        self.delete(target, *given[:-1])

    @overload
    def assert_expected_version(self, document: BaseModel, version: UUID | int, /) -> None: ...
    @overload
    def assert_expected_version(
        self, model: type[BaseModel], document_id: DocumentId, version: UUID | int, /
    ) -> None: ...
    def assert_expected_version(self, target: BaseModel | type[BaseModel], *given: Any) -> None:
        """Save the other changes only if a document that they depend on is still at this version or revision.

        Otherwise, or if it is gone, `save_changes` fails with `ConcurrencyError`. The document itself is not changed.
        """
        self._check_version(target, *given)

    def _check_version(self, target: BaseModel | type[BaseModel], *given: DocumentId) -> None:
        *document_id, version = given
        deletion = self._deletion(target, document_id[0] if document_id else None, hard=False)
        concurrency = self._reader.storage.registry.mapping_for(deletion.model).concurrency
        expected = {Concurrency.OPTIMISTIC: UUID, Concurrency.REVISIONS: int}.get(concurrency)
        if expected is None:
            raise ConfigurationError(f"{deletion.model.__name__} is not registered with `concurrency`")
        if not isinstance(version, expected) or not isinstance(version, UUID | int):
            raise ConfigurationError(f"versions of {deletion.model.__name__} are of type {expected.__name__}")
        self._changes.add(CheckVersion(deletion.model, deletion.id, version))

    def _delete(self, deletion: DeleteDocument) -> None:
        self._changes.add(deletion)
        self._tracker.forget(deletion.model, deletion.id)

    def delete_where(
        self, model: type[BaseModel], *conditions: Criterion, tenants: Tenants = SessionTenant.OWN
    ) -> None:
        """Delete every document that meets all of these conditions.

        In a multi-tenant table, `tenants` can name other tenants than that of the session, or be `None` for all.
        """
        self._where(self._about(model, tenants), model, conditions, Deletion.DELETE)

    def hard_delete_where(
        self, model: type[BaseModel], *conditions: Criterion, tenants: Tenants = SessionTenant.OWN
    ) -> None:
        """Remove every document that meets all of these conditions, including those that are soft-deleted.

        For `tenants`, see `delete_where`.
        """
        query = self._about(model, tenants)
        soft_deleted = self._reader.storage.registry.mapping_for(model).soft_deleted
        self._where(query.include_deleted() if soft_deleted else query, model, conditions, Deletion.HARD_DELETE)

    def undo_delete_where(
        self, model: type[BaseModel], *conditions: Criterion, tenants: Tenants = SessionTenant.OWN
    ) -> None:
        """Bring back soft-deleted documents that meet all of these conditions. For `tenants`, see `delete_where`."""
        self._where(self._about(model, tenants).only_deleted(), model, conditions, Deletion.UNDO_DELETE)

    def patch[T: BaseModel](self, model: type[T], document_id: DocumentId) -> Patch[T]:
        """Change parts of a document without loading it. Nothing happens if there is no such document::

        session.patch(Order, order_id).set(o.status, "sent").increment(o.count)
        """
        document_id = check_id(self._reader.storage.registry.mapping_for(model), document_id)
        return self._patch(model, self.query(model).with_id(document_id))

    def patch_where[T: BaseModel](
        self, model: type[T], *conditions: Criterion, tenants: Tenants = SessionTenant.OWN
    ) -> Patch[T]:
        """Change parts of every document that meets all of these conditions. For `tenants`, see `delete_where`."""
        return self._patch(model, self._about(model, tenants).where(*_required(conditions)))

    def _about[T: BaseModel](self, model: type[T], tenants: Tenants) -> Query[T]:
        query = self.query(model)
        match tenants:
            case SessionTenant.OWN:
                return query
            case None:
                return query.for_all_tenants()
            case str():
                return query.for_tenants(tenants)
            case _:
                return query.for_tenants(*tenants)

    def _patch[T: BaseModel](self, model: type[T], query: Query[T]) -> Patch[T]:
        patch = Patch[T](self._reader.storage.registry.mapping_for(model), self._reader.storage.serializer)
        self._changes.add(PatchWhere(query, model, patch))
        return patch

    def _add(self, *changes: WriteDocument) -> None:
        for change in changes:
            self._changes.assign_id(change.document)
        self._tracker.added(change.document for change in changes)
        self._changes.add(*changes)
        for change in changes:
            for listener in self._listeners:
                listener.document_added(change.document)

    def _where(
        self, query: Query[Any], model: type[BaseModel], conditions: tuple[Criterion, ...], deletion: Deletion
    ) -> None:
        self._changes.add(DeleteWhere(query.where(*_required(conditions)), model, deletion))

    def _deletion(
        self, target: BaseModel | type[BaseModel], document_id: DocumentId | None, *, hard: bool
    ) -> DeleteDocument:
        model = target if isinstance(target, type) else type(target)
        mapping = self._reader.storage.registry.mapping_for(model)
        if not isinstance(target, type):
            document_id = getattr(target, mapping.id_field)
        if document_id is None:
            raise ConfigurationError(f"{model.__name__} needs an id to be deleted")
        return DeleteDocument(model, check_id(mapping, document_id), hard)

    def _require(self, model: type[BaseModel], concurrency: Concurrency) -> None:
        if self._reader.storage.registry.mapping_for(model).concurrency is not concurrency:
            raise ConfigurationError(f"{model.__name__} is not registered with Concurrency.{concurrency.name}")

    def queue_sql(self, statement: Template) -> None:
        """Run your own SQL when the session is saved, after the changes that were made before it::

            session.queue_sql(t"update stock set count = count - 1 where item = {item}")

        Values in braces are sent as parameters, and ``{Order}`` stands for the table of a document type. Listeners are
        not told about it.
        """
        self._changes.add(RunSql(statement))

    def add_transaction_participant(
        self, participant: TransactionParticipant, after_commit: Callable[[], Awaitable[None]] | None = None
    ) -> None:
        """Call this with the connection as the last thing before the next save is committed.

        If it fails, nothing is saved. It must not commit. A save that is tried again, for instance after a deadlock,
        also calls it again. Only when `after_commit` is called has it happened for good, unless the session is in a
        transaction of your own.
        """
        self._participants.append((participant, after_commit))

    def publish_message(self, message: object, metadata: MessageMetadata | None = None) -> None:
        """Give a message to `StoreOptions.message_outbox` when the session is saved. Without one, it is discarded."""
        self._messages.append((message, metadata or self._message_metadata()))

    def _message_metadata(self) -> MessageMetadata:
        return MessageMetadata(tenant_id=self._tenant_id, correlation_id=self.metadata.correlation_id)

    async def save_changes(self) -> None:
        """Write every pending change in one transaction, and bring inline snapshots up to date in it.

        If it fails, nothing is written and the changes stay. That is a `ConcurrencyError` if another save was faster.
        """
        if self._connection.is_batching:
            raise ConfigurationError("a batch is for reading, so save the session after it")
        try:
            await self._save_changes()
        except psycopg.Error as error:
            if is_disconnected(error):
                await self._connection.recover()  # Or the next save would fail as well.
            if isinstance(error, psycopg.errors.SerializationFailure):
                raise ConcurrencyError("Another save changed what this session has read or written.") from error
            raise

    async def _save_changes(self) -> None:
        self._find_changes()
        listeners = self._listeners if self._is_pending else ()
        for listener in listeners:
            await listener.before_save_changes(self)
        if listeners:
            self._find_changes()
        await self._changes.prepare()
        self._hand_over_global()
        for change in self._changes.pending:
            if isinstance(change, WriteDocument) and (session := self._of_tenant(change.tenant)):
                session._tracker.added([change.document])  # Its id may be new.
        for session in self._all:
            await session._events.prepare()
        # A transaction that is already open cannot be repeated.
        for delay in SAVE_DELAYS if self._connection.can_repeat else ():
            try:
                effects = await self._save_once()
            except psycopg.Error as error:
                if not can_save_again(error):
                    raise
                await pause(delay)
            else:
                break
        else:
            effects = await self._save_once()
        for session in self._all:
            session._events.remember(self._log)
        self._remember_saved()
        changes = self._log.change_set()
        if self._context.options.telemetry.event_counters:
            count_events(changes.events)
        describe_saved(self._connection.span, self._log)
        await effects.after_commit()
        for listener in listeners:
            await listener.after_commit(self, changes)

    def _hand_over_global(self) -> None:
        for session in [*self._all]:  # This can add one for the default tenant.
            session._events.hand_over_global()

    def _of_tenant(self, tenant: str) -> DocumentSession | None:
        return self if tenant == self._tenant_id else self._nested.get(tenant)

    def _find_changes(self) -> None:
        """Save the documents that were changed, in a session that tracks changes."""
        for session in self._all:
            changed = [document for document in session._tracker.changed() if not session._changes.is_written(document)]
            for document in changed:
                mapping = self._reader.storage.registry.mapping_for(type(document))
                # As in .NET, these become the next revision whatever it is, but an optimistic version is checked.
                expected = 0 if mapping.concurrency is Concurrency.REVISIONS else None
                session._changes.add(WriteDocument(document, Write.STORE, expected=expected))

    def _remember_saved(self) -> None:
        """Let the sessions know what is in the database now."""
        for (tenant, model, document_id), document in self._log.last.items():
            if session := self._of_tenant(tenant):
                session._tracker.saved(model, document_id, document)
        for model in {model for operation, model in self._log.operations if operation == "patch"}:
            for session in self._all:
                session._tracker.forget_type(model)

    @property
    def pending_changes(self) -> ChangeSet:
        """What `save_changes` would do to documents, including those of `for_tenant`.

        In a session that tracks changes, this looks for documents that were changed. Events are in `pending_streams`.
        """
        self._find_changes()
        return ChangeLog.of_pending(self._changes.pending, self._changes.id_of).change_set()

    @property
    def pending_streams(self) -> tuple[PendingAppend, ...]:
        """The streams that get events when this is saved, including those of `for_tenant`.

        A `SessionListener` can use this in `before_save_changes`. Afterwards there are none.
        """
        return tuple(append for session in self._all for append in session._events.pending_appends)

    @property
    def last_appended_position(self) -> EventPosition | None:
        """The last event that a save of this session has appended, in order to wait for projections of it.

        See `DocumentStore.wait_for_projections`. With `StoreOptions.partition_events_by_tenant`, each tenant has
        positions of its own. If a save was for several tenants, this is that of the last one.
        """
        return self._last_appended

    @property
    def _is_pending(self) -> bool:
        events = any(session._events.is_pending for session in self._all)
        return bool(self._changes.pending or events or self._messages or self._participants)

    @property
    def _all(self) -> Sequence[DocumentSession]:
        return (self, *self._nested.values())

    async def _save_once(self) -> SideEffects:
        # Anew for every attempt, because projections have their side effects again.
        effects = SideEffects(self._context.options.message_outbox, may_append=False, messages=[*self._messages])
        self._log = ChangeLog()
        try:
            await self._connection.begin()
            async with self._connection("marten.batch.pages.execution.started") as connection:
                if not await self._write_all(connection, effects):
                    await effects.before_commit(self._projection_session(effects))
                    for participant, _ in self._participants:
                        await participant(connection)
            await self._connection.commit()
        except BaseException:  # A cancelled save leaves gaps too.
            await self._connection.rollback()
            for tenant, sequences in effects.drawn.items():
                self._tombstones.enqueue(sequences, tenant)
            raise
        self._changes.saved()
        effects.callbacks = [after_commit for _, after_commit in self._participants if after_commit is not None]
        self._clear(saved=True)
        if drawn := {tenant: max(sequences) for tenant, sequences in effects.drawn.items() if sequences}:
            # With partitions, the numbers of different tenants cannot be compared.
            is_partitioned = self._context.options.partition_events_by_tenant
            tenant = [*drawn][-1] if is_partitioned else max(drawn, key=drawn.__getitem__)
            self._last_appended = EventPosition(drawn[tenant], tenant, self._context.database)
        return effects

    async def _write_all(self, connection: AsyncConnection[Any], effects: SideEffects) -> bool:
        """Write what is pending, and return whether the transaction has ended with that.

        It does if nothing comes after the last statements, and nothing but the database can refuse the save.
        """
        may_commit = self._connection.can_commit_early and not (self._participants or self._messages)
        writers = sum(session._events.has_work for session in self._all)
        await self._changes.flush(connection, may_commit=may_commit and writers == 0)
        self._log.record(self._changes.pending, self._changes.id_of)
        if may_commit and writers == 0 and is_committed(connection):
            return True
        may_commit = may_commit and writers == 1
        projects = bool(self._context.projections.inline)
        if projects and writers:
            await self._context.definitions.check_inline(connection)
        for session in self._all:
            session._log = self._log
            drawn = effects.drawn[session.tenant_id]
            if events := await session._events.flush(connection, drawn, may_commit=may_commit and not projects):
                self._log.events += events
                own = effects if self._context.options.inline_side_effects else None
                await session._project(connection, events, own, may_commit=may_commit and session._events.only_appends)
                if may_commit and is_committed(connection):
                    return True
            await session._events.finish(connection)
        return False

    async def _project(
        self,
        connection: AsyncConnection[Any],
        events: list[Event[Any]],
        effects: SideEffects | None,
        *,
        may_commit: bool = False,
    ) -> None:
        """Run the inline projections for events that were just appended."""
        if self._context.projections.inline:
            session = self._projection_session(effects)
            *others, last = session.in_order(self._context.projections.inline)
            for projection in others:
                await session.project(connection, projection, events, inline=True)
            await session.project(connection, last, events, inline=True, may_commit=may_commit)
            if not (may_commit and is_committed(connection)):
                await session.finish(connection)

    def _projection_session(self, effects: SideEffects | None, tenant: str | None = None) -> ProjectionSession:
        """A session that works in the transaction of this one."""
        return ProjectionSession(
            self._context,
            self._reader.storage,
            self._tombstones,
            self._tenant_id if tenant is None else tenant,
            connection=self._connection,
            metadata=self.metadata,
            side_effects=effects,
            log=self._log,
        )

    def eject_all_pending_changes(self) -> None:
        """Forget every change that has not been saved.

        A session that tracks changes no longer does so for the documents it has loaded.
        """
        self._changes.clear()
        for session in self._all:
            session._tracker.ignore_changes()
        self._clear(saved=False)

    def eject(self, document: BaseModel) -> None:
        """Forget a document, and do not save it."""
        self._changes.eject(lambda pending: pending is document)
        self._tracker.eject(document)

    def eject_all_of_type(self, model: type[BaseModel]) -> None:
        """Forget all documents of one type, and do not save them. They are still deleted or patched if you asked."""
        self._changes.eject(lambda pending: isinstance(pending, model))
        self._tracker.forget_type(model)

    def use_identity_map_for(self, model: type[BaseModel]) -> None:
        """Return the same object whenever this session loads the same document of this type, as `identity_session`."""
        self._tracker.include(model)

    def _clear(self, *, saved: bool) -> None:
        for session in self._all:
            session._events.clear(saved=saved)
        self._messages.clear()
        self._participants.clear()

    async def close(self) -> None:
        """Release what the session holds, such as locks on streams."""
        await self._connection.rollback()


class _TenantSession(DocumentSession):
    """The part of a session that is for another tenant."""

    def __init__(self, parent: DocumentSession, tenant: str) -> None:
        super().__init__(
            parent._context,
            parent._reader.storage,
            parent._tombstones,
            tenant,
            connection=parent._connection,
            metadata=parent.metadata,
            listeners=parent._listeners,
            tracking=parent._tracker.tracking,
            parent=parent,
        )
        self._parent = parent
        self._changes = parent._changes.for_reader(self._reader)
        self._participants = parent._participants

    @override
    def for_tenant(self, tenant: str) -> DocumentSession:
        return self._parent.for_tenant(tenant)

    @override
    def for_stored_tenant(self, tenant: str) -> DocumentSession:
        return self._parent.for_stored_tenant(tenant)

    @override
    def publish_message(self, message: object, metadata: MessageMetadata | None = None) -> None:
        self._parent.publish_message(message, metadata or self._message_metadata())

    @override
    async def save_changes(self) -> None:
        raise ConfigurationError("save the session that `for_tenant` was called on, which also saves these changes")

    @override
    def eject_all_pending_changes(self) -> None:
        self._parent.eject_all_pending_changes()


class ProjectionSession(DocumentSession):
    """What a projection works with, inside a transaction that someone else commits."""

    def __init__(self, *args: Any, side_effects: SideEffects | None, **settings: Any) -> None:  # noqa: ANN401
        super().__init__(*args, **settings)
        self.side_effects = side_effects
        """Those of the whole transaction, or `None` if there must not be any, as in a rebuild."""
        self.raised: list[tuple[StreamId, NewEvent[Any]]] = []
        """The events to append when all projections are done."""
        self._postponed: list[Change] = []
        """Documents to delete then, because others that refer to them may have to go first."""

    def in_order[P: SingleProjection](self, projections: Sequence[P]) -> list[P]:
        """Projections that run together, so that each finds the documents that its own have foreign keys to."""
        models = [each.aggregate_type if isinstance(each, AggregateSource) else None for each in projections]
        return [projections[i] for i in referring_last(self._reader.storage.registry, models)]

    @override
    def publish_message(self, message: object, metadata: MessageMetadata | None = None) -> None:
        """Like that of any session, but messages are also discarded while a projection is rebuilt."""
        if self.side_effects is not None:
            self.side_effects.messages.append((message, metadata or self._message_metadata()))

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
        isolation: Isolation | None = None,
        may_commit: bool = False,
    ) -> list[Event[Any]]:
        """Run one projection and write what it asks for, so that the next one can read it.

        With `may_commit`, it is the last one, and the transaction can end with that if `finish` has nothing to do.

        Returns what a later stage of a composite projection is told about it.
        """
        runner = ProjectionRunner(self, self._reader, self._context, connection, inline=inline, isolation=isolation)
        if isinstance(projection, EventProjection) and projection.tracks_documents:
            self._track(Tracking.IDENTITY)
        try:
            changes = await runner.run(projection, events)
        finally:
            self._track(Tracking.NONE)
        registry = self._reader.storage.registry
        for change in changes:
            if (
                isinstance(change, DeleteDocument)
                and (change.hard or not registry.mapping_for(change.model).soft_deleted)
                and is_referred_to(registry, change.model)
            ):
                self._postponed.append(change)
            else:
                self._changes.add(change)
        await self._write(connection, may_commit=may_commit and not self._has_more)
        return outcomes(projection, changes, self._tenant_id)

    @property
    def _has_more(self) -> bool:
        """Whether something has to happen after the documents are written."""
        messages = self.side_effects.messages if self.side_effects is not None else ()
        events = any(session._events.is_pending for session in self._all)
        return bool(self._postponed or self.raised or messages or self._participants or events)

    def _track(self, tracking: Tracking) -> None:
        for session in self._all:
            session._tracker.start(tracking)

    async def refold(
        self,
        connection: AsyncConnection[Any],
        source: AggregateSource[Any],
        document_id: DocumentId,
        events: Sequence[Event[Any]],
        unreadable: Sequence[Failure],
        *,
        discard: bool,
        resume_after: int,
        go_on: bool,
    ) -> None:
        """Build one document again, or `go_on` with it, and write it."""
        runner = ProjectionRunner(self, self._reader, self._context, connection, inline=False)
        changes = await runner.refold(
            source, document_id, events, unreadable, discard=discard, resume_after=resume_after, go_on=go_on
        )
        self._changes.add(*changes)
        await self._write(connection)

    async def rebuild(
        self,
        connection: AsyncConnection[Any],
        source: AggregateSource[Any],
        stream_id: StreamId,
        events: Sequence[Event[Any]],
    ) -> None:
        """Build one document again and write it, without side effects."""
        runner = ProjectionRunner(self, self._reader, self._context, connection, inline=False)
        self._changes.add(*await runner.rebuild(source, stream_id, events))
        await self._write(connection)

    async def lock_documents(
        self, connection: AsyncConnection[Any], source: AggregateSource[Any], ids: Iterable[DocumentId]
    ) -> None:
        """Keep inline projections from changing these documents."""
        runner = ProjectionRunner(self, self._reader, self._context, connection, inline=True)
        await runner.lock_documents(source, ids)

    async def rebuild_group(
        self,
        connection: AsyncConnection[Any],
        source: AggregateSource[Any],
        grouping: MultiStreamProjection[Any],
        document_id: DocumentId,
        events: Sequence[Event[Any]],
    ) -> None:
        """Like `rebuild`, for a document that is built from events of many streams."""
        runner = ProjectionRunner(self, self._reader, self._context, connection, inline=False)
        self._changes.add(*await runner.rebuild_group(source, grouping, document_id, events))
        await self._write(connection)

    async def run(self, connection: AsyncConnection[Any], action: Callable[[DocumentSession], Awaitable[None]]) -> None:
        """Let a function change documents, and write them."""
        await action(self)
        await self._write(connection)

    async def _write(self, connection: AsyncConnection[Any], *, may_commit: bool = False) -> None:
        if any(session._events.has_appends for session in self._all):
            raise ConfigurationError(
                "projections cannot append events to the session they are given; see `raise_side_effects`"
            )
        await self.flush(connection, may_commit=may_commit)

    async def flush(self, connection: AsyncConnection[Any], *, may_commit: bool = False) -> None:
        """Write the pending changes to documents. This only ends the transaction if it may."""
        await self._changes.prepare()
        await self._changes.flush(connection, may_commit=may_commit)
        self._log.record(self._changes.pending, self._changes.id_of)
        self._changes.saved()

    async def finish(self, connection: AsyncConnection[Any]) -> None:
        """Append events, and archive or delete streams, once every projection has read what it needs from them."""
        if self._postponed:
            self._changes.add(*self._postponed)
            self._postponed.clear()
            await self._write(connection)
        for stream_id, event in self.raised:
            self._events.append(stream_id, event)
        self.raised.clear()
        self._hand_over_global()
        for session in self._all:
            effects = self.side_effects
            drawn = effects.drawn[session.tenant_id] if effects else []
            session._log = self._log
            if events := await session._events.finish_projections(connection, drawn):
                self._log.events += events
                if effects is not None:
                    enabled = self._context.options.inline_side_effects
                    effects = replace(effects, may_append=False) if enabled else None
                await session._project(connection, events, effects)

    async def complete(self) -> None:
        """Write everything that is pending, without ending the transaction."""
        async with self._connection() as connection:
            await self.flush(connection)
            await self.finish(connection)


class SubscriptionSession(ProjectionSession):
    """What a subscription works with. Its changes are saved together with the progress of the subscription."""

    def __init__(self, *args: Any, **settings: Any) -> None:  # noqa: ANN401
        super().__init__(*args, **settings)
        self._tenants: dict[str, ProjectionSession] = {}

    @override
    def for_tenant(self, tenant: str) -> DocumentSession:
        """A session for another tenant, whose changes are saved with those of this one."""
        if tenant == self._tenant_id:
            return self
        if tenant not in self._tenants:
            self._tenants[tenant] = self._projection_session(self.side_effects, tenant)
        return self._tenants[tenant]

    @override
    async def flush(self, connection: AsyncConnection[Any], *, may_commit: bool = False) -> None:
        await super().flush(connection)
        await self.finish(connection)
        for session in self._tenants.values():
            await session.flush(connection)
            await session.finish(connection)


def _required(conditions: tuple[Criterion, ...]) -> tuple[Criterion, ...]:
    if not conditions:
        raise ConfigurationError("give at least one condition; use sqlalchemy.true() for every document")
    return conditions
