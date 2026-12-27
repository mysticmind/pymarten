"""The entry point: one `DocumentStore` per database and configuration."""

from collections.abc import AsyncGenerator, Collection, Iterable
from contextlib import asynccontextmanager
from datetime import timedelta
from types import TracebackType
from typing import Self
from weakref import WeakSet

from psycopg import AsyncConnection, sql
from psycopg_pool import AsyncConnectionPool

from pymarten.connection import SessionConnection
from pymarten.documents.mapping import DocumentRegistry
from pymarten.documents.storage import DocumentStorage
from pymarten.errors import ConfigurationError, SchemaMismatchError, StreamId
from pymarten.events.context import EventStoreContext
from pymarten.events.daemon import (
    DaemonOptions,
    ProjectionDaemon,
    ProjectionProgress,
    read_progress,
    wait_for_projections,
)
from pymarten.events.projections import ProjectionRegistry
from pymarten.events.registry import EventRegistry
from pymarten.events.subscriptions import DeadLetterEvent
from pymarten.events.tombstones import TombstoneWriter
from pymarten.listeners import SessionListener
from pymarten.options import DEFAULT_TENANT, AutoCreate, StoreOptions, TenancyStyle
from pymarten.schema.storage import MartenStorage, update_event_store
from pymarten.schema.validation import EventSchema, inspect_schema
from pymarten.serialization import JsonSerializer
from pymarten.session import DocumentSession, QuerySession


class DocumentStore:
    """A Marten store. Use it as a context manager, for the lifetime of the application::

        async with DocumentStore(dsn) as store:
            async with store.lightweight_session() as session:
                session.events.append(order_id, OrderShipped(carrier="DHL"))
                await session.save_changes()

    Opening the store checks the event store in the database, if there is one, and fails if it does not fit the options.
    With `auto_create` options that allow updates, that waits until the event store is first used, as the tables of
    documents always do.
    """

    def __init__(self, conninfo: str, options: StoreOptions | None = None) -> None:
        self.options = options or StoreOptions()
        self.events = EventRegistry()
        self.documents = DocumentRegistry(self.options)
        self.documents.register(
            DeadLetterEvent, tenancy=TenancyStyle.SINGLE, dotnet_type="JasperFx.Events.Daemon.DeadLetterEvent"
        )
        self.projections = ProjectionRegistry(self.options, self.documents, self.events)
        self.storage = MartenStorage(
            conninfo, self.options, self.documents, self.events, self.projections, self._forget_schema
        )
        """Compares the database with what the store needs, and updates it. The store need not be open."""
        self._conninfo = conninfo
        self._pool = AsyncConnectionPool(conninfo, open=False)
        self._context: EventStoreContext | None = None
        self._storage: DocumentStorage | None = None
        self._tombstones: TombstoneWriter | None = None
        self._daemons = WeakSet[ProjectionDaemon]()

    async def __aenter__(self) -> Self:
        await self._pool.open(wait=True)
        try:
            async with self._pool.connection() as connection:
                updates = self.options.auto_create in (AutoCreate.CREATE_OR_UPDATE, AutoCreate.ALL)
                found = None if updates else await inspect_schema(connection, self.options)
        except BaseException:
            await self._pool.close()
            raise
        self._context = EventStoreContext(
            options=self.options,
            registry=self.events,
            projections=self.projections,
            serializer=(serializer := JsonSerializer(self.options.json)),
            connect=self._pool.connection,
            open_schema=self._open_event_store,
            found=found,
        )
        self._storage = DocumentStorage(self._conninfo, self.options, self.documents, serializer)
        self._tombstones = TombstoneWriter(self._context)
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        tombstones, self._context, self._storage, self._tombstones = self._tombstones, None, None, None
        try:
            if tombstones is not None:
                await tombstones.drain()
        finally:
            await self._pool.close()

    @asynccontextmanager
    async def lightweight_session(
        self, *, tenant: str | None = None, listeners: Iterable[SessionListener] = ()
    ) -> AsyncGenerator[DocumentSession]:
        """A session that reads and writes. Changes that are not saved are discarded.

        Its own listeners come after those of the store.
        """
        context, storage, tombstones = self._require_open()
        session = DocumentSession(
            context, storage, tombstones, self._tenant(tenant), listeners=[*self.options.listeners, *listeners]
        )
        try:
            yield session
        finally:
            await session.close()

    @asynccontextmanager
    async def query_session(
        self, *, tenant: str | None = None, listeners: Iterable[SessionListener] = ()
    ) -> AsyncGenerator[QuerySession]:
        """A session that only reads."""
        context, storage, _ = self._require_open()
        yield QuerySession(
            context,
            storage,
            SessionConnection(context.connect),
            self._tenant(tenant),
            listeners=[*self.options.listeners, *listeners],
        )

    def projection_daemon(self, options: DaemonOptions | None = None) -> ProjectionDaemon:
        """Runs the async projections and subscriptions that are registered by now."""
        context, storage, tombstones = self._require_open()
        daemon = ProjectionDaemon(self._conninfo, context, storage, tombstones, options or DaemonOptions())
        self._daemons.add(daemon)
        return daemon

    async def rebuild_single_stream(
        self, projection: str | type, stream_id: StreamId, *, tenant: str | None = None
    ) -> None:
        """Repair the document that a single-stream projection has built from one stream.

        See `ProjectionDaemon.rebuild_identity`. This uses the daemon of this store that runs the projection, if any.
        """
        self._require_open()
        found = self.projections.find(projection)
        running = (daemon for daemon in self._daemons if daemon.runs(found))
        daemon = next(running, None) or self.projection_daemon()
        await daemon.rebuild_identity(projection, stream_id, tenant=self._tenant(tenant))

    async def mark_events_as_skipped(self, sequences: Collection[int], *, tenant: str | None = None) -> None:
        """Leave events out from now on, without deleting them, because they should never have been appended.

        Aggregates, projections, subscriptions and `fetch_stream` then ignore them. Documents that have been built
        from them stay as they are until you repair them, for example with `rebuild_single_stream`. With a tenant,
        only events of that tenant are marked.
        """
        context, _, _ = self._require_open()
        await context.prepare()
        query = sql.SQL("update {} set is_skipped = true where seq_id = any(%(sequences)s)").format(
            context.table("mt_events")
        )
        if tenant is not None:
            query += sql.SQL(" and tenant_id = %(tenant)s")
        async with self._pool.connection() as connection:
            await connection.execute(query, {"sequences": list(sequences), "tenant": tenant and self._tenant(tenant)})

    async def projection_progress(self) -> list[ProjectionProgress]:
        """How far async projections have come, including those of .NET, and the high water mark."""
        return await read_progress(self._require_open()[0])

    async def wait_for_non_stale_projection_data(self, timeout: timedelta) -> None:  # noqa: ASYNC109
        """Wait until a daemon, in any process, has applied the events that are stored now.

        Fails with `ProjectionsBehindError` if that takes too long.
        """
        await wait_for_projections(self._require_open()[0], timeout)

    async def _open_event_store(self) -> EventSchema:
        async with await AsyncConnection.connect(self._conninfo) as connection:
            await update_event_store(connection, self.options)
            if schema := await inspect_schema(connection, self.options):
                return schema
        raise SchemaMismatchError(
            f"schema {self.options.schema!r} has no Marten 10 event store; create it, or let PyMarten do so with"
            " StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)"
        )

    async def _forget_schema(self) -> None:
        """Look again at a database that has changed."""
        if self._context is None or self._storage is None:
            return
        async with self._pool.connection() as connection:
            self._context.found = await inspect_schema(connection, self.options)
        self._storage.forget_tables()

    def _require_open(self) -> tuple[EventStoreContext, DocumentStorage, TombstoneWriter]:
        if self._context is None or self._storage is None or self._tombstones is None:
            raise ConfigurationError("the store is not open; use it with `async with`")
        return self._context, self._storage, self._tombstones

    def _tenant(self, tenant: str | None) -> str:
        if self.options.tenancy is TenancyStyle.SINGLE:
            if tenant is not None and not self.documents.has_tenants:
                raise ConfigurationError("this store has no tenants")
            return tenant or DEFAULT_TENANT
        if not tenant:
            raise ConfigurationError("this store is multi-tenant, so a session needs a tenant")
        return tenant
