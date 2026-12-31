"""The entry point: one `DocumentStore` per database and configuration."""

from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Collection,
    Generator,
    Iterable,
    Mapping,
    Sequence,
)
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from functools import partial
from types import TracebackType
from typing import Any, Self
from weakref import WeakSet

from psycopg import AsyncConnection, sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, RootModel

from pymarten.batching import batches
from pymarten.cleaning import DatabaseCleaner
from pymarten.connection import Connect, SessionConnection, SessionOptions, joining, limited
from pymarten.documents.bulk import BulkInsert, BulkInsertMode
from pymarten.documents.changes import DocumentChanges
from pymarten.documents.expressions import Criterion
from pymarten.documents.index_usage import DocumentIndexUsage, fetch_index_usage
from pymarten.documents.insight import DocumentUsage, describe_documents
from pymarten.documents.mapping import DocumentRegistry
from pymarten.documents.query import Reader, TenantScope
from pymarten.documents.storage import DocumentStorage
from pymarten.documents.tracking import Tracking
from pymarten.errors import ConfigurationError, DefaultTenantError, SchemaMismatchError, StreamId, WrongDatabaseError
from pymarten.events.boundaries import EventBoundary
from pymarten.events.bulk import BulkEvents, NewStream
from pymarten.events.context import EventStoreContext, find_tag_types
from pymarten.events.daemon import (
    DaemonOptions,
    ProjectionDaemon,
)
from pymarten.events.deciders import Decide, repeat
from pymarten.events.definition_tracking import ProjectionDefinitionState
from pymarten.events.high_water import HighWaterAdvance, HighWaterDetector, HighWaterPreview
from pymarten.events.insight import AggregateStreamStats, EventStoreUsage, describe, fetch_stream_stats
from pymarten.events.model import Event, StreamState
from pymarten.events.operations import EventStream, StreamReference
from pymarten.events.parking import delete_progress
from pymarten.events.progress import (
    EventPosition,
    EventSpan,
    ProjectionProgress,
    ProjectionStatus,
    ProjectionWait,
    ShardState,
    correct_progress,
    count_events,
    first_events_after,
    last_issued,
    partitions,
    read_floor,
    read_progress,
    wait_for_all,
    wait_for_position,
    write_floor,
)
from pymarten.events.projections import ProjectionLifecycle, ProjectionRegistry
from pymarten.events.registry import EventRegistry
from pymarten.events.rewriting import Rewrite, RewriteCursor, RewriteProgress
from pymarten.events.shards import shard_names
from pymarten.events.subscriptions import DeadLetterEvent
from pymarten.events.tag_storage import TagPage, TagStore
from pymarten.events.tags import TagQuery
from pymarten.events.tombstones import TombstoneWriter
from pymarten.listeners import SessionListener
from pymarten.liveness import Lifeline, OwnConnection
from pymarten.metadata import SessionMetadata
from pymarten.naming import event_alias
from pymarten.options import DEFAULT_TENANT, AutoCreate, StoreOptions, TargetServer, TenancyStyle
from pymarten.row_security import access_of, apply_access, current_settings
from pymarten.schema.storage import MartenStorage, update_event_store
from pymarten.schema.tenants import registered_tenants
from pymarten.schema.validation import EventSchema, inspect_schema
from pymarten.serialization import JsonSerializer
from pymarten.session import DocumentSession, QuerySession
from pymarten.statements import WatchedConnection
from pymarten.telemetry import SessionSpan, ambient_ids, database_uri


@dataclass(frozen=True, slots=True, kw_only=True)
class EventStoreStatistics:
    """The size of an event store."""

    event_count: int
    stream_count: int
    event_sequence_number: int
    """The last one that was drawn. Failed saves and deleted events make this higher than the number of events."""


class StoreModel:
    """What a store knows about documents and events, whichever database they are in."""

    def __init__(self, options: StoreOptions) -> None:
        self.options = options
        self.events = EventRegistry(
            self.options.event_names or event_alias, remembered_boundaries=self.options.remembered_boundaries
        )
        self.documents = DocumentRegistry(options)
        self.documents.register(
            DeadLetterEvent,
            tenancy=TenancyStyle.SINGLE,
            dotnet_type="JasperFx.Events.Daemon.DeadLetterEvent",
            schema=options.schema_of_events,
        )
        self.projections = ProjectionRegistry(options, self.documents, self.events)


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
        self._set_up(conninfo, StoreModel(options or StoreOptions()), None)

    def _set_up(self, conninfo: str, model: StoreModel, database: str | None) -> None:
        self.options = model.options
        self._command_timeout = model.options.command_timeout
        self.events = model.events
        self.documents = model.documents
        self.projections = model.projections
        if self.options.read_from is not TargetServer.ANY:
            # Everything else needs the primary server, whichever is named first.
            conninfo = make_conninfo(conninfo, target_session_attrs=TargetServer.PRIMARY.value)
        self._holds: Callable[[str], bool] = lambda _: True
        self.database = database
        """Which one of a `MultiDatabaseStore` this is."""
        self.storage = MartenStorage(
            conninfo, self.options, self.documents, self.events, self.projections, self._forget_schema
        )
        """Compares the database with what the store needs, and updates it. The store need not be open."""
        self.clean = DatabaseCleaner(
            conninfo, self.options, self.documents, self._settle, self._forget_schema, self._delete_stream
        )
        """Deletes documents and events for good. The store need not be open."""
        self._conninfo = conninfo
        self._lifeline = Lifeline(conninfo, self.options.check_connections_after)
        # With many databases, most of them are not in use at any time.
        idle = min(4, self.options.pool_size) if database is None else 0
        self._pool = self._make_pool(conninfo, idle)
        self._reading_pool = self._pool
        """For sessions that only read."""
        if self.options.read_from is not TargetServer.ANY:
            target = make_conninfo(conninfo, target_session_attrs=self.options.read_from.value)
            self._reading_pool = self._make_pool(target, 0)
        self._context: EventStoreContext | None = None
        self._storage: DocumentStorage | None = None
        self._tombstones: TombstoneWriter | None = None
        self._daemons = WeakSet[ProjectionDaemon]()

    def _make_pool(self, conninfo: str, idle: int) -> AsyncConnectionPool[AsyncConnection[Any]]:
        return self._lifeline.make_pool(
            WatchedConnection, min_size=idle, max_size=self.options.pool_size, conninfo=conninfo
        )

    @classmethod
    def part_of(
        cls,
        model: StoreModel,
        database: str,
        conninfo: str,
        holds: Callable[[str], bool],
        command_timeout: timedelta | None = None,
    ) -> Self:
        """The store for one database of a `MultiDatabaseStore`, which holds these tenants."""
        store = cls.__new__(cls)
        store._set_up(conninfo, model, database)
        store._holds = holds
        store._command_timeout = model.options.command_timeout or command_timeout
        return store

    @property
    def uri(self) -> str:
        """The name of the database and schema, without anything secret."""
        return database_uri(self._conninfo, self.options.schema)

    async def __aenter__(self) -> Self:
        # The pool would go on trying for a while, and not tell what is wrong.
        await (await OwnConnection.connect(self._conninfo)).close()
        await self._pool.open(wait=True)
        if self._reading_pool is not self._pool:
            await self._reading_pool.open()
        try:
            async with self._pool.connection() as connection:
                updates = self.options.auto_create in (AutoCreate.CREATE_OR_UPDATE, AutoCreate.ALL)
                found = None if updates else await inspect_schema(connection, self.options)
        except BaseException:
            await self._close_pools()
            raise
        self._context = EventStoreContext(
            options=self.options,
            registry=self.events,
            projections=self.projections,
            serializer=(serializer := JsonSerializer(self.options.json)),
            connect=self._pool.connection,
            open_schema=self._open_event_store,
            session_tenant=self._tenant,
            found=found,
            name=_name(self._conninfo, self.options.schema),
            database=self.database,
            uri=self.uri,
        )
        self._storage = DocumentStorage(self._lifeline, self.options, self.documents, serializer, self.storage)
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
            await self._close_pools()

    async def _close_pools(self) -> None:
        if self._reading_pool is not self._pool:
            await self._reading_pool.close()
        await self._pool.close()

    @asynccontextmanager
    async def lightweight_session(
        self,
        *,
        tenant: str | None = None,
        listeners: Iterable[SessionListener] = (),
        options: SessionOptions | None = None,
    ) -> AsyncGenerator[DocumentSession]:
        """A session that reads and writes. Changes that are not saved are discarded.

        In a trace of OpenTelemetry, `metadata` begins with the id of the trace as the correlation id, and the span that
        the current one is part of as the causation id.

        Its own listeners come after those of the store.
        """
        async with self._writing(tenant, listeners, Tracking.NONE, options) as session:
            yield session

    @asynccontextmanager
    async def identity_session(
        self,
        *,
        tenant: str | None = None,
        listeners: Iterable[SessionListener] = (),
        options: SessionOptions | None = None,
    ) -> AsyncGenerator[DocumentSession]:
        """Like `lightweight_session`, but loading or querying a document again returns the same object.

        It also finds documents that are not saved yet, if they are loaded by their id. Documents of other tenants, from
        queries that ask for them, are not remembered.
        """
        async with self._writing(tenant, listeners, Tracking.IDENTITY, options) as session:
            yield session

    @asynccontextmanager
    async def dirty_tracked_session(
        self,
        *,
        tenant: str | None = None,
        listeners: Iterable[SessionListener] = (),
        options: SessionOptions | None = None,
    ) -> AsyncGenerator[DocumentSession]:
        """Like `identity_session`, but `save_changes` also saves the documents that were changed without `store`.

        To find them, it serializes each document when it is loaded, and again for each save.
        """
        async with self._writing(tenant, listeners, Tracking.CHANGES, options) as session:
            yield session

    async def decide[C, T: BaseModel](
        self,
        state_type: type[T],
        stream_id: StreamReference,
        decide: Decide[C, T],
        command: C,
        *,
        tenant: str | None = None,
        expected_version: int | None = None,
        retries: int = 3,
    ) -> EventStream[T]:
        """Let a pure function decide which events follow from a command, and save them::

            def ship(command: ShipOrder, order: Order | None) -> OrderShipped | None: ...

            await store.decide(Order, order_id, ship, ShipOrder(carrier="DHL"))

        If others have changed the stream in the meantime, it decides again on the new state, at most `retries` times.
        After that, or if the caller gave an `expected_version`, this fails with `ConcurrencyError`. An error of the
        function is passed on, and nothing is saved.

        The result has the new `events` and the `current_version`. To save something else in the same transaction, use
        `session.events.decide`.
        """

        async def attempt() -> EventStream[T]:
            async with self.lightweight_session(tenant=tenant) as session:
                stream = await session.events.decide(
                    state_type, stream_id, decide, command, expected_version=expected_version
                )
                await session.save_changes()
                return stream

        return await repeat(attempt, retries if expected_version is None else 0)

    async def decide_by_tags[C, T: BaseModel](
        self,
        state_type: type[T],
        query: TagQuery,
        decide: Decide[C, T],
        command: C,
        *,
        tenant: str | None = None,
        retries: int = 3,
    ) -> EventBoundary[T]:
        """Like `decide`, for a decision that depends on the events with some tags, in whatever streams they are."""

        async def attempt() -> EventBoundary[T]:
            async with self.lightweight_session(tenant=tenant) as session:
                boundary = await session.events.decide_by_tags(state_type, query, decide, command)
                await session.save_changes()
                return boundary

        return await repeat(attempt, retries)

    @asynccontextmanager
    async def _writing(
        self,
        tenant: str | None,
        listeners: Iterable[SessionListener],
        tracking: Tracking,
        options: SessionOptions | None,
    ) -> AsyncGenerator[DocumentSession]:
        context, storage, tombstones = self._require_open()
        own_tenant = self._named_tenant(tenant)
        correlation_id, causation_id = ambient_ids()
        with self._connection(own_tenant, options) as connection:
            session = DocumentSession(
                context,
                storage,
                tombstones,
                own_tenant,
                connection=connection,
                metadata=SessionMetadata(correlation_id=correlation_id, causation_id=causation_id),
                listeners=[*self.options.listeners, *listeners],
                tracking=tracking,
                check_versions=options is None or options.check_versions,
            )
            try:
                yield session
            finally:
                await session.close()

    @contextmanager
    def _connection(
        self, tenant: str, options: SessionOptions | None = None, *, reads_only: bool = False
    ) -> Generator[SessionConnection]:
        span = SessionSpan(self.options.telemetry.track_connections, tenant)
        options = options or SessionOptions()
        timeout = options.timeout or self._command_timeout
        pool = self._reading_pool if reads_only else self._pool
        connect: Connect = pool.connection
        if options.connection is not None:
            connect = partial(joining, options.connection, self.documents.tenant_settings)
        elif options.isolation is not None or timeout is not None:
            connect = partial(limited, connect, options, timeout, reads_only=reads_only)
        connection = SessionConnection(
            connect,
            span,
            keeps=options.isolation is not None,
            is_nested=options.connection is not None,
            recover=pool.check,
            translate=self.options.translate_error,
        )
        try:
            yield connection
        finally:
            connection.end()
            span.end()

    @asynccontextmanager
    async def query_session(
        self,
        *,
        tenant: str | None = None,
        listeners: Iterable[SessionListener] = (),
        options: SessionOptions | None = None,
    ) -> AsyncGenerator[QuerySession]:
        """A session that only reads."""
        async with self._reading(self._named_tenant(tenant), listeners, options=options) as session:
            yield session

    @asynccontextmanager
    async def scoped_session(self, tenants: Collection[str] | None) -> AsyncGenerator[QuerySession]:
        """For the queries of a `MultiDatabaseStore`, which are for these tenants, or for all."""
        scope = TenantScope(None if tenants is None else tuple(tenants))
        async with self._reading(DEFAULT_TENANT, (), scope) as session:
            yield session

    @asynccontextmanager
    async def _reading(
        self,
        tenant: str,
        listeners: Iterable[SessionListener],
        scope: TenantScope | None = None,
        options: SessionOptions | None = None,
    ) -> AsyncGenerator[QuerySession]:
        context, storage, _ = self._require_open()
        with self._connection(tenant, options, reads_only=True) as connection:
            own = [*self.options.listeners, *listeners]
            try:
                yield QuerySession(context, storage, connection, tenant, listeners=own, scope=scope)
            finally:
                await connection.rollback()

    def projection_daemon(self, options: DaemonOptions | None = None) -> ProjectionDaemon:
        """Runs the async projections and subscriptions that are registered by now."""
        context, storage, tombstones = self._require_open()
        daemon = ProjectionDaemon(self._lifeline, context, storage, tombstones, options or DaemonOptions())
        self._daemons.add(daemon)
        return daemon

    async def _delete_stream(self, stream_id: StreamId, tenant: str | None) -> None:
        tenants = [tenant]
        if tenant is None and self.options.tenancy is TenancyStyle.CONJOINED:
            context, _, _ = self._require_open()
            await context.prepare()
            query = sql.SQL("select tenant_id from {} where id = %s order by 1").format(context.table("mt_streams"))
            async with self._pool.connection() as connection:
                tenants = [found for (found,) in await (await connection.execute(query, [stream_id])).fetchall()]
        if tenants:
            async with self.lightweight_session(tenant=tenants[0]) as session:
                for each in tenants:
                    (session.for_tenant(each) if each else session).events.tombstone_stream(stream_id)
                await session.save_changes()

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
        only events of that tenant are marked. With `partition_events_by_tenant`, that is required, because each tenant
        has events with the same numbers.
        """
        context, _, _ = self._require_open()
        if tenant is None and self.options.partition_events_by_tenant:
            raise ConfigurationError("name the tenant, because each has events with these sequence numbers")
        await context.prepare()
        query = sql.SQL("update {} set is_skipped = true where seq_id = any(%(sequences)s)").format(
            context.table("mt_events")
        )
        if tenant is not None:
            query += sql.SQL(" and tenant_id = %(tenant)s")
        async with self._pool.connection() as connection:
            await connection.execute(query, {"sequences": list(sequences), "tenant": tenant and self._tenant(tenant)})
        self._forget_aggregates()

    async def apply_event_data_masking(
        self, *conditions: Criterion, tenant: str | None = None, headers: Mapping[str, Any] | None = None
    ) -> int:
        """Remove protected information from stored events, with the rules of `store.events.add_masking_rule`::

            e = fields(Event)
            await store.apply_event_data_masking(e.stream_id == customer_id, headers={"masked": "case-17"})

        The conditions use the fields of `Event`, and also find archived and skipped events. Only events with a rule
        change, and only these get the headers. Returns how many that were. Documents and other projections keep what
        they were built from until you rebuild them.
        """
        if not conditions:
            raise ConfigurationError("apply_event_data_masking() needs a condition")
        async with self.lightweight_session(tenant=tenant) as session:
            count = 0
            for event in await session.events.query_all_raw_events().include_archived().where(*conditions).to_list():
                if (data := self.events.mask(event.data)) is not None:
                    changed = replace(event, data=data, headers={**(event.headers or {}), **(headers or {})} or None)
                    session.events.overwrite_event(changed)
                    count += 1
            await session.save_changes()
            return count

    async def rewrite_stored_events(
        self,
        *event_types: type[BaseModel],
        transforms: Mapping[type[BaseModel], Callable[[Any], BaseModel]] | None = None,
        tenant: str | None = None,
        stop_after: int | None = None,
        resume_from: RewriteCursor | None = None,
        batch_size: int = 500,
        pause: timedelta = timedelta(0),
        dry_run: bool = False,
        only_json: bool = False,
        on_progress: Callable[[RewriteProgress], Awaitable[None]] | None = None,
    ) -> RewriteProgress:
        """Store old events in the way they would be stored today::

            await store.rewrite_stored_events(CartOpened)
            await store.rewrite_stored_events(transforms={PersonMoved: correct_city})

        Events are read as usual, so that this makes an `upcast` permanent. A transform can change them further. Name
        `BaseModel` for the events of all types. Properties in the JSON that the class of an event does not have are
        lost, and what was built from the events stays as it is until you rebuild it, so take a backup first.

        Every page is a transaction of its own, and only events that change are written. If this is interrupted, pass
        the last cursor that `on_progress` was given as `resume_from`, or start again if there are no transforms.
        To turn events into binary ones, `only_json` leaves out those that are binary already, which some serializers
        never write the same way twice. `stop_after` is the sequence number of the last event to change. With
        `StoreOptions.partition_events_by_tenant`, it needs a `tenant`.
        """
        if stop_after is not None:
            self._check_names_tenant(tenant)
        rewrite = Rewrite(
            event_types=event_types,
            transforms=transforms or {},
            tenant=None if tenant is None else self._tenant(tenant),
            stop_after=stop_after,
            batch_size=batch_size,
            pause=pause,
            dry_run=dry_run,
            only_json=only_json,
            on_progress=on_progress,
        )
        context, _, _ = self._require_open()
        await context.prepare()
        async with await self._lifeline.connect(autocommit=True) as connection:
            return await rewrite.run(context, connection, resume_from or RewriteCursor(0))

    async def bulk_insert(
        self,
        documents: Iterable[BaseModel] | AsyncIterable[BaseModel],
        mode: BulkInsertMode = BulkInsertMode.INSERTS_ONLY,
        *,
        tenant: str | None = None,
        connection: AsyncConnection[Any] | None = None,
    ) -> int:
        """Store many documents, of any types, much faster than with a session. Returns how many were stored::

            await store.bulk_insert(read_customers(file), BulkInsertMode.IGNORE_DUPLICATES)

        Either all are stored or, if this fails, none. The documents can come from a generator, and need not fit into
        memory. This is part of your own transaction if you pass its `connection`. Listeners are not told about it.
        """
        _, storage, _ = self._require_open()
        own_tenant = self._named_tenant(tenant)
        async with self._bulk_connection(connection) as own:
            settings = sorted(self.documents.tenant_settings)
            before = await current_settings(own, settings) if connection is not None else ()
            with self._connection(own_tenant) as reads:
                reader = Reader(storage, reads, own_tenant).of_tenants((own_tenant,))
                await apply_access(own, access_of(settings, (own_tenant,)))
                insert = BulkInsert(DocumentChanges(reader, SessionMetadata()), own, mode)
                count = sum([await insert.add(batch) async for batch in batches(documents)])
            await apply_access(own, before)
            return count

    async def bulk_insert_streams(
        self,
        streams: Iterable[NewStream] | AsyncIterable[NewStream],
        *,
        tenant: str | None = None,
        connection: AsyncConnection[Any] | None = None,
    ) -> int:
        """Start many streams, much faster than with a session. Returns how many events they have::

            await store.bulk_insert_streams(NewStream(id=order.id, events=[order]) for order in read_orders(file))

        Either all are stored or, if this fails, none. They can come from a generator, and need not fit into memory.
        **Inline projections do not see these events**, so rebuild them. Async ones do. Listeners are not told.
        """
        context, _, _ = self._require_open()
        await context.prepare()
        async with self._bulk_connection(connection) as own:
            return await BulkEvents(context, own, self._named_tenant(tenant)).insert_streams(streams)

    async def import_events(
        self,
        streams: Iterable[StreamState] | AsyncIterable[StreamState],
        events: Iterable[Event[Any]] | AsyncIterable[Event[Any]],
        *,
        tenant: str | None = None,
        keep_sequences: bool = False,
        connection: AsyncConnection[Any] | None = None,
    ) -> int:
        """Store streams and events that come from another store, in the order that they are given. Returns how many::

            states = await old.events.query_stream_states().to_list()
            events = await old.events.query_all_raw_events().include_archived().include_tags().to_list()
            await store.import_events(states, events)

        Events keep their ids, versions, times and metadata, and streams keep their state, but all belong to `tenant`.
        Events get new sequence numbers, unless `keep_sequences` is true. Then their numbers must grow and be free, and
        new events come after them. Append nothing else meanwhile, because daemons will not wait for missing numbers.

        Either all are stored or, if this fails, none. Both can come from a generator, and need not fit into memory.
        **Inline projections do not see these events**, so rebuild them. Async ones do. Listeners are not told.
        """
        context, _, _ = self._require_open()
        await context.prepare()
        async with self._bulk_connection(connection) as own:
            bulk = BulkEvents(context, own, self._named_tenant(tenant))
            return await bulk.import_events(streams, events, keep_sequences=keep_sequences)

    @asynccontextmanager
    async def _bulk_connection(self, given: AsyncConnection[Any] | None) -> AsyncGenerator[AsyncConnection[Any]]:
        """A connection within a transaction, or within a part of the caller's transaction that can fail by itself."""
        if given is None:
            async with await self._lifeline.connect() as own:
                yield own
            return
        if given.info.transaction_status is TransactionStatus.IDLE and not given.autocommit:
            # Otherwise the block below would be the whole transaction, and be committed.
            await given.execute("select")
        async with given.transaction():
            yield given

    async def populate_initial_data(self) -> None:
        """Call the functions in `StoreOptions.initial_data`, for example when the application starts."""
        for populate in self.options.initial_data:
            await populate(self)

    async def reset_all_data(self) -> None:
        """Delete all documents and events for good, and store the initial data again."""
        self._require_open()
        await self.clean.delete_all_documents()
        await self.clean.delete_all_event_data()
        await self.populate_initial_data()

    async def reset_hilo_sequence_floor(self, model: type[BaseModel], floor: int) -> None:
        """Only assign numeric ids above `floor` to new documents, for example after a migration from elsewhere.

        Other processes that are running first use up the ids that they have reserved. Ids are never assigned twice, so
        a `floor` below the current ones changes nothing.
        """
        _, storage, _ = self._require_open()
        table = await storage.table(model)
        if table.mapping.id_type not in ("integer", "bigint"):
            raise ConfigurationError(f"{model.__name__} has no numeric ids")
        await storage.raise_next_id(table.mapping, floor)

    async def fetch_tag_values[T: RootModel[Any]](
        self,
        tag_type: type[T],
        *,
        prefix: str = "",
        after: T | None = None,
        limit: int = 100,
        tenant: str | None = None,
    ) -> TagPage:
        """Which tags of a type events have, in order, with the number of events that are not archived::

            page = await store.fetch_tag_values(CourseId)
            while page.next_after is not None:
                page = await store.fetch_tag_values(CourseId, after=page.next_after)

        This counts the events of all tenants, unless you name one. The `prefix` is what the text of a tag begins with,
        in upper or lower case.
        """
        if limit < 1:
            raise ValueError("a page has at least one tag")
        context, _, _ = self._require_open()
        await context.prepare()
        kind = context.tag_types.find(tag_type)
        tags = TagStore(context, DEFAULT_TENANT if tenant is None else self._tenant(tenant))
        async with self._pool.connection() as connection, connection.cursor() as cursor:
            found = await tags.list_values(
                cursor, kind, prefix=prefix, after=after, limit=limit + 1, all_tenants=tenant is None
            )
        return TagPage(found[:limit], found[limit - 1].tag if len(found) > limit else None)

    async def fetch_event_store_statistics(self) -> EventStoreStatistics:
        """Count the events and streams of all tenants, with those that are archived. This can be slow."""
        context, _, _ = self._require_open()
        await context.prepare()
        last = sql.SQL("(select last_value from {})").format(context.table("mt_events_sequence"))
        if self.options.partition_events_by_tenant:
            last = sql.SQL("(select coalesce(max(seq_id), 0) from {})").format(context.table("mt_events"))
        query = sql.SQL(
            "select (select count(*) from {}) as event_count, (select count(*) from {}) as stream_count,"
            " {} as event_sequence_number"
        ).format(context.table("mt_events"), context.table("mt_streams"), last)
        async with self._pool.connection() as connection, connection.cursor(row_factory=dict_row) as cursor:
            [row] = await (await cursor.execute(query)).fetchall()
            return EventStoreStatistics(**row)

    async def fetch_stream_stats(
        self,
        *,
        tenant: str | None = None,
        include_archived: bool = False,
        at_least: Collection[int] = (),
        longest: int = 0,
    ) -> list[AggregateStreamStats]:
        """How many streams there are for each type of aggregate, and how long they are. This can be slow.

        This counts the streams of all tenants, unless you name one. With ``at_least=[100, 1000]`` it also tells how
        many streams have that many events, and with ``longest=3`` which three have most.
        """
        context, _, _ = self._require_open()
        return await fetch_stream_stats(
            context,
            tenant=tenant and self._tenant(tenant),
            include_archived=include_archived,
            at_least=at_least,
            longest=longest,
        )

    async def describe_event_store(self) -> EventStoreUsage:
        """The event types and projections that are registered, and what is stored with events."""
        return await describe(self._require_open()[0])

    def describe_documents(self) -> Sequence[DocumentUsage]:
        """How each document type that is registered, or used so far, is stored. This does not need the database."""
        return describe_documents(self.documents, JsonSerializer(self.options.json))

    async def describe_index_usage(self, model: type[BaseModel]) -> DocumentIndexUsage:
        """How large the indexes of a document type are and how much they are used, as the server has counted it."""
        _, storage, _ = self._require_open()
        schema, table = storage.registry.mapping_for(model).location
        async with self._pool.connection() as connection:
            return await fetch_index_usage(connection, schema, table)

    async def preview_high_water_advance(self, *, tenant: str | None = None) -> HighWaterPreview:
        """What `advance_high_water_mark_to_latest` would do now, without doing it."""
        context, _, _ = self._require_open()
        await context.prepare()
        async with self._pool.connection() as connection:
            return await self._detector(context, tenant).preview(connection)

    async def advance_high_water_mark_to_latest(
        self, *, tenant: str | None = None, expected: int | None = None
    ) -> HighWaterAdvance:
        """Let daemons take all events up to the last one as complete.

        This saves the first daemon of a large event store the search for missing events. An event that is being saved
        meanwhile can be lost to projections, so do this while nothing is appended. Nothing happens if the mark is not
        the `expected` one, such as that of `preview_high_water_advance`.

        With `StoreOptions.partition_events_by_tenant`, each tenant has a mark, so this needs a tenant.
        """
        context, _, _ = self._require_open()
        await context.prepare()
        async with await self._lifeline.connect(autocommit=True) as connection:
            return await self._detector(context, tenant).jump(connection, expected)

    def _detector(self, context: EventStoreContext, tenant: str | None) -> HighWaterDetector:
        return HighWaterDetector(context, timedelta(0), [], tenant=self._partition(tenant))

    def _partition(self, tenant: str | None) -> str | None:
        """The tenant whose own sequence, marks and floors are meant, or `None` in a store that has only one."""
        self._check_names_tenant(tenant)
        if self.options.partition_events_by_tenant and tenant is not None:
            return self._tenant(tenant)
        if tenant is not None:
            raise ConfigurationError("tenants only have this of their own with partition_events_by_tenant=True")
        return None

    def _check_names_tenant(self, tenant: str | None) -> None:
        if tenant is None and self.options.partition_events_by_tenant:
            raise ConfigurationError("name the tenant, because each has an event sequence of its own")

    async def fetch_tenants(self) -> dict[str, str]:
        """The tenants that `store.storage.add_tenants` has given partitions, with the ends of the names of these."""
        self._require_open()
        async with self._pool.connection() as connection:
            return await registered_tenants(connection, self.options)

    async def projection_progress(self, *, tenant: str | None = None) -> list[ProjectionProgress]:
        """How far async projections have come, including those of .NET, and the high water mark.

        This is what daemons noted in the database. For what this process does, see `projection_statuses`.
        With `StoreOptions.partition_events_by_tenant`, it can be only that of one tenant.
        """
        rows = await read_progress(self._require_open()[0])
        return rows if tenant is None else [row for row in rows if row.tenant_id == tenant]

    async def progress_of(
        self, projection: str | type, *, tenant: str | None = None, version: int | None = None
    ) -> ProjectionProgress | None:
        """How far one async projection or subscription has come, or `None` if it never ran.

        A class stands for what is registered with this store. A name need not be registered here; if several versions
        have run, this is about the newest, unless you name one. With `StoreOptions.partition_events_by_tenant`, say
        whose events you mean.
        """
        if isinstance(projection, type):
            registered = self.projections.find_async(projection)
            projection, version = registered.name, version or registered.version
        rows = [
            row
            for row in await self.projection_progress()
            if row.projection == projection and row.tenant_id == tenant and version in (None, row.version)
        ]
        return max(rows, key=lambda row: (row.version, row.sequence), default=None)

    async def correct_projection_progress(self) -> list[str]:
        """Move back projections and high water marks that claim to have seen events that do not exist yet.

        This can only happen if something else has changed the tables, for example a backup that was not restored
        completely. Projections that are behind stay where they are. Returns the names of the progress that was wrong.
        """
        return await correct_progress(self._require_open()[0])

    async def delete_projection_progress(self, name: str) -> bool:
        """Forget how far a projection has come that no longer exists, and which of its documents were parked.

        The name is that of `ProjectionProgress`, such as ``Order:All`` or ``Order:V2:All:acme``. The documents stay.
        If the projection does exist, it starts anew, so stop its daemon first. Returns whether there was any progress.
        """
        return await delete_progress(self._require_open()[0], name)

    async def wait_for_non_stale_projection_data(self, timeout: timedelta) -> None:  # noqa: ASYNC109
        """Wait until a daemon, in any process, has applied the events that are stored now.

        Fails with `ProjectionsBehindError` if that takes too long.
        """
        await wait_for_all(self._require_open()[0], timeout)

    async def wait_for_projections(
        self,
        position: EventPosition,
        *projections: str | type,
        timeout: timedelta,  # noqa: ASYNC109
    ) -> ProjectionWait:
        """Wait until async projections or subscriptions have seen an event, to read what you have just written::

            await session.save_changes()
            position = session.last_appended_position
            result = await store.wait_for_projections(position, Order, timeout=timedelta(seconds=5))
            if result.reached:
                order = await session.load(Order, order_id)

        Events that others append later do not matter. Name the projections, or give their classes or the types of their
        documents. The daemon can be in any process. If a projection has failed, or is being rebuilt by this process,
        this returns at once. It raises no error if the time is over.
        """
        context, _, _ = self._require_open()
        if not projections:
            raise ValueError("name the projections to wait for")
        partition = context.partition_of(position.tenant_id) if position.tenant_id is not None else None
        if partition is None and self.options.partition_events_by_tenant:
            raise ConfigurationError("the position needs a tenant, because each has an event sequence of its own")
        names = dict.fromkeys(
            name for each in projections for name in shard_names(context.projections.find_async(each), partition)
        )
        return await wait_for_position(
            context, position, names, timeout, lambda: {name: state for name, (state, _) in self._states().items()}
        )

    async def projection_statuses(self) -> list[ProjectionStatus]:
        """What the daemons of this process do with each registered projection. This starts none.

        With `StoreOptions.partition_events_by_tenant`, there is one entry for each projection and tenant. With a
        `shard_count`, there is one for each shard.
        """
        context, _, _ = self._require_open()
        progress = {row.name: row.sequence for row in await read_progress(context)}
        async with context.connect() as connection:
            heads = {
                tenant: await last_issued(context, connection, tenant)
                for tenant in await partitions(context, connection)
            }
        states = self._states()
        return [
            ProjectionStatus(
                name=projection.name,
                lifecycle=lifecycle,
                shard_name=name,
                state=state,
                processed_sequence=progress.get(name, 0) if lifecycle is ProjectionLifecycle.ASYNC else 0,
                event_store_sequence=head,
                error=error,
                tenant_id=tenant,
            )
            for lifecycle, projection in context.projections.stored
            for tenant, head in heads.items()
            for name in shard_names(projection, tenant)
            for state, error in [states.get(name, (ShardState.UNKNOWN, None))]
        ]

    def _states(self) -> dict[str, tuple[ShardState, Exception | None]]:
        return {name: state for daemon in self._daemons for name, state in daemon.states.items()}

    async def first_events_after(self, *positions: EventPosition) -> list[datetime | None]:
        """When the first event after each position was appended, or `None` if there is none.

        For the position of a projection, this tells how old the oldest event is that it has not seen. Archived events
        do not count, and with a tenant, those of others do not either.
        """
        return await first_events_after(self._require_open()[0], positions)

    async def count_events(self, *spans: EventSpan) -> list[int]:
        """How many events there are in each of these parts of the event sequence, without archived ones.

        This tells how much a projection has to do, because not every sequence number belongs to an event.
        """
        return await count_events(self._require_open()[0], spans)

    async def fetch_projection_floor(self, projection: str | type, *, tenant: str | None = None) -> int | None:
        """The event after which an async projection or subscription starts, if this is stored in the database.

        With `StoreOptions.partition_events_by_tenant`, each tenant has its own.
        """
        context, _, _ = self._require_open()
        await context.prepare()
        async with context.connect() as connection:
            return await read_floor(
                context, connection, context.projections.find_async(projection).name, self._partition(tenant)
            )

    async def set_projection_floor(
        self, projection: str | type, floor: int | None, *, tenant: str | None = None
    ) -> None:
        """Let an async projection or subscription, in all of its versions, only see the events after this one.

        This wins over its `start_from`, and holds for rebuilds. It applies from the next start of a daemon, and to a
        projection that has been further only when that is rebuilt. `None` removes the floor.
        """
        context, _, _ = self._require_open()
        await context.prepare()
        async with context.connect() as connection:
            await write_floor(
                context, connection, context.projections.find_async(projection).name, floor, self._partition(tenant)
            )

    async def projection_definitions(self) -> list[ProjectionDefinitionState]:
        """What the database remembers about the definitions of projections.

        This is empty without `StoreOptions.track_definitions`.
        """
        context, _, _ = self._require_open()
        if self.options.track_definitions is None:
            return []
        await context.prepare()
        async with context.connect() as connection:
            return await context.definitions.states(connection)

    async def accept_projection_definition(self, projection: str | type) -> bool:
        """Say that a change of a projection makes no difference to its documents, such as a refactoring.

        Returns whether there was a change. This can happen before any process runs the new code.
        """
        context, _, _ = self._require_open()
        found = context.projections.find(projection)
        await context.prepare()
        async with context.connect() as connection, connection.transaction():
            return await context.definitions.accept(connection, found)

    async def _open_event_store(self) -> EventSchema:
        async with await self._lifeline.connect() as connection:
            tags = find_tag_types(self.options, self.events, self.projections)
            await update_event_store(connection, self.options, self.documents, tags, self.projections.natural_keys)
            if schema := await inspect_schema(connection, self.options):
                return schema
        raise SchemaMismatchError(
            f"schema {self.options.schema_of_events!r} has no Marten 10 event store; create it, or let PyMarten"
            " do so with StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)"
        )

    async def _settle(self) -> None:
        """Make sure that nothing goes on in the background that relies on what is stored."""
        if any(daemon.is_started for daemon in self._daemons):
            raise ConfigurationError("stop the daemon of this store first")
        if self._tombstones is not None:
            await self._tombstones.drain()
        self._forget_aggregates()

    def _forget_aggregates(self) -> None:
        """Remember nothing of what was built from events, because some have changed or are gone."""
        self.options.aggregate_write_cache.clear()
        self.events.boundaries.clear()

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

    def _named_tenant(self, tenant: str | None) -> str:
        """Of what an application asks for, which might have to be for a tenant."""
        own = self._tenant(tenant)
        if own == DEFAULT_TENANT and not self.options.allow_default_tenant:
            raise DefaultTenantError
        return own

    def _tenant(self, tenant: str | None) -> str:
        own = self.documents.session_tenant(tenant)
        # Every database has the streams that belong to all tenants.
        if self.database is not None and own != DEFAULT_TENANT and not self._holds(own):
            raise WrongDatabaseError(own, self.database)
        return own


def _name(conninfo: str, schema: str) -> str:
    settings = conninfo_to_dict(conninfo)
    return "/".join(str(settings.get(key, "")) for key in ("host", "port", "dbname")) + f"/{schema}"
