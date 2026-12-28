"""A store that has several databases, each for one tenant or some of them."""

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Sequence
from contextlib import asynccontextmanager
from datetime import timedelta
from types import TracebackType
from typing import Self

from pymarten.connection import SessionOptions
from pymarten.database_pool import DatabasePool
from pymarten.errors import ConfigurationError, UnknownTenantError
from pymarten.events.daemon import DaemonOptions, ProjectionDaemon
from pymarten.events.progress import EventPosition, ProjectionWait
from pymarten.listeners import SessionListener
from pymarten.liveness import OwnConnection
from pymarten.options import AutoCreate, StoreOptions, TenancyStyle
from pymarten.partitioning import ManagedTenantPartitions
from pymarten.schema.migration import Migration, lock_schema
from pymarten.schema.tenants import check_tenant_name, delete_tenant
from pymarten.session import DocumentSession, QuerySession
from pymarten.store import DocumentStore, StoreModel
from pymarten.tenancy import Tenancy, TenantDatabase

logger = logging.getLogger(__name__)

_PATIENCE = 5.0
"""How many seconds the start of a daemon waits for databases that do not answer."""


class MultiDatabaseStore:
    """A Marten store whose tenants have databases of their own::

        tenancy = StaticDatabases({"acme": (acme_dsn, ["acme"]), "others": (others_dsn, ["globex", "initech"])})
        async with MultiDatabaseStore(tenancy) as store:
            async with store.lightweight_session(tenant="acme") as session:
                ...

    See `StaticDatabases`, `SingleServer` and `DatabaseTable`. Every session needs a tenant. If tenants share a
    database, their documents are only separated from each other with `TenancyStyle.CONJOINED`.

    What is registered with `events`, `documents` and `projections` holds for all databases. `for_tenant` and
    `databases` return a `DocumentStore` for everything else that can be done with one database.
    """

    def __init__(self, tenancy: Tenancy, options: StoreOptions | None = None) -> None:
        self._model = StoreModel(options or StoreOptions())
        self._model.documents.has_databases = True
        if isinstance(tenancy, DatabasePool):
            chosen = self._model.options
            is_managed = isinstance(chosen.partition_tenants, ManagedTenantPartitions)
            if chosen.tenancy is not TenancyStyle.CONJOINED or not is_managed:
                raise ConfigurationError(
                    "a DatabasePool needs StoreOptions with tenancy=TenancyStyle.CONJOINED and"
                    " partition_tenants=ManagedTenantPartitions()"
                )
        self.tenancy = tenancy
        self.options = self._model.options
        self.events = self._model.events
        self.documents = self._model.documents
        self.projections = self._model.projections
        self._stores: dict[str, tuple[tuple[str, timedelta | None], DocumentStore]] = {}
        """The open ones by the identifiers of their databases, with their connection strings."""
        self._replaced: list[DocumentStore] = []
        """Sessions may still use these, whose databases have moved."""
        self._locks: dict[str, asyncio.Lock] = {}
        self._provided: set[tuple[str, str]] = set()
        """The databases and tenants whose partitions were there."""
        self._is_open = False

    async def __aenter__(self) -> Self:
        self._is_open = True
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self._is_open = False
        stores = [*self._replaced, *(store for _, store in self._stores.values())]
        self._stores, self._replaced = {}, []
        results = await asyncio.gather(
            *(store.__aexit__(exc_type, exc, traceback) for store in stores), return_exceptions=True
        )
        if errors := [error for error in results if isinstance(error, Exception)]:
            raise ExceptionGroup("some databases could not be closed", errors)

    @asynccontextmanager
    async def lightweight_session(
        self, *, tenant: str, listeners: Iterable[SessionListener] = (), options: SessionOptions | None = None
    ) -> AsyncGenerator[DocumentSession]:
        """A session that reads and writes, in the database of a tenant.

        `session.for_tenant` stays in that database, and fails with `WrongDatabaseError` for tenants of others.
        """
        store = await self.for_tenant(tenant)
        async with store.lightweight_session(tenant=tenant, listeners=listeners, options=options) as session:
            yield session

    @asynccontextmanager
    async def identity_session(
        self, *, tenant: str, listeners: Iterable[SessionListener] = (), options: SessionOptions | None = None
    ) -> AsyncGenerator[DocumentSession]:
        """Like `lightweight_session`, but loading a document again returns the same object."""
        store = await self.for_tenant(tenant)
        async with store.identity_session(tenant=tenant, listeners=listeners, options=options) as session:
            yield session

    @asynccontextmanager
    async def dirty_tracked_session(
        self, *, tenant: str, listeners: Iterable[SessionListener] = (), options: SessionOptions | None = None
    ) -> AsyncGenerator[DocumentSession]:
        """Like `identity_session`, but documents that were changed are saved without `store`."""
        store = await self.for_tenant(tenant)
        async with store.dirty_tracked_session(tenant=tenant, listeners=listeners, options=options) as session:
            yield session

    @asynccontextmanager
    async def query_session(
        self, *, tenant: str, listeners: Iterable[SessionListener] = (), options: SessionOptions | None = None
    ) -> AsyncGenerator[QuerySession]:
        """A session that only reads, in the database of a tenant."""
        store = await self.for_tenant(tenant)
        async with store.query_session(tenant=tenant, listeners=listeners, options=options) as session:
            yield session

    async def for_tenant(self, tenant: str) -> DocumentStore:
        """The store for the database of a tenant. It is closed together with this one."""
        tenant = self.documents.session_tenant(tenant)
        if isinstance(self.tenancy, DatabasePool):
            check_tenant_name(tenant)
            if not self.tenancy.knows(tenant):
                # Another process can have removed it, and its partitions, since they were last seen.
                self._provided = {each for each in self._provided if each[1] != tenant}
        return await self._open_for(tenant, await self.tenancy.provide(tenant))

    async def _open_for(self, tenant: str, database: TenantDatabase) -> DocumentStore:
        if isinstance(self.tenancy, DatabasePool) and (database.identifier, tenant) not in self._provided:
            # Before it is opened, because that can check the schema.
            await self._store_for(database).storage.provide_tenant(tenant)
            self._provided.add((database.identifier, tenant))
        return await self._open(database)

    async def add_tenant(self, tenant: str, database: str | None = None) -> str:
        """Give a tenant a database of a `DatabasePool`, and its partitions there. Returns the identifier of that.

        Without this, it happens with the first session, unless there is `ExplicitAssignment`. A tenant that has a
        database keeps it, unless you name another. **Its data is not moved.** Partitions
        that somebody has dropped are made again, which also happens when a process first meets a tenant.
        """
        pool, tenant = self._pool, self.documents.session_tenant(tenant)
        check_tenant_name(tenant)
        identifier = await pool.assign(tenant, database)
        await self.for_tenant(tenant)
        return identifier

    async def remove_tenant(self, tenant: str) -> None:
        """Take a tenant from a `DatabasePool`, and **delete all documents and events that it has**.

        To only keep it out, see `DatabasePool.disable`. If this fails, call it again.
        """
        pool, tenant = self._pool, self.documents.session_tenant(tenant)
        if (found := await pool.locate(tenant)) is not None:
            async with await OwnConnection.connect(found.conninfo) as connection:
                await lock_schema(connection)
                await delete_tenant(connection, self.options, self.documents.schemas, tenant)
            self._provided.discard((found.identifier, tenant))
        await pool.forget(tenant)

    @property
    def _pool(self) -> DatabasePool:
        if not isinstance(self.tenancy, DatabasePool):
            raise ConfigurationError("only the tenants of a DatabasePool are added and removed like this")
        return self.tenancy

    async def find_for_tenant(self, tenant: str) -> DocumentStore | None:
        """The same, but `None` for a tenant that is not known. This never creates a database."""
        found = await self.tenancy.find(self.documents.session_tenant(tenant))
        return None if found is None else await self._open(found)

    async def databases(self, *, create: bool = True) -> list[DocumentStore]:
        """A store for each database, which are closed together with this one.

        `SingleServer` creates those that are missing. Without `create`, they are left out.
        """
        return list(await asyncio.gather(*map(self._open, await self._existing(create=create))))

    async def apply_all_configured_changes_to_databases(
        self, auto_create: AutoCreate | None = None
    ) -> dict[str, Migration]:
        """Create and update everything in every database, one after the other. Returns what was done in each.

        If this fails for one, those before it have been updated. See
        `MartenStorage.apply_all_configured_changes_to_database`.
        """
        return {
            store.database or "": await store.storage.apply_all_configured_changes_to_database(auto_create)
            for store in await self.unopened()
        }

    async def _existing(self, *, create: bool) -> Sequence[TenantDatabase]:
        if create:
            return await self.tenancy.databases()
        return [each for each in await self.tenancy.planned() if each.exists]

    async def unopened(self, *, create: bool = True) -> list[DocumentStore]:
        """Like `databases`, for `storage` and `clean`. Before the first update, it can be impossible to open them."""
        return [
            self._stores[each.identifier][1] if each.identifier in self._stores else self._store_for(each)
            for each in await self._existing(create=create)
        ]

    async def query_across_databases[T](
        self,
        query: Callable[[QuerySession], Awaitable[Sequence[T]]],
        *,
        at_once: int = 8,
        tenants: Iterable[str] | None = None,
    ) -> list[T]:
        """Do the same query in every database, and return the results of all::

            overdue = await store.query_across_databases(
                lambda session: session.query(Invoice).where(i.due < today).to_list()
            )

        The queries are for all tenants, or for those that you name. Sorting and limits apply to each database, whose
        results stay together. `session.database` tells which one it is. If one query fails, this does too.

        The session can also load documents and streams by their ids. If several tenants of a database have the same id,
        `load` and `fetch_stream` fail, and `load_many` returns the documents of all.
        """
        if at_once < 1:
            raise ValueError("at_once must be at least 1")
        targets: list[tuple[TenantDatabase, list[str] | None]]
        if tenants is None:
            targets = [(database, None) for database in await self.tenancy.databases()]
        else:
            named: dict[str, tuple[TenantDatabase, list[str]]] = {}
            for tenant in dict.fromkeys(map(self.documents.session_tenant, tenants)):
                if (found := await self.tenancy.find(tenant)) is None:
                    raise UnknownTenantError(tenant)
                named.setdefault(found.identifier, (found, []))[1].append(tenant)
            targets = list(named.values())
        limit = asyncio.Semaphore(at_once)

        async def run(database: TenantDatabase, own: list[str] | None) -> Sequence[T]:
            async with limit, (await self._open(database)).scoped_session(own) as session:
                return await query(session)

        tasks = [asyncio.create_task(run(*target)) for target in targets]
        try:
            return [item for items in await asyncio.gather(*tasks) for item in items]
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def projection_daemon(
        self, options: DaemonOptions | None = None, *, look_every: timedelta = timedelta(seconds=5)
    ) -> MultiDatabaseDaemon:
        """Runs the async projections and subscriptions of all databases. It looks for new databases this often."""
        return MultiDatabaseDaemon(self, options or DaemonOptions(), look_every)

    async def wait_for_projections(
        self,
        position: EventPosition,
        *projections: str | type,
        timeout: timedelta,  # noqa: ASYNC109
    ) -> ProjectionWait:
        """Wait until async projections have seen an event. See `DocumentStore.wait_for_projections`."""
        if position.database is None:
            raise ValueError(f"the position {position} does not tell the database")
        store = await self._find(position.database)
        return await store.wait_for_projections(position, *projections, timeout=timeout)

    async def _find(self, identifier: str) -> DocumentStore:
        for database in await self.tenancy.databases():
            if database.identifier == identifier:
                return await self._open(database)
        raise ConfigurationError(f"there is no database {identifier!r}")

    async def _open(self, database: TenantDatabase) -> DocumentStore:
        self._require_open()
        async with self._locks.setdefault(database.identifier, asyncio.Lock()):
            settings = database.conninfo, database.command_timeout
            known, store = self._stores.get(database.identifier, (None, None))
            if store is not None and known == settings:
                return store
            opened = await self._store_for(database).__aenter__()
            try:
                self._require_open()  # It may have been closed meanwhile.
            except ConfigurationError:
                await opened.__aexit__(None, None, None)
                raise
            if store is not None:
                self._replaced.append(store)
            self._stores[database.identifier] = settings, opened
            return opened

    def _store_for(self, database: TenantDatabase) -> DocumentStore:
        identifier = database.identifier
        return DocumentStore.part_of(
            self._model,
            identifier,
            database.conninfo,
            lambda tenant: self.tenancy.holds(identifier, tenant),
            database.command_timeout,
        )

    def _require_open(self) -> None:
        if not self._is_open:
            raise ConfigurationError("the store is not open; use it with `async with`")


class MultiDatabaseDaemon:
    """Runs a `ProjectionDaemon` for each database of a store, also for those that are added later::

        async with store.projection_daemon():
            ...

    A database that cannot be reached does not keep the others from being worked on. It is tried again.
    """

    def __init__(self, store: MultiDatabaseStore, options: DaemonOptions, look_every: timedelta) -> None:
        self._store = store
        self._options = options
        self._look_every = look_every
        self._running: dict[str, tuple[DocumentStore, ProjectionDaemon]] = {}
        self._starting: dict[str, asyncio.Task[None]] = {}
        self._task: asyncio.Task[None] | None = None
        self._changing = asyncio.Lock()
        """Held while the daemon starts or stops."""

    @property
    def daemons(self) -> dict[str, ProjectionDaemon]:
        """Those that run now, by the identifiers of their databases."""
        return {identifier: daemon for identifier, (_, daemon) in self._running.items()}

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        await self.stop()

    async def start(self) -> None:
        """Run everything in the background, until `stop`.

        This waits until the daemons of the databases that answer in time have started.
        """
        async with self._changing:
            if self._task is not None:
                raise ConfigurationError("the daemon has already been started")
            try:
                await self._look()
                if self._starting:
                    await asyncio.wait(self._starting.values(), timeout=_PATIENCE)
            except BaseException:
                await self._stop_all()
                raise
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        """Finish the work that is under way, and let other processes take over. It can be started again."""
        async with self._changing:
            await self._stop_all()

    async def _stop_all(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
        starting, self._starting = self._starting, {}
        for each in starting.values():
            each.cancel()
        await asyncio.gather(*([task] if task else []), *starting.values(), return_exceptions=True)
        running, self._running = self._running, {}
        await asyncio.gather(*(daemon.stop() for _, daemon in running.values()))

    async def catch_up(self, timeout: timedelta = timedelta(minutes=1)) -> None:  # noqa: ASYNC109
        """Apply all events that are stored now in every database, and return. See `ProjectionDaemon.catch_up`."""
        stores = await self._store.databases()
        await asyncio.gather(*(store.projection_daemon(self._options).catch_up(timeout) for store in stores))

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self._look_every.total_seconds())
            try:
                await self._look()
            except Exception:
                logger.exception("Could not find out which databases there are")

    async def _look(self) -> None:
        """Start daemons for new databases, and stop those of databases that are gone."""
        found = {database.identifier: database for database in await self._store.tenancy.databases()}
        for identifier in self._starting.keys() - found.keys():
            self._starting.pop(identifier).cancel()
        for identifier in self._running.keys() - found.keys():
            await self._stop(identifier)
        for identifier, database in found.items():
            if identifier not in self._starting or self._starting[identifier].done():
                self._starting[identifier] = asyncio.create_task(self._start(database))

    async def _start(self, database: TenantDatabase) -> None:
        try:
            store = await self._store._open(database)
            running = self._running.get(database.identifier)
            if running is not None:
                if running[0] is store:
                    return
                await self._stop(database.identifier)
            daemon = store.projection_daemon(self._options)
            await daemon.start()
        except Exception:
            logger.exception("Could not run the projections of database %s", database.identifier)
        else:
            self._running[database.identifier] = store, daemon

    async def _stop(self, identifier: str) -> None:
        _, daemon = self._running.pop(identifier)
        await daemon.stop()
