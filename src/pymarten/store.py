"""The entry point: one `DocumentStore` per database and configuration."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from types import TracebackType
from typing import Self

from psycopg_pool import AsyncConnectionPool

from pymarten.errors import ConfigurationError
from pymarten.events.context import EventStoreContext
from pymarten.events.registry import EventRegistry
from pymarten.events.tombstones import TombstoneWriter
from pymarten.options import DEFAULT_TENANT, StoreOptions, TenancyStyle
from pymarten.schema.validation import inspect_schema
from pymarten.serialization import JsonSerializer
from pymarten.session import DocumentSession, QuerySession


class DocumentStore:
    """A Marten store. Use it as a context manager, for the lifetime of the application::

        async with DocumentStore(dsn) as store:
            async with store.lightweight_session() as session:
                session.events.append(order_id, OrderShipped(carrier="DHL"))
                await session.save_changes()

    Opening the store checks the database schema, and fails if it does not fit the options.
    """

    def __init__(self, conninfo: str, options: StoreOptions | None = None) -> None:
        self.options = options or StoreOptions()
        self.events = EventRegistry()
        self._pool = AsyncConnectionPool(conninfo, open=False)
        self._context: EventStoreContext | None = None
        self._tombstones: TombstoneWriter | None = None

    async def __aenter__(self) -> Self:
        await self._pool.open(wait=True)
        try:
            async with self._pool.connection() as connection:
                schema = await inspect_schema(connection, self.options)
        except BaseException:
            await self._pool.close()
            raise
        self._context = EventStoreContext(
            options=self.options,
            schema=schema,
            registry=self.events,
            serializer=JsonSerializer(self.options.json),
            connect=self._pool.connection,
        )
        self._tombstones = TombstoneWriter(self._context)
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        tombstones, self._context, self._tombstones = self._tombstones, None, None
        try:
            if tombstones is not None:
                await tombstones.drain()
        finally:
            await self._pool.close()

    @asynccontextmanager
    async def lightweight_session(self, *, tenant: str | None = None) -> AsyncGenerator[DocumentSession]:
        """A session that reads and writes. Changes that are not saved are discarded."""
        context, tombstones = self._require_open()
        session = DocumentSession(context, tombstones, self._tenant(tenant))
        try:
            yield session
        finally:
            await session.close()

    @asynccontextmanager
    async def query_session(self, *, tenant: str | None = None) -> AsyncGenerator[QuerySession]:
        """A session that only reads."""
        context, _ = self._require_open()
        yield QuerySession(context, self._tenant(tenant))

    def _require_open(self) -> tuple[EventStoreContext, TombstoneWriter]:
        if self._context is None or self._tombstones is None:
            raise ConfigurationError("the store is not open; use it with `async with`")
        return self._context, self._tombstones

    def _tenant(self, tenant: str | None) -> str:
        if self.options.tenancy is TenancyStyle.SINGLE:
            if tenant is not None:
                raise ConfigurationError("this store has no tenants")
            return DEFAULT_TENANT
        if not tenant:
            raise ConfigurationError("this store is multi-tenant, so a session needs a tenant")
        return tenant
