"""Help for testing your own projections."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from types import TracebackType
from typing import Any, Self

from pydantic import BaseModel

from pymarten.documents.storage import DocumentId
from pymarten.errors import ConfigurationError, StreamId
from pymarten.events.daemon import DaemonOptions
from pymarten.events.model import NewEvent
from pymarten.session import DocumentSession, QuerySession
from pymarten.store import DocumentStore

_OPTIONS = DaemonOptions(park_failures=False, stale_gap_after=timedelta(milliseconds=100))


class ProjectionScenario:
    """Saves events, and lets projections apply them at once, whether they are inline or async::

        async with ProjectionScenario(store) as scenario:
            order_id = await scenario.start_stream(None, OrderPlaced(item="book"))
            await scenario.append(order_id, OrderShipped(carrier="DHL"))
            assert await scenario.load(Order, order_id) == Order(id=order_id, item="book", carrier="DHL")

    If a projection fails, so does the call that saved the events. **At the start, all events and everything that
    projections have built are deleted**, unless you set `delete_existing_data` to `False`. Other documents stay.
    """

    def __init__(
        self,
        store: DocumentStore,
        *,
        tenant: str | None = None,
        delete_existing_data: bool = True,
        timeout: timedelta = timedelta(seconds=30),
    ) -> None:
        self._store = store
        self._tenant = tenant
        self._delete = delete_existing_data
        self._timeout = timeout
        self._is_running = False

    async def __aenter__(self) -> Self:
        if self._delete:
            await self._store.clean.delete_all_event_data()
            # Without events, this only deletes.
            await self._store.projection_daemon(_OPTIONS).rebuild_all()
        self._is_running = True
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self._is_running = False

    async def start_stream(
        self,
        stream_id: StreamId | None,
        *events: BaseModel | NewEvent[Any],
        aggregate: type[BaseModel] | None = None,
    ) -> StreamId:
        """Start a stream and return its id. Pass `None` to have one generated."""
        async with self.session() as session:
            return session.events.start_stream(stream_id, *events, aggregate=aggregate)

    async def append(self, stream_id: StreamId, *events: BaseModel | NewEvent[Any]) -> None:
        async with self.session() as session:
            session.events.append(stream_id, *events)

    @asynccontextmanager
    async def session(self) -> AsyncGenerator[DocumentSession]:
        """A session for anything else, which is saved at the end. Then projections apply the events."""
        self._require_running()
        async with self._store.lightweight_session(tenant=self._tenant) as session:
            yield session
            await session.save_changes()
        if self._store.projections.asynchronous:
            await self._store.projection_daemon(_OPTIONS).catch_up(self._timeout)

    async def load[T: BaseModel](self, model: type[T], document_id: DocumentId) -> T | None:
        """A document that a projection has built, or `None`."""
        async with self.query_session() as session:
            return await session.load(model, document_id)

    @asynccontextmanager
    async def query_session(self) -> AsyncGenerator[QuerySession]:
        """A session to look at anything else."""
        self._require_running()
        async with self._store.query_session(tenant=self._tenant) as session:
            yield session

    def _require_running(self) -> None:
        if not self._is_running:
            raise ConfigurationError("use the scenario with `async with`")
