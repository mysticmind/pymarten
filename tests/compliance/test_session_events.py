"""Ports ``DocumentSessionEventsCompliance``, and the parts of ``FetchLatestCompliance`` for all kinds of aggregates."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from pymarten.errors import StreamId
from pymarten.events.operations import EventStore, QueryEventStore
from tests.compliance.widgets import Widget
from tests.database import MartenDatabases


def accessor(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DocumentSessionEventsCompliance.{name}" for name in names))


def latest(*names: str) -> pytest.MarkDecorator:
    suites = [f"{key}{kind}FetchLatestCompliance" for key in ("", "StringKeyed") for kind in ("", "Live", "Async")]
    return pytest.mark.compliance(*(f"{suite}.{name}" for suite in suites for name in names))


class Fired(BaseModel):
    site: str


class Cooled(BaseModel):
    degrees: int


class _Kiln(BaseModel):
    version: int = 0
    site: str = ""
    cooled: int = 0

    @applies
    def on_fired(self, event: Fired) -> None:
        self.site = event.site

    @applies
    def on_cooled(self, event: Cooled) -> None:
        self.cooled += event.degrees


class Kiln(_Kiln):
    id: UUID


class KilnByKey(_Kiln):
    id: str


@pytest.fixture(params=list(StreamIdentity))
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(stream_identity=request.param, auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        yield store


def new_id(store: DocumentStore) -> StreamId:
    return uuid4() if store.options.stream_identity is StreamIdentity.GUID else f"kiln/{uuid4()}"


async def append(store: DocumentStore, stream: StreamId, *events: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()


@accessor(
    "a_writable_session_exposes_the_full_event_store_api",
    "a_query_session_exposes_the_read_only_event_store_api",
    "appending_through_the_accessor_rides_the_session_unit_of_work",
    "documents_and_events_written_through_one_session_commit_together",
    "the_accessor_reads_events_back_from_the_stream_it_appended",
)
async def test_documents_and_events_are_saved_together(store: DocumentStore) -> None:
    stream, widget = new_id(store), Widget(name="Nacelle")
    async with store.lightweight_session() as session, store.query_session() as reader:
        assert isinstance(session.events, EventStore)
        assert isinstance(reader.events, QueryEventStore)
        assert not isinstance(reader.events, EventStore)
        session.store(widget)
        session.events.start_stream(stream, Fired(site="North"), Cooled(degrees=120))
        assert await reader.events.fetch_stream_state(stream) is None
        assert await reader.load(Widget, widget.id) is None
        await session.save_changes()
        state = await reader.events.fetch_stream_state(stream)
        assert state is not None
        assert state.version == 2
        assert await reader.load(Widget, widget.id) == widget
        data = [event.data for event in await reader.events.fetch_stream(stream)]
        assert data == [Fired(site="North"), Cooled(degrees=120)]


@latest(
    "fetch_latest_returns_the_current_aggregate",
    "fetch_latest_for_an_unknown_stream_is_null",
    "fetch_latest_agrees_with_a_live_fold_of_the_same_stream",
    "fetch_latest_reflects_a_later_append",
)
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC])
async def test_fetch_latest(store: DocumentStore, lifecycle: SnapshotLifecycle | None) -> None:
    model: Any = Kiln if store.options.stream_identity is StreamIdentity.GUID else KilnByKey
    if lifecycle is not None:
        store.projections.snapshot(model, lifecycle)
    stream = new_id(store)

    async def fetched() -> Any:  # noqa: ANN401
        async with store.query_session() as session:
            kiln = await session.events.fetch_latest(model, stream)
            assert kiln == await session.events.aggregate_stream(model, stream)
            return kiln

    assert await fetched() is None
    await append(store, stream, Fired(site="North"), Cooled(degrees=4))
    assert await fetched() == model(id=stream, version=2, site="North", cooled=4)
    await append(store, stream, Cooled(degrees=6))
    assert await fetched() == model(id=stream, version=3, site="North", cooled=10)
    await store.projection_daemon().catch_up()
    assert await fetched() == model(id=stream, version=3, site="North", cooled=10)
