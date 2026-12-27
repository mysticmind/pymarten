"""Async projections of events whose streams have been archived in the meantime."""

from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    Archived,
    AutoCreate,
    DocumentStore,
    Event,
    EventProjection,
    EventRange,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    applies,
    projects,
)
from tests.database import MartenDatabases

ASYNC = ProjectionLifecycle.ASYNC


class Crew(RootModel[str], frozen=True):
    pass


class Sailed(BaseModel):
    miles: int
    sea: str = "north"


class Voyage(BaseModel):
    id: UUID
    miles: int = 0

    @applies
    def on_sailed(self, event: Sailed) -> None:
        self.miles += event.miles


class VoyageCopy(BaseModel):
    id: UUID
    miles: int = 0


class VoyageCopies(SingleStreamProjection[VoyageCopy]):
    include_archived_events = True

    @applies
    def on_sailed(self, event: Sailed, copy: VoyageCopy) -> None:
        copy.miles += event.miles


class Sea(BaseModel):
    id: str
    miles: int = 0


class Seas(MultiStreamProjection[Sea]):
    include_archived_events = True

    def __init__(self) -> None:
        super().__init__()
        self.identity(Sailed, lambda event: event.sea)
        self.use_slice_index()

    @applies
    def on_sailed(self, event: Sailed, sea: Sea) -> None:
        sea.miles += event.miles


class CrewLog(BaseModel):
    id: str
    miles: int = 0


class CrewLogs(MultiStreamProjection[CrewLog]):
    include_archived_events = True

    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(Crew)

    @applies
    def on_sailed(self, event: Sailed, log: CrewLog) -> None:
        log.miles += event.miles


class Leg(BaseModel):
    id: UUID


class Legs(EventProjection):
    def __init__(self, *, include: bool) -> None:
        self.include_archived_events = include

    @projects
    def on_sailed(self, event: Event[Sailed]) -> Leg:
        return Leg(id=event.id)


class Seen(Subscription):
    stream_type = Voyage
    include_archived_events = True

    def __init__(self) -> None:
        self.sequences: list[int] = []

    async def process_events(self, page: EventRange, _: SubscriptionController, __: SubscriptionSession) -> None:
        self.sequences += [event.sequence for event in page.events]


@pytest.fixture(params=[True, False], ids=["partitions", "whole"])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"archived_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        partition_archived_streams=request.param,
        strict_stream_ids=False,
    )
    store = DocumentStore(marten_databases.new(StoreOptions()), options)
    store.events.register(Sailed)
    store.events.register_tag(Crew)
    async with store:
        yield store


async def sail(store: DocumentStore, *miles: int, stream_id: UUID | None = None, archive: bool = True) -> UUID:
    stream_id = stream_id or uuid4()
    async with store.lightweight_session() as session:
        events = [NewEvent(Sailed(miles=each), tags=[Crew("a")]) for each in miles]
        session.events.start_stream(stream_id, *events, aggregate=Voyage)
        await session.save_changes()
        if archive:
            session.events.archive_stream(stream_id)
            await session.save_changes()
    return stream_id


@pytest.mark.baseline(
    "DaemonTests.Bug_projection_base_settings_must_be_used_by_deamon.projection_wrapper_honor_projectionbase_settings_and_propagates_to_deamon",
    "EventSourcingTests.Bug_4745_include_archived_events_with_archived_stream_partitioning.event_loader_fetches_events_from_archived_stream_when_including_archived_events",
)
@pytest.mark.parametrize("include", [True, False])
async def test_each_kind_of_projection(store: DocumentStore, *, include: bool) -> None:
    store.projections.add(Legs(include=include), ASYNC)
    store.projections.snapshot(Voyage, SnapshotLifecycle.ASYNC, include_archived_events=include)
    composite = store.projections.composite("Both", include_archived_events=include)
    composite.add(VoyageCopies())
    stream_id = await sail(store, 1, 2)
    async with store.projection_daemon() as daemon, store.query_session() as session:
        for _ in range(2):
            await daemon.catch_up()
            assert await session.query(Leg).count() == (2 if include else 0)
            assert await session.load(Voyage, stream_id) == (Voyage(id=stream_id, miles=3) if include else None)
            assert (await session.load(VoyageCopy, stream_id) is not None) == include
            for name in ("Legs", "Voyage", "Both"):
                await daemon.rebuild(name)


async def test_documents_of_many_streams(store: DocumentStore) -> None:
    store.projections.add(VoyageCopies(), ASYNC)
    store.projections.add(Seas(), ASYNC)
    store.projections.add(CrewLogs(), ASYNC)
    first, _ = [await sail(store, 1, 2), await sail(store, 4, archive=False)]
    async with store.projection_daemon() as daemon:
        await daemon.catch_up()
        for rebuilt in (False, True):
            if rebuilt:
                await daemon.rebuild_identity(VoyageCopies, first)
                await daemon.rebuild_identity(Seas, "north")
                await daemon.rebuild_identity(CrewLogs, "a")
            async with store.query_session() as session:
                assert await session.load(VoyageCopy, first) == VoyageCopy(id=first, miles=3)
                assert await session.load(Sea, "north") == Sea(id="north", miles=7)
                assert await session.load(CrewLog, "a") == CrewLog(id="a", miles=7)
                for model, identity, count in ((VoyageCopy, first, 2), (Sea, "north", 3), (CrewLog, "a", 3)):
                    found = await session.events.fetch_document_events(model, identity)
                    assert len(found.events) == count


@pytest.mark.baseline(
    "EventSourcingTests.partitioned_stream_archiving.async_projection_can_process_a_stream_archived_inline"
)
async def test_a_stream_that_an_inline_projection_archives(store: DocumentStore) -> None:
    store.projections.snapshot(Voyage, SnapshotLifecycle.INLINE)
    store.projections.add(VoyageCopies(), ASYNC)
    stream_id = uuid4()
    async with store.lightweight_session() as session, store.projection_daemon() as daemon:
        session.events.start_stream(stream_id, Sailed(miles=5), Archived(reason="arrived"))
        await session.save_changes()
        await daemon.catch_up()
        assert await session.load(VoyageCopy, stream_id) == VoyageCopy(id=stream_id, miles=5)
        state = await session.events.fetch_stream_state(stream_id)
        assert state is not None
        assert state.is_archived


async def test_an_event_of_a_reused_stream_id_comes_once(store: DocumentStore) -> None:
    if not store.options.partition_archived_streams:
        pytest.skip("only partitions let two streams have one id")
    seen = Seen()
    store.projections.subscribe(seen)
    stream_id = await sail(store, 1, 2)
    await sail(store, 3, stream_id=stream_id, archive=False)
    async with store.projection_daemon() as daemon:
        await daemon.catch_up()
    assert seen.sequences == [1, 2, 3]
