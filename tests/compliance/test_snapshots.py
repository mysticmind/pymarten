"""Ports the inline parts of ``SnapshotLifecycleCompliance``, ``StringIdentitySingleStreamCompliance``,
``FetchForWritingCompliance`` and ``FetchLatestCompliance``.

The parts that need the async daemon, projection classes or batched queries are not written yet.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Self
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, ConfigDict

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    Event,
    Index,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TenancyStyle,
    applies,
    fields,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

LIFECYCLE = "SnapshotLifecycleCompliance"
INLINE, ASYNC = SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC


def lifecycle(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{LIFECYCLE}.{name}" for name in names))


def ports(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{prefix}{suite}.{name}" for name in names for prefix in ("", "StringKeyed")))


class ParcelShipped(BaseModel):
    destination: str


class ParcelScanned(BaseModel):
    location: str


class ParcelDelivered(BaseModel):
    pass


class ParcelLabelPrinted(BaseModel):
    """Handled by no snapshot here."""

    printer: str = "Laser"


class ParcelWithdrawn(BaseModel):
    pass


class _Parcel(BaseModel):
    destination: str = ""
    scans: list[str] = []
    delivered: bool = False

    @applies
    def on_shipped(self, event: ParcelShipped) -> None:
        self.destination = event.destination

    @applies
    def on_scanned(self, event: ParcelScanned) -> None:
        self.scans.append(event.location)

    @applies
    def on_delivered(self, _: ParcelDelivered) -> None:
        self.delivered = True


class Parcel(_Parcel):
    id: UUID


class KeyedParcel(_Parcel):
    id: str


class ParcelRoute(BaseModel):
    """Is replaced, not changed, by each event."""

    model_config = ConfigDict(frozen=True)

    id: UUID
    version: int = 0
    stops: tuple[str, ...]

    @classmethod
    def create(cls, event: Event[ParcelShipped]) -> Self:
        assert isinstance(event.stream_id, UUID)
        return cls(id=event.stream_id, stops=(event.data.destination,))

    @applies
    def on_scanned(self, event: ParcelScanned) -> Self:
        return self.model_copy(update={"stops": (*self.stops, event.location)})


class WithdrawableParcel(BaseModel):
    id: UUID
    scans: int = 0

    @classmethod
    def create(cls, event: Event[ParcelShipped]) -> Self:
        assert isinstance(event.stream_id, UUID)
        return cls(id=event.stream_id)

    @applies
    def on_scanned(self, _: ParcelScanned) -> None:
        self.scans += 1

    def should_delete(self, _: ParcelWithdrawn) -> bool:
        return self.scans >= 3


def scans(*locations: str) -> list[ParcelScanned]:
    return [ParcelScanned(location=location) for location in locations]


STORY = [ParcelShipped(destination="Rivendell"), *scans("Bree", "Weathertop"), ParcelDelivered()]


class Depot:
    """A store with snapshots, whichever type of stream ids it has."""

    def __init__(self, store: DocumentStore, tenant: str | None = None) -> None:
        self.store = store
        self.tenant = tenant

    @property
    def guids(self) -> bool:
        return self.store.options.stream_identity is StreamIdentity.GUID

    @property
    def parcel(self) -> type[Parcel | KeyedParcel]:
        return Parcel if self.guids else KeyedParcel

    def new_id(self) -> StreamId:
        return uuid4() if self.guids else f"parcel-{uuid4().hex}"

    async def append(self, stream_id: StreamId, *events: BaseModel) -> None:
        async with self.store.lightweight_session(tenant=self.tenant) as session:
            session.events.append(stream_id, *events)
            await session.save_changes()

    async def start(self, *events: BaseModel) -> StreamId:
        stream_id = self.new_id()
        async with self.store.lightweight_session(tenant=self.tenant) as session:
            session.events.start_stream(stream_id, *events)
            await session.save_changes()
        return stream_id

    async def load[T: BaseModel](self, model: type[T], stream_id: StreamId) -> T | None:
        async with self.store.query_session(tenant=self.tenant) as session:
            return await session.load(model, stream_id)

    async def live[T: BaseModel](self, model: type[T], stream_id: StreamId) -> T | None:
        async with self.store.query_session(tenant=self.tenant) as session:
            return await session.events.aggregate_stream(model, stream_id)


type OpenStore = Callable[..., DocumentStore]


@pytest.fixture
def new_store(marten_databases: MartenDatabases) -> OpenStore:
    def new_store(identity: StreamIdentity = StreamIdentity.GUID, schema: str | None = None) -> DocumentStore:
        options = StoreOptions(
            schema=schema or f"snapshots_{uuid4().hex}", stream_identity=identity, auto_create=AutoCreate.CREATE_ONLY
        )
        return DocumentStore(marten_databases.empty(), options)

    return new_store


@pytest.fixture
async def depot(new_store: OpenStore) -> AsyncIterator[Depot]:
    async with new_store() as store:
        for model in (Parcel, ParcelRoute, WithdrawableParcel):
            store.projections.snapshot(model, INLINE)
        store.events.register(ParcelLabelPrinted)
        yield Depot(store)


@pytest.fixture(params=StreamIdentity, ids=lambda identity: identity.name.lower())
async def any_depot(request: pytest.FixtureRequest, new_store: OpenStore) -> AsyncIterator[Depot]:
    async with new_store(request.param) as store:
        depot = Depot(store)
        store.projections.snapshot(depot.parcel, INLINE)
        yield depot


@lifecycle(
    "an_inline_snapshot_matches_the_live_fold",
    "an_inline_snapshot_is_readable_as_soon_as_it_commits",
    "a_snapshot_keeps_up_with_events_appended_after_it_was_created",
)
@pytest.mark.compliance("StringIdentitySingleStreamCompliance.self_aggregating_snapshot_with_string_identity")
async def test_a_snapshot_matches_the_live_fold(any_depot: Depot) -> None:
    stream_id = await any_depot.start(*STORY[:2])
    await any_depot.append(stream_id, *STORY[2:])
    stored = await any_depot.load(any_depot.parcel, stream_id)
    assert stored is not None
    assert (stored.id, stored.destination, stored.delivered) == (stream_id, "Rivendell", True)
    assert stored.scans == ["Bree", "Weathertop"]
    assert stored == await any_depot.live(any_depot.parcel, stream_id)


@lifecycle("one_save_feeds_every_inline_snapshot_over_the_stream")
async def test_one_save_feeds_every_snapshot(depot: Depot) -> None:
    stream_id = await depot.start(*STORY)
    parcel, route = await depot.load(Parcel, stream_id), await depot.load(ParcelRoute, stream_id)
    assert parcel is not None
    assert route is not None
    assert route.stops == ("Rivendell", "Bree", "Weathertop")


@lifecycle("an_inline_snapshot_folds_every_event_of_a_long_stream")
async def test_long_streams(depot: Depot) -> None:
    first, second = uuid4(), uuid4()
    async with depot.store.lightweight_session() as session:
        session.events.start_stream(first, STORY[0], *scans(*"ABC" * 20))
        session.events.start_stream(
            second, STORY[0], *(event for scan in scans(*"DE" * 100) for event in (scan, ParcelLabelPrinted()))
        )
        await session.save_changes()
    routes = [await depot.load(ParcelRoute, stream_id) for stream_id in (first, second)]
    assert [len(route.stops) for route in routes if route] == [61, 201]


@lifecycle(
    "a_stream_with_no_event_an_aggregate_handles_gets_no_snapshot_of_it",
    "an_unhandled_event_anywhere_in_the_stream_is_ignored",
)
async def test_events_that_no_snapshot_handles(depot: Depot) -> None:
    unrelated = await depot.start(ParcelLabelPrinted(), ParcelLabelPrinted())
    assert await depot.load(Parcel, unrelated) is None
    for events in ([*STORY[:2], ParcelLabelPrinted()], [ParcelLabelPrinted(), *STORY[:2]]):
        parcel = await depot.load(Parcel, await depot.start(*events))
        assert parcel is not None
        assert parcel.scans == ["Bree"]


@lifecycle(
    "the_version_member_is_stamped_live_and_inline",
    "a_plain_append_moves_the_inline_snapshot_version_with_the_stream",
)
async def test_the_version_is_that_of_the_stream(depot: Depot) -> None:
    stream_id = await depot.start(STORY[0])
    for events, version in ((scans("Bree"), 2), (scans("Weathertop", "Moria"), 4)):
        await depot.append(stream_id, *events)
        route = await depot.load(ParcelRoute, stream_id)
        assert route is not None
        assert route.version == version
        assert route == await depot.live(ParcelRoute, stream_id)
        async with depot.store.query_session() as session:
            # Queries see it as well, because it is in the JSON too.
            r = fields(ParcelRoute)
            assert await session.query(ParcelRoute).where(r.version == version).to_list() == [route]
            assert await session.events.fetch_latest(ParcelRoute, stream_id) == route


@lifecycle(
    "a_should_delete_that_answers_false_keeps_the_inline_snapshot",
    "a_should_delete_that_answers_true_removes_the_inline_snapshot",
)
async def test_deleting_a_snapshot(depot: Depot) -> None:
    kept = await depot.start(STORY[0], *scans("A"), ParcelWithdrawn())
    same_save = await depot.start(STORY[0], *scans(*"ABC"), ParcelWithdrawn())
    later_save = await depot.start(STORY[0], *scans(*"ABC"))
    assert await depot.load(WithdrawableParcel, kept) is not None
    assert await depot.load(WithdrawableParcel, same_save) is None
    assert await depot.load(WithdrawableParcel, later_save) is not None
    await depot.append(later_save, ParcelWithdrawn())
    assert await depot.load(WithdrawableParcel, later_save) is None


@ports(
    "FetchForWritingCompliance",
    "fetch_for_writing_a_stream_that_does_not_exist_yet",
    "fetch_for_writing_an_existing_stream_returns_current_state_and_version",
    "fetch_for_writing_with_a_matching_expected_version_commits",
    "fetch_for_writing_with_a_stale_expected_version_fails",
    "fetch_for_exclusive_writing_returns_the_same_state_and_commits",
    "starting_a_stream_a_write_handle_already_created_collides",
    "fetching_a_new_stream_for_writing_twice_in_one_session_writes_one_stream",
)
@ports(
    "FetchLatestCompliance",
    "fetch_latest_after_fetch_for_writing_and_save_is_not_stale",
    "fetch_latest_after_fetch_for_writing_a_new_stream_and_save_is_not_stale",
)
async def test_writing_through_handles(any_depot: Depot) -> None:
    stream_id, model = any_depot.new_id(), any_depot.parcel
    async with any_depot.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(model, stream_id)
        again = await session.events.fetch_for_writing(model, stream_id)
        assert (stream.aggregate, stream.starting_version) == (None, 0)
        stream.append(STORY[0])
        again.append(STORY[1])
        await session.save_changes()
        latest = await session.events.fetch_latest(model, stream_id)
        assert latest is not None
        assert latest.scans == ["Bree"]

        stream = await session.events.fetch_for_writing(model, stream_id, expected_version=2)
        assert stream.aggregate == latest
        stream.append(*scans("Moria"))
        await session.save_changes()

        stream = await session.events.fetch_for_exclusive_writing(model, stream_id)
        assert stream.starting_version == 3
        stream.append(*scans("Lothlórien"))
        await session.save_changes()
        latest = await session.events.fetch_latest(model, stream_id)
        assert latest is not None
        assert latest.scans == ["Bree", "Moria", "Lothlórien"]

        with pytest.raises(ConcurrencyError):
            await session.events.fetch_for_writing(model, stream_id, expected_version=2)
        session.events.start_stream(stream_id, STORY[0])
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()
    assert await any_depot.load(model, stream_id) == latest


@ports(
    "FetchForWritingCompliance",
    "a_write_committed_behind_a_handle_fails_its_save",
    "two_writers_racing_on_the_same_starting_version_lose_the_second_write",
)
async def test_a_refused_save_leaves_the_snapshot_alone(any_depot: Depot) -> None:
    stream_id, model = await any_depot.start(STORY[0]), any_depot.parcel
    async with any_depot.store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(model, stream_id)
        stream.append(*scans("loser"))
        await any_depot.append(stream_id, *scans("winner"))
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    parcel = await any_depot.load(model, stream_id)
    assert parcel is not None
    assert parcel.scans == ["winner"]


@ports(
    "FetchForWritingCompliance",
    "fetch_many_for_writing_returns_one_handle_per_id_in_order",
    "fetch_many_for_writing_commits_appends_to_every_handle",
    "fetch_many_for_writing_guards_each_stream_on_its_own_version",
    "fetch_many_for_writing_rejects_a_repeated_id",
    "fetch_many_for_writing_with_no_ids_returns_no_handles",
)
async def test_fetching_many_for_writing(any_depot: Depot) -> None:
    model = any_depot.parcel
    first, missing, contended = await any_depot.start(STORY[0]), any_depot.new_id(), await any_depot.start(*STORY)
    async with any_depot.store.lightweight_session() as session:
        assert await session.events.fetch_many_for_writing(model, []) == []
        with pytest.raises(ValueError, match="once"):
            await session.events.fetch_many_for_writing(model, [first, first])

        streams = await session.events.fetch_many_for_writing(model, [first, missing, contended])
        assert [(s.id, s.starting_version) for s in streams] == [(first, 1), (missing, 0), (contended, 4)]
        streams[0].append(*scans("Bree"))
        streams[1].append(STORY[0])
        await session.save_changes()
        assert await any_depot.load(model, missing) is not None

        streams = await session.events.fetch_many_for_writing(model, [first, contended])
        await any_depot.append(contended, *scans("winner"))
        for stream in streams:
            stream.append(*scans("loser"))
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    untouched = await any_depot.load(model, first)
    assert untouched is not None
    assert untouched.scans == ["Bree"]


@ports(
    "FetchLatestCompliance",
    "project_latest_agrees_with_fetch_latest",
    "project_latest_includes_events_pending_in_the_session",
    "project_latest_merges_committed_and_pending_events",
    "project_latest_with_no_pending_events_behaves_like_fetch_latest",
    "project_latest_for_an_unknown_stream_with_nothing_pending_is_null",
)
async def test_project_latest_includes_pending_events(any_depot: Depot) -> None:
    stream_id, model = any_depot.new_id(), any_depot.parcel
    async with any_depot.store.lightweight_session() as session:
        assert await session.events.project_latest(model, stream_id) is None
        session.events.start_stream(stream_id, *STORY[:2])
        started = await session.events.project_latest(model, stream_id)
        assert started is not None
        assert started.scans == ["Bree"]
        await session.save_changes()
        assert await any_depot.load(model, stream_id) == started
        assert await session.events.project_latest(model, stream_id) == started

        session.events.append(stream_id, *STORY[2:])
        merged = await session.events.project_latest(model, stream_id)
        assert merged is not None
        assert (merged.scans, merged.delivered) == (["Bree", "Weathertop"], True)
        assert await any_depot.load(model, stream_id) == started
        await session.save_changes()
    assert await any_depot.load(model, stream_id) == merged


async def test_simultaneous_appends_lose_nothing(any_depot: Depot) -> None:
    """.NET folds onto a snapshot it read before it locked the stream. PyMarten reads it under the lock."""
    stream_id = await any_depot.start(STORY[0])
    await asyncio.gather(*(any_depot.append(stream_id, *scans(f"{i}")) for i in range(30)))
    stored = await any_depot.load(any_depot.parcel, stream_id)
    assert stored is not None
    assert len(stored.scans) == 30
    assert stored == await any_depot.live(any_depot.parcel, stream_id)


async def test_streams_older_than_the_snapshot_are_built_from_all_their_events(new_store: OpenStore) -> None:
    schema = f"snapshots_{uuid4().hex}"
    async with new_store(schema=schema) as store:
        stream_id = await Depot(store).start(*STORY[:2])
    async with new_store(schema=schema) as store:
        store.projections.snapshot(Parcel, INLINE)
        depot = Depot(store)
        async with store.query_session() as session:
            assert await session.load(Parcel, stream_id) is None
            assert await session.events.fetch_latest(Parcel, stream_id) is not None
        await depot.append(stream_id, *STORY[2:])
        assert await depot.load(Parcel, stream_id) == await depot.live(Parcel, stream_id)


@lifecycle("an_async_snapshot_is_not_written_by_the_committing_transaction")
async def test_async_snapshots_are_completed_but_not_written(new_store: OpenStore) -> None:
    schema = f"snapshots_{uuid4().hex}"
    async with new_store(schema=schema) as store:
        store.projections.snapshot(Parcel, INLINE)
        stream_id = await Depot(store).start(*STORY[:2])
    async with new_store(schema=schema) as store:
        store.projections.snapshot(Parcel, ASYNC)
        depot = Depot(store)
        await depot.append(stream_id, *STORY[2:])
        behind = await depot.load(Parcel, stream_id)
        assert behind is not None
        assert behind.scans == ["Bree"]
        expected = await depot.live(Parcel, stream_id)
        async with store.lightweight_session() as session:
            assert await session.events.fetch_latest(Parcel, stream_id) == expected
            assert (await session.events.fetch_for_writing(Parcel, stream_id)).aggregate == expected


async def test_tenants_have_their_own_snapshots(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"snapshots_{uuid4().hex}", tenancy=TenancyStyle.CONJOINED, auto_create=AutoCreate.CREATE_ONLY
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.projections.snapshot(Parcel, INLINE)
        stream_id = uuid4()
        acme, globex = Depot(store, "acme"), Depot(store, "globex")
        await acme.append(stream_id, STORY[0], *scans("Bree"))
        await globex.append(stream_id, STORY[0])
        await acme.append(stream_id, *scans("Moria"))
        parcels = [await depot.load(Parcel, stream_id) for depot in (acme, globex)]
        assert [parcel.scans for parcel in parcels if parcel] == [["Bree", "Moria"], []]


async def test_a_failing_projection_undoes_the_save(new_store: OpenStore) -> None:
    class Fragile(BaseModel):
        id: UUID

        @applies
        def on_shipped(self, event: ParcelShipped) -> None:
            raise RuntimeError(event.destination)

    async with new_store() as store:
        store.projections.snapshot(Fragile, INLINE)
        stream_id = uuid4()
        with pytest.raises(RuntimeError, match="Rivendell"):
            await Depot(store).append(stream_id, STORY[0])
        async with store.query_session() as session:
            assert await session.events.fetch_stream_state(stream_id) is None


async def test_registration(new_store: OpenStore) -> None:
    async with new_store() as store:
        with pytest.raises(ConfigurationError, match="must be a UUID"):
            store.projections.snapshot(KeyedParcel, INLINE)
        store.projections.snapshot(Parcel, INLINE)
        with pytest.raises(ConfigurationError, match="soft deletes"):
            store.documents.register(Parcel, soft_deleted=True)
        store.documents.register(Parcel, alias="package", indexes=[Index("destination")])
        with pytest.raises(ConfigurationError, match="already has a projection"):
            store.projections.snapshot(Parcel, INLINE)
        store.documents.register(ParcelRoute)
        with pytest.raises(ConfigurationError, match="once, and first"):
            store.projections.snapshot(ParcelRoute, INLINE)
        stream_id = await Depot(store).start(*STORY)
        async with store.query_session() as session:
            p = fields(Parcel)
            [found] = await session.query(Parcel).where(p.destination == "Rivendell").to_list()
        assert found.id == stream_id
