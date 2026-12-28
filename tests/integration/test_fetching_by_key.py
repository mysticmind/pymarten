"""Shapes of natural keys that few streams have, and exclusive fetches among other reads."""

from collections.abc import Callable
from datetime import timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    MappedNaturalKey,
    MultiDatabaseStore,
    NaturalKey,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StaticDatabases,
    StoreOptions,
    TenancyStyle,
    applies,
    natural_key_source,
)
from pymarten.errors import StreamLockedError
from pymarten.events.write_cache import RecentlyUsedAggregates
from tests.compliance.test_write_cache import RecordingCache
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests"
SAMPLES = f"{EVENTS}.natural_key_documentation_samples"
SHAPES = f"{EVENTS}.natural_key_store_shapes"
HOLDING = f"{EVENTS}.batched_exclusive_fetch_holds_the_stream_lock"
LOCKED = f"{EVENTS}.batched_exclusive_fetch_reports_a_locked_stream"
ENFORCING = f"{EVENTS}.always_enforce_consistency_conjoined_tenancy"


class Code(RootModel[str], frozen=True):
    pass


class Opened(BaseModel):
    code: Code


class Updated(BaseModel):
    code: Code | None
    note: str


class Withdrawn(BaseModel):
    pass


class Shipment(BaseModel):
    id: UUID
    code: Annotated[Code | None, NaturalKey()] = None
    notes: list[str] = []

    @natural_key_source
    @applies
    def opened(self, event: Opened) -> None:
        self.code = event.code

    @natural_key_source
    @applies
    def updated(self, event: Updated) -> None:
        if event.code is not None:
            self.code = event.code
        self.notes.append(event.note)

    @natural_key_source
    @staticmethod
    def code_after(_: Withdrawn) -> Code | None:
        return None

    @applies
    def withdrawn(self, _: Withdrawn) -> None:
        self.code = None


class Registered(BaseModel):
    """Its projection says where the key comes from."""

    id: UUID
    code: Annotated[Code | None, NaturalKey()] = None
    notes: int = 0


class Registering(SingleStreamProjection[Registered]):
    @natural_key_source
    @applies
    def opened(self, event: Opened, view: Registered) -> None:
        view.code = event.code

    @applies
    def updated(self, _: Updated, view: Registered) -> None:
        view.notes += 1


class Notes(BaseModel):
    id: UUID
    code: Annotated[Code | None, MappedNaturalKey(Shipment)] = None
    count: int = 0

    @applies
    def opened(self, event: Opened) -> None:
        self.code = event.code

    @applies
    def updated(self, _: Updated) -> None:
        self.count += 1


class NotesOfRegistered(BaseModel):
    id: UUID
    code: Annotated[Code | None, MappedNaturalKey(Registering)] = None
    count: int = 0

    @applies
    def opened(self, event: Opened) -> None:
        self.code = event.code

    @applies
    def updated(self, _: Updated) -> None:
        self.count += 1


type Configure = Callable[[DocumentStore], object]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"by_key_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


def inline(store: DocumentStore) -> None:
    store.projections.snapshot(Shipment, SnapshotLifecycle.INLINE)


def in_the_background(store: DocumentStore) -> None:
    store.projections.snapshot(Shipment, SnapshotLifecycle.ASYNC)


def live(store: DocumentStore) -> None:
    store.projections.live_stream_aggregation(Shipment)


every_lifecycle = pytest.mark.parametrize("configure", [inline, in_the_background, live])


async def start(store: DocumentStore, *events: BaseModel, tenant: str | None = None) -> UUID:
    stream_id = uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream_id, *events)
        await session.save_changes()
    return stream_id


@pytest.mark.baseline(
    f"{SAMPLES}.a_source_that_only_sometimes_sets_the_key_keeps_it",
    f"{SAMPLES}.fetch_for_exclusive_writing_by_natural_key",
    f"{EVENTS}.natural_key_expected_version.fetch_for_writing_by_natural_key_at_the_expected_version",
    f"{EVENTS}.natural_key_stream_identity_clash.a_string_key_on_a_guid_identity_store_is_fine",
)
@every_lifecycle
async def test_an_event_without_a_key_changes_nothing(conninfo: str, configure: Configure) -> None:
    async with DocumentStore(conninfo, options()) as store:
        configure(store)
        code = Code("SHP-1")
        stream_id = await start(store, Opened(code=code))
        async with store.lightweight_session() as session:
            session.events.append(stream_id, Updated(code=None, note="Left"))
            await session.save_changes()
        async with store.lightweight_session() as session:
            with pytest.raises(ConcurrencyError):
                await session.events.fetch_for_writing(Shipment, code, expected_version=1)
            stream = await session.events.fetch_for_writing(Shipment, code, expected_version=2)
            assert (stream.id, stream.current_version) == (stream_id, 2)
        async with store.lightweight_session() as session:
            exclusive = await session.events.fetch_for_exclusive_writing(Shipment, code)
            exclusive.append(Updated(code=None, note="Arrived"))
            await session.save_changes()
        async with store.query_session() as query:
            found = await query.events.fetch_latest(Shipment, code)
            assert found == Shipment(id=stream_id, code=code, notes=["Left", "Arrived"])


@pytest.mark.baseline(f"{SAMPLES}.a_static_source_returning_null_removes_the_key")
@every_lifecycle
async def test_a_key_that_is_withdrawn(conninfo: str, configure: Configure) -> None:
    async with DocumentStore(conninfo, options()) as store:
        configure(store)
        code = Code("SHP-2")
        stream_id = await start(store, Opened(code=code))
        async with store.lightweight_session() as session:
            session.events.append(stream_id, Withdrawn())
            await session.save_changes()
        async with store.query_session() as query:
            assert await query.events.fetch_latest(Shipment, code) is None
            assert await query.events.fetch_latest(Shipment, stream_id) == Shipment(id=stream_id)


@pytest.mark.baseline(
    f"{SAMPLES}.natural_key_mappings_registered_in_a_projection_class",
    f"{SAMPLES}.natural_key_mappings_registered_on_the_projection",
    f"{EVENTS}.mapped_and_async_natural_keys.a_mapped_key_can_name_its_source_by_projection_class",
)
async def test_the_projection_names_the_key(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        store.projections.add(Registering(), ProjectionLifecycle.INLINE)
        store.projections.snapshot(NotesOfRegistered, SnapshotLifecycle.INLINE)
        code = Code("SHP-3")
        stream_id = await start(store, Opened(code=code), Updated(code=None, note="x"))
        async with store.query_session() as query:
            found = await query.events.fetch_latest(Registered, code)
            assert found == Registered(id=stream_id, code=code, notes=1)
            notes = await query.events.fetch_latest(NotesOfRegistered, code)
            assert notes == NotesOfRegistered(id=stream_id, code=code, count=1)


@pytest.mark.baseline(
    f"{SHAPES}.a_mapped_key_in_a_composite_projection_reads_its_owners_lookup",
    f"{SHAPES}.an_owned_key_in_a_composite_projection_is_refused_when_the_store_is_built",
    f"{SHAPES}.an_unregistered_aggregate_with_only_a_mapped_key_is_not_registered_as_its_owner",
)
async def test_keys_in_a_composite(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        inline(store)
        code = Code("SHP-4")
        async with store.query_session() as query:
            with pytest.raises(ConfigurationError, match="Notes"):
                await query.events.fetch_latest(Notes, code)
    async with DocumentStore(conninfo, options()) as store:
        inline(store)
        store.projections.composite("Views").snapshot(Notes)
        stream_id = await start(store, Opened(code=code), Updated(code=None, note="x"))
        async with store.query_session() as query:
            assert await query.events.fetch_latest(Notes, code) == Notes(id=stream_id, code=code, count=1)
    composite = DocumentStore(conninfo, options()).projections.composite("Views")
    with pytest.raises(ConfigurationError, match="Shipment"):
        composite.snapshot(Shipment)


@pytest.mark.baseline(f"{SHAPES}.a_key_whose_cache_pointer_was_evicted_still_finds_its_stream")
async def test_many_keys_and_a_small_cache(conninfo: str) -> None:
    settings = options(aggregate_write_cache=RecentlyUsedAggregates(size=2))
    async with DocumentStore(conninfo, settings) as store:
        inline(store)
        store.events.cache_for_writing(Shipment)
        codes = [Code(f"SHP-{i}") for i in range(4)]
        streams = {code: await start(store, Opened(code=code)) for code in codes}
        for round_ in (2, 3):
            for code, stream_id in streams.items():
                async with store.identity_session() as session:
                    stream = await session.events.fetch_for_writing(Shipment, code)
                    assert (stream.id, stream.current_version) == (stream_id, round_ - 1)
                    assert await session.events.fetch_latest(Shipment, code) == stream.aggregate
                    stream.append(Updated(code=None, note=str(round_)))
                    await session.save_changes()


@pytest.mark.baseline(
    f"{EVENTS}.natural_key_fetch_many_for_writing.a_null_key_is_refused",
    f"{EVENTS}.nullable_natural_keys.a_null_key_is_refused_for_writing_and_finds_nothing_for_reading",
)
async def test_none_is_no_key(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        inline(store)
        await start(store, Opened(code=Code("SHP-5")))
        nothing: Any = None
        async with store.lightweight_session() as session:
            for fetch in (
                session.events.fetch_for_writing(Shipment, nothing),
                session.events.fetch_for_exclusive_writing(Shipment, nothing),
                session.events.fetch_many_for_writing(Shipment, [Code("SHP-5"), nothing]),
                session.events.fetch_latest(Shipment, nothing),
            ):
                with pytest.raises(ConfigurationError):
                    await fetch


@pytest.mark.baseline(
    f"{EVENTS}.natural_keys_with_a_database_per_tenant.the_same_key_names_a_stream_in_each_database",
    f"{EVENTS}.natural_keys_with_a_database_per_tenant.a_cache_pointer_in_one_database_never_answers_for_another",
)
async def test_a_key_in_each_database(marten_databases: MartenDatabases) -> None:
    names = {tenant: (marten_databases.new(None), [tenant]) for tenant in ("north", "south")}
    code = Code("SHARED")
    async with MultiDatabaseStore(StaticDatabases(names), options()) as stores:
        stores.projections.snapshot(Shipment, SnapshotLifecycle.INLINE)
        stores.events.cache_for_writing(Shipment)
        ids = {
            tenant: await start(await stores.for_tenant(tenant), Opened(code=code), tenant=tenant) for tenant in names
        }
        for version in (1, 2):
            for tenant, stream_id in ids.items():
                async with (await stores.for_tenant(tenant)).lightweight_session(tenant=tenant) as session:
                    stream = await session.events.fetch_for_writing(Shipment, code)
                    assert (stream.id, stream.current_version) == (stream_id, version)
                    stream.append(Updated(code=None, note=tenant))
                    await session.save_changes()


@pytest.mark.baseline(
    f"{EVENTS}.batched_natural_key_fetch_inside_a_transaction"
    ".several_natural_key_items_and_a_stream_id_item_share_the_batch",
)
@every_lifecycle
@pytest.mark.parametrize("exclusive", [False, True])
async def test_keys_and_an_id_in_one_batch(conninfo: str, configure: Configure, *, exclusive: bool) -> None:
    async with DocumentStore(conninfo, options()) as store:
        configure(store)
        one, two = Code("one"), Code("two")
        note = Updated(code=None, note="x")
        ids = [await start(store, Opened(code=one), note), await start(store, Opened(code=two), note, note)]
        ids.append(await start(store, note))
        async with store.lightweight_session() as session:
            fetch = session.events.fetch_for_exclusive_writing if exclusive else session.events.fetch_for_writing
            streams = await session.batch(fetch(Shipment, one), fetch(Shipment, two), fetch(Shipment, ids[2]))
            assert [(stream.id, stream.current_version) for stream in streams] == [*zip(ids, (2, 3, 1), strict=True)]
            for stream in streams:
                stream.append(note)
            await session.save_changes()
        async with store.query_session() as query:
            states = [await query.events.fetch_stream_state(stream_id) for stream_id in ids]
            assert [state.version for state in states if state] == [3, 4, 2]


@pytest.mark.baseline(
    f"{HOLDING}.both_locks_are_held_when_one_batch_fetches_two_streams_exclusively",
    f"{HOLDING}.the_lock_is_held_after_the_batch_executes_on_a_fresh_connection",
    f"{LOCKED}.an_exclusive_fetch_after_another_item_throws_stream_locked",
    f"{LOCKED}.an_exclusive_fetch_of_a_locked_stream_throws_stream_locked",
)
@every_lifecycle
async def test_locks_of_a_batch(conninfo: str, configure: Configure) -> None:
    async with DocumentStore(conninfo, options(command_timeout=timedelta(seconds=1))) as store:
        configure(store)
        ids = [await start(store, Opened(code=Code(code))) for code in ("one", "two")]
        async with store.lightweight_session() as holder:
            await holder.batch(*(holder.events.fetch_for_exclusive_writing(Shipment, each) for each in ids))
            for stream_id in ids:
                async with store.lightweight_session() as other:
                    with pytest.raises(StreamLockedError, match=str(stream_id)):
                        await other.batch(
                            other.events.fetch_stream_state(stream_id),
                            other.events.fetch_for_exclusive_writing(Shipment, stream_id),
                        )
        async with store.lightweight_session() as other:  # The locks went with their session.
            await other.batch(*(other.events.fetch_for_exclusive_writing(Shipment, each) for each in ids))


@pytest.mark.baseline(
    f"{ENFORCING}.enforce_consistency_no_events_scopes_to_tenant_happy_path",
    f"{ENFORCING}.enforce_consistency_no_events_scopes_to_tenant_sad_path",
)
async def test_checking_the_version_of_one_tenant(conninfo: str) -> None:
    async with DocumentStore(conninfo, options(tenancy=TenancyStyle.CONJOINED)) as store:
        inline(store)
        stream_id = uuid4()
        note = Updated(code=None, note="x")

        async def append(tenant: str) -> None:
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.append(stream_id, note)
                await session.save_changes()

        await append("one")
        await append("two")
        for changed, is_refused in (("two", False), ("one", True)):
            async with store.lightweight_session(tenant="one") as session:
                stream = await session.events.fetch_for_writing(Shipment, stream_id)
                stream.always_enforce_consistency = True
                await append(changed)
                if is_refused:
                    with pytest.raises(ConcurrencyError):
                        await session.save_changes()
                else:
                    await session.save_changes()


CACHING = f"{EVENTS}.natural_key_caching_and_identity_map"


@pytest.mark.baseline(f"{CACHING}.events_appended_since_a_fetch_are_folded_once")
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.ASYNC])
@pytest.mark.parametrize("by_id", [False, True])
async def test_events_of_the_session_are_not_kept(
    conninfo: str, lifecycle: SnapshotLifecycle | None, *, by_id: bool
) -> None:
    async with DocumentStore(conninfo, options()) as store:
        if lifecycle is None:
            store.projections.live_stream_aggregation(Shipment)
        else:
            store.projections.snapshot(Shipment, lifecycle)
        store.events.cache_for_writing(Shipment)
        own, code = uuid4(), Code("folded")
        async with store.lightweight_session() as session:
            session.events.start_stream(own, Opened(code=code), Updated(code=None, note="first"))
            await session.save_changes()
        async with store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(Shipment, code)
            stream.append(Updated(code=None, note="second"))
            projected = await session.events.project_latest(Shipment, code)
            assert projected is not None
            assert projected.notes == ["first", "second"]
            stored = await session.events.fetch_latest(Shipment, own if by_id else code)
            assert stored == Shipment(id=own, code=code, notes=["first"])
            await session.save_changes()
        async with store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(Shipment, code)
            assert stream.current_version == 3
            assert stream.aggregate == Shipment(id=own, code=code, notes=["first", "second"])


@pytest.mark.baseline(f"{CACHING}.an_async_aggregate_is_taken_from_the_cache_by_its_mapped_key")
async def test_the_cache_is_used_with_a_key(conninfo: str) -> None:
    cache, own, code = RecordingCache(), uuid4(), Code("cached")
    async with DocumentStore(conninfo, options(aggregate_write_cache=cache)) as store:
        store.projections.snapshot(Shipment, SnapshotLifecycle.ASYNC)
        store.events.cache_for_writing(Shipment)
        async with store.lightweight_session() as session:
            session.events.start_stream(own, Opened(code=code), Updated(code=None, note="1"))
            await session.save_changes()
            (await session.events.fetch_for_writing(Shipment, code)).append(Updated(code=None, note="2"))
            await session.save_changes()
        async with store.lightweight_session() as session:
            session.events.append(own, Updated(code=None, note="3"))
            await session.save_changes()
        hits = cache.hits
        async with store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(Shipment, code)
        assert cache.hits == hits + 1
        assert (stream.id, stream.current_version) == (own, 4)
        assert stream.aggregate == Shipment(id=own, code=code, notes=["1", "2", "3"])
