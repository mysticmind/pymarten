"""Aggregates whose streams and documents all tenants share."""

from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    DEFAULT_TENANT,
    Archived,
    AutoCreate,
    ChangeSet,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    DuplicateNaturalKeyError,
    Event,
    EventSlice,
    MappedNaturalKey,
    MultiStreamProjection,
    NaturalKey,
    NewEvent,
    NewStream,
    ProjectionLifecycle,
    SessionListener,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    StreamVersionError,
    TagConcurrencyError,
    TagQuery,
    TenancyStyle,
    applies,
    natural_key_source,
)
from tests.database import MartenDatabases

BASIC = "EventSourcingTests.global_tenanted_streams_within_conjoined_tenancy"
KEYS = "EventSourcingTests.natural_key_store_shapes"
REGRESSIONS = "EventSourcingTests.event_tenancy_regressions"
ORIGIN = "EventSourcingTests.Bug_4270_global_projection_preserves_event_tenant"
PARTITIONS = "TenantPartitionedEventsTests.add_global_projection_under_partitioning"


class Ticked(BaseModel):
    label: str = ""


class Named(BaseModel):
    name: str


class Noise(BaseModel):
    text: str = ""


class CounterName(RootModel[str], frozen=True):
    pass


class Counter[I](BaseModel):
    id: I
    ticks: int = 0
    tenants: list[str] = []
    name: Annotated[CounterName | None, NaturalKey()] = None

    @applies
    def ticked(self, event: Event[Ticked]) -> None:
        self.ticks += 1
        self.tenants.append(event.tenant_id)

    @natural_key_source
    @applies
    def named(self, event: Named) -> None:
        self.name = CounterName(event.name)


class GuidCounter(Counter[UUID]):
    pass


class TextCounter(Counter[str]):
    pass


class Closable(BaseModel):
    id: UUID
    ticks: int = 0
    is_closed: bool = False

    @applies
    def ticked(self, _: Ticked) -> None:
        self.ticks += 1

    @applies
    def archived(self, _: Archived) -> None:
        self.is_closed = True


class Local(BaseModel):
    id: UUID
    noises: int = 0

    @applies
    def noise(self, _: Noise) -> None:
        self.noises += 1


class Noises(BaseModel):
    count: int = 0

    @applies
    def noise(self, _: Noise) -> None:
        self.count += 1


class ByLabel(BaseModel):
    id: str

    @applies
    def ticked(self, _: Ticked) -> None: ...


class Mapped(BaseModel):
    id: UUID
    name: Annotated[CounterName | None, MappedNaturalKey(GuidCounter)] = None

    @applies
    def ticked(self, _: Ticked) -> None: ...


class Counters(SingleStreamProjection[GuidCounter]):
    @staticmethod
    def create(event: Event[Ticked]) -> GuidCounter:
        assert isinstance(event.stream_id, UUID)
        return GuidCounter(id=event.stream_id, ticks=1)

    @applies
    def ticked(self, _: Ticked, counter: GuidCounter) -> None:
        counter.ticks += 1

    @natural_key_source
    @applies
    def named(self, event: Named, counter: GuidCounter) -> None:
        counter.name = CounterName(event.name)

    async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[GuidCounter]) -> None:
        if changes.snapshot is not None and changes.snapshot.ticks == 3 and changes.snapshot.name is None:
            changes.append_event(Named(name="three"))


Model = type[GuidCounter] | type[TextCounter]


class Stores:
    def __init__(self, databases: MartenDatabases, *, partitioned: bool) -> None:
        self.conninfo = databases.empty()
        self.schema = f"shared_{uuid4().hex}"
        self.partitioned = partitioned

    def open(
        self,
        lifecycle: ProjectionLifecycle = ProjectionLifecycle.INLINE,
        model: Model = GuidCounter,
        projection: SingleStreamProjection[Any] | None = None,
        **options: Any,  # noqa: ANN401
    ) -> DocumentStore:
        settings = StoreOptions(
            schema=self.schema,
            tenancy=TenancyStyle.CONJOINED,
            auto_create=AutoCreate.CREATE_OR_UPDATE,
            partition_events_by_tenant=self.partitioned,
            stream_identity=StreamIdentity.GUID if model is GuidCounter else StreamIdentity.STRING,
            **options,
        )
        store = DocumentStore(self.conninfo, settings)
        store.events.register(Noise)
        if projection is not None:
            store.projections.add(projection, lifecycle, is_global=True)
        elif lifecycle is ProjectionLifecycle.LIVE:
            store.projections.live_stream_aggregation(model, is_global=True)
        else:
            store.projections.snapshot(model, SnapshotLifecycle[lifecycle.name], is_global=True)
        if model is GuidCounter:
            store.projections.snapshot(Local, SnapshotLifecycle.INLINE)
        return store

    async def prepare(self, store: DocumentStore) -> None:
        if self.partitioned:
            await store.storage.add_tenants(["red", "blue", "green"])

    def tenants_of(self, stream: object) -> list[str]:
        query = sql.SQL("select tenant_id from {} where stream_id = %s order by version, tenant_id")
        with psycopg.connect(self.conninfo) as connection:
            rows = connection.execute(query.format(sql.Identifier(self.schema, "mt_events")), (stream,)).fetchall()
            return [tenant for (tenant,) in rows]


@pytest.fixture(params=[False, True], ids=["together", "by_tenant"])
def stores(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> Stores:
    return Stores(marten_databases, partitioned=request.param)


@pytest.fixture
async def store(stores: Stores) -> AsyncIterator[DocumentStore]:
    async with stores.open() as store:
        await stores.prepare(store)
        yield store


async def append(store: DocumentStore, tenant: str, stream: Any, *events: BaseModel) -> None:  # noqa: ANN401
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *events)
        await session.save_changes()


@pytest.mark.baseline(
    f"{BASIC}.the_aggregate_document_should_be_single_tenanted",
    f"{BASIC}.event_appender_should_be_a_decorator",
    f"{BASIC}.start_stream_to_default_tenant_id_session",
    f"{BASIC}.start_stream_to_explicit_tenant_id_session",
    f"{BASIC}.append_to_explicit_tenant_id_session",
    f"{BASIC}.fetch_for_writing_to_explicit_tenant_id_session",
    f"{BASIC}.start_stream_to_default_tenant_id_session_as_string",
    f"{BASIC}.start_stream_to_explicit_tenant_id_session_as_string",
    f"{BASIC}.append_to_explicit_tenant_id_session_as_string",
    f"{BASIC}.fetch_for_writing_to_explicit_tenant_id_session_as_string",
    f"{REGRESSIONS}.a_global_aggregates_stream_is_normalised_to_the_default_tenant_on_write",
    f"{REGRESSIONS}.the_async_daemon_folds_a_global_aggregate_once_under_conjoined_tenancy",
    f"{PARTITIONS}.append_to_global_aggregate_succeeds_and_rolls_up_across_tenants",
    f"{PARTITIONS}.global_projection_doc_is_TenancyStyle_Single_under_partitioning",
)
@pytest.mark.parametrize("lifecycle", ProjectionLifecycle)
@pytest.mark.parametrize("model", [GuidCounter, TextCounter])
async def test_all_tenants_share_the_streams(stores: Stores, lifecycle: ProjectionLifecycle, model: Model) -> None:
    async with stores.open(lifecycle, model) as store:
        await stores.prepare(store)
        stream: Any = uuid4() if model is GuidCounter else "shared"
        own: Any = uuid4() if model is GuidCounter else "own"
        async with store.lightweight_session(tenant="red") as session:
            session.events.start_stream(own, Noise())
            session.events.start_stream(stream, Ticked(), Noise(), aggregate=model)
            await session.save_changes()
        await append(store, "blue", stream, Ticked())
        async with store.lightweight_session(tenant="green") as session:
            fetched = await session.events.fetch_for_writing(model, stream)
            assert (fetched.aggregate.ticks if fetched.aggregate else 0, fetched.current_version) == (2, 3)
            session.events.append(stream, Noise())
            fetched.append(Ticked())
            await session.save_changes()
        assert stores.tenants_of(stream) == [DEFAULT_TENANT] * 5
        assert stores.tenants_of(own) == ["red"]
        for tenant in ("red", "blue", DEFAULT_TENANT):
            async with store.query_session(tenant=tenant) as session:
                for found in (
                    await session.events.fetch_latest(model, stream),
                    await session.events.aggregate_stream(model, stream),
                    await session.events.aggregate_stream_to_last_known(model, stream),
                ):
                    assert found is not None
                    assert found.ticks == 3
        if lifecycle is ProjectionLifecycle.ASYNC:
            async with store.projection_daemon():
                await store.wait_for_non_stale_projection_data(timedelta(seconds=20))
        if lifecycle is not ProjectionLifecycle.LIVE:
            assert not store.documents.mapping_for(model).conjoined
            async with store.query_session(tenant="green") as session:
                document = await session.load(model, stream)
            assert document is not None
            assert document.ticks == 3
            await store.projection_daemon().rebuild(model)
            async with store.query_session(tenant="blue") as session:
                assert await session.query(model).count() == 1


@pytest.mark.baseline(
    f"{ORIGIN}.event_tenant_id_is_preserved_in_create_apply_convention_methods",
    f"{ORIGIN}.projection_storage_is_still_single_tenanted_after_fix",
    "EventSourcingTests.project_latest_for_commit_tests.global_aggregate_through_a_for_tenant_session",
)
async def test_projections_see_who_has_appended(stores: Stores, store: DocumentStore) -> None:
    stream, seen = uuid4(), list[str]()

    class Listener(SessionListener):
        async def after_commit(self, _: DocumentSession, changes: ChangeSet) -> None:
            seen.extend(event.tenant_id for event in changes.events)

    async with store.lightweight_session(tenant="red", listeners=[Listener()]) as session:
        blue = session.for_tenant("blue")
        blue.events.start_stream(stream, Ticked())
        session.events.append(stream, Ticked())
        assert (latest := await blue.events.project_latest(GuidCounter, stream)) is not None
        assert latest.tenants == ["blue"]
        assert (latest := await session.events.project_latest(GuidCounter, stream)) is not None
        assert latest.tenants == ["blue", "red"]
        await session.save_changes()
        assert (position := session.last_appended_position) is not None
        assert position.tenant_id == DEFAULT_TENANT
        assert (saved := await session.load(GuidCounter, stream)) is not None
        assert saved.tenants == seen == ["blue", "red"]
        assert (stored := await session.events.aggregate_stream(GuidCounter, stream)) is not None
        assert stored.tenants == [DEFAULT_TENANT] * 2
        # Also if the stream is known to be shared before there are events for it.
        fetched = await blue.events.fetch_for_writing(GuidCounter, stream)
        fetched.append(Ticked())
        await session.save_changes()
    assert seen == ["blue", "red", "blue"]
    assert stores.tenants_of(stream) == [DEFAULT_TENANT] * 3


async def test_versions_are_checked(store: DocumentStore) -> None:
    stream = uuid4()
    await append(store, "red", stream, Ticked())
    async with (
        store.lightweight_session(tenant="red") as red,
        store.lightweight_session(tenant="blue") as blue,
    ):
        first = await red.events.fetch_for_writing(GuidCounter, stream)
        second = await blue.events.fetch_for_writing(GuidCounter, stream)
        first.append(Ticked())
        second.append(Ticked())
        await red.save_changes()
        with pytest.raises(StreamVersionError):
            await blue.save_changes()
        # And everything is as before for another try.
        assert [len(each.events) for each in blue.pending_streams] == [1]
        blue.eject_all_pending_changes()
        async with blue.events.write_exclusively_to_aggregate(GuidCounter, stream) as third:
            third.append(Ticked())
        assert (latest := await blue.events.fetch_latest(GuidCounter, stream)) is not None
        assert latest.ticks == 3


@pytest.mark.baseline(f"{REGRESSIONS}.an_unrelated_event_type_does_not_corrupt_the_global_aggregate")
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_a_stream_of_a_tenant_can_have_the_same_id(stores: Stores, lifecycle: ProjectionLifecycle) -> None:
    async with stores.open(lifecycle) as store:
        await stores.prepare(store)
        stream = uuid4()
        await append(store, "red", stream, Ticked(), Ticked())
        await append(store, "blue", stream, Noise(), Archived(reason="done"))
        assert stores.tenants_of(stream) == [DEFAULT_TENANT, "blue"] * 2
        daemon = store.projection_daemon()
        for _ in range(2):
            await daemon.catch_up()
            async with store.query_session(tenant="blue") as session:
                assert (found := await session.load(GuidCounter, stream)) is not None
                assert found.ticks == 2
                assert await session.events.fetch_stream(stream) == []
            await daemon.rebuild(GuidCounter)
        await daemon.rebuild_identity(GuidCounter, stream, tenant="blue")
        async with store.query_session(tenant="green") as session:
            assert (found := await session.load(GuidCounter, stream)) is not None


@pytest.mark.parametrize("lifecycle", [SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC])
async def test_a_tenant_archives_a_stream_with_the_same_id(stores: Stores, lifecycle: SnapshotLifecycle) -> None:
    store = stores.open(ProjectionLifecycle.LIVE)
    store.projections.snapshot(Closable, lifecycle, is_global=True)
    async with store:
        await stores.prepare(store)
        stream = uuid4()
        await append(store, "red", stream, Ticked())
        await append(store, "blue", stream, Noise(), Archived(reason="done"))
        await store.projection_daemon().catch_up()
        async with store.query_session(tenant="blue") as session:
            assert await session.load(Closable, stream) == Closable(id=stream, ticks=1)


@pytest.mark.baseline(
    f"{KEYS}.a_global_aggregate_in_a_conjoined_store_is_found_by_key_from_any_tenant",
    f"{KEYS}.a_global_aggregate_on_string_streams_ignores_another_tenants_stream_of_the_same_key",
)
@pytest.mark.parametrize("lifecycle", ProjectionLifecycle)
@pytest.mark.parametrize("model", [GuidCounter, TextCounter])
async def test_natural_keys(stores: Stores, lifecycle: ProjectionLifecycle, model: Model) -> None:
    async with stores.open(lifecycle, model) as store:
        await stores.prepare(store)
        stream: Any = uuid4() if model is GuidCounter else "shared"
        await append(store, "red", stream, Named(name="main"), Ticked())
        await append(store, "blue", stream, Noise())
        async with store.lightweight_session(tenant="green") as session:
            fetched = await session.events.fetch_for_writing(model, CounterName("main"))
            assert (fetched.id, fetched.current_version) == (stream, 2)
            fetched.append(Ticked())
            await session.save_changes()
            assert (latest := await session.events.fetch_latest(model, CounterName("main"))) is not None
            assert latest.ticks == 2
        other: Any = uuid4() if model is GuidCounter else "other"
        with pytest.raises(DuplicateNaturalKeyError):
            await append(store, "blue", other, Named(name="main"))


async def test_side_effects_go_to_the_same_stream(stores: Stores) -> None:
    async with stores.open(ProjectionLifecycle.ASYNC, projection=Counters()) as store:
        await stores.prepare(store)
        stream = uuid4()
        await append(store, "red", stream, Ticked(), Ticked(), Ticked())
        await store.projection_daemon().catch_up()
        assert stores.tenants_of(stream) == [DEFAULT_TENANT] * 4
        async with store.query_session(tenant="blue") as session:
            assert (found := await session.events.fetch_latest(GuidCounter, CounterName("three"))) is not None
            assert found.ticks == 3


async def test_other_ways_to_reach_a_stream(store: DocumentStore) -> None:
    stream = uuid4()
    await append(store, "red", stream, Ticked(), Ticked())
    async with store.lightweight_session(tenant="blue") as session:
        found = await session.events.fetch_document_events(GuidCounter, stream)
        assert len(found.events) == 2
        assert await session.events.compact_stream(GuidCounter, stream)
        await session.save_changes()
        session.for_tenant(DEFAULT_TENANT).events.archive_stream(stream)
        await session.save_changes()
        assert await session.events.fetch_latest(GuidCounter, stream) is not None  # the document stays
        assert await session.events.aggregate_stream(GuidCounter, stream) is None
    streams = [NewStream(events=[Ticked()])]
    with pytest.raises(ConfigurationError, match="tenant=DEFAULT_TENANT"):
        await store.bulk_insert_streams(streams, tenant="red")
    await store.bulk_insert_streams(streams, tenant=DEFAULT_TENANT)


@pytest.mark.baseline("CoreTests.document_store_usage_tests.event_store_usage_includes_global_aggregates_when_present")
async def test_the_store_tells_which_are_global(store: DocumentStore) -> None:
    assert (await store.describe_event_store()).global_aggregates == [GuidCounter]


@pytest.mark.baseline(f"{PARTITIONS}.reserved_default_suffix_is_rejected_for_regular_tenants")
async def test_the_partition_of_global_streams(marten_databases: MartenDatabases) -> None:
    stores = Stores(marten_databases, partitioned=True)
    async with stores.open() as store:
        with pytest.raises(ConfigurationError, match="reserved"):
            await store.storage.add_tenants({"acme": "__default__"})
        await store.storage.add_tenants(["red"])
        assert await store.fetch_tenants() == {DEFAULT_TENANT: "__default__", "red": "red"}
        await append(store, "red", uuid4(), Ticked())
        with psycopg.connect(stores.conninfo) as connection:
            count = sql.SQL("select count(*) from {}").format(sql.Identifier(stores.schema, "mt_events___default__"))
            assert connection.execute(count).fetchone() == (1,)


async def test_what_was_read_by_tags_is_checked(stores: Stores) -> None:
    async with stores.open() as store:
        store.events.register_tag(CounterName, "name")
        await stores.prepare(store)
        query = TagQuery(CounterName("x"))
        async with store.lightweight_session(tenant="red") as session:
            boundary = await session.events.fetch_for_writing_by_tags(Noises, query)
            assert boundary.aggregate is None
            async with store.lightweight_session(tenant="red") as other:
                other.events.append(uuid4(), NewEvent(Noise(), tags=[CounterName("x")]))
                await other.save_changes()
            # The only event of this save goes to the streams of all tenants.
            session.events.append(uuid4(), Ticked())
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()


@pytest.mark.baseline(
    "EventSourcingTests.mapped_and_async_natural_keys.a_mapped_key_and_its_source_must_agree_on_global_tenancy"
)
def test_wrong_settings() -> None:
    class ByName(MultiStreamProjection[Local]):
        pass

    projections = DocumentStore("", StoreOptions(tenancy=TenancyStyle.CONJOINED)).projections
    with pytest.raises(ConfigurationError, match="cannot be global"):
        projections.add(ByName(), ProjectionLifecycle.ASYNC, is_global=True)
    with pytest.raises(ConfigurationError, match="cannot be global"):
        projections.snapshot(ByLabel, SnapshotLifecycle.INLINE, by_tag=CounterName, is_global=True)
    projections.snapshot(GuidCounter, SnapshotLifecycle.INLINE, is_global=True)
    with pytest.raises(ConfigurationError, match="both must be global, or neither"):
        projections.snapshot(Mapped, SnapshotLifecycle.INLINE)
    projections.snapshot(Mapped, SnapshotLifecycle.INLINE, is_global=True)
