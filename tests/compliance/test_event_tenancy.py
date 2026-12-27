"""Ports ``ConjoinedEventTenancyCompliance``: streams with the same id in several tenants have nothing in common."""

from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    StreamState,
    TenancyStyle,
    applies,
    fields,
)
from pymarten.errors import StreamId
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE, ACME, GLOBEX = "ConjoinedEventTenancy", "acme", "globex"


class Booked(BaseModel):
    destination: str


class Scanned(BaseModel):
    place: str


class Hired(BaseModel):
    department: str
    name: str


class Trip(BaseModel):
    destination: str = ""
    scans: int = 0

    @applies
    def on_booked(self, event: Booked) -> None:
        self.destination = event.destination

    @applies
    def on_scanned(self, _: Scanned) -> None:
        self.scans += 1


class Consignment(Trip):
    id: UUID


class Ledger(Trip):
    id: UUID


class Department(BaseModel):
    id: str
    names: list[str] = []


class DepartmentProjection(MultiStreamProjection[Department]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Hired, lambda event: event.department)

    @applies
    def on_hired(self, event: Hired, department: Department) -> None:
        department.names.append(event.name)


BOSTON = (Booked(destination="Boston"), Scanned(place="Depot"), Scanned(place="Hub"))
LISBON = (Booked(destination="Lisbon"),)


async def start(store: DocumentStore, tenant: str, stream_id: StreamId, *events: BaseModel) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream_id, *events, aggregate=Consignment)
        await session.save_changes()


async def load[T: BaseModel](store: DocumentStore, tenant: str, model: type[T], document_id: UUID | str) -> T | None:
    async with store.query_session(tenant=tenant) as session:
        return await session.load(model, document_id)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED, auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.snapshot(Consignment, SnapshotLifecycle.INLINE)
        store.projections.snapshot(Ledger, SnapshotLifecycle.ASYNC)
        yield store


@pytest.fixture
async def shared(store: DocumentStore) -> UUID:
    """The id of a stream that both tenants have."""
    stream_id = uuid4()
    await start(store, ACME, stream_id, *BOSTON)
    await start(store, GLOBEX, stream_id, *LISBON)
    return stream_id


@ports(
    SUITE,
    "events_appended_for_one_tenant_are_not_visible_to_another",
    "a_tenant_sees_its_own_events",
    "the_same_stream_id_lives_independently_in_two_tenants",
    "every_event_is_stamped_with_its_tenant",
    "stream_state_is_scoped_to_the_tenant",
    "stream_state_is_null_for_a_tenant_that_has_no_such_stream",
    "live_aggregation_is_scoped_to_the_tenant",
    "a_tenant_stream_started_for_an_aggregate_records_its_aggregate_type",
    "read_only_event_store_opened_for_a_tenant_scopes_the_tenant_less_reads",
)
async def test_reading_a_stream(store: DocumentStore, shared: UUID) -> None:
    for tenant, data in ((ACME, BOSTON), (GLOBEX, LISBON)):
        async with store.query_session(tenant=tenant) as session:
            events = await session.events.fetch_stream(shared)
            assert [(event.data, event.version, event.tenant_id) for event in events] == [
                (each, version, tenant) for version, each in enumerate(data, 1)
            ]
            state = await session.events.fetch_stream_state(shared)
            assert state is not None
            assert (state.version, state.tenant_id, state.aggregate_type) == (len(data), tenant, "consignment")
            assert await session.events.aggregate_stream(Consignment, shared) == Consignment(
                id=shared, destination=data[0].destination, scans=len(data) - 1
            )
    async with store.query_session(tenant="initech") as session:
        assert await session.events.fetch_stream(shared) == []
        assert await session.events.fetch_stream_state(shared) is None
        assert await session.events.aggregate_stream(Consignment, shared) is None


@ports(
    SUITE,
    "two_tenants_starting_one_stream_id_in_a_single_save_get_two_streams",
    "a_stream_started_through_a_session_switched_to_a_tenant_records_its_aggregate_type",
)
async def test_two_tenants_in_one_save(store: DocumentStore) -> None:
    stream_id = uuid4()
    async with store.lightweight_session(tenant=ACME) as session:
        session.events.start_stream(stream_id, *BOSTON, aggregate=Consignment)
        session.for_tenant(GLOBEX).events.start_stream(stream_id, *LISBON, aggregate=Consignment)
        await session.save_changes()
    for tenant, data in ((ACME, BOSTON), (GLOBEX, LISBON)):
        async with store.query_session(tenant=tenant) as session:
            events = await session.events.fetch_stream(stream_id)
            assert [event.data for event in events] == list(data)
            assert [event.version for event in events] == list(range(1, len(data) + 1))
            state = await session.events.fetch_stream_state(stream_id)
            assert state is not None
            assert state.aggregate_type == "consignment"


@ports(SUITE, "appending_to_one_tenant_does_not_move_another_tenants_version")
async def test_appending(store: DocumentStore, shared: UUID) -> None:
    async with store.lightweight_session(tenant=ACME) as session:
        session.events.append(shared, Scanned(place="Pier"), Scanned(place="Ship"))
        await session.save_changes()
    async with store.query_session(tenant=GLOBEX) as session:
        state = await session.events.fetch_stream_state(shared)
        assert state is not None
        assert state.version == 1


@ports(
    SUITE,
    "query_events_filtered_by_tenant_id",
    "query_events_composes_the_tenant_filter_with_other_filters",
    "query_stream_states_scoped_to_a_tenant",
    "tenant_scoped_stream_states_carry_their_tenant",
    "every_tenants_streams_are_queryable_store_wide",
    "with_the_default_tenant_disabled_streams_are_still_queryable_store_wide",
)
async def test_queries(store: DocumentStore, shared: UUID) -> None:
    other = uuid4()
    await start(store, ACME, other, Booked(destination="Chicago"))
    async with store.query_session(tenant=ACME) as session:
        events = session.events.query_all_raw_events()
        assert {event.tenant_id for event in await events.to_list()} == {ACME}
        assert await events.count() == 4
        booked = await events.of_types(Booked).to_list()
        assert sorted(event.data.destination for event in booked) == ["Boston", "Chicago"]
        [lisbon] = await events.for_tenants(GLOBEX).to_list()
        assert (lisbon.tenant_id, lisbon.data) == (GLOBEX, LISBON[0])

        streams = session.events.query_stream_states()
        own = await streams.to_list()
        assert {(state.id, state.version, state.tenant_id) for state in own} == {(shared, 3, ACME), (other, 1, ACME)}
        [state] = await streams.for_tenants(GLOBEX).to_list()
        assert (state.id, state.version, state.tenant_id) == (shared, 1, GLOBEX)
        everything = await streams.for_all_tenants().where(fields(StreamState).version >= 1).to_list()
        assert sorted((state.tenant_id, state.version) for state in everything) == [(ACME, 1), (ACME, 3), (GLOBEX, 1)]
        assert await events.for_all_tenants().where(fields(Event).version == 1).count() == 3


@ports(SUITE, "with_the_default_tenant_disabled_every_read_route_is_reachable_through_a_tenant_scope")
async def test_there_is_no_default_tenant(store: DocumentStore) -> None:
    for tenant in (None, ""):
        with pytest.raises(ConfigurationError, match="needs a tenant"):
            await store.lightweight_session(tenant=tenant).__aenter__()
        with pytest.raises(ConfigurationError, match="needs a tenant"):
            await store.query_session(tenant=tenant).__aenter__()


@ports(
    SUITE,
    "archiving_a_stream_in_one_tenant_leaves_the_same_stream_id_live_in_another",
    "archiving_is_tenant_scoped_under_string_stream_identity",
)
@pytest.mark.parametrize("identity", StreamIdentity, ids=lambda identity: identity.name.lower())
async def test_archiving(marten_databases: MartenDatabases, identity: StreamIdentity) -> None:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED, stream_identity=identity)
    stream_id: StreamId = uuid4() if identity is StreamIdentity.GUID else f"consignment/{uuid4()}"
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        await start(store, ACME, stream_id, *BOSTON)
        await start(store, GLOBEX, stream_id, *LISBON)
        async with store.lightweight_session(tenant=ACME) as session:
            session.events.archive_stream(stream_id)
            await session.save_changes()
        async with store.lightweight_session(tenant=GLOBEX) as session:
            [event] = await session.events.fetch_stream(stream_id)
            assert (event.data, event.is_archived) == (LISBON[0], False)
            session.events.append(stream_id, Scanned(place="Porto"))
            await session.save_changes()
        found = {}
        for tenant in (ACME, GLOBEX):
            async with store.query_session(tenant=tenant) as session:
                state = await session.events.fetch_stream_state(stream_id)
                assert state is not None
                found[tenant] = (state.is_archived, state.version)
        assert found == {ACME: (True, 3), GLOBEX: (False, 2)}


@ports(SUITE, "inline_and_async_snapshots_of_a_shared_stream_id_stay_isolated_per_tenant")
async def test_snapshots(store: DocumentStore, shared: UUID) -> None:
    await store.projection_daemon().catch_up()
    for model in (Consignment, Ledger):
        assert await load(store, ACME, model, shared) == model(id=shared, destination="Boston", scans=2)
        assert await load(store, GLOBEX, model, shared) == model(id=shared, destination="Lisbon")


@ports(SUITE, "async_rebuild_across_many_tenants_produces_one_document_per_tenant_stream")
async def test_rebuilding_for_many_tenants(store: DocumentStore) -> None:
    stream_id = uuid4()
    tenants = [f"tenant{number:04}" for number in range(200)]
    async with store.lightweight_session(tenant=tenants[0]) as session:
        for tenant in tenants:
            events = session.for_tenant(tenant).events
            events.start_stream(stream_id, Booked(destination=tenant), Scanned(place="Depot"))
        await session.save_changes()
    daemon = store.projection_daemon()
    await daemon.catch_up()
    await daemon.rebuild(Ledger)
    async with store.query_session(tenant=ACME) as session:
        ledgers = await session.query(Ledger).for_all_tenants().to_list()
    assert sorted(ledger.destination for ledger in ledgers) == tenants
    assert {(ledger.id, ledger.scans) for ledger in ledgers} == {(stream_id, 1)}
    assert await load(store, tenants[7], Ledger, stream_id) == Ledger(id=stream_id, destination=tenants[7], scans=1)


@ports(
    SUITE,
    "an_inline_multi_stream_projection_writes_each_tenants_document_into_that_tenant",
    "a_rebuilt_multi_stream_projection_puts_each_document_back_into_its_tenant",
)
async def test_documents_of_many_streams(store: DocumentStore) -> None:
    store.projections.add(DepartmentProjection(), ProjectionLifecycle.INLINE)
    for tenant, name in ((ACME, "Ada"), (ACME, "Grace"), (GLOBEX, "Edsger")):
        await start(store, tenant, uuid4(), Hired(department="eng", name=name))

    async def check() -> None:
        assert await load(store, ACME, Department, "eng") == Department(id="eng", names=["Ada", "Grace"])
        assert await load(store, GLOBEX, Department, "eng") == Department(id="eng", names=["Edsger"])

    await check()
    await store.projection_daemon().rebuild(Department)
    await check()
