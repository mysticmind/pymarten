"""Projections of events in a partition for each tenant see and write only what belongs to that tenant."""

import asyncio
from collections.abc import Sequence
from typing import Any, cast, override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel
from sqlalchemy import Column, Integer, MetaData, Table, Uuid

from pymarten import (
    ActionType,
    DocumentSession,
    DocumentStore,
    Event,
    EventGrouping,
    EventProjection,
    FlatTableProjection,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    QuerySession,
    SingleStreamProjection,
    SnapshotLifecycle,
    TagConcurrencyError,
    TagQuery,
    applies,
    fields,
    projects,
)
from tests.database import MartenDatabases
from tests.integration.test_events_by_tenant import (
    QUICK,
    SOON,
    Counter,
    Database,
    Raised,
    Region,
    append,
    baseline,
    total,
)

INLINE, ASYNC = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC
LIFECYCLES = pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])


class Closed(BaseModel):
    pass


class Linked(BaseModel):
    account: str


class Billed(BaseModel):
    account: str
    amount: int


class Customer(BaseModel):
    id: UUID
    account: str = ""

    @applies
    def on_linked(self, event: Linked) -> None:
        self.account = event.account


class Billing(BaseModel):
    id: UUID
    total: int = 0


class Note(BaseModel):
    id: UUID
    tenant: str
    by: int


class Deciding(SingleStreamProjection[Counter]):
    def __init__(self) -> None:
        super().__init__()
        self.tenants: list[tuple[str, set[str]]] = []

    @property
    def event_types(self) -> list[type]:
        return [Raised, Closed]

    @override
    async def determine_action_async(
        self, snapshot: Counter | None, identity: Any, session: QuerySession, events: Sequence[Event[Any]], /
    ) -> tuple[Counter | None, ActionType]:
        self.tenants.append((session.tenant_id, {event.tenant_id for event in events}))
        if any(isinstance(event.data, Closed) for event in events):
            return None, ActionType.DELETE
        amounts = [event.data.by for event in events if isinstance(event.data, Raised)]
        return Counter(id=identity, total=(snapshot.total if snapshot else 0) + sum(amounts)), ActionType.STORE


class Billings(MultiStreamProjection[Billing]):
    """Finds the customer of an account, which several tenants can have."""

    def __init__(self) -> None:
        super().__init__()
        self.custom_grouping(self.by_customer)

    async def by_customer(self, session: QuerySession, events: Sequence[Event[Any]], groups: EventGrouping) -> None:
        for event in events:
            if isinstance(event.data, Billed):
                account = event.data.account
                customer = await session.query(Customer).where(fields(Customer).account == account).one()
                groups.add_event(customer.id, event)

    @applies
    def on_billed(self, event: Billed, billing: Billing) -> None:
        billing.total += event.amount


class Notes(EventProjection):
    @projects
    async def on_raised(self, event: Event[Raised], session: DocumentSession) -> None:
        assert session.tenant_id == event.tenant_id
        session.store(Note(id=cast("UUID", event.stream_id), tenant=event.tenant_id, by=event.data.by))


class Sums(FlatTableProjection):
    table = Table("sums", MetaData(), Column("id", Uuid, primary_key=True), Column("by", Integer))

    def __init__(self) -> None:
        super().__init__()
        self.project(Raised).increment("by", lambda event: event.by)


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    return Database(marten_databases.empty())


async def save(store: DocumentStore, tenant: str, stream: UUID, *events: BaseModel) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *events)
        await session.save_changes()


@baseline(
    "determine_action_async_per_tenant",
    "determine_action_async_observes_writing_tenant_id_per_slice",
    "delete_via_determine_action_scoped_to_writing_tenant_only",
)
@LIFECYCLES
async def test_deciding_what_to_store(database: Database, lifecycle: ProjectionLifecycle) -> None:
    store, projection, shared = database.store(), Deciding(), uuid4()
    store.projections.add(projection, lifecycle)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        await append(store, "acme", 1, stream=shared)
        await append(store, "beta", 10, 20, stream=shared)
        await store.projection_daemon(QUICK).catch_up()
        assert (await total(store, "acme", shared), await total(store, "beta", shared)) == (1, 30)
        await save(store, "acme", shared, Closed())
        await store.projection_daemon(QUICK).catch_up()
        assert (await total(store, "acme", shared), await total(store, "beta", shared)) == (None, 30)
        assert all({tenant} == owners for tenant, owners in projection.tenants)


@baseline(
    "custom_aggregate_grouper_per_tenant",
    "grouper_lookup_resolves_only_to_same_tenant_link_docs",
    "tenant_A_billing_doc_invisible_from_tenant_B_session",
)
async def test_looking_up_documents_to_group_by(database: Database) -> None:
    store = database.store()
    store.projections.snapshot(Customer, SnapshotLifecycle.INLINE)
    store.projections.add(Billings(), ASYNC)
    customers = {"acme": uuid4(), "beta": uuid4()}
    async with store:
        await store.storage.add_tenants([*customers])
        for amount, (tenant, customer) in enumerate(customers.items(), start=1):
            await save(store, tenant, customer, Linked(account="PRO"))
            await save(store, tenant, uuid4(), Billed(account="PRO", amount=amount))
        await store.projection_daemon(QUICK).catch_up()
        for amount, (tenant, customer) in enumerate(customers.items(), start=1):
            async with store.query_session(tenant=tenant) as session:
                assert await session.query(Billing).to_list() == [Billing(id=customer, total=amount)]


@baseline(
    "event_projection_per_tenant",
    "event_projection_inline_materializes_only_in_owning_tenants_session_view",
    "event_projection_async_via_RebuildProjectionAsync_materializes_per_tenant",
)
@baseline(
    "raw_iprojection_per_tenant",
    "each_inline_call_sees_events_from_exactly_one_tenant",
    "raw_iprojection_writes_doc_to_correct_tenant_slot_per_batch",
)
@LIFECYCLES
async def test_event_projections(database: Database, lifecycle: ProjectionLifecycle) -> None:
    store, shared = database.store(), uuid4()
    store.projections.add(Notes(), lifecycle)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        async with store.lightweight_session(tenant="acme") as session:
            session.events.append(shared, Raised(by=1))
            session.for_tenant("beta").events.append(shared, Raised(by=2))
            await session.save_changes()
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        for step in range(2):
            for tenant, by in (("acme", 1), ("beta", 2)):
                async with store.query_session(tenant=tenant) as query:
                    assert await query.query(Note).to_list() == [Note(id=shared, tenant=tenant, by=by)], step
            await daemon.rebuild(Notes)


@baseline(
    "flat_table_projection_per_tenant",
    "ddl_applies_cleanly_under_partitioning",
    "per_tenant_inline_writes_land_in_flat_table_for_unique_pks",
    "cross_tenant_same_pk_silently_overwrites_pin_user_managed_isolation_required",
)
@LIFECYCLES
async def test_flat_tables_are_shared(database: Database, lifecycle: ProjectionLifecycle) -> None:
    """They have no tenant, so ids that tenants share lead to the same row, as in .NET."""
    store, shared = database.store(), uuid4()
    store.projections.add(Sums(), lifecycle)
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.add_tenants(["acme", "beta"])
        own = await append(store, "acme", 10, 5)
        await append(store, "acme", 1, stream=shared)
        await append(store, "beta", 2, stream=shared)
        await store.projection_daemon(QUICK).catch_up()
        assert dict(database.execute("select id, by from sums")) == {own: 15, shared: 3}
        await store.storage.assert_database_matches_configuration()


class Regional(BaseModel):
    id: Region
    total: int = 0

    @applies
    def on_raised(self, event: Raised) -> None:
        self.total += event.by


class Decision(BaseModel):
    total: int = 0

    @applies
    def on_raised(self, event: Raised) -> None:
        self.total += event.by


async def tag(store: DocumentStore, tenant: str, region: str, by: int) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(uuid4(), NewEvent(Raised(by=by), tags=[Region(region)]))
        await session.save_changes()


@baseline("tag_grouped_projection_under_partitioning", "each_tenant_builds_its_own_document_from_its_own_tags")
@LIFECYCLES
async def test_documents_for_tags(database: Database, lifecycle: ProjectionLifecycle) -> None:
    store = database.store()
    store.events.register_tag(Region, "region")
    store.projections.snapshot(Regional, SnapshotLifecycle[lifecycle.name], by_tag=Region)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        for tenant, region, by in (("acme", "north", 1), ("beta", "north", 10), ("acme", "north", 2), ("acme", "x", 5)):
            await tag(store, tenant, region, by)
        await store.projection_daemon(QUICK).catch_up()
        for tenant, expected in (("acme", {"north": 3, "x": 5}), ("beta", {"north": 10})):
            async with store.query_session(tenant=tenant) as session:
                assert {each.id.root: each.total for each in await session.query(Regional).to_list()} == expected


@baseline(
    "dcb_concurrency_replay_under_partitioning", "truly_concurrent_appends_sharing_a_tag_serialize_under_partitioning"
)
@baseline("dcb_diagnostics_under_partitioning", "a_tenant_lists_only_its_own_tag_values")
@baseline("dcb_tag_append_under_partitioning", "dcb_tag_append_succeeds_under_partitioning_per_tenant")
async def test_racing_for_a_tag(database: Database) -> None:
    store = database.store()
    store.events.register_tag(Region, "region")
    query, ready = TagQuery(Region("north")), asyncio.Barrier(6)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        await tag(store, "acme", "north", 1)

        async def race(tenant: str) -> bool:
            async with store.lightweight_session(tenant=tenant) as session:
                boundary = await session.events.fetch_for_writing_by_tags(Decision, query)
                await ready.wait()
                boundary.append(NewEvent(Raised(by=1), tags=[Region("north")]))
                try:
                    await session.save_changes()
                except TagConcurrencyError:
                    return False
                return True

        won = await asyncio.gather(*(race(tenant) for tenant in ["acme"] * 5 + ["beta"]))
        assert (sum(won[:5]), won[5]) == (1, True)  # The other tenant is in nobody's way.
        await tag(store, "beta", "south", 1)
        for tenant, expected in (("acme", [("north", 2)]), ("beta", [("north", 1), ("south", 1)])):
            page = await store.fetch_tag_values(Region, tenant=tenant)
            assert [(each.tag.root, each.event_count) for each in page.tags] == expected


@baseline(
    "per_tenant_rebuild_cancellation",
    "cancelling_a_per_tenant_rebuild_leaves_progression_consistent_and_the_cell_rebuildable",
)
async def test_a_rebuild_that_is_cancelled(database: Database) -> None:
    store, reached = database.store(), asyncio.Event()

    class Counting(EventProjection):
        waits = False

        @projects
        async def on_raised(self, event: Event[Raised], session: DocumentSession) -> None:
            if Counting.waits:
                reached.set()
                await asyncio.sleep(60)
            session.store(Note(id=event.id, tenant=event.tenant_id, by=event.data.by))

        @override
        def teardown_documents(self) -> list[type[BaseModel]]:
            return [Note]

    store.projections.add(Counting(), ASYNC)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        for tenant in ("acme", "beta"):
            await append(store, tenant, 1, 2, 3)
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()

        async def count(tenant: str) -> int:
            async with store.query_session(tenant=tenant) as session:
                return await session.query(Note).count()

        Counting.waits = True
        rebuild = asyncio.create_task(daemon.rebuild(Counting, tenant="acme"))
        await asyncio.wait_for(reached.wait(), SOON.total_seconds())
        rebuild.cancel()
        with pytest.raises(asyncio.CancelledError):
            await rebuild
        assert await count("beta") == 3
        Counting.waits = False
        await store.projection_daemon(QUICK).rebuild(Counting, tenant="acme")
        assert (await count("acme"), await count("beta")) == (3, 3)
