"""Tenants that share the databases of a pool, each with partitions of its own."""

import asyncio
from datetime import timedelta
from typing import override
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentSession,
    DocumentStore,
    EventProjection,
    EventSlice,
    ExplicitAssignment,
    ManagedTenantPartitions,
    MultiDatabaseStore,
    MultiStreamProjection,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    StreamTypeMissingError,
    TenancyStyle,
    Updated,
    applies,
    projects,
)
from tests.database import MartenDatabases
from tests.integration.test_database_pool import QUICK, SHARDS, Added, Note, Pool, Sum, write

TESTS = "TenantPartitionedEventsTests"
STATE = f"{TESTS}.Bug_4863_4855_per_database_partition_state"
SWEEP = f"{TESTS}.Bug_4944_database_driven_partition_sweep"
REPAIR = f"{TESTS}.sharded_partitioning_regressions"
PROGRESS = f"{TESTS}.sharded_daemon_per_shard_progression"
CATCH_UP = f"{TESTS}.Bug_4679_sharded_catch_up_23505"
HOMES = {"ta": "shard_01", "tb": "shard_01", "tc": "shard_01", "td": "shard_02", "te": "shard_03"}


class Memo(BaseModel):
    id: str
    text: str = ""


class Total(BaseModel):
    id: UUID
    events: int = 0

    @applies
    def added(self, _: Added) -> None:
        self.events += 1


@pytest.fixture
def pool(marten_databases: MartenDatabases) -> Pool:
    return Pool(marten_databases)


def shared_store(pool: Pool) -> MultiDatabaseStore:
    return pool.store(ExplicitAssignment())


def tool_for(pool: Pool) -> MultiDatabaseStore:
    """A program that adds tenants, but knows no document types."""
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=ManagedTenantPartitions(schema="tenants"),
        partition_events_by_tenant=True,
    )
    return MultiDatabaseStore(pool.tenancy(ExplicitAssignment()), options)


def progress(pool: Pool, shard: str) -> dict[str, int]:
    with psycopg.connect(pool.shards[shard]) as connection:
        return dict(connection.execute("select name, last_seq_id from mt_event_progression").fetchall())


@pytest.mark.baseline(
    f"{CATCH_UP}.force_catch_up_with_multiple_tenants_on_one_shard",
    f"{CATCH_UP}.composite_force_catch_up_with_multiple_tenants_on_one_shard",
    f"{PROGRESS}.daemon_catches_up_tenants_on_separate_shards_independently",
    f"{PROGRESS}.progression_row_for_each_tenant_lives_on_its_own_shard",
)
@pytest.mark.parametrize("together", [False, True], ids=["alone", "composite"])
async def test_catching_up(pool: Pool, *, together: bool) -> None:
    """Each tenant has progress of its own, in the database where it lives."""
    store = shared_store(pool)
    name = "Total"
    if together:
        store.projections.composite("Both").snapshot(Total)
        name = "Both"
    else:
        store.projections.snapshot(Total, SnapshotLifecycle.ASYNC)
    streams = {tenant: uuid4() for tenant in HOMES}
    async with store:
        for number, (tenant, home) in enumerate(HOMES.items(), start=1):
            await store.add_tenant(tenant, home)
            for _ in range(number):
                await write(store, tenant, streams[tenant])
        await store.projection_daemon().catch_up()
        for number, tenant in enumerate(HOMES, start=1):
            async with store.query_session(tenant=tenant) as session:
                assert await session.query(Total).to_list() == [Total(id=streams[tenant], events=number)]
                assert await session.query(Sum).to_list() == [Sum(id=streams[tenant], total=number)]
    for shard in SHARDS:
        found = {key: value for key, value in progress(pool, shard).items() if key.startswith(f"{name}:")}
        heights = {tenant: number for number, tenant in enumerate(HOMES, start=1) if HOMES[tenant] == shard}
        assert found == {f"{name}:All:{tenant}": number for tenant, number in heights.items()}


@pytest.mark.baseline(
    f"{TESTS}.Bug_4706_sharded_partitioned_doc_rebuild.reapply_over_existing_tenant_data_is_idempotent",
    f"{TESTS}.Bug_4713_sharded_reapply_same_store.reapply_on_same_store_after_provisioning_is_idempotent",
    f"{TESTS}.Bug_4753_sharded_partitioned_event_rebuild.reapply_over_existing_tenant_partitioned_events_is_idempotent",
)
async def test_applying_the_schema_again(pool: Pool) -> None:
    tenants, streams = {"ta": "shard_01", "tb": "shard_02", "tc": "shard_03"}, dict[str, UUID]()

    def layout() -> dict[str, set[str]]:
        return {shard: pool.names(shard) | pool.names(shard, "sequences") for shard in SHARDS}

    async def check(store: MultiDatabaseStore) -> None:
        for tenant, stream in streams.items():
            async with store.query_session(tenant=tenant) as session:
                assert await session.load(Note, "same") == Note(id="same", text=tenant)
                assert len(await session.events.fetch_stream(stream)) == 1

    async with shared_store(pool) as store:
        await store.apply_all_configured_changes_to_databases()
        for tenant, home in tenants.items():
            await store.add_tenant(tenant, home)
            await write(store, tenant, streams.setdefault(tenant, uuid4()))
        before = layout()
        assert "mt_events_ta" in before["shard_01"]
        await store.apply_all_configured_changes_to_databases()
        assert layout() == before
        await check(store)
    async with shared_store(pool) as store:
        await store.apply_all_configured_changes_to_databases()
        assert layout() == before
        await check(store)


@pytest.mark.baseline(
    f"{STATE}.a_shard_database_only_materializes_partitions_for_its_own_tenants",
    f"{STATE}.full_apply_on_a_fresh_shard_does_not_create_partitions_for_foreign_tenants",
)
async def test_databases_know_only_their_tenants(pool: Pool) -> None:
    def partitions(shard: str) -> list[set[str]]:
        tables = ("mt_streams", "mt_events", "mt_doc_note")
        found = [{name.removeprefix(f"{table}_") for name in pool.names(shard, like=f"{table}_%")} for table in tables]
        sequences = pool.names(shard, "sequences", "mt\\_events\\_sequence\\_%")
        return [*found, {name.removeprefix("mt_events_sequence_") for name in sequences}]

    async with shared_store(pool) as store:
        for tenant in ("a1", "a2"):
            await store.add_tenant(tenant, "shard_01")
            await write(store, tenant, uuid4())
        await store.apply_all_configured_changes_to_databases()
        assert partitions("shard_01") == [{"a1", "a2"}] * 4
        assert partitions("shard_02") == [set()] * 4
        await store.add_tenant("b1", "shard_02")
        await write(store, "b1", uuid4())
        await store.apply_all_configured_changes_to_databases()
        assert partitions("shard_02") == [{"b1"}] * 4
        assert partitions("shard_01") == [{"a1", "a2"}] * 4
        for tenant in ("a1", "b1"):
            await write(store, tenant, uuid4())


@pytest.mark.baseline(
    f"{STATE}.lazily_created_doc_table_on_a_fresh_node_hydrates_partitions_from_the_shards_own_registry"
)
async def test_a_new_type_for_old_tenants(pool: Pool) -> None:
    async with shared_store(pool) as store:
        for tenant in ("one", "two"):
            await store.add_tenant(tenant, "shard_01")
        await write(store, "one", uuid4())
    newer = shared_store(pool)
    newer.documents.register(Memo)
    async with newer, newer.lightweight_session(tenant="one") as session:
        session.store(Memo(id="new"))
        await session.save_changes()
    assert pool.names("shard_01", like="mt_doc_memo%") == {"mt_doc_memo_one", "mt_doc_memo_two"}


@pytest.mark.baseline(
    f"{SWEEP}.tool_store_with_no_document_types_still_provisions_every_partitioned_table",
    f"{SWEEP}.partially_registered_store_still_provisions_the_types_it_does_not_know",
    f"{SWEEP}.never_touches_partitioned_tables_outside_the_stores_schemas_or_shape",
)
@pytest.mark.parametrize("known", [False, True], ids=["nothing", "something"])
async def test_a_program_that_only_adds_tenants(pool: Pool, *, known: bool) -> None:
    for conninfo in pool.shards.values():
        with psycopg.connect(conninfo) as connection:
            connection.execute("create schema others")
            connection.execute("create table others.ledger (tenant_id varchar not null) partition by list (tenant_id)")
            connection.execute("create table public.goods (category varchar not null) partition by list (category)")
    application = shared_store(pool)
    application.documents.register(Memo)
    async with application:
        await application.apply_all_configured_changes_to_databases()
        tool = tool_for(pool)
        if known:
            tool.documents.register(Memo)
        async with tool:
            await tool.add_tenant("acme", "shard_02")
        names = pool.names("shard_02", like="%_acme")
        assert {"mt_doc_memo_acme", "mt_doc_note_acme", "mt_events_acme", "mt_streams_acme"} <= names
        assert not {name for name in pool.names("shard_02") if name.startswith(("ledger", "goods"))}
        await write(application, "acme", uuid4())
        async with application.lightweight_session(tenant="acme") as session:
            session.store(Memo(id="one"))
            await session.save_changes()
            assert await session.query(Memo).count() == 1


DAMAGE = {
    "nothing": "select 1",
    "document partition dropped": "drop table mt_doc_note_acme",
    "events partition detached": "alter table mt_events detach partition mt_events_acme",
    "event sequence dropped": "drop sequence mt_events_sequence_acme",
    "both dropped": "drop table mt_doc_note_acme; drop sequence mt_events_sequence_acme",
}


@pytest.mark.baseline(
    f"{REPAIR}.auto_assign_overload_repairs_half_provisioned_tenant_in_new_process",
    f"{REPAIR}.lazy_tenant_resolution_repairs_on_first_sight",
    f"{REPAIR}.sync_tenant_resolution_repairs_only_what_is_missing",
)
@pytest.mark.parametrize("added", [False, True], ids=["used", "added"])
@pytest.mark.parametrize("damage", DAMAGE)
async def test_what_is_missing_is_made_again(pool: Pool, damage: str, *, added: bool) -> None:
    """The next process does that when it first meets the tenant."""

    def names() -> set[str]:
        return pool.names("shard_02", like="%acme") | pool.names("shard_02", "sequences", "%acme")

    def noted() -> object:
        with psycopg.connect(pool.shards["shard_02"]) as connection:
            query = "select xmin::text from tenants.mt_tenant_partitions where partition_value = 'acme'"
            return connection.execute(query).fetchone()

    stream = uuid4()
    async with shared_store(pool) as store:
        await store.apply_all_configured_changes_to_databases()
        await store.add_tenant("acme", "shard_02")
        await write(store, "acme", stream)
        before, note = names(), noted()
    with psycopg.connect(pool.shards["shard_02"]) as connection:
        connection.execute(DAMAGE[damage].encode())
    async with shared_store(pool) as store:
        if added:
            assert await store.add_tenant("acme") == "shard_02"
        else:
            await store.for_tenant("acme")
        assert names() == before
        assert noted() == note
        async with store.query_session(tenant="acme") as session:
            assert len(await session.events.fetch_stream(stream)) == 1
        await write(store, "acme", stream)


@pytest.mark.baseline(
    f"{TESTS}.sharded_one_database_per_shard.disabling_tenant_A_on_shared_shard_does_not_break_tenant_B_appends",
    f"{TESTS}.sharded_one_database_per_shard.two_tenants_on_the_same_shard_share_one_MartenDatabase_instance",
)
async def test_a_disabled_neighbour(pool: Pool) -> None:
    async with shared_store(pool) as store:
        for tenant in ("a", "b"):
            await store.add_tenant(tenant, "shard_02")
        first: DocumentStore = await store.for_tenant("a")
        assert await store.for_tenant("b") is first
        stream = uuid4()
        await write(store, "b", stream)
        await store.tenancy.disable("a")  # type: ignore[attr-defined]
        await write(store, "b", stream)
        async with store.query_session(tenant="b") as session:
            assert len(await session.events.fetch_stream(stream)) == 2


@pytest.mark.baseline(f"{REPAIR}.explicit_overload_repairs_even_when_tenant_is_cached")
@pytest.mark.parametrize("database", [None, "shard_02"])
async def test_repairing_a_tenant_that_is_known(pool: Pool, database: str | None) -> None:
    def lose() -> None:
        with psycopg.connect(pool.shards["shard_02"]) as connection:
            connection.execute("drop table mt_doc_note_acme")
            connection.execute("drop sequence mt_events_sequence_acme")

    def names() -> set[str]:
        return pool.names("shard_02", like="mt_doc_note%") | pool.names("shard_02", "sequences", "%acme")

    everything = {"mt_doc_note_acme", "mt_events_sequence_acme"}
    async with shared_store(pool) as store:
        await store.add_tenant("acme", "shard_02")
        lose()
        assert names() == set()
        await store.add_tenant("acme", database)
        assert names() == everything


@pytest.mark.baseline(
    f"{TESTS}.sharded_tenancy_per_tenant_events.starting_then_appending_a_stream_works_with_mandatory_stream_type",
    f"{TESTS}.sharded_tenancy_per_tenant_events.untyped_StartStream_still_throws_when_mandatory_stream_type_is_on",
)
async def test_streams_that_need_a_type(pool: Pool) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=ManagedTenantPartitions(schema="tenants"),
        partition_events_by_tenant=True,
        stream_identity=StreamIdentity.STRING,
        mandatory_stream_types=True,
    )

    class Named(BaseModel):
        id: str
        events: int = 0

        @applies
        def added(self, _: Added) -> None:
            self.events += 1

    async with MultiDatabaseStore(pool.tenancy(ExplicitAssignment()), options) as store:
        await store.add_tenant("india", "shard_02")
        async with store.lightweight_session(tenant="india") as session:
            for events in ([Added(amount=1)], [Added(amount=1), Added(amount=2)]):
                with pytest.raises(StreamTypeMissingError):
                    session.events.start_stream("a", *events)
            session.events.start_stream("a", Added(amount=1), aggregate=Named)
            await session.save_changes()
            assert len(await session.events.fetch_stream("a")) == 1
        with psycopg.connect(pool.shards["shard_02"]) as connection:
            assert connection.execute("select tenant_id, id, type from mt_streams").fetchall() == [
                ("india", "a", "named")
            ]
        async with store.lightweight_session(tenant="india") as session:
            session.events.append("a", Added(amount=2))
            await session.save_changes()
            assert len(await session.events.fetch_stream("a")) == 2


class Doubled(BaseModel):
    """Built from the documents of an earlier stage."""

    id: UUID
    total: int = 0


class Doubling(MultiStreamProjection[Doubled]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Updated[Total], lambda event: event.entity.id)

    @applies
    def updated(self, event: Updated[Total], doubled: Doubled) -> None:
        doubled.total = 2 * event.entity.events


@pytest.mark.baseline(
    f"{TESTS}.Bug_4751_composite_catchup_under_sharded.composite_reaches_non_stale_via_normal_daemon_catchup",
    f"{TESTS}.sharded_progress_reading_4797.progress_reading_with_null_tenant_spans_all_shard_databases",
)
async def test_two_stages_in_the_databases_of_a_pool(pool: Pool) -> None:
    store = shared_store(pool)
    composite = store.projections.composite("Both")
    composite.snapshot(Total)
    composite.add(Doubling(), stage=2)
    streams = {"ta": [uuid4() for _ in range(5)], "td": [uuid4() for _ in range(3)]}
    async with store:
        for tenant, own in streams.items():
            await store.add_tenant(tenant, HOMES[tenant])
            for stream in own:
                await write(store, tenant, stream)
        async with store.projection_daemon(QUICK):
            for tenant in streams:
                await (await store.for_tenant(tenant)).wait_for_non_stale_projection_data(timedelta(seconds=30))
        for tenant, own in streams.items():
            async with store.query_session(tenant=tenant) as session:
                assert {(each.id, each.total) for each in await session.query(Doubled).to_list()} == {
                    (stream, 2) for stream in own
                }
        found = {row.name: row.sequence for each in await store.databases() for row in await each.projection_progress()}
        assert {name: found[name] for name in found if name.startswith("Both:")} == {"Both:All:ta": 5, "Both:All:td": 3}
        assert (found["HighWaterMark:ta"], found["HighWaterMark:td"]) == (5, 3)
        own_database = await store.for_tenant("ta")
        assert not [row for row in await own_database.projection_progress() if row.tenant_id == "td"]
        assert await own_database.progress_of("NoSuchProjection", tenant="ta") is None


class Notice(BaseModel):
    id: UUID
    events: int


class Noticed(SingleStreamProjection[Total]):
    """Publishes messages, but not in a rebuild."""

    @applies
    def added(self, _: Added, total: Total) -> None:
        total.events += 1

    @override
    async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[Total], /) -> None:
        if changes.snapshot is not None:
            changes.publish_message(changes.snapshot)


class Notices(EventProjection):
    @projects
    async def noticed(self, event: Updated[Total]) -> Notice:
        return Notice(id=event.entity.id, events=event.entity.events)


@pytest.mark.baseline(
    f"{TESTS}.composite_side_effects_rebuild_under_sharded_partitioning"
    ".optimized_composite_rebuild_with_side_effect_publishing_completes"
)
async def test_rebuilds_two_stages_with_side_effects(pool: Pool) -> None:
    store = shared_store(pool)
    composite = store.projections.composite("Both")
    composite.add(Noticed())
    composite.add(Notices(), stage=2)
    async with store:
        for tenant, home in HOMES.items():
            await store.add_tenant(tenant, home)
            for _ in range(5):
                await write(store, tenant, uuid4())
        async with asyncio.timeout(45):
            await (await store.for_tenant("ta")).projection_daemon(QUICK).rebuild("Both")
        for tenant, home in HOMES.items():
            expected = 5 if home == HOMES["ta"] else 0  # Only the database of this tenant was rebuilt.
            async with store.query_session(tenant=tenant) as session:
                assert await session.query(Total).count() == expected
                assert await session.query(Notice).count() == expected
