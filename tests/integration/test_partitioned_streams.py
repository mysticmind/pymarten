"""Everyday work with events in a partition for each tenant: none of it may reach the events of another tenant."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

import pytest

from pymarten import (
    ArchivedStreamError,
    ConcurrencyError,
    DocumentStore,
    Event,
    NewEvent,
    SnapshotLifecycle,
    StreamAlreadyExistsError,
    StreamIdentity,
    fields,
)
from tests.database import MartenDatabases
from tests.integration.test_events_by_tenant import (
    QUICK,
    SOON,
    Counter,
    Database,
    NamedCounter,
    Raised,
    append,
    baseline,
    total,
)

type Id = UUID | str

e, raised = fields(Event), fields(Raised)


class Layout:
    """A store whose streams have ids of one kind, with the tenants `acme` and `beta`."""

    def __init__(self, database: Database, identity: StreamIdentity) -> None:
        self.database = database
        self.by_text = identity is StreamIdentity.STRING
        self.model: type[Counter] = NamedCounter if self.by_text else Counter
        self.store: DocumentStore = database.store(stream_identity=identity)
        self.store.projections.snapshot(self.model, SnapshotLifecycle.INLINE)

    def new_id(self) -> Id:
        return f"counter/{uuid4()}" if self.by_text else uuid4()


@pytest.fixture(params=StreamIdentity)
async def layout(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[Layout]:
    layout = Layout(Database(marten_databases.empty()), request.param)
    async with layout.store:
        await layout.store.storage.add_tenants(["acme", "beta"])
        yield layout


def both(name: str, *names: str) -> pytest.MarkDecorator:
    """Tests that .NET has for each kind of id."""
    return pytest.mark.baseline(
        *(f"TenantPartitionedEventsTests.{name}_{kind}.{each}" for each in names for kind in ("guid", "string"))
    )


@both(
    "read_query_aggregation",
    "AggregateStreamAsync_live_is_built_only_from_the_tenants_events",
    "AggregateStreamAsync_live_returns_null_for_unknown_stream",
    "FetchLatest_returns_owning_tenants_aggregate_and_null_for_cross_tenant",
    "FetchStreamAsync_version_bound_respected_under_partitioning",
    "LoadAsync_scopes_by_tenant",
    "QueryAllRawEvents_returns_only_the_querying_tenants_events_in_append_order",
    "QueryRawEventDataOnly_filters_by_type_and_tenant",
)
@baseline(
    "read_query_aggregation_string",
    "FetchStreamAsync_for_other_tenants_stream_returns_empty",
    "FetchStreamAsync_returns_only_the_queried_tenants_events_in_version_order",
    "FetchStreamStateAsync_isolates_per_tenant_and_pins_version_not_sequence",
    "IEvent_Sequence_overlaps_across_tenants_but_Version_is_per_stream_independent",
)
@baseline(
    "read_query_deferred_items",
    "AggregateStreamToLastKnownAsync_returns_last_buildable_snapshot_for_owning_tenant",
    "QueryEventsAsync_pages_only_within_the_querying_tenant",
)
@baseline(
    "inline_single_stream_projection_per_tenant",
    "inline_projection_materializes_only_in_owning_tenants_session_view",
    "inline_snapshot_accumulates_across_multiple_save_changes_per_tenant",
    "two_tenants_driving_same_stream_id_each_get_their_own_snapshot",
)
@baseline("Bug_6317_inline_snapshot_upsert_prunes_mt_streams", "each_tenant_snapshot_takes_its_own_streams_version")
@baseline("same_projection_lifecycle_equivalence", "Inline_and_Live_projections_yield_identical_per_tenant_aggregate")
async def test_reads(layout: Layout) -> None:
    store, model = layout.store, layout.model
    shared, own = layout.new_id(), layout.new_id()
    await append(store, "beta", 100, stream=layout.new_id())
    await append(store, "acme", 1, 2, stream=shared)
    await append(store, "beta", 10, 20, 30, stream=shared)
    await append(store, "acme", 3, stream=shared)
    await append(store, "acme", 7, stream=own)
    expected: dict[str, tuple[list[int], list[int]]] = {
        "acme": ([1, 2, 3], [1, 2, 3]),
        "beta": ([10, 20, 30], [2, 3, 4]),
    }
    for tenant, (amounts, sequences) in expected.items():
        async with store.query_session(tenant=tenant) as session:
            events = await session.events.fetch_stream(shared)
            assert [event.data for event in events] == [Raised(by=amount) for amount in amounts]
            assert [event.version for event in events] == [1, 2, 3]
            assert [event.sequence for event in events] == sequences
            assert len(await session.events.fetch_stream(shared, version=2)) == 2
            state = await session.events.fetch_stream_state(shared)
            assert state is not None
            assert (state.version, state.tenant_id) == (3, tenant)
            for found in (
                await session.events.aggregate_stream(model, shared),
                await session.events.aggregate_stream_to_last_known(model, shared),
                await session.events.fetch_latest(model, shared),
                await session.load(model, shared),
            ):
                assert found is not None
                assert found.total == sum(amounts)
            assert await session.events.aggregate_stream(model, layout.new_id()) is None
            every = await session.events.query_all_raw_events().order_by(e.sequence).to_list()
            assert {event.tenant_id for event in every} == {tenant}
            assert [event.sequence for event in every] == [1, 2, 3, 4]
            page = await session.events.query_all_raw_events().order_by(e.sequence).to_page(2, 3)
            assert ([event.sequence for event in page.items], page.total) == ([4], 4)
            small = session.events.query_raw_event_data_only(Raised).where(raised.by < 10)
            assert await small.count() == (4 if tenant == "acme" else 0)
    async with store.query_session(tenant="beta") as session:
        assert await session.events.fetch_stream(own) == []
        assert await session.events.fetch_stream_state(own) is None
        assert await session.events.fetch_latest(model, own) is None
        assert await session.load(model, own) is None


@both("start_and_append_basics", "StartStream_duplicate_id_within_tenant_collides")
@baseline(
    "start_and_append_basics_string",
    "Append_to_archived_stream_throws_ArchivedStreamException",
    "StartStream_plain_assigns_contiguous_versions_and_per_tenant_seq_ids",
    "StartStream_two_tenants_get_independent_sequences_each_starting_at_1",
    "multiple_streams_in_one_SaveChanges_each_land_in_the_tenants_partition",
)
@baseline(
    "enable_unique_index_on_event_id_under_partitioning",
    "same_event_id_in_two_tenants_does_NOT_violate_unique_index_under_partitioning",
)
async def test_appends(layout: Layout) -> None:
    store, database = layout.store, layout.database
    one, two, event_id = layout.new_id(), layout.new_id(), uuid4()
    for tenant in ("acme", "beta"):
        async with store.lightweight_session(tenant=tenant) as session:
            session.events.start_stream(one, NewEvent(Raised(by=1), id=event_id), Raised(by=2))
            session.events.start_stream(two, Raised(by=3))
            await session.save_changes()
            events = await session.events.query_all_raw_events().order_by(e.sequence).to_list()
            assert [(each.stream_id, each.version, each.sequence) for each in events] == [
                (one, 1, 1),
                (one, 2, 2),
                (two, 1, 3),
            ]
            session.events.start_stream(one, Raised(by=4))
            with pytest.raises(StreamAlreadyExistsError):
                await session.save_changes()
    tables = database.execute("select distinct tableoid::regclass::text, tenant_id from mt_events order by 2")
    assert len(tables) == len({table for table, _ in tables}) == 2
    async with store.lightweight_session(tenant="acme") as session:
        session.events.archive_stream(two)
        await session.save_changes()
    with pytest.raises(ArchivedStreamError):
        await append(store, "acme", 5, stream=two)
    await append(store, "beta", 5, stream=two)  # Only archived for the other tenant


@both(
    "Optimistic_concurrency_under_partitioned_events",
    "FetchForWriting_with_stale_expected_version_throws_concurrency_exception",
    "AppendExclusive_then_append_succeeds_and_releases_lock",
)
@baseline(
    "Optimistic_concurrency_under_partitioned_events_string",
    "FetchForWriting_on_brand_new_stream_then_append_succeeds",
    "FetchForWriting_then_append_succeeds_on_existing_stream",
)
@baseline("Optimistic_concurrency_under_partitioned_events_guid", "expected_version_check_is_tenant_isolated")
async def test_versions(layout: Layout) -> None:
    store, model, shared = layout.store, layout.model, layout.new_id()
    async with store.lightweight_session(tenant="acme") as session:
        fresh = await session.events.fetch_for_writing(model, shared)
        assert (fresh.aggregate, fresh.current_version) == (None, 0)
        fresh.append(Raised(by=1))
        await session.save_changes()
        again = await session.events.fetch_for_writing(model, shared)
        await append(store, "beta", 5, 5, stream=shared)  # Another stream with the same id
        again.append(Raised(by=2))
        await session.save_changes()
        stale = await session.events.fetch_for_writing(model, shared)
        await append(store, "acme", 3, stream=shared)
        stale.append(Raised(by=4))
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    async with store.lightweight_session(tenant="acme") as session:
        locked = await session.events.fetch_for_exclusive_writing(model, shared)
        await asyncio.wait_for(append(store, "beta", 5, stream=shared), 10)  # Not held up
        locked.append(Raised(by=6))
        await session.save_changes()
    await asyncio.wait_for(append(store, "acme", 1, stream=shared), 10)
    assert (await total(store, "acme", shared, model), await total(store, "beta", shared, model)) == (13, 15)


@baseline(
    "event_store_statistics_under_partitioning",
    "FetchEventStoreStatistics_EventCount_and_StreamCount_reflect_appends_across_all_partitions",
    "FetchHighestEventSequenceNumber_tracks_high_water_under_partitioning",
    "FetchMaxEventSequenceAsync_returns_the_correct_high_water_under_partitioning",
)
async def test_statistics(layout: Layout) -> None:
    await append(layout.store, "acme", 1, 2, 3, stream=layout.new_id())
    await append(layout.store, "beta", *[1] * 10, stream=layout.new_id())
    found = await layout.store.fetch_event_store_statistics()
    assert (found.event_count, found.stream_count, found.event_sequence_number) == (13, 2, 10)


@baseline(
    "delete_all_tenant_data_orphan_sequence_pin",
    "DeleteAllTenantDataAsync_drops_partitions_and_the_per_tenant_sequence",
    "DeleteAllTenantDataAsync_removes_per_tenant_progression_rows_and_preserves_store_global",
    "RemoveMartenManagedTenantsAsync_drops_partitions_and_the_per_tenant_sequence",
)
@pytest.mark.parametrize("removes", [False, True])
async def test_a_tenant_that_leaves(marten_databases: MartenDatabases, *, removes: bool) -> None:
    database = Database(marten_databases.empty())
    store = database.store()
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        kept = [await append(store, tenant, 1, 2) for tenant in ("acme", "beta")][1]
        await store.projection_daemon().catch_up()
        assert {name.rpartition(":")[2] for name in database.progress()} >= {"acme", "beta"}
        if removes:
            await store.storage.remove_tenants(["acme"])
        else:
            await store.clean.delete_all_tenant_data("acme")
        assert database.sequences().keys() == {"beta"}
        assert database.events() == [("beta", 1), ("beta", 2)]
        assert not [name for name in database.progress() if name.endswith(":acme")]
        assert [name for name in database.progress() if name.endswith(":beta")]
        assert await total(store, "beta", kept) == 3
        # It can come back, and starts anew.
        await store.storage.add_tenants(["acme"])
        again = await append(store, "acme", 5)
        await store.projection_daemon().catch_up()
        assert database.events()[0] == ("acme", 1)
        assert await total(store, "acme", again) == 5


@baseline(
    "Bug_4867_second_batch_projects_under_continuous_daemon",
    "second_batch_for_a_tenant_projects_after_the_first_mark_is_persisted",
    "second_batches_advance_independently_for_an_active_and_a_lagging_tenant",
)
@baseline("re_added_tenant_agent_started_before_its_first_append", "projects_every_event_of_the_new_sequence")
async def test_a_daemon_that_keeps_running(marten_databases: MartenDatabases) -> None:
    store = Database(marten_databases.empty()).store()
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        async with store.projection_daemon(QUICK) as daemon:
            await asyncio.sleep(0.3)
            assert not daemon.states
            await store.storage.add_tenants(["active", "slow"])
            active, slow = await append(store, "active", 1, 2), await append(store, "slow", 10)
            await store.wait_for_non_stale_projection_data(SOON)
            assert sorted(daemon.states) == ["Counter:All:active", "Counter:All:slow"]
            for amount in (3, 4):
                await append(store, "active", amount, stream=active)
                await store.wait_for_non_stale_projection_data(SOON)
            await append(store, "slow", 20, stream=slow)
            await store.wait_for_non_stale_projection_data(SOON)
            assert (await total(store, "active", active), await total(store, "slow", slow)) == (10, 30)


@baseline(
    "preserve_sequence_streaming_bulk_import", "rejects_events_that_are_not_strictly_ascending_and_commits_nothing"
)
@baseline(
    "streaming_bulk_import_on_a_partitioned_store",
    "preserves_cross_stream_order_ends_the_tenant_sequence_at_max_and_supports_live_appends",
)
async def test_imports(layout: Layout) -> None:
    store, database = layout.store, layout.database
    one, two = layout.new_id(), layout.new_id()
    async with store.lightweight_session(tenant="acme") as session:
        session.events.append(one, Raised(by=1))
        session.events.append(two, Raised(by=2))
        await session.save_changes()
        session.events.append(one, Raised(by=3))
        await session.save_changes()
        states = await session.events.query_stream_states().to_list()
        events = await session.events.query_all_raw_events().order_by(e.sequence).to_list()
    wrong = [events[0], replace(events[1], sequence=1), events[2]]
    with pytest.raises(ValueError, match="sequence"):
        await store.import_events(states, wrong, tenant="beta", keep_sequences=True)
    assert {tenant for tenant, _ in database.events()} == {"acme"}
    assert await store.import_events(states, events, tenant="beta") == 3
    await append(store, "beta", 4, stream=one)
    async with store.query_session(tenant="beta") as session:
        found: list[Event[Any]] = await session.events.query_all_raw_events().order_by(e.sequence).to_list()
        assert [(each.stream_id, each.data, each.sequence) for each in found] == [
            (one, Raised(by=1), 1),
            (two, Raised(by=2), 2),
            (one, Raised(by=3), 3),
            (one, Raised(by=4), 4),
        ]
