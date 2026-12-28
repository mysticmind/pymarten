"""Adding, removing and inspecting tenants whose events have a partition, and what the schema looks like then."""

import asyncio
from uuid import UUID, uuid4

import pytest
from pydantic import RootModel

from pymarten import (
    AutoCreate,
    DocumentSession,
    Event,
    EventSlice,
    ManagedTenantPartitions,
    NewEvent,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StreamTypeMissingError,
    TagQuery,
    TagStorage,
    applies,
    fields,
)
from tests.database import MartenDatabases
from tests.integration.test_events_by_tenant import (
    Badge,
    Code,
    Counter,
    Database,
    Named,
    Raised,
    Region,
    append,
    baseline,
    total,
)


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    return Database(marten_databases.empty())


@baseline(
    "schema_groundwork_for_partitioned_events",
    "events_table_has_tenant_list_partitioning_attached",
    "events_table_is_not_partitioned_by_tenant_when_flag_is_off",
    "event_progression_table_has_no_tenant_id_column_with_flag_on",
    "schema_creation_succeeds_with_flag_on_in_empty_database",
)
@baseline("event_progression_schema_layout", "event_progression_table_pk_stays_name_only_with_per_tenant_flag_on")
@baseline(
    "dead_letter_under_partitioning",
    "dead_letter_event_table_has_no_tenant_id_partition_declaration_under_partitioning",
)
@baseline(
    "projected_doc_tables_partitioning_invariant",
    "default_partitioning_does_NOT_partition_projection_doc_tables",
    "explicit_opt_in_DOES_partition_projection_doc_tables",
)
@baseline("inline_single_stream_projection_per_tenant", "projected_document_table_is_NOT_partitioned_by_default")
@pytest.mark.parametrize("by_tenant", [False, True])
@pytest.mark.parametrize("documents", [False, True])
async def test_which_tables_have_partitions(database: Database, *, by_tenant: bool, documents: bool) -> None:
    partitions = ManagedTenantPartitions() if documents else None
    store = database.store(partition_events_by_tenant=by_tenant, partition_tenants=partitions)
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        if by_tenant or documents:
            await store.storage.add_tenants(["acme"])
        await store.storage.assert_database_matches_configuration()
    keys = "select relname, pg_get_partkeydef(oid) from pg_class where relkind = 'p' and relnamespace = {}"
    found = dict(database.execute(keys.format("current_schema::regnamespace")))
    expected = {*(["mt_events", "mt_streams"] if by_tenant else []), *(["mt_doc_counter"] if documents else [])}
    assert found == dict.fromkeys(expected, "LIST (tenant_id)")
    columns = database.execute(
        "select a.attname, a.attnum = any(i.indkey) from pg_attribute a join pg_index i on i.indrelid = a.attrelid"
        " and i.indisprimary where a.attrelid = 'mt_event_progression'::regclass and attnum > 0"
    )
    assert [name for name, in_key in columns if in_key] == ["name"]
    assert "tenant_id" not in dict(columns)


@baseline(
    "ddl_generation_script_under_partitioning",
    "script_under_partitioning_does_NOT_include_explicit_mt_events_to_mt_streams_FK",
    "script_under_partitioning_emits_list_partition_declaration_on_mt_events_and_mt_streams",
    "script_under_partitioning_includes_MT002_raise_in_quick_append_function",
    "script_with_flag_off_INCLUDES_the_explicit_mt_events_to_mt_streams_FK",
)
@pytest.mark.parametrize("by_tenant", [False, True])
async def test_the_script(database: Database, *, by_tenant: bool) -> None:
    store = database.store(partition_events_by_tenant=by_tenant)
    store.events.register(Raised)
    async with store:
        script = " ".join((await store.storage.create_migration()).update_sql.lower().split())
    assert (script.count("partition by list (tenant_id)") == 2) == by_tenant
    assert ("using errcode = 'mt002'" in script) == by_tenant
    assert ("fkey_mt_events_stream_id" in script) != by_tenant


@baseline("autocreate_matrix_under_partitioning", "AutoCreate_None_works_after_a_primer_store_creates_the_schema")
@baseline(
    "Bug_4596_partition_race_and_MT002_rebuild",
    "concurrent_AddMartenManagedTenantsAsync_for_same_tenant_is_idempotent",
)
@baseline(
    "Bug_5044_natural_key_table_migration",
    "migration_is_detected_as_up_to_date_after_tenant_partitions_exist",
    "schema_reapplies_cleanly_after_tenant_partitions_exist",
)
@baseline(
    "schema_update_preserves_existing_per_tenant_sequences", "adding_a_missing_sequence_does_not_reset_existing_ones"
)
@baseline("admin_extras_under_partitioning", "PerTenantEventSequences_exactly_one_sequence_per_registered_tenant")
async def test_adding_tenants_again(database: Database) -> None:
    async with database.store() as first, database.store() as second:
        for store in (first, second):
            store.projections.snapshot(Badge, SnapshotLifecycle.INLINE)
        await asyncio.gather(*(store.storage.add_tenants(["acme", "beta"]) for store in (first, second) * 3))
        await append(first, "acme", 1, 2, 3)
        database.execute("drop sequence mt_events_sequence_beta")
        await second.storage.apply_all_configured_changes_to_database()
        await second.storage.add_tenants(["acme", "gamma"])
        assert database.sequences() == {"acme": 3, "beta": None, "gamma": None}
        await second.storage.assert_database_matches_configuration()
    async with database.store(auto_create=AutoCreate.NONE) as store:
        store.projections.snapshot(Badge, SnapshotLifecycle.INLINE)
        await append(store, "acme", 4)
        await append(store, "beta", 1)
        assert database.events() == [("acme", 1), ("acme", 2), ("acme", 3), ("acme", 4), ("beta", 1)]


@baseline(
    "admin_extras_under_partitioning",
    "AddMartenManagedTenantsAsync_with_Guids_uses_hyphenfree_N_format_for_sequence_suffix",
)
@baseline(
    "delete_all_tenant_data_orphan_sequence_pin",
    "RemoveMartenManagedTenantsAsync_cleans_up_a_guid_tenant_named_by_its_partition_suffix",
)
@baseline(
    "removing_a_tenant_with_natural_key_rows",
    "removing_a_guid_tenant_by_its_partition_suffix_takes_its_natural_key_rows",
    "DeleteAllTenantDataAsync_takes_the_tenants_natural_key_rows",
)
@baseline("removing_a_tenant_with_tagged_events", "removing_a_guid_tenant_by_its_partition_suffix_takes_its_tag_rows")
@baseline(
    "removing_a_tenant_clears_its_projection_floors", "a_guid_tenant_named_by_its_partition_suffix_loses_its_floors"
)
@baseline(
    "compacting_a_tagged_stream_under_partitioning",
    "compacting_one_tenants_tagged_stream_leaves_another_tenants_tag_rows_alone",
    "deleting_all_of_a_tenants_data_takes_its_tag_rows",
)
@pytest.mark.parametrize("deletes", [False, True])
async def test_removing_a_tenant_with_a_uuid(database: Database, *, deletes: bool) -> None:
    store, gone, kept, shared = database.store(), uuid4(), uuid4(), uuid4()
    store.events.register_tag(Region, "region")
    store.projections.snapshot(Badge, SnapshotLifecycle.INLINE)
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)

    async def fill(tenant: UUID) -> None:
        async with store.lightweight_session(tenant=str(tenant)) as session:
            tagged = [NewEvent(Raised(by=by), tags=[Region("north")]) for by in (1, 2)]
            session.events.start_stream(shared, Named(name="Ann"), *tagged)
            await session.save_changes()

    def owners(table: str) -> set[str]:
        return {tenant for (tenant,) in database.execute(f"select tenant_id from {table}")}  # noqa: S608

    async with store:
        await store.storage.add_tenants([gone, kept])
        assert database.sequences().keys() == {gone.hex, kept.hex}
        for tenant in (gone, kept):
            await fill(tenant)
            await store.set_projection_floor(Counter, 1, tenant=str(tenant))
        await store.projection_daemon().catch_up()
        tables = ["mt_natural_key_badge", "mt_event_tag_region", "mt_dcb_tag_version", "mt_events", "mt_streams"]
        assert all(owners(table) == {str(gone), str(kept)} for table in tables)
        async with store.lightweight_session(tenant=str(gone)) as session:
            await session.events.compact_stream(Counter, shared)
            await session.save_changes()
        async with store.query_session(tenant=str(kept)) as query:
            assert len(await query.events.query_by_tags(TagQuery(Region("north")))) == 2
        if deletes:
            await store.clean.delete_all_tenant_data(str(gone))
        else:
            await store.storage.remove_tenants([gone.hex])
        assert database.sequences().keys() == {kept.hex}
        assert all(owners(table) == {str(kept)} for table in tables)
        assert not [name for name in database.progress() if str(gone) in name]
        # What was known is gone, so the tenant can come back.
        await store.storage.add_tenants([gone])
        assert await store.fetch_projection_floor(Counter, tenant=str(gone)) is None
        assert await store.fetch_projection_floor(Counter, tenant=str(kept)) == 1
        await fill(gone)
        async with store.query_session(tenant=str(gone)) as query:
            badge = await query.events.fetch_latest(Badge, Code("Ann"))
            assert badge is not None
            assert badge.id == shared


@baseline(
    "admin_api_tenant_overloads",
    "all_projection_progress_filters_by_tenant_suffix_on_name_column",
    "get_projection_statuses_composes_tenant_bearing_shard_identities",
)
@baseline(
    "per_tenant_progression_keying",
    "per_tenant_delete_only_drops_that_tenants_row",
    "per_tenant_update_only_touches_that_tenants_row",
    "tenant_bearing_shard_names_produce_independent_progression_rows",
)
async def test_progress_of_each_tenant(database: Database) -> None:
    store = database.store()
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        await append(store, "acme", 1)
        await append(store, "beta", 1, 2)
        await store.projection_daemon().catch_up()
        name = {tenant: f"Counter:All:{tenant}" for tenant in ("acme", "beta")}
        assert {(row.tenant_id, row.name) for row in await store.projection_progress(tenant="acme")} >= {
            ("acme", name["acme"])
        }
        await append(store, "acme", 1, 1)
        await store.projection_daemon().catch_up()
        progress = database.progress()
        assert (progress[name["acme"]], progress[name["beta"]]) == (3, 2)
        assert await store.delete_projection_progress(name["acme"])
        assert database.progress().keys() == progress.keys() - {name["acme"]}


@baseline(
    "Bug_4611_mandatory_stream_type_under_partitioning",
    "StartStream_with_aggregate_type_followed_by_Append_works",
    "untyped_StartStream_still_throws_StreamTypeMissingException",
)
async def test_streams_that_need_a_type(database: Database) -> None:
    stream = uuid4()
    async with database.store(mandatory_stream_types=True) as store:
        await store.storage.add_tenants(["acme"])
        async with store.lightweight_session(tenant="acme") as session:
            session.events.start_stream(stream, Raised(by=1), aggregate=Counter)
            await session.save_changes()
            session.events.append(stream, Raised(by=2))
            await session.save_changes()
            assert await session.events.aggregate_stream(Counter, stream) == Counter(id=stream, total=3)
            with pytest.raises(StreamTypeMissingError):
                session.events.start_stream(uuid4(), Raised(by=1))


class Zone(RootModel[str], frozen=True):
    pass


@baseline(
    "Bug_5265_multiple_tags_under_partitioning",
    "start_stream_keeps_every_tag_of_one_type_when_partitioning_forces_the_bulk_function",
)
@baseline("Bug_5268_concurrent_tag_index_under_partitioning", "the_flag_is_harmless_without_hstore_mode")
async def test_several_tags_of_one_type(database: Database) -> None:
    store, stream = database.store(tag_storage=TagStorage.TABLES), uuid4()
    store.events.register_tag(Zone, "zone")
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        for tenant in ("acme", "beta"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(stream, NewEvent(Raised(by=1), tags=[Zone("a"), Zone("b"), Zone("c")]))
                await session.save_changes()
                for zone in "abc":
                    [event] = await session.events.query_by_tags(TagQuery(Zone(zone)))
                    assert event.tenant_id == tenant


class Reacting(SingleStreamProjection[Counter]):
    """Starts another stream when it sees a certain event."""

    @applies
    def on_raised(self, event: Raised, counter: Counter) -> None:
        counter.total += event.by

    async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Counter], /) -> None:
        if any(isinstance(event.data, Raised) and event.data.by == 1 for event in changes.events):
            changes.append_event(Raised(by=50), stream_id=uuid4())


@baseline(
    "projection_side_effects_per_tenant", "an_event_appended_to_the_started_stream_draws_from_the_tenants_own_sequence"
)
async def test_events_of_a_projection(database: Database) -> None:
    store, e = database.store(), fields(Event)
    store.projections.add(Reacting(), ProjectionLifecycle.ASYNC)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        await append(store, "beta", *[2] * 7)
        own = await append(store, "acme", 1)
        await store.projection_daemon().catch_up()
        async with store.query_session(tenant="acme") as session:
            events = await session.events.query_all_raw_events().order_by(e.sequence).to_list()
            assert [(event.data, event.sequence, event.tenant_id) for event in events] == [
                (Raised(by=1), 1, "acme"),
                (Raised(by=50), 2, "acme"),
            ]
        assert database.sequences() == {"acme": 2, "beta": 7}
        assert await total(store, "acme", own) == 1
