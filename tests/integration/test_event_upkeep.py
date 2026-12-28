"""What the event store keeps beside the events, and what skipped events and changed functions mean."""

import asyncio
import re
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    Event,
    NewEvent,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
)
from pymarten.errors import SchemaMismatchError
from pymarten.naming import shorten
from pymarten.options import TenantIdStyle
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests"
FLOORS = f"{EVENTS}.projection_floor_storage"
SKIPPED = f"{EVENTS}.marking_events_as_skipped_as_"
SKIPPING = f"{EVENTS}.fetch_for_writing_regressions"
BY_TENANT = f"{EVENTS}.marking_events_as_skipped_by_tenant"
NAMES = f"{EVENTS}.event_schema_regressions"
QUICK = f"{EVENTS}.quick_append_end_to_end"
TUPLES = f"{EVENTS}.quick_append_function_writes_one_stream_tuple_on_start"
CONCURRENT = f"{EVENTS}.event_append_concurrency_regressions"
TAGS = f"{EVENTS}.dcb_tag_storage_regressions"


class A(BaseModel):
    pass


class B(BaseModel):
    pass


class Counts(BaseModel):
    id: UUID
    a: int = 0
    b: int = 0

    @applies
    def first(self, _: A) -> None:
        self.a += 1

    @applies
    def second(self, _: B) -> None:
        self.b += 1


class NamedCounts(BaseModel):
    id: str
    a: int = 0
    b: int = 0

    @applies
    def first(self, _: A) -> None:
        self.a += 1

    @applies
    def second(self, _: B) -> None:
        self.b += 1


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"upkeep_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


def rows(conninfo: str, query: str, *values: object) -> list[tuple[Any, ...]]:
    with psycopg.connect(conninfo, autocommit=True) as connection:
        cursor = connection.execute(query.encode(), values or None)
        return cursor.fetchall() if cursor.description else []


async def append(
    store: DocumentStore, stream_id: UUID | str, *events: BaseModel | NewEvent[Any], tenant: str | None = None
) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


@pytest.mark.baseline(
    f"{FLOORS}.a_floor_outlives_every_data_reset_but_not_complete_removal",
    f"{FLOORS}.an_operator_clear_of_a_floor_that_was_never_set_is_a_no_op",
    f"{FLOORS}.the_floor_table_is_part_of_the_event_store_schema_and_does_not_drift",
)
async def test_a_floor_stays(conninfo: str) -> None:
    settings = options()
    async with DocumentStore(conninfo, settings) as store:
        store.projections.snapshot(Counts, SnapshotLifecycle.ASYNC)
        await store.set_projection_floor(Counts, None)
        assert await store.fetch_projection_floor(Counts) is None
        await store.set_projection_floor(Counts, 500)
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        await store.clean.delete_all_event_data()
        await store.clean.delete_all_documents()
        await store.reset_all_data()
        assert await store.fetch_projection_floor(Counts) == 500
        await store.clean.completely_remove_all()
    assert not rows(conninfo, "select 1 from pg_tables where schemaname = %s", settings.schema)


REBUILDING = f"{EVENTS}.daemon_and_rebuild_regressions"


@pytest.mark.baseline(
    f"{REBUILDING}.a_new_database_creates_both_columns_as_bigint",
    f"{REBUILDING}.a_new_database_creates_both_tables_with_their_keys",
    f"{REBUILDING}.a_nine_x_database_gains_both_tables_from_the_migration",
    f"{REBUILDING}.a_nine_x_database_is_detected_and_widened_by_the_migration",
    f"{REBUILDING}.complete_removal_drops_them",
    f"{REBUILDING}.the_tables_do_not_depend_on_configuration",
)
@pytest.mark.parametrize(
    "layout", [{}, {"stream_identity": StreamIdentity.STRING, "tenancy": TenancyStyle.CONJOINED}], ids=["ids", "names"]
)
async def test_tables_of_the_dotnet_daemon(conninfo: str, layout: dict[str, object]) -> None:
    """Python does not use them, but .NET expects them in a database that both share."""
    settings = options(**layout)
    store = DocumentStore(conninfo, settings)
    store.events.register(A)
    await store.storage.apply_all_configured_changes_to_database()
    columns = (
        "select column_name, data_type from information_schema.columns"
        " where table_schema = %s and table_name = %s order by ordinal_position"
    )
    keys = "select pg_get_constraintdef(oid) from pg_constraint where conrelid = %s::regclass and contype = 'p'"

    def check() -> None:
        plan, queue, progress = (
            dict(rows(conninfo, columns, settings.schema, table))
            for table in ("mt_rebuild_plan", "mt_rebuild_queue", "mt_event_progression")
        )
        assert [*plan] == [
            *("shard_name", "tenant_id", "ceiling", "total", "completed", "failed"),
            *("status", "started_at", "last_page_at"),
        ]
        assert [*queue][:5] == ["shard_name", "tenant_id", "ordinal", "stream_id", "status"]
        assert (plan["ceiling"], queue["ordinal"], queue["stream_id"]) == ("bigint", "bigint", "character varying")
        assert (progress["rebuild_threshold"], progress["assigned_node"]) == ("bigint", "bigint")
        found = [rows(conninfo, keys, f"{settings.schema}.{name}") for name in ("mt_rebuild_plan", "mt_rebuild_queue")]
        assert found == [
            [("PRIMARY KEY (shard_name, tenant_id)",)],
            [("PRIMARY KEY (shard_name, tenant_id, ordinal)",)],
        ]

    check()
    for change in (
        "drop table {0}.mt_rebuild_plan, {0}.mt_rebuild_queue",
        "alter table {0}.mt_event_progression alter rebuild_threshold type integer, alter assigned_node type integer",
    ):
        rows(conninfo, change.format(settings.schema))
        with pytest.raises(SchemaMismatchError):
            await store.storage.assert_database_matches_configuration()
        await store.storage.apply_all_configured_changes_to_database()
        check()
    await store.clean.completely_remove_all()
    assert not rows(conninfo, "select 1 from pg_tables where schemaname = %s", settings.schema)


@pytest.mark.baseline(f"{FLOORS}.tenant_ids_are_corrected_like_every_other_tenant_id")
async def test_a_floor_of_a_tenant(conninfo: str) -> None:
    settings = options(
        tenancy=TenancyStyle.CONJOINED,
        partition_events_by_tenant=True,
        tenant_id_style=TenantIdStyle.FORCE_LOWER_CASE,
    )
    async with DocumentStore(conninfo, settings) as store:
        store.projections.snapshot(Counts, SnapshotLifecycle.ASYNC)
        await store.storage.add_tenants("acme")
        await store.set_projection_floor(Counts, 42, tenant="ACME")
        assert await store.fetch_projection_floor(Counts, tenant="acme") == 42


@pytest.mark.baseline(
    *(
        f"{SKIPPED}{kind}_identified.{name}"
        for kind in ("Guid", "string")
        for name in (
            "applies_to_fetch_fetch_for_writing_as_live",
            "applies_to_fetch_latest_as_live",
            "has_the_is_skipped_column",
            "use_skip_for_realsies_and_live_aggregation",
        )
    ),
    f"{SKIPPING}.an_async_fetch_does_not_fold_a_skipped_event",
)
@pytest.mark.parametrize("identity", StreamIdentity)
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.ASYNC])
async def test_skipped_events(conninfo: str, identity: StreamIdentity, lifecycle: SnapshotLifecycle | None) -> None:
    model: type[Counts | NamedCounts] = Counts if identity is StreamIdentity.GUID else NamedCounts
    async with DocumentStore(conninfo, options(stream_identity=identity)) as store:
        if lifecycle:
            store.projections.snapshot(model, lifecycle)
        stream_id = uuid4() if identity is StreamIdentity.GUID else "one"
        await append(store, stream_id, A())
        if lifecycle:
            await store.projection_daemon().catch_up()
        await append(store, stream_id, B(), A())
        async with store.query_session() as query:
            [_, wrong, _] = await query.events.fetch_stream(stream_id)
        await store.mark_events_as_skipped([wrong.sequence])
        expected = model.model_validate({"id": stream_id, "a": 2})
        async with store.lightweight_session() as session:
            assert await session.events.aggregate_stream(model, stream_id) == expected
            assert await session.events.fetch_latest(model, stream_id) == expected
            stream = await session.events.fetch_for_writing(model, stream_id)
            assert (stream.aggregate, stream.current_version) == (expected, 3)


@pytest.mark.baseline(
    f"{BY_TENANT}.conjoined_tenancy_skips_only_the_named_tenants_events",
    f"{BY_TENANT}.conjoined_tenancy_without_partitioning_keeps_the_tenantless_overload",
)
@pytest.mark.parametrize("named", [False, True])
async def test_skipping_events_of_a_tenant(conninfo: str, *, named: bool) -> None:
    async with DocumentStore(conninfo, options(tenancy=TenancyStyle.CONJOINED)) as store:
        streams = {tenant: uuid4() for tenant in ("one", "two")}
        sequences = {}
        for tenant, stream_id in streams.items():
            await append(store, stream_id, A(), tenant=tenant)
            async with store.query_session(tenant=tenant) as query:
                [event] = await query.events.fetch_stream(stream_id)
                sequences[tenant] = event.sequence
        if named:
            await store.mark_events_as_skipped([*sequences.values()], tenant="one")
        else:
            await store.mark_events_as_skipped([sequences["one"]])
        left = {}
        for tenant, stream_id in streams.items():
            async with store.query_session(tenant=tenant) as query:
                left[tenant] = len(await query.events.fetch_stream(stream_id))
        assert left == {"one": 0, "two": 1}


@pytest.mark.baseline(
    f"{NAMES}.different_long_names_produce_different_short_names",
    f"{NAMES}.identifier_shortening_is_deterministic",
    f"{NAMES}.short_names_are_not_modified",
)
def test_names_that_fit() -> None:
    long = [f"fkey_mt_event_tag_{name}_seq_id_is_archived" for name in ("bootstrap_token_resource_name", "b" * 40)]
    short = [shorten(name) for name in long]
    assert short == [shorten(name) for name in long]
    assert len(set(short)) == 2
    assert max(map(len, short)) <= 63
    assert shorten("fk_mt_events_stream_id") == "fk_mt_events_stream_id"


@pytest.mark.baseline(
    f"{QUICK}.an_event_without_headers_stores_sql_null_rather_than_json_null",
    f"{QUICK}.append_with_metadata_using_function",
    f"{QUICK}_with_server_timestamps.append_with_metadata_using_function",
)
async def test_metadata_of_a_session(conninfo: str) -> None:
    async with DocumentStore(conninfo, options(event_metadata=True)) as store:
        plain, described = uuid4(), uuid4()
        await append(store, plain, A())
        async with store.lightweight_session() as session:
            session.metadata.correlation_id, session.metadata.causation_id = "lotr", "fellowship"
            session.metadata.headers["color"] = "blue"
            for events in ((A(), B()), (B(),)):
                session.events.append(described, *events)
                await session.save_changes()
            found = await session.events.fetch_stream(described)
            assert [event.version for event in found] == [1, 2, 3]
            for event in found:
                assert (event.correlation_id, event.causation_id) == ("lotr", "fellowship")
                assert event.headers == {"color": "blue"}
        nulls = f"select headers is null from {store.options.schema}.mt_events where stream_id = %s"  # noqa: S608
        assert rows(conninfo, nulls, plain) == [(True,)]


@pytest.mark.baseline(
    f"{TUPLES}.a_new_stream_writes_exactly_one_heap_tuple",
    f"{TUPLES}.an_append_with_no_events_leaves_the_existing_version_alone",
    f"{TUPLES}.appending_to_an_existing_stream_still_updates_the_version",
    f"{TUPLES}.fetch_for_writing_against_a_missing_stream_still_versions_from_one",
)
async def test_rows_of_streams(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        stream_id, other = uuid4(), uuid4()

        async def version(of: UUID) -> int:
            async with store.query_session() as query:
                state = await query.events.fetch_stream_state(of)
                assert state is not None
                return state.version

        async with store.lightweight_session() as session:
            session.events.start_stream(stream_id, A(), B())
            await session.save_changes()
        assert rows(conninfo, f"select ctid::text from {store.options.schema}.mt_streams") == [("(0,1)",)]  # noqa: S608
        assert await version(stream_id) == 2
        await append(store, stream_id)
        assert await version(stream_id) == 2
        await append(store, stream_id, A())
        assert await version(stream_id) == 3
        async with store.lightweight_session() as session:
            (await session.events.fetch_for_writing(Counts, other)).append(A(), B())
            await session.save_changes()
            assert [event.version for event in await session.events.fetch_stream(other)] == [1, 2]


@pytest.mark.baseline(
    f"{CONCURRENT}.an_existing_database_gets_the_function_that_locks_the_stream_row_first",
)
async def test_an_append_function_that_does_not_lock(conninfo: str) -> None:
    settings = options()
    store = DocumentStore(conninfo, settings)
    store.events.register(A)
    await store.storage.apply_all_configured_changes_to_database()
    definition = (
        "select pg_get_functiondef(p.oid) from pg_proc p join pg_namespace n on n.oid = pronamespace"
        " where nspname = %s and proname = 'mt_quick_append_events'"
    )
    [(current,)] = rows(conninfo, definition, settings.schema)
    older, count = re.subn(r"\s+for no key update", "", current, flags=re.IGNORECASE)
    assert count
    rows(conninfo, older)
    with pytest.raises(SchemaMismatchError):
        await store.storage.assert_database_matches_configuration()
    await store.storage.apply_all_configured_changes_to_database()
    assert rows(conninfo, definition, settings.schema) == [(current,)]


@pytest.mark.baseline(
    f"{CONCURRENT}.a_concurrent_single_event_append_waits_and_lands_after_the_first",
    f"{CONCURRENT}.a_concurrent_zero_event_append_cannot_lower_the_stream_version",
)
async def test_an_append_waits_for_another(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        stream_id = uuid4()
        await append(store, stream_id, A(), A(), A())
        async with await psycopg.AsyncConnection.connect(conninfo) as first:
            streams = f"{store.options.schema}.mt_streams"
            await first.execute(f"select 1 from {streams} where id = %s for update".encode(), [stream_id])  # noqa: S608
            one, none = asyncio.create_task(append(store, stream_id, B())), append(store, stream_id)
            await none  # Without events there is nothing to wait for.
            await asyncio.sleep(0.3)
            assert not one.done()
            await first.commit()
            await one
        async with store.query_session() as query:
            events = await query.events.fetch_stream(stream_id)
            assert [(event.version, event.data) for event in events] == [(1, A()), (2, A()), (3, A()), (4, B())]


class StudentId(RootModel[UUID], frozen=True):
    pass


class Student(BaseModel):
    id: StudentId
    events: int = 0

    @applies
    def counted(self, _: Event[A]) -> None:
        self.events += 1


@pytest.mark.baseline(
    f"{TAGS}.hstore_tags_are_written_by_the_append_itself",
    f"{TAGS}.surplus_tags_of_one_type_find_their_row_through_the_stream",
    f"{TAGS}.the_per_event_start_stream_route_finds_its_row_through_the_stream",
    f"{TAGS}.untagged_append_succeeds_with_a_tag_type_auto_discovered_from_a_projection",
    f"{TAGS}.untagged_append_succeeds_with_an_explicitly_registered_tag_type",
    f"{TAGS}.boundary_aggregate_builds_a_directly_constructed_single_stream_projection",
)
@pytest.mark.parametrize("storage", TagStorage)
@pytest.mark.parametrize("registered", [False, True])
async def test_some_events_with_tags(conninfo: str, storage: TagStorage, *, registered: bool) -> None:
    async with DocumentStore(conninfo, options(tag_storage=storage)) as store:
        if registered:
            store.events.register_tag(StudentId)
        else:
            store.projections.snapshot(Student, SnapshotLifecycle.INLINE)
        student, other, stream_id = StudentId(uuid4()), StudentId(uuid4()), uuid4()
        several = [student, other] if storage is TagStorage.TABLES else [student]
        await append(store, stream_id, NewEvent(A(), tags=[student]), A())
        await append(store, stream_id, A(), NewEvent(A(), tags=several))
        await append(store, uuid4(), A())
        async with store.query_session() as query:
            found = await query.events.query_by_tags(TagQuery(student))
            assert [(event.stream_id, event.version) for event in found] == [(stream_id, 1), (stream_id, 4)]
            assert len(await query.events.query_by_tags(TagQuery(other))) == len(several) - 1
