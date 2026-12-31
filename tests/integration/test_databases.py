"""Where the databases of tenants come from, and tenants that share one."""

import asyncio
import json
from dataclasses import replace
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pydantic import BaseModel

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    ConfigurationError,
    DaemonMode,
    DatabasePool,
    DatabaseTable,
    DisabledTenantError,
    Event,
    ExplicitAssignment,
    ManagedTenantPartitions,
    MultiDatabaseStore,
    ProjectionsBehindError,
    QuerySession,
    SingleServer,
    SnapshotLifecycle,
    StaticDatabases,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    TenantIdStyle,
    UnknownTenantError,
    WrongDatabaseError,
    applies,
    fields,
)
from pymarten.npgsql import to_npgsql
from tests.compliance.test_databases import QUICK, SOON
from tests.database import MartenDatabases

OPTIONS = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
TENANCY = "MultiTenancyTests"
TENANTLESS = f"{TENANCY}.single_server_refuses_tenantless_sessions"
LOOKUP = f"{TENANCY}.single_server_tenant_lookup_without_provisioning"
TABLE = f"{TENANCY}.using_master_table_multi_tenancy"
CONJOINED = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED)


class Note(BaseModel):
    id: str
    text: str = ""


class Written(BaseModel):
    text: str


class Diary(BaseModel):
    id: UUID
    texts: list[str] = []

    @applies
    def write(self, event: Written) -> None:
        self.texts.append(event.text)


async def write(store: MultiDatabaseStore, tenant: str, stream: UUID) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, Written(text=tenant))
        session.store(Note(id="same", text=tenant))
        await session.save_changes()


@pytest.mark.compliance(
    "MultiDatabaseTenancyCompliance.query_across_all_databases_reads_every_co_located_tenant_once",
    "MultiDatabaseTenancyCompliance.query_across_named_tenants_reads_only_those_tenants_in_only_their_databases",
    "MultiDatabaseTenancyCompliance.ordinary_sessions_still_read_only_their_own_tenant_after_a_query_across_databases",
    "MultiDatabaseTenancyCompliance.any_tenant_and_tenant_is_one_of_still_apply_inside_a_query_across_databases",
)
@pytest.mark.baseline("DaemonTests.multi_tenancy_by_database.run_projections_end_to_end")
async def test_tenants_that_share_a_database(marten_databases: MartenDatabases) -> None:
    shared, own = marten_databases.new(CONJOINED), marten_databases.new(CONJOINED)
    tenancy = StaticDatabases({"shared": (shared, ["a", "b"]), "own": (own, ["c"])})
    async with MultiDatabaseStore(tenancy, CONJOINED) as store:
        store.projections.snapshot(Diary, SnapshotLifecycle.ASYNC)
        stream = uuid4()
        for tenant in ("a", "b", "c"):
            await write(store, tenant, stream)
        await store.projection_daemon(QUICK).catch_up()
        assert await store.for_tenant("a") is await store.for_tenant("b")

        async def notes(session: QuerySession) -> list[str]:
            return [note.text for note in await session.query(Note).to_list()]

        async def events(session: QuerySession) -> list[Event[BaseModel]]:
            return await session.events.query_all_raw_events().to_list()

        async def by_sql(session: QuerySession) -> list[str]:
            return [note.text for note in await session.query_sql(Note)]

        for tenants, expected in ((None, ["a", "b", "c"]), (["b", "c"], ["b", "c"]), (["a"], ["a"])):
            assert sorted(await store.query_across_databases(notes, tenants=tenants)) == expected
            assert sorted(await store.query_across_databases(by_sql, tenants=tenants)) == expected
            found = await store.query_across_databases(events, tenants=tenants)
            assert sorted(event.tenant_id for event in found) == expected
        visited: list[str | None] = []

        async def everyones(session: QuerySession) -> list[str]:
            visited.append(session.database)
            return [note.text for note in await session.query(Note).for_all_tenants().to_list()]

        async def of_two(session: QuerySession) -> list[str]:
            return [note.text for note in await session.query(Note).for_tenants("b", "c").to_list()]

        assert sorted(await store.query_across_databases(everyones)) == ["a", "b", "c"]
        assert sorted(filter(None, visited)) == ["own", "shared"]
        assert sorted(await store.query_across_databases(of_two)) == ["b", "c"]
        visited.clear()
        await store.query_across_databases(everyones, tenants=["b"])
        assert visited == ["shared"]
        async with store.query_session(tenant="a") as session:
            assert await session.load(Diary, stream) == Diary(id=stream, texts=["a"])
            assert await notes(session.for_tenant("b")) == ["b"]
        async with store.query_session(tenant="c") as session:
            assert await session.load(Diary, stream) == Diary(id=stream, texts=["c"])


@pytest.mark.compliance(
    "MultiDatabaseTenancyCompliance.load_by_id_reads_every_tenant_inside_a_query_across_databases",
    "MultiDatabaseTenancyCompliance.event_reads_inside_a_query_across_databases_cover_every_tenant_and_keep_each_events_tenant",
)
async def test_what_a_session_for_several_tenants_can_load(marten_databases: MartenDatabases) -> None:
    async with MultiDatabaseStore(
        StaticDatabases({"x": (marten_databases.new(CONJOINED), ["a", "b", "c"])}), CONJOINED
    ) as store:
        store.projections.snapshot(Diary, SnapshotLifecycle.INLINE)
        both, own = uuid4(), uuid4()
        await write(store, "a", both)
        await write(store, "b", both)
        async with store.lightweight_session(tenant="b") as session:
            session.store(Note(id="own", text="b"))
            session.events.append(own, Written(text="b"))
            await session.save_changes()

        async def of_one(session: QuerySession) -> list[object]:
            text = await session.load_json(Note, "own")
            return [
                await session.load(Note, "own"),
                None if text is None else json.loads(text),
                [(event.data, event.tenant_id) for event in await session.events.fetch_stream(own)],
                await session.events.aggregate_stream(Diary, own),
                await session.check_exists(Note, "own"),
            ]

        note = Note(id="own", text="b")
        found = [note, {"Id": "own", "Text": "b"}, [(Written(text="b"), "b")], Diary(id=own, texts=["b"]), True]
        assert await store.query_across_databases(of_one) == found
        assert await store.query_across_databases(of_one, tenants=["c", "b"]) == found
        assert await store.query_across_databases(of_one, tenants=["a", "c"]) == [None, None, [], None, False]

        async def of_many(session: QuerySession) -> list[Note]:
            return await session.load_many(Note, ["same", "own"])

        assert sorted(note.text for note in await store.query_across_databases(of_many)) == ["a", "b", "b"]
        assert [note.text for note in await store.query_across_databases(of_many, tenants=["a"])] == ["a"]

        # What cannot be told apart is not mixed up.
        async def load(session: QuerySession) -> list[object]:
            return [await session.load(Note, "same")]

        async def load_json(session: QuerySession) -> list[object]:
            return [await session.load_json(Note, "same")]

        async def fetch(session: QuerySession) -> list[object]:
            return [event.data for event in await session.events.fetch_stream(both)]

        for ambiguous in (load, load_json, fetch):
            with pytest.raises(ConfigurationError, match="several tenants have a"):
                await store.query_across_databases(ambiguous)
            assert len(await store.query_across_databases(ambiguous, tenants=["a"])) == 1

        async def latest(session: QuerySession) -> list[object]:
            return [await session.events.fetch_latest(Diary, both)]

        async def state(session: QuerySession) -> list[object]:
            return [await session.events.fetch_stream_state(both)]

        async def metadata(session: QuerySession) -> list[object]:
            return [await session.metadata_for(note)]

        for query in (latest, state, metadata):
            with pytest.raises(ConfigurationError, match="for several tenants"):
                await store.query_across_databases(query)

        async def load_of_one(session: QuerySession) -> list[object]:
            return [await session.for_tenant("a").load(Note, "same")]

        assert await store.query_across_databases(load_of_one) == [Note(id="same", text="a")]


async def test_databases_are_created_when_needed(marten_databases: MartenDatabases) -> None:
    server = marten_databases.empty()
    prefix = f"made_{uuid4().hex[:8]}"
    first, second, small, other = (f"{prefix}_{name}" for name in ("one", "two", "small", "other"))
    tenancy = SingleServer(server, {small: ["x", "y"]}, tenants=[first])

    def existing() -> set[str]:
        with psycopg.connect(server) as connection:
            rows = connection.execute("select datname from pg_database where datname like %s", (f"{prefix}%",))
            return {name for (name,) in rows}

    try:
        async with MultiDatabaseStore(tenancy, OPTIONS) as store:
            assert await store.find_for_tenant("x") is None
            assert await store.find_for_tenant(second) is None
            assert await store.find_for_tenant("postgres") is None
            assert existing() == set()
            await asyncio.gather(*(write(store, second, uuid4()) for _ in range(3)))
            assert existing() == {second}
            assert (await store.for_tenant("x")).database == (await store.for_tenant("y")).database == small
            assert sorted(str(each.database) for each in await store.databases()) == sorted([first, second, small])
            assert existing() == {first, second, small}
        async with MultiDatabaseStore(SingleServer(server), OPTIONS) as store:
            assert await store.databases() == []
            async with store.query_session(tenant=second) as session:
                assert await session.load(Note, "same") == Note(id="same", text=second)
        # Two processes at the same time
        await asyncio.gather(*(SingleServer(server).provide(other) for _ in range(4)))
        assert other in existing()
    finally:
        with psycopg.connect(server, autocommit=True) as connection:
            for name in existing():
                connection.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(name)))


async def test_tenants_in_a_table(marten_databases: MartenDatabases) -> None:
    main, one, two = (marten_databases.new(OPTIONS) for _ in range(3))
    tenants = DatabaseTable(main, "tenants")
    async with MultiDatabaseStore(tenants, OPTIONS) as store:
        store.projections.snapshot(Diary, SnapshotLifecycle.ASYNC)
        with pytest.raises(UnknownTenantError, match="'a'"):
            await store.for_tenant("a")
        await tenants.add("a", one)
        await tenants.add("b", two)
        stream = uuid4()
        await write(store, "a", stream)
        assert [each.database for each in await store.databases()] == ["a", "b"]
        found = await tenants.find("a")
        assert found is not None
        assert conninfo_to_dict(found.conninfo) == conninfo_to_dict(one)

        await tenants.disable("a")
        assert await tenants.disabled() == ["a"]
        for attempt in (store.for_tenant, store.find_for_tenant):
            with pytest.raises(DisabledTenantError):
                await attempt("a")
        assert [each.database for each in await store.databases()] == ["b"]
        await tenants.add("a", one)
        assert await tenants.disabled() == ["a"]  # Another connection string does not enable a tenant.
        await tenants.enable("a")

        # The tenant moves, and sessions that are open keep their database.
        before = await store.for_tenant("a")
        async with store.query_session(tenant="a") as session:
            await tenants.add("a", two)
            async with store.query_session(tenant="a") as moved:
                assert await moved.load(Note, "same") is None
            assert await session.load(Note, "same") == Note(id="same", text="a")

        await tenants.remove("a")
        with pytest.raises(UnknownTenantError):
            await store.for_tenant("a")
        await tenants.remove_all()
        assert await store.databases() == []
    with pytest.raises(ConfigurationError, match="not open"):
        await before.projection_progress()


async def test_the_table_can_be_left_to_others(marten_databases: MartenDatabases) -> None:
    with pytest.raises(psycopg.errors.UndefinedTable):
        await DatabaseTable(marten_databases.new(OPTIONS), create=False).databases()


@pytest.mark.parametrize("mode", DaemonMode)
@pytest.mark.baseline(
    f"{TENANCY}.Bug_6348_hotcold_reenabled_tenant_projects_again.a_tenant_disabled_and_enabled_again_projects_again",
    "DaemonTests.dynamic_spin_up_of_dynamic_tenants.add_tenant_database_and_verify_the_daemon_projections_are_running",
)
async def test_daemons_follow_the_databases(
    marten_databases: MartenDatabases, caplog: pytest.LogCaptureFixture, mode: DaemonMode
) -> None:
    main, one, two = (marten_databases.new(OPTIONS) for _ in range(3))
    tenants = DatabaseTable(main)
    await tenants.add("a", one)
    await tenants.add("broken", make_conninfo(one, dbname="does_not_exist"))
    async with MultiDatabaseStore(tenants, OPTIONS) as store:
        store.projections.snapshot(Diary, SnapshotLifecycle.ASYNC)
        stream = uuid4()
        await write(store, "a", stream)
        async with store.projection_daemon(replace(QUICK, mode=mode), look_every=timedelta(milliseconds=50)) as daemon:
            assert daemon.daemons.keys() == {"a"}
            assert "Could not run the projections of database broken" in caplog.text
            await (await store.for_tenant("a")).wait_for_non_stale_projection_data(SOON)

            await tenants.add("b", two)
            await write(store, "b", stream)
            await (await store.for_tenant("b")).wait_for_non_stale_projection_data(SOON)
            async with store.query_session(tenant="b") as session:
                assert await session.load(Diary, stream) == Diary(id=stream, texts=["b"])

            disabled = await store.for_tenant("a")
            await tenants.disable("a")
            async with asyncio.timeout(SOON.total_seconds()):
                while "a" in daemon.daemons:  # noqa: ASYNC110
                    await asyncio.sleep(0.02)
            async with disabled.lightweight_session(tenant="a") as session:
                session.events.append(stream, Written(text="unseen"))
                await session.save_changes()
            with pytest.raises(ProjectionsBehindError):
                await disabled.wait_for_non_stale_projection_data(timedelta(milliseconds=300))
            await tenants.enable("a")
            await disabled.wait_for_non_stale_projection_data(SOON)

            await tenants.remove("b")
            await tenants.add("broken", two)
            async with asyncio.timeout(SOON.total_seconds()):
                while daemon.daemons.keys() != {"a", "broken"}:  # noqa: ASYNC110
                    await asyncio.sleep(0.02)
        assert daemon.daemons == {}


async def test_schemas_of_all_databases(marten_databases: MartenDatabases) -> None:
    databases = {name: (marten_databases.new(StoreOptions()), [name]) for name in ("a", "b")}
    async with MultiDatabaseStore(StaticDatabases(databases)) as store:
        store.documents.register(Note)
        done = await store.apply_all_configured_changes_to_databases()
        assert done.keys() == {"a", "b"}
        assert all("mt_doc_note" in migration.update_sql for migration in done.values())
        assert not any((await store.apply_all_configured_changes_to_databases()).values())
        await write_note(store, "b")


async def write_note(store: MultiDatabaseStore, tenant: str) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.store(Note(id="n"))
        await session.save_changes()


@pytest.mark.parametrize(
    ("style", "stored"), [(TenantIdStyle.FORCE_LOWER_CASE, "acme"), (TenantIdStyle.FORCE_UPPER_CASE, "ACME")]
)
async def test_the_case_of_tenant_ids(marten_databases: MartenDatabases, style: TenantIdStyle, stored: str) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED, tenant_id_style=style
    )
    databases = StaticDatabases({"one": (marten_databases.new(options), [stored])})
    async with MultiDatabaseStore(databases, options) as store:
        await write_note(store, "Acme")
        async with store.query_session(tenant="aCME") as session:
            assert session.tenant_id == stored
            assert await session.for_tenant("AcMe").load(Note, "n") == Note(id="n")
            assert await session.query(Note).for_tenants("acmE").count() == 1


async def test_what_is_refused(marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.empty()
    with pytest.raises(ConfigurationError, match="two databases"):
        StaticDatabases({"one": (conninfo, ["a"]), "two": (conninfo, ["a"])})
    with pytest.raises(ConfigurationError, match="two databases"):
        SingleServer(conninfo, {"one": ["a"]}, tenants=["a"])
    with pytest.raises(ConfigurationError, match="schema name"):
        DatabaseTable(conninfo, "Tenants")
    store = MultiDatabaseStore(StaticDatabases({"one": (conninfo, ["a"])}))
    with pytest.raises(ConfigurationError, match="not open"):
        await store.for_tenant("a")


async def refuses(store: MultiDatabaseStore, tenant: str, other: str) -> None:
    """Whether everything that is for one database leaves out a tenant of another one."""
    async with store.lightweight_session(tenant=tenant) as session:
        with pytest.raises(WrongDatabaseError, match=f"'{other}' is not known to be in database"):
            session.for_tenant(other)
        with pytest.raises(WrongDatabaseError):
            session.for_tenant(tenant).for_tenant(other)
    async with store.query_session(tenant=tenant) as reading:
        with pytest.raises(WrongDatabaseError):
            reading.for_tenant(other)
    own = await store.for_tenant(tenant)
    with pytest.raises(WrongDatabaseError):
        async with own.lightweight_session(tenant=other):
            pass
    with pytest.raises(WrongDatabaseError):
        await own.bulk_insert([Note(id="n")], tenant=other)


@pytest.mark.baseline(
    f"{TENANCY}.using_per_database_multitenancy.assert_invalid_tenant_for_database",
    f"{TENANCY}.using_per_database_multitenancy.tenant_is_in_database",
    f"{TENANCY}.using_per_database_multitenancy.default_tenant_usage_is_disabled",
    f"{TENANCY}.using_per_database_multitenancy.can_open_a_session_to_a_different_database",
    f"{TENANCY}.using_per_database_multitenancy.can_use_bulk_inserts",
    f"{TENANCY}.using_per_database_multitenancy.clean_crosses_the_tenanted_databases",
    f"{TENANCY}.using_per_database_multitenancy.creates_databases_from_apply",
    f"{TENANCY}.using_per_database_multitenancy.changes_are_applied_to_each_database",
    f"{TENANCY}.SingleServerMultiTenancyTests.tenant_is_in_database",
    f"{TENANCY}.SingleServerMultiTenancyTests.there_is_no_default_tenant_even_after_a_tenant_is_resolved",
    f"{TENANCY}.SingleServerMultiTenancyTests.clean_should_be_a_composite",
    f"{TENANCY}.SingleServerMultiTenancyTests.build_database_on_the_fly",
    f"{TENANCY}.SingleServerMultiTenancyTests.build_tenant_where_database_is_already_built_async",
    f"{TENANCY}.SingleServerMultiTenancyTests.build_tenant_where_database_does_not_already_exist_async",
    f"{TENANCY}.SingleServerMultiTenancyTests.seed_tenant_id_and_build_in_advance",
    f"{TENANCY}.SingleServerMultiTenancyTests.seed_tenant_id_and_build_in_advance_with_database_mappings",
    f"{TENANCY}.SingleServerMultiTenancyTests.map_tenants_to_databases",
    f"{TENANTLESS}.a_session_with_no_tenant_is_refused",
    f"{TENANTLESS}.a_session_that_names_its_tenant_still_opens",
    f"{TENANTLESS}.tenantless_document_writes_never_reach_a_tenant_database",
    f"{TENANTLESS}.tenantless_conjoined_document_writes_never_reach_a_tenant_database",
    f"{TENANTLESS}.tenantless_event_appends_never_reach_a_tenant_database",
    f"{TENANTLESS}.tenantless_reads_never_see_a_tenants_data",
    f"{TENANTLESS}.tenantless_bulk_inserts_are_refused",
    f"{TENANTLESS}.bulk_inserts_that_name_their_tenant_still_work",
    f"{TENANTLESS}.there_is_no_default_tenant_to_fall_back_on",
    f"{TENANTLESS}.a_database_named_with_InDatabaseNamed_is_never_taken_for_a_tenant",
    f"{LOOKUP}.finds_a_mapped_tenant_once_its_database_is_built_for_another_tenant",
    f"{LOOKUP}.finds_a_mapped_tenant_whose_database_exists_but_was_not_built_by_this_process",
    f"{LOOKUP}.answers_null_for_a_mapped_tenant_whose_database_does_not_exist_and_creates_nothing",
    f"{LOOKUP}.every_database_says_which_tenants_it_holds",
    f"{LOOKUP}.a_dynamic_tenant_is_added_to_its_database_once_resolved",
    f"{LOOKUP}.asking_whether_a_tenant_lives_in_a_database_creates_nothing",
    f"{TENANCY}.find_database_for_tenant.single_server_resolves_a_known_tenant_to_its_own_database",
    f"{TENANCY}.find_database_for_tenant.single_server_answers_null_for_an_unknown_tenant_and_creates_nothing",
)
async def test_tenants_of_one_server(marten_databases: MartenDatabases) -> None:
    server = marten_databases.empty()
    prefix = f"kept_{uuid4().hex[:8]}"
    one, two, own, dynamic, typo, shared = (f"{prefix}_{n}" for n in ("one", "two", "own", "dynamic", "typo", "shared"))

    def tenancy() -> SingleServer:
        return SingleServer(server, {shared: [one, two]}, tenants=[own])

    def existing() -> set[str]:
        with psycopg.connect(server) as connection:
            rows = connection.execute("select datname from pg_database where datname like %s", (f"{prefix}%",))
            return {name for (name,) in rows}

    try:
        databases = tenancy()
        async with MultiDatabaseStore(databases, CONJOINED) as store:
            for tenant in (one, own, typo):
                assert await store.find_for_tenant(tenant) is None
            assert existing() == set()
            for resolved in (False, True):
                if resolved:
                    await write(store, one, uuid4())
                    assert existing() == {shared}
                for session in (
                    store.lightweight_session,
                    store.identity_session,
                    store.dirty_tracked_session,
                    store.query_session,
                ):
                    with pytest.raises(ConfigurationError, match="needs a tenant"):
                        async with session(tenant=""):
                            pass
                with pytest.raises(ConfigurationError, match="needs a tenant"):
                    await store.for_tenant("")
            found = await store.find_for_tenant(two)
            assert found is await store.for_tenant(one)
            assert found.database == shared
            with pytest.raises(ConfigurationError, match="needs a tenant"):
                await found.bulk_insert([Note(id="n")])

            await refuses(store, one, own)
            await refuses(store, one, typo)
            assert existing() == {shared}
            async with store.lightweight_session(tenant=one) as shared_session:
                shared_session.for_tenant(two).store(Note(id="same", text="two"))
                await shared_session.save_changes()

            assert {each.identifier: each.tenants for each in await databases.databases()} == {
                shared: {one, two},
                own: {own},
            }
            await store.apply_all_configured_changes_to_databases()
            assert existing() == {shared, own}
            assert await (await store.for_tenant(own)).bulk_insert([Note(id="same", text="own")], tenant=own) == 1
            await write(store, dynamic, uuid4())
            assert {each.identifier: each.tenants for each in await databases.databases()} == {
                shared: {one, two},
                own: {own},
                dynamic: {dynamic},
            }
            for tenant, text in ((one, one), (two, "two"), (own, "own"), (dynamic, dynamic)):
                async with store.query_session(tenant=tenant) as reading:
                    assert (reading.tenant_id, reading.database) == (tenant, shared if tenant in (one, two) else tenant)
                    assert await reading.query(Note).for_all_tenants().count() == (2 if tenant in (one, two) else 1)
                    assert await reading.load(Note, "same") == Note(id="same", text=text)
        async with MultiDatabaseStore(tenancy(), CONJOINED) as later:
            later_found = await later.find_for_tenant(two)
            assert later_found is not None
            assert later_found.database == shared
            assert await later.find_for_tenant(dynamic) is None
            for each in await later.databases():
                await each.clean.delete_all_documents()
            for tenant in (one, two, own):
                async with later.query_session(tenant=tenant) as reading:
                    assert not await reading.query(Note).exists()
        assert existing() == {shared, own, dynamic}
    finally:
        with psycopg.connect(server, autocommit=True) as connection:
            for name in existing():
                connection.execute(sql.SQL("drop database {} with (force)").format(sql.Identifier(name)))


@pytest.mark.baseline(
    f"{TENANCY}.using_static_database_multitenancy.describing_the_database_usage",
    f"{TENANCY}.using_static_database_multitenancy.default_tenant_usage_is_disabled",
    f"{TENANCY}.using_static_database_multitenancy.changes_are_applied_to_each_database",
    f"{TENANCY}.using_static_database_multitenancy.can_open_a_session_to_a_different_database",
    f"{TENANCY}.using_static_database_multitenancy.can_use_bulk_inserts",
    f"{TENANCY}.using_static_database_multitenancy.clean_crosses_the_tenanted_databases",
    f"{TENANCY}.find_database_for_tenant.static_multi_tenancy_resolves_known_tenants_and_answers_null_for_unknown",
    f"{TENANCY}.query_across_all_conjoined_databases.a_plain_query_reads_every_tenant_in_every_database",
    f"{TENANCY}.query_across_all_conjoined_databases.tenant_ids_read_only_those_tenants_in_only_their_databases",
)
async def test_tenants_of_given_databases(marten_databases: MartenDatabases) -> None:
    options = replace(CONJOINED, schema="given")
    tenants = {"first": ["a", "b"], "second": ["c"]}
    tenancy = StaticDatabases({name: (marten_databases.new(None), own) for name, own in tenants.items()})
    async with MultiDatabaseStore(tenancy, options) as store:
        store.documents.register(Note)
        assert {each.identifier: sorted(each.tenants) for each in await tenancy.databases()} == tenants
        await store.apply_all_configured_changes_to_databases()
        assert await store.find_for_tenant("d") is None
        await refuses(store, "a", "c")
        await refuses(store, "a", "d")
        for tenant in ("a", "b", "c"):
            await write(store, tenant, uuid4())
        many = [Note(id=str(number)) for number in range(50)]
        assert await (await store.for_tenant("c")).bulk_insert(many, tenant="c") == 50

        visited: list[str | None] = []

        async def texts(session: QuerySession) -> list[str]:
            visited.append(session.database)
            return [note.text for note in await session.query(Note).where(fields(Note).id == "same").to_list()]

        assert sorted(await store.query_across_databases(texts)) == ["a", "b", "c"]
        visited.clear()
        assert await store.query_across_databases(texts, tenants=["b"]) == ["b"]
        assert visited == ["first"]
        assert sorted(await store.query_across_databases(texts, tenants=["a", "c"])) == ["a", "c"]
        for each in await store.databases():
            await each.clean.delete_all_documents()
        assert await store.query_across_databases(texts) == []


async def test_tenants_in_tables_have_one_database(marten_databases: MartenDatabases) -> None:
    main, one, two = (marten_databases.new(None) for _ in range(3))
    tenants = DatabaseTable(main)
    async with MultiDatabaseStore(tenants, CONJOINED) as store:
        await tenants.add("a", one)
        await tenants.add("b", two)
        await write(store, "b", uuid4())
        await refuses(store, "a", "b")

    options = replace(CONJOINED, partition_tenants=ManagedTenantPartitions())
    pool = DatabasePool(main, {"one": one, "two": two}, assignment=ExplicitAssignment(), schema="pool")
    async with MultiDatabaseStore(pool, options) as store:
        for tenant, database in (("a", "one"), ("b", "two"), ("c", "one")):
            await store.add_tenant(tenant, database)
        await refuses(store, "a", "b")
        await refuses(store, "a", "unknown")
        async with store.lightweight_session(tenant="a") as session:
            assert session.for_tenant("c").database == "one"


async def test_streams_of_all_tenants_are_in_every_database(marten_databases: MartenDatabases) -> None:
    options = replace(CONJOINED, stream_identity=StreamIdentity.GUID)
    databases = {name: (marten_databases.new(options), [name]) for name in ("a", "b")}
    async with MultiDatabaseStore(StaticDatabases(databases), options) as store:
        async with store.lightweight_session(tenant="a") as session:
            assert session.for_tenant(DEFAULT_TENANT).tenant_id == DEFAULT_TENANT
        with pytest.raises(UnknownTenantError):
            await store.for_tenant(DEFAULT_TENANT)


@pytest.mark.baseline(
    f"{TABLE}.default_tenant_usage_is_disabled",
    f"{TABLE}.can_open_a_session_to_a_different_database",
    f"{TABLE}.can_use_bulk_inserts",
    f"{TABLE}.clean_crosses_the_tenanted_databases",
    f"{TABLE}.smoke_test_add_tenants",
    f"{TABLE}.delete_a_single_database",
    f"{TABLE}.clean_all_database_records",
    f"{TABLE}.recording_a_cached_tenant_again_keeps_it_usable",
    f"{TABLE}.a_tenant_disabled_and_enabled_again_is_usable",
    f"{TABLE}.get_tenant_async_hit",
    f"{TABLE}.get_tenant_async_miss",
    f"{TABLE}.a_disabled_tenant_is_reported_as_disabled_not_unknown",
    f"{TABLE}.an_unregistered_tenant_is_still_plain_unknown",
    f"{TABLE}.re_enabling_a_disabled_tenant_resolves_again",
    f"{TABLE}.get_tenant_async_dynamic_hit",
    f"{TABLE}.a_tenant_deleted_elsewhere_is_evicted_by_the_next_refresh",
    f"{TABLE}.a_tenant_disabled_elsewhere_is_evicted_by_the_next_refresh",
    f"{TABLE}.deleting_and_clearing_records_evict_the_cached_tenants",
    f"{TABLE}.find_or_create_database_caches_what_it_resolves",
    f"{TABLE}.build_description",
    f"{TENANCY}.master_table_multi_tenancy_independent_auto_create.can_still_create_own_tables",
)
async def test_a_table_that_others_change_too(marten_databases: MartenDatabases) -> None:
    main = marten_databases.new(None)
    dsns = {f"tenant{number}": marten_databases.new(None) for number in range(1, 5)}

    def run(query: str, *values: str) -> None:
        with psycopg.connect(main) as connection:
            connection.execute(query, values)

    async def known() -> dict[str, set[str]]:
        return {each.identifier: set(each.tenants) for each in await tenants.databases()}

    async def texts(tenant: str) -> list[str]:
        async with store.query_session(tenant=tenant) as session:
            async with (await store.for_tenant(tenant)).query_session(tenant=tenant) as same:
                assert same.database == session.database == tenant
            return [note.text for note in await session.query(Note).to_list()]

    # The table of tenants is created, whatever the store may do with the schema of its own data.
    tenants = DatabaseTable(main, "tenants")
    async with MultiDatabaseStore(tenants, replace(OPTIONS, auto_create=AutoCreate.NONE)) as strict:
        await tenants.add("tenant4", dsns["tenant4"])
        assert await strict.find_for_tenant("tenant3") is None

    tenants = DatabaseTable(main, "tenants")
    async with MultiDatabaseStore(tenants, OPTIONS) as store:
        assert await known() == {"tenant4": {"tenant4"}}
        for tenant, dsn in dsns.items():
            await tenants.add(tenant, dsn)
            own = await store.for_tenant(tenant)
            assert await own.bulk_insert([Note(id="n", text=tenant)], tenant=tenant) == 1
            assert await texts(tenant) == [tenant]
        assert await known() == {tenant: {tenant} for tenant in dsns}
        before = await store.for_tenant("tenant1")
        await tenants.add("tenant1", dsns["tenant1"])
        assert await store.for_tenant("tenant1") is before

        run("delete from tenants.mt_tenant_databases where tenant_id = 'tenant2'")
        run("update tenants.mt_tenant_databases set disabled = true where tenant_id = 'tenant3'")
        assert await known() == {"tenant1": {"tenant1"}, "tenant4": {"tenant4"}}
        with pytest.raises(UnknownTenantError, match="tenant2"):
            await store.for_tenant("tenant2")
        with pytest.raises(DisabledTenantError, match="'tenant3' is disabled"):
            await store.for_tenant("tenant3")
        assert await texts("tenant1") == ["tenant1"]
        await tenants.enable("tenant3")
        assert await texts("tenant3") == ["tenant3"]

        # As .NET writes it
        run(
            "insert into tenants.mt_tenant_databases (tenant_id, connection_string) values ('tenant2', %s)",
            to_npgsql(dsns["tenant2"]),
        )
        assert await texts("tenant2") == ["tenant2"]
        for each in await store.databases():
            await each.clean.delete_all_documents()
        assert [await texts(tenant) for tenant in dsns] == [[], [], [], []]

        await tenants.remove("tenant1")
        with pytest.raises(UnknownTenantError):
            await store.for_tenant("tenant1")
        await tenants.remove_all()
        for tenant in dsns:
            assert await store.find_for_tenant(tenant) is None
        assert await known() == {}


@pytest.mark.baseline(
    f"{TENANCY}.rebuild_single_stream_tenant_overloads.per_database_rebuild_by_guid_with_tenant_id",
    f"{TENANCY}.rewriting_stored_events_per_database.every_database_is_rewritten_and_reported_on_its_own",
    f"{TENANCY}.rewriting_stored_events_per_database.one_tenant_is_its_database",
    f"{TENANCY}.rewriting_stored_events_per_database.a_tenant_and_a_database_that_do_not_belong_together_are_refused",
    f"{TENANCY}.projection_statuses_per_database.reads_each_databases_projection_statuses_without_a_default_tenant",
    f"{TENANCY}.projection_statuses_per_database.a_database_per_tenant_stores_shards_are_not_tenant_suffixed",
)
async def test_work_on_the_events_of_one_database(marten_databases: MartenDatabases) -> None:
    databases = {f"db_{name}": (marten_databases.new(OPTIONS), [name]) for name in ("a", "b")}
    async with MultiDatabaseStore(StaticDatabases(databases), OPTIONS) as store:
        store.projections.snapshot(Diary, SnapshotLifecycle.ASYNC)
        stream = uuid4()
        for tenant, count in (("a", 3), ("b", 2)):
            for _ in range(count):
                async with store.lightweight_session(tenant=tenant) as session:
                    session.events.append(stream, Written(text=tenant))
                    await session.save_changes()
        a, b = [await store.for_tenant(tenant) for tenant in ("a", "b")]
        await store.projection_daemon(QUICK).catch_up()
        for own, reached in ((a, 3), (b, 2)):
            progress = {each.name: each.sequence for each in await own.projection_progress()}
            assert progress == {"Diary:All": reached, "HighWaterMark": reached}

        async def diary(tenant: str) -> list[str]:
            async with store.query_session(tenant=tenant) as session:
                found = await session.load(Diary, stream)
                return found.texts if found else []

        def louder(event: Written) -> Written:
            return Written(text=event.text.upper())

        rewritten = await a.rewrite_stored_events(transforms={Written: louder}, tenant="a", batch_size=2)
        assert (rewritten.rewritten, rewritten.completed) == (3, True)
        with pytest.raises(WrongDatabaseError):
            await a.rewrite_stored_events(transforms={Written: louder}, tenant="b")
        dry = await b.rewrite_stored_events(transforms={Written: louder}, dry_run=True)
        assert (dry.rewritten, dry.completed) == (2, True)

        with pytest.raises(WrongDatabaseError):
            await a.rebuild_single_stream(Diary, stream, tenant="b")
        for own, tenant in ((a, "a"), (b, "b")):
            assert await diary(tenant) == [tenant] * (3 if tenant == "a" else 2)
            await own.rebuild_single_stream(Diary, stream, tenant=tenant)
        assert await diary("a") == ["A"] * 3
        assert await diary("b") == ["b"] * 2
