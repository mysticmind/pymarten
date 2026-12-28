"""Where the databases of tenants come from, and tenants that share one."""

import asyncio
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DatabaseTable,
    DisabledTenantError,
    Event,
    MultiDatabaseStore,
    ProjectionsBehindError,
    QuerySession,
    SingleServer,
    SnapshotLifecycle,
    StaticDatabases,
    StoreOptions,
    TenancyStyle,
    TenantIdStyle,
    UnknownTenantError,
    applies,
)
from tests.compliance.test_databases import QUICK, SOON
from tests.database import MartenDatabases

OPTIONS = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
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
        async with store.query_session(tenant="a") as session:
            assert await session.load(Diary, stream) == Diary(id=stream, texts=["a"])
            assert await notes(session.for_tenant("b")) == ["b"]
        async with store.query_session(tenant="c") as session:
            assert await session.load(Diary, stream) == Diary(id=stream, texts=["c"])


async def test_what_a_session_for_several_tenants_cannot_do(marten_databases: MartenDatabases) -> None:
    async with MultiDatabaseStore(
        StaticDatabases({"x": (marten_databases.new(CONJOINED), ["a", "b"])}), CONJOINED
    ) as store:
        stream = uuid4()
        await write(store, "a", stream)

        async def load(session: QuerySession) -> list[Note | None]:
            return [await session.load(Note, "same")]

        async def fetch(session: QuerySession) -> list[Event[BaseModel]]:
            return await session.events.fetch_stream(stream)

        async def load_of_one(session: QuerySession) -> list[Note | None]:
            return [await session.for_tenant("a").load(Note, "same")]

        for query in (load, fetch):
            with pytest.raises(ConfigurationError, match="for several tenants"):
                await store.query_across_databases(query)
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


async def test_daemons_follow_the_databases(
    marten_databases: MartenDatabases, caplog: pytest.LogCaptureFixture
) -> None:
    main, one, two = (marten_databases.new(OPTIONS) for _ in range(3))
    tenants = DatabaseTable(main)
    await tenants.add("a", one)
    await tenants.add("broken", make_conninfo(one, dbname="does_not_exist"))
    async with MultiDatabaseStore(tenants, OPTIONS) as store:
        store.projections.snapshot(Diary, SnapshotLifecycle.ASYNC)
        stream = uuid4()
        await write(store, "a", stream)
        async with store.projection_daemon(QUICK, look_every=timedelta(milliseconds=50)) as daemon:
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
