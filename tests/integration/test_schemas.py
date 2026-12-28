"""Events and document types with a schema of their own."""

from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DeadLetterEvent,
    DocumentStore,
    Event,
    FlatTableProjection,
    ForeignKey,
    Index,
    ManagedTenantPartitions,
    MultiStreamProjection,
    NaturalKey,
    NewEvent,
    NewStream,
    NgramIndex,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamState,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
    has_tag,
    natural_key_source,
)
from tests.database import MartenDatabases
from tests.loose import fields


class Number(RootModel[str], frozen=True):
    pass


class Region(RootModel[str], frozen=True):
    pass


class Opened(BaseModel):
    number: Number


class Moved(BaseModel):
    pass


class Account(BaseModel):
    id: UUID
    number: Annotated[Number | None, NaturalKey()] = None
    moves: int = 0

    @natural_key_source
    @applies
    def on_opened(self, event: Opened) -> None:
        self.number = event.number

    @applies
    def on_moved(self, _: Moved) -> None:
        self.moves += 1


class Total(BaseModel):
    id: UUID
    count: int = 0


class Totals(MultiStreamProjection[Total]):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_stream(BaseModel)
        self.use_slice_index()

    @applies
    def on_moved(self, _: Moved, total: Total) -> None:
        total.count += 1


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    seen: datetime | None = None
    page_id: UUID | None = None


class Page(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    title: str = ""
    seen: datetime | None = None
    user_id: UUID | None = None


class Counted(BaseModel):
    id: int = 0
    page_id: UUID | None = None


class Numbers(FlatTableProjection):
    table = sa.Table("numbers", sa.MetaData(), sa.Column("id", sa.Uuid, primary_key=True), sa.Column("number", sa.Text))

    def __init__(self) -> None:
        super().__init__()
        self.project(Opened).map("number")


class Schemas:
    """A store with three schemas."""

    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        name = uuid4().hex[:12]
        self.docs, self.events, self.users = f"docs_{name}", f"events_{name}", f"users_{name}"

    def options(self, **settings: Any) -> StoreOptions:  # noqa: ANN401
        chosen = {"auto_create": AutoCreate.CREATE_OR_UPDATE, **settings}
        return StoreOptions(schema=self.docs, event_schema=self.events, **chosen)

    def store(self, **settings: Any) -> DocumentStore:  # noqa: ANN401
        store = DocumentStore(self.conninfo, self.options(**settings))
        store.projections.snapshot(Account, SnapshotLifecycle.INLINE)
        store.projections.add(Totals(), ProjectionLifecycle.ASYNC)
        if store.options.tenancy is TenancyStyle.SINGLE:
            store.projections.add(Numbers(), ProjectionLifecycle.INLINE)
        store.events.register_tag(Region, "region")
        # These refer to each other, so neither schema can be finished first.
        store.documents.register(
            User,
            schema=self.users,
            soft_deleted=True,
            duplicated=["seen"],
            indexes=[Index("seen"), Index("name"), NgramIndex("name")],
            foreign_keys=[ForeignKey("page_id", Page)],
        )
        store.documents.register(
            Page, indexes=[Index("seen"), NgramIndex("title")], foreign_keys=[ForeignKey("user_id", User)]
        )
        store.documents.register(Counted, schema=self.users, foreign_keys=[ForeignKey("page_id", Page)])
        return store

    async def tables(self, *, partitions: bool = False) -> dict[str, set[str]]:
        query = """
            select n.nspname, array_agg(c.relname::text) from pg_class c join pg_namespace n on n.oid = c.relnamespace
            where n.nspname = any(%s) and c.relkind in ('r', 'p') and c.relispartition = %s group by 1
        """
        names = {self.docs: "docs", self.events: "events", self.users: "users"}
        async with await psycopg.AsyncConnection.connect(self.conninfo) as connection:
            rows = await (await connection.execute(query, (list(names), partitions))).fetchall()
        return {names[schema]: set(tables) for schema, tables in rows}

    async def functions(self) -> dict[str, set[str]]:
        query = """
            select n.nspname, array_agg(distinct p.proname::text) from pg_proc p
            join pg_namespace n on n.oid = p.pronamespace where n.nspname = any(%s) group by 1
        """
        names = {self.docs: "docs", self.events: "events", self.users: "users"}
        async with await psycopg.AsyncConnection.connect(self.conninfo) as connection:
            rows = await (await connection.execute(query, (list(names),))).fetchall()
        return {names[schema]: set(found) for schema, found in rows}


@pytest.fixture
def schemas(marten_databases: MartenDatabases) -> Schemas:
    return Schemas(marten_databases.empty())


EVENT_TABLES = {
    "mt_events",
    "mt_streams",
    "mt_event_progression",
    "mt_event_tag_region",
    "mt_doc_deadletterevent",
    "mt_natural_key_account",
}


async def use(store: DocumentStore, tenant: str | None = None) -> UUID:
    """Write and read something of every kind."""
    stream = uuid4()
    now = datetime.now(UTC)
    number = Number(f"A-{stream}")
    async with store.lightweight_session(tenant=tenant) as session:
        user = User(name="Ann", seen=now)
        page = Page(title="Some title", user_id=user.id)
        # Nothing can be saved in one go if types refer to each other.
        session.store(user)
        await session.save_changes()
        session.store(Counted(page_id=page.id), page)
        session.events.start_stream(stream, NewEvent(Opened(number=number), tags=[Region("north")]), Moved())
        await session.save_changes()
        u, p, a = fields(User), fields(Page), fields(Account)
        assert await session.query(User).where(u.name.ngram_search("nn"), u.seen <= now).count() == 1
        assert await session.query(Page).where(p.title.ngram_search("tit")).count() == 1
        assert await session.query(User).join(Page, p.user_id == u.id).count() == 1
        assert await session.query(Account).where(a.moves == 1).count() == 1
        session.patch(User, user.id).set(u.name, "Bob")
        session.delete(await session.load(Counted, 1) or Counted())
        await session.save_changes()
        assert await session.query(User).where(u.name == "Bob").count() == 1
        # As always, the SQL sees all tenants.
        assert set(await session.query_rows(str, t"select data->>'Name' from {User}")) == {"Bob"}
        assert (await session.events.fetch_for_writing(Account, number)).aggregate == Account(
            id=stream, number=number, moves=1
        )
        assert len(await session.events.query_by_tags(TagQuery(Region("north")))) == 1
        assert await session.events.query_raw_event_data_only(Opened).where(has_tag(Region("north"))).count() == 1
        event = fields(Event)
        assert await session.events.query_all_raw_events().where(event.timestamp > now.replace(year=2020)).count() == 2
    await store.projection_daemon().catch_up()
    async with store.lightweight_session(tenant=tenant) as session:
        assert await session.load(Total, stream) == Total(id=stream, count=1)
        session.events.archive_stream(stream)
        await session.save_changes()
        state = await session.events.fetch_stream_state(stream)
        assert state is not None
        assert state.is_archived
    return stream


@pytest.mark.parametrize("hstore", [False, True])
async def test_everything_is_where_it_should_be(schemas: Schemas, *, hstore: bool) -> None:
    async with schemas.store(tag_storage=TagStorage.HSTORE if hstore else TagStorage.TABLES) as store:
        await use(store)
        # Each table was made when it was needed. That must be what comes from making all at once.
        migration = await store.storage.create_migration()
        assert not migration, migration.update_sql
        await store.projection_daemon().rebuild(Account)
        await store.projection_daemon().rebuild(Totals)
    found = await schemas.tables()
    assert found["docs"] == {"mt_doc_account", "mt_doc_total", "mt_doc_page", "mt_hilo", "numbers"}
    assert found["users"] == {"mt_doc_user", "mt_doc_counted"}
    assert found["events"] >= EVENT_TABLES - ({"mt_event_tag_region"} if hstore else set())
    assert any(name.startswith("mt_slice_index_total") for name in found["events"])
    functions = await schemas.functions()
    assert {name for name in functions["docs"] if name.startswith("mt_")} >= {"mt_jsonb_patch", "mt_grams_vector"}
    assert {"mt_quick_append_events", "mt_archive_stream"} <= functions["events"]
    assert not {name for name in functions["events"] if name.startswith(("mt_jsonb", "mt_grams", "mt_immutable"))}
    assert "users" not in functions


async def test_everything_at_once(schemas: Schemas) -> None:
    store = schemas.store(auto_create=AutoCreate.NONE)
    script = await store.storage.to_database_script()
    assert await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()
    async with store:
        await use(store)
        await store.clean.completely_remove_all()
    assert await schemas.tables() == {"docs": {"numbers"}}
    assert await schemas.functions() == {}
    async with await psycopg.AsyncConnection.connect(schemas.conninfo) as connection:
        await connection.execute(f"drop table {schemas.docs}.numbers")
        await connection.execute(script.encode())
    await store.storage.assert_database_matches_configuration()


async def test_undoing_a_migration(schemas: Schemas) -> None:
    store = schemas.store(auto_create=AutoCreate.NONE)
    migration = await store.storage.apply_all_configured_changes_to_database()
    async with await psycopg.AsyncConnection.connect(schemas.conninfo) as connection:
        await connection.execute(migration.rollback_sql.encode())
    assert await schemas.tables() == {}
    assert await schemas.functions() == {}


@pytest.mark.parametrize("by_events", [False, True])
async def test_tenants_with_partitions(schemas: Schemas, *, by_events: bool) -> None:
    settings = {
        "tenancy": TenancyStyle.CONJOINED,
        "partition_events_by_tenant": by_events,
        "partition_tenants": ManagedTenantPartitions(),
    }
    async with schemas.store(**settings) as store:
        await store.storage.add_tenants(["red", "blue"])
        streams = {tenant: await use(store, tenant) for tenant in ("red", "blue")}
        await store.storage.assert_database_matches_configuration()
        partitions = await schemas.tables(partitions=True)
        assert {"mt_doc_user_red", "mt_doc_user_blue"} <= partitions["users"]
        assert {"mt_doc_page_red", "mt_doc_account_blue"} <= partitions["docs"]
        assert ("mt_events_red" in partitions.get("events", ())) is by_events
        assert "mt_tenant_partitions" in (await schemas.tables())["docs"]

        await store.clean.delete_all_tenant_data("red")
        partitions = await schemas.tables(partitions=True)
        assert "mt_doc_user_red" not in partitions["users"]
        async with store.query_session(tenant="blue") as session:
            assert await session.query(User).count() == 1
            assert await session.load(Account, streams["blue"]) is not None
            assert len(await session.events.fetch_stream(streams["blue"])) == 0
        await store.storage.remove_tenants(["blue"])
        assert not any((await schemas.tables(partitions=True)).values())


@pytest.mark.baseline(
    "EventSourcingTests.Bug_5044_natural_key_foreign_key_guard"
    ".two_schemas_in_one_database_each_get_their_own_foreign_key"
)
async def test_two_stores_with_schemas_of_their_own(marten_databases: MartenDatabases) -> None:
    both = [Schemas(marten_databases.empty()) for _ in range(2)]
    for schemas in both:
        await schemas.store().storage.apply_all_configured_changes_to_database()
    query = "select confrelid::regclass::text from pg_constraint where conrelid = %s::regclass and contype = 'f'"
    async with await psycopg.AsyncConnection.connect(both[0].conninfo) as connection:
        for schemas in both:
            found = await connection.execute(query, (f"{schemas.events}.mt_natural_key_account",))
            assert await found.fetchall() == [(f"{schemas.events}.mt_streams",)]


async def test_cleaning(schemas: Schemas) -> None:
    async with schemas.store() as store:
        await use(store)
        await store.clean.delete_documents(User)
        async with store.query_session() as session:
            assert await session.query(User).include_deleted().count() == 0
            # This refers to users.
            assert await session.query(Page).count() == 0
            assert await session.query(Account).count() == 1
        await store.clean.delete_all_event_data()
        await store.clean.delete_all_documents()
        async with store.query_session() as session:
            assert await session.query(Account).count() == 0
            assert await session.query(DeadLetterEvent).count() == 0
            assert await session.events.query_all_raw_events().count() == 0
        await use(store)
        assert (await store.fetch_event_store_statistics()).event_sequence_number == 2
        await store.clean.completely_remove(User)
        assert "users" not in await schemas.tables() or "mt_doc_user" not in (await schemas.tables())["users"]


async def test_bulk_inserts(schemas: Schemas) -> None:
    async with schemas.store() as store:
        user = User(name="Ann")
        page = Page(user_id=user.id)
        await store.bulk_insert([user])
        await store.bulk_insert([Counted(page_id=page.id), page])
        await store.bulk_insert_streams([NewStream(id=uuid4(), events=[Opened(number=Number("B")), Moved()])])
        async with store.query_session() as session:
            assert await session.query(Counted).count() == 1
            assert await session.events.query_all_raw_events().count() == 2


@pytest.mark.baseline(
    "CoreTests.DocumentSchemaResolverTests.ValidateCustomEventSchemaNames",
    "CoreTests.DocumentSchemaResolverTests.ValidateEventTableNamesWithCustomSchema",
    "EventSourcingTests.end_to_end_event_capture_and_fetching_the_stream"
    ".capture_events_to_a_new_stream_and_fetch_the_events_back_with_stream_id_provided_in_another_database_schema",
)
async def test_only_events_apart(marten_databases: MartenDatabases) -> None:
    schemas = Schemas(marten_databases.empty())
    async with DocumentStore(schemas.conninfo, schemas.options()) as store, store.lightweight_session() as session:
        stream = session.events.start_stream(None, Moved())
        await session.save_changes()
        assert [event.sequence for event in await session.events.fetch_stream(stream)] == [1]
        query = t"select e.type::text, s.version::text from {Event} e join {StreamState} s on s.id = e.stream_id"
        assert await session.query_rows((str, str), query) == [("moved", "1")]
        event = fields(Event)
        since = datetime(2020, 1, 1, tzinfo=UTC)
        assert await session.events.query_all_raw_events().where(event.timestamp > since).count() == 1
        m = fields(Opened)
        assert await session.events.query_raw_event_data_only(Opened).where(m.number == Number("x")).count() == 0


async def test_the_same_name_in_two_schemas(marten_databases: MartenDatabases) -> None:
    class First(BaseModel):
        id: UUID = Field(default_factory=uuid4)

    class Second(BaseModel):
        id: UUID = Field(default_factory=uuid4)
        first_id: UUID

    schemas = Schemas(marten_databases.empty())
    store = DocumentStore(schemas.conninfo, schemas.options())
    store.documents.register(First, alias="same", schema=schemas.users)
    store.documents.register(Second, alias="same", foreign_keys=[ForeignKey("first_id", First)])
    first = First()
    async with store:
        await store.bulk_insert([Second(first_id=first.id), first])
        await store.storage.assert_database_matches_configuration()
        await store.clean.delete_documents(Second)
        async with store.query_session() as session:
            assert await session.query(First).count() == 1
            assert await session.query(Second).count() == 0


@pytest.mark.baseline(
    "CoreTests.DocumentSchemaResolverTests.ValidateDefaultSchemaNames",
    "CoreTests.DocumentSchemaResolverTests.ValidateCustomSchemaNames",
    "DocumentDbTests.DocumentMappingTests.table_name_with_schema_for_document",
    "DocumentDbTests.DocumentMappingTests.table_name_with_schema_for_document_on_overriden_schema",
)
def test_schemas_that_follow_from_others() -> None:
    assert StoreOptions().schema_of_events == "public"
    assert StoreOptions(schema="other").schema_of_events == "other"
    options = StoreOptions(schema="other", event_schema="events")
    assert (options.schema, options.schema_of_events) == ("other", "events")
    documents = DocumentStore("dbname=unused", options).documents
    documents.register(User, schema="users")
    assert documents.mapping_for(User).location == ("users", "mt_doc_user")
    assert documents.mapping_for(Page).location == ("other", "mt_doc_page")
    assert documents.mapping_for(DeadLetterEvent).location == ("events", "mt_doc_deadletterevent")
    assert documents.schemas == ["other", "events", "users"]


async def test_tables_can_only_have_one_type(marten_databases: MartenDatabases) -> None:
    store = DocumentStore(marten_databases.empty(), StoreOptions(schema="docs"))
    store.documents.register(User, alias="same", schema="docs")
    with pytest.raises(ConfigurationError, match="Page and User would share mt_doc_same"):
        store.documents.register(Page, alias="same")


@pytest.mark.parametrize("name", ["Events", "my events", ""])
def test_names_of_schemas(name: str) -> None:
    if name:
        with pytest.raises(ConfigurationError, match="is not a valid schema name"):
            StoreOptions(event_schema=name)
    store = DocumentStore("dbname=unused")
    with pytest.raises(ConfigurationError, match="is not a valid schema name"):
        store.documents.register(User, schema=name)
