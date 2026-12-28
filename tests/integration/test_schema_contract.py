"""What tables and indexes look like, and how they follow the configuration. From several regressions of
``CoreTests``."""

from collections.abc import Callable
from datetime import time
from ipaddress import IPv4Address
from pathlib import PurePosixPath
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.pq import TransactionStatus  # noqa: F401
from pydantic import AnyUrl, BaseModel, Field, HttpUrl

from pymarten import (
    AutoCreate,
    CascadeAction,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    Duplicate,
    ForeignKey,
    GinIndex,
    Index,
    Int64,
    ListPartitions,
    Metadata,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    UnknownEventTypeError,
)
from tests.database import MartenDatabases
from tests.loose import fields

BUGS = "CoreTests.schema_migration_regressions"
INDEXES = "CoreTests.index_regressions"


class Page(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    title: str = ""
    opens: time = time(8)
    links: list[AnyUrl] = []
    home: HttpUrl | None = None
    server: IPv4Address | None = None
    file: PurePosixPath | None = None


class Entry(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    version: Int64 = 0


class Added(BaseModel):
    pass


class Node(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    link: UUID | None = None


class Leaf(BaseModel):
    number: UUID
    name: str = ""


class Twig(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    link: UUID | None = None


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


type Open = Callable[..., DocumentStore]


@pytest.fixture
def open_store(conninfo: str) -> Open:
    schema = f"contract_{uuid4().hex}"

    def create(**options: Any) -> DocumentStore:  # noqa: ANN401
        settings: dict[str, Any] = {"schema": schema, "auto_create": AutoCreate.ALL, **options}
        return DocumentStore(conninfo, StoreOptions(**settings))

    return create


def ask(store: DocumentStore, conninfo: str, query: str) -> list[Any]:
    with psycopg.connect(conninfo, options=f"-c search_path={store.options.schema}") as connection:
        cursor = connection.execute(query)
        return [row[0] for row in cursor.fetchall()] if cursor.description else []


TYPE = "select format_type(atttypid, null) from pg_attribute where attrelid = 'mt_doc_entry'::regclass and attname = "


@pytest.mark.baseline(
    f"{BUGS}.fresh_table_for_ILongVersioned_uses_bigint_column",
    f"{BUGS}.V8_integer_column_for_ILongVersioned_still_widens_to_bigint",
    f"{BUGS}.ILongVersioned_round_trip_insert_update_read",
)
async def test_long_revisions(open_store: Open, conninfo: str) -> None:
    kind = f"{TYPE}'mt_version'"
    store, entry = open_store(), Entry(name="alpha")
    store.documents.register(Entry, concurrency=Concurrency.REVISIONS)
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        assert ask(store, conninfo, kind) == ["bigint"]
        ask(store, conninfo, "alter table mt_doc_entry alter column mt_version type integer")
        assert ask(store, conninfo, kind) == ["integer"]
        await store.storage.apply_all_configured_changes_to_database()
        assert ask(store, conninfo, kind) == ["bigint"]
        for name, revision in (("alpha", 1), ("beta", 2), ("gamma", 3_000_000_000)):
            async with store.lightweight_session() as session:
                entry.name = name
                session.update_revision(entry, revision)
                await session.save_changes()
        async with store.query_session() as query:
            assert await query.load(Entry, entry.id) == Entry(id=entry.id, name="gamma", version=3_000_000_000)


@pytest.mark.baseline(f"{BUGS}.should_add_new_metadata_table")
async def test_metadata_added_later(open_store: Open) -> None:
    settings: dict[str, Any] = {"auto_create": AutoCreate.NONE, "stream_identity": StreamIdentity.STRING}
    for metadata in (False, frozenset({Metadata.HEADERS})):
        store = open_store(event_metadata=metadata, **settings)
        store.events.register(Added)
        await store.storage.apply_all_configured_changes_to_database()  # which does not need an open store
        async with store:
            await store.storage.assert_database_matches_configuration()
            async with store.lightweight_session() as session:
                session.metadata.headers["from"] = "test"
                session.events.append("a", Added())
                await session.save_changes()
                *_, last = await session.events.fetch_stream("a")
            assert last.headers == ({"from": "test"} if metadata else None)


@pytest.mark.baseline(
    f"{INDEXES}.do_not_rebuild_index_for_times",
    f"{INDEXES}.can_build_index",
    f"{INDEXES}.can_create_index",
)
async def test_indexes_stay(open_store: Open) -> None:
    for created in (True, False):
        store = open_store()
        store.documents.register(Page, indexes=[Index("opens"), GinIndex("links")])
        async with store:
            assert bool(await store.storage.apply_all_configured_changes_to_database()) is created
            await store.storage.assert_database_matches_configuration()
            async with store.lightweight_session() as session:
                session.store(page := Page(opens=time(9, 30), links=[AnyUrl("https://example.com/")]))
                await session.save_changes()
                assert await session.query(Page).where(fields(Page).opens == time(9, 30)).count() == (
                    1 if created else 2
                )
                assert await session.load(Page, page.id) == page


@pytest.mark.baseline(
    f"{INDEXES}.get_useful_warning_from_apply_all_changes",
    f"{INDEXES}.get_useful_warning_from_ensure_storage_exists",
)
async def test_a_name_that_is_too_long(open_store: Open, conninfo: str) -> None:
    """PostgreSQL would cut it off, and the store would not find it again. So it is shortened as others are."""
    name = "pages_" + "long_" * 20 + "index"
    for _ in range(2):
        store = open_store()
        store.documents.register(Page, indexes=[Index("title", "opens", name=name)])
        async with store:
            async with store.lightweight_session() as session:
                session.store(Page())
                await session.save_changes()
            await store.storage.assert_database_matches_configuration()
            [found] = ask(store, conninfo, "select relname from pg_class where relname like 'pages_long%'")
            assert len(found) == 63


@pytest.mark.baseline(
    "CoreTests.partitioning_configuration.configure_for_soft_deleted",
    "CoreTests.partitioning_configuration.configure_for_soft_deleted_and_index",
)
async def test_a_partition_for_the_deleted(open_store: Open, conninfo: str) -> None:
    store = open_store()
    partitions = ListPartitions(Metadata.DELETED, {"deleted": True})
    store.documents.register(Page, soft_deleted=True, partition_by=partitions)
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        bounds = """select relname || ' ' || pg_get_expr(relpartbound, c.oid) from pg_class c join pg_inherits i
            on inhrelid = c.oid where inhparent = 'mt_doc_page'::regclass order by 1"""
        assert ask(store, conninfo, bounds) == [
            "mt_doc_page_default DEFAULT",
            "mt_doc_page_deleted FOR VALUES IN (true)",
        ]


@pytest.mark.baseline("CoreTests.foreign_keys.non_standard_id_can_be_a_foreign_key")
async def test_an_id_that_refers_to_another_document(open_store: Open) -> None:
    store, node = open_store(), Node()
    store.documents.register(
        Leaf, id_field="number", foreign_keys=[ForeignKey("number", Node, on_delete=CascadeAction.CASCADE)]
    )
    async with store, store.lightweight_session() as session:
        session.store(Leaf(number=node.id), node)
        await session.save_changes()
        assert await session.load(Leaf, node.id) == Leaf(number=node.id)
        session.delete(node)
        await session.save_changes()
        assert await session.load(Leaf, node.id) is None


async def test_documents_that_refer_to_each_other(open_store: Open) -> None:
    """The database only wants that what is referred to exists, so this works one after the other."""
    store = open_store()
    store.documents.register(Node, foreign_keys=[ForeignKey("link", Twig)])
    store.documents.register(Twig, foreign_keys=[ForeignKey("link", Node)])
    async with store, store.lightweight_session() as session:
        session.store(node := Node(), Twig())
        await session.save_changes()
        session.store(twig := Twig(link=node.id))
        await session.save_changes()
        node.link = twig.id
        session.store(node)
        await session.save_changes()
        assert await session.query(Node).where(fields(Node).link == twig.id).exists()


def test_schema_names() -> None:
    assert StoreOptions(schema="a" * 63).schema == "a" * 63
    for wrong in ("a" * 64, "Sales", "sa-les", "1st"):
        with pytest.raises(ConfigurationError, match="up to 63 lower-case letters"):
            StoreOptions(schema=wrong)


HILO = "CoreTests.store_lifecycle_regressions"


@pytest.mark.baseline(
    f"{HILO}.the_hilo_objects_are_absent_when_no_document_needs_a_sequence",
    f"{HILO}.the_hilo_objects_are_still_listed_so_the_dump_is_complete",
    f"{HILO}.the_runtime_hilo_path_still_provisions_its_own_storage",
    f"{HILO}.an_int_id_document_still_round_trips",
    f"{HILO}.an_int_id_document_still_round_trips_after_a_full_apply",
)
@pytest.mark.parametrize("applied", [False, True])
async def test_the_table_for_numeric_ids(open_store: Open, *, applied: bool) -> None:
    class Numbered(BaseModel):
        id: int = 0

    store = open_store()
    store.documents.register(Page)
    async with store:
        assert "mt_hilo" not in await store.storage.to_database_script()
        store.documents.register(Numbered)
        assert "mt_hilo" in await store.storage.to_database_script()
        if applied:
            await store.storage.apply_all_configured_changes_to_database()
        async with store.lightweight_session() as session:
            session.store(numbered := Numbered())
            await session.save_changes()
            assert numbered.id > 0
            assert await session.load(Numbered, numbered.id) == numbered


@pytest.mark.baseline(
    "CoreTests.stream_lifecycle_exception_messages.collision_message_keeps_the_id_and_names_the_alternatives",
    "CoreTests.UnknownEventTypeExceptionTests.names_the_registration_remedy",
    "CoreTests.UnknownEventTypeExceptionTests.the_alias_is_quoted_before_the_sentence_ends",
)
def test_messages() -> None:
    stream_id = uuid4()
    error = StreamAlreadyExistsError(stream_id)
    assert str(error).startswith(f"Stream '{stream_id}' already exists. ")
    assert "append()" in str(error)
    assert "fetch_for_writing()" in str(error)
    assert error.stream_id == stream_id
    unknown = UnknownEventTypeError("trip_started")
    assert str(unknown) == "Unknown event type 'trip_started'. Register it with store.events.register()."
    assert unknown.type_name == "trip_started"


@pytest.mark.baseline(
    "CoreTests.serialization_regressions.can_properly_detect_changes_when_user_defined_type",
)
async def test_a_column_of_another_type(open_store: Open, conninfo: str) -> None:
    kind = f"shouted_{uuid4().hex}"
    with psycopg.connect(conninfo) as connection:
        connection.execute(f"create domain public.{kind} as varchar(20) check (value = upper(value))")
    for _ in range(2):
        store = open_store()
        store.documents.register(Entry, duplicated=[Duplicate("name", type=f"public.{kind}")], gin_index=True)
        async with store:
            await store.storage.apply_all_configured_changes_to_database()
            assert not await store.storage.create_migration()
            assert ask(store, conninfo, f"{TYPE}'name'") == [kind] or ask(store, conninfo, f"{TYPE}'name'")[0].endswith(
                kind
            )
            async with store.lightweight_session() as session:
                session.store(Entry(name="LOUD"))
                await session.save_changes()
                assert await session.query(Entry).where(fields(Entry).name == "LOUD").exists()
                session.store(Entry(name="quiet"))
                with pytest.raises(psycopg.errors.CheckViolation):
                    await session.save_changes()


@pytest.mark.parametrize("duplicated", [False, True])
async def test_values_that_are_stored_as_text(open_store: Open, conninfo: str, *, duplicated: bool) -> None:
    """In .NET, the first ones are a `Uri` and a list of them."""
    store, p = open_store(), fields(Page)
    names = ["home", "server", "file", "links"]
    store.documents.register(Page, duplicated=names if duplicated else [], indexes=[Index(name) for name in names[:3]])
    one = Page(
        title="one",
        home=HttpUrl("https://example.com/ä?q=1"),
        server=IPv4Address("10.0.0.1"),
        file=PurePosixPath("a/b.txt"),
        links=[AnyUrl("ftp://example.com/x"), AnyUrl("https://example.com/")],
    )
    two = Page(title="two", server=IPv4Address("10.0.0.2"))
    async with store, store.lightweight_session() as session:
        session.store(one, two)
        await session.save_changes()
        assert ask(store, conninfo, "select data ->> 'Server' from mt_doc_page order by data ->> 'Title'") == [
            "10.0.0.1",
            "10.0.0.2",
        ]
        assert await session.query(Page).order_by(p.title).to_list() == [one, two]
        assert one.home is not None
        for condition in (
            p.home == one.home,
            p.home == str(one.home),
            p.home.in_([one.home]),
            p.home.startswith("https://"),
            p.server == IPv4Address("10.0.0.1"),
            p.file == PurePosixPath("a/b.txt"),
            p.links.contains(one.links[1]),
            p.links.any(lambda link: link == one.links[0]),
        ):
            assert [page.title for page in await session.query(Page).where(condition).to_list()] == ["one"]
        assert await session.query(Page).order_by(p.title).select(p.home).to_list() == [one.home, None]
        assert await session.query(Page).order_by(p.title).select(p.server).to_list() == [one.server, two.server]
        session.patch(Page, two.id).set(p.home, HttpUrl("https://two.example/"))
        await session.save_changes()
        assert await session.query(Page).where(p.home == HttpUrl("https://two.example/")).count() == 1
        await store.storage.assert_database_matches_configuration()
