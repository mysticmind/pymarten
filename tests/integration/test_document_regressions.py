"""More things that once went wrong in Marten, from ``DocumentDbTests``."""

from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    Duplicate,
    ForeignKey,
    FullTextIndex,
    Index,
    ListPartitions,
    Metadata,
    NewStream,
    NgramIndex,
    Query,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    TenantIdStyle,
    applies,
    text_search,
)
from tests.database import MartenDatabases
from tests.loose import fields

PROJECT = "DocumentDbTests"


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{PROJECT}.{group}.{name}" for name in names))


class Department(BaseModel):
    id: UUID = Field(default_factory=uuid4)


class Person(BaseModel):
    id: UUID = Field(default_factory=uuid4)


class Employee(Person):
    department_id: UUID | None = None


class Address(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    person_id: UUID


class Folder(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    parent_id: UUID | None = None


class File(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    folder_id: UUID


class VeryLongDocumentNameThatSaysEverythingAboutTheThing(BaseModel):
    id: UUID = Field(default_factory=uuid4)


class VeryLongDocumentNameDetails(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    very_long_document_name_that_says_everything_id: UUID


class Named(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str | None = None


class DailySales(BaseModel):
    id: date
    total: int = 0


class Deepest(BaseModel):
    name: str = ""


class Deep(BaseModel):
    deepest: Deepest = Deepest()


class Base(BaseModel):
    id: UUID = Field(default_factory=uuid4)


class Sub(Base):
    inner: Deep = Deep()


class Recorded(BaseModel):
    pass


class Ledger(BaseModel):
    id: str
    count: int = 0

    @applies
    def on_recorded(self, _: Recorded) -> None:
        self.count += 1


@pytest.fixture
def make(marten_databases: MartenDatabases) -> Callable[..., DocumentStore]:
    def make(**options: Any) -> DocumentStore:  # noqa: ANN401
        schema = options.pop("schema", f"again_{uuid4().hex}")
        chosen = StoreOptions(schema=schema, auto_create=AutoCreate.CREATE_OR_UPDATE, **options)
        return DocumentStore(marten_databases.empty(), chosen)

    return make


@marks(
    "SubClassForeignKeyBugs",
    "ForeignKeysOnSubClassesShouldInsertedFirst",
    "ForeignKeyEntitiesToSubClassesShouldBeInsertedFirst",
)
async def test_foreign_keys_from_and_to_subclasses(make: Callable[..., DocumentStore]) -> None:
    store = make()
    store.documents.register(Person, subclasses=[Employee], foreign_keys=[ForeignKey("department_id", Department)])
    store.documents.register(Address, foreign_keys=[ForeignKey("person_id", Person)])
    department, async_department = Department(), Department()
    employee = Employee(department_id=department.id)
    async with store, store.lightweight_session() as session:
        # What they refer to comes last.
        session.store(Address(person_id=employee.id))
        session.store(employee, Employee(department_id=async_department.id))
        session.store(department, async_department)
        await session.save_changes()
        assert await session.query(Employee).count() == 2


@marks("SelfForeignKeyBugs", "unitofwork_sort_doesnt_break_self_foreign_keys")
async def test_documents_that_refer_to_their_own_type(make: Callable[..., DocumentStore]) -> None:
    store = make()
    store.documents.register(Folder, foreign_keys=[ForeignKey("parent_id", Folder)])
    store.documents.register(File, foreign_keys=[ForeignKey("folder_id", Folder)])
    async with store, store.lightweight_session() as session:
        for _ in range(5):
            folder = Folder()
            inside = Folder(parent_id=folder.id)
            session.store(folder)
            session.store(inside)
            session.store(*(File(folder_id=inside.id) for _ in range(5)))
        await session.save_changes()
        assert await session.query(File).count() == 25


@marks(
    "foreign_key_regressions",
    "the_schema_applies_at_the_real_identifier_limit_with_the_generated_name",
    "a_generated_name_over_the_identifier_limit_is_shortened_rather_than_refused",
)
async def test_long_names_of_foreign_keys(make: Callable[..., DocumentStore]) -> None:
    store = make()
    for model in (VeryLongDocumentNameThatSaysEverythingAboutTheThing, VeryLongDocumentNameDetails):
        keys = [
            ForeignKey(
                "very_long_document_name_that_says_everything_id", VeryLongDocumentNameThatSaysEverythingAboutTheThing
            )
        ]
        store.documents.register(
            model, tenancy=TenancyStyle.CONJOINED, foreign_keys=keys if model is VeryLongDocumentNameDetails else ()
        )
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()


@marks("tenant_id_style_is_applied_at_every_boundary", "bulk_insert_event_stream_stamps_the_corrected_tenant_id")
@marks("tenant_id_style_on_admin_operations", "rebuild_single_stream_by_key_uses_the_corrected_tenant_id")
async def test_tenants_in_another_case(make: Callable[..., DocumentStore]) -> None:
    store = make(
        tenancy=TenancyStyle.CONJOINED,
        tenant_id_style=TenantIdStyle.FORCE_LOWER_CASE,
        stream_identity=StreamIdentity.STRING,
    )
    store.projections.snapshot(Ledger, SnapshotLifecycle.INLINE)
    async with store:
        await store.bulk_insert_streams([NewStream(id="book", events=[Recorded(), Recorded()])], tenant="LOUD")
        await store.rebuild_single_stream(Ledger, "book", tenant="Loud")
        async with store.query_session(tenant="loud") as session:
            assert {event.tenant_id for event in await session.events.fetch_stream("book")} == {"loud"}
            assert await session.load(Ledger, "book") == Ledger(id="book", count=2)


@marks("cursor_paging_with_nullable_keys", "pages_through_every_row_with_a_nullable_string_leading_key")
@marks(
    "cursor_paging_with_fluent_identity",
    "pages_through_all_documents_when_terminal_ordering_is_the_configured_identity",
)
@pytest.mark.parametrize("descending", [False, True])
async def test_paging_over_missing_values(make: Callable[..., DocumentStore], *, descending: bool) -> None:
    n = fields(Named)
    documents = [Named(name=name) for name in (None, "b", None, "a", "a", None, "c")]
    async with make() as store, store.lightweight_session() as session:
        session.store(*documents)
        await session.save_changes()

        def ordered() -> Query[Named]:
            query = session.query(Named)
            return query.order_by(n.name.desc(), n.id.desc()) if descending else query.order_by(n.name, n.id)

        found: list[Named] = []
        cursor: str | None = None
        for _ in range(len(documents)):
            page = await ordered().page_after(cursor, 2)
            found.extend(page.items)
            if (cursor := page.next_cursor) is None:
                break
        assert found == await ordered().to_list()
        assert len(found) == len(documents)


@marks(
    "document_identity_shared_store_regressions",
    "cannot_overwrite_when_the_second_object_is_not_loaded_through_the_session_first",
)
async def test_overwriting_without_having_loaded(make: Callable[..., DocumentStore]) -> None:
    store = make()
    store.documents.register(Named, concurrency=Concurrency.OPTIMISTIC)
    document_id = uuid4()
    async with store:
        for attempt in range(2):
            async with store.lightweight_session() as session:
                session.store(Named(id=document_id))
                if attempt:
                    with pytest.raises(ConcurrencyError):
                        await session.save_changes()
                else:
                    await session.save_changes()


@marks("index_regressions", "not_public_schema")
async def test_ngrams_in_a_schema_of_their_own(make: Callable[..., DocumentStore]) -> None:
    store = make()
    store.documents.register(Named, schema=f"other_{uuid4().hex}", indexes=[NgramIndex("name")])
    async with store, store.lightweight_session() as session:
        session.store(Named(name="This is something i would like to find using NGRAM"))
        await session.save_changes()
        assert await session.query(Named).where(fields(Named).name.ngram_search("ing")).count() == 1


@marks("duplicated_field_regressions", "subclass_filter_on_a_deeper_nested_duplicated_field_uses_the_column")
async def test_a_column_for_a_deep_field_of_a_subclass(make: Callable[..., DocumentStore]) -> None:
    store = make()
    store.documents.register(Base, subclasses=[Sub], duplicated=[Duplicate("inner.deepest.name")])
    async with store, store.lightweight_session() as session:
        session.store(Base(), Sub(inner=Deep(deepest=Deepest(name="a"))), Sub())
        await session.save_changes()
        query = session.query(Sub).where(fields(Sub).inner.deepest.name == "a")
        assert await query.count() == 1
        text = str(await query.to_command())
        assert "inner_deepest_name" in text
        assert "'Inner'" not in text


@marks("date_only_ids", "nothing_depends_on_the_session_date_style")
@pytest.mark.parametrize("style", ["German,DMY", "SQL,MDY"])
async def test_dates_in_another_style(marten_databases: MartenDatabases, style: str) -> None:
    settings = conninfo_to_dict(marten_databases.empty())
    own = " ".join(filter(None, [str(settings.get("options") or ""), f"-c DateStyle={style}"]))
    options = StoreOptions(schema=f"again_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    day = date(2031, 7, 4)
    async with DocumentStore(make_conninfo(marten_databases.empty(), options=own), options) as store:
        async with store.lightweight_session() as session:
            session.store(DailySales(id=day, total=4))
            await session.save_changes()
        async with store.query_session() as session:
            assert await session.load(DailySales, day) == DailySales(id=day, total=4)
            assert await session.load_many(DailySales, [day]) == [DailySales(id=day, total=4)]
            metadata = await session.metadata_for(DailySales(id=day))
            assert metadata is not None
            assert metadata.last_modified is not None
            assert abs((datetime.now(UTC) - metadata.last_modified).total_seconds()) < 60


@marks("optimistic_concurrency_policy_samples", "version_for")
async def test_versions_that_a_session_knows(make: Callable[..., DocumentStore]) -> None:
    store = make()
    store.documents.register(Named, concurrency=Concurrency.OPTIMISTIC)
    async with store:
        document = Named()
        async with store.lightweight_session() as session:
            session.store(document)
            await session.save_changes()
        async with store.lightweight_session() as session:
            loaded = await session.load(Named, document.id)
            assert loaded is not None
            metadata = await session.metadata_for(loaded)
            assert metadata is not None
            assert session.version_for(loaded) == metadata.version
            assert session.version_for(Named()) is None


@marks("full_text_index", "text_search_combined_with_other_query_sample")
async def test_searching_among_others(make: Callable[..., DocumentStore]) -> None:
    class Post(BaseModel):
        id: UUID = Field(default_factory=uuid4)
        english: str = ""
        italian: str = ""
        category: str = ""

    store = make()
    store.documents.register(Post, indexes=[FullTextIndex("english"), FullTextIndex("italian", config="italian")])
    wanted = Post(english="somefilter", category="LifeStyle")
    async with store, store.lightweight_session() as session:
        session.store(
            wanted,
            Post(english="somefilter", category="Other"),
            Post(italian="somefilter", category="LifeStyle"),
        )
        await session.save_changes()
        query = session.query(Post).where(fields(Post).category == "LifeStyle")
        assert await query.where(text_search(fields(Post), "somefilter")).to_list() == [wanted]


@marks(
    "soft_deletes_with_partitioning",
    "throw_not_supported_when_trying_to_query_against_non_soft_deleted_docs_1",
    "throw_not_supported_when_trying_to_query_against_non_soft_deleted_docs_2",
    "throw_not_supported_when_trying_to_query_against_non_soft_deleted_docs_3",
    "throw_not_supported_when_trying_to_query_against_non_soft_deleted_docs_4",
)
async def test_deletions_of_other_documents(make: Callable[..., DocumentStore]) -> None:
    moment = datetime.now(UTC)
    async with make() as store, store.query_session() as session:
        query = session.query(Named)
        asked: list[Callable[[], object]] = [
            lambda: query.deleted_before(moment),
            lambda: query.deleted_since(moment),
            query.include_deleted,
            query.only_deleted,
        ]
        for ask in asked:
            with pytest.raises(ConfigurationError, match="Named"):
                ask()


@marks("conjoined_multi_tenancy_with_partitioning", "cannot_load_by_id_across_tenants")
async def test_ids_of_other_tenants_in_partitions(make: Callable[..., DocumentStore]) -> None:
    store = make(partition_tenants=ListPartitions(Metadata.TENANT_ID, {"red": "red", "blue": "blue"}))
    store.documents.register(Named, tenancy=TenancyStyle.CONJOINED)
    documents = {"red": Named(name="red"), "blue": Named(name="blue")}
    async with store:
        for tenant, document in documents.items():
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(document)
                await session.save_changes()
        for tenant, own in documents.items():
            async with store.query_session(tenant=tenant) as session:
                for document in documents.values():
                    assert await session.load(Named, document.id) == (own if document is own else None)


async def test_an_index_on_a_column_that_was_left_out(make: Callable[..., DocumentStore]) -> None:
    store = make()
    store.documents.register(Named, metadata=False, indexes=[Index(Metadata.CREATED_AT)])
    document = Named()
    async with store, store.lightweight_session() as session:
        session.store(document)
        await session.save_changes()
        metadata = await session.metadata_for(document)
        assert metadata is not None
        assert metadata.created_at is not None
        await store.storage.assert_database_matches_configuration()
