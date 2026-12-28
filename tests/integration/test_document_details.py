"""Things that once went wrong in Marten: with odd columns, subclasses, words in lists, and lost connections."""

import asyncio
from abc import ABC
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from enum import Enum
from uuid import UUID, uuid4, uuid7

import psycopg
import pytest
from psycopg_pool import PoolTimeout
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    BulkInsertMode,
    Casing,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    Duplicate,
    EnumStorage,
    FullTextIndex,
    Index,
    JsonOptions,
    Metadata,
    NgramIndex,
    RangePartitions,
    StoreOptions,
    TenancyStyle,
    TenantIdStyle,
    text_search,
)
from tests.compliance.test_batches import Proxy
from tests.database import MartenDatabases
from tests.loose import fields

PROJECT = "DocumentDbTests"


def marks(group: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{PROJECT}.{group}.{name}" for name in names))


class Color(Enum):
    RED = 0
    BLUE = 1


class Inner(BaseModel):
    color: Color | None = None
    names: list[str] = []


class Article(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    data: str = ""
    title: str = ""
    words: list[str] = []
    color: Color | None = None
    inner: Inner | None = None
    is_true: bool = False
    seen: datetime | None = None


class Numbered(BaseModel):
    id: int = 0
    number: int = 0


class Storage(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    version: UUID | None = None
    notes: str = ""


class RemoteStorage(Storage):
    endpoint: str = ""


class Policy(BaseModel, ABC):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class LinuxPolicy(Policy):
    pass


class WindowsPolicy(Policy):
    pass


a = fields(Article)


@pytest.fixture(params=EnumStorage)
def options(request: pytest.FixtureRequest) -> StoreOptions:
    json = JsonOptions(casing=Casing.CAMEL, enums=request.param)
    return StoreOptions(schema=f"details_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=json)


@pytest.fixture
async def store(marten_databases: MartenDatabases, options: StoreOptions) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


async def save(store: DocumentStore, *documents: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.store(*documents)
        await session.save_changes()


@marks("Bug_2018_fts_string_list", "can_do_index_with_full_text_search")
@marks(
    "Bug_5314_fts_json_key_rewritten",
    "the_json_key_is_not_rebased_onto_the_table_alias",
    "can_search_on_a_member_whose_serialized_name_contains_data",
)
@marks("full_text_rank_ordering", "ranking_works_over_an_unweighted_index")
@pytest.mark.parametrize("duplicated", [[], ["words", "title"]])
async def test_words_of_several_fields(store: DocumentStore, duplicated: list[str]) -> None:
    store.documents.register(Article, duplicated=duplicated, indexes=[FullTextIndex("data", "title", "words")])
    first = Article(data="kangaroo", title="irrelevant")
    second = Article(data="irrelevant", title="kangaroo", words=["kangaroo", "very long"])
    await save(store, first, second)
    await store.storage.assert_database_matches_configuration()
    async with store.query_session() as session:
        match = text_search(a, "kangaroo")
        assert await session.query(Article).where(match).order_by(match.rank.desc()).to_list() == [second, first]
        assert await session.query(Article).where(text_search(a, "long")).to_list() == [second]


@marks("index_regressions", "can_create_the_index", "use_same_syntax_as_query", "default_bug_context_schema", "save")
@marks("NgramSearchTests", "test_ngram_search_throws_exception_on_doc_target")
async def test_parts_of_words(store: DocumentStore) -> None:
    store.documents.register(Article, indexes=[NgramIndex("title")])
    await save(store, article := Article(title="This is something to find"), Article(title="else"))
    async with store.query_session() as session:
        assert await session.query(Article).where(a.title.ngram_search("ing")).to_list() == [article]
    with pytest.raises((ConfigurationError, AttributeError)):
        a.ngram_search("ing")


@marks(
    "duplicated_field",
    "use_the_default_pg_type_for_the_member_type_if_not_overridden",
    "creates_btree_index_for_the_member",
    "duplicate_and_search_off_of_deep_accessor_by_enum",
    "Bug_1931_duplicated_deep_enum_field_with_string_storage",
    "Bug_1931_duplicated_deep_enum_field_with_int_storage",
)
@marks(
    "duplicated_field_regressions",
    "when_enum_is_null_due_to_nullable_type",
    "when_string_enum_is_null_due_to_nullable_type",
    "when_string_enum_is_null_due_to_nesting",
)
@marks("document_storage_regressions", "can_canonicize_bool")
@marks("schema_migration_regressions", "override_the_db_type_with_fluent_interface")
@marks(
    "DocumentMappingTests",
    "use_the_default_pg_type_for_the_member_type_if_not_overridden",
    "enum_storage_should_be_taken_from_store_options",
    "duplicated_field_enum_storage_should_be_taken_from_store_options_enum_storage_by_default",
)
async def test_columns(marten_databases: MartenDatabases, store: DocumentStore) -> None:
    store.documents.register(
        Article, duplicated=["color", "inner.color", Duplicate("is_true", type="bool"), Duplicate("title", type="text")]
    )
    blue = Article(color=Color.BLUE, inner=Inner(color=Color.BLUE), is_true=True)
    plain, nested = Article(), Article(inner=Inner())
    await save(store, blue, plain, nested)
    await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()
    async with store.query_session() as session:
        for condition in (a.color == Color.BLUE, a.inner.color == Color.BLUE, a.is_true):
            assert await session.query(Article).where(condition).to_list() == [blue]
        for condition in (a.color == None, a.inner.color == None):  # noqa: E711
            assert await session.query(Article).where(condition).count() == 2
    async with await psycopg.AsyncConnection.connect(marten_databases.empty()) as connection:
        rows = await connection.execute(
            "select attname, format_type(atttypid, atttypmod) from pg_attribute where attrelid = %s::regclass",
            (f"{store.options.schema}.mt_doc_article",),
        )
        types: dict[str, str] = dict(await rows.fetchall())
        rows = await connection.execute(
            "select indexname from pg_indexes where schemaname = %s", (store.options.schema,)
        )
        indexes = {name for (name,) in await rows.fetchall()}
    enum = "character varying" if store.options.json.enums is EnumStorage.STRING else "integer"
    assert (types["color"], types["inner_color"], types["is_true"], types["title"]) == (enum, enum, "boolean", "text")
    assert {"mt_doc_article_idx_color", "mt_doc_article_idx_inner_color"} <= indexes


@marks("delete_many_documents_by_query", "delete_where_with_sub_collection_querying")
@marks("querying_regressions", "should_be_able_to_select_nested_objects")
async def test_what_is_nested(store: DocumentStore) -> None:
    kept, gone = Article(inner=Inner(names=["a"])), Article(inner=Inner(names=["b", "c"], color=Color.RED))
    await save(store, kept, gone)
    async with store.lightweight_session() as session:
        query = session.query(Article).where(a.id == gone.id)
        assert await query.select(a.inner).to_list() == [gone.inner]
        session.delete_where(Article, a.inner.names.any(lambda name: name == "c"))
        await session.save_changes()
        assert await session.query(Article).to_list() == [kept]


@marks("Bug_964_optimistic_concurrency_with_subclass", "should_Throw_ConcurrencyException")
async def test_the_version_of_a_subclass(store: DocumentStore) -> None:
    store.documents.register(Storage, subclasses=[RemoteStorage], concurrency=Concurrency.OPTIMISTIC, gin_index=True)
    await save(store, remote := RemoteStorage(notes="some", endpoint="localhost"))
    async with store.lightweight_session() as session:
        session.update_expected_version(RemoteStorage(id=remote.id, notes="other"), uuid7())
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


@marks(
    "end_to_end_document_hierarchy_with_interface_tests",
    "persists_subclass",
    "query_for_only_a_subclass_with_string_where_clause",
    "query_for_only_a_subclass_with_where_clause",
)
@marks("DocumentMappingTests", "is_hierarchy_always_true_for_abstract_type", "is_hierarchy_always_true_for_interface")
async def test_an_abstract_base_class(store: DocumentStore) -> None:
    store.documents.register(Policy, subclasses=[LinuxPolicy, WindowsPolicy])
    linux, windows = LinuxPolicy(name="same"), WindowsPolicy(name="same")
    await save(store, linux, windows)
    async with store.query_session() as session:
        assert await session.load(Policy, linux.id) == linux
        assert await session.query(LinuxPolicy).where(fields(LinuxPolicy).name == "same").to_list() == [linux]
        assert await session.query_sql(WindowsPolicy, t"where data ->> 'name' = {'same'}") == [windows]


@marks(
    "sequential_guid_ids_sort_after_existing_ids",
    "new_document_ids_sort_in_creation_order_in_postgresql_and_after_a_version_7_id",
)
async def test_new_ids_come_after_old_ones(store: DocumentStore) -> None:
    class Ticket(BaseModel):
        id: UUID | None = None
        number: int

    older = uuid7()
    await save(store, *(Ticket(number=number) for number in range(50)))
    t = fields(Ticket)
    async with store.query_session() as session:
        assert await session.query(Ticket).where(t.id > older).order_by(t.id).select(t.number).to_list() == [*range(50)]


@marks("Bug_5784_hilo_allocation_survives_an_outage", "a_new_id_can_be_allocated_once_the_database_is_back")
async def test_numeric_ids_after_an_outage(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    proxy = Proxy(marten_databases.empty())
    async with proxy as conninfo, DocumentStore(conninfo, options) as store:
        await store.storage.apply_all_configured_changes_to_database()
        store.documents.mapping_for(Numbered)
        await proxy.go_down()
        with pytest.raises((psycopg.OperationalError, PoolTimeout)):
            await save(store, Numbered())
        await proxy.come_back()
        await save(store, document := Numbered())
        assert document.id > 0
        async with store.query_session() as session:
            assert await session.query(Numbered).to_list() == [document]


@marks("mt_get_next_hi_under_contention", "a_call_blocked_behind_another_gets_the_next_hi_instead_of_failing")
@marks("mt_get_next_hi_under_contention", "concurrent_first_calls_for_a_new_entity_both_get_a_hi")
@marks("Bug_1872_concurrent_creation_of_document_mappings", "try_to_make_it_crash")
async def test_many_processes_start_together(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    async def start() -> int:
        async with DocumentStore(marten_databases.empty(), options) as store:
            await save(store, document := Numbered())
            return document.id

    ids = await asyncio.gather(*(start() for _ in range(8)))
    assert sorted(ids) == [1 + 1000 * block for block in range(8)]


@marks(
    "bulk_insert_regressions",
    "can_bulk_insert",
    "bulk_insert_ignore_duplicates_with_range_partitioned_table",
    "bulk_insert_overwrite_with_range_partitioned_table",
)
@marks("bulk_loading_Tests", "store_multiple_types_of_documents_at_one_time")
@marks("document_identity_shared_store_regressions", "does_indeed_assign_the_id_during_bulk_insert")
@marks("schema_migration_regressions", "WhenCustomTableIsUsedInABatchWithOtherDocumentResetAllShouldWork")
async def test_bulk_loads_into_partitions(store: DocumentStore) -> None:
    ranges = RangePartitions("number", {"low": (0, 100), "high": (100, 200)})
    store.documents.register(Numbered, partition_by=ranges)
    documents = [Numbered(number=number) for number in range(50, 150)]
    await store.bulk_insert([*documents, Article(title="too")])
    assert len({document.id for document in documents} - {0}) == 100
    changed = [Numbered(id=documents[0].id, number=51), Numbered(id=9999, number=1)]
    n = fields(Numbered)
    async with store.query_session() as session:
        await store.bulk_insert(changed, BulkInsertMode.IGNORE_DUPLICATES)
        assert await session.query(Numbered).count() == 101
        assert await session.query(Numbered).where(n.id == documents[0].id).select(n.number).one() == 50
        await store.bulk_insert(changed, BulkInsertMode.OVERWRITE_EXISTING)
        assert await session.query(Numbered).where(n.id == documents[0].id).select(n.number).one() == 51
        assert await session.query(Article).count() == 1
        await store.reset_all_data()
        assert await session.query(Numbered).count() == 0


@marks("Bug_6187_created_at_index_enables_the_column", "the_fluent_index_enables_the_column_it_indexes")
@marks("created_timestamp_queries", "creates_btree_index_for_mt_created_at")
@marks("last_modified_queries", "creates_btree_index_for_mt_last_modified")
async def test_when_documents_were_created(store: DocumentStore) -> None:
    store.documents.register(Article, indexes=[Index(Metadata.CREATED_AT), Index(Metadata.LAST_MODIFIED)])
    before = datetime.now(UTC)
    await save(store, article := Article())
    await store.storage.assert_database_matches_configuration()
    async with store.query_session() as session:
        for query in (session.query(Article).created_since(before), session.query(Article).modified_since(before)):
            assert await query.to_list() == [article]
        found = await session.metadata_for(article)
        assert found is not None
        assert found.created_at is not None


@marks("mixed_single_and_conjoined_tenancy", "load_single_tenanted_document_from_tenanted_session")
@marks("conjoined_multi_tenancy", "store_document_marked_with_single_tenant_attribute")
@marks("Bug_6417_metadata_for_conjoined_tenant", "metadata_for_async_returns_the_sessions_own_tenant_row")
async def test_types_with_tenants_and_without(marten_databases: MartenDatabases) -> None:
    chosen = StoreOptions(
        schema=f"details_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        tenant_id_style=TenantIdStyle.FORCE_LOWER_CASE,
    )
    async with DocumentStore(marten_databases.empty(), chosen) as store:
        store.documents.register(Numbered, tenancy=TenancyStyle.SINGLE)
        article, numbered = Article(), Numbered(number=7)
        for tenant in ("ONE", "two"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(article, numbered)
                await session.save_changes()
                found = await session.metadata_for(article)
                assert found is not None
                assert found.tenant_id == tenant.lower()
        async with store.query_session(tenant="three") as query:
            assert await query.load(Numbered, numbered.id) == numbered
            assert await query.load(Article, article.id) is None
