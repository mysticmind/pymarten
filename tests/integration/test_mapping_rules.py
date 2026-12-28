"""Names, columns and indexes of document types. From ``DocumentDbTests``."""

import json
from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Casing,
    ConfigurationError,
    DocumentStore,
    FullTextIndex,
    Index,
    JsonOptions,
    NgramIndex,
    Query,
    QuerySession,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases

MAPPING = "DocumentDbTests.DocumentMappingTests"
FULL_TEXT = "DocumentDbTests.full_text_index"
PLANS = "DocumentDbTests.query_plans"
NONE = UUID(int=0)


class Inner(BaseModel):
    number: int = 0


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    first_name: str = ""
    last_name: str = ""
    flag: bool = False
    inner: Inner = Inner()


u = fields(User)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"mapping_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(conninfo, options) as store:
        yield store


async def definitions(conninfo: str, store: DocumentStore, table: str = "mt_doc_user") -> list[str]:
    query = "select indexdef from pg_indexes where schemaname = %s and tablename = %s order by indexname"
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        rows = await connection.execute(query, (store.options.schema, table))
        return [text.replace(f"{store.options.schema}.", "") for (text,) in await rows.fetchall()]


@pytest.mark.baseline(
    f"{MAPPING}.default_table_name_2",
    f"{MAPPING}.default_table_name_on_overriden_schema",
    f"{MAPPING}.default_table_name_with_schema",
    "DocumentDbTests.configuring_the_document_type_alias.document_alias_can_be_overridden_with_the_marten_registry",
)
def test_names_of_tables(conninfo: str) -> None:
    def location(options: StoreOptions, **settings: str) -> tuple[str, str]:
        store = DocumentStore(conninfo, options)
        store.documents.register(User, alias=settings.get("alias"), schema=settings.get("schema"))
        return store.documents.mapping_for(User).location

    assert location(StoreOptions()) == ("public", "mt_doc_user")
    assert location(StoreOptions(schema="other")) == ("other", "mt_doc_user")
    assert location(StoreOptions(), schema="other") == ("other", "mt_doc_user")
    assert location(StoreOptions(), alias="folks") == ("public", "mt_doc_folks")


@pytest.mark.baseline(
    f"{MAPPING}.duplicate_field_needs_to_be_idempotent_for_single_member",
    f"{MAPPING}.duplicate_field_needs_to_be_idempotent_for_deep_members",
    f"{MAPPING}.get_the_sql_locator_for_the_Id_member",
    f"{MAPPING}.default_PrimaryKeyTenancyOrdering_mode",
    "DocumentDbTests.MartenRegistryTests.picks_up_searchable_on_field",
)
async def test_columns(conninfo: str) -> None:
    options = StoreOptions(
        schema=f"columns_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(conninfo, options) as store, store.query_session(tenant="a") as session:
        store.documents.register(User, duplicated=["first_name", "inner.number", "first_name", "inner.number"])
        query = session.query(User).where(u.id == NONE, u.first_name == "a", u.inner.number == 1)
        command = await query.to_command()
        assert "d.id = " in command.sql
        assert "d.first_name = " in command.sql
        assert "d.inner_number = " in command.sql
        assert await query.to_list() == []
        [key] = [each for each in await definitions(conninfo, store) if "UNIQUE" in each]
        assert "(tenant_id, id)" in key


@pytest.mark.baseline(
    "DocumentDbTests.unique_indexes.unique_index_without_any_property_should_not_add_unique_index",
    "DocumentDbTests.NgramSearchTests.test_ngram_search_throws_exception_on_computed_prop_value",
)
def test_indexes_need_fields(conninfo: str) -> None:
    for make in (lambda: Index(unique=True), lambda: NgramIndex(""), lambda: Index("nothing")):
        store = DocumentStore(conninfo)
        with pytest.raises((ConfigurationError, TypeError)):
            store.documents.register(User, indexes=[make()])


@pytest.mark.baseline(
    "DocumentDbTests.computed_indexes.create_multi_property_index_with_complex_expression",
    f"{FULL_TEXT}.creating_a_full_text_index_with_single_member_should_create_the_index_without_regConfig_in_indexname_and_member_selectors",
    f"{FULL_TEXT}.creating_a_full_text_index_with_multiple_members_should_create_the_index_without_regConfig_in_indexname_and_members_selectors",
    f"{FULL_TEXT}.creating_a_full_text_index_with_multiple_members_and_custom_configuration_should_create_the_index_with_custom_configuration_and_members_selectors",
)
async def test_indexes_of_several_fields(conninfo: str, store: DocumentStore) -> None:
    store.documents.register(
        User,
        indexes=[
            Index("first_name", "flag"),
            FullTextIndex("first_name"),
            FullTextIndex("first_name", "last_name", name="both_names"),
            FullTextIndex("first_name", "last_name", config="italian", name="italian_names"),
        ],
    )
    await store.storage.apply_all_configured_changes_to_database()
    found = await definitions(conninfo, store)
    [two] = [each for each in found if "btree" in each and "Flag" in each]
    assert "'FirstName'" in two
    [one, both, italian] = sorted(
        (each for each in found if "to_tsvector" in each), key=lambda e: ("LastName" in e, "italian" in e)
    )
    assert "mt_doc_user_idx_fts" in one
    assert "'english'" in one
    assert "INDEX both_names " in both
    assert "'english'" in both
    assert "'italian'" in italian
    assert (await store.storage.create_migration()).update_sql == ""


def with_name(session: QuerySession, name: str) -> Query[User]:
    """What .NET calls a query plan is a function here."""
    return session.query(User).where(u.last_name == name).order_by(u.first_name)


@pytest.mark.baseline(
    f"{PLANS}.query_by_query_plan",
    f"{PLANS}.use_as_batch",
    "DocumentDbTests.query_by_sql.stream_query_by_one_parameter",
    "DocumentDbTests.querying_regressions.a_plain_predicate_still_gets_where",
    "DocumentDbTests.cursor_paging_tests.items_json_is_byte_identical_to_stream_many",
)
async def test_queries_that_are_used_again(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        users = [
            User(first_name=first, last_name=last)
            for first, last in (("Jeremy", "Miller"), ("Lindsey", "Miller"), ("Max", "Miller"), ("Frank", "Zombo"))
        ]
        session.store(*users)
        await session.save_changes()
        assert await with_name(session, "Miller").to_list() == users[:3]
        both = await session.batch(with_name(session, "Miller").to_list(), with_name(session, "Zombo").to_list())
        assert both == (users[:3], users[3:])
        for sql in (t"data ->> 'LastName' = {'Zombo'}", t"where data ->> 'LastName' = {'Zombo'}"):
            assert await session.query_sql(User, sql) == users[3:]
        query = session.query(User).order_by(u.first_name, u.id)
        page = await query.json().page_after(None, 3)
        assert json.loads(f"[{','.join(page.items)}]") == json.loads(await query.limit(3).json().to_text())


@pytest.mark.baseline("DocumentDbTests.auto_assign_missing_guid_ids_Tests.should_auto_assign")
async def test_missing_ids(store: DocumentStore) -> None:
    class Note(BaseModel):
        id: UUID | None = None

    class Zero(BaseModel):
        id: UUID = NONE

    async with store.lightweight_session() as session:
        note, zero = Note(), Zero()
        session.store(note, zero)
        assert note.id is not None
        assert note.id != NONE
        assert zero.id != NONE


@pytest.mark.baseline(
    "DocumentDbTests.duplicate_document_type_alias_detection.throw_ambigous_alias_exception_when_you_have_duplicate_document_aliases"
)
async def test_two_types_with_one_name(store: DocumentStore) -> None:
    other = type("User", (BaseModel,), {"__annotations__": {"id": UUID}})
    async with store.query_session() as session:
        assert await session.query(User).to_list() == []
        with pytest.raises(ConfigurationError, match="user"):
            await session.query(other).to_list()


@pytest.mark.parametrize("casing", Casing)
async def test_columns_do_not_depend_on_the_casing(conninfo: str, casing: Casing) -> None:
    options = StoreOptions(
        schema=f"casing_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=JsonOptions(casing=casing)
    )
    async with DocumentStore(conninfo, options) as store, store.lightweight_session() as session:
        store.documents.register(User, duplicated=["first_name", "inner.number"])
        user = User(first_name="a", inner=Inner(number=3))
        session.store(user)
        await session.save_changes()
        assert await session.query(User).where(u.first_name == "a", u.inner.number == 3).to_list() == [user]
        assert any("(first_name)" in each for each in await definitions(conninfo, store))
