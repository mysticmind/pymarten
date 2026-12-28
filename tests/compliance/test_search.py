"""Searches for text, and the indexes for them and for other conditions."""

import logging
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa
from psycopg import AsyncConnection, sql
from psycopg.rows import scalar_row
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentStore,
    FullTextIndex,
    GinIndex,
    Index,
    IndexCasing,
    IndexMethod,
    Metadata,
    NgramIndex,
    StoreOptions,
    TenancyStyle,
    TextSearch,
    TextWeight,
    text_search,
)
from pymarten.documents.indexes import DocumentIndex
from pymarten.documents.query import table_clause
from tests.compliance.widgets import persist
from tests.database import MartenDatabases
from tests.loose import fields


class Author(BaseModel):
    name: str = ""


class Article(BaseModel):
    id: str
    title: str = ""
    body: str = ""
    italian: str | None = None
    likes: int = 0
    author: Author = Author()


class Essay(Article):
    topic: str = ""


a = fields(Article)

ARTICLES = [
    Article(id="1", title="Snow", body="The snow fell on the fields. Snow everywhere.", italian="neve", likes=10),
    Article(id="2", title="Foxes", body="A fox in the snow", italian="le volpi", likes=20),
    Article(id="3", title="Weather", body="Rain, mostly", likes=30, author=Author(name="Snow White")),
]

SEARCHES, NAMES = "LinqTests.full_text_regressions", "LinqTests.full_text_regconfig_sql_injection"
ENGLISH = FullTextIndex({"title": TextWeight.A, "body": TextWeight.B})


async def ids(store: DocumentStore, match: Any) -> list[str]:  # noqa: ANN401
    async with store.query_session() as session:
        return await session.query(Article).where(match).order_by(a.id).select(a.id).to_list()


@pytest.mark.baseline(
    "DocumentDbTests.full_text_index.using_full_text_query_through_query_session",
    "DocumentDbTests.full_text_index.search_in_query_sample",
    "DocumentDbTests.full_text_index.plain_text_search_in_query_sample",
    "DocumentDbTests.full_text_index.phrase_search_in_query_sample",
    "DocumentDbTests.full_text_index.web_search_in_query_sample",
    "DocumentDbTests.full_text_index.should_search_with_store_options_for_specific_members",
    "DocumentDbTests.full_text_index.prefix_search_matches_partial_enum_value_GH_1327",
    "DocumentDbTests.full_text_index.prefix_search_async_convenience_matches_the_linq_form",
    "DocumentDbTests.full_text_index.prefix_search_tolerates_tsquery_operators_in_the_term",
    "DocumentDbTests.full_text_index.prefix_search_with_only_operators_matches_nothing_without_throwing",
)
@pytest.mark.parametrize(
    ("text", "mode", "found"),
    [
        ("snow", TextSearch.WEB, ["1", "2"]),
        ("snow -fox", TextSearch.WEB, ["1"]),
        ('fox or "mostly rain"', TextSearch.WEB, ["2"]),
        ("rain or fox", TextSearch.WEB, ["2", "3"]),
        ("foxes snowing", TextSearch.PLAIN, ["2"]),
        ("fell on the fields", TextSearch.PHRASE, ["1"]),
        ("fields fell", TextSearch.PHRASE, []),
        ("sno fie", TextSearch.PREFIX, ["1"]),
        ("fox & (snow | rain)", TextSearch.RAW, ["2"]),
        # What users type is never an error, except in the syntax of PostgreSQL.
        ("'); drop -- & | ! : \\ \" (", TextSearch.WEB, []),
        ("fox's & | !( :* \\", TextSearch.PREFIX, ["2"]),
        ("100% %s {0}", TextSearch.PLAIN, []),
        ("rain & mos", TextSearch.PREFIX, ["3"]),
        ("rain | mos", TextSearch.PREFIX, ["3"]),
        ("rain ! ( mos )", TextSearch.PREFIX, ["3"]),
        ("& | ! ( ) : *", TextSearch.PREFIX, []),
        ("", TextSearch.PREFIX, []),
    ],
)
async def test_text_search(documents: DocumentStore, text: str, mode: TextSearch, found: list[str]) -> None:
    documents.documents.register(Article, indexes=[ENGLISH])
    await persist(documents, *ARTICLES)
    assert await ids(documents, text_search(a, text, mode=mode)) == found


@pytest.mark.baseline(
    "DocumentDbTests.full_text_rank_ordering.a_title_match_outranks_a_body_match",
    "DocumentDbTests.full_text_rank_ordering.the_search_term_is_parameterized",
    "DocumentDbTests.full_text_rank_ordering.the_rank_uses_the_same_vector_as_the_filter",
    "DocumentDbTests.full_text_rank_ordering.then_by_text_rank_composes_after_another_ordering",
)
async def test_rank(documents: DocumentStore) -> None:
    documents.documents.register(Article, indexes=[ENGLISH])
    title, body = Article(id="title", title="A fox"), Article(id="body", body="A fox and another fox and a third fox")
    await persist(documents, title, body, *ARTICLES)
    match = text_search(a, "fox")
    async with documents.query_session() as session:
        query = session.query(Article).where(match).order_by(match.rank.desc(), a.id)
        assert await query.select(a.id).to_list() == ["2", "title", "body"]
        ranks = await query.select(match.rank).to_list()
        assert ranks == sorted(ranks, reverse=True)
        assert ranks[1] > ranks[2] > 0
        assert await query.where(match.rank > ranks[2]).count() == 2
        by_title = await session.query(Article).where(match).order_by(a.title, match.rank.desc()).to_command()
        assert "'fox'" not in by_title.sql
        assert "fox" in by_title.parameters.values()
        order = by_title.sql.split("ORDER BY ")[1]
        assert order.index("Title") < order.index("ts_rank(")
        vector = by_title.sql.split(" @@ ")[0].split("WHERE ")[1]
        assert "setweight" in vector
        assert f"ts_rank({vector}," in order


@pytest.mark.baseline(
    f"{SEARCHES}.warns_when_an_index_exists_but_none_matches_the_regconfig",
    f"{SEARCHES}.warns_once_per_document_type_and_regconfig",
    f"{SEARCHES}.no_warning_when_the_regconfig_matches_an_index",
    "DocumentDbTests.full_text_index.text_search_with_non_default_regConfig_sample",
    "DocumentDbTests.full_text_index.should_search_with_store_options_with_multipleIndexes",
    "DocumentDbTests.full_text_index.creating_multiple_full_text_index_with_different_regConfigs_and_custom_data_config_should_create_the_indexes_with_different_recConfigs",
)
async def test_other_languages(documents: DocumentStore, caplog: pytest.LogCaptureFixture) -> None:
    documents.documents.register(Article, indexes=[ENGLISH, FullTextIndex("italian", config="italian")])
    await persist(documents, *ARTICLES)
    assert await ids(documents, text_search(a, "volpe", config="italian")) == ["2"]
    assert not caplog.records
    # Without an index for it, all text counts, and there is a warning.
    with caplog.at_level(logging.WARNING):
        match = text_search(a, "white", config="simple")
        async with documents.query_session() as session:
            for _ in range(3):
                found = await session.query(Article).where(match).order_by(match.rank.desc()).to_list()
                assert [article.id for article in found] == ["3"]
    assert len(caplog.records) == 1
    assert "no full-text index with the configuration 'simple', only 'english', 'italian'" in caplog.text


@pytest.mark.baseline(
    f"{SEARCHES}.no_warning_when_the_type_has_no_index_at_all",
    f"{SEARCHES}.no_index_falls_back_to_the_document_body",
)
async def test_without_any_index(documents: DocumentStore, caplog: pytest.LogCaptureFixture) -> None:
    await persist(documents, *ARTICLES)
    assert await ids(documents, text_search(a, "snow")) == ["1", "2", "3"]
    assert not caplog.records


async def test_search_in_a_hierarchy_and_a_join(documents: DocumentStore) -> None:
    documents.documents.register(Article, subclasses=[Essay], indexes=[FullTextIndex("topic")])
    await persist(documents, Essay(id="essay", topic="Foxes", title="same"), Article(id="article", title="same"))
    other = fields(Article, alias="other")
    async with documents.query_session() as session:
        assert await session.query(Article).where(text_search(a, "fox")).count() == 1
        assert await session.query(Essay).where(text_search(fields(Essay), "fox")).count() == 1
        pairs = session.query(Article).join(other, other.title == a.title).where(text_search(other, "fox"))
        assert await pairs.order_by(a.id).select(a.id, other.id).to_list() == [("article", "essay"), ("essay", "essay")]


@pytest.mark.baseline(
    "DocumentDbTests.NgramSearchTests.test_ngram_search_returns_data",
    "DocumentDbTests.NgramSearchTests.test_ngram_on_nested_prop_search_returns_data",
)
async def test_ngrams(documents: DocumentStore) -> None:
    documents.documents.register(Article, indexes=[NgramIndex("title"), NgramIndex("author.name")])
    await persist(documents, *ARTICLES)
    assert await ids(documents, a.title.ngram_search("eath")) == ["3"]
    assert await ids(documents, a.title.ngram_search("xe")) == ["2"]
    assert await ids(documents, a.author.name.ngram_search("ow WH")) == ["3"]
    assert await ids(documents, a.title.ngram_search("xyz")) == []


async def plan(store: DocumentStore, condition: sa.ColumnElement[bool]) -> str:
    """How PostgreSQL would find these articles if reading the whole table were very slow."""
    mapping = store.documents.mapping_for(Article)
    table = table_clause(mapping, store.options.schema)
    async with store.query_session() as session:
        query, values = session._reader.compile(sa.select(sa.literal(1)).select_from(table).where(condition), mapping)
        async with session._connection() as connection:
            await connection.execute("set local enable_seqscan = off")
            cursor = connection.cursor(row_factory=scalar_row)
            await cursor.execute(sql.SQL("explain {}").format(query), values)
            return "\n".join(await cursor.fetchall())


@pytest.mark.baseline(
    "DocumentDbTests.computed_indexes.specify_a_different_mechanism_to_customize_the_index",
)
async def test_postgres_uses_the_indexes(documents: DocumentStore) -> None:
    documents.documents.register(
        Article,
        duplicated=["italian"],
        indexes=[
            ENGLISH,
            FullTextIndex("title", "italian", config="simple", name="for_simple"),
            NgramIndex("title"),
            Index("title", casing=IndexCasing.LOWER, collation="C", name="lower_title"),
            Index("likes", descending=True, where="CAST(data ->> 'Likes' as integer) > 15", name="popular"),
            Index("author.name", method=IndexMethod.HASH, name="by_author"),
            Index(Metadata.CREATED_AT, name="by_creation"),
        ],
    )
    await persist(documents, *ARTICLES)
    for condition, index in (
        (text_search(a, "fox"), "mt_doc_article_idx_fts"),
        (text_search(a, "fox", mode=TextSearch.PREFIX, config="simple"), "for_simple"),
        (a.title.ngram_search("fox"), "mt_doc_article_idx_ngram_title"),
        (a.likes > 15, "popular"),
        (a.author.name == "Snow White", "by_author"),
    ):
        assert index in await plan(documents, condition)


@pytest.mark.baseline(
    "DocumentDbTests.UniqueIndexTests.given_two_documents_with_the_same_value_for_unique_field_with_single_property_when_created_then_throws_exception",
)
async def test_unique(documents: DocumentStore) -> None:
    documents.documents.register(
        Article,
        indexes=[
            Index("title", unique=True, casing=IndexCasing.LOWER),
            Index("italian", unique=True, nulls_distinct=False, where="data ->> 'Title' <> 'Any'"),
        ],
    )
    await persist(documents, Article(id="1", title="Snow"))

    with pytest.raises(DocumentAlreadyExistsError, match="uidx_title"):
        await persist(documents, Article(id="2", title="SNOW", italian="neve"))
    with pytest.raises(DocumentAlreadyExistsError, match="uidx_italian"):
        await persist(documents, Article(id="2", title="Ice"))
    await persist(documents, Article(id="2", title="Any"))


@pytest.mark.parametrize(
    ("indexes", "problem"),
    [
        ([FullTextIndex("likes")], "Article.likes is not text"),
        ([NgramIndex("author")], "Article.author is not text"),
        ([FullTextIndex("missing")], "missing"),
        ([Index("title"), Index("title", casing=IndexCasing.LOWER)], "two indexes of Article are called"),
        ([Index("title", per_tenant=True)], "not multi-tenant"),
        ([Index("title", include=["likes"])], "Article.likes has no column"),
        ([Index(Metadata.DELETED_AT)], "no DELETED_AT to put in an index"),
    ],
)
async def test_mistakes(documents: DocumentStore, indexes: list[DocumentIndex], problem: str) -> None:
    async def register_and_use() -> None:
        documents.documents.register(Article, indexes=indexes)
        await persist(documents, *ARTICLES)

    with pytest.raises(ConfigurationError, match=problem):
        await register_and_use()


@pytest.mark.baseline(
    "DocumentDbTests.weighted_full_text_index.a_uniform_weighting_is_refused",
)
def test_mistakes_in_one_index() -> None:
    with pytest.raises(ConfigurationError, match="either all fields"):
        FullTextIndex("title", {"body": TextWeight.A})
    with pytest.raises(ConfigurationError, match="at least two different"):
        FullTextIndex({"title": TextWeight.A, "body": TextWeight.A})
    with pytest.raises(ConfigurationError, match="cannot be the name of a text search configuration"):
        FullTextIndex("title", config="english'")
    with pytest.raises(ConfigurationError, match="cannot be the name of an index"):
        GinIndex("lines", name="x; drop table y")
    with pytest.raises(ConfigurationError, match="cannot be unique"):
        Index("title", unique=True, method=IndexMethod.HASH)


@pytest.mark.baseline(
    f"{SEARCHES}.distinct_reg_configs_disambiguate",
    f"{SEARCHES}.a_single_index_still_resolves",
    f"{NAMES}.accepts_known_safe_regConfig_values",
    f"{NAMES}.ordering_accepts_known_safe_regConfig_values",
)
async def test_the_configuration_chooses_the_index(documents: DocumentStore) -> None:
    indexes = [FullTextIndex("title"), FullTextIndex("body", config="simple")]
    documents.documents.register(Article, indexes=indexes)
    await persist(documents, Article(id="1", title="hi", body="low"), Article(id="2", title="low", body="hi"))
    for config, found in (
        ("english", ["1"]),
        ("simple", ["2"]),
        ("french", ["1", "2"]),
        ("pg_catalog.english", ["1", "2"]),
    ):
        match = text_search(a, "hi", config=config)
        assert await ids(documents, match) == found
        async with documents.query_session() as session:
            ranked = session.query(Article).where(match).order_by(match.rank, a.id)
            assert [article.id for article in await ranked.to_list()] == found


@pytest.mark.baseline(
    f"{NAMES}.rejects_injection_payloads_in_regConfig",
    f"{NAMES}.rejects_injection_payloads_in_ordering_regConfig",
    f"{NAMES}.rejects_the_reported_order_by_subquery_payload",
)
@pytest.mark.parametrize(
    "config",
    [
        "english') or true --",
        "english'; drop table mt_doc_article; --",
        "english', (select version())) --",
        "english\n",
        'a"b',
        "a b",
        "",
    ],
)
def test_configurations_are_names(config: str) -> None:
    with pytest.raises(ConfigurationError, match="cannot be the name of a text search configuration"):
        text_search(a, "fox", config=config)


@pytest.mark.baseline(
    f"{SEARCHES}.two_explicitly_named_indexes_sharing_a_regconfig_are_refused_at_query_time",
    "DocumentDbTests.NgramSearchTests.test_ngram_search_throws_exception_on_non_string_prop",
)
async def test_mistakes_in_searches(documents: DocumentStore) -> None:
    documents.documents.register(Article, indexes=[FullTextIndex("title"), FullTextIndex("body", name="second")])
    with pytest.raises(ConfigurationError, match="cannot be the name of a text search configuration"):
        text_search(a, "fox", config="english') or true --")
    with pytest.raises(ConfigurationError, match="text_search looks at documents"):
        text_search(a.title, "fox")
    with pytest.raises(ConfigurationError, match="ngram_search looks at text"):
        a.likes.ngram_search("1")
    with pytest.raises(ConfigurationError, match="several full-text indexes with the configuration 'english'"):
        await ids(documents, text_search(a, "fox"))


async def test_the_schema_is_stable(documents: DocumentStore) -> None:
    """Looking again at a table finds nothing to change, however an index was written."""
    documents.documents.register(
        Article,
        indexes=[
            ENGLISH,
            Index("title", "likes", unique=True, nulls_first=True, include=[], fill_factor=70, where="true"),
            NgramIndex("body", name=f"i_{uuid4().hex}"),
            GinIndex("author"),
        ],
    )
    await persist(documents, *ARTICLES)
    await documents.storage.assert_database_matches_configuration()


@pytest.mark.baseline(f"{SEARCHES}.a_second_index_over_different_members_is_not_silently_discarded")
async def test_a_second_index_needs_a_name(documents: DocumentStore) -> None:
    documents.documents.register(Article, indexes=[FullTextIndex("title"), FullTextIndex("body")])
    with pytest.raises(ConfigurationError, match="two indexes of Article are called mt_doc_article_idx_fts"):
        await persist(documents, *ARTICLES)


@pytest.mark.baseline(
    "DocumentDbTests.full_text_index.should_search_with_store_options_default_configuration",
    "DocumentDbTests.full_text_index.should_search_by_tenant_with_tenancy_conjoined",
    "DocumentDbTests.full_text_index.creating_a_full_text_index_should_create_the_index_on_the_table",
    "DocumentDbTests.NgramSearchTests.test_ngram_search_returns_data_using_db_schema",
)
async def test_each_tenant_searches_its_own(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"search_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Article, indexes=[FullTextIndex(), NgramIndex("title")])
        for tenant in ("one", "two"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(Article(id="1", title=f"Snow of {tenant}"), Article(id="2", title="Rain"))
                await session.save_changes()
        for tenant in ("one", "two"):
            async with store.query_session(tenant=tenant) as session:
                for match in (text_search(a, "snow"), a.title.ngram_search("now")):
                    found = await session.query(Article).where(match).to_list()
                    assert [article.title for article in found] == [f"Snow of {tenant}"]


@pytest.mark.baseline(
    "DocumentDbTests.full_text_index.wholedoc_fts_index_comparison_works",
    "DocumentDbTests.full_text_index.fts_index_comparison_must_take_into_account_automatic_cast",
    "DocumentDbTests.full_text_index.multifield_fts_index_comparison_must_take_into_account_automatic_cast",
    "DocumentDbTests.full_text_index.modified_fts_index_comparison_must_generate_drop",
)
async def test_a_changed_index(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(schema=f"search_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)

    async def changes(*indexes: DocumentIndex) -> str:
        async with DocumentStore(marten_databases.empty(), options) as store:
            store.documents.register(Article, indexes=indexes)
            migration = await store.storage.create_migration()
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()
            return "\n".join(migration.updates)

    for index in (FullTextIndex(), FullTextIndex("title"), FullTextIndex("title", "body"), ENGLISH):
        assert "mt_doc_article_idx_fts" in await changes(index)
        assert not await changes(index)
    assert "drop index" in (await changes(FullTextIndex("body"))).lower()


FULL_TEXT = "DocumentDbTests.full_text_index.creating_a_full_text_index_with_custom_data_configuration"


@pytest.mark.baseline(
    f"{FULL_TEXT}_should_create_the_index_without_regConfig_in_indexname_custom_data_configuration",
    f"{FULL_TEXT}_and_custom_regConfig_should_create_the_index_with_custom_regConfig_in_indexname"
    "_custom_data_configuration",
    f"{FULL_TEXT}_and_custom_regConfig_custom_indexName_should_create_the_index_with_custom_indexname"
    "_custom_data_configuration",
)
@pytest.mark.parametrize(
    ("config", "name", "stored_as"),
    [
        ("english", None, "mt_doc_article_idx_fts"),
        ("french", None, "mt_doc_article_french_idx_fts"),
        ("french", "custom_index_name", "custom_index_name"),
    ],
)
async def test_an_index_over_an_expression(
    marten_databases: MartenDatabases, config: str, name: str | None, stored_as: str
) -> None:
    text = "(data ->> 'Title') || ' data ' || coalesce(\"data\" -> 'Author' ->> 'Name', '100% it''s data')"
    options = StoreOptions(schema=f"search_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Article, indexes=[FullTextIndex(sql=text, config=config, name=name)])
        async with store.lightweight_session() as session:
            session.store(*ARTICLES)
            await session.save_changes()
        await store.storage.assert_database_matches_configuration()

        def found(words: str) -> Any:  # noqa: ANN401
            return text_search(a, words, config=config)

        assert await ids(store, found("snow")) == ["1", "3"]  # In the title or the author, but not in the body
        assert await ids(store, found("rain")) == []
        assert await ids(store, found("data")) == ["1", "2", "3"]
        async with store.query_session() as reading:
            other = fields(Article, alias="other")
            pairs = reading.query(Article).join(other, other.id == a.id).where(found("white"))
            assert await pairs.select(a.id, other.id).to_list() == [("3", "3")]
            command, parameters = await reading.query(Article).where(found("snow")).to_command()
        async with await AsyncConnection.connect(marten_databases.empty(), row_factory=scalar_row) as connection:
            await connection.execute("set enable_seqscan = off")
            plan = await (await connection.execute(f"explain {command}".encode(), parameters)).fetchall()
            assert stored_as in "\n".join(plan)


def test_an_index_over_fields_or_an_expression() -> None:
    for wrong in (("title",), "data"), ((), " "):
        with pytest.raises(ConfigurationError, match="not both"):
            FullTextIndex(*wrong[0], sql=wrong[1])
