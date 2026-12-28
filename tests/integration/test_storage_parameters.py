"""Storage parameters of tables, and n-grams without accents."""

from collections.abc import Callable
from typing import Any

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    HashPartitions,
    NgramIndex,
    StoreOptions,
    TagStorage,
)
from tests.database import MartenDatabases
from tests.loose import fields

PARAMETERS = "CoreTests.document_table_storage_parameters"
TAGS = "EventSourcingTests.dcb_tag_version_fillfactor"


class Article(BaseModel):
    id: str
    title: str = ""


class Course(RootModel[str]):
    pass


class Opened(BaseModel):
    name: str


def options_of(conninfo: str, table: str) -> list[str]:
    with psycopg.connect(conninfo) as connection:
        rows = connection.execute("select reloptions from pg_class where relname = %s", (table,)).fetchall()
        return rows[0][0] or []


@pytest.fixture
def database(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(None)


@pytest.mark.baseline(
    f"{PARAMETERS}.ddl_contains_the_with_clause",
    f"{PARAMETERS}.ddl_without_parameters_has_no_with_clause",
    f"{PARAMETERS}.applying_the_parameters_leaves_no_delta",
    f"{PARAMETERS}.changing_a_parameter_alters_the_table_and_converges",
    f"{PARAMETERS}.adding_a_parameter_to_an_existing_table_alters_it",
    f"{PARAMETERS}.undeclared_parameters_in_the_database_are_ignored",
)
async def test_storage_parameters(database: str) -> None:
    def store(**parameters: Any) -> DocumentStore:  # noqa: ANN401
        store = DocumentStore(database)
        store.documents.register(Article, storage_parameters=parameters)
        return store

    assert "with (" not in await store().storage.to_database_script()
    script = await store(fillfactor=90, autovacuum_vacuum_scale_factor=0.01).storage.to_database_script()
    assert "with (fillfactor = 90, autovacuum_vacuum_scale_factor = 0.01)" in script

    steps: list[tuple[dict[str, Any], list[str]]] = [
        ({}, []),
        ({"fillfactor": 85}, ["fillfactor=85"]),
        ({"fillfactor": 70, "autovacuum_enabled": False}, ["fillfactor=70", "autovacuum_enabled=false"]),
        ({"autovacuum_enabled": True}, ["fillfactor=70", "autovacuum_enabled=true"]),
    ]
    for number, (parameters, expected) in enumerate(steps):
        storage = store(**parameters).storage
        before = options_of(database, "mt_doc_article") if number else []
        migration = await storage.apply_all_configured_changes_to_database(AutoCreate.CREATE_OR_UPDATE)
        assert migration
        assert options_of(database, "mt_doc_article") == expected
        await storage.assert_database_matches_configuration()
        if number:
            with psycopg.connect(database) as connection:
                connection.execute(migration.rollback_sql.encode())
            assert sorted(options_of(database, "mt_doc_article")) == sorted(before)
            await storage.apply_all_configured_changes_to_database(AutoCreate.CREATE_OR_UPDATE)
    assert not await store().storage.create_migration()


@pytest.mark.baseline(
    f"{TAGS}.unset_by_default_so_an_existing_deployment_sees_no_delta",
    f"{TAGS}.setting_it_reaches_the_table",
    f"{TAGS}.the_schema_is_clean_after_applying_it",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_versions_of_tags(database: str, storage: TagStorage) -> None:
    for factor, expected in ((None, []), (70, ["fillfactor=70"]), (None, ["fillfactor=70"])):
        store = DocumentStore(database, StoreOptions(tag_storage=storage, tag_version_fill_factor=factor))
        store.events.register(Opened)
        store.events.register_tag(Course, "course")
        await store.storage.apply_all_configured_changes_to_database(AutoCreate.CREATE_OR_UPDATE)
        assert options_of(database, "mt_dcb_tag_version") == expected
        await store.storage.assert_database_matches_configuration()


def test_wrong_parameters() -> None:
    def register(name: str, value: Any, **settings: Any) -> None:  # noqa: ANN401
        DocumentStore("").documents.register(Article, storage_parameters={name: value}, **settings)

    wrong: list[Callable[[], object]] = [
        lambda: register("fillfactor", 5),
        lambda: register("fillfactor", "90)"),
        lambda: register("toast.autovacuum_enabled", value=False),
        lambda: register("fillfactor", 90, partition_by=HashPartitions("title", ["one", "two"])),
        lambda: StoreOptions(tag_version_fill_factor=101),
    ]
    for attempt in wrong:
        with pytest.raises(ConfigurationError):
            attempt()


@pytest.mark.baseline(
    "DocumentDbTests.NgramSearchTests.ngram_search_uses_the_index_when_unaccent_is_enabled",
    "DocumentDbTests.NgramSearchTests.test_ngram_when_using_non_ascii_characters",
    "DocumentDbTests.NgramRankTests.can_order_by_ngram_rank",
    "DocumentDbTests.NgramRankTests.order_by_ngram_rank_with_select",
)
async def test_ngrams_without_accents(database: str) -> None:
    a = fields(Article)
    titles = ["Crème brûlée", "Creme", "crème crème brulee brulee", "Bread"]
    for folded in (False, True, False):
        options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, ngrams_without_accents=folded)
        async with DocumentStore(database, options) as store:
            store.documents.register(Article, indexes=[NgramIndex("title")])
            async with store.lightweight_session() as session:
                session.store(*(Article(id=str(number), title=title) for number, title in enumerate(titles)))
                await session.save_changes()
                match = a.title.ngram_search("creme brulee")
                query = session.query(Article).where(match).order_by(match.rank.desc(), a.id)
                assert await query.select(a.id).to_list() == (["0", "2"] if folded else [])
                assert await session.query(Article).where(a.title.ngram_search("brûl")).count() == (2 if folded else 1)
            await store.storage.assert_database_matches_configuration()
            with psycopg.connect(database) as connection:
                [[definition]] = connection.execute(
                    "select indexdef from pg_indexes where indexname = 'mt_doc_article_idx_ngram_title'"
                ).fetchall()
                assert str(folded).lower() in definition
