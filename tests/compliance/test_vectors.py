"""Searches for vectors, and for those together with text. Ports ``DocumentSearchCompliance``."""

import random
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    FullTextIndex,
    SchemaMigrationError,
    StoreOptions,
    TenancyStyle,
    TextSearch,
    VectorDistance,
    VectorIndex,
    fields,
    text_search,
)
from tests.compliance.widgets import persist
from tests.database import MartenDatabases

TOWARDS_ALPHA = [1.0, 0.0, 0.0]


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DocumentSearchCompliance.{name}" for name in names))


class Memory(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    body: str
    scope: str = "wanted"
    embedding: list[float] | None = None


class Excerpt(Memory):
    source: str = ""


class Digest(Memory):
    period: str = ""


m = fields(Memory)

ALPHA = Memory(body="the fox in the snow", embedding=[1, 0, 0])
BRAVO = Memory(body="a fox at dusk", scope="other", embedding=[0.8, 0.6, 0])
CHARLIE = Memory(body="unrelated weather notes", embedding=[0, 0, 1])


@pytest.fixture
async def store(vector_databases: MartenDatabases) -> Any:  # noqa: ANN401
    options = StoreOptions(schema=f"vectors_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(vector_databases.empty(), options) as store:
        store.documents.register(
            Memory,
            subclasses=[Excerpt, Digest],
            soft_deleted=True,
            indexes=[VectorIndex("embedding", dimensions=3), FullTextIndex("body")],
        )
        yield store


@ports(
    "nearest_comes_first_and_the_score_is_a_distance",
    "limit_returns_only_the_nearest_documents",
    "a_search_over_an_empty_document_type_returns_empty",
)
async def test_nearest_first(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        assert await session.query(Memory).vector_search(m.embedding, TOWARDS_ALPHA) == []
        session.store(CHARLIE, BRAVO, ALPHA, Memory(body="without a vector"))
        await session.save_changes()
        found = await session.query(Memory).vector_search(m.embedding, TOWARDS_ALPHA)
        assert [match.document for match in found] == [ALPHA, BRAVO, CHARLIE]
        assert [match.distance for match in found] == pytest.approx([0, 0.2, 1])
        [nearest] = await session.query(Memory).vector_search(m.embedding, iter(TOWARDS_ALPHA), limit=1)
        assert nearest.document == ALPHA


@ports(
    "a_filter_narrows_before_the_limit",
    "a_filter_excluding_the_nearest_row_still_returns_matches",
    "a_filter_matching_nothing_returns_empty_rather_than_the_unfiltered_top_k",
)
async def test_conditions(store: DocumentStore) -> None:
    await persist(store, ALPHA, BRAVO, CHARLIE)
    async with store.query_session() as session:
        for scope, limit, expected in (("wanted", 2, [ALPHA, CHARLIE]), ("other", 1, [BRAVO]), ("nothing", 3, [])):
            query = session.query(Memory).where(m.scope == scope)
            found = await query.vector_search(m.embedding, TOWARDS_ALPHA, limit=limit)
            assert [match.document for match in found] == expected


@ports("a_query_vector_of_the_wrong_length_is_refused")
async def test_mistakes(store: DocumentStore) -> None:
    async with store.query_session() as session:
        memories = session.query(Memory)
        for vector in ([1, 0], []):
            with pytest.raises(ConfigurationError, match=rf"the vector has {len(vector)} dimensions, but .* has 3"):
                await memories.vector_search(m.embedding, vector)
        for query in (memories.order_by(m.body), memories.select(m.body), memories.limit(5)):
            with pytest.raises(ConfigurationError, match=r"vector_search\(\)"):
                await query.vector_search(m.embedding, TOWARDS_ALPHA)
        with pytest.raises(ValueError, match="limit"):
            await memories.vector_search(m.embedding, TOWARDS_ALPHA, limit=0)
        with pytest.raises(ValueError, match="as many candidates"):
            await memories.hybrid_search(text_search(m, "fox"), m.embedding, TOWARDS_ALPHA, limit=5, candidates=4)


@ports("hybrid_search_returns_the_union_of_both_legs_best_first", "hybrid_search_takes_the_same_filter")
async def test_hybrid_search(store: DocumentStore) -> None:
    only_text = Memory(body="fox without a vector")
    await persist(store, ALPHA, BRAVO, CHARLIE, only_text)
    fox = text_search(m, "fox")
    async with store.query_session() as session:
        found = await session.query(Memory).hybrid_search(fox, m.embedding, TOWARDS_ALPHA, limit=4)
        assert {match.document.id for match in found[:2]} == {ALPHA.id, BRAVO.id}
        assert {match.document.id for match in found} == {ALPHA.id, BRAVO.id, CHARLIE.id, only_text.id}
        scores = [match.score for match in found]
        assert scores == sorted(scores, reverse=True)
        assert scores[-1] == pytest.approx(1 / 63)  # Third in one of them.

        wanted = session.query(Memory).where(m.scope == "wanted")
        assert BRAVO not in [
            match.document for match in await wanted.hybrid_search(fox, m.embedding, TOWARDS_ALPHA, limit=3)
        ]
        phrase = text_search(m, "at dusk", mode=TextSearch.PHRASE)
        found = await session.query(Memory).hybrid_search(phrase, m.embedding, [0, 1, 0], limit=1, k=1)
        assert [(match.document, match.score) for match in found] == [(BRAVO, 1.0)]


@ports(
    "a_vector_search_for_a_sub_class_returns_only_that_sub_class",
    "a_vector_search_for_the_root_returns_the_whole_hierarchy",
    "a_hybrid_search_for_a_sub_class_returns_only_that_sub_class",
    "a_sub_class_search_still_takes_a_filter",
)
async def test_subclasses(store: DocumentStore) -> None:
    memory = Memory(body="the fox waits", embedding=[0.9, 0.1, 0])
    excerpt = Excerpt(body="a fox excerpt", source="archive", embedding=[0, 1, 0])
    digest = Digest(body="fox digest", period="weekly", embedding=[1, 0, 0])
    await persist(store, memory, excerpt, digest)
    e = fields(Excerpt)
    async with store.query_session() as session:
        everything = await session.query(Memory).vector_search(m.embedding, TOWARDS_ALPHA)
        assert [match.document for match in everything] == [digest, memory, excerpt]
        excerpts = session.query(Excerpt)
        assert [match.document for match in await excerpts.vector_search(e.embedding, TOWARDS_ALPHA)] == [excerpt]
        hybrid = await excerpts.hybrid_search(text_search(e, "fox"), e.embedding, TOWARDS_ALPHA)
        assert [match.document for match in hybrid] == [excerpt]
        for source, count in (("archive", 1), ("nothing", 0)):
            assert len(await excerpts.where(e.source == source).vector_search(e.embedding, TOWARDS_ALPHA)) == count


async def test_deleted_documents(store: DocumentStore) -> None:
    await persist(store, ALPHA, BRAVO)
    async with store.lightweight_session() as session:
        session.delete(Memory, ALPHA.id)
        await session.save_changes()
        assert [match.document for match in await session.query(Memory).vector_search(m.embedding, [1, 0, 0])] == [
            BRAVO
        ]
        assert len(await session.query(Memory).include_deleted().vector_search(m.embedding, [1, 0, 0])) == 2


async def test_enough_results_from_an_index(store: DocumentStore) -> None:
    """The index considers 40 candidates by default, before it looks at any other condition."""
    numbers = random.Random(5)  # noqa: S311
    memories = [
        Memory(body=str(i), scope="rare" if i % 100 == 0 else "common", embedding=[numbers.random() for _ in range(3)])
        for i in range(3000)
    ]
    await persist(store, *memories)
    async with await psycopg.AsyncConnection.connect(store._conninfo, autocommit=True) as connection:
        await connection.execute(f"vacuum analyze {store.options.schema}.mt_doc_memory".encode())
    async with store.lightweight_session() as session:
        await session.query(Memory).count()
        await session._connection.begin()
        async with session._connection() as connection:
            await connection.execute("set local enable_seqscan = off")
            await connection.execute("set local enable_sort = off")
            await connection.execute("set local enable_bitmapscan = off")
        assert len(await session.query(Memory).vector_search(m.embedding, TOWARDS_ALPHA, limit=200)) == 200
        async with session._connection() as connection:
            assert await (await connection.execute("show hnsw.ef_search")).fetchall() == [("200",)]
        rare = session.query(Memory).where(m.scope == "rare")
        found = await rare.vector_search(m.embedding, TOWARDS_ALPHA, limit=25)
        assert len(found) == 25
        assert [match.distance for match in found] == sorted(match.distance for match in found)
        async with session._connection() as connection:
            [[scans]] = await (
                await connection.execute(
                    "select pg_stat_get_xact_numscans(%s::regclass)",
                    (f"{store.options.schema}.idx_mt_doc_memory_embedding_cosine",),
                )
            ).fetchall()
        assert scans >= 2


async def test_several_distances(vector_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"vectors_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(vector_databases.empty(), options) as store:
        store.documents.register(
            Memory,
            indexes=[
                VectorIndex("embedding", dimensions=3, distance=VectorDistance.L2),
                VectorIndex("embedding", dimensions=3, distance=VectorDistance.INNER_PRODUCT),
            ],
        )
        await persist(store, ALPHA, tenant="acme")
        async with store.query_session(tenant="acme") as session:
            memories = session.query(Memory)
            with pytest.raises(ConfigurationError, match="has to say which one"):
                await memories.vector_search(m.embedding, TOWARDS_ALPHA)
            [found] = await memories.vector_search(m.embedding, [3, 0, 0], distance=VectorDistance.L2)
            assert found.distance == 2
            [found] = await memories.vector_search(m.embedding, [3, 0, 0], distance=VectorDistance.INNER_PRODUCT)
            assert found.distance == -3
            with pytest.raises(ConfigurationError, match="one tenant only"):
                await memories.for_all_tenants().hybrid_search(text_search(m, "fox"), m.embedding, TOWARDS_ALPHA)
        async with store.query_session(tenant="globex") as session:
            assert not await session.query(Memory).vector_search(m.embedding, [3, 0, 0], distance=VectorDistance.L2)


async def test_the_only_index_decides_the_distance(vector_databases: MartenDatabases) -> None:
    options = StoreOptions(schema=f"vectors_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(vector_databases.empty(), options) as store:
        store.documents.register(Memory, indexes=[VectorIndex("embedding", dimensions=3, distance=VectorDistance.L2)])
        await persist(store, ALPHA)
        async with store.query_session() as session:
            [found] = await session.query(Memory).vector_search(m.embedding, [3, 0, 0])
            assert found.distance == 2


async def test_the_extension(vector_databases: MartenDatabases, marten_databases: MartenDatabases) -> None:
    conninfo = vector_databases.new(StoreOptions())
    options = StoreOptions(
        schema="extra", auto_create=AutoCreate.CREATE_OR_UPDATE, extensions=frozenset({"vector", "pg_trgm"})
    )
    with psycopg.connect(conninfo) as connection:
        connection.execute("create schema tools")
        connection.execute("create extension vector schema tools")
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Memory)
        script = (await store.storage.create_migration()).update_sql
        assert "pg_trgm" in script
        assert 'extension if not exists "vector"' not in script
        await persist(store, ALPHA)
        await store.storage.assert_database_matches_configuration()
        assert 'create extension if not exists "vector"' in await store.storage.to_database_script()

    async with DocumentStore(
        marten_databases.empty(), StoreOptions(schema=f"v_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)
    ) as store:
        store.documents.register(Memory, indexes=[VectorIndex("embedding", dimensions=3)])
        with pytest.raises(SchemaMigrationError, match="the extension vector cannot be created"):
            await persist(store, ALPHA)


async def test_an_index_with_the_extension_in_another_schema(vector_databases: MartenDatabases) -> None:
    conninfo = vector_databases.new(StoreOptions())
    with psycopg.connect(conninfo) as connection:
        connection.execute("create schema tools")
        connection.execute("create extension vector schema tools")
        connection.execute(
            "do $$ begin execute 'alter database ' || quote_ident(current_database())"
            " || ' set search_path to public, tools'; end $$"
        )
    async with DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)) as store:
        store.documents.register(Memory, indexes=[VectorIndex("embedding", dimensions=3)])
        await persist(store, ALPHA)
        async with store.query_session() as session:
            assert len(await session.query(Memory).vector_search(m.embedding, TOWARDS_ALPHA)) == 1
        await store.storage.assert_database_matches_configuration()
