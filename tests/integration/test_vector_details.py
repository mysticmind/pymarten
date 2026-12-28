"""Searches for vectors, and projections that keep them, in the scenarios of ``Marten.PgVector.Tests``."""

import asyncio
import hashlib
import math
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from typing import Any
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
    JsonOptions,
    MultiDatabaseStore,
    ProjectionLifecycle,
    SessionOptions,
    StaticDatabases,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    TextSearch,
    VectorDistance,
    VectorIndex,
    VectorProjection,
    col,
    fields,
    text_search,
)
from pymarten.documents.indexes import DocumentIndex
from tests.database import MartenDatabases

TESTS = "Marten.PgVector.Tests"
ALPHA = [1.0, 0.0, 0.0]
L2 = VectorDistance.L2


def baseline(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{TESTS}.{suite}.{name}" for name in names))


class Child(BaseModel):
    label: str


class Doc(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str
    body: str = ""
    category: str = ""
    children: list[Child] = []
    embedding: list[float] | None = None


class Article(Doc):
    author: str = ""


class Video(Doc):
    seconds: int = 0


d = fields(Doc)

type OpenStore = Callable[..., Any]


@pytest.fixture
def conninfo(vector_databases: MartenDatabases) -> str:
    return vector_databases.empty()


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            *indexes: DocumentIndex, register: Callable[[DocumentStore], None] | None = None, **settings: object
        ) -> DocumentStore:
            given = {
                "schema": f"vector_{uuid4().hex}",
                "auto_create": AutoCreate.CREATE_OR_UPDATE,
                "extensions": frozenset({"vector"}),
            } | settings
            store = DocumentStore(conninfo, StoreOptions(**given))  # type: ignore[arg-type]
            if register is None:
                store.documents.register(Doc, subclasses=[Article, Video], soft_deleted=True, indexes=indexes)
            else:
                register(store)
            return await stack.enter_async_context(store)

        yield create


async def save(store: DocumentStore, *documents: Doc, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.store(*documents)
        await session.save_changes()


NEAR = Doc(name="Near", body="quantum", category="red", embedding=ALPHA)
MIDDLE = Doc(name="Middle", body="quantum", category="blue", embedding=[0.7, 0.7, 0], children=[Child(label="tagged")])
FAR = Doc(name="Far", body="quantum", category="blue", embedding=[0, 0, 1])


@baseline(
    "neutral_contract_search",
    "a_scored_search_carries_the_distance_it_ordered_on",
    "every_metric_comes_back_as_an_ascending_distance",
    "the_limit_bounds_a_scored_search",
)
@baseline("vector_column_tests", "can_store_and_load_document_with_vector", "can_search_by_vector_similarity")
@baseline("vector_column_tests", "vector_extension_is_created")
@baseline("legacy_api_compatibility", "the_default_overload_takes_the_shared_distance_function")
@pytest.mark.parametrize("distance", VectorDistance)
async def test_the_nearest_first(open_store: OpenStore, distance: VectorDistance) -> None:
    store: DocumentStore = await open_store()
    await save(store, FAR, MIDDLE, NEAR)
    async with store.query_session() as session:
        assert await session.load(Doc, MIDDLE.id) == MIDDLE
        found = await session.query(Doc).vector_search(d.embedding, ALPHA, distance=distance)
        assert [match.document for match in found] == [NEAR, MIDDLE, FAR]
        distances = [match.distance for match in found]
        assert distances == sorted(distances)
        assert distances[0] < distances[1]
        assert len(await session.query(Doc).vector_search(d.embedding, ALPHA, distance=distance, limit=2)) == 2
        assert await session.query_rows(int, t"select 1 from pg_extension where extname = 'vector'") == [1]


@baseline(
    "shared_search_surface",
    "the_filter_is_applied_before_the_limit",
    "the_filter_reaches_a_hybrid_search",
    "a_soft_deleted_document_is_not_a_match",
    "a_child_collection_predicate_reaches_the_sql",
)
async def test_conditions(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(FullTextIndex("body"))
    deleted = Doc(name="Deleted", body="quantum", category="red", embedding=ALPHA)
    await save(store, NEAR, MIDDLE, FAR, deleted)
    async with store.lightweight_session() as session:
        session.delete(Doc, deleted.id)
        await session.save_changes()
        docs, quantum = session.query(Doc), text_search(d, "quantum")
        [match] = await docs.where(d.category == "blue").vector_search(d.embedding, ALPHA, limit=1)
        assert match.document == MIDDLE
        both = await docs.where(d.category == "blue").hybrid_search(quantum, d.embedding, ALPHA)
        assert {match.document.name for match in both} == {"Far", "Middle"}
        assert {match.document.name for match in await docs.vector_search(d.embedding, ALPHA)} == {
            "Near",
            "Middle",
            "Far",
        }
        assert {match.document.name for match in await docs.hybrid_search(quantum, d.embedding, ALPHA)} == {
            "Near",
            "Middle",
            "Far",
        }
        tagged = docs.where(col(d.children).any(lambda child: child.label == "tagged"))
        assert await tagged.to_list() == [MIDDLE]
        assert [match.document for match in await tagged.vector_search(d.embedding, ALPHA)] == [MIDDLE]


@baseline(
    "distance_default_is_the_index_metric",
    "no_metric_named_means_the_metric_the_index_declared",
    "a_query_vector_of_the_wrong_length_is_refused",
)
async def test_the_distance_of_the_index(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(VectorIndex("embedding", dimensions=3, distance=L2))
    await save(store, Doc(name="Aligned", embedding=[10, 0, 0]), Doc(name="Close", embedding=[1, 0.1, 0]))
    async with store.query_session() as session:
        docs = session.query(Doc)
        assert [each.document.name for each in await docs.vector_search(d.embedding, ALPHA)] == ["Close", "Aligned"]
        with pytest.raises(ConfigurationError, match=r"has 2 dimensions, but .* has 3"):
            await docs.where(d.name == "nothing").vector_search(d.embedding, [1, 0])


@baseline("distance_default_is_the_index_metric", "a_member_with_no_declared_index_is_not_length_checked")
async def test_without_an_index_any_length_will_do(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    async with store.query_session() as session:
        assert await session.query(Doc).vector_search(d.embedding, [1, 0], limit=5) == []


@baseline("distance_default_is_the_index_metric", "two_indexes_for_one_member_make_the_default_ambiguous")
async def test_two_indexes_need_a_choice(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        VectorIndex("embedding", dimensions=3, distance=L2),
        VectorIndex("embedding", dimensions=3, distance=VectorDistance.COSINE),
    )
    await save(store, NEAR)
    async with store.query_session() as session:
        docs = session.query(Doc)
        with pytest.raises(ConfigurationError, match="has to say which one"):
            await docs.vector_search(d.embedding, ALPHA)
        assert len(await docs.vector_search(d.embedding, ALPHA, distance=L2)) == 1


@baseline(
    "hierarchy_search",
    "a_base_type_vector_search_returns_each_row_as_its_concrete_subtype",
    "a_base_type_vector_search_agrees_with_query_on_the_types",
    "a_base_type_hybrid_search_returns_each_row_as_its_concrete_subtype",
    "a_subclass_vector_search_returns_only_that_subclass",
    "a_subclass_hybrid_search_returns_only_that_subclass",
)
async def test_subclasses(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(FullTextIndex("body"))
    base = Doc(name="base", body="quantum notes", embedding=ALPHA)
    article = Article(name="article", body="quantum article", author="Ada", embedding=[0.9, 0.1, 0])
    video = Video(name="video", body="quantum video", seconds=42, embedding=[0.6, 0.4, 0])
    await save(store, base, article, video)
    quantum = text_search(d, "quantum")
    async with store.query_session() as session:
        docs = session.query(Doc)
        found = await docs.vector_search(d.embedding, ALPHA, limit=3)
        assert [match.document for match in found] == [base, article, video]
        assert [type(match.document) for match in found] == [Doc, Article, Video]
        assert found[0].distance == pytest.approx(0, abs=1e-6)
        assert {type(each) for each in await docs.to_list()} == {Doc, Article, Video}
        hybrid = await docs.hybrid_search(quantum, d.embedding, ALPHA, limit=3)
        assert {type(match.document): match.document for match in hybrid} == {Doc: base, Article: article, Video: video}
        a, v = fields(Article), fields(Video)
        assert [each.document for each in await session.query(Article).vector_search(a.embedding, ALPHA)] == [article]
        [match] = await session.query(Video).hybrid_search(text_search(v, "quantum"), v.embedding, ALPHA)
        assert match.document == video


@baseline(
    "hybrid_search_tests",
    "agreement_between_the_legs_outranks_a_single_leg_winner",
    "a_document_only_one_leg_found_still_scores",
    "scores_come_back_descending",
    "web_style_reaches_the_other_tsquery_function",
    "a_candidate_depth_below_the_limit_is_refused",
    "a_zero_smoothing_constant_is_refused",
    "the_default_of_no_column_weights_is_unaffected",
)
async def test_text_and_vectors(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(FullTextIndex("body"))
    keyword = Doc(name="Keyword", body="quantum quantum quantum widget catalogue", embedding=[0, 0, 1])
    semantic = Doc(name="Semantic", body="a device for measuring subatomic fluctuations", embedding=ALPHA)
    both = Doc(name="Both", body="quantum sensor", embedding=[0.8, 0.6, 0])
    await save(store, keyword, semantic, both)
    quantum = text_search(d, "quantum", mode=TextSearch.PLAIN)
    async with store.query_session() as session:
        docs = session.query(Doc)
        found = await docs.hybrid_search(quantum, d.embedding, ALPHA, limit=2, candidates=2)
        assert found[0].document == both
        found = await docs.hybrid_search(quantum, d.embedding, ALPHA)
        assert {match.document.name for match in found} == {"Keyword", "Semantic", "Both"}
        scores = [match.score for match in found]
        assert scores == sorted(scores, reverse=True)
        assert min(scores) > 0
        web = text_search(d, "quantum -catalogue", mode=TextSearch.WEB)
        names = [
            match.document.name for match in await docs.hybrid_search(web, d.embedding, ALPHA, limit=5, candidates=5)
        ]
        assert names.index("Both") < names.index("Keyword")
        assert await docs.hybrid_search(quantum, d.embedding, ALPHA, k=30)
        with pytest.raises(ValueError, match="as many candidates"):
            await docs.hybrid_search(quantum, d.embedding, ALPHA, limit=10, candidates=2)
        with pytest.raises(ValueError, match="a k of at least 1"):
            await docs.hybrid_search(quantum, d.embedding, ALPHA, k=0)


@baseline(
    "searches_run_on_the_session",
    "a_vector_search_sees_the_sessions_own_uncommitted_write",
    "a_hybrid_search_sees_the_sessions_own_uncommitted_write",
)
async def test_what_is_not_committed_is_found(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store(VectorIndex("embedding", dimensions=3), FullTextIndex("body"))
    await store.storage.apply_all_configured_changes_to_database()
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        await connection.execute("select 1")  # From now on, it is in a transaction.
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            session.store(NEAR)
            await session.save_changes()
            docs = session.query(Doc)
            assert [match.document for match in await docs.vector_search(d.embedding, ALPHA)] == [NEAR]
            hybrid = await docs.hybrid_search(text_search(d, "quantum"), d.embedding, ALPHA)
            assert [match.document for match in hybrid] == [NEAR]
        await connection.rollback()
    async with store.query_session() as session:
        assert await session.query(Doc).vector_search(d.embedding, ALPHA) == []


@baseline("searches_run_on_the_session", "the_scan_settings_do_not_outlive_the_search")
@baseline(
    "ef_search_sizing_tests",
    "a_member_with_no_index_is_not_tuned_at_all",
    "a_request_past_pgvectors_ceiling_is_clamped_to_it",
    "a_small_request_does_not_drop_below_pgvectors_default",
)
async def test_the_settings_of_a_search(open_store: OpenStore, conninfo: str, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []
    execute = psycopg.AsyncCursor.execute

    async def spy(self: Any, query: Any, params: Any = None, **options: Any) -> Any:  # noqa: ANN401
        if "hnsw.ef_search" in str(params):
            seen.extend(value for value in _values(params) if value.isdigit())
        return await execute(self, query, params, **options)

    indexed: DocumentStore = await open_store(VectorIndex("embedding", dimensions=3))
    plain: DocumentStore = await open_store()
    for store in (indexed, plain):
        await store.storage.apply_all_configured_changes_to_database()
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:
        await connection.execute("set hnsw.iterative_scan = off")
        monkeypatch.setattr(psycopg.AsyncCursor, "execute", spy)
        async with indexed.query_session(options=SessionOptions(connection=connection)) as session:
            for limit, expected in ((1, 40), (40, 40), (41, 41), (1000, 1000), (2000, 1000)):
                seen.clear()
                await session.query(Doc).vector_search(d.embedding, ALPHA, limit=limit)
                assert seen == [str(expected)]
        seen.clear()
        async with plain.query_session(options=SessionOptions(connection=connection)) as session:
            await session.query(Doc).vector_search(d.embedding, ALPHA, limit=100)
        assert seen == []
        query = "select current_setting('hnsw.ef_search'), current_setting('hnsw.iterative_scan')"
        assert await (await connection.execute(query)).fetchall() == [("40", "off")]


def _values(params: Any) -> list[str]:  # noqa: ANN401
    return [str(value) for value in (params.values() if isinstance(params, dict) else params)]


@baseline("searches_run_on_the_session", "a_cancelled_token_stops_a_vector_search")
async def test_a_search_can_be_cancelled(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(FullTextIndex("body"))
    await save(store, NEAR)
    async with store.query_session() as session:
        docs = session.query(Doc)
        for search in (
            docs.vector_search(d.embedding, ALPHA),
            docs.hybrid_search(text_search(d, "quantum"), d.embedding, ALPHA),
        ):
            task = asyncio.ensure_future(search)
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task


@baseline(
    "vector_index_migrations",
    "a_migrated_database_matches_the_configuration_and_the_next_migration_keeps_the_index",
)
@baseline("vector_index_tests", "the_index_is_created_as_hnsw_with_the_matching_operator_class")
@pytest.mark.parametrize(
    ("distance", "tuned", "casing"),
    [
        *((distance, False, Casing.DEFAULT) for distance in VectorDistance),
        (VectorDistance.COSINE, True, Casing.DEFAULT),
        (VectorDistance.COSINE, False, Casing.CAMEL),
    ],
)
async def test_the_index_stays(
    open_store: OpenStore, conninfo: str, distance: VectorDistance, *, tuned: bool, casing: Casing
) -> None:
    settings: dict[str, Any] = {"m": 16, "ef_construction": 64} if tuned else {}
    store: DocumentStore = await open_store(
        VectorIndex("embedding", dimensions=3, distance=distance, **settings), json=JsonOptions(casing=casing)
    )

    def index() -> tuple[int, str]:
        with psycopg.connect(conninfo) as connection:
            [found] = connection.execute(
                "select c.oid::int, pg_get_indexdef(c.oid) from pg_class c join pg_namespace n on n.oid = relnamespace"
                " where nspname = %s and relname like 'idx_mt_doc_doc_embedding%%'",
                (store.options.schema,),
            ).fetchall()
            return found

    await store.storage.apply_all_configured_changes_to_database()
    before = index()
    operators = {"<=>": "vector_cosine_ops", "<->": "vector_l2_ops", "<#>": "vector_ip_ops"}
    assert "USING hnsw" in before[1]
    assert operators[distance.value] in before[1]
    assert "::vector(3)" in before[1]
    assert ("m='16'" in before[1] and "ef_construction='64'" in before[1]) is tuned
    await store.storage.assert_database_matches_configuration()
    assert not await store.storage.apply_all_configured_changes_to_database()
    assert index() == before


@baseline(
    "vector_index_tests",
    "a_search_returns_the_limit_it_asked_for_past_the_default_ef_search",
    "the_search_is_still_correct_through_the_index",
    "the_planner_uses_the_index_for_the_search_statement",
    "an_index_for_another_metric_does_not_serve_this_query",
)
async def test_searching_many(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store(VectorIndex("embedding", dimensions=3, m=16, ef_construction=64))
    await store.bulk_insert(
        [Doc(name=f"doc-{i}", embedding=[math.sin(i), math.cos(i), i % 7 / 7]) for i in range(2500)]
    )
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:
        await connection.execute(f"vacuum analyze {store.options.schema}.mt_doc_doc".encode())
    async with store.lightweight_session() as session:
        docs = session.query(Doc)
        assert len(await docs.vector_search(d.embedding, ALPHA, limit=100)) == 100
        exact = Doc(name="exact", embedding=ALPHA)
        session.store(exact)
        await session.save_changes()
        [match] = await docs.vector_search(d.embedding, ALPHA, limit=1)
        assert match.document == exact

    def scans() -> int:
        with psycopg.connect(conninfo) as connection:
            [(count,)] = connection.execute(
                "select sum(idx_scan)::int from pg_stat_user_indexes"
                " where schemaname = %s and indexrelname like '%%embedding%%'",
                (store.options.schema,),
            ).fetchall()
            return int(count)

    async with asyncio.timeout(20):  # The statistics arrive with a delay.
        while scans() < 2:  # noqa: ASYNC110
            await asyncio.sleep(0.1)
    before = scans()
    async with store.query_session() as query:
        await query.query(Doc).vector_search(d.embedding, ALPHA, distance=L2)
    await asyncio.sleep(1.5)
    assert scans() == before


@baseline("vector_index_tests", "dimensions_are_required")
def test_an_index_needs_dimensions() -> None:
    with pytest.raises(ConfigurationError, match="number of dimensions"):
        VectorIndex("embedding", dimensions=0)


@baseline("vector_search_casing", "the_search_reads_the_key_the_serializer_wrote")
@pytest.mark.parametrize("casing", Casing)
async def test_a_search_knows_the_casing(open_store: OpenStore, casing: Casing) -> None:
    store: DocumentStore = await open_store(json=JsonOptions(casing=casing))
    await save(store, NEAR, FAR)
    async with store.query_session() as session:
        found = await session.query(Doc).vector_search(d.embedding, ALPHA)
        assert [match.document for match in found] == [NEAR, FAR]


@baseline("conjoined_vector_tests", "can_store_and_query_vectors_per_tenant", "vector_search_respects_tenant_isolation")
async def test_documents_of_tenants(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(tenancy=TenancyStyle.CONJOINED)
    close, far = Doc(name="A-Close", embedding=[0.9, 0.1, 0]), Doc(name="A-Far", embedding=[0, 0, 1])
    other = Doc(name="B-Close", embedding=[0.95, 0.05, 0])
    await save(store, close, far, tenant="a")
    await save(store, other, tenant="b")
    for tenant, expected in (("a", [close, far]), ("b", [other])):
        async with store.query_session(tenant=tenant) as session:
            assert len(await session.query(Doc).to_list()) == len(expected)
            found = await session.query(Doc).vector_search(d.embedding, ALPHA, distance=L2)
            assert [match.document for match in found] == expected


# Projections


class Written(BaseModel):
    article_id: UUID
    body: str


class Retracted(BaseModel):
    article_id: UUID


class Model:
    def __init__(self) -> None:
        self.texts: list[str] = []

    async def __call__(self, texts: list[str]) -> list[list[float]]:
        self.texts += texts
        return [self.vector(text) for text in texts]

    def vector(self, text: str) -> list[float]:
        digest = hashlib.sha256(text.encode()).digest()
        return [digest[0] / 255, digest[1] / 255, digest[2] / 255]


class Articles(VectorProjection):
    table_name = "article_vectors"

    def __init__(self, model: Model) -> None:
        super().__init__(model, dimensions=3, key_type=UUID)
        self.model = model
        self.map(Written, "body", key="article_id")
        self.delete(Retracted, key="article_id")


FOX, HERON = "the fox in the snow", "a heron at dusk"


class Library:
    def __init__(self, store: Any, model: Model) -> None:  # noqa: ANN401
        self.store, self.model = store, model

    async def write(self, tenant: str | None, article: UUID, *bodies: str) -> None:
        async with self.store.lightweight_session(tenant=tenant) as session:
            session.events.append(article, *(Written(article_id=article, body=body) for body in bodies))
            await session.save_changes()

    async def search(self, tenant: str | None, text: str) -> dict[UUID, str]:
        async with self.store.query_session(tenant=tenant) as session:
            found = await session.vector_projection_search(Articles, self.model.vector(text), distance=L2)
            return {match.id: match.text for match in found}


@pytest.fixture
async def library(open_store: OpenStore) -> Library:
    return await open_library(open_store)


@pytest.fixture
async def shared(open_store: OpenStore) -> Library:
    return await open_library(open_store, tenancy=TenancyStyle.CONJOINED)


async def open_library(open_store: OpenStore, **settings: object) -> Library:
    model = Model()

    def register(store: DocumentStore) -> None:
        store.projections.add(Articles(model), ProjectionLifecycle.INLINE)

    return Library(await open_store(register=register, **settings), model)


@baseline(
    "conjoined_vector_projection_tests",
    "one_tenants_search_does_not_return_another_tenants_rows",
    "two_tenants_sharing_a_stream_id_each_keep_their_own_content",
    "identical_content_in_two_tenants_does_not_skip_the_second_write",
    "a_delete_in_one_tenant_leaves_the_other_tenants_row",
)
async def test_texts_of_tenants(shared: Library) -> None:
    article, same = uuid4(), uuid4()
    await shared.write("a", article, FOX)
    assert await shared.search("b", FOX) == {}
    assert await shared.search("a", FOX) == {article: FOX}
    await shared.write("b", article, HERON)
    for tenant in ("a", "b"):
        await shared.write(tenant, same, FOX)
    assert await shared.search("a", FOX) == {article: FOX, same: FOX}
    assert await shared.search("b", HERON) == {article: HERON, same: FOX}
    async with shared.store.lightweight_session(tenant="b") as session:
        session.events.append(article, Retracted(article_id=article))
        await session.save_changes()
    assert await shared.search("b", HERON) == {same: FOX}
    assert await shared.search("a", FOX) == {article: FOX, same: FOX}


@baseline(
    "conjoined_vector_projection_tests",
    "an_append_through_for_tenant_lands_under_that_tenant",
    "one_save_with_the_same_stream_id_in_two_tenants_writes_a_row_for_each",
    "a_retraction_through_for_tenant_deletes_only_that_tenants_row",
)
async def test_one_save_for_two_tenants(shared: Library) -> None:
    foreign, both = uuid4(), uuid4()
    async with shared.store.lightweight_session(tenant="a") as session:
        other = session.for_tenant("b").events
        other.start_stream(foreign, Written(article_id=foreign, body=HERON))
        await session.save_changes()
        assert await shared.search("a", HERON) == {}
        assert await shared.search("b", HERON) == {foreign: HERON}
        session.events.start_stream(both, Written(article_id=both, body=FOX))
        other.start_stream(both, Written(article_id=both, body=HERON))
        await session.save_changes()
        assert await shared.search("a", FOX) == {both: FOX}
        assert await shared.search("b", HERON) == {foreign: HERON, both: HERON}
        other.append(both, Retracted(article_id=both))
        await session.save_changes()
    assert await shared.search("a", FOX) == {both: FOX}
    assert await shared.search("b", HERON) == {foreign: HERON}


@baseline("vector_projection_tests", "creates_embedding_on_event_append", "multiple_products_searchable_by_similarity")
@baseline("vector_projection_page_folding", "retracted_then_written_in_one_page_keeps_the_new_content")
async def test_searching_what_events_say(library: Library) -> None:
    fox, heron, hose = uuid4(), uuid4(), uuid4()
    async with library.store.lightweight_session() as session:
        for article, body in ((fox, FOX), (heron, HERON), (hose, "a garden hose")):
            session.events.start_stream(article, Written(article_id=article, body=body))
        await session.save_changes()
        found = await session.vector_projection_search(Articles, library.model.vector(FOX), distance=L2)
        assert len(found) == 3
        assert (found[0].id, found[0].text, found[0].distance) == (fox, FOX, 0)
        session.events.append(fox, Retracted(article_id=fox), Written(article_id=fox, body="again"))
        await session.save_changes()
    assert (await library.search(None, "again"))[fox] == "again"


@baseline(
    "projection_reads_through_the_session",
    "unchanged_content_is_not_re_embedded_across_saves_in_one_open_transaction",
)
@baseline("vector_projection_shared_core", "the_embedding_is_written_in_the_sessions_transaction")
async def test_saves_in_one_transaction(library: Library, conninfo: str) -> None:
    article = uuid4()
    await library.store.storage.apply_all_configured_changes_to_database()
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        await connection.execute("select 1")  # From now on, it is in a transaction.
        async with library.store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            for body, asked in ((FOX, 1), (HERON, 2), (HERON, 2)):
                session.events.append(article, Written(article_id=article, body=body))
                await session.save_changes()
                assert len(library.model.texts) == asked
            assert await library.search(None, HERON) == {}
        await connection.commit()
    assert await library.search(None, HERON) == {article: HERON}


@baseline("vector_projection_shared_core", "an_uppercase_hash_written_by_the_old_projection_still_counts_as_unchanged")
@baseline("content_hash_spelling", "marten_hashed_the_same_bytes_in_a_different_case")
async def test_hashes_in_upper_case(library: Library, conninfo: str) -> None:
    article = uuid4()
    await library.write(None, article, FOX)
    table = f"{library.store.options.schema}.article_vectors"
    with psycopg.connect(conninfo) as connection:
        [(own,)] = connection.execute(f"select content_hash from {table}".encode()).fetchall()  # noqa: S608
        assert own == hashlib.sha256(FOX.encode()).hexdigest().lower()
        connection.execute(f"update {table} set content_hash = upper(content_hash)".encode())  # noqa: S608
    await library.write(None, article, FOX)
    assert library.model.texts == [FOX]
    await library.write(None, article, HERON)
    assert library.model.texts == [FOX, HERON]


@baseline("vector_projection_shared_core", "a_projection_with_no_mappings_is_refused")
@baseline(
    "vector_projection_defects",
    "a_delete_that_cannot_address_the_mapped_row_is_refused_when_the_store_is_built",
)
async def test_projections_that_are_refused(open_store: OpenStore) -> None:
    class Mistaken(VectorProjection):
        table_name = "mistaken"

    async def refused(projection: VectorProjection, message: str) -> None:
        with pytest.raises(ConfigurationError, match=message):
            await open_store(register=lambda store: store.projections.add(projection, ProjectionLifecycle.INLINE))

    projection = Mistaken(Model(), dimensions=3)
    await refused(projection, "no events with text")
    projection.map(Written, "body", key="article_id")
    projection.delete(Retracted)
    await refused(projection, "Retracted deletes the row with the id of its stream")


@baseline("Bug_5451_map_from_aggregate_requires_async", "an_event_mapped_projection_registered_inline_still_builds")
async def test_events_with_text_can_be_inline(open_store: OpenStore) -> None:
    library = await open_library(open_store, stream_identity=StreamIdentity.STRING)
    assert [type(each) for each in library.store.projections.inline] == [Articles]


# A database for each tenant


@baseline("database_per_tenant_projection_tests", "the_projection_writes_into_the_tenants_own_database")
@baseline(
    "database_per_tenant_vector_tests",
    "can_store_and_load_documents_per_tenant",
    "document_tables_exist_in_each_tenant_database",
    "vector_extension_is_created_in_each_tenant_database",
    "vector_search_works_per_tenant_database",
)
async def test_databases_of_tenants(vector_databases: MartenDatabases) -> None:
    databases = {name: vector_databases.new(None) for name in ("one", "two", "three")}
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, extensions=frozenset({"vector"}))
    model = Model()
    async with MultiDatabaseStore(
        StaticDatabases({name: (conninfo, [name]) for name, conninfo in databases.items()}), options
    ) as store:
        store.documents.register(Doc)
        store.projections.add(Articles(model), ProjectionLifecycle.INLINE)
        await store.apply_all_configured_changes_to_databases()
        for conninfo in databases.values():
            with psycopg.connect(conninfo) as connection:
                assert connection.execute("select 1 from pg_extension where extname = 'vector'").fetchone()
                assert connection.execute("select to_regclass('mt_doc_doc') is not null").fetchone() == (True,)
        near, far = Doc(name="near", embedding=[0.9, 0.1, 0]), Doc(name="far", embedding=[0, 0, 1])
        for tenant, documents in (("one", [near, far]), ("two", [NEAR])):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(*documents)
                await session.save_changes()
        for tenant, expected in (("one", [near, far]), ("two", [NEAR]), ("three", [])):
            async with store.query_session(tenant=tenant) as session:
                assert await session.query(Doc).count() == len(expected)
                found = await session.query(Doc).vector_search(d.embedding, ALPHA, distance=L2)
                assert [match.document for match in found] == expected
        library, article = Library(store, model), uuid4()
        await library.write("two", article, FOX)
        assert await library.search("two", FOX) == {article: FOX}
        assert await library.search("one", FOX) == {}
