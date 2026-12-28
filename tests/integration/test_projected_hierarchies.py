"""Projections whose documents share a table: an aggregate with a class for each state, and several projections."""

from abc import ABC
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AsyncExitStack
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionDeleted,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    Updated,
    applies,
)
from tests.database import MartenDatabases
from tests.integration.test_row_security import Database

INLINE, ASYNC = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC


# One aggregate, with a class for each state


class Drafted(BaseModel):
    title: str


class Published(BaseModel):
    url: str


class Edited(BaseModel):
    title: str


class Withdrawn(BaseModel):
    pass


class Article(BaseModel, ABC, frozen=True):
    id: UUID
    title: str

    @classmethod
    def evolve(cls, state: Article | None, event: Event[Drafted | Edited | Published | Withdrawn]) -> Article | None:
        match state, event.data:
            case None, Drafted(title=title):
                return Draft(id=UUID(str(event.stream_id)), title=title)
            case Article(), Edited(title=title):
                return state.model_copy(update={"title": title})
            case Draft(id=id_, title=title), Published(url=url):
                return Live(id=id_, title=title, url=url)
            case _, Withdrawn():
                return None
            case _:
                return state


class Draft(Article, frozen=True):
    pass


class Live(Article, frozen=True):
    url: str


def publish(article: Article | None, url: str) -> Sequence[Published]:
    """What a decider does with it: the class says what is possible."""
    match article:
        case Draft():
            return [Published(url=url)]
        case Live():
            return []
        case _:
            raise ValueError("there is nothing to publish")


type OpenStore = Callable[..., Any]


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(
            configure: Callable[[DocumentStore], None],
            tenancy: TenancyStyle = TenancyStyle.SINGLE,
            **settings: Any,  # noqa: ANN401
        ) -> tuple[DocumentStore, str]:
            conninfo = marten_databases.new(None)
            admin = conninfo
            if settings.get("row_level_security"):
                conninfo = Database(admin).conninfo
            options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=tenancy, **settings)
            store = DocumentStore(conninfo, options)
            configure(store)
            return await stack.enter_async_context(store), admin

        yield open_one


async def append(store: DocumentStore, stream: UUID, *events: BaseModel, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *events)
        await session.save_changes()


async def every[T: BaseModel](store: DocumentStore, model: type[T], tenant: str | None = None) -> dict[Any, T]:
    async with store.query_session(tenant=tenant) as session:
        return {document.id: document for document in await session.query(model).to_list()}  # type: ignore[attr-defined]


HIERARCHY = "EventSourcingTests.hierarchy_projection"


@pytest.mark.baseline(f"{HIERARCHY}.try_to_use_hierarchical_with_live")
async def test_states_of_a_live_aggregate(open_store: OpenStore) -> None:
    store, _ = await open_store(lambda _: None)
    first, second = uuid4(), uuid4()
    await append(store, first, Drafted(title="One"), Published(url="/one"))
    await append(store, second, Drafted(title="Two"))
    async with store.query_session() as session:
        assert await session.events.aggregate_stream(Article, first) == Live(id=first, title="One", url="/one")
        assert await session.events.aggregate_stream(Article, second) == Draft(id=second, title="Two")


@pytest.mark.baseline(f"{HIERARCHY}.try_to_use_hierarchical_with_inline")
@pytest.mark.parametrize("lifecycle", list(SnapshotLifecycle))
async def test_states_of_a_stored_aggregate(open_store: OpenStore, lifecycle: SnapshotLifecycle) -> None:
    def configure(store: DocumentStore) -> None:
        store.projections.snapshot(Article, lifecycle)
        store.documents.register(Article, subclasses=[Draft, Live])

    store, conninfo = await open_store(configure)
    stream, other, gone = uuid4(), uuid4(), uuid4()

    async def settle() -> None:
        if lifecycle is SnapshotLifecycle.ASYNC:
            await store.projection_daemon().catch_up()

    async def decide(url: str) -> None:
        async with store.lightweight_session() as session:
            article = await session.events.fetch_for_writing(Article, stream)
            article.append(*publish(article.aggregate, url))
            await session.save_changes()

    await append(store, stream, Drafted(title="One"))
    await append(store, other, Drafted(title="Two"))
    await append(store, gone, Drafted(title="Three"), Published(url="/three"))
    await settle()
    assert await every(store, Draft) == {
        stream: Draft(id=stream, title="One"),
        other: Draft(id=other, title="Two"),
    }
    await decide("/one")
    await decide("/again")  # Decides that nothing happens.
    await append(store, gone, Withdrawn())
    async with store.query_session() as session:
        assert await session.events.fetch_latest(Article, stream) == Live(id=stream, title="One", url="/one")
    await settle()
    await append(store, stream, Edited(title="First"))
    await settle()

    async def check() -> None:
        assert await every(store, Draft) == {other: Draft(id=other, title="Two")}
        assert await every(store, Live) == {stream: Live(id=stream, title="First", url="/one")}
        assert len(await every(store, Article)) == 2
        with psycopg.connect(conninfo) as connection:
            rows = connection.execute("select id, mt_doc_type, mt_version from mt_doc_article").fetchall()
        assert {row[0]: row[1] for row in rows} == {stream: "live", other: "draft"}
        assert {row[0]: row[2] for row in rows} == {stream: 3, other: 1}

    await check()
    await store.projection_daemon().rebuild(Article)
    await check()
    with psycopg.connect(conninfo) as connection:
        connection.execute("update mt_doc_article set mt_doc_type = 'draft', data = data || '{\"Title\": \"wrong\"}'")
    await store.projection_daemon().rebuild_identity(Article, stream)
    await store.projection_daemon().rebuild_identity(Article, other)
    await check()


async def test_a_state_that_a_snapshot_event_cannot_have(open_store: OpenStore) -> None:
    store, _ = await open_store(lambda _: None)
    await append(store, stream := uuid4(), Drafted(title="One"), Published(url="/one"))
    async with store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="its Article is a Live"):
            await session.events.compact_stream(Article, stream)


class Shelf(BaseModel):
    id: str
    titles: list[str] = []


class Shelves(MultiStreamProjection[Shelf]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Updated[Article], lambda event: type(event.entity).__name__)
        self.identity(ProjectionDeleted[Article], lambda _: "gone")

    @applies
    def on_updated(self, event: Updated[Article], shelf: Shelf) -> None:
        shelf.titles.append(event.entity.title)

    @applies
    def on_deleted(self, _: ProjectionDeleted[Article], shelf: Shelf) -> None:
        shelf.titles.append("deleted")


async def test_later_stages_hear_of_the_aggregate(open_store: OpenStore) -> None:
    def configure(store: DocumentStore) -> None:
        composite = store.projections.composite("Library")
        composite.snapshot(Article)
        composite.add(Shelves(), stage=2)
        store.documents.register(Article, subclasses=[Draft, Live])

    store, _ = await open_store(configure)
    await append(store, stream := uuid4(), Drafted(title="One"))
    await append(store, uuid4(), Drafted(title="Two"), Published(url="/two"))
    await store.projection_daemon().catch_up()
    await append(store, stream, Withdrawn())
    await store.projection_daemon().catch_up()
    assert {name: shelf.titles for name, shelf in (await every(store, Shelf)).items()} == {
        "Draft": ["One"],
        "Live": ["Two"],
        "gone": ["deleted"],
    }


# Several projections


class Happened(BaseModel):
    place: str


class Count(BaseModel):
    id: str
    version: int = 0
    seen: int = 0


class CountA(Count):
    pass


class CountB(Count):
    pass


class CountsA(MultiStreamProjection[CountA]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Happened, lambda event: f"a-{event.place}")

    @applies
    def on_happened(self, _: Happened, count: CountA) -> None:
        count.seen += 1


class CountsB(MultiStreamProjection[CountB]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Happened, lambda event: f"b-{event.place}")

    @applies
    def on_happened(self, _: Happened, count: CountB) -> None:
        count.seen += 1


class Counts(MultiStreamProjection[Count]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Happened, lambda event: event.place)

    @applies
    def on_happened(self, _: Happened, count: Count) -> None:
        count.seen += 1


@pytest.mark.baseline(
    "DaemonTests.When_teardown_is_set_to_false_in_projection.Does_not_teardown_on_rebuild",
    "DaemonTests.When_teardown_is_set_to_false_in_registration_options.Does_not_teardown_on_rebuild",
    "EventSourcingTests.inline_aggregation_with_subclass.can_create_subclass_projection",
    "EventSourcingTests.inline_aggregation_with_subclass.can_query_subclass_root",
)
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
@pytest.mark.parametrize("secured", [False, True])
async def test_a_rebuild_leaves_other_types_alone(
    open_store: OpenStore, lifecycle: ProjectionLifecycle, *, secured: bool
) -> None:
    tenancy = TenancyStyle.CONJOINED if secured else TenancyStyle.SINGLE

    def configure(store: DocumentStore) -> None:
        for projection in (Counts(), CountsA(), CountsB()):
            store.projections.add(projection, lifecycle)
        store.documents.register(Count, subclasses=[CountA, CountB])

    store, conninfo = await open_store(configure, tenancy, row_level_security=secured)
    tenants = ["north", "south"] if secured else [None]
    for tenant in tenants:
        await append(store, uuid4(), Happened(place="x"), Happened(place="y"), Happened(place="x"), tenant=tenant)
    daemon = store.projection_daemon()
    await daemon.catch_up()

    def poison(connection: psycopg.Connection[Any]) -> None:
        connection.execute("update mt_doc_count set data = jsonb_set(data, '{Seen}', '99')")

    def rows() -> dict[str, set[int]]:
        with psycopg.connect(conninfo) as connection:
            found: dict[str, set[int]] = {}
            for id_, seen in connection.execute("select id, (data ->> 'Seen')::int from mt_doc_count"):
                found.setdefault(id_, set()).add(seen)
        return found

    def policies() -> list[Any]:
        with psycopg.connect(conninfo) as connection:
            query = "select relrowsecurity, relforcerowsecurity from pg_class where relname = 'mt_doc_count'"
            return connection.execute(query).fetchall()

    before = policies()
    assert before == [(secured, secured)]
    right = {"x": {2}, "y": {1}, "a-x": {2}, "a-y": {1}, "b-x": {2}, "b-y": {1}}
    assert rows() == right
    for model, own in ((CountA, "a-"), (CountB, "b-"), (Count, "")):
        with psycopg.connect(conninfo) as connection:
            poison(connection)
        await daemon.rebuild(model)
        kept = {id_ for id_, seen in rows().items() if seen == {99}}
        mine = {id_ for id_ in right if id_.startswith(own) and (own or "-" not in id_)}
        assert kept == set(right) - mine
        assert {id_: seen for id_, seen in rows().items() if id_ in mine} == {id_: right[id_] for id_ in mine}
    assert policies() == before


async def test_what_can_share_a_table(open_store: OpenStore) -> None:
    def configure(store: DocumentStore) -> None:
        store.projections.add(CountsA(), INLINE)
        with pytest.raises(ConfigurationError, match=r"register Count with Concurrency\.REVISIONS"):
            store.documents.register(Count, subclasses=[CountA, CountB])
        store.documents.register(Count, subclasses=[CountA, CountB], concurrency=Concurrency.REVISIONS)

    store, _ = await open_store(configure)
    async with store.lightweight_session() as session:
        session.store(CountB(id="mine", seen=5), Count(id="plain"))
        session.events.append(uuid4(), Happened(place="x"))
        await session.save_changes()
    await store.projection_daemon().rebuild(CountA)
    counts = await every(store, Count)
    assert {id_: (type(count), count.seen) for id_, count in counts.items()} == {
        "mine": (CountB, 5),
        "plain": (Count, 0),
        "a-x": (CountA, 1),
    }
