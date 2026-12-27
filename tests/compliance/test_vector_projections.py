"""Projections that keep vectors. Ports the tests of ``VectorProjection`` in Marten.PgVector.Tests."""

from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    FlatTableProjection,
    ProjectionLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    VectorProjection,
    applies,
)
from tests.compliance.test_flat_tables import ComplianceFlatTable
from tests.database import MartenDatabases


class MemoWritten(BaseModel):
    memo_id: UUID
    body: str | None


class MemoRetracted(BaseModel):
    memo_id: UUID


class NoteWritten(BaseModel):
    body: str


class NoteTitled(BaseModel):
    title: str


class NoteRemoved(BaseModel):
    pass


class Note(BaseModel):
    id: str
    title: str = ""
    body: str = ""

    @applies
    def written(self, event: NoteWritten) -> None:
        self.body = event.body

    @applies
    def titled(self, event: NoteTitled) -> None:
        self.title = event.title


class Model:
    """Stands for a model that makes vectors."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    async def __call__(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(texts)
        return [[len(text), text.count("e"), 1] for text in texts]


class MemoVectors(VectorProjection):
    table_name = "memo_vectors"

    def __init__(self, model: Model) -> None:
        super().__init__(model, dimensions=3, key_type=UUID)
        self.map(MemoWritten, "body", key="memo_id")
        self.delete(MemoRetracted, key=lambda event: event.memo_id)


class NoteVectors(VectorProjection):
    table_name = "note_vectors"

    def __init__(self, model: Model) -> None:
        super().__init__(model, dimensions=3)
        self.map_from_aggregate(Note, lambda note: f"{note.title} {note.body}".strip(), [NoteWritten, NoteTitled])
        self.delete(NoteRemoved)


type Open = Callable[..., Any]


@pytest.fixture
def opened(vector_databases: MartenDatabases) -> Open:
    @asynccontextmanager
    async def open_store(
        projection: VectorProjection,
        *,
        lifecycle: ProjectionLifecycle = ProjectionLifecycle.INLINE,
        **settings: Any,  # noqa: ANN401
    ) -> AsyncGenerator[DocumentStore]:
        settings = {"stream_identity": StreamIdentity.STRING, "auto_create": AutoCreate.CREATE_ONLY, **settings}
        options = StoreOptions(**settings)
        async with DocumentStore(vector_databases.new(options), options) as store:
            store.projections.add(projection, lifecycle)
            yield store

    return open_store


async def append(store: DocumentStore, *events: BaseModel, stream: str = "one", tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *events)
        await session.save_changes()


async def texts(
    store: DocumentStore, projection: type[VectorProjection], tenant: str | None = None
) -> dict[Any, str | None]:
    async with store.query_session(tenant=tenant) as session:
        found = await session.vector_projection_search(projection, [1, 1, 1], limit=100)
        return {match.id: match.text for match in found}


async def test_keys_from_events(opened: Open) -> None:
    model, one, two = Model(), uuid4(), uuid4()
    async with opened(MemoVectors(model)) as store:
        await append(
            store,
            MemoWritten(memo_id=one, body="first"),
            MemoWritten(memo_id=two, body="second"),
            MemoWritten(memo_id=one, body="third"),
        )
        assert model.calls == [["third", "second"]]  # In one call, and only what remains.
        assert await texts(store, MemoVectors) == {one: "third", two: "second"}

        await append(store, MemoWritten(memo_id=one, body="third"), MemoWritten(memo_id=two, body=None))
        await append(store, MemoWritten(memo_id=two, body="  "))
        assert len(model.calls) == 1
        await append(
            store, MemoRetracted(memo_id=one), MemoRetracted(memo_id=two), MemoWritten(memo_id=one, body="third")
        )
        assert await texts(store, MemoVectors) == {one: "third"}
        await append(store, MemoWritten(memo_id=two, body="again"), MemoRetracted(memo_id=two))
        assert await texts(store, MemoVectors) == {one: "third"}


@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_text_from_an_aggregate(opened: Open, lifecycle: ProjectionLifecycle) -> None:
    model = Model()
    async with opened(NoteVectors(model), lifecycle=lifecycle) as store:

        async def catch_up() -> None:
            if lifecycle is ProjectionLifecycle.ASYNC:
                await store.projection_daemon().catch_up()

        await append(store, NoteWritten(body="a fox"))
        await append(store, NoteWritten(body="a bear"), stream="two")
        await catch_up()
        assert await texts(store, NoteVectors) == {"one": "a fox", "two": "a bear"}
        await append(store, NoteTitled(title="Winter"))
        await append(store, NoteRemoved(), stream="two")
        await catch_up()
        assert await texts(store, NoteVectors) == {"one": "Winter a fox"}

        calls = len(model.calls)
        await store.projection_daemon().rebuild(NoteVectors)
        assert await texts(store, NoteVectors) == {"one": "Winter a fox"}
        assert len(model.calls) == calls + 1


async def test_tenants(opened: Open) -> None:
    model = Model()
    async with opened(NoteVectors(model), tenancy=TenancyStyle.CONJOINED) as store:
        for tenant in ("acme", "globex"):
            await append(store, NoteWritten(body="the same"), tenant=tenant)
        assert model.calls == [["the same"], ["the same"]]
        await append(store, NoteRemoved(), tenant="acme")
        assert await texts(store, NoteVectors, "acme") == {}
        assert await texts(store, NoteVectors, "globex") == {"one": "the same"}


async def test_a_model_that_fails(opened: Open) -> None:
    async def wrong(_: list[str]) -> list[list[float]]:
        return [[1, 2]]

    async with opened(NoteVectors(wrong)) as store:  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="must return one vector with 3 dimensions"):
            await append(store, NoteWritten(body="a fox"))
        async with store.query_session() as session:
            assert await session.events.fetch_stream("one") == []


async def test_searches(opened: Open) -> None:
    async with opened(NoteVectors(Model())) as store:
        store.projections.add(_FlatTable(), ProjectionLifecycle.ASYNC)
        await append(store, NoteWritten(body="a fox"))
        await append(store, NoteWritten(body="a much longer text"), stream="two")
        async with store.query_session() as session:
            [nearest] = await session.vector_projection_search("NoteVectors", [5, 0, 1], limit=1)
            assert (nearest.id, nearest.text) == ("one", "a fox")
            assert nearest.distance == pytest.approx(0)
            with pytest.raises(ConfigurationError, match="has 2 dimensions, but NoteVectors has 3"):
                await session.vector_projection_search(NoteVectors, [5, 0])
            with pytest.raises(ConfigurationError, match="is no VectorProjection"):
                await session.vector_projection_search("_FlatTable", [5, 0, 1])
            with pytest.raises(ConfigurationError, match="no inline or async projection"):
                await session.vector_projection_search(MemoVectors, [5, 0, 1])


class _FlatTable(ComplianceFlatTable):
    pass


async def test_mistakes(opened: Open) -> None:
    class Projection(VectorProjection):
        table_name = "mistakes"

    def empty(**settings: Any) -> Projection:  # noqa: ANN401
        return Projection(Model(), dimensions=3, **settings)

    async def refused(projection: VectorProjection, message: str) -> None:
        with pytest.raises(ConfigurationError, match=message):
            async with opened(projection):
                pass

    await refused(empty(), "no events with text")
    projection = empty()
    projection.map(MemoWritten, "body", key="memo_id")
    projection.delete(MemoRetracted)
    await refused(projection, "MemoRetracted deletes the row with the id of its stream")
    projection = empty(key_type=UUID)
    projection.map(NoteWritten, "body")
    await refused(projection, "needs a key for every event type")
    with pytest.raises(ConfigurationError, match="handles NoteWritten twice"):
        projection.map(Event[NoteWritten], lambda event: event.data.body)
    with pytest.raises(ConfigurationError, match="number of dimensions"):
        Projection(Model(), dimensions=0)
    with pytest.raises(ConfigurationError, match="table_name"):
        VectorProjection(Model(), dimensions=3)
    assert issubclass(_FlatTable, FlatTableProjection)
