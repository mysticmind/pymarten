"""Ports what ``FetchLatestCompliance`` says about reading an aggregate again before and after a save."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, ConfigDict

from pymarten import AutoCreate, DocumentStore, ProjectionLifecycle, SnapshotLifecycle, StoreOptions, StreamIdentity
from pymarten.errors import StreamId
from tests.database import MartenDatabases

SUITES = {
    ProjectionLifecycle.INLINE: "FetchLatestCompliance",
    ProjectionLifecycle.LIVE: "LiveFetchLatestCompliance",
    ProjectionLifecycle.ASYNC: "AsyncFetchLatestCompliance",
}


def ports(*names: str, kinds: tuple[ProjectionLifecycle, ...] = tuple(ProjectionLifecycle)) -> pytest.MarkDecorator:
    suites = [f"{key}{SUITES[kind]}" for key in ("", "StringKeyed") for kind in kinds]
    return pytest.mark.compliance(*(f"{suite}.{name}" for suite in suites for name in names))


class Started(BaseModel):
    pass


class Bumped(BaseModel):
    pass


class Replaced(BaseModel):
    """The aggregate is another object after this event, with the same count."""


type CounterEvent = Started | Bumped | Replaced


class _Counter(BaseModel):
    count: int = 0

    def evolve(self, event: CounterEvent) -> _Counter:
        match event:
            case Started():
                pass
            case Bumped():
                self.count += 1
            case Replaced():
                return self.model_copy()
        return self


class Counter(_Counter):
    id: UUID


class KeyedCounter(_Counter):
    id: str


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True)

    count: int = 0

    def evolve(self, event: CounterEvent) -> _Frozen:
        return self.model_copy(update={"count": self.count + isinstance(event, Bumped)})


class FrozenCounter(_Frozen):
    id: UUID


class KeyedFrozenCounter(_Frozen):
    id: str


class Case:
    """A stream in which one event was counted, and the kind of session that reads it."""

    def __init__(self, store: DocumentStore, model: type[Any], *, identity_map: bool) -> None:
        self.store, self.model, self.identity_map = store, model, identity_map
        self.stream: StreamId = uuid4() if store.options.stream_identity is StreamIdentity.GUID else uuid4().hex

    def session(self) -> Any:  # noqa: ANN401
        return self.store.identity_session() if self.identity_map else self.store.lightweight_session()

    async def start(self) -> None:
        async with self.session() as session:
            session.events.start_stream(self.stream, Started(), Bumped())
            await session.save_changes()

    async def latest(self, session: Any) -> int:  # noqa: ANN401
        return (await session.events.fetch_latest(self.model, self.stream)).count  # type: ignore[no-any-return]

    async def projected(self, session: Any) -> int:  # noqa: ANN401
        return (await session.events.project_latest(self.model, self.stream)).count  # type: ignore[no-any-return]

    async def assert_saved(self, count: int) -> None:
        async with self.store.query_session() as session:
            assert await self.latest(session) == count
            folded = await session.events.aggregate_stream(self.model, self.stream)
            assert folded is not None
            assert folded.count == count


@pytest.fixture(params=ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
def lifecycle(request: pytest.FixtureRequest) -> Any:  # noqa: ANN401
    return request.param


@pytest.fixture(params=StreamIdentity, ids=lambda identity: identity.name.lower())
async def store(
    request: pytest.FixtureRequest, marten_databases: MartenDatabases, lifecycle: ProjectionLifecycle
) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(stream_identity=request.param, auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.new(options), options) as store:
        if lifecycle is not ProjectionLifecycle.LIVE:
            for model in models(store):
                store.projections.snapshot(model, SnapshotLifecycle[lifecycle.name])
        yield store


def models(store: DocumentStore) -> tuple[type[Any], type[Any]]:
    by_guid = store.options.stream_identity is StreamIdentity.GUID
    return (Counter, FrozenCounter) if by_guid else (KeyedCounter, KeyedFrozenCounter)


@pytest.fixture(params=[False, True], ids=["lightweight", "identity"])
def identity_map(request: pytest.FixtureRequest) -> Any:  # noqa: ANN401
    return request.param


@pytest.fixture(params=[False, True], ids=["mutable", "frozen"])
async def case(request: pytest.FixtureRequest, store: DocumentStore, *, identity_map: bool) -> Case:
    case = Case(store, models(store)[request.param], identity_map=identity_map)
    await case.start()
    return case


@ports("project_latest_applies_the_appended_event_once", "project_latest_answers_the_same_when_called_twice")
async def test_projecting_twice(case: Case) -> None:
    async with case.session() as session:
        stream = await session.events.fetch_for_writing(case.model, case.stream)
        assert stream.aggregate.count == 1
        stream.append(Bumped())
        assert [await case.projected(session), await case.projected(session)] == [2, 2]
        assert stream.aggregate.count == 1  # Marten saves a query by changing this one, but only if it is mutable.


@ports("project_latest_after_fetch_latest_applies_the_appended_event_once")
async def test_projecting_after_reading(case: Case) -> None:
    async with case.session() as session:
        (await session.events.fetch_for_writing(case.model, case.stream)).append(Bumped())
        # What is saved, and only that. In Marten, the first read of some aggregates has the pending event as well.
        assert await case.latest(session) == 1
        assert await case.projected(session) == 2
        assert await case.latest(session) == 1


@ports("committing_after_project_latest_leaves_the_aggregate_counted_once")
async def test_saving_after_projecting(case: Case) -> None:
    async with case.session() as session:
        (await session.events.fetch_for_writing(case.model, case.stream)).append(Bumped())
        await case.projected(session)
        await session.save_changes()
        assert await case.latest(session) == 2
    await case.assert_saved(2)


@ports(
    "reads_after_the_commit_include_the_committed_event",
    "project_latest_applies_an_event_appended_after_the_commit",
)
async def test_reading_after_the_save(case: Case) -> None:
    async with case.session() as session:
        (await session.events.fetch_for_writing(case.model, case.stream)).append(Bumped())
        await session.save_changes()
        assert [await case.latest(session), await case.latest(session), await case.projected(session)] == [2, 2, 2]
        session.events.append(case.stream, Bumped())
        assert await case.projected(session) == 3


@ports("fetch_latest_answers_the_same_twice_when_an_event_replaces_the_aggregate")
async def test_an_event_that_replaces_the_aggregate(case: Case) -> None:
    async with case.session() as session:
        (await session.events.fetch_for_writing(case.model, case.stream)).append(Bumped(), Replaced())
        await session.save_changes()
        assert [await case.latest(session), await case.latest(session)] == [2, 2]


@ports(
    "project_latest_in_an_identity_session_folds_onto_the_tracked_document_once",
    kinds=(ProjectionLifecycle.INLINE,),
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE], indirect=True)
@pytest.mark.parametrize("load_first", [False, True])
async def test_a_document_that_the_session_knows(store: DocumentStore, *, load_first: bool) -> None:
    case = Case(store, models(store)[0], identity_map=True)
    await case.start()
    async with case.session() as session:
        tracked = await session.load(case.model, case.stream) if load_first else None
        (await session.events.fetch_for_writing(case.model, case.stream)).append(Bumped())
        assert [await case.projected(session), await case.projected(session)] == [2, 2]
        assert tracked is None or tracked.count == 1
        await session.save_changes()
    await case.assert_saved(2)


@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE], indirect=True)
@pytest.mark.parametrize("load_first", [False, True])
async def test_a_pending_change_of_the_snapshot(store: DocumentStore, *, identity_map: bool, load_first: bool) -> None:
    """A save does everything it was told to: the document is stored, and then the event is applied to it.

    In Marten, it depends on the kind of session, and on earlier reads, whether the change of the document is lost.
    """
    case = Case(store, models(store)[0], identity_map=identity_map)
    await case.start()
    async with case.session() as session:
        document = await session.load(case.model, case.stream) if load_first else case.model(id=case.stream)
        document.count = 10
        session.store(document)
        session.events.append(case.stream, Bumped())
        assert await case.projected(session) == 2
        assert document.count == 10
        await session.save_changes()
    async with case.session() as session:
        assert await case.latest(session) == 11


@ports("project_latest_on_an_async_aggregate_leaves_the_snapshot_to_the_daemon", kinds=(ProjectionLifecycle.ASYNC,))
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.ASYNC], indirect=True)
async def test_the_daemon_writes_the_snapshot(case: Case) -> None:
    daemon = case.store.projection_daemon()
    await daemon.catch_up()
    async with case.session() as session:
        (await session.events.fetch_for_writing(case.model, case.stream)).append(Bumped())
        assert await case.projected(session) == 2
        await session.save_changes()
    async with case.session() as session:
        assert (await session.load(case.model, case.stream)).count == 1
    await daemon.catch_up()
    async with case.session() as session:
        assert (await session.load(case.model, case.stream)).count == 2
    await case.assert_saved(2)
