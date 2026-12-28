"""Which events are the first for a projection that the daemon runs.

Ports ``ProjectionValidationCompliance``.
"""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from datetime import UTC, datetime
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    EventProjection,
    MultiStreamProjection,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StartFrom,
    StoreOptions,
    applies,
    projects,
)
from pymarten.events.base import Projection
from pymarten.events.starting import FROM_BEGINNING
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

INLINE, ASYNC = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC
VALIDATION = "ProjectionValidation"

type OpenStore = Callable[[Callable[[DocumentStore], None]], Awaitable[DocumentStore]]


class Rung(BaseModel):
    bell: str = "small"


class Tower(BaseModel):
    id: UUID
    rings: int = 0

    @applies
    def on_rung(self, _: Rung) -> None:
        self.rings += 1


class Towers(SingleStreamProjection[Tower]):
    def __init__(self, version: int = 1, start_from: StartFrom = FROM_BEGINNING) -> None:
        self.version, self.start_from = version, start_from

    @applies
    def on_rung(self, _: Rung, tower: Tower) -> None:
        tower.rings += 1


class Bell(BaseModel):
    id: str
    rings: int = 0


class Bells(MultiStreamProjection[Bell]):
    def __init__(self, version: int = 1, start_from: StartFrom = FROM_BEGINNING) -> None:
        super().__init__()
        self.version, self.start_from = version, start_from
        self.identity(Rung, lambda event: event.bell)

    @applies
    def on_rung(self, _: Rung, bell: Bell) -> None:
        if bell.id == "cracked":
            raise ValueError("this one is cracked")
        bell.rings += 1


class Ring(BaseModel):
    id: UUID
    sequence: int


class Rings(EventProjection):
    def __init__(self, version: int = 1, start_from: StartFrom = FROM_BEGINNING) -> None:
        self.version, self.start_from = version, start_from

    @projects
    def on_rung(self, event: Event[Rung]) -> Ring:
        return Ring(id=event.id, sequence=event.sequence)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack() as stack:

        async def create(configure: Callable[[DocumentStore], None]) -> DocumentStore:
            store = DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY))
            store.events.register(Rung)
            configure(store)
            return await stack.enter_async_context(store)

        yield create


async def ring(store: DocumentStore, stream: UUID, times: int = 1) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream, *[Rung()] * times)
        await session.save_changes()


async def rings(store: DocumentStore) -> list[int]:
    """The events that `Rings` has seen."""
    async with store.query_session() as session:
        return sorted(each.sequence for each in await session.query(Ring).to_list())


def forget_rings(conninfo: str) -> None:
    """All versions of an event projection store the same documents."""
    with psycopg.connect(conninfo) as connection:
        connection.execute("delete from mt_doc_ring")


def progress(conninfo: str) -> dict[str, int]:
    with psycopg.connect(conninfo) as connection:
        return dict(connection.execute("select name, last_seq_id from mt_event_progression").fetchall())


# Settings that cannot work


MARK = StartFrom.prior_version("history")


@pytest.mark.baseline(
    "EventSourcingTests.refusing_subscribe_from_prior_version_mark.a_version_bumped_single_stream_projection_is_refused",
    "EventSourcingTests.refusing_subscribe_from_prior_version_mark"
    ".a_version_bumped_composite_projecting_an_aggregate_is_refused",
)
@ports(VALIDATION, "a_version_bumped_single_stream_projection_on_the_prior_mark_is_refused")
@ports(VALIDATION, "a_version_bumped_multi_stream_projection_on_the_prior_mark_is_refused")
@pytest.mark.parametrize(("projection", "document"), [(Towers(2, MARK), "Tower"), (Bells(2, MARK), "Bell")])
async def test_new_documents_would_lack_the_past(open_store: OpenStore, projection: Projection, document: str) -> None:
    def register(store: DocumentStore) -> None:
        with pytest.raises(ConfigurationError, match=f"documents of version 2 of {document} are in a new table"):
            store.projections.add(projection, ASYNC)
        composite = store.projections.composite("Both", version=2, start_from=MARK)
        with pytest.raises(ConfigurationError, match="Both cannot start where its prior version is"):
            composite.snapshot(Tower)

    await open_store(register)


@ports(VALIDATION, "a_version_bumped_aggregate_without_the_mark_is_accepted")
@ports(VALIDATION, "the_first_version_of_an_aggregate_with_the_mark_is_accepted")
@ports(VALIDATION, "an_inline_aggregate_with_the_mark_is_accepted")
@ports(VALIDATION, "a_version_bumped_event_projection_with_the_mark_is_accepted")
@pytest.mark.parametrize(
    ("projection", "lifecycle"),
    [(Towers(2), ASYNC), (Towers(1, MARK), ASYNC), (Towers(2, MARK), INLINE), (Rings(2, MARK), ASYNC)],
    ids=["without", "first", "inline", "events"],
)
async def test_other_projections_may_start_there(
    open_store: OpenStore, projection: Projection, lifecycle: ProjectionLifecycle
) -> None:
    store = await open_store(lambda store: store.projections.add(projection, lifecycle))
    await ring(store, uuid4())
    if lifecycle is ASYNC:
        await store.projection_daemon().catch_up()


# Where they start


async def test_from_the_beginning(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Rings(), ASYNC))
    await ring(store, uuid4(), 3)
    await store.projection_daemon().catch_up()
    assert await rings(store) == [1, 2, 3]


async def test_after_a_place_or_time(open_store: OpenStore, conninfo: str) -> None:
    """Rebuilds begin there too."""
    stream = uuid4()
    first = await open_store(lambda _: None)
    await ring(first, stream, 2)
    middle = datetime.now(UTC)
    await ring(first, stream, 2)
    starts = (StartFrom.sequence(1), StartFrom.time(middle))
    for version, (start, expected) in enumerate(zip(starts, ([2, 3, 4], [3, 4]), strict=True), start=1):
        projection = Rings(version, start)
        store = await open_store(lambda store, each=projection: store.projections.add(each, ASYNC))  # type: ignore[misc]
        daemon = store.projection_daemon()
        await daemon.catch_up()
        assert await rings(store) == expected
        await daemon.rebuild(Rings)
        assert await rings(store) == expected
        forget_rings(conninfo)


async def test_from_the_first_run(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Rings(1, StartFrom.first_run()), ASYNC))
    await ring(store, stream := uuid4(), 2)
    daemon = store.projection_daemon()
    await daemon.catch_up()
    await ring(store, stream)
    await daemon.catch_up()
    assert await rings(store) == [3]
    await daemon.rebuild(Rings)
    assert await rings(store) == [3]


@pytest.mark.baseline(
    "DaemonTests.converting_projection_from_inline_to_async.start_as_inline_move_to_async_and_just_continue"
)
@pytest.mark.parametrize("snapshot", [True, False], ids=["snapshot", "projection"])
async def test_from_inline_to_async(open_store: OpenStore, conninfo: str, *, snapshot: bool) -> None:
    def register(lifecycle: ProjectionLifecycle) -> Callable[[DocumentStore], None]:
        start = StartFrom.after_inline()
        if snapshot:
            return lambda store: store.projections.snapshot(Tower, SnapshotLifecycle[lifecycle.name], start_from=start)
        return lambda store: store.projections.add(Towers(1, start), lifecycle)

    async def count(store: DocumentStore, stream: UUID) -> int | None:
        async with store.query_session() as session:
            tower = await session.load(Tower, stream)
            return tower.rings if tower else None

    inline = await open_store(register(INLINE))
    await ring(inline, stream := uuid4(), 3)
    await ring(inline, gone := uuid4())
    with psycopg.connect(conninfo) as connection:
        # This would be gone if it were built again.
        connection.execute("update mt_doc_tower set data = jsonb_set(data, '{rings}', '30')")
        connection.execute("delete from mt_doc_tower where id = %s", (gone,))
    store = await open_store(register(ASYNC))
    daemon = store.projection_daemon()
    await daemon.catch_up()
    assert await count(store, stream) == 30
    assert await count(store, gone) is None
    # Later starts go on from there, and do not skip what came in between.
    await ring(store, stream, 2)
    await store.projection_daemon().catch_up()
    assert await count(store, stream) == 32
    # Rebuilds begin with the first event.
    await daemon.rebuild(Tower)
    assert await count(store, stream) == 5


@pytest.mark.baseline("DaemonTests.converting_projection_from_inline_to_async.start_against_an_empty_event_store")
async def test_nothing_is_skipped_after_an_empty_start(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Rings(1, StartFrom.after_inline()), ASYNC))
    await store.projection_daemon().catch_up()
    await ring(store, uuid4(), 2)
    await store.projection_daemon().catch_up()
    assert await rings(store) == [1, 2]


async def test_after_the_prior_version(open_store: OpenStore, conninfo: str) -> None:
    first = await open_store(lambda store: store.projections.add(Rings(), ASYNC))
    await ring(first, stream := uuid4(), 2)
    await first.projection_daemon().catch_up()
    await ring(first, stream)
    second = await open_store(lambda store: store.projections.add(Rings(2, MARK), ASYNC))
    forget_rings(conninfo)
    await second.projection_daemon().catch_up()
    assert await rings(second) == [3]
    # The place stays the same, even if the prior version goes on.
    await first.projection_daemon().catch_up()
    await ring(first, stream)
    third = await open_store(lambda store: store.projections.add(Rings(3, MARK), ASYNC))
    forget_rings(conninfo)
    await third.projection_daemon().catch_up()
    assert await rings(third) == [3, 4]
    with psycopg.connect(conninfo) as connection:
        marks = connection.execute("select name, tenant_id, mark from mt_event_range_marks").fetchall()
    assert marks == [("backfill:Rings:history", "", 2)]


async def test_without_a_prior_version(open_store: OpenStore) -> None:
    """Then the mark is where this version is, so that it misses nothing."""
    store = await open_store(lambda store: store.projections.add(Rings(1, MARK), ASYNC))
    await ring(store, uuid4(), 2)
    await store.projection_daemon().catch_up()
    assert await rings(store) == [1, 2]


async def test_a_composite(open_store: OpenStore, conninfo: str) -> None:
    def register(store: DocumentStore) -> None:
        composite = store.projections.composite("Both", start_from=StartFrom.sequence(2))
        composite.snapshot(Tower)
        composite.add(Rings(), stage=2)

    store = await open_store(register)
    await ring(store, stream := uuid4(), 3)
    await store.projection_daemon().catch_up()
    assert await rings(store) == [3]
    async with store.query_session() as session:
        assert await session.load(Tower, stream) == Tower(id=stream, rings=1)
    assert progress(conninfo)["Both:All"] == 3


# Rebuilding everything


async def test_rebuilding_all(open_store: OpenStore, conninfo: str) -> None:
    towers, bells = Towers(), Bells()

    def register(store: DocumentStore) -> None:
        store.projections.add(towers, INLINE)
        store.projections.add(bells, ASYNC)
        store.projections.composite("Both").add(Rings())

    store = await open_store(register)
    await ring(store, stream := uuid4(), 3)
    daemon = store.projection_daemon()
    await daemon.catch_up()

    async def current() -> tuple[int, int, list[int]]:
        async with store.query_session() as session:
            tower, bell = await session.load(Tower, stream), await session.load(Bell, "small")
            assert tower is not None
            assert bell is not None
            return tower.rings, bell.rings, await rings(store)

    def spoil() -> None:
        with psycopg.connect(conninfo) as connection:
            connection.execute("update mt_doc_tower set data = jsonb_set(data, '{rings}', '30')")
            connection.execute("update mt_doc_bell set data = jsonb_set(data, '{rings}', '30')")
            connection.execute("delete from mt_doc_ring")

    for at_once in (1, 4):
        spoil()
        assert await current() == (30, 30, [])
        await daemon.rebuild_all(at_once=at_once)
        assert await current() == (3, 3, [1, 2, 3])

    spoil()
    async with store.lightweight_session() as session:
        session.events.append(stream, Rung(bell="cracked"))
        await session.save_changes()
    with pytest.raises(ExceptionGroup) as raised:
        await daemon.rebuild_all()
    [error] = raised.value.exceptions
    assert "while rebuilding Bell" in error.__notes__
    # The others are right again.
    assert await current() == (4, 30, [1, 2, 3, 4])
    with pytest.raises(ConfigurationError, match="at least 1"):
        await daemon.rebuild_all(at_once=0)
