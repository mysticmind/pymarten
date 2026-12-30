"""The daemon loads the next events while it applies those before."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from dataclasses import replace
from datetime import timedelta
from typing import Any, override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    Event,
    ProjectionLifecycle,
    QuerySession,
    SingleStreamProjection,
    StoreOptions,
)
from pymarten.events.daemon import ProjectionDaemon
from pymarten.events.subscriptions import EventRange
from tests.database import MartenDatabases

EVENTS, PAGE = 50, 10
OPTIONS = DaemonOptions(batch_size=PAGE, fast_polling=timedelta(milliseconds=20), slow_polling=timedelta(seconds=0.05))


class Added(BaseModel):
    amount: int


class Total(BaseModel):
    id: UUID
    amount: int = 0
    times: int = 0


class Totals(SingleStreamProjection[Total]):
    name = "Totals"

    def __init__(self) -> None:
        super().__init__()
        self.fail_at: int | None = None
        self.before_applying: Callable[[], Awaitable[None]] | None = None

    @override
    async def enrich_events(self, session: QuerySession, events: Sequence[Event[Any]]) -> None:
        if self.before_applying is not None:
            await self.before_applying()

    def evolve(self, total: Total | None, id: UUID, event: Event[Added]) -> Total:  # noqa: A002
        if event.sequence == self.fail_at:
            self.fail_at = None
            raise ConnectionError("once")
        total = total or Total(id=id)
        return total.model_copy(update={"amount": total.amount + event.data.amount, "times": total.times + 1})


class World:
    def __init__(self, store: DocumentStore, projection: Totals) -> None:
        self.store = store
        self.projection = projection
        self.stream = uuid4()

    async def append(self, count: int) -> None:
        async with self.store.lightweight_session() as session:
            session.events.append(self.stream, *(Added(amount=i) for i in range(count)))
            await session.save_changes()

    async def total(self) -> Total | None:
        async with self.store.query_session() as session:
            return await session.load(Total, self.stream)


@pytest.fixture
async def world(marten_databases: MartenDatabases) -> AsyncGenerator[World]:
    options = StoreOptions(schema=f"ahead_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    store, projection = DocumentStore(marten_databases.empty(), options), Totals()
    store.projections.add(projection, ProjectionLifecycle.ASYNC)
    async with store:
        world = World(store, projection)
        await world.append(EVENTS)
        yield world


@pytest.fixture
def loads(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int, str]]:
    """Where each page begins that was loaded, and the task that did it."""
    seen: list[tuple[int, str]] = []
    load = ProjectionDaemon._load

    async def note(self: ProjectionDaemon, *args: Any, **settings: Any) -> EventRange:  # noqa: ANN401
        after = args[2]
        task = asyncio.current_task()
        seen.append((after, task.get_name() if task else ""))
        return await load(self, *args, **settings)

    monkeypatch.setattr(ProjectionDaemon, "_load", note)
    return seen


EXPECTED = {"amount": sum(range(EVENTS)), "times": EVENTS}


@pytest.mark.parametrize("way", ["rebuild", "catch up", "background"])
async def test_every_page_is_loaded_once(world: World, loads: list[tuple[int, str]], way: str) -> None:
    daemon = world.store.projection_daemon(OPTIONS)
    if way == "background":
        async with daemon:
            await world.store.wait_for_non_stale_projection_data(timedelta(seconds=15))
    else:
        await (daemon.rebuild("Totals") if way == "rebuild" else daemon.catch_up())
    # A rebuild is one transaction anyway, so it takes four times as many at once.
    assert [after for after, _ in loads] == ([0, 40] if way == "rebuild" else [0, 10, 20, 30, 40])
    # Only the first one had to be waited for by the task that applies them.
    assert len({task for _, task in loads}) == len(loads)
    total = await world.total()
    assert total is not None
    assert total.model_dump(exclude={"id"}) == EXPECTED


async def test_after_a_failure_events_are_loaded_again(world: World, loads: list[tuple[int, str]]) -> None:
    async def wait_for_the_next_page() -> None:
        while world.projection.fail_at is not None and loads[-1][0] == 10:  # noqa: ASYNC110
            await asyncio.sleep(0.01)

    world.projection.fail_at, world.projection.before_applying = 15, wait_for_the_next_page
    daemon = world.store.projection_daemon(OPTIONS)
    with pytest.raises(ConnectionError):
        await daemon.catch_up()
    async with world.store.lightweight_session() as session:  # Somebody corrects a later event in the meantime.
        event = (await session.events.fetch_stream(world.stream))[25]
        session.events.overwrite_event(replace(event, data=Added(amount=1000)))
        await session.save_changes()
    await daemon.catch_up()
    assert [after for after, _ in loads].count(20) == 2
    total = await world.total()
    assert total is not None
    assert total.times == EVENTS
    assert total.amount == sum(range(EVENTS)) - 25 + 1000


async def test_loading_in_advance_may_fail(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    load, main = ProjectionDaemon._load, asyncio.current_task()

    async def fail_elsewhere(*args: Any, **settings: Any) -> EventRange:  # noqa: ANN401
        if asyncio.current_task() is not main:
            raise ConnectionError("lost")
        return await load(*args, **settings)

    monkeypatch.setattr(ProjectionDaemon, "_load", fail_elsewhere)
    await world.store.projection_daemon(OPTIONS).rebuild("Totals")
    total = await world.total()
    assert total is not None
    assert total.times == EVENTS


async def test_without_a_spare_connection_it_takes_turns(
    world: World, loads: list[tuple[int, str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("pymarten.events.daemon._AT_ONCE", 1)
    async with asyncio.timeout(15):
        await world.store.projection_daemon(OPTIONS).rebuild("Totals")
    assert len({task for _, task in loads}) == 1
    total = await world.total()
    assert total is not None
    assert total.times == EVENTS


async def test_another_process_may_have_gone_on(world: World) -> None:
    """Two daemons that catch up by turns apply each event once, whatever they have loaded."""
    first, second = world.store.projection_daemon(OPTIONS), world.store.projection_daemon(OPTIONS)
    async with asyncio.timeout(30):
        await asyncio.gather(first.catch_up(), second.catch_up())
    total = await world.total()
    assert total is not None
    assert total.model_dump(exclude={"id"}) == EXPECTED
