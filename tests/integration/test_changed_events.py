"""A projection can change the events that it gets, and nobody else notices."""

from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionLifecycle,
    SingleStreamProjection,
    StoreOptions,
)
from tests.database import MartenDatabases

OPTIONS = DaemonOptions(batch_size=3, fast_polling=timedelta(milliseconds=20), slow_polling=timedelta(seconds=0.05))


class Item(BaseModel):
    name: str


class Ordered(BaseModel):
    region: str
    count: int
    items: list[Item] = []


class Basket(BaseModel):
    id: UUID
    items: list[Item] = []
    count: int = 0


class Region(BaseModel):
    id: str
    items: list[Item] = []
    count: int = 0


def take(state: Any, event: Event[Ordered]) -> Any:  # noqa: ANN401
    """Counts what the event has, keeps parts of it, and leaves it spoiled."""
    state.count += event.data.count
    state.items += event.data.items
    event.data.count = 1000
    for item in event.data.items:
        item.name += "!"
    event.data.items = [Item(name="spoiled")]
    return state


class Baskets(SingleStreamProjection[Basket]):
    name = "Baskets"
    fails = False

    def evolve(self, basket: Basket | None, id: UUID, event: Event[Ordered]) -> Basket:  # noqa: A002
        result: Basket = take(basket or Basket(id=id), event)
        if self.fails and event.sequence == 5:
            self.fails = False
            raise ConnectionError("once")
        return result


class Regions(MultiStreamProjection[Region]):
    name = "Regions"

    def __init__(self) -> None:
        super().__init__()
        self.identity(Ordered, lambda event: event.region)

    def evolve(self, region: Region | None, id: str, event: Event[Ordered]) -> Region:  # noqa: A002
        result: Region = take(region or Region(id=id), event)
        return result


type Register = Callable[[DocumentStore, Baskets], None]


def alone(store: DocumentStore, baskets: Baskets) -> None:
    store.projections.add(baskets, ProjectionLifecycle.ASYNC)
    store.projections.add(Regions(), ProjectionLifecycle.ASYNC)


def together(store: DocumentStore, baskets: Baskets) -> None:
    both = store.projections.composite("Both")
    both.add(baskets)
    both.add(Regions())


@pytest.mark.parametrize("register", [alone, together])
@pytest.mark.parametrize("way", ["catch up", "background", "rebuild", "after a failure"])
async def test_changing_events(marten_databases: MartenDatabases, register: Register, way: str) -> None:
    options = StoreOptions(schema=f"changed_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    store, baskets = DocumentStore(marten_databases.empty(), options), Baskets()
    baskets.fails = way == "after a failure"
    register(store, baskets)
    async with store:
        await change_events(store, way)


async def change_events(store: DocumentStore, way: str) -> None:
    streams = [uuid4(), uuid4()]
    async with store.lightweight_session() as session:
        for i in range(8):
            session.events.append(streams[i % 2], Ordered(region="north", count=1, items=[Item(name=str(i))]))
        await session.save_changes()
    daemon = store.projection_daemon(replace(OPTIONS, max_parked=0) if way == "after a failure" else OPTIONS)
    if way == "background":
        async with daemon:
            await store.wait_for_non_stale_projection_data(timedelta(seconds=15))
    else:
        if way == "after a failure":
            with pytest.raises(Exception, match="once"):
                await daemon.catch_up()
        await daemon.catch_up()
        if way == "rebuild":
            await daemon.rebuild_all()
    async with store.query_session() as session:
        baskets_found = await session.load_many(Basket, streams)
        region = await session.load(Region, "north")
        events = await session.events.fetch_stream(streams[0])
    assert sorted(basket.count for basket in baskets_found) == [4, 4]
    assert region is not None
    assert region.count == 8
    # What belongs to an event is spoiled where it was kept, but only once: each projection has its own.
    kept = [item.name for basket in baskets_found for item in basket.items]
    assert sorted(kept) == [f"{i}!" for i in range(8)]
    assert sorted(item.name for item in region.items) == [f"{i}!" for i in range(8)]
    assert [event.data.count for event in events] == [1] * 4
