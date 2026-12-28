"""Which events a projection of many streams gives to its documents, and in which order."""

from collections.abc import Sequence
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    Event,
    EventGrouping,
    MultiStreamProjection,
    ProjectionLifecycle,
    QuerySession,
    StoreOptions,
    applies,
)
from tests.database import MartenDatabases

ORDER = "EventSourcingTests.multi_stream_projection_regressions"


class A(BaseModel):
    label: str


class B(BaseModel):
    label: str


class C(BaseModel):
    label: str


class View(BaseModel):
    id: str
    labels: list[str] = []


class Labelling(MultiStreamProjection[View]):
    @applies
    def on_any(self, event: A | B | C, view: View) -> None:
        view.labels.append(event.label)


class ByType(Labelling):
    def __init__(self) -> None:
        super().__init__()
        self.identity(A, lambda _: "all")
        self.identity(B, lambda _: "all")


class Grouping(Labelling):
    """Adds an event of its own in one of several places."""

    def __init__(self, place: str) -> None:
        super().__init__()
        self._place = place
        self.custom_grouping(self._group)

    async def _group(self, _: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
        first, second = events
        added: dict[str, list[Event[Any] | BaseModel]] = {
            "new, first": [C(label="c"), first, second],
            "new, last": [first, second, C(label="c")],
            "at the later one": [second, replace(second, id=uuid4(), data=C(label="c")), first],
            "at the earlier one": [first, replace(first, id=uuid4(), data=C(label="c")), second],
            "with other data": [first, replace(first, data=C(label="c")), second],
            "twice": [first, first, second, second],
        }
        for event in added[self._place]:
            grouping.add_event("all", event)


async def labels(databases: MartenDatabases, projection: Labelling, *events: BaseModel) -> list[str]:
    options = StoreOptions(schema=f"grouping_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(databases.empty(), options) as store, store.query_session() as query:
        store.projections.add(projection, ProjectionLifecycle.INLINE)
        async with store.lightweight_session() as session:
            session.events.start_stream(None, *events)
            await session.save_changes()
        inline = await query.load(View, "all")
        await store.projection_daemon().rebuild(type(projection))
        assert inline is not None
        assert await query.load(View, "all") == inline
        return inline.labels


@pytest.mark.baseline(f"{ORDER}.the_events_of_one_save")
async def test_rules_for_single_types_keep_the_order(marten_databases: MartenDatabases) -> None:
    events = [A(label="a1"), B(label="b1"), A(label="a2"), B(label="b2"), A(label="a3")]
    assert await labels(marten_databases, ByType(), *events) == ["a1", "b1", "a2", "b2", "a3"]


@pytest.mark.baseline(
    f"{ORDER}.a_new_event_added_before_the_save",
    f"{ORDER}.a_new_event_added_after_the_save",
    f"{ORDER}.an_event_with_the_later_events_sequence",
    f"{ORDER}.an_event_with_the_earlier_events_sequence",
    f"{ORDER}.an_event_made_with_WithData",
)
@pytest.mark.parametrize(
    ("place", "expected"),
    [
        ("new, first", "cab"),
        ("new, last", "cab"),
        ("at the later one", "abc"),
        ("at the earlier one", "acb"),
        ("with other data", "acb"),
        ("twice", "ab"),
    ],
)
async def test_added_events(marten_databases: MartenDatabases, place: str, expected: str) -> None:
    assert "".join(await labels(marten_databases, Grouping(place), A(label="a"), B(label="b"))) == expected


class Joined(BaseModel):
    pass


class Left(BaseModel):
    pass


class Insights(BaseModel):
    id: str
    new_customers: int = 0
    version: int = 0


class InsightsByMonth(MultiStreamProjection[Insights]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Event[Joined], lambda event: f"{event.timestamp:%Y-%m}")
        self.identity(Event[Left], lambda event: f"{event.timestamp:%Y-%m}")

    @applies
    def on_joined(self, _: Joined, insights: Insights) -> None:
        insights.new_customers += 1

    @applies
    def on_left(self, _: Left, insights: Insights) -> None:
        insights.new_customers -= 1


@pytest.mark.baseline(
    f"{ORDER}.CanUseIEventAsSourceForIdentity", f"{ORDER}.a_multi_stream_revision_past_int32_is_not_truncated"
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_metadata_and_large_numbers(marten_databases: MartenDatabases, lifecycle: ProjectionLifecycle) -> None:
    options = StoreOptions(schema=f"insights_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    conninfo, start = marten_databases.empty(), 2**31 + 5
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(InsightsByMonth(), lifecycle)
        await store.storage.apply_all_configured_changes_to_database()
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            sequence = sql.Literal(f"{options.schema}.mt_events_sequence")
            await connection.execute(sql.SQL("select setval({}, {})").format(sequence, sql.Literal(start - 1)))
        async with store.lightweight_session() as session:
            streams = [session.events.start_stream(None, Joined()) for _ in range(3)]
            await session.save_changes()
            session.events.append(streams[0], Left())
            await session.save_changes()
            await store.projection_daemon().catch_up()
            [insights] = await session.query(Insights).to_list()
            assert insights.new_customers == 2
            if lifecycle is ProjectionLifecycle.ASYNC:
                assert insights.version == start + 3


class Wall(BaseModel):
    id: UUID
    count: int = 0


class Raised(BaseModel):
    pass


class LookingUp(MultiStreamProjection[Wall]):
    """Only gives events to documents that exist, and looks for several of them at the same time."""

    def __init__(self) -> None:
        super().__init__()
        self.custom_grouping(self._group)

    async def _group(self, session: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
        known = await session.load_many(View, [f"{event.stream_id}" for event in events])
        ids = {view.id for view in known}
        for event in events:
            if f"{event.stream_id}" in ids:
                grouping.add_event(event.stream_id, event)

    @applies
    def on_raised(self, _: Raised, wall: Wall) -> None:
        wall.count += 1


@pytest.mark.baseline(f"{ORDER}.fetching_multiple_items_from_slicers_in_async_custom_projection")
async def test_grouping_with_the_help_of_documents(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(schema=f"walls_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        store.projections.add(LookingUp(), ProjectionLifecycle.ASYNC)
        streams = [session.events.start_stream(None, Raised(), Raised()) for _ in range(3)]
        session.store(*(View(id=f"{stream}") for stream in streams[:2]))
        await session.save_changes()
        await store.projection_daemon().catch_up()
        walls = await session.query(Wall).to_list()
        assert {wall.id: wall.count for wall in walls} == dict.fromkeys(streams[:2], 2)
