"""Watching how aggregates change with each event. Ports ``ProjectionStepThroughCompliance``."""

from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    applies,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "ProjectionStepThrough"


class Begun(BaseModel):
    ship: str


class Visited(BaseModel):
    port: str


class Sunk(BaseModel):
    pass


class Voyage(BaseModel):
    id: UUID
    version: int = 0
    ship: str
    ports: list[str] = []

    @classmethod
    def create(cls, event: Event[Begun]) -> Voyage:
        assert isinstance(event.stream_id, UUID)
        return cls(id=event.stream_id, ship=event.data.ship)

    @applies
    def on_visited(self, event: Visited) -> None:
        self.ports.append(event.port)
        if event.port == "Atlantis":
            raise ValueError("no such port")

    def should_delete(self, _: Sunk) -> bool:
        return True


class Port(BaseModel):
    id: str
    visits: int = 0


class Ports(MultiStreamProjection[Port]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Visited, lambda event: event.port)

    @applies
    def on_visited(self, _: Visited, port: Port) -> None:
        port.visits += 1


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    store = DocumentStore(marten_databases.new(options), options)
    store.projections.snapshot(Voyage, SnapshotLifecycle.INLINE)
    store.projections.add(Ports(), ProjectionLifecycle.ASYNC)
    store.events.register(Begun, Visited, Sunk)
    async with store:
        yield store


async def sail(store: DocumentStore, *events: BaseModel) -> list[Event]:  # type: ignore[type-arg]
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()
        return await session.events.fetch_stream(stream)


REPLAY = "EventSourcingTests.projection_replay_tests"
BEAGLE = (Begun(ship="Beagle"), Visited(port="Plymouth"), Visited(port="Bahia"))


@pytest.mark.baseline(f"{REPLAY}.run_projection_typed_replays_events_with_per_step_state")
@ports(SUITE, "each_typed_step_holds_the_state_as_of_that_step", "each_step_by_name_holds_the_state_as_of_that_step")
async def test_each_step(store: DocumentStore) -> None:
    events = await sail(store, *BEAGLE)
    async with store.query_session() as session:
        steps = await session.events.step_through(Voyage, events)
        assert await session.events.step_through(Voyage, []) == []
        assert steps[-1].after == await session.load(Voyage, events[0].stream_id)
    assert [step.event for step in steps] == events
    assert [step.error for step in steps] == [None] * 3
    assert steps[0].before is None
    assert [step.after.ports for step in steps if step.after] == [[], ["Plymouth"], ["Plymouth", "Bahia"]]
    assert [step.after.version for step in steps if step.after] == [1, 2, 3]
    assert steps[2].before is steps[1].after


@pytest.mark.baseline(f"{REPLAY}.run_projection_typed_uses_starting_state_for_pagination")
@ports(SUITE, "a_starting_state_is_left_as_it_was")
async def test_a_starting_state(store: DocumentStore) -> None:
    events = await sail(store, *BEAGLE)
    start = Voyage(id=uuid4(), ship="Endeavour", ports=["Madeira"])
    async with store.query_session() as session:
        steps = await session.events.step_through(Voyage, events[1:], start=start)
    assert steps[-1].after is not None
    assert steps[-1].after.ports == ["Madeira", "Plymouth", "Bahia"]
    assert start.ports == ["Madeira"]


@pytest.mark.baseline(f"{REPLAY}.run_projection_typed_continues_past_throwing_event")
async def test_errors_and_deletions(store: DocumentStore) -> None:
    events = await sail(store, *BEAGLE, Sunk(), Begun(ship="Beagle II"))
    [bad] = [event for event in await sail(store, *BEAGLE) if event.data == Visited(port="Bahia")]
    bad.data.port = "Atlantis"
    async with store.query_session() as session:
        steps = await session.events.step_through(Voyage, [*events[:2], bad, *events[2:]])
    failed = steps[2]
    assert isinstance(failed.error, ValueError)
    # What it did before it failed is undone.
    assert failed.after is failed.before
    assert [step.after.ports if step.after else None for step in steps] == [
        [],
        ["Plymouth"],
        ["Plymouth"],
        ["Plymouth", "Bahia"],
        None,
        [],
    ]


async def test_aggregates_of_many_streams(store: DocumentStore) -> None:
    events = [*await sail(store, *BEAGLE), *await sail(store, Begun(ship="Pinta"), Visited(port="Bahia"))]
    async with store.query_session() as session:
        found = await session.events.step_through_all(Port, events)
        voyages = await session.events.step_through_all(Voyage, events)
        assert await session.query(Port).to_list() == []
        with pytest.raises(ConfigurationError, match="built from many streams"):
            await session.events.step_through(Port, events)
    assert {name: [step.after.visits for step in steps if step.after] for name, steps in found.items()} == {
        "Plymouth": [1],
        "Bahia": [1, 2],
    }
    assert [len(steps) for steps in voyages.values()] == [3, 2]
