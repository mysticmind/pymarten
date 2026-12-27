"""Ports ``StreamReadCompliance``."""

import asyncio
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import DocumentStore

SUITE = "StreamReadCompliance"


class ExpeditionPlanned(BaseModel):
    destination: str


class SuppliesLoaded(BaseModel):
    crates: int


class CampMade(BaseModel):
    place: str


class ExpeditionFinished(BaseModel):
    pass


class ComplianceAccount(BaseModel):
    id: UUID


@pytest.fixture
async def stream_id(store: DocumentStore) -> UUID:
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(
            stream_id,
            ExpeditionPlanned(destination="The North"),
            SuppliesLoaded(crates=12),
            CampMade(place="Base Camp"),
            ExpeditionFinished(),
        )
        await session.save_changes()
    return stream_id


@pytest.mark.compliance(f"{SUITE}.fetch_stream_returns_every_event_in_order")
async def test_fetch_stream_returns_every_event_in_order(store: DocumentStore, stream_id: UUID) -> None:
    async with store.query_session() as session:
        events = await session.events.fetch_stream(stream_id)
    assert [event.version for event in events] == [1, 2, 3, 4]
    assert [type(event.data) for event in events] == [ExpeditionPlanned, SuppliesLoaded, CampMade, ExpeditionFinished]
    assert {event.stream_id for event in events} == {stream_id}
    sequences = [event.sequence for event in events]
    assert sequences == sorted(sequences)
    assert events[0].type_name == "expedition_planned"


@pytest.mark.parametrize(
    ("bounds", "versions"),
    [
        pytest.param({"version": 2}, [1, 2], marks=pytest.mark.compliance(f"{SUITE}.fetch_stream_bounded_by_version")),
        pytest.param(
            {"from_version": 3}, [3, 4], marks=pytest.mark.compliance(f"{SUITE}.fetch_stream_from_a_starting_version")
        ),
        pytest.param(
            {"version": 3, "from_version": 2},
            [2, 3],
            marks=pytest.mark.compliance(f"{SUITE}.fetch_stream_within_a_version_window"),
        ),
    ],
)
async def test_fetch_stream_within_bounds(
    store: DocumentStore, stream_id: UUID, bounds: dict[str, int], versions: list[int]
) -> None:
    async with store.query_session() as session:
        events = await session.events.fetch_stream(
            stream_id, version=bounds.get("version"), from_version=bounds.get("from_version")
        )
    assert [event.version for event in events] == versions


@pytest.mark.compliance(f"{SUITE}.fetch_stream_as_of_a_timestamp")
async def test_fetch_stream_as_of_a_timestamp(store: DocumentStore) -> None:
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, ExpeditionPlanned(destination="The North"), SuppliesLoaded(crates=12))
        await session.save_changes()
        await asyncio.sleep(0.05)
        session.events.append(stream_id, CampMade(place="Base Camp"), ExpeditionFinished())
        await session.save_changes()

        _, last_of_first, first_of_second, _ = await session.events.fetch_stream(stream_id)
        assert first_of_second.timestamp > last_of_first.timestamp
        cutoff = last_of_first.timestamp + (first_of_second.timestamp - last_of_first.timestamp) / 2
        as_of = await session.events.fetch_stream(stream_id, timestamp=cutoff)
    assert [event.version for event in as_of] == [1, 2]


@pytest.mark.compliance(f"{SUITE}.fetch_stream_for_an_unknown_stream_is_empty")
async def test_fetch_stream_for_an_unknown_stream_is_empty(store: DocumentStore) -> None:
    async with store.query_session() as session:
        assert await session.events.fetch_stream(uuid4()) == []


@pytest.mark.compliance(f"{SUITE}.fetch_stream_state_reports_version_and_timestamps")
async def test_fetch_stream_state_reports_version_and_timestamps(store: DocumentStore, stream_id: UUID) -> None:
    async with store.query_session() as session:
        state = await session.events.fetch_stream_state(stream_id)
    assert state is not None
    assert (state.id, state.version) == (stream_id, 4)
    assert state.last_timestamp >= state.created


@pytest.mark.compliance(f"{SUITE}.fetch_stream_state_for_an_unknown_stream_is_null")
async def test_fetch_stream_state_for_an_unknown_stream_is_none(store: DocumentStore) -> None:
    async with store.query_session() as session:
        assert await session.events.fetch_stream_state(uuid4()) is None


@pytest.mark.compliance(f"{SUITE}.stream_state_carries_the_aggregate_type_when_the_stream_was_typed")
async def test_stream_state_carries_the_aggregate_type(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        stream_id = session.events.start_stream(None, ExpeditionFinished(), aggregate=ComplianceAccount)
        await session.save_changes()
        state = await session.events.fetch_stream_state(stream_id)
    assert state is not None
    assert state.aggregate_type == "compliance_account"


@pytest.mark.compliance(f"{SUITE}.load_a_single_event_typed_and_untyped")
async def test_load_a_single_event_typed_and_untyped(store: DocumentStore, stream_id: UUID) -> None:
    async with store.query_session() as session:
        second = (await session.events.fetch_stream(stream_id))[1]
        typed = await session.events.load(second.id, SuppliesLoaded)
        untyped = await session.events.load(second.id)
        assert await session.events.load(second.id, CampMade) is None
    assert typed is not None
    assert (typed.data.crates, typed.version, typed.stream_id) == (12, 2, stream_id)
    assert untyped == second


@pytest.mark.compliance(f"{SUITE}.load_an_unknown_event_returns_null")
async def test_load_an_unknown_event_returns_none(store: DocumentStore) -> None:
    async with store.query_session() as session:
        assert await session.events.load(uuid4()) is None
