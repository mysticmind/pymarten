"""Ports ``LiveAggregationCompliance``."""

import asyncio
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import DocumentStore, applies

SUITE = "LiveAggregationCompliance"


class TrailStarted(BaseModel):
    name: str


class MilesWalked(BaseModel):
    miles: int


class TrailAbandoned(BaseModel):
    pass


class ComplianceTrail(BaseModel):
    id: UUID | None = None
    name: str = ""
    miles: int = 0

    @classmethod
    def create(cls, event: TrailStarted) -> ComplianceTrail:
        return cls(name=event.name)

    @applies
    def on_walked(self, event: MilesWalked) -> None:
        self.miles += event.miles

    @applies
    def on_abandoned(self, _: TrailAbandoned) -> ComplianceTrail | None:
        return None


STARTED = TrailStarted(name="Pennine Way")


async def a_trail(store: DocumentStore, *events: BaseModel) -> UUID:
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, *events, aggregate=ComplianceTrail)
        await session.save_changes()
    return stream_id


@pytest.mark.compliance(f"{SUITE}.aggregate_stream_folds_every_event")
async def test_folds_every_event(store: DocumentStore) -> None:
    stream_id = await a_trail(store, STARTED, MilesWalked(miles=12), MilesWalked(miles=9))
    async with store.query_session() as session:
        trail = await session.events.aggregate_stream(ComplianceTrail, stream_id)
    assert trail == ComplianceTrail(id=stream_id, name="Pennine Way", miles=21)


@pytest.mark.compliance(f"{SUITE}.aggregate_stream_bounded_by_version")
async def test_bounded_by_version(store: DocumentStore) -> None:
    stream_id = await a_trail(store, STARTED, MilesWalked(miles=12), MilesWalked(miles=9))
    async with store.query_session() as session:
        trail = await session.events.aggregate_stream(ComplianceTrail, stream_id, version=2)
    assert trail is not None
    assert trail.miles == 12


@pytest.mark.compliance(f"{SUITE}.aggregate_stream_bounded_by_timestamp")
async def test_bounded_by_timestamp(store: DocumentStore) -> None:
    stream_id = await a_trail(store, STARTED, MilesWalked(miles=12))
    await asyncio.sleep(0.05)
    async with store.lightweight_session() as session:
        session.events.append(stream_id, MilesWalked(miles=9))
        await session.save_changes()
        _, second, third = await session.events.fetch_stream(stream_id)
        cutoff = second.timestamp + (third.timestamp - second.timestamp) / 2
        trail = await session.events.aggregate_stream(ComplianceTrail, stream_id, timestamp=cutoff)
    assert trail is not None
    assert trail.miles == 12


@pytest.mark.compliance(f"{SUITE}.aggregate_stream_for_an_unknown_stream_is_null")
async def test_an_unknown_stream_is_none(store: DocumentStore) -> None:
    async with store.query_session() as session:
        assert await session.events.aggregate_stream(ComplianceTrail, uuid4()) is None


@pytest.mark.compliance(f"{SUITE}.aggregate_stream_is_null_once_the_fold_deletes_the_aggregate")
@pytest.mark.compliance(f"{SUITE}.aggregate_stream_to_last_known_walks_back_past_the_deletion")
async def test_a_deleted_aggregate_is_none_but_its_last_state_is_known(store: DocumentStore) -> None:
    stream_id = await a_trail(store, STARTED, MilesWalked(miles=12), TrailAbandoned())
    async with store.query_session() as session:
        assert await session.events.aggregate_stream(ComplianceTrail, stream_id) is None
        trail = await session.events.aggregate_stream_to_last_known(ComplianceTrail, stream_id)
    assert trail is not None
    assert (trail.name, trail.miles) == ("Pennine Way", 12)


@pytest.mark.compliance(f"{SUITE}.aggregate_stream_to_last_known_matches_aggregate_stream_when_nothing_is_deleted")
async def test_the_last_state_is_the_current_one_when_nothing_is_deleted(store: DocumentStore) -> None:
    stream_id = await a_trail(store, STARTED, MilesWalked(miles=12))
    async with store.query_session() as session:
        last_known = await session.events.aggregate_stream_to_last_known(ComplianceTrail, stream_id)
        assert last_known is not None
        assert last_known == await session.events.aggregate_stream(ComplianceTrail, stream_id)
