"""Settings of the event store that refuse something."""

from collections.abc import AsyncIterator
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    NewEvent,
    NewStream,
    StoreOptions,
    StreamIdentity,
    StreamTypeMissingError,
    applies,
)
from tests.database import MartenDatabases

TYPES = "EventSourcingTests.mandatory_stream_type_behavior"


class Rained(BaseModel):
    amount: int


class Puddle(BaseModel):
    id: str
    amount: int = 0

    @applies
    def fill(self, event: Rained) -> None:
        self.amount += event.amount


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"event_options_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING,
        unique_event_ids=True,
        index_event_types=True,
        mandatory_stream_types=True,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.events.register(Rained)
        yield store


@pytest.mark.baseline(
    f"{TYPES}.reject_new_stream_if_stream_type_is_omitted_for_string_identity",
    f"{TYPES}.throw_on_append_with_no_existing_stream",
)
async def test_mandatory_stream_types(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        with pytest.raises(StreamTypeMissingError):
            session.events.start_stream("a", Rained(amount=1))
        session.events.append("a", Rained(amount=1), Rained(amount=2))
        with pytest.raises(StreamTypeMissingError, match="Stream 'a' does not exist"):
            await session.save_changes()
        session.eject_all_pending_changes()
        assert await session.events.fetch_stream_state("a") is None
        session.events.start_stream("a", Rained(amount=1), aggregate=Puddle)
        await session.save_changes()
        session.events.append("a", Rained(amount=2))
        await session.save_changes()
        # This says what the stream is for.
        stream = await session.events.fetch_for_writing(Puddle, "b")
        stream.append(Rained(amount=3))
        await session.save_changes()
        state = await session.events.fetch_stream_state("b")
        assert state is not None
        assert state.aggregate_type == "puddle"
    with pytest.raises(StreamTypeMissingError):
        await store.bulk_insert_streams([NewStream(events=[Rained(amount=1)], id="c")])
    await store.bulk_insert_streams([NewStream(events=[Rained(amount=1)], id="c", aggregate=Puddle)])


async def test_unique_event_ids(store: DocumentStore) -> None:
    event = NewEvent(Rained(amount=1))
    async with store.lightweight_session() as session:
        session.events.start_stream("a", event, aggregate=Puddle)
        await session.save_changes()
        session.events.start_stream("b", event, aggregate=Puddle)
        with pytest.raises(psycopg.errors.UniqueViolation, match="idx_mt_events_event_id"):
            await session.save_changes()
