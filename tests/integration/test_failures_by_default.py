"""What happens to projections that fail if nobody has chosen anything, and how such a failure is recorded."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    MultiStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    applies,
)
from pymarten.errors import SerializationError
from tests.database import MartenDatabases

DEFAULTS = "CoreTests.RestoreV9DefaultsTests"
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=20), slow_polling=timedelta(milliseconds=50))


class Weighed(BaseModel):
    weight: int


class Scale(BaseModel):
    id: UUID
    weights: list[int] = []

    @applies
    def weighed(self, event: Weighed) -> None:
        if event.weight < 0:
            raise ValueError("nothing is that light")
        self.weights.append(event.weight)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"failures_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.projections.snapshot(Scale, SnapshotLifecycle.ASYNC)
        yield store


async def weigh(store: DocumentStore, *weights: int) -> UUID:
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream, *(Weighed(weight=weight) for weight in weights))
        await session.save_changes()
    return stream


async def spoil(store: DocumentStore, stream: UUID, version: int, change: str) -> None:
    async with store.lightweight_session() as session:
        found = [event.sequence for event in await session.events.fetch_stream(stream)]
        session.queue_sql(
            t"update {store.options.schema:i}.mt_events set {sql.SQL(change):q} where seq_id = {found[version - 1]}"
        )
        await session.save_changes()


UNREADABLE = """data = '{"Weight": "heavy"}'"""


@pytest.mark.baseline(
    f"{DEFAULTS}.async_projection_errors_park_by_default",
    f"{DEFAULTS}.rebuild_errors_still_pause_by_default",
    f"{DEFAULTS}.the_side_effect_gate_is_on_by_default_in_jasperfx_3",
)
async def test_documents_are_parked(store: DocumentStore) -> None:
    good, light, garbled, strange = [await weigh(store, *weights) for weights in ((1, 2), (3, -1, 4), (5, 6), (7, 8))]
    await spoil(store, garbled, 2, UNREADABLE)
    await spoil(store, strange, 1, "type = 'nobody_knows', mt_dotnet_type = 'Nobody.Knows, Nothing'")
    daemon = store.projection_daemon(QUICK)
    await daemon.catch_up()
    parked = {row.identity: row.failure_category for row in await daemon.parked_identities()}
    assert parked == {light: "ApplyEvent", garbled: "EventSerialization"}

    async def weights() -> dict[UUID, list[int]]:
        async with store.query_session() as session:
            return {scale.id: scale.weights for scale in await session.query(Scale).to_list()}

    # Those that failed stay as they were before these events, which wait together with the first bad one.
    expected = {good: [1, 2], strange: [8]}
    assert await weights() == expected
    # A rebuild stops at the first event that fails instead, and leaves everything as it was.
    with pytest.raises((ValueError, SerializationError)):
        await daemon.rebuild(Scale)
    assert await weights() == expected
    assert MultiStreamProjection.gate_side_effects_behind_prior_version


@pytest.mark.baseline(
    "CoreTests.EventFailureContextTests.deserialization_failure_declares_its_category_and_names_the_event",
    "CoreTests.EventFailureContextTests.shard_failure_classifies_a_deserialization_failure_through_wrapping",
)
async def test_the_event_that_cannot_be_read_is_named(store: DocumentStore) -> None:
    stream = await weigh(store, 1, 2, 3)
    await spoil(store, stream, 3, UNREADABLE)
    async with store.projection_daemon(replace(QUICK, park_failures=False)):
        async with asyncio.timeout(30):
            while (found := await store.progress_of(Scale)) is None or found.failure is None:  # noqa: ASYNC110
                await asyncio.sleep(0.05)
        assert (found.status, found.failure.category) == ("Paused", "EventSerialization")
        assert (found.failure.event_sequence, found.failure.event_type) == (3, "weighed")
