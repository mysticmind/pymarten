"""Events in a binary format. Ports ``BinaryEventSerializationCompliance``."""

import gzip
from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    SerializationError,
    SnapshotLifecycle,
    StoreOptions,
    applies,
    binary_event,
    fields,
)
from tests.database import MartenDatabases


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"BinaryEventSerializationCompliance.{name}" for name in names))


class ProbeLaunched(BaseModel):
    vehicle: str


class TelemetryBurst(BaseModel):
    channel: str
    samples: list[int]


@binary_event
class ProbeSeparated(BaseModel):
    stage: int


class Probe(BaseModel):
    id: UUID
    samples: int = 0

    @applies
    def on_burst(self, event: TelemetryBurst) -> None:
        self.samples += len(event.samples)


class Gzip:
    """Compressed, so not text."""

    def __init__(self) -> None:
        self.written = 0

    def serialize(self, data: BaseModel) -> bytes:
        self.written += 1
        return gzip.compress(data.model_dump_json().encode())

    def deserialize(self, event_type: type[Any], data: bytes) -> BaseModel:
        result: BaseModel = event_type.model_validate_json(gzip.decompress(data))
        return result


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY)) as store:
        yield store


async def append(store: DocumentStore, *events: BaseModel) -> UUID:
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, *events)
        await session.save_changes()
    return stream_id


async def fetch(store: DocumentStore, stream_id: UUID) -> list[Event[Any]]:
    async with store.query_session() as session:
        return await session.events.fetch_stream(stream_id)


BURST = TelemetryBurst(channel="wideband", samples=list(range(512)))


@pytest.mark.baseline(
    "EventSourcingTests.binary_event_serializer_promotion.a_serializer_implementing_only_the_core_contract_can_be_registered",
    "EventSourcingTests.binary_event_serializer_promotion.an_unmarked_event_type_stays_on_the_json_path",
    "EventSourcingTests.binary_event_serializer_promotion.the_default_serializer_may_be_registered_after_the_event_type",
    "EventSourcingTests.binary_event_serializer_promotion.the_promoted_jasperfx_binary_event_attribute_is_honored",
)
@ports(
    "a_binary_event_round_trips_through_the_registered_serializer",
    "the_registered_serializer_is_actually_the_one_that_ran",
    "json_and_binary_events_coexist_in_one_stream",
    "an_attribute_marked_event_uses_the_store_wide_default_serializer",
    "a_binary_payload_survives_bytes_that_are_not_valid_utf8_text",
)
async def test_binary_and_json_events_in_one_stream(store: DocumentStore) -> None:
    telemetry, others = Gzip(), Gzip()
    store.events.use_binary_serializer(TelemetryBurst, telemetry)
    store.events.default_binary_serializer = others
    events = [ProbeLaunched(vehicle="Kestrel"), BURST, ProbeSeparated(stage=1)]
    stream_id = await append(store, *events)
    assert (telemetry.written, others.written) == (1, 1)
    assert [event.data for event in await fetch(store, stream_id)] == events
    async with store.query_session() as session:
        found = await session.events.query_raw_event_data_only(TelemetryBurst).to_list()
        assert found == [BURST]
        query = session.events.query_raw_event_data_only(TelemetryBurst)
        with pytest.raises(ConfigurationError, match="fields of TelemetryBurst, which is stored as bytes"):
            await query.where(fields(TelemetryBurst).channel == "wideband").to_list()


@ports("a_binary_event_is_readable_through_live_aggregation")
async def test_projections_of_binary_events(store: DocumentStore) -> None:
    store.events.use_binary_serializer(TelemetryBurst, Gzip())
    store.projections.snapshot(Probe, SnapshotLifecycle.INLINE)
    stream_id = await append(store, BURST, BURST)
    async with store.query_session() as session:
        expected = Probe(id=stream_id, samples=1024)
        assert await session.events.aggregate_stream(Probe, stream_id) == expected
        assert await session.load(Probe, stream_id) == expected
    await store.projection_daemon().rebuild(Probe)
    async with store.query_session() as session:
        assert await session.load(Probe, stream_id) == expected


async def test_events_that_become_binary_later(conninfo: str, store: DocumentStore) -> None:
    stream_id = await append(store, BURST, ProbeLaunched(vehicle="Kestrel"))
    async with DocumentStore(conninfo, StoreOptions()) as later:
        later.events.use_binary_serializer(TelemetryBurst, Gzip())
        later.events.register(ProbeLaunched)
        [burst, launched] = before = await fetch(later, stream_id)
        assert burst.data == BURST
        result = await later.rewrite_stored_events(BaseModel)
        assert (result.rewritten, result.skipped) == (1, 0)
        assert result.bytes_after < result.bytes_before
        assert (await later.rewrite_stored_events(BaseModel)).rewritten == 0
        assert await fetch(later, stream_id) == before
        async with later.lightweight_session() as session:
            session.events.overwrite_event(replace(launched, data=BURST))
            await session.save_changes()
        assert [event.data for event in await fetch(later, stream_id)] == [BURST, BURST]

    with pytest.raises(ConfigurationError, match="nothing can read that as TelemetryBurst"):
        await fetch(store, stream_id)


@pytest.mark.baseline(
    "EventSourcingTests.choosing_what_a_rewrite_touches."
    "only_events_still_stored_as_json_are_read_when_the_serializer_never_writes_the_same_bytes_twice"
)
async def test_only_events_that_are_still_json(conninfo: str, store: DocumentStore) -> None:
    class Salted(Gzip):
        def serialize(self, data: BaseModel) -> bytes:
            return super().serialize(data) + gzip.compress(b" " * self.written)

    stream_id = await append(store, BURST, BURST)
    async with DocumentStore(conninfo, StoreOptions()) as later:
        later.events.use_binary_serializer(TelemetryBurst, Salted())
        for expected in 2, 0:
            result = await later.rewrite_stored_events(TelemetryBurst, only_json=True)
            assert (result.visited, result.rewritten) == (expected, expected)
        assert (await later.rewrite_stored_events(TelemetryBurst)).rewritten == 2
        assert [event.data for event in await fetch(later, stream_id)] == [BURST, BURST]


async def test_upcasting_binary_events(conninfo: str, store: DocumentStore) -> None:
    store.events.use_binary_serializer(TelemetryBurst, Gzip())
    stream_id = await append(store, BURST)
    async with DocumentStore(conninfo, StoreOptions()) as later:
        later.events.use_binary_serializer(TelemetryBurst, Gzip())
        later.events.upcast(TelemetryBurst, ProbeLaunched, lambda old: ProbeLaunched(vehicle=old.channel))
        [event] = await fetch(later, stream_id)
        assert event.data == ProbeLaunched(vehicle="wideband")
    async with DocumentStore(conninfo, StoreOptions()) as later:
        later.events.upcast("telemetry_burst", ProbeLaunched, lambda old: ProbeLaunched(vehicle=old["Channel"]))
        with pytest.raises(ConfigurationError, match="needs the class of the old event"):
            await fetch(later, stream_id)


@pytest.mark.baseline(
    "EventSourcingTests.binary_event_serializer_promotion.a_marked_event_type_with_no_serializer_anywhere_still_throws_on_use",
)
async def test_mistakes(store: DocumentStore) -> None:
    with pytest.raises(ConfigurationError, match="ProbeSeparated is a binary event, but there is nothing"):
        await append(store, ProbeSeparated(stage=1))

    class Broken(Gzip):
        def deserialize(self, event_type: type[Any], data: bytes) -> BaseModel:
            return ProbeLaunched(vehicle="") if data else event_type()

    store.events.use_binary_serializer(TelemetryBurst, Broken())
    stream_id = await append(store, BURST)
    with pytest.raises(SerializationError, match="returned ProbeLaunched"):
        await fetch(store, stream_id)
