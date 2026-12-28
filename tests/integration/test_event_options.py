"""Settings of the event store that refuse something."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    NewEvent,
    NewStream,
    StoreOptions,
    StreamIdentity,
    StreamTypeMissingError,
    TenancyStyle,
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


@pytest.mark.baseline(
    f"{TYPES}.reject_new_stream_if_stream_type_is_omitted_for_guid_identity",
    f"{TYPES}.append_with_a_declared_aggregate_type_starts_the_stream",
    f"{TYPES}.happy_path_append_event_after_the_stream_exists",
    f"{TYPES}.happy_path_usage_with_guid",
    f"{TYPES}.happy_path_usage_with_string",
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_streams_with_a_type(marten_databases: MartenDatabases, identity: StreamIdentity) -> None:
    class Pool(BaseModel):
        amount: int = 0

        @applies
        def fill(self, event: Rained) -> None:
            self.amount += event.amount

    options = StoreOptions(
        schema=f"event_options_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=identity,
        mandatory_stream_types=True,
    )
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        started, appended = (uuid4(), uuid4()) if identity is StreamIdentity.GUID else ("a", "b")
        with pytest.raises(StreamTypeMissingError):
            session.events.start_stream(started, Rained(amount=1))
        session.events.start_stream(started, Rained(amount=1), aggregate=Pool)
        # Fetching for writing tells the type too.
        (await session.events.fetch_for_writing(Pool, appended)).append(Rained(amount=1))
        await session.save_changes()
        for stream in started, appended:
            session.events.append(stream, Rained(amount=2))
        await session.save_changes()
        for stream in started, appended:
            state = await session.events.fetch_stream_state(stream)
            assert state is not None
            assert (state.version, state.aggregate_type) == (2, "pool")
            assert await session.events.aggregate_stream(Pool, stream) == Pool(amount=3)


async def test_unique_event_ids(store: DocumentStore) -> None:
    event = NewEvent(Rained(amount=1))
    async with store.lightweight_session() as session:
        session.events.start_stream("a", event, aggregate=Puddle)
        await session.save_changes()
        session.events.start_stream("b", event, aggregate=Puddle)
        with pytest.raises(psycopg.errors.UniqueViolation, match="idx_mt_events_event_id"):
            await session.save_changes()


@pytest.mark.baseline(
    "EventSourcingTests.testing_projections.test_async_aggregation_with_wait_for_and_fake_time_provider"
)
async def test_clock(marten_databases: MartenDatabases) -> None:
    now = datetime(2020, 1, 1, tzinfo=UTC)
    options = StoreOptions(
        schema=f"clock_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING,
        clock=lambda: now,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.events.register(Rained)
        async with store.lightweight_session() as session:
            chosen = now - timedelta(days=3)
            events = Rained(amount=1), NewEvent(Rained(amount=2)), NewEvent(Rained(amount=3), timestamp=chosen)
            session.events.start_stream("a", *events)
            now += timedelta(hours=1)
            session.events.append("a", Rained(amount=4))
            await session.save_changes()
            await store.bulk_insert_streams([NewStream(id="b", events=[Rained(amount=5)])])
            started = now - timedelta(hours=1)
            found = [event.timestamp for event in await session.events.fetch_stream("a")]
            assert found == [started, started, chosen, now]
            assert [event.timestamp for event in await session.events.fetch_stream("b")] == [now]


DEFAULT_TENANT = "DocumentDbTests.disabling_default_tenant_usage"


@pytest.mark.baseline(
    f"{DEFAULT_TENANT}.get_exception_when_creating_session_with_default_tenant_usage_disabled",
    f"{DEFAULT_TENANT}.get_exception_when_creating_query_session_with_default_tenant_usage_disabled",
)
async def test_sessions_need_a_tenant(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(schema=f"tenants_{uuid4().hex}", tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.empty(), options) as store:
        for opening in (store.lightweight_session, store.query_session, store.identity_session):
            with pytest.raises(ConfigurationError, match="a session needs a tenant"):
                async with opening():
                    pass
