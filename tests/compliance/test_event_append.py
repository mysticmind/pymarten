"""Ports ``EventAppendCompliance``: starting streams, and saving several at once."""

from collections.abc import AsyncIterator
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    DocumentStore,
    EmptyEventStreamError,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TenancyStyle,
)
from tests.database import MartenDatabases


class AppendLedgerOpened(BaseModel):
    owner: str


class AppendLedgerCredited(BaseModel):
    amount: Decimal


class AppendLedgerNoted(BaseModel):
    note: str


class AppendLedger(BaseModel):
    id: UUID


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.for_options(StoreOptions())) as store:
        yield store


@pytest.fixture
async def string_store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(stream_identity=StreamIdentity.STRING)
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        yield store


@pytest.fixture
async def conjoined_store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        yield store


@pytest.fixture
def key() -> str:
    return f"ledger-{uuid4().hex}"


@pytest.mark.compliance("EventAppendCompliance.starting_a_stream_that_already_exists_is_refused")
async def test_starting_a_stream_that_already_exists_is_refused(store: DocumentStore) -> None:
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, AppendLedgerOpened(owner="Ada"))
        await session.save_changes()

    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, AppendLedgerOpened(owner="Grace"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()

    # The refused start wrote nothing over the stream that was there.
    async with store.query_session() as session:
        [event] = await session.events.fetch_stream(stream_id)
    assert event.data == AppendLedgerOpened(owner="Ada")


@pytest.mark.compliance(
    "EventAppendCompliance.starting_the_same_stream_again_on_the_session_that_started_it_is_refused"
)
async def test_starting_a_stream_again_on_the_same_session_is_refused(string_store: DocumentStore, key: str) -> None:
    async with string_store.lightweight_session() as session:
        session.events.start_stream(key, AppendLedgerOpened(owner="Ada"))
        await session.save_changes()

        session.events.start_stream(key, AppendLedgerOpened(owner="Ada"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()


@pytest.mark.compliance("EventAppendCompliance.a_stream_cannot_be_started_without_events")
async def test_a_stream_cannot_be_started_without_events(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        with pytest.raises(EmptyEventStreamError):
            session.events.start_stream(uuid4())
        with pytest.raises(EmptyEventStreamError):
            session.events.start_stream(uuid4(), aggregate=AppendLedger)


@pytest.mark.compliance("EventAppendCompliance.a_string_keyed_stream_cannot_be_started_without_events")
async def test_a_string_keyed_stream_cannot_be_started_without_events(string_store: DocumentStore, key: str) -> None:
    async with string_store.lightweight_session() as session:
        with pytest.raises(EmptyEventStreamError):
            session.events.start_stream(key)
        with pytest.raises(EmptyEventStreamError):
            session.events.start_stream(key, aggregate=AppendLedger)


@pytest.mark.compliance(
    "EventAppendCompliance.under_conjoined_tenancy_starting_an_existing_stream_in_its_own_tenant_is_refused"
)
async def test_starting_an_existing_stream_in_its_own_tenant_is_refused(conjoined_store: DocumentStore) -> None:
    stream_id = uuid4()
    async with conjoined_store.lightweight_session(tenant="acme") as session:
        session.events.start_stream(stream_id, AppendLedgerOpened(owner="Ada"))
        await session.save_changes()

    async with conjoined_store.lightweight_session(tenant="acme") as session:
        session.events.start_stream(stream_id, AppendLedgerOpened(owner="Ada"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()


@pytest.mark.compliance("EventAppendCompliance.several_string_keyed_streams_commit_in_one_unit_of_work")
async def test_several_string_keyed_streams_commit_in_one_unit_of_work(string_store: DocumentStore, key: str) -> None:
    first, second = f"{key}-1", f"{key}-2"
    async with string_store.lightweight_session() as session:
        session.events.append(first, AppendLedgerNoted(note="a"), AppendLedgerNoted(note="b"))
        session.events.append(second, *(AppendLedgerNoted(note=note) for note in "cde"))
        await session.save_changes()

    async with string_store.query_session() as session:
        first_state = await session.events.fetch_stream_state(first)
        second_state = await session.events.fetch_stream_state(second)
    assert first_state is not None
    assert (first_state.id, first_state.version) == (first, 2)
    assert second_state is not None
    assert (second_state.id, second_state.version) == (second, 3)


@pytest.mark.compliance("EventAppendCompliance.several_streams_commit_in_one_unit_of_work")
async def test_several_streams_commit_in_one_unit_of_work(store: DocumentStore) -> None:
    existing, started = uuid4(), uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(existing, AppendLedgerOpened(owner="Ada"))
        await session.save_changes()

    async with store.lightweight_session() as session:
        session.events.start_stream(started, AppendLedgerOpened(owner="Grace"), AppendLedgerCredited(amount=Decimal(5)))
        session.events.append(
            existing, AppendLedgerCredited(amount=Decimal(10)), AppendLedgerCredited(amount=Decimal(20))
        )
        await session.save_changes()

    async with store.query_session() as session:
        started_state = await session.events.fetch_stream_state(started)
        existing_state = await session.events.fetch_stream_state(existing)
        events = await session.events.fetch_stream(existing)
    assert started_state is not None
    assert started_state.version == 2
    assert existing_state is not None
    assert existing_state.version == 3
    assert [event.version for event in events] == [1, 2, 3]
