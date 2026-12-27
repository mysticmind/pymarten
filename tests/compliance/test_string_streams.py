"""Ports ``StringStreamIdentityCompliance``: all that is done with a stream works with a string as its id."""

from collections.abc import AsyncIterator
from uuid import uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    DocumentStore,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "StringStreamIdentity"


class Opened(BaseModel):
    owner: str


class Posted(BaseModel):
    amount: int


class StringLedger(BaseModel):
    id: str
    owner: str = ""
    balance: int = 0
    entries: int = 0

    @applies
    def on_opened(self, event: Opened) -> None:
        self.owner = event.owner

    @applies
    def on_posted(self, event: Posted) -> None:
        self.balance += event.amount
        self.entries += 1


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(stream_identity=StreamIdentity.STRING, auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        store.projections.snapshot(StringLedger, SnapshotLifecycle.INLINE)
        yield store


def new_key() -> str:
    return f"ledger/{uuid4().hex}-01"


async def a_ledger(store: DocumentStore, *amounts: int) -> str:
    key = new_key()
    async with store.lightweight_session() as session:
        posted = [Posted(amount=amount) for amount in amounts]
        assert session.events.start_stream(key, Opened(owner="Hilda"), *posted, aggregate=StringLedger) == key
        await session.save_changes()
    return key


async def ledger(store: DocumentStore, key: str) -> StringLedger | None:
    """Built from the events, after a check that the stored document is the same."""
    async with store.query_session() as session:
        live = await session.events.aggregate_stream(StringLedger, key)
        assert await session.load(StringLedger, key) == live
        return live


@ports(
    SUITE,
    "start_stream_and_read_it_back_by_key",
    "appending_to_an_existing_string_keyed_stream_continues_its_versions",
    "events_on_a_string_keyed_stream_carry_the_key",
    "stream_state_reports_the_key_and_version",
    "stream_state_for_an_unknown_key_is_null",
    "fetch_stream_bounded_by_version_on_a_string_key",
    "fetch_stream_from_a_starting_version_on_a_string_key",
)
async def test_reading(store: DocumentStore) -> None:
    key = await a_ledger(store, 25, 75)
    async with store.lightweight_session() as session:
        session.events.append(key, Posted(amount=5))
        await session.save_changes()
        events = await session.events.fetch_stream(key)
        assert [(event.stream_id, event.version) for event in events] == [(key, version) for version in (1, 2, 3, 4)]
        assert [event.data for event in events] == [Opened(owner="Hilda"), *(Posted(amount=n) for n in (25, 75, 5))]
        assert await session.events.fetch_stream(key, version=2) == events[:2]
        assert await session.events.fetch_stream(key, from_version=3) == events[2:]
        state = await session.events.fetch_stream_state(key)
        assert state is not None
        assert (state.id, state.version) == (key, 4)
        assert await session.events.fetch_stream_state(new_key()) is None


@ports(
    SUITE,
    "aggregate_a_string_keyed_stream_live",
    "aggregate_a_string_keyed_stream_at_an_earlier_version",
    "aggregate_an_unknown_string_key_is_null",
    "fetch_latest_by_string_key",
)
async def test_aggregates(store: DocumentStore) -> None:
    key = await a_ledger(store, 40, 2)
    latest = StringLedger(id=key, owner="Hilda", balance=42, entries=2)
    assert await ledger(store, key) == latest
    async with store.query_session() as session:
        assert await session.events.fetch_latest(StringLedger, key) == latest
        earlier = await session.events.aggregate_stream(StringLedger, key, version=2)
        assert earlier == StringLedger(id=key, owner="Hilda", balance=40, entries=1)
        assert await session.events.aggregate_stream(StringLedger, new_key()) is None


@ports(
    SUITE,
    "fetch_for_writing_a_string_keyed_stream_that_does_not_exist_yet",
    "fetch_for_writing_an_existing_string_keyed_stream",
    "fetch_for_writing_a_string_key_with_a_stale_expected_version_fails",
    "fetch_for_exclusive_writing_a_string_keyed_stream",
    "write_to_aggregate_by_string_key",
)
async def test_writing(store: DocumentStore) -> None:
    key, missing = await a_ledger(store, 15), new_key()
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(StringLedger, missing)
        assert (stream.aggregate, stream.id, stream.starting_version) == (None, missing, 0)
        stream = await session.events.fetch_for_writing(StringLedger, key)
        assert stream.aggregate == StringLedger(id=key, owner="Hilda", balance=15, entries=1)
        assert (stream.id, stream.starting_version) == (key, 2)
        stream.append(Posted(amount=5))
        await session.save_changes()
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_exclusive_writing(StringLedger, key)
        assert stream.id == key
        assert stream.aggregate is not None
        assert stream.aggregate.balance == 20
        stream.append(Posted(amount=7))
        await session.save_changes()
    async with (
        store.lightweight_session() as session,
        session.events.write_to_aggregate(StringLedger, key) as stream,
    ):
        assert stream.aggregate is not None
        assert stream.aggregate.balance == 27
        stream.append(Posted(amount=-40))
    assert await ledger(store, key) == StringLedger(id=key, owner="Hilda", balance=-13, entries=4)
    async with store.lightweight_session() as session:
        with pytest.raises(ConcurrencyError):
            await session.events.fetch_for_writing(StringLedger, key, expected_version=1)


@ports(
    SUITE,
    "fetch_many_for_writing_by_key_returns_one_handle_per_key_in_order",
    "fetch_many_for_writing_by_key_rejects_a_repeated_key",
)
async def test_writing_to_many(store: DocumentStore) -> None:
    existing, missing = await a_ledger(store, 25), new_key()
    async with store.lightweight_session() as session:
        streams = await session.events.fetch_many_for_writing(StringLedger, [missing, existing])
        assert [(stream.id, stream.starting_version) for stream in streams] == [(missing, 0), (existing, 2)]
        assert streams[0].aggregate is None
        assert streams[1].aggregate == StringLedger(id=existing, owner="Hilda", balance=25, entries=1)
        streams[0].append(Opened(owner="Gunnar"))
        streams[1].append(Posted(amount=5))
        await session.save_changes()
    assert await ledger(store, missing) == StringLedger(id=missing, owner="Gunnar")
    assert await ledger(store, existing) == StringLedger(id=existing, owner="Hilda", balance=30, entries=2)
    async with store.lightweight_session() as session:
        with pytest.raises(ValueError, match="more than once"):
            await session.events.fetch_many_for_writing(StringLedger, [existing, existing])


@ports(SUITE, "archive_a_string_keyed_stream")
async def test_archiving(store: DocumentStore) -> None:
    key = await a_ledger(store, 1)
    async with store.lightweight_session() as session:
        before = await session.events.fetch_stream_state(key)
        session.events.archive_stream(key)
        await session.save_changes()
        after = await session.events.fetch_stream_state(key)
    assert before is not None
    assert after is not None
    assert (before.is_archived, after.id, after.is_archived) == (False, key, True)
