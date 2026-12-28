"""Many sessions that append to the same streams: none may deadlock, and none may leave a gap in the numbers."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    DocumentSession,
    DocumentStore,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    StreamVersionError,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases

APPENDS = "EventSourcingTests.event_append_concurrency_regressions"
QUICK = "EventSourcingTests.Bug_4765_quick_occ_no_sequence_gap"
CONSISTENT = "EventSourcingTests.always_enforce_consistency"


class Written(BaseModel):
    by: int


class Tally(BaseModel):
    id: str
    count: int = 0

    @applies
    def on_written(self, _: Written) -> None:
        self.count += 1


@pytest.fixture(params=[TenancyStyle.SINGLE, TenancyStyle.CONJOINED], ids=lambda style: style.name.lower())
async def database(request: pytest.FixtureRequest, marten_databases: MartenDatabases) -> tuple[str, StoreOptions]:
    options = StoreOptions(
        tenancy=request.param,
        stream_identity=StreamIdentity.STRING,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        clock=lambda: datetime(2000, 1, 1, tzinfo=UTC),
    )
    return marten_databases.new(options), options


@pytest.fixture
async def store(database: tuple[str, StoreOptions]) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(*database) as store:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        yield store


def session_of(store: DocumentStore, tenant: str = "one") -> AbstractAsyncContextManager[DocumentSession]:
    return store.lightweight_session(tenant=tenant if store.options.tenancy is TenancyStyle.CONJOINED else None)


async def start(store: DocumentStore, *streams: str, tenant: str = "one") -> None:
    async with session_of(store, tenant) as session:
        for stream in streams:
            session.events.start_stream(stream, Written(by=-1), Written(by=-1))
        await session.save_changes()


async def numbers(conninfo: str) -> tuple[int, list[int]]:
    """The last number that was drawn, and those of the events."""
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        last = await (await connection.execute("select last_value from mt_events_sequence")).fetchone()
        rows = await (await connection.execute("select seq_id from mt_events order by seq_id")).fetchall()
    assert last is not None
    return last[0], [number for [number] in rows]


async def write(store: DocumentStore, writer: int, how: str, *streams: str) -> None:
    while True:
        async with session_of(store) as session:
            try:
                for stream in streams:
                    if how == "append":
                        session.events.append(stream, Written(by=writer))
                    elif how == "fetch":
                        (await session.events.fetch_for_writing(Tally, stream)).append(Written(by=writer))
                    else:
                        (await session.events.fetch_for_exclusive_writing(Tally, stream)).append(Written(by=writer))
                await session.save_changes()
            except ConcurrencyError:
                continue
        return


@pytest.mark.baseline(f"{APPENDS}.writers_on_one_stream_never_deadlock")
async def test_every_kind_of_writer_on_one_stream(database: tuple[str, StoreOptions], store: DocumentStore) -> None:
    await start(store, "a")
    async with asyncio.timeout(60), asyncio.TaskGroup() as group:
        for writer in range(9):
            how = ["append", "fetch", "exclusive"][writer % 3]

            async def repeat(writer: int = writer, how: str = how) -> None:
                for _ in range(8):
                    await write(store, writer, how, "a")

            group.create_task(repeat())
    async with session_of(store) as session:
        events = await session.events.fetch_stream("a")
    assert [event.version for event in events] == list(range(1, 75))
    assert sorted(event.data.by for event in events[2:]) == sorted([*range(9)] * 8)
    last, found = await numbers(database[0])
    assert found == list(range(1, last + 1))


@pytest.mark.baseline(f"{APPENDS}.sessions_appending_to_the_same_streams_in_opposite_orders_never_deadlock")
@pytest.mark.parametrize("how", ["append", "fetch"])
async def test_streams_in_opposite_orders(database: tuple[str, StoreOptions], store: DocumentStore, how: str) -> None:
    await start(store, "a", "b", "c")

    async def repeat(writer: int, streams: list[str]) -> None:
        for _ in range(12):
            await write(store, writer, how, *streams)

    async with asyncio.timeout(60), asyncio.TaskGroup() as group:
        for writer, order in enumerate(["abc", "cba", "bca", "acb"]):
            group.create_task(repeat(writer, list(order)))
    async with session_of(store) as session:
        for stream in "abc":
            state = await session.events.fetch_stream_state(stream)
            assert state is not None
            assert state.version == 2 + 4 * 12
    last, found = await numbers(database[0])
    assert found == list(range(1, last + 1))


@pytest.mark.baseline(f"{APPENDS}.sessions_appending_to_the_same_streams_in_opposite_orders_never_deadlock")
async def test_tenants_in_opposite_orders(store: DocumentStore) -> None:
    if store.options.tenancy is TenancyStyle.SINGLE:
        pytest.skip("needs tenants")
    for tenant in "one", "two":
        await start(store, "a", tenant=tenant)

    async def repeat(tenants: list[str]) -> None:
        for _ in range(20):
            async with session_of(store, "other") as session:
                for tenant in tenants:
                    session.for_tenant(tenant).events.append("a", Written(by=1))
                await session.save_changes()

    async with asyncio.timeout(60), asyncio.TaskGroup() as group:
        for tenants in ["one", "two"], ["two", "one"], ["one", "two"], ["two", "one"]:
            group.create_task(repeat(tenants))
    for tenant in "one", "two":
        async with session_of(store, tenant) as session:
            assert len(await session.events.fetch_stream("a")) == 2 + 4 * 20


@pytest.mark.baseline(
    f"{QUICK}.occ_loser_leaves_no_sequence_gap",
    f"{QUICK}.concurrent_occ_appends_to_same_stream_leave_no_sequence_gap",
    f"{QUICK}.async_daemon_recovers_after_occ_loss",
    f"{QUICK}.quick_with_server_timestamps_uses_client_timestamp_on_optimistic_path",
    f"{CONSISTENT}.enforce_consistency_with_events_sad_path_string_identifier",
)
@pytest.mark.parametrize("at_once", [False, True])
async def test_a_refused_save_draws_no_numbers(
    database: tuple[str, StoreOptions], store: DocumentStore, *, at_once: bool
) -> None:
    await start(store, "a")
    async with session_of(store) as one, session_of(store) as two, session_of(store) as three:
        sessions = [one, two, three]
        for writer, session in enumerate(sessions):
            stream = await session.events.fetch_for_writing(Tally, "a")
            stream.append(*[Written(by=writer)] * (writer + 1))
        saves = [session.save_changes() for session in sessions]
        outcomes: list[Any] = []
        if at_once:
            outcomes = await asyncio.gather(*saves, return_exceptions=True)
        else:
            for save in saves:
                outcomes += await asyncio.gather(save, return_exceptions=True)
    assert sum(outcome is None for outcome in outcomes) == 1
    assert sum(isinstance(outcome, StreamVersionError) for outcome in outcomes) == 2
    winner = outcomes.index(None)

    last, found = await numbers(database[0])
    assert found == list(range(1, 2 + winner + 1 + 1))
    assert last == len(found)
    # So the daemon has nothing to wait for.
    async with asyncio.timeout(20):
        await store.projection_daemon().catch_up()
    async with session_of(store) as session:
        assert await session.load(Tally, "a") == Tally(id="a", count=len(found))
        assert (await session.events.fetch_stream("a"))[-1].timestamp == datetime(2000, 1, 1, tzinfo=UTC)


@pytest.mark.baseline(f"{APPENDS}.the_up_front_lock_is_only_queued_for_more_than_one_stream")
@pytest.mark.parametrize("streams", ["a", "ab"])
async def test_streams_are_locked_first_only_if_there_are_several(
    store: DocumentStore, monkeypatch: pytest.MonkeyPatch, streams: str
) -> None:
    await start(store, "a", "b")
    execute, locks = psycopg.AsyncCursor.execute, 0

    async def counting(self: psycopg.AsyncCursor[Any], query: Any, *args: Any, **settings: Any) -> Any:  # noqa: ANN401
        nonlocal locks
        text = query.as_string(self) if isinstance(query, sql.Composable) else str(query)
        locks += "for no key update" in text
        return await execute(self, query, *args, **settings)

    monkeypatch.setattr(psycopg.AsyncCursor, "execute", counting)
    async with session_of(store) as session:
        for stream in streams:
            session.events.append(stream, Written(by=0))
            session.events.append(stream, Written(by=1))
        await session.save_changes()
    assert locks == len(streams) - 1


@pytest.mark.baseline(f"{APPENDS}.a_start_stream_that_succeeds_still_versions_from_one")
async def test_a_new_stream_starts_at_one(store: DocumentStore) -> None:
    async with session_of(store) as session:
        session.events.start_stream("a", *[Written(by=0)] * 3, aggregate=Tally)
        await session.save_changes()
        state = await session.events.fetch_stream_state("a")
        assert state is not None
        assert (state.version, state.aggregate_type) == (3, "tally")
        assert [event.version for event in await session.events.fetch_stream("a")] == [1, 2, 3]


@pytest.mark.baseline(
    f"{APPENDS}.a_start_stream_whose_batch_fails_afterwards_leaves_no_unfilled_sequence_number",
    f"{APPENDS}.a_fetch_for_writing_on_a_missing_stream_whose_batch_fails_afterwards_leaves_no_unfilled_sequence_number",
)
@pytest.mark.parametrize("how", ["start", "fetch"])
async def test_a_save_that_fails_after_the_append(database: tuple[str, StoreOptions], how: str) -> None:
    conninfo, options = database
    async with DocumentStore(conninfo, options) as store:
        await start(store, "a")
        async with session_of(store) as session:
            if how == "start":
                session.events.start_stream(uuid4().hex, Written(by=1), Written(by=2))
            else:
                stream = await session.events.fetch_for_writing(Tally, uuid4().hex)
                assert stream.aggregate is None
                stream.append(Written(by=1), Written(by=2))

            async def fail(connection: psycopg.AsyncConnection[Any]) -> None:
                await connection.execute("select 1 / 0")

            session.add_transaction_participant(fail)
            with pytest.raises(psycopg.errors.DivisionByZero):
                await session.save_changes()
    # Closing the store waited for the tombstones that fill the gap.
    last, found = await numbers(conninfo)
    assert found == [1, 2, 3, 4]
    assert last == 4
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        rows = await connection.execute("select seq_id from mt_events where type = 'tombstone' order by seq_id")
        assert await rows.fetchall() == [(3,), (4,)]
