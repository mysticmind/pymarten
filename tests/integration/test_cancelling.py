"""Work that is cancelled in the middle leaves nothing behind: no changes, no locks and no lost connections."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import aclosing
from time import perf_counter
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from tests.database import MartenDatabases

LEFT_OPEN = "EventSourcingTests.Bug_5688_cancelled_save_leaves_transaction_open"
BUSY = """
    select count(*) from pg_stat_activity
    where datname = current_database() and pid <> pg_backend_pid() and state <> 'idle'
    and backend_type = 'client backend'
"""


class Paid(BaseModel):
    amount: int


class Balance(BaseModel):
    id: str
    total: int = 0
    payments: int = 0

    @applies
    def pay(self, event: Paid) -> None:
        self.total += event.amount
        self.payments += 1


class Receipt(BaseModel):
    id: str
    amount: int


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(None)


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, stream_identity=StreamIdentity.STRING, pool_size=3)
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Receipt)
        store.projections.snapshot(Balance, SnapshotLifecycle.INLINE)
        await store.storage.apply_all_configured_changes_to_database()
        yield store


async def pay(store: DocumentStore, receipt: str, exclusively: bool) -> None:
    async with store.lightweight_session() as session:
        if exclusively:
            stream = await session.events.fetch_for_exclusive_writing(Balance, "account")
            stream.append(Paid(amount=1), Paid(amount=2))
        else:
            session.events.append("account", Paid(amount=1), Paid(amount=2))
        session.store(Receipt(id=receipt, amount=3))
        await session.save_changes()


async def cancelled(task: asyncio.Task[None]) -> bool:
    """Whether the task noticed that it was cancelled before it was done. Any other error is one."""
    try:
        await task
    except asyncio.CancelledError:
        return True
    return False


async def nobody_is_busy(conninfo: str) -> None:
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:
        async with asyncio.timeout(10):
            while (await (await connection.execute(BUSY)).fetchone()) != (0,):  # noqa: ASYNC110
                await asyncio.sleep(0.02)


@pytest.mark.baseline(
    f"{LEFT_OPEN}.cancelled_before_commit_on_an_exclusive_writing_session",
    f"{LEFT_OPEN}.cancelled_while_reading_results_on_an_exclusive_writing_session",
    f"{LEFT_OPEN}.cancelled_before_commit_on_the_default_lifetime",
)
@pytest.mark.parametrize("exclusively", [False, True])
async def test_saves_that_are_cancelled(store: DocumentStore, conninfo: str, exclusively: bool) -> None:
    await pay(store, "first", exclusively)
    start = perf_counter()
    await pay(store, "second", exclusively)
    duration = perf_counter() - start
    count = 0
    for round_ in range(120):
        task = asyncio.create_task(pay(store, f"receipt-{round_}", exclusively))
        await asyncio.sleep(duration * round_ / 120)
        task.cancel()
        count += await cancelled(task)
    assert count > 0
    await nobody_is_busy(conninfo)

    async with asyncio.timeout(20):
        await asyncio.gather(*(pay(store, f"last-{number}", exclusively) for number in range(3)))
    async with store.query_session() as session:
        receipts = await session.query(Receipt).count()
        state = await session.events.fetch_stream_state("account")
        assert state is not None
        assert state.version == receipts * 2
        assert await session.load(Balance, "account") == Balance(
            id="account", total=receipts * 3, payments=receipts * 2
        )


async def test_reads_that_are_cancelled(store: DocumentStore, conninfo: str) -> None:
    async with store.lightweight_session() as session:
        session.store(*(Receipt(id=f"{number:04}", amount=number) for number in range(400)))
        await session.save_changes()

    async def read() -> None:
        async with store.query_session() as session:
            async with aclosing(session.query(Receipt).stream(50)) as receipts:
                async for _ in receipts:
                    await asyncio.sleep(0)
            await session.query(Receipt).to_list()

    for round_ in range(60):
        task = asyncio.create_task(read())
        await asyncio.sleep(round_ * 0.0004)
        task.cancel()
        assert await cancelled(task) or round_ > 0
    await nobody_is_busy(conninfo)
    async with asyncio.timeout(20):
        await asyncio.gather(*(read() for _ in range(6)))


async def test_a_daemon_that_is_cancelled(conninfo: str) -> None:
    """Its work goes on where it was, and nothing is counted twice."""

    class Sum(BaseModel):
        id: str
        total: int = 0

        @applies
        def pay(self, event: Paid) -> None:
            self.total += event.amount

    store_id = uuid4().hex
    options = StoreOptions(
        schema=f"cancel_{store_id}", auto_create=AutoCreate.CREATE_OR_UPDATE, stream_identity=StreamIdentity.STRING
    )
    async with DocumentStore(conninfo, options) as other:
        other.projections.snapshot(Sum, SnapshotLifecycle.ASYNC)
        for round_ in range(40):
            async with other.lightweight_session() as session:
                session.events.append(f"stream-{round_ % 4}", Paid(amount=1), Paid(amount=10))
                await session.save_changes()

            async def work() -> None:
                await other.projection_daemon().catch_up()

            task = asyncio.create_task(work())
            await asyncio.sleep(round_ * 0.001)
            task.cancel()
            await cancelled(task)
        await nobody_is_busy(conninfo)
        await other.projection_daemon().catch_up()
        async with other.query_session() as query:
            assert {each.id: each.total for each in await query.query(Sum).to_list()} == {
                f"stream-{number}": 110 for number in range(4)
            }
