"""What comes of the daemon's work when something gets in its way, or it writes somewhere else."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import timedelta
from typing import Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg_pool import PoolTimeout
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeListener,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    EventRange,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    applies,
    projects,
)
from tests.database import MartenDatabases

ASYNC = ProjectionLifecycle.ASYNC
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))
SOON = timedelta(seconds=30)


class Letter(BaseModel):
    text: str


class Digit(BaseModel):
    value: int


class Letters(BaseModel):
    id: UUID
    text: str = ""

    @applies
    def on_letter(self, event: Letter) -> None:
        self.text += event.text


class Mark(BaseModel):
    id: int


class Marks(EventProjection):
    @projects
    def on_digit(self, event: Event[Digit], session: DocumentSession) -> None:
        session.store(Mark(id=event.sequence))


class Reader(Subscription):
    def __init__(self) -> None:
        self.received: list[int] = []

    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> ChangeListener | None:
        self.received += [event.sequence for event in page.events]
        return None


type OpenStore = Callable[..., Any]


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(
            configure: Callable[[DocumentStore], object], tenancy: TenancyStyle = TenancyStyle.SINGLE
        ) -> DocumentStore:
            options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=tenancy)
            store = DocumentStore(marten_databases.new(None), options)
            store.events.register(Letter, Digit)
            configure(store)
            return await stack.enter_async_context(store)

        yield open_one


async def append(store: DocumentStore, *events: BaseModel, stream: UUID | None = None) -> UUID:
    stream = stream or uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()
    return stream


async def execute(store: DocumentStore, query: str) -> list[Any]:
    async with await psycopg.AsyncConnection.connect(store._conninfo, autocommit=True) as connection:
        cursor = await connection.execute(query.encode())
        return await cursor.fetchall() if cursor.description else []


CATCHING_UP = "DaemonTests.catching_up_mode_for_projections_and_subscriptions"


@pytest.mark.baseline(
    f"{CATCHING_UP}.all_shards_advanced_to_the_high_water_mark",
    f"{CATCHING_UP}.have_the_expected_documents_from_EventProjection",
    f"{CATCHING_UP}.aggregation_projection_can_catch_up",
    f"{CATCHING_UP}.subscription_catches_up",
)
async def test_catching_up_with_everything(open_store: OpenStore) -> None:
    reader = Reader()

    def configure(store: DocumentStore) -> None:
        store.projections.snapshot(Letters, SnapshotLifecycle.ASYNC)
        store.projections.add(Marks(), ASYNC)
        store.projections.subscribe(reader)

    store = await open_store(configure)
    texts = {
        await append(store, *[Digit(value=int(sign)) if sign.isdigit() else Letter(text=sign) for sign in text]): text
        for text in ("ab1c", "2", "x3y4", "z")
    }
    await store.projection_daemon(QUICK).catch_up()
    assert {progress.sequence for progress in await store.projection_progress()} == {10}
    assert reader.received == list(range(1, 11))
    async with store.query_session() as session:
        assert {mark.id for mark in await session.query(Mark).to_list()} == {3, 5, 7, 9}
        letters = {document.id: document.text for document in await session.query(Letters).to_list()}
    assert letters == {
        stream: "".join(filter(str.isalpha, text)) for stream, text in texts.items() if not text.isdigit()
    }


def exhausted() -> Exception:
    return PoolTimeout("couldn't get a connection after 30.00 sec")


def deadlock() -> Exception:
    return psycopg.errors.DeadlockDetected("somewhere else")


def wrapped() -> Exception:
    error = RuntimeError("could not look it up")
    error.__cause__ = psycopg.OperationalError("the connection is lost")
    return error


@pytest.mark.baseline(
    "DaemonTests.transient_batch_build_failures."
    "a_transient_failure_while_building_an_event_projection_batch_is_built_again",
)
@pytest.mark.parametrize("trouble", [exhausted, deadlock, wrapped])
@pytest.mark.parametrize("by_stream", [True, False])
async def test_passing_trouble_parks_nothing(
    open_store: OpenStore, trouble: Callable[[], Exception], *, by_stream: bool
) -> None:
    attempts = 0

    def attempt() -> None:
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            raise trouble()

    class Careful(SingleStreamProjection[Letters]):
        @applies
        def on_letter(self, event: Letter, letters: Letters) -> None:
            attempt()
            letters.text += event.text

    class Copied(EventProjection):
        @projects
        def on_letter(self, event: Event[Letter], session: DocumentSession) -> None:
            attempt()
            session.store(Letters(id=UUID(str(event.stream_id)), text=event.data.text))

    store = await open_store(lambda store: store.projections.add(Careful() if by_stream else Copied(), ASYNC))
    stream = await append(store, Letter(text="a"))
    async with store.projection_daemon(QUICK) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}
        assert await daemon.parked_identities() == []
    assert attempts == 3
    async with store.query_session() as session:
        assert await session.load(Letters, stream) == Letters(id=stream, text="a")


class Slow(Reader):
    def __init__(self, delay: float) -> None:
        super().__init__()
        self.delay = delay
        self.begun = asyncio.Event()

    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> ChangeListener | None:
        self.begun.set()
        await asyncio.sleep(self.delay)
        return await super().process_events(page, controller, session)


@pytest.mark.baseline(
    "DaemonTests.slow_subscription_pages_are_cancelled_on_drain."
    "a_page_slower_than_the_timeout_is_rolled_back_and_redelivered",
    "DaemonTests.slow_subscription_pages_are_cancelled_on_drain.raising_the_timeout_lets_the_page_finish_instead",
)
@pytest.mark.parametrize("patient", [True, False])
async def test_stopping_in_the_middle_of_a_page(open_store: OpenStore, *, patient: bool) -> None:
    slow = Slow(0.5 if patient else 60)
    store = await open_store(lambda store: store.projections.subscribe(slow))
    await append(store, *[Digit(value=n) for n in range(10)])
    options = replace(QUICK, drain_timeout=SOON if patient else timedelta(milliseconds=200))
    async with asyncio.timeout(20), store.projection_daemon(options):
        await slow.begun.wait()
    everything = list(range(1, 11))
    assert slow.received == (everything if patient else [])
    progress = await store.progress_of("Slow")
    assert (progress.sequence if progress else 0) == (10 if patient else 0)
    slow.delay = 0
    await store.projection_daemon(QUICK).catch_up()
    assert slow.received == everything


class AllToBlue(Subscription):
    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> ChangeListener | None:
        for event in page.events:
            if event.tenant_id != "blue":
                session.for_tenant("blue").events.append(event.stream_id, event.data)
        return None


@pytest.mark.baseline(
    "DaemonTests.using_for_tenant_with_side_effects_and_subscriptions.try_to_append_with_for_tenant_in_subscription",
)
async def test_appending_for_another_tenant(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.subscribe(AllToBlue()), TenancyStyle.CONJOINED)
    digits: list[BaseModel] = [Digit(value=n) for n in range(3)]
    async with store.lightweight_session(tenant="green") as session:
        stream = session.events.start_stream(None, *digits)
        await session.save_changes()
    async with store.projection_daemon(QUICK) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}
    for tenant in ("green", "blue"):
        async with store.query_session(tenant=tenant) as session:
            assert [event.data for event in await session.events.fetch_stream(stream)] == digits
    assert await execute(store, "select count(*) from mt_events") == [(6,)]


# The high water mark


ADVANCES = "DaemonTests.high_water_advance_contract_tests"
AGENT = "DaemonTests.HighWaterAgentTests"


@pytest.mark.baseline(
    f"{ADVANCES}.a_mark_never_stored_counts_as_zero_and_the_advance_writes_its_first_row",
    f"{ADVANCES}.the_advanced_overload_still_advances_the_database_mark",
)
@pytest.mark.parametrize("has_hole", [True, False])
async def test_moving_a_mark_that_was_never_stored(open_store: OpenStore, *, has_hole: bool) -> None:
    store = await open_store(lambda _: None)
    streams = [await append(store, Digit(value=n)) for n in range(3)]
    if has_hole:
        await execute(store, f"delete from mt_events where stream_id = '{streams[1]}'")  # noqa: S608
    mark = "select last_seq_id from mt_event_progression where name = 'HighWaterMark'"
    assert await execute(store, mark) == []
    advance = await store.advance_high_water_mark_to_latest()
    assert (advance.previous, advance.mark, advance.skipped) == (0, 3, int(has_hole))
    assert await execute(store, mark) == [(3,)]


@pytest.mark.baseline(
    f"{AGENT}.detect_when_running_after_events_are_posted",
    f"{AGENT}.detect_correctly_after_restarting_with_previous_state",
    f"{AGENT}.detect_when_running_while_events_are_being_posted",
    f"{AGENT}.skips_multiple_gaps_and_keeps_advancing",
    f"{AGENT}.will_not_go_in_loop_when_sequence_is_advanced_but_gaps_from_high_water_to_end",
)
async def test_the_mark_goes_on(open_store: OpenStore) -> None:
    reader = Reader()
    store = await open_store(lambda store: store.projections.subscribe(reader))
    impatient = replace(QUICK, stale_gap_after=timedelta(milliseconds=200))
    expected = list(range(1, 41))
    await append(store, *[Digit(value=0)] * 20)
    async with store.projection_daemon(impatient):
        await store.wait_for_non_stale_projection_data(SOON)
        assert reader.received == expected[:20]
        await append(store, *[Digit(value=0)] * 20)
        await store.wait_for_non_stale_projection_data(SOON)
        assert reader.received == expected
    # Several gaps, and one at the end that no event follows yet.
    await append(store, *[Digit(value=0)] * 20)
    await execute(store, "delete from mt_events where seq_id in (41, 45, 46, 48, 57)")
    await execute(store, "select setval('mt_events_sequence', 97)")
    expected += [n for n in range(42, 61) if n not in (45, 46, 48, 57)]
    async with store.projection_daemon(impatient):
        async with asyncio.timeout(SOON.total_seconds()):
            while reader.received != expected:  # noqa: ASYNC110
                await asyncio.sleep(0.02)
        await append(store, Digit(value=0))
        await store.wait_for_non_stale_projection_data(SOON)
    assert reader.received == [*expected, 98]
