"""How far projections are, how they are doing, and waiting for them.

Ports ``ReadYourWritesCompliance``, ``ProjectionStatusCompliance``, ``ProjectionFloorCompliance``,
``PendingEventAgeCompliance`` and ``ExtendedProgressionCompliance``.
"""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DocumentStore,
    EventPosition,
    EventRange,
    EventSpan,
    ProjectionLifecycle,
    ProjectionProgress,
    ProjectionsBehindError,
    ProjectionStatus,
    ShardState,
    SnapshotLifecycle,
    StartFrom,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    WaitOutcome,
    applies,
)
from pymarten.events.progress import note_state
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

WRITES, STATUS, FLOOR, AGE, COUNT, EXTENDED = (
    "ReadYourWrites",
    "ProjectionStatus",
    "ProjectionFloor",
    "PendingEventAge",
    "EventRangeCount",
    "ExtendedProgression",
)
QUICK = DaemonOptions(
    fast_polling=timedelta(milliseconds=20),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=100),
    park_failures=False,
)
SOON = timedelta(seconds=30)
AT_ONCE = timedelta(milliseconds=300)


class Counted(BaseModel):
    fails: bool = False


class Tally(BaseModel):
    """Stops at an event that fails, until `FAILING` says otherwise."""

    id: UUID
    count: int = 0

    @applies
    def on_counted(self, event: Counted) -> None:
        if event.fails and FAILING:
            raise ValueError("cannot \0 count")
        self.count += 1


FAILING = [True]


class Board(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_counted(self, _: Counted) -> None:
        self.count += 1


class Note(BaseModel):
    id: UUID


class Feed(Subscription):
    def __init__(self, start_from: StartFrom | None = None) -> None:
        self.start_from = start_from or StartFrom.beginning()
        self.received: list[int] = []
        self.fails = False

    async def process_events(self, page: EventRange, _: SubscriptionController, __: SubscriptionSession) -> None:
        if self.fails and page.events:
            raise RuntimeError("no connection")
        self.received += [event.sequence for event in page.events]


@pytest.fixture(autouse=True)
def failing() -> None:
    FAILING[:] = [True]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    """One of its own, because the daemon follows all transactions in it."""
    return marten_databases.new(StoreOptions())


type OpenStore = Callable[..., Awaitable[DocumentStore]]


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(feed: Feed | None = None) -> DocumentStore:
            store = DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY))
            store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
            store.projections.snapshot(Board, SnapshotLifecycle.INLINE)
            store.projections.subscribe(feed or Feed())
            return await stack.enter_async_context(store)

        yield open_one


@pytest.fixture
async def store(open_store: OpenStore) -> DocumentStore:
    return await open_store()


async def append(store: DocumentStore, count: int = 1, *, fails: bool = False) -> tuple[UUID, EventPosition]:
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, *[Counted(fails=fails and i == count - 1) for i in range(count)])
        await session.save_changes()
        assert session.last_appended_position is not None
        return stream, session.last_appended_position


async def progress_of(store: DocumentStore, name: str = "Tally:All") -> ProjectionProgress | None:
    return next((row for row in await store.projection_progress() if row.name == name), None)


async def until(condition: Callable[[], Awaitable[bool]]) -> None:
    async with asyncio.timeout(SOON.total_seconds()):
        while not await condition():  # noqa: ASYNC110
            await asyncio.sleep(0.02)


def write(conninfo: str, query: str, *values: object) -> None:
    with psycopg.connect(conninfo) as connection:
        connection.execute(query.encode(), values)


def set_progress(conninfo: str, sequence: int, status: str | None = None) -> None:
    write(
        conninfo,
        "insert into mt_event_progression (name, last_seq_id, agent_status) values ('Tally:All', %s, %s)"
        " on conflict (name) do update set last_seq_id = excluded.last_seq_id, agent_status = excluded.agent_status",
        sequence,
        status,
    )


# Positions


@ports(WRITES, "the_session_records_the_highest_sequence_a_commit_appended")
@pytest.mark.baseline(
    "DaemonTests.read_your_writes.the_session_records_the_highest_sequence_a_commit_appended",
)
async def test_a_session_knows_what_it_appended_last(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        assert session.last_appended_position is None
        session.store(Note(id=uuid4()))
        await session.save_changes()
        assert session.last_appended_position is None
        first, second = uuid4(), uuid4()
        session.events.append(first, Counted(), Counted())
        session.events.append(second, Counted())
        await session.save_changes()
        events = [event for stream in (first, second) for event in await session.events.fetch_stream(stream)]
        position = EventPosition(max(event.sequence for event in events), "*DEFAULT*")
        assert session.last_appended_position == position
        session.store(Note(id=uuid4()))
        await session.save_changes()
        assert session.last_appended_position == position
        session.events.append(first, Counted())
        await session.save_changes()
        assert session.last_appended_position.sequence > position.sequence


async def test_the_position_has_the_tenant_of_the_last_event(conjoined_store: DocumentStore) -> None:
    async with conjoined_store.lightweight_session(tenant="a") as session:
        session.events.append(uuid4(), Counted())
        session.for_tenant("b").events.append(uuid4(), Counted())
        await session.save_changes()
        assert session.last_appended_position is not None
        assert session.last_appended_position.tenant_id == "b"


@pytest.mark.parametrize(
    ("position", "text"),
    [
        (EventPosition(1234, "tenant-a", "main"), "main/tenant-a/1234"),
        (EventPosition(1), "//1"),
        (EventPosition(7, "a/b c", "ü"), "%C3%BC/a%2Fb%20c/7"),
    ],
)
@pytest.mark.baseline(
    "DaemonTests.read_your_writes.the_position_travels_as_text",
)
def test_a_position_can_be_text(position: EventPosition, text: str) -> None:
    assert str(position) == text
    assert EventPosition.parse(text) == position


@pytest.mark.parametrize("text", ["", "1", "/1", "a/b/c", "a/b/c/1"])
def test_other_text_is_no_position(text: str) -> None:
    with pytest.raises(ValueError, match="is not the position of an event"):
        EventPosition.parse(text)


# Waiting


@ports(WRITES, "reached_once_the_projection_passes_the_position", "wait_by_the_document_type_or_by_name")
@pytest.mark.parametrize("projection", [Tally, "Tally"])
@pytest.mark.baseline(
    "DaemonTests.read_your_writes.wait_by_projection_class_or_by_name",
)
async def test_waits_until_a_projection_has_the_events(store: DocumentStore, projection: str | type) -> None:
    stream, position = await append(store, 3)
    async with store.projection_daemon(QUICK):
        result = await store.wait_for_projections(position, projection, Feed, timeout=SOON)
    assert (result.outcome, result.reached, result.position) == (WaitOutcome.REACHED, True, position)
    assert result.sequences == {"Tally:All": position.sequence, "Feed:All": position.sequence}
    async with store.query_session() as session:
        assert await session.load(Tally, stream) == Tally(id=stream, count=3)


@ports(WRITES, "a_busy_store_does_not_hold_the_caller")
async def test_later_events_do_not_matter(store: DocumentStore, conninfo: str) -> None:
    _, position = await append(store, 2)
    await append(store, 50)
    set_progress(conninfo, position.sequence)
    assert (await store.wait_for_projections(position, Tally, timeout=timedelta(0))).reached
    with pytest.raises(ProjectionsBehindError):
        await store.wait_for_non_stale_projection_data(AT_ONCE)


@ports(WRITES, "a_sequence_gap_below_the_callers_events_holds_the_wait_until_gap_detection_clears_it")
async def test_a_gap_only_delays_the_wait(store: DocumentStore, conninfo: str) -> None:
    await append(store, 2)
    gone, _ = await append(store)
    write(conninfo, "delete from mt_events where stream_id = %s", gone)
    _, position = await append(store, 2)
    async with store.projection_daemon(QUICK):
        assert (await store.wait_for_projections(position, Tally, timeout=SOON)).reached


@ports(WRITES, "a_timeout_is_a_result_with_how_far_each_shard_got")
async def test_waiting_can_take_too_long(store: DocumentStore, conninfo: str) -> None:
    _, position = await append(store, 5)
    result = await store.wait_for_projections(position, Tally, timeout=AT_ONCE)
    assert (result.outcome, result.reached, result.sequences) == (WaitOutcome.TIMED_OUT, False, {"Tally:All": None})
    assert AT_ONCE <= result.elapsed < SOON
    set_progress(conninfo, position.sequence - 2)
    result = await store.wait_for_projections(position, Tally, timeout=AT_ONCE)
    assert (result.outcome, result.sequences) == (WaitOutcome.TIMED_OUT, {"Tally:All": position.sequence - 2})


@ports(WRITES, "a_paused_projection_returns_at_once")
@pytest.mark.baseline(
    "DaemonTests.read_your_writes.a_paused_projection_returns_at_once_on_any_node",
)
async def test_does_not_wait_for_what_has_failed(store: DocumentStore, open_store: OpenStore) -> None:
    other = await open_store()
    _, good = await append(store, 2)
    async with store.projection_daemon(QUICK):
        # First, or both could be in the same page, which fails as a whole.
        assert (await store.wait_for_projections(good, Tally, timeout=SOON)).reached
        _, bad = await append(store, fails=True)
        for each in (store, other):  # The other one only sees what is in the database.
            result = await each.wait_for_projections(bad, Tally, timeout=SOON)
            assert result.outcome is WaitOutcome.PAUSED
            assert result.elapsed < SOON
            assert (await each.wait_for_projections(good, Tally, timeout=SOON)).reached


@ports(WRITES, "a_projection_this_node_is_rebuilding_returns_at_once")
async def test_does_not_wait_for_a_rebuild(store: DocumentStore, conninfo: str) -> None:
    _, position = await append(store, 3)
    set_progress(conninfo, 1)
    daemon = store.projection_daemon(QUICK)
    async with await psycopg.AsyncConnection.connect(conninfo) as blocking:
        await blocking.execute("select from mt_event_progression where name = 'Tally:All' for update")
        rebuild = asyncio.create_task(daemon.rebuild(Tally))
        async with asyncio.timeout(20):
            result = await store.wait_for_projections(position, Tally, timeout=SOON)
            while result.outcome is WaitOutcome.TIMED_OUT:
                result = await store.wait_for_projections(position, Tally, timeout=SOON)
        assert result.outcome is WaitOutcome.REBUILDING
    await rebuild
    assert (await store.wait_for_projections(position, Tally, timeout=AT_ONCE)).reached


@ports(WRITES, "a_type_no_asynchronous_projection_writes_is_refused")
async def test_can_only_wait_for_async_projections(store: DocumentStore) -> None:
    position = EventPosition(1)
    for wrong in (Note, Board, "Unknown"):
        with pytest.raises(ConfigurationError, match="no async projection or subscription"):
            await store.wait_for_projections(position, wrong, timeout=SOON)
    with pytest.raises(ValueError, match="name the projections"):
        await store.wait_for_projections(position, timeout=SOON)


# What this process does


async def statuses(store: DocumentStore) -> dict[str, ProjectionStatus]:
    return {status.name: status for status in await store.projection_statuses()}


@ports(
    STATUS,
    "an_async_projection_is_reported_with_its_shards",
    "an_inline_projection_never_reports_a_lifecycle_in_the_state_slot",
    "every_reported_state_is_in_the_shared_vocabulary",
    "with_no_daemon_visible_the_state_is_unknown_rather_than_stopped",
    "reading_the_statuses_does_not_start_a_daemon",
    "the_event_store_sequence_is_the_head_of_the_store_not_the_daemons_progress",
    "no_error_is_latched_when_nothing_has_failed",
    "subscriptions_are_not_in_the_projection_inventory",
)
async def test_statuses_without_a_daemon(store: DocumentStore) -> None:
    for expected in (0, 3):
        if expected:
            await append(store, expected)
        for _ in range(2):
            assert await statuses(store) == {
                name: ProjectionStatus(
                    name=name,
                    lifecycle=lifecycle,
                    shard_name=f"{name}:All",
                    state=ShardState.UNKNOWN,
                    processed_sequence=0,
                    event_store_sequence=expected,
                    error=None,
                )
                for name, lifecycle in (("Tally", ProjectionLifecycle.ASYNC), ("Board", ProjectionLifecycle.INLINE))
            }


@ports(STATUS, "a_reachable_running_daemon_reports_the_real_shard_state")
async def test_statuses_with_a_daemon(store: DocumentStore) -> None:
    _, position = await append(store, 2)
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
        found = await statuses(store)
        tally = found["Tally"]
        assert (tally.state, tally.processed_sequence, tally.error) == (ShardState.RUNNING, position.sequence, None)
        assert found["Board"].state is ShardState.UNKNOWN
        _, position = await append(store, fails=True)
        await store.wait_for_projections(position, Tally, timeout=SOON)
        tally = (await statuses(store))["Tally"]
        assert tally.state is ShardState.PAUSED
        assert isinstance(tally.error, ValueError)
    assert (await statuses(store))["Tally"].state is ShardState.UNKNOWN


# What the database says


@ports(
    EXTENDED,
    "running_on_node_stays_null_when_no_distribution_layer_assigns_a_node",
    "a_healthy_shard_reports_no_failure",
    "the_failure_on_a_paused_shard_is_read_back_whole",
    "a_failureless_state_other_than_a_start_leaves_the_reason_alone",
    "a_recovered_shard_stops_reporting_the_reason_it_paused",
    "a_failure_never_moves_a_committed_position",
    "never_inserts_a_row_and_never_touches_committed_progress",
)
@pytest.mark.baseline(
    "DaemonTests.daemon_progress_regressions.persists_the_classified_failure_on_a_paused_shard",
    "DaemonTests.daemon_progress_regressions.a_recovered_shard_stops_reporting_the_reason_it_paused",
    "DaemonTests.daemon_progress_regressions.a_failureless_non_start_publication_leaves_the_reason_alone",
)
async def test_the_daemon_notes_how_it_is_doing(store: DocumentStore) -> None:
    async def status() -> str | None:
        progress = await progress_of(store)
        return progress.status if progress else None

    _, good = await append(store, 2)
    async with store.projection_daemon(QUICK):
        await until(lambda: _is(status, "Running"))
        await store.wait_for_non_stale_projection_data(SOON)
        _, bad = await append(store, fails=True)
        await until(lambda: _is(status, "Paused"))
        paused = await progress_of(store)
        assert paused is not None
        assert paused.failure is not None
        assert paused.failure.category == "ApplyEvent"
        assert paused.failure.event_sequence == bad.sequence
        assert (paused.failure.event_type, paused.failure.tenant_id) == ("counted", "*DEFAULT*")
        assert paused.pause_reason is not None
        assert "ValueError: cannot  count" in paused.pause_reason
        assert paused.heartbeat is not None
        assert abs(paused.heartbeat - datetime.now(UTC)) < timedelta(minutes=1)
        assert paused.sequence == good.sequence
    assert await progress_of(store) == paused

    FAILING.clear()
    async with store.projection_daemon(QUICK):
        assert (await store.wait_for_projections(bad, Tally, timeout=SOON)).reached
        await until(lambda: _is(status, "Running"))
        recovered = await progress_of(store)
        assert recovered is not None
        assert (recovered.pause_reason, recovered.failure) == (None, None)
    await until(lambda: _is(status, "Stopped"))


async def _is(status: Callable[[], Awaitable[str | None]], expected: str) -> bool:
    return await status() == expected


@ports(
    EXTENDED,
    "a_shard_paused_at_the_parking_cap_on_its_first_batch_records_it_and_starts_from_zero_again",
    "the_first_commit_replaces_the_failure_row_at_zero",
)
async def test_a_projection_that_would_park_too_much(store: DocumentStore) -> None:
    streams = [(await append(store, fails=True))[0] for _ in range(2)]
    options = DaemonOptions(fast_polling=QUICK.fast_polling, slow_polling=QUICK.slow_polling, max_parked=1)
    async with store.projection_daemon(options):

        async def failed() -> bool:
            progress = await progress_of(store)
            return progress is not None and progress.failure is not None

        await until(failed)
        progress = await progress_of(store)
        assert progress is not None
        assert progress.failure is not None
        assert (progress.failure.category, progress.sequence) == ("ParkedLimitReached", 0)
    FAILING.clear()
    async with store.projection_daemon(options):
        await store.wait_for_non_stale_projection_data(SOON)
        async with store.query_session() as session:
            assert [await session.load(Tally, stream) for stream in streams] == [
                Tally(id=stream, count=1) for stream in streams
            ]


@ports(
    EXTENDED,
    "a_failure_with_no_row_creates_the_row_at_the_start_position",
    "a_state_without_a_failure_still_creates_no_row",
    "writing_the_same_failure_again_changes_nothing",
)
async def test_only_a_failure_creates_a_row(store: DocumentStore, conninfo: str) -> None:
    context, _, _ = store._require_open()
    assert await store.projection_progress() == []  # This also creates the tables.
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:
        await note_state(context, connection, "Tally:All", ShardState.STOPPED)
        assert await progress_of(store) is None
        for _ in range(2):
            await note_state(context, connection, "Tally:All", ShardState.PAUSED, ValueError("no"))
            [progress] = await store.projection_progress()
            assert (progress.name, progress.sequence, progress.status) == ("Tally:All", 0, "Paused")
            assert progress.failure is not None
            assert progress.failure.category == "Other"


@ports(EXTENDED, "the_parked_count_is_read_back_and_kept_when_a_state_does_not_say")
async def test_the_number_of_parked_documents(store: DocumentStore) -> None:
    stream, _ = await append(store, fails=True)

    async def parked() -> int | None:
        progress = await progress_of(store)
        return progress.parked if progress else None

    async with store.projection_daemon(DaemonOptions(slow_polling=QUICK.slow_polling)) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        assert await parked() == 1
    assert await parked() == 1
    FAILING.clear()
    await daemon.replay_parked_identity(Tally, stream)
    assert await parked() == 0


@ports(
    EXTENDED,
    "a_from_present_subscription_that_fails_before_its_first_commit_starts_from_present_after_a_restart",
    "a_from_present_subscription_keeps_its_present_mark_when_it_fails_before_its_first_commit",
    "a_failure_with_no_row_uses_the_floor_the_shard_started_from",
)
async def test_a_subscription_from_the_present_that_fails_at_first(open_store: OpenStore) -> None:
    feed = Feed(StartFrom.present())
    feed.fails = True
    store = await open_store(feed)
    _, present = await append(store, 3)

    async def failed() -> bool:
        progress = await progress_of(store, "Feed:All")
        return progress is not None and progress.failure is not None

    async with store.projection_daemon(QUICK):
        await append(store)
        await until(failed)
        progress = await progress_of(store, "Feed:All")
        assert progress is not None
        assert progress.failure is not None
        assert (progress.sequence, progress.failure.category) == (present.sequence, "Other")
        assert progress.failure.event_sequence is None
    feed.fails = False
    async with store.projection_daemon(QUICK):
        _, last = await append(store)
        assert (await store.wait_for_projections(last, "Feed", timeout=SOON)).reached
    assert feed.received == [last.sequence]


@ports("AsyncDaemon", "a_running_shard_beats_at_the_configured_heartbeat_interval")
async def test_heartbeats(store: DocumentStore) -> None:
    async def heartbeat() -> datetime | None:
        progress = await progress_of(store)
        return progress.heartbeat if progress else None

    for interval in (timedelta(milliseconds=50), None):
        options = DaemonOptions(slow_polling=QUICK.slow_polling, status_heartbeat=interval)
        async with store.projection_daemon(options):
            await until(lambda: _is_running(store))
            first = await heartbeat()
            await asyncio.sleep(0.4)
            second = await heartbeat()
            assert first is not None
            assert second is not None
            assert (second > first) == (interval is not None)


async def test_a_daemon_notes_that_it_stops_whatever_it_is_doing(store: DocumentStore) -> None:
    # It nearly always looks for new events then.
    busy = DaemonOptions(slow_polling=timedelta(0), fast_polling=timedelta(0))
    for _ in range(10):
        async with store.projection_daemon(busy):
            await until(lambda: _is_running(store))
        progress = await progress_of(store)
        assert progress is not None
        assert progress.status == "Stopped"


async def _is_running(store: DocumentStore) -> bool:
    progress = await progress_of(store)
    return progress is not None and progress.status == "Running"


# Where projections start


@ports(
    FLOOR,
    "there_is_no_floor_until_one_is_stored",
    "an_operator_set_overwrites_the_stored_floor",
    "an_operator_set_works_without_a_prior_floor",
    "clearing_the_floor_removes_it_so_the_next_first_start_pins_again",
    "the_first_try_set_stores_the_floor_and_returns_it",
    "a_later_try_set_returns_the_stored_winner_and_changes_nothing",
    "the_floor_survives_cleaning_the_event_data",
)
async def test_floors(open_store: OpenStore) -> None:
    feed = Feed(StartFrom.first_run())
    store = await open_store(feed)
    assert await store.fetch_projection_floor(Feed) is None
    _, first = await append(store, 3)
    await store.projection_daemon(QUICK).catch_up()
    assert await store.fetch_projection_floor("Feed") == first.sequence
    assert feed.received == []
    _, second = await append(store)
    await store.projection_daemon(QUICK).catch_up()
    assert await store.fetch_projection_floor(Feed) == first.sequence
    assert feed.received == [second.sequence]

    await store.set_projection_floor(Feed, 42)
    assert await store.fetch_projection_floor(Feed) == 42
    await store.clean.delete_all_event_data()
    assert await store.fetch_projection_floor(Feed) == 42
    await store.set_projection_floor(Feed, None)
    assert await store.fetch_projection_floor(Feed) is None
    await store.set_projection_floor(Tally, 7)
    assert await store.fetch_projection_floor("Tally") == 7
    with pytest.raises(ConfigurationError, match="no async projection"):
        await store.set_projection_floor(Board, 7)


@ports(FLOOR, "concurrent_first_starts_agree_on_one_floor")
async def test_floors_of_simultaneous_starts(open_store: OpenStore) -> None:
    stores = [await open_store(Feed(StartFrom.first_run())) for _ in range(4)]
    await append(stores[0], 3)
    await asyncio.gather(*(store.projection_daemon(QUICK).catch_up() for store in stores))
    assert {await store.fetch_projection_floor(Feed) for store in stores} == {3}


async def test_a_floor_holds_for_a_rebuild(store: DocumentStore) -> None:
    old, position = await append(store, 3)
    new, _ = await append(store, 2)
    await store.projection_daemon(QUICK).catch_up()
    await store.set_projection_floor(Tally, position.sequence)
    await store.projection_daemon(QUICK).rebuild(Tally)
    async with store.query_session() as session:
        assert await session.load(Tally, old) is None
        assert await session.load(Tally, new) == Tally(id=new, count=2)


# How old the oldest waiting event is


@ports(
    AGE,
    "asking_about_no_positions_returns_no_answers",
    "an_empty_store_is_caught_up",
    "a_position_at_the_head_is_caught_up",
    "a_position_past_the_head_is_caught_up",
    "the_answer_is_the_timestamp_of_the_first_event_after_the_position",
    "a_shard_that_has_processed_nothing_waits_on_the_first_event",
    "answers_come_back_one_per_position_in_the_order_asked",
    "events_on_other_streams_count",
    "the_single_position_overload_gives_the_same_answer",
    "archived_events_do_not_count",
    "a_shard_whose_only_remaining_events_are_archived_is_caught_up",
)
async def test_the_first_events_after_positions(store: DocumentStore) -> None:
    assert await store.first_events_after() == []
    assert await store.first_events_after(EventPosition(0)) == [None]
    streams = [(await append(store))[0] for _ in range(3)]
    async with store.lightweight_session() as session:
        events = [event for stream in streams for event in await session.events.fetch_stream(stream)]
        first, second, third = events
        asked = [third.sequence, first.sequence, 0, first.sequence, second.sequence, third.sequence + 1000]
        assert await store.first_events_after(*map(EventPosition, asked)) == [
            None,
            second.timestamp,
            first.timestamp,
            second.timestamp,
            third.timestamp,
            None,
        ]
        session.events.archive_stream(streams[0])
        session.events.archive_stream(streams[2])
        await session.save_changes()
    assert await store.first_events_after(EventPosition(0), EventPosition(second.sequence)) == [second.timestamp, None]


@ports(AGE, "a_tenant_waits_only_on_its_own_events")
async def test_the_first_events_of_tenants(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        events = []
        for tenant in ("a", "b", "a"):
            async with store.lightweight_session(tenant=tenant) as session:
                stream = session.events.start_stream(None, Counted())
                await session.save_changes()
                events += await session.events.fetch_stream(stream)
        first, other, last = events
        asked = [
            EventPosition(first.sequence - 1, "a"),
            EventPosition(first.sequence - 1, "b"),
            EventPosition(first.sequence, "a"),
            EventPosition(other.sequence, "b"),
            EventPosition(first.sequence),
        ]
        assert await store.first_events_after(*asked) == [
            first.timestamp,
            other.timestamp,
            last.timestamp,
            None,
            other.timestamp,
        ]


@ports(
    COUNT,
    "asking_about_no_ranges_returns_no_answers",
    "an_empty_store_counts_zero",
    "a_shard_that_has_processed_nothing_counts_every_event",
    "the_lower_bound_is_exclusive_and_the_upper_bound_inclusive",
    "a_zero_width_range_counts_zero",
    "an_inverted_range_counts_zero",
    "the_part_of_a_range_above_the_high_water_mark_counts_nothing",
    "events_on_every_stream_count",
    "answers_come_back_one_per_range_in_the_order_asked_duplicates_included",
    "archived_events_do_not_count",
    "a_range_whose_only_events_are_archived_counts_zero",
)
async def test_counts_events(store: DocumentStore) -> None:
    assert await store.count_events() == []
    assert await store.count_events(EventSpan(0, 1000)) == [0]
    first, _ = await append(store, 2)
    _, head = await append(store, 3)
    last = head.sequence
    spans = [(2, last), (0, last), (last, last), (2, last), (4, 1), (0, 1), (1, 4), (3, last + 1000), (last + 1, 1000)]
    assert await store.count_events(*(EventSpan(*span) for span in spans)) == [3, 5, 0, 3, 0, 1, 3, 2, 0]
    async with store.lightweight_session() as session:
        session.events.archive_stream(first)
        await session.save_changes()
    assert await store.count_events(EventSpan(0, last), EventSpan(0, 2), EventSpan(1, 4)) == [3, 0, 2]


@ports(COUNT, "a_tenant_range_counts_only_that_tenants_events")
async def test_counts_events_of_tenants(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        ends = []
        for tenant, number in (("a", 2), ("b", 1), ("a", 1), ("b", 2)):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(None, *[Counted()] * number)
                await session.save_changes()
                assert session.last_appended_position is not None
                ends.append(session.last_appended_position.sequence)
        end = ends[-1]
        spans = [EventSpan(ends[0] - 2, end, tenant) for tenant in ("a", "b", "c", None)]
        assert await store.count_events(*spans, EventSpan(end - 4, end, "a")) == [3, 3, 0, 6, 1]
