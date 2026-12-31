"""Ports ``SubscriptionCompliance``, and the subscription tests of ``DaemonTests``."""

import asyncio
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from typing import Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeListener,
    ChangeSet,
    ConfigurationError,
    DaemonMode,
    DaemonOptions,
    DeadLetterEvent,
    DocumentSession,
    DocumentStore,
    Event,
    EventRange,
    ProjectionProgress,
    StartFrom,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
)
from tests.database import MartenDatabases

SOON = timedelta(seconds=15)
QUICK = DaemonOptions(
    batch_size=3,
    fast_polling=timedelta(milliseconds=10),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=300),
)


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"SubscriptionCompliance.{name}" for name in names))


class Beacon(BaseModel):
    """The aggregate of the streams."""

    id: UUID


class BeaconLit(BaseModel):
    name: str


class BeaconDimmed(BaseModel):
    level: int


class BeaconExtinguished(BaseModel):
    pass


class Note(BaseModel):
    id: UUID
    sequence: int


class Recorder(Subscription):
    def __init__(self, start_from: StartFrom = Subscription.start_from) -> None:
        self.start_from = start_from
        self.pages: list[EventRange] = []

    @property
    def events(self) -> list[Event[Any]]:
        return [event for page in self.pages for event in page.events]

    @property
    def sequences(self) -> list[int]:
        return [event.sequence for event in self.events]

    async def process_events(
        self, page: EventRange, _: SubscriptionController, session: SubscriptionSession
    ) -> ChangeListener | None:
        self.pages.append(page)
        session.store(*[Note(id=event.id, sequence=event.sequence) for event in page.events])
        return None


type OpenStore = Callable[..., Any]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(*subscriptions: Subscription) -> DocumentStore:
            store = DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY))
            store.events.register(BeaconLit, BeaconDimmed, BeaconExtinguished)
            for subscription in subscriptions:
                store.projections.subscribe(subscription)
            return await stack.enter_async_context(store)

        yield open_one


async def append(store: DocumentStore, *events: BaseModel) -> UUID:
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()
    return stream


async def dim(store: DocumentStore, *levels: int) -> None:
    await append(store, *[BeaconDimmed(level=level) for level in levels])


async def run(store: DocumentStore) -> None:
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)


async def notes(store: DocumentStore) -> list[int]:
    async with store.query_session() as session:
        return sorted(note.sequence for note in await session.query(Note).to_list())


async def progress(store: DocumentStore, name: str) -> int:
    rows: Sequence[ProjectionProgress] = await store.projection_progress()
    return next(row.sequence for row in rows if row.name == name)


@ports(
    "a_subscription_receives_the_events_that_were_appended",
    "the_events_arrive_with_their_data_intact",
    "the_events_arrive_in_sequence_order",
    "a_subscription_sees_events_from_every_stream",
    "events_appended_after_the_daemon_started_still_arrive",
    "each_event_is_delivered_once",
    "writes_through_the_supplied_session_are_committed_with_the_batch",
)
@pytest.mark.baseline(
    "DaemonTests.subscriptions_end_to_end.run_events_through",
)
async def test_receiving_events(open_store: OpenStore) -> None:
    recorder = Recorder()
    store: DocumentStore = await open_store(recorder)
    first = await append(store, BeaconLit(name="Amon Dîn"), BeaconDimmed(level=3), BeaconExtinguished())
    second = await append(store, BeaconLit(name="Eilenach"))
    async with store.projection_daemon(QUICK) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.running == ["Recorder"]
        third = await append(store, BeaconLit(name="Nardol"), BeaconDimmed(level=1))
        await store.wait_for_non_stale_projection_data(SOON)

    assert [(event.stream_id, event.version, event.data) for event in recorder.events] == [
        (first, 1, BeaconLit(name="Amon Dîn")),
        (first, 2, BeaconDimmed(level=3)),
        (first, 3, BeaconExtinguished()),
        (second, 1, BeaconLit(name="Eilenach")),
        (third, 1, BeaconLit(name="Nardol")),
        (third, 2, BeaconDimmed(level=1)),
    ]
    ranges = [(page.sequence_floor, page.sequence_ceiling) for page in recorder.pages]
    assert ranges[:2] == [(0, 3), (3, 4)]
    assert await notes(store) == recorder.sequences == [1, 2, 3, 4, 5, 6]
    assert await progress(store, "Recorder:All") == 6


@ports("event_type_filters_restrict_what_the_subscription_is_handed")
@pytest.mark.baseline(
    "DaemonTests.subscriptions_end_to_end.run_events_through_with_event_filters",
)
async def test_filtering_by_event_type(open_store: OpenStore) -> None:
    recorder = Recorder()
    recorder.event_types = (BeaconDimmed,)
    store: DocumentStore = await open_store(recorder)
    await append(store, BeaconLit(name="a"), BeaconDimmed(level=1), BeaconExtinguished(), BeaconDimmed(level=2))
    await append(store, BeaconExtinguished())
    await run(store)
    assert [event.data for event in recorder.events] == [BeaconDimmed(level=1), BeaconDimmed(level=2)]
    assert await progress(store, "Recorder:All") == 5


@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_filtering_by_stream_type_and_archived_events(
    marten_databases: MartenDatabases, tenancy: TenancyStyle
) -> None:
    options = StoreOptions(tenancy=tenancy, auto_create=AutoCreate.CREATE_ONLY)
    tenant = "gondor" if tenancy is TenancyStyle.CONJOINED else None
    by_type, everything = Recorder(), Recorder()
    by_type.stream_type, by_type.version = Beacon, 2
    everything.include_archived_events, everything.batch_size = True, 10
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.subscribe(by_type)
        store.projections.subscribe(everything)
        async with store.lightweight_session(tenant=tenant) as session:
            session.events.start_stream(uuid4(), BeaconDimmed(level=1), aggregate=Beacon)
            session.events.start_stream(uuid4(), BeaconDimmed(level=2), BeaconDimmed(level=3))
            session.events.start_stream(uuid4(), BeaconDimmed(level=4), BeaconDimmed(level=5), aggregate=Beacon)
            await session.save_changes()
        with psycopg.connect(conninfo) as connection:
            connection.execute("update mt_events set is_archived = true where seq_id = 5")
        await run(store)
        assert by_type.sequences == [1, 4]
        assert everything.sequences == [1, 2, 3, 4, 5]
        assert len(everything.pages) == 1


@ports("a_rewound_subscription_replays_from_scratch", "a_rewind_to_a_sequence_floor_replays_only_past_it")
@pytest.mark.parametrize("running", [True, False])
@pytest.mark.baseline(
    "DaemonTests.subscriptions_end_to_end.run_events_through_and_rewind_from_scratch",
    "DaemonTests.subscriptions_end_to_end.run_events_through_and_rewind_from_middle",
)
async def test_rewinding(open_store: OpenStore, running: bool) -> None:
    recorder = Recorder()
    store: DocumentStore = await open_store(recorder)
    await dim(store, 1, 2, 3)
    await asyncio.sleep(0.05)
    since = datetime.now(UTC)
    await dim(store, 4, 5)
    daemon = store.projection_daemon(QUICK)
    async with AsyncExitStack[Any]() as stack:
        if running:
            await stack.enter_async_context(daemon)

        async def finish() -> list[int]:
            if not running:
                await daemon.catch_up()
            await store.wait_for_non_stale_projection_data(SOON)
            received = recorder.sequences
            recorder.pages.clear()
            return received

        assert await finish() == [1, 2, 3, 4, 5]
        await daemon.rewind_subscription("Recorder")
        assert await finish() == [1, 2, 3, 4, 5]
        await daemon.rewind_subscription(Recorder, after=2)
        assert await finish() == [3, 4, 5]
        await daemon.rewind_subscription(Recorder, since=since)
        assert await finish() == [4, 5]
        for nothing in ({"after": 9}, {"since": datetime.now(UTC)}):
            await daemon.rewind_subscription(Recorder, **nothing)
            assert await finish() == []
        with pytest.raises(ConfigurationError, match="no async projection or subscription"):
            await daemon.rewind_subscription("Other")
        with pytest.raises(ConfigurationError, match="no inline or async projection"):
            await daemon.rebuild("Recorder")


# Where to start


@pytest.mark.baseline(
    "DaemonTests.subscribe_from_present.start_from_scratch",
    "DaemonTests.subscribe_from_present.can_successfully_start_and_function",
)
async def test_starting_from_the_present(open_store: OpenStore) -> None:
    recorder = Recorder(StartFrom.present())
    store: DocumentStore = await open_store(recorder)
    for start in (0, 4):
        await dim(store, 1, 2)
        async with store.projection_daemon(QUICK):
            await dim(store, 3)  # at once: `start` has noted where the present is
            await store.wait_for_non_stale_projection_data(SOON)
            assert recorder.sequences == [start + 3]
            await dim(store, 4)
            await store.wait_for_non_stale_projection_data(SOON)
        assert recorder.sequences == [start + 3, start + 4]
        recorder.pages.clear()


async def test_a_lost_connection_does_not_move_the_present(open_store: OpenStore, conninfo: str) -> None:
    recorder = Recorder(StartFrom.present())
    store: DocumentStore = await open_store(recorder)
    options = DaemonOptions(mode=DaemonMode.HOT_COLD, slow_polling=timedelta(milliseconds=300))
    async with store.projection_daemon(options):
        with psycopg.connect(conninfo, autocommit=True) as connection:
            holder = "select pg_terminate_backend(pid) from pg_locks where locktype = 'advisory'"
            assert connection.execute(holder).fetchall() == [(True,)]
        await dim(store, 1, 2)
        await store.wait_for_non_stale_projection_data(SOON)
    assert recorder.sequences == [1, 2]


async def test_catching_up_from_the_present(open_store: OpenStore) -> None:
    recorder = Recorder(StartFrom.present())
    store: DocumentStore = await open_store(recorder)
    daemon = store.projection_daemon(QUICK)
    for expected in ([], [2], [2, 3]):
        await dim(store, 1)
        await daemon.catch_up()
        assert recorder.sequences == expected


@pytest.mark.baseline(
    "DaemonTests.subscribe_from_first_run.the_first_run_pins_the_floor_and_skips_the_history_below_it",
    "DaemonTests.subscribe_from_first_run.the_stored_floor_still_holds_once_the_progress_is_gone",
)
async def test_starting_from_the_first_run(open_store: OpenStore) -> None:
    recorder = Recorder(StartFrom.first_run())
    store: DocumentStore = await open_store(recorder)
    await dim(store, 1, 2)
    daemon = store.projection_daemon(QUICK)
    await daemon.catch_up()
    assert recorder.sequences == []
    await dim(store, 3)
    await daemon.catch_up()
    assert recorder.sequences == [3]
    await daemon.rewind_subscription(Recorder)
    await daemon.catch_up()
    assert recorder.sequences == [3, 3]
    assert await store.delete_projection_progress("Recorder:All")
    await daemon.catch_up()
    assert recorder.sequences == [3, 3, 3]

    # The next version starts anew, but not before the first run.
    later = Recorder()
    later.version = 2
    newer: DocumentStore = await open_store(later)
    await dim(store, 4)
    await run(newer)
    assert later.sequences == [3, 4]
    assert await progress(newer, "Recorder:All") == 3
    assert await progress(newer, "Recorder:V2:All") == 4


@pytest.mark.baseline(
    "DaemonTests.subscriptions_end_to_end.start_subscription_at_sequence_floor",
)
async def test_starting_from_a_sequence_number_or_time(open_store: OpenStore) -> None:
    writer: DocumentStore = await open_store()
    await dim(writer, 1, 2)
    await asyncio.sleep(0.05)
    middle = datetime.now(UTC)
    await dim(writer, 3, 4)
    starts = (StartFrom.sequence(3), StartFrom.time(middle), StartFrom.time(datetime.now(UTC)))
    recorders = [Recorder(start) for start in starts]
    for version, recorder in enumerate(recorders, start=1):
        recorder.version = version
    store: DocumentStore = await open_store(*recorders)
    await run(store)
    await dim(store, 5)
    await run(store)
    assert [recorder.sequences for recorder in recorders] == [[4, 5], [3, 4, 5], [5]]
    with pytest.raises(ConfigurationError, match="time zone"):
        StartFrom.time(datetime(2024, 4, 1))  # noqa: DTZ001


# Saving, and failing


@ports("the_listener_returned_by_the_subscription_runs_after_the_commit")
@pytest.mark.baseline(
    "DaemonTests.subscriptions_end_to_end.listener_registered_by_a_subscription_is_called",
)
async def test_a_listener(open_store: OpenStore) -> None:
    seen: list[tuple[str, list[int]]] = []

    class Listener(ChangeListener):
        @override
        async def before_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            seen.append(("before", await notes(store)))
            session.store(Note(id=uuid4(), sequence=-1))

        @override
        async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            seen.append(("after", await notes(store)))
            assert len(await session.query(Note).to_list()) == len(seen[-1][1])

    class Listened(Recorder):
        async def process_events(self, *args: Any) -> ChangeListener:  # noqa: ANN401
            await super().process_events(*args)
            return Listener()

    store: DocumentStore = await open_store(Listened())
    await dim(store, 1, 2, 3, 4)
    await store.projection_daemon(QUICK).catch_up()
    assert seen == [
        ("before", []),
        ("after", [-1, 1, 2, 3]),
        ("before", [-1, 1, 2, 3]),
        ("after", [-1, -1, 1, 2, 3, 4]),
    ]


async def test_an_error_undoes_the_range(open_store: OpenStore) -> None:
    class Failing(Recorder):
        broken = True

        async def process_events(self, *args: Any) -> None:  # noqa: ANN401
            await super().process_events(*args)
            if self.broken and len(self.pages) > 1:
                raise ValueError("broken")

    failing = Failing()
    store: DocumentStore = await open_store(failing)
    await dim(store, 1, 2, 3, 4)
    async with store.projection_daemon(QUICK) as daemon, asyncio.timeout(SOON.total_seconds()):
        while "Failing" not in daemon.failures:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        assert await notes(store) == [1, 2, 3]
        assert await progress(store, "Failing:All") == 3
        failing.broken = False
        await store.wait_for_non_stale_projection_data(SOON)
    assert await notes(store) == [1, 2, 3, 4]
    assert failing.sequences[-1] == 4


@ports("a_timeout_inside_the_subscription_pauses_the_shard_as_a_transient_failure")
async def test_a_timeout_is_a_failure_and_not_the_end(open_store: OpenStore) -> None:
    class Slow(Recorder):
        slow = True

        async def process_events(self, *args: Any) -> None:  # noqa: ANN401
            if self.slow:
                async with asyncio.timeout(0):
                    await asyncio.sleep(1)
            await super().process_events(*args)

    slow = Slow()
    store: DocumentStore = await open_store(slow)
    await dim(store, 1, 2)
    async with store.projection_daemon(QUICK) as daemon:
        async with asyncio.timeout(SOON.total_seconds()):
            while "Slow" not in daemon.failures:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
        assert isinstance(daemon.failures["Slow"], TimeoutError)
        assert await notes(store) == []
        slow.slow = False
        await store.wait_for_non_stale_projection_data(SOON)
    assert await notes(store) == [1, 2]


async def test_reporting_failures(open_store: OpenStore) -> None:
    class Careful(Subscription):
        broken = True

        async def process_events(
            self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
        ) -> None:
            last = page.sequence_floor
            for event in page.events:
                if event.data.level == 2:
                    controller.record_dead_letter_event(event, ValueError("too dim"))
                elif event.data.level == 5 and self.broken:
                    controller.report_critical_failure(OSError("no fuel"), last)
                    return
                else:
                    session.store(Note(id=event.id, sequence=event.sequence))
                last = event.sequence

    careful = Careful()
    store: DocumentStore = await open_store(careful)
    await dim(store, 1, 2, 3, 4, 5, 6)
    daemon = store.projection_daemon(QUICK)
    for _ in range(2):
        with pytest.raises(OSError, match="no fuel"):
            await daemon.catch_up()
        assert await notes(store) == [1, 3, 4]
        assert await progress(store, "Careful:All") == 4
    careful.broken = False
    await daemon.catch_up()
    assert await notes(store) == [1, 3, 4, 5, 6]

    async with store.query_session() as session:
        [letter] = await session.query(DeadLetterEvent).to_list()
    assert (letter.projection_name, letter.shard_name, letter.event_sequence) == ("Careful", "All", 2)
    assert letter.exception_type == "ValueError"
    assert letter.exception_message.endswith("ValueError: too dim")

    for after, letters in ((2, 1), (1, 0)):
        await daemon.rewind_subscription(Careful, after=after)
        async with store.query_session() as session:
            assert await session.query(DeadLetterEvent).count() == letters

    controller = SubscriptionController(careful, None, EventRange(3, 6, ()))  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="not in the range"):
        controller.report_critical_failure(ValueError(), 2)


async def test_tenants(marten_databases: MartenDatabases) -> None:
    class PerTenant(Recorder):
        async def process_events(
            self, page: EventRange, _: SubscriptionController, session: SubscriptionSession
        ) -> None:
            self.pages.append(page)
            for event in page.events:
                session.for_tenant(event.tenant_id).store(Note(id=event.id, sequence=event.sequence))
            assert session.for_tenant(session.tenant_id) is session

    options = StoreOptions(tenancy=TenancyStyle.CONJOINED, auto_create=AutoCreate.CREATE_ONLY)
    recorder = PerTenant()
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.subscribe(recorder)
        for tenant in ("gondor", "rohan", "gondor"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.append(uuid4(), BeaconDimmed(level=1))
                await session.save_changes()
        await run(store)
        assert recorder.sequences == [1, 2, 3]
        for tenant, expected in (("gondor", [1, 3]), ("rohan", [2])):
            async with store.query_session(tenant=tenant) as query:
                assert sorted(note.sequence for note in await query.query(Note).to_list()) == expected


async def test_what_a_subscription_cannot_do(open_store: OpenStore) -> None:
    class Greedy(Recorder):
        async def process_events(
            self, page: EventRange, _: SubscriptionController, session: SubscriptionSession
        ) -> None:
            with pytest.raises(ConfigurationError, match="cannot save"):
                await session.save_changes()
            self.saved = page.sequence_ceiling

    store: DocumentStore = await open_store(greedy := Greedy())
    await dim(store, 1)
    await store.projection_daemon(QUICK).catch_up()
    assert greedy.saved == 1
    with pytest.raises(ConfigurationError, match="already"):
        store.projections.subscribe(Greedy())
