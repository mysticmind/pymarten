"""What async projections store in the scenarios of ``DaemonTests``."""

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import timedelta
from typing import Annotated, Any, override
from uuid import UUID, uuid4

import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel
from sqlalchemy import Column, Integer, MetaData, Table, Uuid

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    EventRange,
    EventSlice,
    FlatTableProjection,
    MessageBatch,
    MessageMetadata,
    MessageOutbox,
    MultiStreamProjection,
    NaturalKey,
    ProjectionLifecycle,
    ProjectionsBehindError,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    applies,
    natural_key_source,
    projects,
)
from tests.database import MartenDatabases

DAEMON = "DaemonTests"
ASYNC = ProjectionLifecycle.ASYNC
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))
SOON = timedelta(seconds=30)


class A(BaseModel):
    pass


class B(BaseModel):
    pass


class Entity(BaseModel):
    id: str
    a: int = 0
    b: int = 0

    @applies
    def on_a(self, _: A) -> None:
        self.a += 1

    @applies
    def on_b(self, _: B) -> None:
        self.b += 1


class Count(BaseModel):
    id: UUID
    total: int = 0
    bonus: int = 0

    @applies
    def on_a(self, _: A) -> None:
        self.total += 1


type OpenStore = Callable[..., Any]


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    conninfo = marten_databases.empty()
    async with AsyncExitStack[Any]() as stack:

        async def create(*, register: Callable[[DocumentStore], None], **settings: object) -> DocumentStore:
            given = {"schema": f"daemon_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
            store = DocumentStore(conninfo, StoreOptions(**given))  # type: ignore[arg-type]
            register(store)
            return await stack.enter_async_context(store)

        yield create


async def append(store: DocumentStore, stream_id: UUID | str, *events: BaseModel, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


@pytest.mark.baseline(f"{DAEMON}.build_aggregate_projection.simple_scenario")
async def test_the_same_streams_in_two_tenants(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Entity, SnapshotLifecycle.ASYNC),
        stream_identity=StreamIdentity.STRING,
        tenancy=TenancyStyle.CONJOINED,
    )
    streams: dict[str, dict[str, list[BaseModel]]] = {
        "blue": {"one": [A(), B()], "two": [B(), B()], "three": [A(), A()]},
        "red": {"one": [A(), B(), A()], "two": [B(), B(), B()], "five": [B(), B(), B()]},
    }
    async with store.lightweight_session(tenant="blue") as session:
        for tenant, each in streams.items():
            for stream_id, events in each.items():
                session.for_tenant(tenant).events.start_stream(stream_id, *events)
        await session.save_changes()
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
    for tenant, each in streams.items():
        async with store.query_session(tenant=tenant) as query:
            found = {entity.id: (entity.a, entity.b) for entity in await query.query(Entity).to_list()}
        assert found == {
            stream_id: (sum(isinstance(event, A) for event in events), sum(isinstance(event, B) for event in events))
            for stream_id, events in each.items()
        }


@pytest.mark.baseline(f"{DAEMON}.Bug_3059_double_application.work_correctly")
async def test_a_decision_while_the_daemon_runs(open_store: OpenStore) -> None:
    """The daemon works on the snapshot at the same time, and no event is applied twice."""
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Count, SnapshotLifecycle.ASYNC)
    )
    stream_id = uuid4()
    async with store.projection_daemon(QUICK):
        await append(store, stream_id, A())
        for expected in range(1, 6):
            async with store.lightweight_session() as session:
                stream = await session.events.fetch_for_writing(Count, stream_id, expected_version=expected)
                assert stream.aggregate == Count(id=stream_id, total=expected)
                stream.append(A())
                await session.save_changes()
        await store.wait_for_non_stale_projection_data(SOON)
    async with store.query_session() as query:
        assert await query.load(Count, stream_id) == Count(id=stream_id, total=6)


@pytest.mark.baseline(
    f"{DAEMON}.composite_progression_is_checked_for_every_member.a_healthy_composite_run_reports_no_progression_problems"
)
async def test_every_part_has_its_progress(open_store: OpenStore, caplog: pytest.LogCaptureFixture) -> None:
    class Total(BaseModel):
        id: str
        total: int = 0

    class Totals(MultiStreamProjection[Total]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(A, lambda _: "all")

        @applies
        def on_a(self, _: A, total: Total) -> None:
            total.total += 1

    def register(store: DocumentStore) -> None:
        composite = store.projections.composite("Counts")
        composite.snapshot(Count)
        composite.add(Totals())

    store: DocumentStore = await open_store(register=register)
    with caplog.at_level(logging.WARNING):
        for _ in range(10):
            await append(store, uuid4(), A(), A())
        async with store.projection_daemon(QUICK):
            await store.wait_for_non_stale_projection_data(SOON)
    progress = {row.projection: row.sequence for row in await store.projection_progress()}
    assert progress == {"HighWaterMark": 20, "Counts": 20, "Count": 20, Totals().name: 20}
    assert not caplog.records


@pytest.mark.baseline(
    f"{DAEMON}.composite_projection_regressions.downstream_stage_can_read_upstream_in_flight_order_via_upstream_cache"
)
async def test_a_later_stage_reads_what_is_not_committed(open_store: OpenStore) -> None:
    class Notice(BaseModel):
        id: UUID
        total: int

    class Notices(EventProjection):
        @projects
        async def on_b(self, event: Event[B], session: DocumentSession) -> None:
            count = await session.load(Count, event.stream_id)
            assert count is not None
            session.store(Notice(id=count.id, total=count.total))

    def register(store: DocumentStore) -> None:
        composite = store.projections.composite("Counts")
        composite.snapshot(Count)
        composite.add(Notices(), stage=2)

    store: DocumentStore = await open_store(register=register)
    stream_id = uuid4()
    await append(store, stream_id, A(), A(), B())
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
    async with store.query_session() as query:
        assert await query.load(Notice, stream_id) == Notice(id=stream_id, total=2)


@pytest.mark.baseline(f"{DAEMON}.custom_aggregation_in_async_daemon.run_end_to_end")
async def test_a_custom_aggregation(open_store: OpenStore) -> None:
    class Letter(BaseModel):
        number: int
        letter: str

    class Letters(BaseModel):
        id: int
        letters: str = ""

    class ByNumber(MultiStreamProjection[Letters]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(Letter, lambda event: event.number)

        @override
        def evolve(self, snapshot: Letters | None, identity: int, event: Event[Letter]) -> Letters:
            state = snapshot or Letters(id=identity)
            return state.model_copy(update={"letters": state.letters + event.data.letter})

    store: DocumentStore = await open_store(register=lambda store: store.projections.add(ByNumber(), ASYNC))
    for number, letter in ((1, "a"), (1, "b"), (2, "a"), (3, "b"), (2, "a"), (1, "c"), (3, "d"), (1, "a")):
        await append(store, uuid4(), Letter(number=number, letter=letter))
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
    async with store.query_session() as query:
        found = {each.id: each.letters for each in await query.query(Letters).to_list()}
    assert found == {1: "abca", 2: "aa", 3: "bd"}


@pytest.mark.baseline(f"{DAEMON}.end_to_end_with_flat_table_projections.run_asynchronously")
async def test_rebuilding_a_flat_table(open_store: OpenStore) -> None:
    class Set(BaseModel):
        a: int

    class Subtracted(BaseModel):
        a: int

    class Values(FlatTableProjection):
        table = Table("daemon_values", MetaData(), Column("id", Uuid, primary_key=True), Column("a", Integer))

        def __init__(self) -> None:
            super().__init__()
            self.project(Set).map("a")
            self.project(Subtracted).decrement("a", by="a")

    store: DocumentStore = await open_store(register=lambda store: store.projections.add(Values(), ASYNC))
    stream_id = uuid4()
    await append(store, stream_id, Set(a=10))
    await append(store, stream_id, Subtracted(a=3), Subtracted(a=0))
    daemon = store.projection_daemon(QUICK)
    for _ in range(2):
        await daemon.rebuild(Values)
        progress = await store.progress_of(Values)
        assert progress is not None
        assert progress.sequence == 3
        async with store.query_session() as query:
            table = sql.Identifier(store.options.schema, "daemon_values")
            [row] = await query.query_rows(int, t"select a from {table:i}")
            assert row == 7


@pytest.mark.baseline(f"{DAEMON}.basic_functionality.advance_to_latest_smoke_test")
async def test_going_on_from_the_latest_event(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Count, SnapshotLifecycle.ASYNC)
    )
    await append(store, uuid4(), A(), A())
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
    await append(store, uuid4(), A(), A(), A())
    await store.advance_high_water_mark_to_latest()
    progress = {row.projection: row.sequence for row in await store.projection_progress()}
    assert progress == {"HighWaterMark": 5, "Count": 2}


@pytest.mark.baseline(f"{DAEMON}.daemon_batch_regressions.raised_side_effect_event_persists_under_closed_shape_rich")
async def test_a_side_effect_that_appends_an_event(open_store: OpenStore) -> None:
    class Bonus(BaseModel):
        pass

    class Counts(SingleStreamProjection[Count]):
        @applies
        def on_a(self, _: A, count: Count) -> None:
            count.total += 1

        @applies
        def on_bonus(self, _: Bonus, count: Count) -> None:
            count.bonus += 1

        @override
        async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[Count], /) -> None:
            if changes.snapshot is not None and changes.snapshot.total >= 5 and not changes.snapshot.bonus:
                changes.append_event(Bonus())

    store: DocumentStore = await open_store(register=lambda store: store.projections.add(Counts(), ASYNC))
    stream_id = uuid4()
    async with store.projection_daemon(QUICK):
        await append(store, stream_id, *[A()] * 5)
        async with asyncio.timeout(SOON.total_seconds()):
            await store.wait_for_non_stale_projection_data(SOON)
            async with store.query_session() as query:
                while (count := await query.load(Count, stream_id)) is None or not count.bonus:  # noqa: ASYNC110
                    await asyncio.sleep(0.02)
        await store.wait_for_non_stale_projection_data(SOON)
    async with store.query_session() as query:
        events = await query.events.fetch_stream(stream_id)
        assert [type(event.data) for event in events] == [*[A] * 5, Bonus]
        assert await query.load(Count, stream_id) == Count(id=stream_id, total=5, bonus=1)


@pytest.mark.baseline(f"{DAEMON}.multi_stream_projections.better_is_new_logic")
async def test_a_document_that_grows_from_other_streams(open_store: OpenStore) -> None:
    """The first event of each other stream is no reason to begin with a new document."""

    class Created(BaseModel):
        user: UUID

    class Issue(BaseModel):
        user: UUID
        issue: UUID

    class UserIssues(BaseModel):
        id: UUID
        issues: list[UUID] = []

    class ByUser(MultiStreamProjection[UserIssues]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(Created, lambda event: event.user)
            self.identity(Issue, lambda event: event.user)

        @applies
        def on_created(self, event: Created, issues: UserIssues) -> None:
            pass

        @applies
        def on_issue(self, event: Issue, issues: UserIssues) -> None:
            issues.issues.append(event.issue)

    store: DocumentStore = await open_store(register=lambda store: store.projections.add(ByUser(), ASYNC))
    users, issues = [uuid4() for _ in range(3)], [uuid4() for _ in range(3)]
    async with store.projection_daemon(QUICK):
        for user in users:
            await append(store, user, Created(user=user))
        await store.wait_for_non_stale_projection_data(SOON)
        for issue in issues:
            await append(store, issue, Issue(user=users[0], issue=issue))
            await store.wait_for_non_stale_projection_data(SOON)
    async with store.query_session() as query:
        found = {each.id: each.issues for each in await query.query(UserIssues).to_list()}
    assert found == {users[0]: issues, users[1]: [], users[2]: []}


@pytest.mark.baseline(f"{DAEMON}.pausing_and_resuming_the_daemon.stop_and_resume_from_the_host_extensions")
async def test_a_daemon_that_starts_again(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Count, SnapshotLifecycle.ASYNC)
    )
    stream_id, daemon = uuid4(), store.projection_daemon(QUICK)
    await daemon.start()
    await daemon.stop()
    assert not daemon.is_started
    await daemon.start()
    try:
        await append(store, stream_id, A())
        await store.wait_for_non_stale_projection_data(SOON)
        async with store.query_session() as query:
            assert await query.load(Count, stream_id) == Count(id=stream_id, total=1)
    finally:
        await daemon.stop()


@pytest.mark.baseline(
    f"{DAEMON}.rebuilding_through_the_running_daemon.a_rebuild_through_the_running_daemon_rebuilds_the_read_model"
)
async def test_rebuilding_while_the_daemon_runs(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Count, SnapshotLifecycle.ASYNC)
    )
    stream_id = uuid4()
    await append(store, stream_id, A(), A())
    async with store.projection_daemon(QUICK) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        async with store.lightweight_session() as session:
            session.delete(Count(id=stream_id))
            await session.save_changes()
        await daemon.rebuild(Count)
        async with store.query_session() as query:
            assert await query.load(Count, stream_id) == Count(id=stream_id, total=2)
            assert len(await query.events.fetch_stream(stream_id)) == 2


@pytest.mark.baseline(f"{DAEMON}.side_effects_in_aggregations.publishing_messages_in_continuous_mode")
async def test_messages_are_sent_with_the_commit(open_store: OpenStore) -> None:
    class Batch(MessageBatch):
        def __init__(self) -> None:
            self.messages: list[object] = []
            self.steps: list[str] = []

        @override
        async def publish(self, message: object, metadata: MessageMetadata) -> None:
            self.messages.append(message)

        @override
        async def before_commit(self, session: DocumentSession) -> None:
            self.steps.append("before")

        @override
        async def after_commit(self, session: DocumentSession) -> None:
            self.steps.append("after")

    class Outbox(MessageOutbox):
        def __init__(self) -> None:
            self.batches: list[Batch] = []

        @override
        async def create_batch(self, session: DocumentSession) -> MessageBatch:
            self.batches.append(batch := Batch())
            return batch

    class Counts(SingleStreamProjection[Count]):
        @applies
        def on_a(self, _: A, count: Count) -> None:
            count.total += 1

        @applies
        def on_b(self, _: B, count: Count) -> None:
            count.bonus += 1

        @override
        async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[Count], /) -> None:
            if changes.snapshot is not None and changes.snapshot.bonus:
                changes.publish_message(changes.snapshot.id)

    outbox = Outbox()
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.add(Counts(), ASYNC), message_outbox=outbox
    )
    streams = [uuid4() for _ in range(3)]
    async with store.projection_daemon(QUICK):
        async with store.lightweight_session() as session:
            for stream_id in streams:
                session.events.start_stream(stream_id, A(), A(), *([B()] if stream_id == streams[2] else []))
            await session.save_changes()
        await store.wait_for_non_stale_projection_data(SOON)
    assert [message for batch in outbox.batches for message in batch.messages] == [streams[2]]
    assert all(batch.steps == ["before", "after"] for batch in outbox.batches)


@pytest.mark.baseline(f"{DAEMON}.using_simple_subscription_registrations.use_end_to_end")
async def test_a_subscription_gets_every_event(open_store: OpenStore) -> None:
    class Simple(Subscription):
        def __init__(self) -> None:
            self.sequences: list[int] = []

        @override
        async def process_events(
            self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
        ) -> None:
            self.sequences += [event.sequence for event in page.events]

    simple = Simple()
    store: DocumentStore = await open_store(register=lambda store: store.projections.subscribe(simple))
    async with store.projection_daemon(QUICK) as daemon:
        async with store.lightweight_session() as session:
            for _ in range(4):
                session.events.start_stream(uuid4(), A(), B(), A(), B())
            await session.save_changes()
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.running == ["Simple"]
    assert simple.sequences == list(range(1, 17))
    progress = await store.progress_of(Simple)
    assert progress is not None
    assert progress.sequence == 16


class ProductCode(RootModel[str], frozen=True):
    pass


class Registered(BaseModel):
    code: str


class Renamed(BaseModel):
    code: str


class Product(BaseModel):
    id: UUID
    code: Annotated[ProductCode | None, NaturalKey()] = None
    known: list[ProductCode] = []

    @natural_key_source
    @applies
    def registered(self, event: Registered) -> None:
        self.code = ProductCode(event.code)
        self.known.append(self.code)

    @natural_key_source
    @applies
    def renamed(self, event: Event[Renamed]) -> None:
        self.code = ProductCode(event.data.code)
        self.known.append(self.code)


@pytest.mark.baseline(f"{DAEMON}.daemon_projection_regressions.natural_key_is_maintained_when_the_handler_takes_IEvent")
async def test_a_renamed_natural_key_after_a_rebuild(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Product, SnapshotLifecycle.ASYNC)
    )
    stream_id, old, new = uuid4(), ProductCode("PROD-001"), ProductCode("PROD-999")
    await append(store, stream_id, Registered(code="PROD-001"))
    await append(store, stream_id, Renamed(code="PROD-999"))
    await store.projection_daemon(QUICK).rebuild(Product)
    async with store.query_session() as query:
        found = await query.events.fetch_latest(Product, new)
        assert found == Product(id=stream_id, code=new, known=[old, new])
        assert await query.events.fetch_latest(Product, old) is None
        table = sql.Identifier(store.options.schema, "mt_natural_key_product")
        assert await query.query_rows(str, t"select natural_key_value from {table:i}") == ["PROD-999"]


async def test_waiting_for_a_projection_that_fails(open_store: OpenStore) -> None:
    """Waiting names what is behind. The daemon knows why; .NET puts both into one exception."""

    class Broken(EventProjection):
        @projects
        def on_a(self, _: A) -> Count:
            raise ValueError("cannot be saved")

    store: DocumentStore = await open_store(register=lambda store: store.projections.add(Broken(), ASYNC))
    async with store.projection_daemon(QUICK) as daemon:
        await append(store, uuid4(), A())
        with pytest.raises(ProjectionsBehindError, match="Broken"):
            await store.wait_for_non_stale_projection_data(timedelta(seconds=2))
        assert "cannot be saved" in str(daemon.failures["Broken"])
    async with store.query_session() as query:
        assert await query.query(Count).count() == 0


BEATS = f"{DAEMON}.progression_regressions"


@pytest.mark.parametrize(
    "interval",
    [
        pytest.param(
            None,
            marks=pytest.mark.baseline(
                f"{BEATS}.by_default_ordinary_progress_does_not_rewrite_the_heartbeat",
                f"{BEATS}.periodic_heartbeat_writes_are_off_by_default",
            ),
        ),
        pytest.param(
            timedelta(milliseconds=1),
            marks=pytest.mark.baseline(f"{BEATS}.configuring_an_interval_restores_the_periodic_heartbeat"),
        ),
    ],
)
async def test_progress_and_heartbeats(open_store: OpenStore, interval: timedelta | None) -> None:
    assert DaemonOptions().status_heartbeat is None
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Count, SnapshotLifecycle.ASYNC)
    )
    beats = []
    await append(store, uuid4(), A())
    async with store.projection_daemon(replace(QUICK, status_heartbeat=interval)):
        for sequence in (1, 2):
            if sequence == 2:
                await append(store, uuid4(), A())
            await store.wait_for_non_stale_projection_data(SOON)
            await asyncio.sleep(0.5)
            progress = await store.progress_of(Count)
            assert progress is not None
            assert progress.sequence == sequence
            assert progress.heartbeat is not None
            beats.append(progress.heartbeat)
    assert (beats[1] > beats[0]) == (interval is not None)
