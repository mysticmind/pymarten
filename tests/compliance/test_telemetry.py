"""What is reported to OpenTelemetry, and what sessions learn from it."""

from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    SnapshotLifecycle,
    StoreOptions,
    TelemetryOptions,
    TrackLevel,
    applies,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases
from tests.telemetry import Collected

SUITE = "ActivityCorrelation"
_tracer = trace.get_tracer("tests")


class QuestStarted(BaseModel):
    name: str


class Quest(BaseModel):
    id: UUID
    names: list[str] = []

    @applies
    def on_started(self, event: QuestStarted) -> None:
        if event.name == "bad":
            raise ValueError("a bad quest")
        self.names.append(event.name)


class LiveQuest(Quest):
    pass


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        event_metadata=True,
        telemetry=TelemetryOptions(track_connections=TrackLevel.NORMAL),
    )
    async with DocumentStore(marten_databases.new(options), options) as store:
        yield store


@ports(
    SUITE,
    "session_seeds_correlation_and_causation_from_activity",
    "events_appended_in_activity_scope_carry_root_and_parent_ids",
    "explicit_caller_value_wins_over_activity",
)
@pytest.mark.usefixtures("telemetry")
async def test_the_trace_is_recorded(store: DocumentStore) -> None:
    stream, own = uuid4(), uuid4()
    with _tracer.start_as_current_span("outer") as outer, _tracer.start_as_current_span("inner"):
        context = outer.get_span_context()
        async with store.lightweight_session() as session:
            session.events.append(stream, QuestStarted(name="traced"))
            await session.save_changes()
            session.metadata.correlation_id = "my own"
            session.events.append(own, QuestStarted(name="mine"))
            await session.save_changes()
    root = f"{context.trace_id:032x}"
    async with store.query_session() as session:
        [event] = await session.events.fetch_stream(stream)
        [other] = await session.events.fetch_stream(own)
    assert (event.correlation_id, event.causation_id) == (root, f"00-{root}-{context.span_id:016x}-01")
    assert other.correlation_id == "my own"


@ports(SUITE, "no_activity_leaves_correlation_null")
async def test_without_a_trace(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        assert (session.metadata.correlation_id, session.metadata.causation_id) == (None, None)
    with _tracer.start_as_current_span("only"):
        async with store.lightweight_session() as session:
            assert session.metadata.causation_id is None


async def test_connections(telemetry: Collected, store: DocumentStore) -> None:
    with _tracer.start_as_current_span("outer") as outer:
        async with store.query_session() as session:
            await session.events.fetch_stream(uuid4())
            with pytest.raises(psycopg.errors.UndefinedColumn):
                await session.query_sql(Quest, t"where nonsense")
    [span] = [each for each in telemetry.spans if each.name == "marten.connection"]
    assert span.parent is not None
    assert span.parent.span_id == outer.get_span_context().span_id
    assert span.attributes == {"tenant.id": "*DEFAULT*"}
    assert events_of(span)[-2:] == ["marten.command.execution.started", "exception"]
    assert "marten.command.execution.started" in events_of(span)[:-2]


async def test_an_error_is_told_once(telemetry: Collected, store: DocumentStore) -> None:
    async with store.lightweight_session() as session:

        async def fail(_: object) -> None:
            await session.query_sql(Quest, t"where nonsense")

        session.add_transaction_participant(fail)
        with pytest.raises(psycopg.errors.UndefinedColumn):
            await session.save_changes()
    [span] = [each for each in telemetry.spans if each.name == "marten.connection"]
    assert events_of(span).count("exception") == 1


def events_of(span: ReadableSpan) -> list[str]:
    return [event.name for event in span.events]


@pytest.mark.baseline(
    "EventSourcingTests.fetch_for_writing_metrics.nothing_is_recorded_after_opting_out",
)
async def test_what_can_be_turned_off(telemetry: Collected, marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        telemetry=TelemetryOptions(event_counters=False, fetch_for_writing_metrics=False),
    )
    async with DocumentStore(marten_databases.new(options), options) as store, store.lightweight_session() as session:
        session.events.append(stream := uuid4(), QuestStarted(name="quiet"))
        await session.save_changes()
        await session.events.fetch_for_writing(Quest, stream)
    # Earlier tests in this process can have parked documents, whose number goes on being reported.
    assert [each for each in telemetry.measured() if not each.name.endswith(".parked.current")] == []
    assert telemetry.spans == ()


@pytest.mark.baseline(
    "EventSourcingTests.fetch_for_writing_metrics.a_live_aggregate_replays_its_whole_stream_on_every_fetch",
    "EventSourcingTests.fetch_for_writing_metrics.an_inline_aggregate_replays_nothing",
    "EventSourcingTests.fetch_for_writing_metrics.recorded_by_default",
)
async def test_how_much_is_replayed(telemetry: Collected, store: DocumentStore) -> None:
    class InlineQuest(Quest):
        pass

    store.projections.snapshot(Quest, SnapshotLifecycle.ASYNC)
    store.projections.snapshot(InlineQuest, SnapshotLifecycle.INLINE)
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, QuestStarted(name="a"), QuestStarted(name="b"))
        await session.save_changes()
        await store.projection_daemon().catch_up()
        session.events.append(stream, QuestStarted(name="c"))
        await session.save_changes()
        for model in (Quest, InlineQuest, LiveQuest):
            await session.events.fetch_for_writing(model, stream)
    found = {
        (each.tags["aggregate.type"], each.tags["fetch.plan"], each.value)
        for each in telemetry.measured()
        if each.name == "marten.fetch_for_writing.events_replayed"
    }
    assert found == {("Quest", "Async", 1), ("InlineQuest", "Inline", 0), ("LiveQuest", "Live", 3)}


async def test_parked_documents(telemetry: Collected, store: DocumentStore) -> None:
    store.projections.snapshot(Quest, SnapshotLifecycle.ASYNC)
    daemon = store.projection_daemon()

    async def play(*names: str) -> dict[str, float]:
        async with store.lightweight_session() as session:
            session.events.append(stream, *[QuestStarted(name=name) for name in names])
            await session.save_changes()
        await daemon.catch_up()
        return read()

    def read() -> dict[str, float]:
        measured = [each for each in telemetry.measured() if each.name.startswith("marten.quest.all.")]
        assert all(str(each.tags["database.uri"]).endswith("/public") for each in measured)
        return {each.name.removeprefix("marten.quest.all."): each.value for each in measured}

    stream = uuid4()
    # Nothing is known about parked documents while there are none.
    assert await play("good") == {"processed": 1, "gap": 0}
    assert await play("bad") == {"processed": 1, "gap": 0, "parked": 1, "parked.current": 1}
    assert await play("c", "d") == {"processed": 2, "gap": 0, "parked.held_events": 2, "parked.current": 1}
    await daemon.discard_parked_identity(Quest, stream)
    assert read() == {"unparked": 1, "skipped": 1, "parked.current": 0}


async def test_lag(telemetry: Collected, store: DocumentStore) -> None:
    store.projections.snapshot(Quest, SnapshotLifecycle.ASYNC)
    async with store.lightweight_session() as session:
        session.events.append(uuid4(), *[QuestStarted(name="a")] * 5)
        await session.save_changes()
    daemon = store.projection_daemon(DaemonOptions(batch_size=2, fast_polling=timedelta(milliseconds=10)))
    async with daemon:
        await store.wait_for_non_stale_projection_data(timedelta(seconds=20))
    gaps = [each.value for each in telemetry.measured() if each.name == "marten.quest.all.gap"]
    assert gaps == [3 + 1 + 0]
    floors = [
        (span.attributes or {})["event.floor"] for span in telemetry.spans if span.name.endswith("page.execution")
    ]
    assert floors == [0, 2, 4]


async def test_a_gap_is_skipped(telemetry: Collected, store: DocumentStore) -> None:
    store.projections.snapshot(Quest, SnapshotLifecycle.ASYNC)
    async with store.lightweight_session() as session:
        session.events.append(uuid4(), QuestStarted(name="a"), QuestStarted(name="b"), QuestStarted(name="c"))
        await session.save_changes()
        session.queue_sql(t"delete from mt_events where seq_id = 2")
        await session.save_changes()
    async with store.projection_daemon(
        DaemonOptions(
            fast_polling=timedelta(milliseconds=10),
            slow_polling=timedelta(milliseconds=10),
            stale_gap_after=timedelta(milliseconds=50),
        )
    ):
        await store.wait_for_non_stale_projection_data(timedelta(seconds=20))
    polls = [span.attributes or {} for span in telemetry.spans if span.name == "marten.daemon.highwatermark"]
    assert all(poll["sequence"] == 3 for poll in polls)
    seen = list(dict.fromkeys((poll["status"], poll["current.mark"], poll.get("last.mark")) for poll in polls))
    assert seen[:3] == [("Changed", 1, None), ("Stale", 1, None), ("Changed", 3, 1)]
    assert [each.value for each in telemetry.measured() if each.name == "marten.daemon.skipping"] == [1]
