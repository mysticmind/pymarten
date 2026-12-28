"""Ports ``ProjectionSideEffectCompliance``, and what other suites and Marten's own tests say about side effects."""

from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    DEFAULT_TENANT,
    Archived,
    ArchivedStreamError,
    AutoCreate,
    ChangeListener,
    ConfigurationError,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventRange,
    EventSlice,
    MessageBatch,
    MessageMetadata,
    MessageOutbox,
    MultiStreamProjection,
    ParkedOutcome,
    ProjectionDaemon,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases

SUITE = "ProjectionSideEffectCompliance"
PARKING = "ParkedIdentityCompliance"
INLINE, ASYNC = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC
QUICK = DaemonOptions(
    fast_polling=timedelta(milliseconds=10),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=300),
)


def ports(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{suite}.{name}" for name in names))


class Manned(BaseModel):
    name: str


class Relieved(BaseModel):
    pass


class Audited(BaseModel):
    name: str


class Abandoned(BaseModel):
    pass


class Reported(BaseModel):
    name: str | None


class Tower(BaseModel):
    id: UUID
    version: int = 0
    name: str = ""
    reliefs: int = 0
    audited: bool = False


class Log(BaseModel):
    id: str
    entries: list[str] = []


type Effect = Callable[[DocumentSession, EventSlice[Any]], None]


def audit(_: DocumentSession, changes: EventSlice[Tower]) -> None:
    """What the projection in the .NET suite does."""
    if changes.snapshot and not any(isinstance(event.data, Audited) for event in changes.events):
        changes.append_event(Audited(name=changes.snapshot.name))
        changes.publish_message(Reported(name=changes.snapshot.name))


class Towers(SingleStreamProjection[Tower]):
    def __init__(self, effect: Effect = audit) -> None:
        self.effect = effect
        self.poisoned = False

    def create(self, event: Event[Manned]) -> Tower:
        assert isinstance(event.stream_id, UUID)
        return Tower(id=event.stream_id, name=event.data.name)

    @applies
    def on_relieved(self, _: Relieved, tower: Tower) -> None:
        if self.poisoned:
            raise ValueError("poisoned")
        tower.reliefs += 1

    @applies
    def on_audited(self, _: Audited, tower: Tower) -> None:
        tower.audited = True

    def should_delete(self, _: Abandoned) -> bool:
        return True

    async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[Tower], /) -> None:
        self.effect(session, changes)


class Batch(MessageBatch):
    def __init__(self, outbox: Outbox) -> None:
        self.outbox = outbox
        self.messages: list[tuple[Any, MessageMetadata]] = []
        self.hooks: list[str] = []
        self.visible: list[object] = []

    async def publish(self, message: object, metadata: MessageMetadata) -> None:
        self.messages.append((message, metadata))

    async def before_commit(self, session: DocumentSession) -> None:
        self.hooks.append("before")
        self.visible.append(await self.outbox.probe())
        if self.outbox.stores:
            session.store(Log(id=f"message {uuid4()}", entries=[message.name for message, _ in self.messages]))

    async def after_commit(self, session: DocumentSession) -> None:
        self.hooks.append("after")
        self.visible.append(await self.outbox.probe())
        if self.outbox.stores:
            assert await session.query(Log).count() > 0
        if self.outbox.failure is not None:
            raise self.outbox.failure


class Outbox(MessageOutbox):
    def __init__(self) -> None:
        self.batches: list[Batch] = []
        self.stores = False
        self.failure: Exception | None = None

    async def probe(self) -> object:
        return None

    async def create_batch(self, _: DocumentSession) -> MessageBatch:
        self.batches.append(batch := Batch(self))
        return batch

    @property
    def sent(self) -> list[tuple[Any, MessageMetadata]]:
        """What was in batches that were committed."""
        return [message for batch in self.batches if "after" in batch.hooks for message in batch.messages]

    @property
    def names(self) -> list[str | None]:
        return [message.name for message, _ in self.sent]


class World:
    def __init__(self, conninfo: str, store: DocumentStore, outbox: Outbox) -> None:
        self.conninfo, self.store, self.outbox = conninfo, store, outbox

    async def append(self, stream: UUID, *events: BaseModel, tenant: str | None = None) -> None:
        async with self.store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream, *events)
            await session.save_changes()

    async def events(self, stream: UUID, tenant: str | None = None) -> list[tuple[int, Any]]:
        async with self.store.query_session(tenant=tenant) as session:
            return [(event.version, event.data) for event in await session.events.fetch_stream(stream)]

    async def load(self, stream: UUID) -> Tower | None:
        async with self.store.query_session() as session:
            return await session.load(Tower, stream)

    def daemon(self) -> ProjectionDaemon:
        return self.store.projection_daemon(QUICK)

    async def catch_up(self) -> None:
        """Twice, because the first time can append events."""
        await self.daemon().catch_up()
        await self.daemon().catch_up()

    def fetch(self, query: str) -> list[Any]:
        with psycopg.connect(self.conninfo) as connection:
            return connection.execute(query.encode()).fetchall()


type NewWorld = Callable[..., Any]


@pytest.fixture
async def new_world(marten_databases: MartenDatabases) -> AsyncIterator[NewWorld]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            projection: Any = None,  # noqa: ANN401
            lifecycle: ProjectionLifecycle = ASYNC,
            configure: Callable[[DocumentStore], None] = lambda _: None,
            **settings: Any,  # noqa: ANN401
        ) -> World:
            outbox = Outbox()
            options = replace(
                StoreOptions(auto_create=AutoCreate.CREATE_ONLY, message_outbox=outbox, event_metadata=True), **settings
            )
            conninfo = marten_databases.new(options, metadata=True)
            store = DocumentStore(conninfo, options)
            if projection is not None:
                store.projections.add(projection, lifecycle)
            store.events.register(Manned, Relieved, Audited, Abandoned, Archived)
            configure(store)
            return World(conninfo, await stack.enter_async_context(store), outbox)

        yield create


@ports(
    SUITE,
    "a_raised_event_is_appended_to_its_stream",
    "a_raised_event_continues_the_streams_version_sequence",
    "a_message_published_from_a_projection_reaches_the_outbox",
)
async def test_events_and_messages(new_world: NewWorld) -> None:
    world = await new_world(Towers())
    stream = uuid4()
    await world.append(stream, Manned(name="Eilenach"), Relieved(), Relieved())
    async with world.daemon():
        await world.store.wait_for_non_stale_projection_data(timedelta(seconds=15))
        await world.catch_up()
    assert await world.events(stream) == [
        (1, Manned(name="Eilenach")),
        (2, Relieved()),
        (3, Relieved()),
        (4, Audited(name="Eilenach")),
    ]
    assert await world.load(stream) == Tower(id=stream, version=4, name="Eilenach", reliefs=2, audited=True)
    assert world.fetch("select version from mt_streams") == [(4,)]
    assert world.outbox.names == ["Eilenach"]


@ports(SUITE, "side_effects_are_suppressed_during_a_rebuild", "no_messages_are_published_during_a_rebuild")
async def test_a_rebuild_has_none(new_world: NewWorld) -> None:
    world = await new_world(Towers())
    stream = uuid4()
    await world.append(stream, Manned(name="Nardol"), Relieved())
    await world.catch_up()
    before = await world.events(stream), await world.load(stream), world.outbox.names
    assert before[2] == ["Nardol"]
    await world.daemon().rebuild(Tower)
    assert (await world.events(stream), await world.load(stream), world.outbox.names) == before


@ports(
    SUITE,
    "a_shard_started_in_rebuild_mode_follows_the_store_without_side_effects",
    "a_shard_restarted_in_rebuild_mode_resumes_from_its_own_progress",
    "a_shard_started_again_in_continuous_mode_continues_from_the_rebuild_mode_progress",
)
async def test_a_daemon_can_do_without(new_world: NewWorld) -> None:
    world = await new_world(Towers())
    quiet = replace(QUICK, side_effects=False)
    await world.append(first := uuid4(), Manned(name="Eilenach"), Relieved())
    async with world.store.projection_daemon(quiet):
        await world.store.wait_for_non_stale_projection_data(timedelta(seconds=20))
        await world.append(first, Relieved())
        await world.store.wait_for_non_stale_projection_data(timedelta(seconds=20))
    await world.append(first, Relieved())
    await world.store.projection_daemon(quiet).catch_up()
    assert (await world.load(first)).reliefs == 3
    assert (len(await world.events(first)), world.outbox.names) == (4, [])

    await world.append(second := uuid4(), Manned(name="Nardol"), Relieved())
    await world.catch_up()
    assert world.outbox.names == ["Nardol"]
    assert len(await world.events(first)) == 4
    assert len(await world.events(second)) == 3


@ports(
    SUITE,
    "both_commit_hooks_fire_in_order",
    "the_before_hook_runs_inside_the_transaction_and_the_after_hook_outside_it",
)
async def test_the_hooks_surround_the_commit(new_world: NewWorld, monkeypatch: pytest.MonkeyPatch) -> None:
    world = await new_world()
    stream = uuid4()

    async def probe() -> bool:
        async with world.store.query_session() as other:
            return await other.events.fetch_stream_state(stream) is not None

    monkeypatch.setattr(world.outbox, "probe", probe)
    async with world.store.lightweight_session() as session:
        session.metadata.correlation_id = "request 1"
        session.publish_message(Reported(name="Calenhad"))
        session.events.start_stream(stream, Manned(name="Calenhad"))
        await session.save_changes()
        await session.save_changes()
    [batch] = world.outbox.batches
    assert batch.hooks == ["before", "after"]
    assert batch.visible == [False, True]
    metadata = MessageMetadata(tenant_id=DEFAULT_TENANT, correlation_id="request 1")
    assert batch.messages == [(Reported(name="Calenhad"), metadata)]


@ports(SUITE, "a_unit_of_work_that_fails_publishes_nothing")
async def test_a_failed_save_publishes_nothing(new_world: NewWorld) -> None:
    world = await new_world()
    stream = uuid4()
    await world.append(stream, Manned(name="Halifirien"))
    async with world.store.lightweight_session() as session:
        session.publish_message(Reported(name="later"))
        session.events.start_stream(stream, Manned(name="again"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()
        assert world.outbox.sent == []
        session.eject_all_pending_changes()
        await session.save_changes()
    assert world.outbox.batches == []


@ports(SUITE, "a_session_that_never_publishes_never_asks_the_outbox_for_a_batch")
async def test_no_messages_need_no_batch(new_world: NewWorld) -> None:
    world = await new_world()
    await world.append(uuid4(), Manned(name="Amon Anwar"))
    assert world.outbox.batches == []


async def test_an_outbox_in_the_database(new_world: NewWorld) -> None:
    """What it stores is saved with everything else, for sessions as well as for the daemon."""
    world = await new_world(Towers())
    world.outbox.stores = True
    async with world.store.lightweight_session() as session:
        session.publish_message(Reported(name="session"))
        await session.save_changes()
    await world.append(uuid4(), Manned(name="daemon"))
    await world.catch_up()
    async with world.store.query_session() as session:
        logs = await session.query(Log).to_list()
    assert sorted(log.entries for log in logs) == [["daemon"], ["session"]]


async def test_a_failing_after_hook_repeats_nothing(new_world: NewWorld) -> None:
    world = await new_world()
    world.outbox.failure = psycopg.errors.DeadlockDetected("somewhere else")
    stream = uuid4()
    async with world.store.lightweight_session() as session:
        session.publish_message(Reported(name="once"))
        session.events.append(stream, Relieved())
        with pytest.raises(psycopg.errors.DeadlockDetected):
            await session.save_changes()
        world.outbox.failure = None
        await session.save_changes()
    assert world.outbox.names == ["once"]
    assert len(await world.events(stream)) == 1


async def test_a_save_that_is_repeated_publishes_once(new_world: NewWorld, monkeypatch: pytest.MonkeyPatch) -> None:
    world = await new_world(Towers(lambda _, changes: changes.publish_message(Reported(name="inline"))), INLINE)
    failures = iter([psycopg.errors.DeadlockDetected("try again")])

    async def probe() -> None:
        for failure in failures:
            raise failure

    monkeypatch.setattr(world.outbox, "probe", probe)
    async with world.store.lightweight_session() as session:
        session.publish_message(Reported(name="session"))
        session.events.append(uuid4(), Manned(name="x"))
        await session.save_changes()
    assert len(world.outbox.batches) == 2
    assert world.outbox.names == ["session", "inline"]


@pytest.mark.parametrize("enabled", [True, False])
async def test_inline(new_world: NewWorld, enabled: bool) -> None:
    seen = []

    def effect(session: DocumentSession, changes: EventSlice[Tower]) -> None:
        seen.append([event.version for event in changes.events])
        changes.publish_message(Reported(name=changes.snapshot.name if changes.snapshot else None))
        session.store(Log(id="log"))
        if changes.snapshot:
            changes.snapshot.name += "!"

    world = await new_world(Towers(effect), INLINE, inline_side_effects=enabled)
    stream = uuid4()
    await world.append(stream, Manned(name="Amon Din"), Relieved())
    await world.append(stream, Relieved())
    tower = await world.load(stream)
    assert tower is not None
    assert tower.name == ("Amon Din!!" if enabled else "Amon Din")
    assert tower.version == 3
    await world.append(stream, Abandoned())
    assert await world.load(stream) is None
    await world.append(stream, Abandoned())  # nothing left to delete
    assert seen == ([[1, 2], [3], [4]] if enabled else [])
    assert world.outbox.names == (["Amon Din", "Amon Din!", None] if enabled else [])
    async with world.store.query_session() as session:
        assert (await session.load(Log, "log") is not None) == enabled


async def test_inline_after_older_events(new_world: NewWorld) -> None:
    """The document is built from all events, but only the new ones are news."""
    seen = []
    world = await new_world(Towers(lambda _, changes: seen.append([e.version for e in changes.events])), INLINE)
    stream = uuid4()
    async with DocumentStore(world.conninfo, StoreOptions()) as writer, writer.lightweight_session() as session:
        session.events.append(stream, Manned(name="a"), Relieved())
        await session.save_changes()
    await world.append(stream, Relieved())
    assert await world.load(stream) == Tower(id=stream, version=3, name="a", reliefs=2)
    assert seen == [[3]]


async def test_inline_cannot_append(new_world: NewWorld) -> None:
    world = await new_world(Towers(), INLINE)
    stream = uuid4()
    with pytest.raises(ConfigurationError, match="cannot append events"):
        await world.append(stream, Manned(name="Amon Din"))
    assert await world.events(stream) == []
    assert world.outbox.batches == []


@pytest.mark.baseline("DaemonTests.side_effects_in_aggregations.calls_side_effects_when_there_is_a_delete_event")
async def test_the_id_of_a_deleted_document(new_world: NewWorld) -> None:
    seen = []

    def effect(_: DocumentSession, changes: EventSlice[Tower]) -> None:
        seen.append((changes.id, changes.snapshot is None, [event.version for event in changes.events]))
        if changes.snapshot is None:
            changes.publish_message(Reported(name=str(changes.id)))

    world = await new_world(Towers(effect))
    stream, brief = uuid4(), uuid4()
    await world.append(stream, Manned(name="a"))
    await world.append(brief, Manned(name="never stored"), Abandoned())
    await world.catch_up()
    await world.append(stream, Relieved(), Abandoned())
    await world.catch_up()
    assert seen == [(stream, False, [1]), (stream, True, [2, 3])]
    assert await world.load(stream) is None
    assert world.outbox.names == [str(stream)]


async def test_replacing_the_document(new_world: NewWorld) -> None:
    def effect(_: DocumentSession, changes: EventSlice[Tower]) -> None:
        assert changes.snapshot is not None
        match changes.snapshot.reliefs:
            case 1:
                changes.snapshot = Tower(id=changes.snapshot.id, name="replaced", reliefs=1)
            case 2:
                changes.snapshot = None
            case 3:
                changes.snapshot = Tower(id=uuid4())

    world = await new_world(Towers(effect))
    stream = uuid4()
    await world.append(stream, Manned(name="a"), Relieved())
    await world.catch_up()
    assert await world.load(stream) == Tower(id=stream, version=2, name="replaced", reliefs=1)
    await world.append(stream, Relieved())
    await world.catch_up()
    assert await world.load(stream) is None
    await world.append(stream, Manned(name="b"), Relieved(), Relieved(), Relieved())
    with pytest.raises(ConfigurationError, match="changed the id"):
        await world.catch_up()


async def test_other_streams(new_world: NewWorld) -> None:
    """Events can go to any stream. Inline documents there are brought up to date at once."""
    other = uuid4()

    class Totals(BaseModel):
        id: UUID
        version: int = 0
        audits: int = 0

        @applies
        def on_audited(self, _: Audited) -> None:
            self.audits += 1

    def effect(_: DocumentSession, changes: EventSlice[Tower]) -> None:
        changes.append_event(Audited(name="1"), stream_id=other)
        changes.append_event(Audited(name="2"), stream_id=other)

    world = await new_world(
        Towers(effect), configure=lambda store: store.projections.snapshot(Totals, SnapshotLifecycle.INLINE)
    )
    # Saved by another process, so that the daemon is the first to need the table of the inline documents.
    async with DocumentStore(world.conninfo, StoreOptions()) as writer, writer.lightweight_session() as session:
        for name in "ab":
            session.events.append(uuid4(), Manned(name=name))
        await session.save_changes()
    await world.daemon().catch_up()
    assert [version for version, _ in await world.events(other)] == [1, 2, 3, 4]
    async with world.store.query_session() as session:
        assert await session.load(Totals, other) == Totals(id=other, version=4, audits=4)


async def test_many_streams(new_world: NewWorld) -> None:
    class Logs(MultiStreamProjection[Log]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(Manned, lambda event: event.name)

        @applies
        def on_manned(self, event: Manned, log: Log) -> None:
            log.entries.append(event.name)

        async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Log], /) -> None:
            assert changes.snapshot is not None
            changes.append_event(Audited(name=f"{len(changes.snapshot.entries)}"))
            changes.publish_message(Reported(name=f"{changes.id}"))

    world = await new_world(Logs(), stream_identity=StreamIdentity.STRING)
    async with world.store.lightweight_session() as session:
        for stream in ("s1", "s2"):
            session.events.append(stream, Manned(name="x"), Manned(name="y"))
        await session.save_changes()
    await world.daemon().catch_up()
    assert sorted(await world.events("x") + await world.events("y")) == [(1, Audited(name="2"))] * 2
    assert sorted(world.outbox.names) == ["x", "y"]


async def test_an_id_that_is_no_stream(new_world: NewWorld) -> None:
    class Logs(MultiStreamProjection[Log]):
        def __init__(self) -> None:
            super().__init__()
            self.identity(Manned, lambda event: event.name)

        @applies
        def on_manned(self, event: Manned, log: Log) -> None:
            log.entries.append(event.name)

        async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Log], /) -> None:
            changes.append_event(Relieved())

    world = await new_world(Logs())
    await world.append(uuid4(), Manned(name="x"))
    with pytest.raises((ConfigurationError, TypeError, ValueError)):
        await world.daemon().catch_up()


@ports("ConjoinedEventTenancyCompliance", "projection_side_effect_messages_carry_the_event_tenant")
async def test_tenants(new_world: NewWorld) -> None:
    world = await new_world(Towers(), tenancy=TenancyStyle.CONJOINED)
    shared = uuid4()
    for tenant, name in (("red", "Amon Din"), ("blue", "Eilenach")):
        await world.append(shared, Manned(name=name), tenant=tenant)
    await world.catch_up()
    assert {(message.name, metadata.tenant_id) for message, metadata in world.outbox.sent} == {
        ("Amon Din", "red"),
        ("Eilenach", "blue"),
    }
    assert len(world.outbox.sent) == 2
    assert await world.events(shared, "red") == [(1, Manned(name="Amon Din")), (2, Audited(name="Amon Din"))]
    assert await world.events(shared, "blue") == [(1, Manned(name="Eilenach")), (2, Audited(name="Eilenach"))]


async def test_correlation(new_world: NewWorld) -> None:
    def effect(_: DocumentSession, changes: EventSlice[Tower]) -> None:
        changes.publish_message(Reported(name="shared"))
        changes.publish_message(Reported(name="last"), MessageMetadata.of(changes.events[-1]))

    world = await new_world(Towers(effect))
    streams = uuid4(), uuid4()
    for stream, ids in zip(streams, [("a", "a"), ("a", "b")], strict=True):
        for correlation_id in ids:
            async with world.store.lightweight_session() as session:
                session.metadata.correlation_id = correlation_id
                session.events.append(stream, Manned(name="x"))
                await session.save_changes()
    await world.catch_up()
    found = sorted((message.name, metadata.correlation_id or "") for message, metadata in world.outbox.sent)
    assert found == [("last", "a"), ("last", "b"), ("shared", ""), ("shared", "a")]


async def test_archiving_with_a_last_event(new_world: NewWorld) -> None:
    """As in .NET, the event that the projection adds to the archived stream is still projected."""
    world = await new_world(Towers())
    stream = uuid4()
    await world.append(stream, Manned(name="a"), Archived())
    await world.catch_up()
    assert await world.load(stream) == Tower(id=stream, version=3, name="a", audited=True)
    assert world.fetch("select is_archived from mt_events order by version") == [(True,), (True,), (False,)]
    with pytest.raises(ArchivedStreamError):
        await world.append(stream, Relieved())


async def test_a_failing_side_effect(new_world: NewWorld) -> None:
    """The document is not parked. Everything is undone and tried again, and the sequence has no gaps."""
    broken = True

    def effect(session: DocumentSession, changes: EventSlice[Tower]) -> None:
        audit(session, changes)
        if broken:
            raise ValueError("broken")

    projection = Towers(effect)
    world = await new_world(projection)
    stream = uuid4()
    await world.append(stream, Manned(name="a"))
    with pytest.raises(ValueError, match="broken"):
        await world.catch_up()
    assert await world.daemon().parked_identities() == []
    assert await world.load(stream) is None
    broken = False
    await world.catch_up()
    assert world.outbox.names == ["a"]
    assert len(await world.events(stream)) == 2


async def test_events_that_are_lost_leave_tombstones(new_world: NewWorld, monkeypatch: pytest.MonkeyPatch) -> None:
    """Otherwise the daemon would wait for their sequence numbers."""
    world = await new_world(Towers())
    failures = iter([ValueError("too late")])

    async def probe() -> None:
        for failure in failures:
            raise failure

    monkeypatch.setattr(world.outbox, "probe", probe)
    stream = uuid4()
    await world.append(stream, Manned(name="a"))
    with pytest.raises(ValueError, match="too late"):
        await world.daemon().catch_up()
    await world.catch_up()
    assert world.fetch("select seq_id, type from mt_events order by 1") == [
        (1, "manned"),
        (2, "tombstone"),
        (3, "audited"),
    ]
    assert world.outbox.names == ["a"]


@ports(
    PARKING,
    "side_effects_of_the_held_events_fire_exactly_once_on_replay",
    "side_effects_fire_once_after_a_replay_that_failed_first",
)
async def test_replaying_a_parked_document(new_world: NewWorld) -> None:
    seen: list[int] = []

    def effect(_: DocumentSession, changes: EventSlice[Tower]) -> None:
        if changes.id == log:
            return
        seen.extend(event.version for event in changes.events)
        for event in changes.events:
            changes.append_event(Audited(name=f"{event.version}"), stream_id=log)

    projection, log = Towers(effect), uuid4()
    projection.should_delete = lambda _: False  # type: ignore[method-assign]
    world = await new_world(projection)
    stream = uuid4()
    await world.append(stream, Manned(name="a"), Relieved())
    await world.daemon().catch_up()
    projection.poisoned = True
    await world.append(stream, Relieved(), Relieved())
    await world.daemon().catch_up()
    await world.append(stream, Relieved())
    await world.daemon().catch_up()
    assert seen == [1, 2]
    failed = await world.daemon().replay_parked_identity(Tower, stream)
    assert failed.outcome is ParkedOutcome.FAILED_AGAIN
    assert seen == [1, 2]
    projection.poisoned = False
    assert (await world.daemon().replay_parked_identity(Tower, stream)).outcome is ParkedOutcome.REPLAYED
    await world.daemon().catch_up()
    assert seen == [1, 2, 3, 4, 5]
    assert [event.name for _, event in await world.events(log)] == ["1", "2", "3", "4", "5"]


async def test_a_quiet_replay(new_world: NewWorld) -> None:
    projection = Towers()
    world = await new_world(projection)
    projection.poisoned = True
    await world.append(stream := uuid4(), Manned(name="Amon Din"), Relieved())
    quiet = world.store.projection_daemon(replace(QUICK, side_effects=False))
    await quiet.catch_up()
    projection.poisoned = False
    assert (await quiet.replay_parked_identity(Tower, stream)).outcome is ParkedOutcome.REPLAYED
    assert (await world.load(stream)).reliefs == 1
    assert (len(await world.events(stream)), world.outbox.names) == (2, [])


@ports(PARKING, "side_effects_fire_once_for_what_a_discard_applies")
async def test_discarding_what_fails(new_world: NewWorld) -> None:
    seen: list[int] = []
    projection = Towers(lambda _, changes: seen.extend(event.version for event in changes.events))
    world = await new_world(projection)
    stream = uuid4()
    await world.append(stream, Manned(name="a"))
    await world.daemon().catch_up()
    projection.poisoned = True
    await world.append(stream, Relieved(), Audited(name="b"))
    await world.daemon().catch_up()
    result = await world.daemon().discard_parked_identity(Tower, stream)
    assert result.outcome is ParkedOutcome.DISCARDED
    assert seen == [1, 3]


async def test_a_composite_projection(new_world: NewWorld) -> None:
    """Ports ``composite_rebuild_suppresses_side_effects``."""

    def configure(store: DocumentStore) -> None:
        store.projections.composite("Beacons").add(Towers())

    world = await new_world(configure=configure)
    stream = uuid4()
    await world.append(stream, Manned(name="a"))
    await world.catch_up()
    assert world.outbox.names == ["a"]
    await world.daemon().rebuild("Beacons")
    await world.catch_up()
    assert world.outbox.names == ["a"]
    assert len(await world.events(stream)) == 2


async def test_subscriptions_append_and_publish(new_world: NewWorld) -> None:
    class Auditor(Subscription, ChangeListener):
        event_types: Sequence[type[BaseModel]] = (Manned,)

        async def process_events(
            self, page: EventRange, _: SubscriptionController, session: SubscriptionSession
        ) -> ChangeListener | None:
            for event in page.events:
                own = session.for_tenant(event.tenant_id)
                own.events.append(event.stream_id, Audited(name=event.data.name))
                own.publish_message(Reported(name=event.data.name))
            return None

    world = await new_world(
        configure=lambda store: store.projections.subscribe(Auditor()), tenancy=TenancyStyle.CONJOINED
    )
    stream = uuid4()
    await world.append(stream, Manned(name="a"), tenant="red")
    await world.append(stream, Manned(name="b"), tenant="blue")
    await world.catch_up()
    assert await world.events(stream, "red") == [(1, Manned(name="a")), (2, Audited(name="a"))]
    assert await world.events(stream, "blue") == [(1, Manned(name="b")), (2, Audited(name="b"))]
    assert [(m.name, metadata.tenant_id) for m, metadata in world.outbox.sent] == [
        ("a", "red"),
        ("b", "blue"),
    ]
