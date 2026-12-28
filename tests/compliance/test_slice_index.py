"""Ports ``MultiStreamParkedIdentityCompliance``: parking documents that are built from many streams."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DeadLetterEvent,
    DocumentSession,
    DocumentStore,
    Event,
    EventGrouping,
    EventSlice,
    IdentityAccess,
    MultiStreamProjection,
    NewEvent,
    ParkedIdentity,
    ParkedLimitReachedError,
    ParkedOutcome,
    ProjectionDaemon,
    ProjectionLifecycle,
    QuerySession,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
)
from pymarten.events.daemon import ScanProgress
from pymarten.events.parking import ParkedAction
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "MultiStreamParkedIdentity"
SOON = timedelta(seconds=15)
QUICK = DaemonOptions(
    fast_polling=timedelta(milliseconds=10),
    slow_polling=timedelta(milliseconds=50),
    heartbeat=timedelta(milliseconds=100),
)


class TallyTag(RootModel[UUID]):
    pass


class Ticked(BaseModel):
    tallies: list[UUID]


class Poisoned(Ticked):
    pass


class Noted(BaseModel):
    sequence: int


class Tally(BaseModel):
    id: UUID
    sequences: list[int] = []
    children: int = 0


class Single(BaseModel):
    id: UUID

    @applies
    def on_noted(self, _: Noted) -> None:
        pass


class Child(BaseModel):
    pass


class Tallying(MultiStreamProjection[Tally]):
    """Fails for the tallies that are poisoned, and appends an event to another stream for each that it applies."""

    def __init__(self) -> None:
        super().__init__()
        self.poisoned: set[UUID] = set()

    @applies
    def on_ticked(self, event: Event[Ticked], tally: Tally) -> None:
        tally.sequences.append(event.sequence)  # before it fails, to show that this is not kept
        if isinstance(event.data, Poisoned) and tally.id in self.poisoned:
            raise ValueError(f"{tally.id} is poisoned")

    async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Tally], /) -> None:
        for event in changes.events:
            changes.append_event(Noted(sequence=event.sequence), stream_id=audit_of(changes.id))


class ByStream(Tallying):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_stream(Ticked)


class ByTag(Tallying):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(TallyTag)


class ByRule(Tallying):
    def __init__(self) -> None:
        super().__init__()
        self.identities(Ticked, lambda event: event.tallies)


class ByIndex(ByRule):
    def __init__(self, retention: timedelta | None = timedelta(days=7), **settings: Any) -> None:  # noqa: ANN401
        super().__init__()
        self.use_slice_index(retention=retention, **settings)


class ByFullIndex(ByIndex):
    def __init__(self) -> None:
        super().__init__(None)


def audit_of(tally: object) -> UUID:
    assert isinstance(tally, UUID)
    return UUID(int=tally.int ^ 1)


class World:
    def __init__(self, conninfo: str, store: DocumentStore, projection: Tallying) -> None:
        self.conninfo, self.store, self.projection = conninfo, store, projection
        self.poisoned = projection.poisoned
        self.expected: dict[UUID, list[int]] = {}

    async def append(self, event: Ticked, tenant: str | None = None) -> None:
        by_stream = isinstance(self.projection, ByStream)
        stream = event.tallies[0] if by_stream else uuid4()
        tags = [TallyTag(tally) for tally in event.tallies] if isinstance(self.projection, ByTag) else []
        async with self.store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream, NewEvent(event, tags=tags))
            await session.save_changes()
            sequence = (await session.events.fetch_stream(stream))[-1].sequence
        for tally in event.tallies:
            self.expected.setdefault(tally, []).append(sequence)

    async def tick(self, *tallies: UUID) -> None:
        await self.append(Ticked(tallies=list(tallies)))

    async def poison(self, *tallies: UUID) -> None:
        """Append an event that the first of them cannot handle."""
        self.poisoned.add(tallies[0])
        await self.append(Poisoned(tallies=list(tallies)))

    async def sequences(self, tally: UUID, tenant: str | None = None) -> list[int]:
        async with self.store.query_session(tenant=tenant) as session:
            found = await session.load(Tally, tally)
        return found.sequences if found else []

    async def is_right(self, *tallies: UUID) -> bool:
        return all([await self.sequences(tally) == self.expected[tally] for tally in tallies])

    async def effects(self, tally: UUID) -> list[int]:
        async with self.store.query_session() as session:
            return [event.data.sequence for event in await session.events.fetch_stream(audit_of(tally))]

    async def parked(self) -> list[ParkedIdentity]:
        return await self.store.projection_daemon().parked_identities()

    async def letters(self) -> int:
        async with self.store.query_session() as session:
            return await session.query(DeadLetterEvent).count()

    async def wait(self) -> None:
        await self.store.wait_for_non_stale_projection_data(SOON)

    def execute(self, query: str) -> list[Any]:
        with psycopg.connect(self.conninfo, autocommit=True) as connection:
            cursor = connection.execute(query.encode())
            return cursor.fetchall() if cursor.description else []

    @property
    def mark(self) -> int | None:
        rows = self.execute("select mark from mt_event_range_marks where name = 'slice-index:Tally:1'")
        return rows[0][0] if rows else None


type NewWorld = Callable[..., Awaitable[World]]


@pytest.fixture
async def new_world(marten_databases: MartenDatabases) -> AsyncIterator[NewWorld]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            projection: Tallying,
            lifecycle: ProjectionLifecycle = ProjectionLifecycle.ASYNC,
            **settings: Any,  # noqa: ANN401
        ) -> World:
            # The slice index is not a part of the schema that is there already.
            options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, **settings)
            conninfo = marten_databases.new(options)
            store = DocumentStore(conninfo, options)
            store.events.register_tag(TallyTag, "tally")
            store.projections.add(projection, lifecycle)
            return World(conninfo, await stack.enter_async_context(store), projection)

        yield create


KINDS = [ByStream, ByTag, ByIndex, ByFullIndex]


@pytest.fixture(params=KINDS, ids=lambda kind: kind.__name__)
async def world(new_world: NewWorld, request: pytest.FixtureRequest) -> World:
    return await new_world(request.param())


async def park_one(world: World, daemon: ProjectionDaemon) -> tuple[UUID, UUID]:
    """A tally that is parked with two events that wait, and another one."""
    parked, other = uuid4(), uuid4()
    for tally in (parked, parked, other):
        await world.tick(tally)
    await daemon.catch_up()
    assert await world.is_right(parked, other)
    await world.poison(parked)
    await world.tick(parked)
    await world.tick(other)
    await daemon.catch_up()
    [row] = await world.parked()
    assert (row.identity, row.failure_category) == (parked, "ApplyEvent")
    assert row.first_failing_sequence == world.expected[parked][2]
    assert await world.is_right(other)
    assert await world.sequences(parked) == world.expected[parked][:2]
    return parked, other


@pytest.mark.baseline(
    "EventSourcingTests.parking_failing_identities.a_side_effect_can_append_events_in_a_store_with_dcb_tag_types",
)
@ports(SUITE, "a_failing_identity_parks_holds_its_events_and_a_replay_unparks_it")
@ports(SUITE, "a_replay_that_fails_again_leaves_the_identity_parked_with_the_new_error")
@ports(SUITE, "side_effects_of_the_held_events_fire_exactly_once_on_replay")
async def test_replaying(world: World) -> None:
    daemon = world.store.projection_daemon()
    parked, other = await park_one(world, daemon)
    await world.tick(parked)
    await daemon.catch_up()
    assert await world.sequences(parked) == await world.effects(parked) == world.expected[parked][:2]

    result = await daemon.replay_parked_identity(Tally, parked)
    assert result.outcome is ParkedOutcome.FAILED_AGAIN
    [row] = await world.parked()
    assert (row.replay_attempts, row.last_attempt_error) == (1, f"{parked} is poisoned")
    assert await world.sequences(parked) == await world.effects(parked) == world.expected[parked][:2]

    world.poisoned.clear()
    assert (await daemon.replay_parked_identity(Tally, parked)).outcome is ParkedOutcome.REPLAYED
    assert await world.parked() == []
    assert await world.is_right(parked)
    await world.tick(parked)
    await world.tick(other)
    await daemon.catch_up()
    assert await world.is_right(parked, other)
    for tally in (parked, other):
        assert await world.effects(tally) == world.expected[tally]
    assert (await daemon.replay_parked_identity(Tally, parked)).outcome is ParkedOutcome.NOT_PARKED


@ports(SUITE, "a_discard_dead_letters_what_still_fails_applies_the_rest_and_unparks")
async def test_discarding(world: World) -> None:
    daemon = world.store.projection_daemon()
    parked, _ = await park_one(world, daemon)
    assert (await daemon.discard_parked_identity(Tally, parked)).outcome is ParkedOutcome.DISCARDED
    failed = world.expected[parked].pop(2)
    assert await world.is_right(parked)
    assert await world.effects(parked) == world.expected[parked]
    assert failed not in await world.effects(parked)
    assert await world.parked() == []
    assert await world.letters() == 1


@ports(SUITE, "a_per_identity_rebuild_of_a_parked_identity_unparks_it")
async def test_rebuilding_a_parked_document(world: World) -> None:
    daemon = world.store.projection_daemon()
    parked, other = await park_one(world, daemon)
    world.poisoned.clear()
    if isinstance(world.projection, ByFullIndex) or not isinstance(world.projection, ByIndex):
        world.execute("update mt_doc_tally set data = jsonb_set(data, '{Sequences}', '[99]')")
    for tally in (parked, other):
        await daemon.rebuild_identity(Tally, tally)
    assert await world.parked() == []
    assert await world.is_right(parked, other)
    await world.tick(parked)
    await daemon.catch_up()
    assert await world.is_right(parked)
    # What was missed while it was parked stays missed.
    assert await world.effects(parked) == [*world.expected[parked][:2], world.expected[parked][-1]]


@ports(SUITE, "one_identitys_events_are_read_exactly_from_its_source")
async def test_the_events_of_a_document(world: World) -> None:
    tally, other = uuid4(), uuid4()
    for each in (tally, tally, other, tally, tally, tally):
        await world.tick(each)
    await world.store.projection_daemon().catch_up()
    async with world.store.query_session() as session:
        found = await session.events.fetch_document_events(Tally, tally, limit=3)
        assert [event.sequence for event in found.events] == world.expected[tally][:3]
        rest = await session.events.fetch_document_events(Tally, tally, after=found.events[-1].sequence)
        assert [event.sequence for event in rest.events] == world.expected[tally][3:]
        assert (found.is_complete, rest.is_complete) == (True, True)
        steps = await session.events.step_through_all(Tally, [*found.events, *rest.events])
        assert steps[tally][-1].after == await session.load(Tally, tally)
        assert (await session.events.fetch_document_events(Tally, uuid4())).events == []
        with pytest.raises(ConfigurationError, match="is not an id of Tally"):
            await session.events.fetch_document_events(Tally, "a")


@ports(SUITE, "nothing_is_lost_or_applied_twice_across_park_and_replay_during_appends")
@ports(SUITE, "rebuilding_one_identity_during_appends_loses_and_doubles_nothing")
async def test_while_events_are_appended(world: World) -> None:
    async with world.store.projection_daemon(QUICK) as daemon:
        parked, other = uuid4(), uuid4()
        for tally in (parked, other):
            await world.tick(tally)
        await world.wait()
        await world.poison(parked)
        await world.wait()
        assert len(await world.parked()) == 1

        async def append() -> None:
            for _ in range(15):
                await world.tick(parked)
                await world.tick(other)

        appending = asyncio.create_task(append())
        await asyncio.sleep(0.05)
        world.poisoned.clear()
        assert (await daemon.replay_parked_identity(Tally, parked)).outcome is ParkedOutcome.REPLAYED
        for _ in range(3):
            await daemon.rebuild_identity(Tally, other)
        await appending
        await world.wait()
        assert daemon.failures == {}
    assert await world.is_right(parked, other)
    assert await world.effects(parked) == world.expected[parked]


@ports(SUITE, "an_event_for_two_identities_parks_only_the_one_that_fails")
@pytest.mark.parametrize("kind", [ByTag, ByIndex, ByFullIndex])
async def test_an_event_for_two_documents(new_world: NewWorld, kind: type[Tallying]) -> None:
    world, failing, sibling = await new_world(kind()), uuid4(), uuid4()
    daemon = world.store.projection_daemon()
    await world.tick(failing, sibling)
    await daemon.catch_up()
    await world.poison(failing, sibling)
    await world.tick(failing, sibling)
    await daemon.catch_up()
    assert [row.identity for row in await world.parked()] == [failing]
    assert await world.is_right(sibling)
    assert len(await world.sequences(failing)) == 1
    world.poisoned.clear()
    await daemon.replay_parked_identity(Tally, failing)
    assert await world.is_right(failing, sibling)
    for tally in (failing, sibling):
        assert await world.effects(tally) == world.expected[tally]


@ports(SUITE, "passing_the_cap_pauses_the_shard_and_keeps_the_parks")
async def test_too_many(new_world: NewWorld) -> None:
    world = await new_world(ByIndex())
    daemon = world.store.projection_daemon(replace(QUICK, max_parked=1))
    first, _ = await park_one(world, daemon)
    await world.poison(uuid4())
    with pytest.raises(ParkedLimitReachedError, match="would have 2 parked documents"):
        await daemon.catch_up()
    assert [row.identity for row in await world.parked()] == [first]


@ports(SUITE, "parked_identities_and_a_pending_request_survive_a_restart")
async def test_a_request_of_another_process(new_world: NewWorld) -> None:
    world = await new_world(ByIndex())
    parked, _ = await park_one(world, world.store.projection_daemon())
    world.execute("update mt_parked_identities set requested_action = 'Replay', requested_at = now()")
    assert [row.requested_action for row in await world.parked()] == [ParkedAction.REPLAY]
    world.poisoned.clear()
    await world.tick(parked)
    async with world.store.projection_daemon(QUICK), asyncio.timeout(SOON.total_seconds()):
        while await world.parked():  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        await world.wait()
    assert await world.is_right(parked)


@ports(SUITE, "an_index_that_starts_after_existing_data_parks_and_replays_but_cannot_rebuild_from_nothing")
async def test_an_index_that_was_added_later(new_world: NewWorld) -> None:
    old = await new_world(ByRule())
    parked = uuid4()
    await old.tick(parked)
    await old.tick(parked)
    await old.store.projection_daemon().catch_up()
    async with DocumentStore(old.conninfo, old.store.options) as store:
        store.events.register_tag(TallyTag, "tally")
        store.projections.add(projection := ByFullIndex(), ProjectionLifecycle.ASYNC)
        world = World(old.conninfo, store, projection)
        world.expected = old.expected
        daemon = store.projection_daemon()
        with pytest.raises(ConfigurationError, match="is not written yet"):
            await daemon.rebuild_identity(Tally, parked)
        await world.poison(parked)
        await world.tick(parked)
        await daemon.catch_up()
        assert world.mark == 2
        assert len(await world.parked()) == 1
        with pytest.raises(ConfigurationError, match="only has events after 2; use rebuild"):
            await daemon.rebuild_identity(Tally, parked)
        assert len(await world.parked()) == 1
        async with store.query_session() as session:
            found = await session.events.fetch_document_events(Tally, parked)
            assert (len(found.events), found.is_complete) == (2, False)
            assert (await session.events.fetch_document_events(Tally, parked, after=2)).is_complete
        world.poisoned.clear()
        assert (await daemon.replay_parked_identity(Tally, parked)).outcome is ParkedOutcome.REPLAYED
        assert await world.is_right(parked)

        world.execute("insert into mt_slice_index_tally_v1 values ('*DEFAULT*', gen_random_uuid(), 1)")
        await daemon.rebuild(Tally)
        assert world.mark == 0
        [identities] = world.execute("select array_agg(distinct identity) from mt_slice_index_tally_v1")
        assert identities == ([parked],)
        world.execute("update mt_doc_tally set data = jsonb_set(data, '{Sequences}', '[99]')")
        await daemon.rebuild_identity(Tally, parked)
        assert await world.is_right(parked)
        assert await world.parked() == []


@ports(SUITE, "pruning_the_index_keeps_what_a_parked_identity_needs")
async def test_forgetting_old_rows(new_world: NewWorld) -> None:
    world = await new_world(ByIndex(timedelta(microseconds=1), prune_interval=timedelta(0)))
    parked, _ = await park_one(world, world.store.projection_daemon())

    def rows() -> list[int]:
        return [sequence for (sequence,) in world.execute("select seq_id from mt_slice_index_tally_v1 order by 1")]

    async def prune_until(mark: int) -> None:
        async with world.store.projection_daemon(QUICK), asyncio.timeout(SOON.total_seconds()):
            while world.mark != mark:  # noqa: ASYNC110
                await asyncio.sleep(0.01)

    before = rows()
    [row] = await world.parked()
    needed = [sequence for sequence in before if sequence > row.resume_after]
    assert 0 < len(needed) < len(before)
    await prune_until(max(sequence for sequence in before if sequence <= row.resume_after))
    assert rows() == needed
    world.poisoned.clear()
    await world.store.projection_daemon().replay_parked_identity(Tally, parked)
    assert await world.is_right(parked)
    await prune_until(needed[-1])
    assert rows() == []

    world = await new_world(ByIndex(timedelta(days=1), prune_interval=timedelta(0)))
    tally = uuid4()
    await world.tick(tally)
    await world.tick(tally)
    await world.store.projection_daemon().catch_up()
    world.execute("update mt_events set timestamp = now() - interval '2 days' where seq_id = 1")
    async with world.store.projection_daemon(QUICK), asyncio.timeout(SOON.total_seconds()):
        while world.mark != 1:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    assert world.execute("select seq_id from mt_slice_index_tally_v1") == [(2,)]


# What the suite does not say


class ByFunction(Tallying):
    """The function gives events to other documents once it is `changed`."""

    def __init__(self, *, group_again: bool) -> None:
        super().__init__()
        self.changed = False
        self.custom_grouping(self.choose)
        self.fan_out(Ticked, lambda _: [Child(), Child()])
        self.use_slice_index(group_again=group_again)

    async def choose(self, _: QuerySession, events: Any, grouping: EventGrouping) -> None:  # noqa: ANN401
        for event in events:
            if isinstance(event.data, Ticked) and not self.changed:
                grouping.add_events(event.data.tallies[0], [event])

    @applies
    def on_child(self, _: Child, tally: Tally) -> None:
        tally.children += 1


@ports(SUITE, "a_lookup_grouping_is_replayed_as_recorded_by_default")
@ports(SUITE, "a_lookup_grouping_runs_again_when_the_projection_opts_out")
@pytest.mark.parametrize("group_again", [False, True])
async def test_a_function_is_not_asked_again(new_world: NewWorld, group_again: bool) -> None:
    projection = ByFunction(group_again=group_again)
    world = await new_world(projection)
    daemon = world.store.projection_daemon()
    parked, _ = await park_one(world, daemon)
    world.poisoned.clear()
    projection.changed = True
    assert (await daemon.replay_parked_identity(Tally, parked)).outcome is ParkedOutcome.REPLAYED
    async with world.store.query_session() as session:
        tally = await session.load(Tally, parked)
    known = world.expected[parked][:2] if group_again else world.expected[parked]
    assert tally == Tally(id=parked, sequences=known, children=2 * len(known))


async def test_without_an_index_the_projection_waits(new_world: NewWorld) -> None:
    world, tally = await new_world(ByRule()), uuid4()
    await world.poison(tally)
    daemon = world.store.projection_daemon()
    with pytest.raises(ValueError, match="is poisoned"):
        await daemon.catch_up()
    assert await world.parked() == []
    with pytest.raises(ConfigurationError, match="cannot be found without reading"):
        await daemon.rebuild_identity(Tally, tally)
    async with world.store.query_session() as session:
        with pytest.raises(ConfigurationError, match="see use_slice_index"):
            await session.events.fetch_document_events(Tally, tally)


class ByStreamOrTag(ByStream):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(TallyTag)


async def test_streams_and_tags_together(new_world: NewWorld) -> None:
    world, tally = await new_world(ByStreamOrTag()), uuid4()
    daemon = world.store.projection_daemon()
    async with world.store.lightweight_session() as session:
        session.events.append(tally, NewEvent(Ticked(tallies=[]), tags=[TallyTag(tally)]), Ticked(tallies=[]))
        session.events.append(uuid4(), Ticked(tallies=[]), NewEvent(Ticked(tallies=[]), tags=[TallyTag(tally)]))
        await session.save_changes()
    await daemon.catch_up()
    assert await world.sequences(tally) == [1, 2, 4]
    world.execute("update mt_doc_tally set data = jsonb_set(data, '{Sequences}', '[99]')")
    await daemon.rebuild_identity(Tally, tally)
    assert await world.sequences(tally) == [1, 2, 4]
    async with world.store.query_session() as session:
        found = await session.events.fetch_document_events(Tally, tally, after=1)
    assert [event.sequence for event in found.events] == [2, 4]


@ports(SUITE, "each_projection_says_how_it_finds_one_identitys_events", "describe_reports_that_the_projection_parks")
async def test_how_events_are_found(new_world: NewWorld) -> None:
    lost = ByFunction(group_again=False)
    lost.fan_out(Poisoned, lambda _: [Child()], before_grouping=True)
    for projection, access in (
        (ByStream(), IdentityAccess.STREAM),
        (ByTag(), IdentityAccess.TAG),
        (ByStreamOrTag(), IdentityAccess.TAG),
        (ByIndex(), IdentityAccess.SLICE_INDEX),
        (ByFunction(group_again=False), IdentityAccess.SLICE_INDEX),
        (ByRule(), IdentityAccess.SCAN_ONLY),
        (lost, IdentityAccess.SCAN_ONLY),
    ):
        world = await new_world(projection)
        [usage] = (await world.store.describe_event_store()).projections
        assert (usage.identity_access, usage.can_park) == (access, access is not IdentityAccess.SCAN_ONLY)
    world = await new_world(ByIndex(), ProjectionLifecycle.INLINE)
    [usage] = (await world.store.describe_event_store()).projections
    assert not usage.can_park


@ports(SUITE, "a_projection_that_can_only_be_scanned_rebuilds_one_identity_by_scan")
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_rebuilding_by_reading_everything(new_world: NewWorld, lifecycle: ProjectionLifecycle) -> None:
    world, tally, other = await new_world(ByRule(), lifecycle, inline_side_effects=False), uuid4(), uuid4()
    for tallies in ((tally,), (other,), (tally, other), (other,)):
        await world.tick(*tallies)
    daemon = world.store.projection_daemon(replace(QUICK, batch_size=3))
    await daemon.catch_up()
    expected = await world.sequences(tally)
    world.execute("update mt_doc_tally set data = jsonb_set(data, '{Sequences}', '[99]')")
    with pytest.raises(ConfigurationError, match="use rebuild_identity_by_scan"):
        await daemon.rebuild_identity(Tally, tally)
    progress: list[ScanProgress] = []
    if lifecycle is ProjectionLifecycle.ASYNC:
        await world.tick(tally)  # which the projection has not applied yet
    await daemon.rebuild_identity_by_scan(Tally, tally, report=progress.append)
    assert (await world.sequences(tally), await world.sequences(other)) == (expected, [99])
    assert len(progress) > 1
    assert progress[-1].position == progress[-1].up_to
    assert progress[-1].events_found == 2
    async with world.store.query_session() as session:
        found = await session.events.fetch_document_events(Tally, other, scan_window=100)
        assert ([event.sequence for event in found.events], found.is_complete) == (world.expected[other], True)
        found = await session.events.fetch_document_events(Tally, other, scan_window=2)
        assert ([event.sequence for event in found.events], found.is_complete) == (world.expected[other][:1], False)


class ByTagOrRule(ByTag):
    def __init__(self) -> None:
        super().__init__()
        self.identities(Ticked, lambda event: event.tallies)


async def test_reading_everything_with_tags(new_world: NewWorld) -> None:
    world, tally = await new_world(ByTagOrRule()), uuid4()
    async with world.store.lightweight_session() as session:
        events = (NewEvent(Ticked(tallies=[]), tags=[TallyTag(tally)]), Ticked(tallies=[tally]), Ticked(tallies=[]))
        session.events.append(uuid4(), *events)
        await session.save_changes()
    daemon = world.store.projection_daemon()
    await daemon.catch_up()
    world.execute("update mt_doc_tally set data = jsonb_set(data, '{Sequences}', '[99]')")
    await daemon.rebuild_identity_by_scan(Tally, tally)
    assert await world.sequences(tally) == [1, 2]
    async with world.store.query_session() as session:
        found = await session.events.fetch_document_events(Tally, tally, scan_window=10)
    assert [event.sequence for event in found.events] == [1, 2]


async def test_reading_everything_meanwhile(new_world: NewWorld) -> None:
    """Events that are applied while the others are read are not lost."""
    world, tally = await new_world(ByRule()), uuid4()
    daemon = world.store.projection_daemon()
    await world.tick(tally)
    await daemon.catch_up()
    progress: list[ScanProgress] = []

    def report(now: ScanProgress) -> None:
        progress.append(now)
        if len(progress) == 1:
            world.execute(
                "insert into mt_events select (e).* from (select jsonb_populate_record(e, jsonb_build_object("
                "'seq_id', nextval('mt_events_sequence'), 'id', gen_random_uuid(), 'version', 2)) e from mt_events e"
                " where e.seq_id = 1)"
            )
            world.execute("update mt_event_progression set last_seq_id = (select max(seq_id) from mt_events)")

    await daemon.rebuild_identity_by_scan(Tally, tally, report=report)
    assert len(progress) == 2
    assert len(await world.sequences(tally)) == 2


async def test_what_cannot_be_scanned(new_world: NewWorld) -> None:
    world = await new_world(ByIndex())
    world.store.projections.snapshot(Single, SnapshotLifecycle.INLINE)
    with pytest.raises(ConfigurationError, match="Single does not build documents from many streams"):
        await world.store.projection_daemon().rebuild_identity_by_scan(Single, uuid4())


async def test_tenants(new_world: NewWorld) -> None:
    world, tally = await new_world(ByIndex(), tenancy=TenancyStyle.CONJOINED), uuid4()
    daemon = world.store.projection_daemon()
    await world.append(Ticked(tallies=[tally]), "red")
    await world.append(Ticked(tallies=[tally]), "blue")
    await daemon.catch_up()
    world.poisoned.add(tally)
    await world.append(Poisoned(tallies=[tally]), "red")
    await world.append(Ticked(tallies=[tally]), "blue")
    await world.append(Ticked(tallies=[tally]), "red")
    await daemon.catch_up()
    assert [(row.tenant_id, row.identity) for row in await world.parked()] == [("red", tally)]
    assert (await world.sequences(tally, "red"), await world.sequences(tally, "blue")) == ([1], [2, 6])
    world.poisoned.clear()
    assert (await daemon.replay_parked_identity(Tally, tally, tenant="blue")).outcome is ParkedOutcome.NOT_PARKED
    assert (await daemon.replay_parked_identity(Tally, tally, tenant="red")).outcome is ParkedOutcome.REPLAYED
    assert (await world.sequences(tally, "red"), await world.sequences(tally, "blue")) == ([1, 5, 7], [2, 6])


async def test_cleaning(new_world: NewWorld) -> None:
    world, tally = await new_world(ByFullIndex()), uuid4()
    await world.tick(tally)
    await world.store.projection_daemon().catch_up()
    world.execute("update mt_event_range_marks set mark = 7")
    await world.store.clean.delete_all_event_data()
    assert world.mark is None
    assert world.execute("select * from mt_slice_index_tally_v1") == []


async def test_inline_projections_have_no_index(new_world: NewWorld) -> None:
    world, tally = await new_world(ByIndex(), ProjectionLifecycle.INLINE, inline_side_effects=False), uuid4()
    await world.tick(tally)
    daemon = world.store.projection_daemon()
    with pytest.raises(ConfigurationError, match="is not written yet"):
        await daemon.rebuild_identity(Tally, tally, tenant=DEFAULT_TENANT)
    await daemon.rebuild(Tally)
    assert await world.sequences(tally) == [1]
