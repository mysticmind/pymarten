"""Ports ``RebuildByIdentityCompliance`` and ``RebuildByIdentityFromTagCompliance``."""

from collections.abc import Sequence
from dataclasses import replace
from typing import Annotated, Any, cast
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    EventSlice,
    EventTag,
    MultiStreamProjection,
    NewEvent,
    ParkedOutcome,
    ProjectionLifecycle,
    RebuildIncompleteError,
    RebuildReplacedError,
    RebuildState,
    RebuildStrategy,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagStorage,
    TenancyStyle,
    applies,
    fields,
    projects,
)
from pymarten.events.identity_rebuild import RebuildQueue
from pymarten.events.projections import AggregateSource
from pymarten.events.tags import Tag
from tests.compliance.test_daemon import QUICK, SOON, Database, database  # noqa: F401
from tests.database import MartenDatabases

ASYNC, BY_IDENTITY = ProjectionLifecycle.ASYNC, RebuildStrategy.BY_IDENTITY
CREATING = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
CHANGING = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
STOPPING = replace(QUICK, park_failures=False)
POISONED: set[object] = set()
TOLD: list[int] = []


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"RebuildByIdentityCompliance.{name}" for name in names))


def by_tag(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"RebuildByIdentityFromTagCompliance.{name}" for name in names))


@pytest.fixture(autouse=True)
def nothing_poisoned() -> None:
    POISONED.clear()
    TOLD.clear()


class Ticked(BaseModel):
    pass


class Ended(BaseModel):
    pass


class Unrelated(BaseModel):
    pass


class Tower(BaseModel):
    id: UUID
    ticks: list[int] = []


class Towers(SingleStreamProjection[Tower]):
    rebuild_strategy = BY_IDENTITY
    rebuild_page_size = 3

    @applies
    def on_ticked(self, event: Event[Ticked], tower: Tower) -> None:
        if tower.id in POISONED:
            raise ValueError("poisoned")
        tower.ticks.append(event.sequence)

    def should_delete(self, _: Ended) -> bool:
        return True

    async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Tower], /) -> None:
        TOLD.extend(event.sequence for event in changes.events)


async def append(
    store: DocumentStore, *streams: UUID | str, event: type[BaseModel] = Ticked, tenant: str | None = None
) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        for stream in streams:
            session.events.append(stream, event())
        await session.save_changes()


async def ticks(store: DocumentStore, *, tenant: str | None = None) -> dict[UUID, list[int]]:
    async with store.query_session(tenant=tenant) as session:
        return {tower.id: tower.ticks for tower in await session.query(Tower).to_list()}


def open_store(database: Database, options: StoreOptions = CREATING) -> DocumentStore:  # noqa: F811
    store = DocumentStore(database.conninfo, options)
    store.projections.add(Towers(), ASYNC)
    return store


QUEUE = "select stream_id from mt_rebuild_queue order by tenant_id, ordinal"
PROGRESS = "select last_seq_id from mt_event_progression where name = 'Tower:All'"


@ports(
    "every_document_is_rebuilt_and_the_shard_carries_on_from_the_ceiling",
    "several_projections_over_one_stream_each_find_it",
    "an_identity_that_ends_deleted_has_no_document",
    "events_after_the_ceiling_are_left_to_the_shard",
)
async def test_every_document_is_built_once(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        store.projections.snapshot(Other, SnapshotLifecycle.ASYNC, rebuild_strategy=BY_IDENTITY)
        streams = [uuid4() for _ in range(10)]
        for _ in range(2):
            await append(store, *streams)
        await append(store, streams[0], event=Ended)
        await append(store, uuid4(), event=Unrelated)
        async with store.projection_daemon(QUICK) as daemon:
            await store.wait_for_non_stale_projection_data(SOON)
            before = await ticks(store)
            async with store.lightweight_session() as session:
                session.store(*(Tower(id=stream, ticks=[-1]) for stream in [*streams[:4], uuid4()]))
                await session.save_changes()
            await daemon.rebuild(Towers)
            await daemon.rebuild(Other)
            assert await ticks(store) == before
            assert len(before) == 9
            [plan] = await daemon.rebuild_plans(Towers)
            assert (plan.state, plan.ceiling, plan.total, plan.completed, plan.failed) == (
                RebuildState.COMPLETED,
                22,
                10,
                10,
                0,
            )
            assert database.fetch(PROGRESS) == [22]
            await append(store, *streams[1:])
            await store.wait_for_non_stale_projection_data(SOON)
            assert {len(found) for found in (await ticks(store)).values()} == {3}
        async with store.query_session() as session:
            assert await session.query(Other).count() == 10


class Other(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_ticked(self, _: Ticked) -> None:
        self.count += 1


@ports(
    "the_most_recently_changed_identity_comes_first",
    "a_failing_identity_stops_the_rebuild_and_keeps_the_queue",
    "resuming_does_the_rest_and_nothing_twice",
    "the_shard_does_not_start_over_an_unfinished_rebuild",
)
async def test_a_failure_and_the_rest(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [uuid4() for _ in range(8)]
        for stream in streams:
            await append(store, stream, stream)
        POISONED.add(streams[2])  # It is on the second page, because the newest come first.
        daemon = store.projection_daemon(STOPPING)
        with pytest.raises(ValueError, match="poisoned"):
            await daemon.rebuild(Towers)
        assert {*await ticks(store)} == {*streams[5:]}
        assert database.fetch(QUEUE) == [str(stream) for stream in reversed(streams[:5])]
        assert database.fetch("select last_error from mt_rebuild_queue where attempts = 1") == ["ValueError: poisoned"]
        assert (await daemon.rebuild_plans(Towers))[0].state is RebuildState.REBUILDING
        with pytest.raises(RebuildIncompleteError):
            await daemon.catch_up(SOON)
        POISONED.clear()
        await append(store, streams[7])  # after the ceiling
        await daemon.resume_rebuild(Towers)
        assert {len(found) for found in (await ticks(store)).values()} == {2}
        assert database.fetch(QUEUE) == []
        await daemon.catch_up(SOON)
        found = await ticks(store)
        assert [len(found[stream]) for stream in streams] == [2] * 7 + [3]


@ports("a_plain_rebuild_starts_over", "a_page_of_a_replaced_plan_does_not_commit")
async def test_starting_over(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [uuid4() for _ in range(5)]
        await append(store, *streams)
        POISONED.add(streams[0])
        daemon = store.projection_daemon(STOPPING)
        with pytest.raises(ValueError, match="poisoned"):
            await daemon.rebuild(Towers)
        [old] = await daemon.rebuild_plans(Towers)
        POISONED.clear()
        await append(store, *streams)
        await daemon.rebuild(Towers)
        [new] = await daemon.rebuild_plans(Towers)
        assert (new.ceiling, new.completed) == (10, 5)
        assert new.started_at > old.started_at
        from pymarten.events.identity_rebuild import RebuildQueue

        source: Any = store.projections.find(Towers)
        context = daemon._context
        async with context.connect() as connection:
            with pytest.raises(RebuildReplacedError):
                await RebuildQueue(context, source, None).next_page(connection, old.started_at, 3)
        assert {len(found) for found in (await ticks(store)).values()} == {2}


@ports(
    "abandoning_removes_what_was_rebuilt_and_the_shard_stays_stopped_until_a_rebuild",
    "an_abandoned_rebuild_leaves_no_queue_rows",
    "nothing_to_resume_is_an_error_and_nothing_to_abandon_is_not",
)
async def test_giving_up(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [uuid4() for _ in range(5)]
        await append(store, *streams)
        daemon = store.projection_daemon(STOPPING)
        with pytest.raises(ConfigurationError, match="could go on"):
            await daemon.resume_rebuild(Towers)
        await daemon.abandon_rebuild(Towers)
        POISONED.add(streams[0])
        with pytest.raises(ValueError, match="poisoned"):
            await daemon.rebuild(Towers)
        await daemon.abandon_rebuild(Towers)
        assert await ticks(store) == {}
        assert database.fetch(QUEUE) == []
        assert (await daemon.rebuild_plans(Towers))[0].state is RebuildState.ABANDONED
        with pytest.raises(ConfigurationError, match="could go on"):
            await daemon.resume_rebuild(Towers)
        with pytest.raises(RebuildIncompleteError):
            await daemon.catch_up(SOON)
        POISONED.clear()
        await daemon.rebuild(Towers)
        assert {*await ticks(store)} == {*streams}


@ports(
    "a_failing_identity_is_parked_when_the_projection_parks",
    "an_identity_parked_by_a_rebuild_that_keeps_its_documents_is_replayed_from_nothing",
)
async def test_parking(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [uuid4() for _ in range(7)]
        await append(store, *streams)
        await append(store, *streams)
        POISONED.add(streams[3])
        daemon = store.projection_daemon(QUICK)
        await daemon.rebuild(Towers)
        [plan] = await daemon.rebuild_plans(Towers)
        assert (plan.state, plan.completed, plan.failed) == (RebuildState.COMPLETED, 6, 1)
        assert {*await ticks(store)} == {*streams} - {streams[3]}
        await append(store, *streams)
        await daemon.catch_up(SOON)
        POISONED.clear()
        assert (await daemon.replay_parked_identity(Towers, streams[3])).outcome is ParkedOutcome.REPLAYED
        assert {len(found) for found in (await ticks(store)).values()} == {3}


@ports(
    "an_archived_stream_is_not_queued",
    "a_projection_with_nothing_to_rebuild_goes_straight_to_the_ceiling",
)
async def test_nothing_to_build(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        await append(store, stream := uuid4())
        await append(store, uuid4(), event=Unrelated)
        async with store.lightweight_session() as session:
            session.events.archive_stream(stream)
            await session.save_changes()
        daemon = store.projection_daemon(QUICK)
        await daemon.rebuild(Towers)
        [plan] = await daemon.rebuild_plans(Towers)
        assert (plan.state, plan.total) == (RebuildState.COMPLETED, 0)
        assert database.fetch(PROGRESS) == [plan.ceiling]
        assert await ticks(store) == {}


@ports(
    "every_tenant_has_its_own_plan_under_conjoined_tenancy",
    "a_tenants_plan_queues_and_finishes_only_its_own_identities",
    "a_rebuild_interrupted_in_one_tenant_keeps_every_tenant_waiting_and_resumes",
    "abandoning_empties_the_queue_of_every_tenants_plan",
)
async def test_tenants(marten_databases: MartenDatabases) -> None:
    options = replace(CREATING, tenancy=TenancyStyle.CONJOINED)
    own = Database(marten_databases.new(options))
    async with open_store(own, options) as store:
        shared = uuid4()  # one stream id in both tenants
        for tenant in ("alice", "bob"):
            await append(store, shared, *(uuid4() for _ in range(4)), tenant=tenant)
        POISONED.add(shared)
        daemon = store.projection_daemon(STOPPING)
        with pytest.raises(ValueError, match="poisoned"):
            await daemon.rebuild(Towers)
        assert [plan.tenant_id for plan in await daemon.rebuild_plans(Towers)] == ["alice", "bob"]
        POISONED.clear()
        await daemon.resume_rebuild(Towers)
        assert [(p.total, p.completed) for p in await daemon.rebuild_plans(Towers)] == [(5, 5), (5, 5)]
        first, second = await ticks(store, tenant="alice"), await ticks(store, tenant="bob")
        assert (len(first), len(second)) == (5, 5)
        assert first[shared] != second[shared]


@ports("each_tenant_has_its_own_plan_under_tenant_partitioned_events")
async def test_tenants_with_partitions(database: Database) -> None:  # noqa: F811
    options = replace(CREATING, tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=True)
    options = replace(options, schema="parts")
    async with open_store(database, options) as store:
        await store.storage.add_tenants(["alice", "bob"])
        for tenant in ("alice", "bob"):
            await append(store, *(uuid4() for _ in range(4)), tenant=tenant)
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up(SOON)
        await daemon.rebuild(Towers, tenant="alice")
        assert [plan.tenant_id for plan in await daemon.rebuild_plans(Towers)] == ["alice"]
        await daemon.rebuild(Towers)
        assert [(p.tenant_id, p.completed) for p in await daemon.rebuild_plans(Towers)] == [("alice", 4), ("bob", 4)]
        assert [len(await ticks(store, tenant=each)) for each in ("alice", "bob")] == [4, 4]


class Named(BaseModel):
    id: str
    count: int = 0

    @applies
    def on_ticked(self, _: Ticked) -> None:
        self.count += 1


@ports("string_keyed_streams_are_rebuilt", "a_ticket_of_a_string_keyed_stream_is_its_key")
async def test_streams_with_names(marten_databases: MartenDatabases) -> None:
    options = replace(CREATING, stream_identity=StreamIdentity.STRING)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.snapshot(Named, SnapshotLifecycle.ASYNC, rebuild_strategy=BY_IDENTITY)
        names = [f"order/{number} 東京" for number in range(130)]  # more than one page
        await append(store, *names)
        await store.projection_daemon(QUICK).rebuild(Named)
        async with store.query_session() as session:
            assert {each.id: each.count for each in await session.query(Named).to_list()} == dict.fromkeys(names, 1)


class Room(RootModel[str], frozen=True):
    pass


class Annex(RootModel[str], frozen=True):
    pass


class Booked(BaseModel):
    room: Annotated[Room, EventTag()]
    guest: str


class RoomLog(BaseModel):
    id: str
    guests: list[str] = []


class RoomLogs(MultiStreamProjection[RoomLog]):
    rebuild_strategy = BY_IDENTITY
    rebuild_page_size = 2

    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(Room)
        self.identity_from_tag(Annex)

    @applies
    def on_booked(self, event: Booked, log: RoomLog) -> None:
        if log.id in POISONED:
            raise ValueError("poisoned")
        log.guests.append(event.guest)

    async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[RoomLog], /) -> None:
        TOLD.extend(event.sequence for event in changes.events)


@by_tag(
    "every_tag_value_is_rebuilt_from_the_events_that_carry_it",
    "an_event_with_several_values_goes_to_each_of_them",
    "one_value_in_two_tenants_is_two_identities",
    "the_values_of_several_tag_types_are_one_set_of_identities",
)
@pytest.mark.parametrize("storage", list(TagStorage))
@pytest.mark.parametrize("tenancy", list(TenancyStyle))
async def test_tags(database: Database, storage: TagStorage, tenancy: TenancyStyle) -> None:  # noqa: F811
    options = replace(CREATING, tag_storage=storage, tenancy=tenancy, schema=f"tags_{storage.name.lower()}")
    conjoined = tenancy is TenancyStyle.CONJOINED
    async with DocumentStore(database.conninfo, options) as store:
        store.events.register_tag(Room, "room")
        store.events.register_tag(Annex, "annex")
        store.projections.add(RoomLogs(), ASYNC)
        for tenant in ("alice", "bob") if conjoined else (None,):
            async with store.lightweight_session(tenant=tenant) as session:
                for number in range(7):
                    booked = Booked(room=Room(f"r{number}"), guest=str(number))
                    tags: list[Tag] = [Room(f"r{number}"), Annex(f"r{(number + 1) % 7}")]  # so that it is on two pages
                    if storage is TagStorage.TABLES:
                        tags.append(Room(f"r{(number + 2) % 7}"))
                    event = NewEvent(booked, tags=tags)
                    session.events.append(uuid4(), event)
                await session.save_changes()
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up(SOON)

        async def logs() -> list[Sequence[RoomLog]]:
            found: list[Sequence[RoomLog]] = []
            for tenant in ("alice", "bob") if conjoined else (None,):
                async with store.query_session(tenant=tenant) as session:
                    found.append(await session.query(RoomLog).order_by(fields(RoomLog).id).to_list())
            return found

        before = await logs()
        assert [len(log.guests) for each in before for log in each] == [3 if storage is TagStorage.TABLES else 2] * (
            14 if conjoined else 7
        )
        await daemon.rebuild(RoomLogs)
        assert await logs() == before
        assert {plan.completed for plan in await daemon.rebuild_plans(RoomLogs)} == {7}


class Journal(EventProjection):
    rebuild_strategy = BY_IDENTITY

    @projects
    def ticked(self, event: Event[Ticked]) -> Other:
        return Other(id=event.id)


@ports("a_projection_whose_identities_cannot_be_listed_is_rebuilt_by_sequence")
@pytest.mark.compliance("ShardCountCompliance.a_rebuild_by_identity_falls_back_to_by_sequence_and_says_why")
async def test_falling_back(database: Database, caplog: pytest.LogCaptureFixture) -> None:  # noqa: F811
    towers = Towers()
    towers.shard_count = 2
    async with DocumentStore(database.conninfo, CREATING) as store:
        store.projections.add(towers, ASYNC)
        await append(store, *(uuid4() for _ in range(5)))
        daemon = store.projection_daemon(QUICK)
        await daemon.rebuild(Towers)
        assert len(await ticks(store)) == 5
        assert "by sequence and not by identity, because it has a shard_count" in caplog.text
        assert database.fetch("select count(*) from mt_rebuild_plan") == [0]
        with pytest.raises(ConfigurationError, match="cannot be rebuilt by identity"):
            await daemon.resume_rebuild(Towers)


@ports("no_side_effects_until_the_shard_runs_again")
async def test_no_side_effects(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        await append(store, stream := uuid4(), stream)
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up(SOON)
        assert TOLD == [1, 2]
        await daemon.rebuild(Towers)
        assert TOLD == [1, 2]
        await append(store, stream)
        await daemon.catch_up(SOON)
        assert TOLD == [1, 2, 3]


@ports("an_interrupted_rebuild_of_string_keyed_streams_resumes")
async def test_going_on_with_names(marten_databases: MartenDatabases) -> None:
    options = replace(CREATING, stream_identity=StreamIdentity.STRING)

    class NamedTowers(SingleStreamProjection[Named]):
        rebuild_strategy = BY_IDENTITY
        rebuild_page_size = 2

        @applies
        def on_ticked(self, event: Event[Ticked], named: Named) -> None:
            if event.stream_id in POISONED:
                raise ValueError("poisoned")
            named.count += 1

    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.add(NamedTowers(), ASYNC)
        names = ["it's", "a/b", "東京", "x y", '"']
        for name in names:
            await append(store, name)
        POISONED.add("a/b")
        daemon = store.projection_daemon(STOPPING)
        with pytest.raises(ValueError, match="poisoned"):
            await daemon.rebuild(NamedTowers)
        POISONED.clear()
        assert (await daemon.rebuild_plans(NamedTowers))[0].completed == 2
        await daemon.resume_rebuild(NamedTowers)
        async with store.query_session() as session:
            assert {each.id: each.count for each in await session.query(Named).to_list()} == dict.fromkeys(names, 1)


@ports(
    "preparing_again_returns_the_stored_plan",
    "a_page_begins_after_the_ticket_it_is_asked_for",
    "a_page_somebody_else_finished_does_not_commit",
    "beginning_to_abandon_empties_the_queue_of_that_shard_and_of_no_other",
)
async def test_the_list(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        store.projections.snapshot(Other, SnapshotLifecycle.ASYNC, rebuild_strategy=BY_IDENTITY)
        streams = [uuid4() for _ in range(5)]
        for stream in streams:
            await append(store, stream, stream)
        context = store.projection_daemon()._context
        towers, others = (
            RebuildQueue(context, cast("AggregateSource[Any]", store.projections.find(each)), None)
            for each in (Towers, Other)
        )
        async with context.connect() as connection:
            for queue in (towers, others):
                await queue.fill(connection, 10)
            await connection.commit()
            [plan] = await towers.plans(connection)
            first = await towers.next_page(connection, plan.started_at, 2)
            assert first is not None
            assert first.identities == [str(stream) for stream in (streams[4], streams[3])]
            assert await towers.next_page(connection, plan.started_at, 2) == first  # Asking changes nothing.
            await append(store, streams[4])  # after the ceiling
            assert [event.sequence for event in await towers.load(connection, first)] == [7, 8, 9, 10]
            await towers.complete(connection, first, 0)
            await connection.commit()
            second = await towers.next_page(connection, plan.started_at, 2)
            assert second is not None
            assert second.identities == [str(stream) for stream in (streams[2], streams[1])]
            with pytest.raises(RebuildReplacedError):
                await towers.complete(connection, first, 0)
            await connection.rollback()
            await towers.abandon(connection)
            assert (await towers.plans(connection))[0].state is RebuildState.ABANDONED
            [other] = await others.plans(connection)
            assert (other.state, other.total) == (RebuildState.REBUILDING, 5)
            left = await others.next_page(connection, other.started_at, 10)
            assert left is not None
            assert len(left.identities) == 5


def open_rooms(database: Database) -> DocumentStore:  # noqa: F811
    store = DocumentStore(database.conninfo, CHANGING)
    store.events.register_tag(Room, "room")
    store.events.register_tag(Annex, "annex")
    store.projections.add(RoomLogs(), ASYNC)
    return store


async def book(store: DocumentStore, *rooms: str) -> list[UUID]:
    streams = []
    async with store.lightweight_session() as session:
        for room in rooms:
            session.events.append(stream := uuid4(), Booked(room=Room(room), guest="Bob"))
            streams.append(stream)
        await session.save_changes()
    return streams


async def counts(store: DocumentStore) -> dict[str, int]:
    async with store.query_session() as session:
        return {log.id: len(log.guests) for log in await session.query(RoomLog).to_list()}


@by_tag(
    "the_store_says_that_it_can",
    "the_most_recently_changed_tag_value_comes_first",
    "the_source_queues_tag_values_and_loads_their_events_with_the_tags",
    "an_interrupted_rebuild_resumes_and_leaves_what_came_after_the_ceiling_to_the_shard",
    "no_side_effects_until_the_shard_runs_again",
)
async def test_going_on_with_tags(database: Database) -> None:  # noqa: F811
    async with open_rooms(database) as store:
        await book(store, "a", "b", "c", "d", "e", "a")
        POISONED.add("c")
        daemon = store.projection_daemon(STOPPING)
        with pytest.raises(ValueError, match="poisoned"):
            await daemon.rebuild(RoomLogs)
        assert await counts(store) == {"a": 2, "e": 1}
        assert database.fetch(QUEUE) == ["d", "c", "b"]
        POISONED.clear()
        await book(store, "a", "b")
        await daemon.resume_rebuild(RoomLogs)
        assert await counts(store) == {"a": 2, "b": 1, "c": 1, "d": 1, "e": 1}
        assert TOLD == []
        await daemon.catch_up(SOON)
        assert await counts(store) == {"a": 3, "b": 2, "c": 1, "d": 1, "e": 1}
        assert sorted(TOLD) == [7, 8]


@by_tag("a_failing_tag_value_is_parked_when_the_projection_parks", "archived_events_are_left_out")
async def test_parking_and_archiving_with_tags(database: Database) -> None:  # noqa: F811
    async with open_rooms(database) as store:
        *_, first, second = await book(store, "a", "b", "c", "d", "b", "gone", "a")
        async with store.lightweight_session() as session:
            for stream in (first, second):
                session.events.archive_stream(stream)
            await session.save_changes()
        POISONED.add("b")
        daemon = store.projection_daemon(QUICK)
        await daemon.rebuild(RoomLogs)
        [plan] = await daemon.rebuild_plans(RoomLogs)
        assert (plan.state, plan.completed, plan.failed) == (RebuildState.COMPLETED, 3, 1)
        assert await counts(store) == {"a": 1, "c": 1, "d": 1}
        POISONED.clear()
        await daemon.catch_up(SOON)
        assert (await daemon.replay_parked_identity(RoomLogs, "b")).outcome is ParkedOutcome.REPLAYED
        assert await counts(store) == {"a": 1, "b": 2, "c": 1, "d": 1}


@by_tag("a_projection_grouped_by_tag_and_by_stream_is_rebuilt_by_sequence")
async def test_tags_and_streams(marten_databases: MartenDatabases, caplog: pytest.LogCaptureFixture) -> None:
    options = replace(CHANGING, stream_identity=StreamIdentity.STRING)
    both = RoomLogs()
    both.identity_from_stream(Booked)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.events.register_tag(Room, "room")
        store.events.register_tag(Annex, "annex")
        store.projections.add(both, ASYNC)
        async with store.lightweight_session() as session:
            session.events.append("s", Booked(room=Room("a"), guest="Bob"))
            await session.save_changes()
        await store.projection_daemon(QUICK).rebuild(RoomLogs)
        assert "because it groups by streams and by tags" in caplog.text
        assert await counts(store) == {"a": 1, "s": 1}
