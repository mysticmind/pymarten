"""Failed saves, gaps, changed settings and what blocks compaction, as reports about .NET Marten have shown them."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    DocumentSession,
    DocumentStore,
    Event,
    EventSlice,
    JsonOptions,
    MessageBatch,
    MessageMetadata,
    MessageOutbox,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    Subscription,
    SubscriptionSession,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
    fields,
)
from pymarten.errors import (
    CompactingTooEarlyError,
    ProjectionsBehindError,
    StreamAlreadyExistsError,
    StreamId,
)
from pymarten.events.subscriptions import EventRange, SubscriptionController
from pymarten.options import Casing
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests"
COMPACTING = f"{EVENTS}.stream_compacting_and_async_shards"
STAGGERED = f"{EVENTS}.dcb_staggered_concurrent_append_tests"
OUTBOX = f"{EVENTS}.Bug_4441_force_catch_up_with_outbox"
GAPS = f"{EVENTS}.Bug_4749_query_for_non_stale_data_sequence_gap"
BOUNDARY = f"{EVENTS}.Bug_5264_boundary_aggregate_leaves_no_document_mapping"
IMPORTS = f"{EVENTS}.appending_events_regressions"
LIVE = f"{EVENTS}.fetch_latest_live_aggregate"
QUICK = timedelta(milliseconds=300)


class Added(BaseModel):
    number: int


class Tally(BaseModel):
    id: UUID
    numbers: list[int] = []

    @applies
    def added(self, event: Added) -> None:
        self.numbers.append(event.number)


class Joined(BaseModel):
    team: UUID


class Disbanded(BaseModel):
    team: UUID


class Roster(BaseModel):
    id: UUID
    members: int = 0


class TeamClosed(BaseModel):
    team: UUID


class Rosters(MultiStreamProjection[Roster]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Joined, lambda event: event.team)
        self.identity(Disbanded, lambda event: event.team)

    @applies
    def joined(self, _: Joined, roster: Roster) -> None:
        roster.members += 1

    def should_delete(self, _: Disbanded) -> bool:
        return True

    @override
    async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[Roster], /) -> None:
        if changes.snapshot is None and isinstance(changes.id, UUID):
            changes.publish_message(TeamClosed(team=changes.id))


class Messages(MessageOutbox, MessageBatch):
    """Keeps what is published, and what happens to it."""

    def __init__(self) -> None:
        self.published: list[object] = []
        self.steps: list[str] = []

    @override
    async def create_batch(self, session: DocumentSession) -> MessageBatch:
        self.steps.append("create")
        return self

    @override
    async def publish(self, message: object, metadata: MessageMetadata) -> None:
        self.published.append(message)

    @override
    async def before_commit(self, session: DocumentSession) -> None:
        self.steps.append("before")

    @override
    async def after_commit(self, session: DocumentSession) -> None:
        self.steps.append("after")


class Counting(Subscription):
    def __init__(self) -> None:
        self.seen: list[int] = []

    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> None:
        self.seen += [event.sequence for event in page.events]


type OpenStore = Callable[..., Any]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    schema = f"safe_{uuid4().hex}"
    async with AsyncExitStack[Any]() as stack:

        async def create(**settings: object) -> DocumentStore:
            given = {"schema": schema, "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
            return await stack.enter_async_context(DocumentStore(conninfo, StoreOptions(**given)))  # type: ignore[arg-type]

        yield create


async def append(
    store: DocumentStore, stream_id: StreamId, *events: BaseModel | NewEvent[Any], tenant: str | None = None
) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


def execute(store: DocumentStore, conninfo: str, query: str) -> list[tuple[Any, ...]]:
    with psycopg.connect(conninfo, autocommit=True) as connection:
        cursor = connection.execute(query.replace("{schema}", store.options.schema).encode())
        return cursor.fetchall() if cursor.description else []


@pytest.mark.baseline(
    f"{COMPACTING}.compaction_is_refused_while_an_async_projection_and_a_subscription_have_not_processed_the_events",
    f"{COMPACTING}.compaction_is_refused_while_only_a_subscription_is_behind",
)
@pytest.mark.parametrize("projected", [True, False])
async def test_compacting_what_a_subscription_has_not_seen(open_store: OpenStore, *, projected: bool) -> None:
    store: DocumentStore = await open_store()
    if projected:
        store.projections.add(Rosters(), ProjectionLifecycle.ASYNC)
    store.projections.subscribe(counting := Counting())
    await append(store, stream_id := uuid4(), Added(number=1), Added(number=2), Joined(team=uuid4()))
    async with store.lightweight_session() as session:
        with pytest.raises(CompactingTooEarlyError, match="Counting") as error:
            await session.events.compact_stream(Tally, stream_id)
        assert len(error.value.behind) == 1 + projected
        assert len(await session.events.fetch_stream(stream_id)) == 3
    await store.projection_daemon().catch_up()
    assert counting.seen == [1, 2, 3]
    async with store.lightweight_session() as session:
        assert await session.events.compact_stream(Tally, stream_id)
        await session.save_changes()
        assert len(await session.events.fetch_stream(stream_id)) == 1


@pytest.mark.baseline(
    f"{GAPS}.return_stale_data_overload_returns_latest_available_instead_of_throwing",
)
async def test_a_gap_after_the_last_event_is_not_waited_for(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store()
    store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
    for number in range(4):
        await append(store, uuid4(), Added(number=number))
    await store.projection_daemon().catch_up()
    execute(store, conninfo, "select setval('{schema}.mt_events_sequence', 9)")
    async with store.query_session() as session:
        # .NET compares with the sequence, so there this ends in a timeout.
        assert len(await session.query_for_non_stale_data(Tally, QUICK).to_list()) == 4
        await append(store, uuid4(), Added(number=5))
        with pytest.raises(ProjectionsBehindError):
            await session.query_for_non_stale_data(Tally, QUICK).to_list()
        assert len(await session.query_for_non_stale_data(Tally, QUICK, or_stale=True).to_list()) == 4


class Note(BaseModel):
    id: UUID
    text: str = ""


@pytest.mark.baseline(
    f"{EVENTS}.Bug_5688_cancelled_save_leaves_transaction_open"
    ".failed_save_on_a_caller_owned_transaction_does_not_wait_on_itself"
)
async def test_a_failed_save_does_not_wait_for_its_caller(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store()
    store.documents.register(Note, concurrency=Concurrency.OPTIMISTIC)
    await append(store, stream_id := uuid4(), Added(number=1))
    note = Note(id=uuid4())
    async with store.lightweight_session() as session:
        session.store(note)
        await session.save_changes()
    async with await psycopg.AsyncConnection.connect(conninfo) as connection, connection.transaction():
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            session.events.append(stream_id, Added(number=2))
            session.update_expected_version(note, uuid4())
            with pytest.raises(ConcurrencyError):
                await asyncio.wait_for(session.save_changes(), 15)
        raise psycopg.Rollback
    async with store.query_session() as query:
        assert len(await query.events.fetch_stream(stream_id)) == 1


@pytest.mark.baseline(
    f"{EVENTS}.Bug_4268_projection_async_to_inline_migration"
    ".switching_projection_from_async_to_inline_does_not_break_migration"
)
async def test_an_async_snapshot_becomes_inline(open_store: OpenStore) -> None:
    settings = {"tenancy": TenancyStyle.CONJOINED, "message_outbox": Messages()}
    before: DocumentStore = await open_store(**settings)
    before.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
    before.documents.register(Tally, tenancy=TenancyStyle.CONJOINED)
    await before.storage.apply_all_configured_changes_to_database()
    await append(before, first := uuid4(), Added(number=1), tenant="a")
    await before.projection_daemon().catch_up()

    after: DocumentStore = await open_store(**settings, inline_side_effects=True)
    after.projections.snapshot(Tally, SnapshotLifecycle.INLINE)
    after.documents.register(Tally, tenancy=TenancyStyle.CONJOINED)
    await after.storage.apply_all_configured_changes_to_database()
    await after.storage.assert_database_matches_configuration()
    await append(after, second := uuid4(), Added(number=2), tenant="a")
    await append(after, first, Added(number=3), tenant="a")
    async with after.query_session(tenant="a") as query:
        found = {each.id: each.numbers for each in await query.query(Tally).to_list()}
    assert found == {first: [1, 3], second: [2]}


@pytest.mark.baseline(
    f"{EVENTS}.Bug_4246_integer_out_of_range_in_quick_append_function"
    ".quick_append_should_handle_sequence_ids_above_int_max_value"
)
async def test_large_sequence_numbers(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store()
    store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
    await append(store, stream_id := uuid4(), Added(number=1))
    execute(store, conninfo, "alter sequence {schema}.mt_events_sequence restart with 2200000000")
    await append(store, stream_id, Added(number=2))
    async with store.query_session() as query:
        assert [each.sequence for each in await query.events.fetch_stream(stream_id)] == [1, 2_200_000_000]


@pytest.mark.baseline(
    f"{EVENTS}.raise_side_effects_with_slice_id.recovers_the_slice_identity_when_the_snapshot_was_deleted",
    f"{OUTBOX}.force_catch_up_invokes_message_batch_lifecycle_with_custom_outbox",
    f"{OUTBOX}.force_catch_up_returns_for_async_daemon_without_side_effects",
)
async def test_messages_about_a_deleted_document(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(message_outbox=(outbox := Messages()))
    store.projections.add(Rosters(), ProjectionLifecycle.ASYNC)
    team, daemon = uuid4(), store.projection_daemon()
    for _ in range(2):
        await append(store, uuid4(), Joined(team=team))
    await daemon.catch_up()
    async with store.query_session() as query:
        assert await query.load(Roster, team) == Roster(id=team, members=2)
    assert (outbox.published, outbox.steps) == ([], [])
    await append(store, uuid4(), Disbanded(team=team))
    await daemon.catch_up()
    async with store.query_session() as query:
        assert await query.load(Roster, team) is None
    assert (outbox.published, outbox.steps) == ([TeamClosed(team=team)], ["create", "before", "after"])


class Course(RootModel[UUID], frozen=True):
    pass


class Seats(BaseModel):
    """What a decision is based on. It is never stored."""

    taken: int = 0

    @applies
    def added(self, _: Added) -> None:
        self.taken += 1


@pytest.mark.baseline(
    f"{STAGGERED}.first_appends_to_a_shared_tag_serialize_to_one_winner",
    f"{STAGGERED}.appends_at_an_existing_version_serialize_to_one_winner",
    f"{EVENTS}.Bug_4591_truly_concurrent_dcb_tag_appends_both_commit"
    ".truly_concurrent_appends_sharing_a_tag_serialize_to_one_winner",
)
@pytest.mark.parametrize("storage", TagStorage)
@pytest.mark.parametrize("existing", [0, 1])
@pytest.mark.parametrize("conjoined", [False, True])
async def test_only_one_of_many_wins(
    open_store: OpenStore, storage: TagStorage, existing: int, *, conjoined: bool
) -> None:
    store: DocumentStore = await open_store(
        tag_storage=storage, tenancy=TenancyStyle.CONJOINED if conjoined else TenancyStyle.SINGLE
    )
    store.events.register_tag(Course)
    store.events.register(Added)
    tenant = "acme" if conjoined else None
    await store.storage.apply_all_configured_changes_to_database()

    async def enroll(course: Course, delay: float, everyone: asyncio.Barrier) -> bool:
        async with store.lightweight_session(tenant=tenant) as session:
            await session.events.fetch_for_writing_by_tags(Seats, TagQuery(course))
            await everyone.wait()
            await asyncio.sleep(delay)
            session.events.append(uuid4(), NewEvent(Added(number=1), tags=[course]))
            try:
                await session.save_changes()
            except TagConcurrencyError:
                return False
            return True

    for step in (0, 0.0005, 0.002, 0.005):
        course = Course(uuid4())
        for _ in range(existing):
            await append(store, uuid4(), NewEvent(Added(number=0), tags=[course]), tenant=tenant)
        everyone = asyncio.Barrier(5)
        won = await asyncio.gather(*(enroll(course, step * each, everyone) for each in range(5)))
        assert won.count(True) == 1
        async with store.query_session(tenant=tenant) as query:
            assert len(await query.events.query_by_tags(TagQuery(course))) == existing + 1


@pytest.mark.baseline(
    f"{BOUNDARY}.full_schema_operations_still_work_after_a_boundary_aggregate_fetch",
    f"{BOUNDARY}.no_document_table_is_generated_for_the_boundary_aggregate",
    f"{BOUNDARY}.repeated_fetches_do_not_break_a_later_reset",
)
async def test_boundaries_have_no_table(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store()
    store.events.register_tag(Course)
    for _ in range(3):
        course = Course(uuid4())
        await append(store, uuid4(), NewEvent(Added(number=1), tags=[course]))
        async with store.lightweight_session() as session:
            assert (await session.events.fetch_for_writing_by_tags(Seats, TagQuery(course))).aggregate == Seats(taken=1)
        await store.reset_all_data()
    await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()
    tables = execute(store, conninfo, "select tablename from pg_tables where schemaname = '{schema}'")
    assert [name for (name,) in tables if "seats" in name] == []


@pytest.mark.baseline(
    f"{EVENTS}.Bug_6464_load_event_filters_by_tenant.load_by_id_only_reads_the_sessions_tenant",
)
async def test_an_event_of_another_tenant(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(tenancy=TenancyStyle.CONJOINED)
    ids = {tenant: uuid4() for tenant in ("red", "blue")}
    for tenant, event_id in ids.items():
        await append(store, uuid4(), NewEvent(Added(number=1), id=event_id), tenant=tenant)
    async with store.query_session(tenant="red") as red:
        found = await red.events.load(ids["red"])
        assert found is not None
        assert found.tenant_id == "red"
        assert await red.events.load(ids["blue"]) is None
        own, other = await red.batch(red.events.load(ids["red"]), red.events.load(ids["blue"]))
        assert (own is not None, other) == (True, None)


class Imported(BaseModel):
    id: str
    items: int = 0

    @applies
    def added(self, event: Added) -> None:
        self.items += event.number


@pytest.mark.baseline(
    f"{IMPORTS}.should_be_able_to_handle_multiple_event_streams_in_one_session_async",
    f"{IMPORTS}.should_be_able_to_handle_multiple_event_streams_in_one_session_sync",
)
async def test_many_streams_in_one_save(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(stream_identity=StreamIdentity.STRING)
    store.projections.snapshot(Imported, SnapshotLifecycle.INLINE)
    async with store.lightweight_session() as session:
        session.events.start_stream("original", Added(number=1))
        for number in range(3):
            session.events.start_stream(f"other{number}", Added(number=number))
        session.events.append("original", Added(number=10))
        await session.save_changes()
    async with store.query_session() as query:
        found = {each.id: each.items for each in await query.query(Imported).to_list()}
    assert found == {"original": 11, "other0": 0, "other1": 1, "other2": 2}


@pytest.mark.baseline(
    f"{EVENTS}.strict_stream_identity_for_appended_and_older_streams.a_stream_created_by_fetch_for_writing_is_recorded"
)
async def test_strict_ids_of_fetched_streams(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(strict_stream_ids=True, partition_archived_streams=True)
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        (await session.events.fetch_for_writing(Tally, stream_id)).append(Added(number=1))
        await session.save_changes()
        session.events.archive_stream(stream_id)
        await session.save_changes()
        session.events.start_stream(stream_id, Added(number=2))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()


@pytest.mark.baseline(
    f"{EVENTS}.empty_stream_identity_is_not_a_wildcard.compacting_an_empty_guid_stream_that_does_exist_is_refused_too",
    f"{EVENTS}.empty_stream_identity_is_not_a_wildcard.fetching_the_empty_guid_reads_only_that_stream",
)
async def test_a_stream_with_an_empty_id(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store()
    for _ in range(2):
        await append(store, uuid4(), Added(number=1), Added(number=2))
    empty = UUID(int=0)
    execute(store, conninfo, f"insert into {{schema}}.mt_streams (id, version) values ('{empty}', 1)")  # noqa: S608
    json = '{"Number": 7}'
    rows = f"select 99, gen_random_uuid(), '{empty}', 1, '{json}', 'added'"
    columns = "seq_id, id, stream_id, version, data, type"
    execute(store, conninfo, f"insert into {{schema}}.mt_events ({columns}) {rows}")
    async with store.lightweight_session() as session:
        with pytest.raises(ValueError, match="empty id"):
            await session.events.compact_stream(Tally, empty)
        assert [event.data for event in await session.events.fetch_stream(empty)] == [Added(number=7)]


@pytest.mark.baseline(
    f"{LIVE}.from_after_fetch_for_writing_guid_centric_brand_new_no_optimization",
    f"{LIVE}.from_after_fetch_for_writing_guid_centric_brand_new_no_optimization_in_batch",
    f"{LIVE}.from_after_fetch_for_writing_guid_centric_brand_existing_no_optimization",
    f"{EVENTS}.fetch_latest_async_aggregate.from_after_fetch_for_writing_guid_centric_brand_new_no_optimization",
    f"{EVENTS}.fetch_latest_async_aggregate"
    ".from_after_fetch_for_writing_guid_centric_brand_new_no_optimization_from_batch",
)
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.ASYNC])
async def test_the_latest_state_after_writing(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store: DocumentStore = await open_store()
    if lifecycle:
        store.projections.snapshot(Tally, lifecycle)
    stream_id, numbers = uuid4(), [1, 2, 3]
    async with store.lightweight_session() as session:
        (await session.events.fetch_for_writing(Tally, stream_id)).append(*(Added(number=each) for each in numbers))
        await session.save_changes()
        expected = Tally(id=stream_id, numbers=numbers)
        assert await session.events.fetch_latest(Tally, stream_id) == expected
        [batched] = await session.batch(session.events.fetch_latest(Tally, stream_id))
        assert batched == expected
    async with store.lightweight_session() as session:
        (await session.events.fetch_for_writing(Tally, stream_id)).append(Added(number=4))
        await session.save_changes()
    async with store.query_session() as query:
        assert await query.events.fetch_latest(Tally, stream_id) == Tally(id=stream_id, numbers=[*numbers, 4])


class PersonNamed(BaseModel):
    name: str


class PersonRegistered(BaseModel):
    full_name: str


@pytest.mark.baseline(f"{EVENTS}.overwriting_upcast_events.masking_an_upcast_event_reads_back_the_masked_value")
@pytest.mark.parametrize("casing", [Casing.DEFAULT, Casing.CAMEL])
async def test_masking_upcast_events(open_store: OpenStore, casing: Casing) -> None:
    before: DocumentStore = await open_store(json=JsonOptions(casing=casing))
    await append(before, stream_id := uuid4(), PersonNamed(name="Alice"))
    store: DocumentStore = await open_store(json=JsonOptions(casing=casing))
    store.events.upcast(PersonNamed, PersonRegistered, lambda old: PersonRegistered(full_name=old.name))
    store.events.add_masking_rule(PersonRegistered, lambda _: PersonRegistered(full_name="****"))
    async with store.query_session() as query:
        everything = query.events.query_all_raw_events()
        [event] = await everything.to_list()
        assert event.data == PersonRegistered(full_name="Alice")
    assert await store.apply_event_data_masking(fields(Event).stream_id == stream_id) == 1
    async with store.query_session() as query:
        [event] = await query.events.fetch_stream(stream_id)
        assert event.data == PersonRegistered(full_name="****")
