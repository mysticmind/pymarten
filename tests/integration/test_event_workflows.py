"""Boundaries, queries, steps and imports of events, for each way to store them."""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    JsonOptions,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    QuerySession,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
)
from pymarten.errors import SchemaMismatchError, StreamId, StreamVersionError
from pymarten.events.bulk import NewStream
from pymarten.options import Casing
from tests.database import MartenDatabases
from tests.loose import fields

EVENTS = "EventSourcingTests"
CONFLICTS = f"{EVENTS}.dcb_diagnostics_across_storage_modes"
SCOPES = f"{EVENTS}.dcb_conflict_scope_by_event_type"
WORKFLOW = f"{EVENTS}.appending_events_workflow_specs"
SHARED = f"{EVENTS}.appending_events_shared_store_regressions"
LINQ = f"{EVENTS}.querying_event_data_with_linq"
DATA = f"{EVENTS}.query_event_data_tests"
RAW = f"{EVENTS}.query_raw_events_tests"
REPLAY = f"{EVENTS}.multistream_projection_replay_tests"
SCHEMA = f"{EVENTS}.schema_object_management"
SKIPS = f"{EVENTS}.advanced_async_tracking"
BULK = f"{EVENTS}.BulkEventStreamAppendTests"


class CourseId(RootModel[UUID], frozen=True):
    pass


class StudentId(RootModel[UUID], frozen=True):
    pass


class Enrolled(BaseModel):
    name: str


class Submitted(BaseModel):
    score: int = 0


class Enrollment(BaseModel):
    names: list[str] = []

    @applies
    def enrolled(self, event: Enrolled) -> None:
        self.names.append(event.name)


type OpenStore = Callable[..., Any]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"workflow_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def create(**settings: object) -> DocumentStore:
            return await stack.enter_async_context(DocumentStore(conninfo, options(**settings)))

        yield create


async def append(
    store: DocumentStore, stream_id: StreamId, *events: BaseModel | NewEvent[Any], tenant: str | None = None
) -> list[Event[Any]]:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()
        return list(await session.events.fetch_stream(stream_id))


layouts = pytest.mark.parametrize("storage", TagStorage)
tenancies = pytest.mark.parametrize("tenancy", TenancyStyle)


@pytest.mark.baseline(
    f"{CONFLICTS}.a_lost_boundary_names_the_tag_that_moved_and_the_event_that_moved_it",
    f"{CONFLICTS}.another_tenants_append_is_never_named_as_the_conflict",
    f"{CONFLICTS}.scoped_by_event_type_names_the_event_of_that_type",
    f"{SCOPES}.an_event_of_a_type_the_condition_does_not_name",
    f"{SCOPES}.an_event_of_a_type_the_condition_names_still_conflicts",
    f"{SCOPES}.documentation_sample",
)
@layouts
@tenancies
@pytest.mark.parametrize("by_type", [False, True])
async def test_what_a_decision_conflicts_with(
    open_store: OpenStore, storage: TagStorage, tenancy: TenancyStyle, *, by_type: bool
) -> None:
    store: DocumentStore = await open_store(tag_storage=storage, tenancy=tenancy)
    store.events.register_tag(CourseId, "course")
    store.events.register_tag(StudentId, "student")
    mine, other = ("one", "two") if tenancy is TenancyStyle.CONJOINED else (None, None)
    student, course = StudentId(uuid4()), CourseId(uuid4())
    await append(store, uuid4(), NewEvent(Enrolled(name="Alice"), tags=[student, course]), tenant=mine)
    types = [Enrolled] if by_type else []
    query = TagQuery(student, types=types) | TagQuery(course, types=types)

    async with store.lightweight_session(tenant=mine) as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, query)
        assert boundary.aggregate == Enrollment(names=["Alice"])
        # None of these is an answer to the query.
        await append(store, uuid4(), NewEvent(Enrolled(name="Eve"), tags=[CourseId(uuid4())]), tenant=mine)
        if by_type:
            await append(store, uuid4(), NewEvent(Submitted(), tags=[course]), tenant=mine)
        if other:
            await append(store, uuid4(), NewEvent(Enrolled(name="Mallory"), tags=[course]), tenant=other)
        boundary.append(NewEvent(Submitted(score=1), tags=[student]))
        await session.save_changes()

        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, query)
        if other:
            await append(store, uuid4(), NewEvent(Enrolled(name="Mallory"), tags=[course]), tenant=other)
        [conflict] = await append(
            store, uuid4(), NewEvent(Enrolled(name="Bob"), tags=[StudentId(uuid4()), course]), tenant=mine
        )
        boundary.append(NewEvent(Submitted(score=2), tags=[student]))
        with pytest.raises(TagConcurrencyError) as caught:
            await session.save_changes()
    error = caught.value
    assert (error.conflicting_sequence, error.conflicting_event_type) == (conflict.sequence, "enrolled")
    assert error.conflicting_tags == (course,)


@pytest.mark.baseline(
    f"{CONFLICTS}.a_tag_type_lists_its_values_with_counts_and_pages",
    f"{CONFLICTS}.an_event_read_with_its_tags_carries_every_tag",
)
@layouts
@tenancies
async def test_listing_tags(open_store: OpenStore, storage: TagStorage, tenancy: TenancyStyle) -> None:
    store: DocumentStore = await open_store(tag_storage=storage, tenancy=tenancy)
    store.events.register_tag(CourseId, "course")
    store.events.register_tag(StudentId, "student")
    mine, other = ("one", "two") if tenancy is TenancyStyle.CONJOINED else (None, None)
    courses = [CourseId(UUID(int=number)) for number in (1, 2, 3)]
    student = StudentId(uuid4())
    sequences = []
    for course in (courses[0], *courses):
        [event] = await append(store, uuid4(), NewEvent(Enrolled(name="A"), tags=[course, student]), tenant=mine)
        sequences.append(event.sequence)
    if other:
        await append(store, uuid4(), NewEvent(Enrolled(name="B"), tags=[courses[2]]), tenant=other)
    first = await store.fetch_tag_values(CourseId, limit=2, tenant=mine)
    rest = await store.fetch_tag_values(CourseId, limit=2, after=courses[1], tenant=mine)
    assert (first.next_after, rest.next_after) == (courses[1], None)
    found = [(usage.tag, usage.event_count, usage.last_sequence) for usage in (*first.tags, *rest.tags)]
    assert found == [
        (courses[0], 2, sequences[1]),
        (courses[1], 1, sequences[2]),
        (courses[2], 1, sequences[3]),
    ]
    async with store.query_session(tenant=mine) as query:
        [event] = await query.events.query_by_tags(TagQuery(courses[1]), include_tags=True)
        assert set(event.tags or ()) == {courses[1], student}
        [event] = await query.events.query_by_tags(TagQuery(courses[1]))
        assert not event.tags


class Joined(BaseModel):
    members: list[str]


class Departed(BaseModel):
    members: list[str]


@pytest.mark.baseline(
    f"{LINQ}.can_query_against_event_type_with_camel_casing",
    f"{LINQ}.can_query_against_event_type_with_different_schema_name_with_camel_casing",
    f"{LINQ}.can_query_against_event_type_with_snake_casing",
    f"{LINQ}.generate_proper_sql_with_querying_against_event_id",
)
@pytest.mark.parametrize("casing", Casing)
@pytest.mark.parametrize("apart", [False, True])
async def test_queries_of_data(open_store: OpenStore, casing: Casing, *, apart: bool) -> None:
    schemas = {"event_schema": f"events_{uuid4().hex}"} if apart else {}
    store: DocumentStore = await open_store(json=JsonOptions(casing=casing), **schemas)
    first = [Joined(members=["Rand", "Matt", "Perrin", "Thom"]), Departed(members=["Thom"])]
    second = [Joined(members=["Nynaeve", "Egwene"]), Departed(members=["Matt"])]
    ids = [event.id for events in (first, second) for event in await append(store, uuid4(), *events)]
    async with store.query_session() as query:
        joined = query.events.query_raw_event_data_only(Joined)
        assert await joined.count() == 2
        assert sorted(name for event in await joined.to_list() for name in event.members) == [
            *("Egwene", "Matt", "Nynaeve", "Perrin", "Rand", "Thom")
        ]
        matt = query.events.query_raw_event_data_only(Departed).where(fields(Departed).members.contains("Matt"))
        assert await matt.one() == second[1]
        found = query.events.query_all_raw_events().where(fields(Event).id.in_(ids[:2]))
        assert [event.id for event in await found.order_by(fields(Event).sequence).to_list()] == ids[:2]
        assert "->> 'Id'" not in str(await found.to_command())


@pytest.mark.baseline(
    f"{DATA}.a_tenant_scope_on_a_conjoined_store_reads_that_tenant_only",
    f"{RAW}.a_tenant_scope_reads_that_tenant_only",
    f"{RAW}.where_and_order_by_over_event_metadata",
)
async def test_queries_of_tenants(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(tenancy=TenancyStyle.CONJOINED, event_metadata=True)
    streams = {"a": uuid4(), "b": uuid4()}
    for number, (tenant, stream_id) in enumerate(streams.items(), 1):
        async with store.lightweight_session(tenant=tenant) as session:
            session.metadata.correlation_id, session.metadata.causation_id = f"corr-{number}", f"cause-{number}"
            session.events.append(stream_id, *[Submitted(score=score) for score in range(number, 3)])
            await session.save_changes()
    event = fields(Event)
    for tenant, scores in (("a", [1, 2]), ("b", [2])):
        async with store.query_session(tenant=tenant) as query:
            data = await query.events.query_raw_event_data_only(Submitted).to_list()
            assert sorted(submitted.score for submitted in data) == scores
            raw = query.events.query_all_raw_events()
            assert {each.stream_id for each in await raw.to_list()} == {streams[tenant]}
            assert await raw.count() == len(scores)
    async with store.query_session(tenant="a") as query:
        found = query.events.query_all_raw_events().where(
            event.correlation_id == "corr-1", event.stream_id == streams["a"]
        )
        events = await found.order_by(event.sequence.desc()).to_list()
        assert [each.version for each in events] == [2, 1]
        assert {(each.tenant_id, each.causation_id, each.type_name) for each in events} == {
            ("a", "cause-1", "submitted")
        }


type Layout = tuple[StreamIdentity, TenancyStyle]


@pytest.mark.baseline(
    f"{WORKFLOW}.can_establish_the_tombstone_stream_from_scratch",
    f"{WORKFLOW}.can_fetch_stream_async",
    f"{WORKFLOW}.can_insert_a_new_stream",
    f"{WORKFLOW}.can_re_run_the_tombstone_stream",
    f"{WORKFLOW}.can_update_the_version_of_an_existing_stream_happy_path",
    f"{WORKFLOW}.can_update_the_version_of_an_existing_stream_sad_path",
    f"{WORKFLOW}.exercise_tombstone_workflow_async",
    f"{SHARED}.ensure_tombstone_event_has_sequence_set",
    f"{SHARED}.quick_with_server_timestamps_default_v9_config_works",
    f"{SHARED}.quick_with_server_timestamps_round_trip_guid_identity",
    f"{SHARED}.capture_multiple_streams_and_check_created",
)
@pytest.mark.parametrize("identity", StreamIdentity)
@tenancies
async def test_from_the_first_event_to_a_failure(
    open_store: OpenStore, conninfo: str, identity: StreamIdentity, tenancy: TenancyStyle
) -> None:
    store: DocumentStore = await open_store(stream_identity=identity, tenancy=tenancy)
    tenant = "one" if tenancy is TenancyStyle.CONJOINED else None
    stream_id: StreamId = uuid4() if identity is StreamIdentity.GUID else "stream"
    other: StreamId = uuid4() if identity is StreamIdentity.GUID else "other"
    events = await append(store, stream_id, *[Submitted(score=score) for score in range(4)], tenant=tenant)
    assert all(isinstance(event.timestamp, datetime) for event in events)
    await append(store, other, Submitted(), tenant=tenant)
    async with store.lightweight_session(tenant=tenant) as session:
        states = [await session.events.fetch_stream_state(each) for each in (stream_id, other)]
        assert [state and state.version for state in states] == [4, 1]
        assert states[0] is not None
        assert states[1] is not None
        assert states[0].created < states[1].created

        for _ in range(2):  # The numbers that a failed save has drawn are filled each time.
            stream = await session.events.fetch_for_writing(Total, stream_id)
            stream.append(Submitted(score=9))
            before = len(await append(store, stream_id, Submitted(), tenant=tenant))
            with pytest.raises(StreamVersionError):
                await session.save_changes()
            session.eject_all_pending_changes()

            async def fail(_: object) -> None:
                raise ZeroDivisionError

            async with store.lightweight_session(tenant=tenant) as failing:
                failing.events.append(stream_id, Submitted(), Submitted())
                failing.add_transaction_participant(fail)
                with pytest.raises(ZeroDivisionError):
                    await failing.save_changes()
            assert len(await session.events.fetch_stream(stream_id)) == before
    schema = store.options.schema
    with psycopg.connect(conninfo) as connection:
        found = connection.execute(f"select seq_id, type from {schema}.mt_events order by 1".encode()).fetchall()  # noqa: S608
    assert all(sequence > 0 for sequence, _ in found)
    assert {kind for _, kind in found} <= {"submitted", "tombstone"}


class Scores(BaseModel):
    id: UUID
    total: int = 0

    @applies
    def submitted(self, event: Submitted) -> None:
        self.total += event.score


class Total(BaseModel):
    """Has no id, so that it suits both kinds of streams."""

    total: int = 0

    @applies
    def submitted(self, event: Submitted) -> None:
        self.total += event.score


class Deposited(BaseModel):
    account: UUID
    amount: int


class Closed(BaseModel):
    account: UUID


class Balance(BaseModel):
    id: UUID
    balance: int = 0
    owner: str | None = None


class Owner(BaseModel):
    id: UUID
    name: str


class Balances(MultiStreamProjection[Balance]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Deposited, lambda event: event.account)
        self.identity(Closed, lambda event: event.account)

    async def evolve_async(
        self, balance: Balance | None, account: UUID, session: QuerySession, event: Event[Deposited | Closed]
    ) -> Balance | None:
        if isinstance(event.data, Closed):
            return None
        if balance is None:
            owner = await session.load(Owner, account)
            balance = Balance(id=account, owner=owner.name if owner else None)
        return balance.model_copy(update={"balance": balance.balance + event.data.amount})


@pytest.mark.baseline(
    f"{REPLAY}.fans_out_a_cross_stream_event_set_into_one_timeline_per_identity",
    f"{REPLAY}.honors_should_delete_through_the_real_fold_path",
    f"{REPLAY}.runs_enrichment_per_group_reading_present_day_reference_data",
    f"{REPLAY}.single_stream_projection_collapses_to_exactly_one_identity",
    f"{REPLAY}.throws_for_unknown_projection_name",
)
async def test_steps_of_many_documents(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    store.projections.add(Balances(), ProjectionLifecycle.ASYNC)
    store.projections.snapshot(Scores, SnapshotLifecycle.ASYNC)
    first, second = UUID(int=1), UUID(int=2)
    async with store.lightweight_session() as session:
        session.store(Owner(id=first, name="Ada"))
        streams = [uuid4() for _ in range(3)]
        session.events.append(streams[0], Deposited(account=first, amount=100), Deposited(account=second, amount=50))
        session.events.append(streams[1], Deposited(account=first, amount=25), Closed(account=second))
        session.events.append(streams[2], Submitted(score=1), Submitted(score=2), Submitted(score=3))
        await session.save_changes()
        events = await session.events.query_all_raw_events().order_by(fields(Event).sequence).to_list()
        steps = await session.events.step_through_all(Balance, events)
        states = {account: [step.after and step.after.balance for step in found] for account, found in steps.items()}
        assert states == {first: [100, 125], second: [50, None]}
        assert steps[first][-1].after == Balance(id=first, balance=125, owner="Ada")
        scores = await session.events.step_through_all(Scores, events)
        assert {stream: [step.after and step.after.total for step in found] for stream, found in scores.items()} == {
            streams[2]: [1, 3, 6]
        }
        with pytest.raises(ConfigurationError):
            await session.events.step_through_all(Owner, events)


@pytest.mark.baseline(
    f"{SCHEMA}.can_build_schema_with_auto_create_none",
    f"{SCHEMA}.do_not_create_tables",
    f"{SCHEMA}.not_using_the_event_store_should_not_be_in_patch",
    f"{SCHEMA}.should_not_create_tables_for_live_aggregations_when_registered_directly",
)
async def test_a_schema_with_only_what_is_needed(conninfo: str) -> None:
    settings = options()
    store = DocumentStore(conninfo, settings)
    store.documents.register(Owner)
    store.projections.live_stream_aggregation(Scores)
    await store.storage.apply_all_configured_changes_to_database()
    with psycopg.connect(conninfo) as connection:
        query = "select tablename from pg_tables where schemaname = %s"
        tables = {name for (name,) in connection.execute(query, [settings.schema])}
    assert "mt_doc_owner" in tables
    assert not {name for name in tables if "scores" in name}
    settled = StoreOptions(schema=settings.schema, auto_create=AutoCreate.NONE)
    async with DocumentStore(conninfo, settled) as other:
        stream_id = uuid4()
        assert len(await append(other, stream_id, Submitted(), Submitted())) == 2


@pytest.mark.baseline(
    f"{SKIPS}.a_9x_skips_table_migrates_to_the_tenant_keyed_shape_and_keeps_its_rows_6007",
    f"{SKIPS}.can_apply_and_assert_correctly",
    f"{SKIPS}.should_have_the_mt_mark_progression_with_skip_function",
    f"{SKIPS}.should_have_the_skips_table",
    f"{SKIPS}.happy_path_mark_the_skip",
    f"{SKIPS}.sad_path_the_high_water_mark_has_moved",
    f"{SKIPS}.try_mark_from_nothing_bootstraps_the_row_and_records_the_skip",
)
async def test_the_table_of_skips(conninfo: str) -> None:
    settings = options()
    store = DocumentStore(conninfo, settings)
    store.events.register(Submitted)
    await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()
    schema = settings.schema

    def execute(query: str) -> list[tuple[Any, ...]]:
        with psycopg.connect(conninfo, autocommit=True) as connection:
            cursor = connection.execute(query.encode())
            return cursor.fetchall() if cursor.description else []

    execute(f"""
        drop table {schema}.mt_high_water_skips;
        create table {schema}.mt_high_water_skips (
            ending_sequence bigint constraint pkey_mt_high_water_skips_ending_sequence primary key,
            starting_sequence bigint not null,
            timestamp timestamp with time zone default transaction_timestamp());
        insert into {schema}.mt_high_water_skips (ending_sequence, starting_sequence) values (500, 400);
    """)  # noqa: S608
    with pytest.raises(SchemaMismatchError):
        await store.storage.assert_database_matches_configuration()
    await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()

    def mark(ending: int, starting: int) -> int:
        [(found,)] = execute(f"select {schema}.mt_mark_progression_with_skip('HighWaterMark', {ending}, {starting})")
        assert isinstance(found, int)
        return found

    assert [mark(1000, 100), mark(1100, 1000), mark(1050, 1000)] == [1000, 1100, 1100]
    query = f"select ending_sequence, starting_sequence from {schema}.mt_high_water_skips order by 1"  # noqa: S608
    assert execute(query) == [(500, 400), (1000, 100), (1100, 1000)]


@pytest.mark.baseline(f"{BULK}.batch_import_of_freshly_created_streams_is_unchanged")
async def test_new_streams_at_once(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(stream_identity=StreamIdentity.STRING)
    await store.bulk_insert_streams(
        [NewStream(id=name, events=[Submitted(score=1), Submitted(score=2)]) for name in ("A", "B")]
    )
    async with store.query_session() as query:
        events = await query.events.query_all_raw_events().order_by(fields(Event).sequence).to_list()
        assert [(event.stream_id, event.version) for event in events] == [("A", 1), ("A", 2), ("B", 1), ("B", 2)]
