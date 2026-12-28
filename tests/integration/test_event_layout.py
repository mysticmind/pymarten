"""What the event store has in the database, and how events with tags, skipped ones and tables of projections use it."""

from collections import Counter
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AsyncExitStack
from enum import Enum
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DeadLetterEvent,
    DocumentStore,
    Event,
    EventGrouping,
    FlatTableProjection,
    JsonOptions,
    MultiStreamProjection,
    NaturalKey,
    NewEvent,
    ProjectionLifecycle,
    QuerySession,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
    fields,
    natural_key_source,
)
from pymarten.errors import StreamId, StreamVersionError
from pymarten.options import EnumStorage
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests"
GRAPH = f"{EVENTS}.EventGraphTests"
TAGS = f"{EVENTS}.dcb_tag_storage_regressions"
SCHEMA = f"{EVENTS}.event_schema_regressions"
MARKS = f"{EVENTS}.event_range_mark_storage"
TENANCY = f"{EVENTS}.event_tenancy_regressions"
FLAT = f"{EVENTS}.flat_table_projection_regressions"
PLACES = f"{EVENTS}.flat_table_projection_with_stream_id_identifier_end_to_end"


class Added(BaseModel):
    number: int


class Tally(BaseModel):
    id: UUID
    total: int = 0

    @applies
    def added(self, event: Added) -> None:
        self.total += event.number


class Course(RootModel[UUID], frozen=True):
    pass


class Student(RootModel[str], frozen=True):
    pass


type OpenStore = Callable[..., Any]
type Query = Callable[[DocumentStore, str], list[tuple[Any, ...]]]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    schema = f"layout_{uuid4().hex}"
    async with AsyncExitStack[Any]() as stack:

        async def create(**settings: object) -> DocumentStore:
            given = {"schema": schema, "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
            return await stack.enter_async_context(DocumentStore(conninfo, StoreOptions(**given)))  # type: ignore[arg-type]

        yield create


@pytest.fixture
def execute(conninfo: str) -> Query:
    def run(store: DocumentStore, query: str) -> list[tuple[Any, ...]]:
        with psycopg.connect(conninfo, autocommit=True) as connection:
            cursor = connection.execute(query.replace("{schema}", store.options.schema).encode())
            return cursor.fetchall() if cursor.description else []

    return run


async def append(
    store: DocumentStore, stream_id: StreamId, *events: BaseModel | NewEvent[Any], tenant: str | None = None
) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


@pytest.mark.baseline(
    f"{GRAPH}.an_explicit_strict_stream_identity_setting_wins_over_archived_stream_partitioning",
    f"{GRAPH}.strict_stream_identity_follows_archived_stream_partitioning",
    f"{GRAPH}.strict_stream_identity_is_off_by_default",
)
def test_when_ids_are_strict() -> None:
    assert not StoreOptions().has_strict_stream_ids
    assert StoreOptions(partition_archived_streams=True).has_strict_stream_ids
    assert not StoreOptions(partition_archived_streams=True, strict_stream_ids=False).has_strict_stream_ids
    assert StoreOptions(strict_stream_ids=True).has_strict_stream_ids


@pytest.mark.baseline(
    f"{EVENTS}.always_create_event_store_objects.cheap_objects_exist_with_every_flag_off",
    f"{GRAPH}.enable_event_skipping_is_on_by_default",
    f"{MARKS}.the_mark_table_is_part_of_the_event_store_schema_and_does_not_drift",
    f"{MARKS}.a_mark_outlives_every_data_reset_but_not_complete_removal",
)
async def test_what_is_always_there(open_store: OpenStore, execute: Query) -> None:
    store: DocumentStore = await open_store()
    store.events.register(Added)
    await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()

    def tables() -> set[str]:
        return {name for (name,) in execute(store, "select tablename from pg_tables where schemaname = '{schema}'")}

    assert {"mt_high_water_skips", "mt_event_range_marks"} <= tables()
    functions = execute(store, "select proname from pg_proc where pronamespace = '{schema}'::regnamespace")
    assert ("mt_mark_progression_with_skip",) in functions
    columns = execute(
        store,
        "select column_name from information_schema.columns"
        " where table_schema = '{schema}' and table_name = 'mt_events'",
    )
    assert {"is_skipped", "correlation_id", "causation_id", "headers", "user_name"} <= {name for (name,) in columns}

    execute(store, "insert into {schema}.mt_event_range_marks (name, tenant_id, mark) values ('a', '', 500)")
    await store.clean.delete_all_event_data()
    await store.clean.delete_all_documents()
    await store.reset_all_data()
    assert execute(store, "select mark from {schema}.mt_event_range_marks") == [(500,)]
    await store.clean.completely_remove_all()
    assert "mt_event_range_marks" not in tables()


@pytest.mark.baseline(
    f"{SCHEMA}.DeadLetterEvent_should_be_an_active_feature_if_events_are_active", f"{SCHEMA}.no_events_are_active"
)
async def test_dead_letters_belong_to_events(open_store: OpenStore, execute: Query) -> None:
    store: DocumentStore = await open_store()
    letters = "select tablename from pg_tables where schemaname = '{schema}' and tablename = 'mt_doc_deadletterevent'"
    await store.storage.apply_all_configured_changes_to_database()
    assert execute(store, letters) == []
    store.events.register(Added)
    await store.storage.apply_all_configured_changes_to_database()
    assert len(execute(store, letters)) == 1
    async with store.query_session() as query:
        assert await query.query(DeadLetterEvent).to_list() == []


@pytest.mark.baseline(f"{SCHEMA}.every_real_version_guard_index_is_recognised")
@pytest.mark.parametrize("tenancy", TenancyStyle)
@pytest.mark.parametrize("partitioned", [False, True])
async def test_a_version_that_is_taken(
    open_store: OpenStore, execute: Query, tenancy: TenancyStyle, *, partitioned: bool
) -> None:
    store: DocumentStore = await open_store(tenancy=tenancy, partition_archived_streams=partitioned)
    tenant = "acme" if tenancy is TenancyStyle.CONJOINED else None
    await append(store, stream_id := uuid4(), Added(number=1), tenant=tenant)
    # Now only the index on the events knows.
    execute(store, "update {schema}.mt_streams set version = 0")
    with pytest.raises(StreamVersionError):
        await append(store, stream_id, Added(number=2), tenant=tenant)


@pytest.mark.baseline(
    f"{SCHEMA}.an_existing_marten_9_store_migrates_to_the_partitioned_layout_without_losing_events",
)
@pytest.mark.parametrize("auto_create", [AutoCreate.CREATE_OR_UPDATE, AutoCreate.ALL])
@pytest.mark.parametrize("explicit", [True, False])
async def test_a_store_becomes_partitioned(open_store: OpenStore, auto_create: AutoCreate, *, explicit: bool) -> None:
    before: DocumentStore = await open_store(strict_stream_ids=False)
    live, archived = uuid4(), uuid4()
    for stream_id in (live, archived, *(uuid4() for _ in range(5))):
        await append(before, stream_id, Added(number=1), Added(number=2))
    async with before.lightweight_session() as session:
        session.events.archive_stream(archived)
        await session.save_changes()

    after: DocumentStore = await open_store(partition_archived_streams=True, auto_create=auto_create)
    if explicit:
        await after.storage.apply_all_configured_changes_to_database()
    await append(after, live, Added(number=3))
    async with after.query_session() as query:
        assert [event.version for event in await query.events.fetch_stream(live)] == [1, 2, 3]
        moved = query.events.query_all_raw_events().only_archived().where(fields(Event).stream_id == archived)
        assert await moved.count() == 2
        assert await query.events.query_all_raw_events().include_archived().count() == 15
        state = await query.events.fetch_stream_state(archived)
        assert state is not None
        assert state.is_archived
    await after.storage.assert_database_matches_configuration()


@pytest.mark.baseline(
    f"{EVENTS}.dcb_append_condition_exploration.an_event_in_flight_below_what_the_decision_read_still_conflicts"
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_an_event_that_was_in_flight(open_store: OpenStore, conninfo: str, storage: TagStorage) -> None:
    """It has a lower number than what the decision has read, but was committed later."""
    store: DocumentStore = await open_store(tag_storage=storage)
    for tag_type in (Course, Student):
        store.events.register_tag(tag_type)
    await store.storage.apply_all_configured_changes_to_database()
    course, student = Course(uuid4()), Student("Ann")
    query = TagQuery(course) | TagQuery(student)
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as late:
            await connection.execute("select 1")  # This begins the transaction.
            late.events.append(uuid4(), NewEvent(Added(number=1), tags=[course]))
            await late.save_changes()
        await append(store, uuid4(), NewEvent(Added(number=2), tags=[student]))
        async with store.lightweight_session() as session:
            boundary = await session.events.fetch_for_writing_by_tags(Totals, query)
            assert boundary.aggregate == Totals(total=2)
            await connection.commit()
            session.events.append(uuid4(), NewEvent(Added(number=3), tags=[course]))
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()


class Totals(BaseModel):
    total: int = 0

    @applies
    def added(self, event: Added) -> None:
        self.total += event.number


class CourseTotal(BaseModel):
    id: Course
    total: int = 0


class CourseTotals(MultiStreamProjection[CourseTotal]):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(Course)

    @applies
    def added(self, event: Added, total: CourseTotal) -> None:
        total.total += event.number


class Nameless(MultiStreamProjection[Totals]):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_stream(Added)

    @applies
    def added(self, event: Added, totals: Totals) -> None:
        totals.total += event.number


@pytest.mark.baseline(
    f"{EVENTS}.dcb_boundary_regressions.a_multi_stream_document_with_no_id_at_all_fails_with_a_clear_message",
    f"{EVENTS}.dcb_boundary_regressions.a_record_struct_tag_as_a_multi_stream_identity_still_works",
    f"{EVENTS}.hstore_auto_discover_tag_types_from_projections"
    ".explicit_registration_takes_precedence_over_auto_discovery_in_hstore_mode",
    f"{TAGS}.discovery_is_silent_for_a_store_it_has_nothing_to_complain_about",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_documents_of_tags(open_store: OpenStore, storage: TagStorage, caplog: pytest.LogCaptureFixture) -> None:
    nameless: DocumentStore = await open_store(schema=f"nameless_{uuid4().hex}")
    nameless.projections.add(Nameless(), ProjectionLifecycle.INLINE)
    # Not before, because `documents.register` can still name another field.
    with pytest.raises(ConfigurationError, match="Totals"):
        await nameless.storage.apply_all_configured_changes_to_database()
    store: DocumentStore = await open_store(tag_storage=storage)
    store.events.register_tag(Course, "custom", aggregate=CourseTotal)
    store.projections.add(CourseTotals(), ProjectionLifecycle.INLINE)
    course = Course(uuid4())
    for number in (1, 2):
        await append(store, uuid4(), NewEvent(Added(number=number), tags=[course]))
    async with store.query_session() as query:
        assert await query.load(CourseTotal, course) == CourseTotal(id=course, total=3)
    page = await store.fetch_tag_values(Course)
    assert [(usage.tag, usage.event_count) for usage in page.tags] == [(course, 2)]
    assert caplog.records == []


class Moment(RootModel[float], frozen=True):
    pass


@pytest.mark.baseline(
    f"{TAGS}.a_registration_made_around_the_store_options_is_refused_when_the_store_is_built",
    f"{TAGS}.the_explicit_unwrapper_overload_refuses_an_unsupported_inner_type",
)
def test_what_cannot_be_a_tag() -> None:
    store = DocumentStore("", StoreOptions())
    with pytest.raises(ConfigurationError, match="Moment cannot be a tag type: it holds a float"):
        store.events.register_tag(Moment, "moment")
    store.events.register_tag(Course, "moment")


@pytest.mark.baseline(f"{TAGS}.a_store_created_from_scratch_can_use_the_concurrent_index_too")
async def test_a_new_store_builds_its_tag_index(open_store: OpenStore, execute: Query) -> None:
    store: DocumentStore = await open_store(tag_storage=TagStorage.HSTORE, build_tag_index_concurrently=True)
    store.events.register_tag(Course)
    store.events.register(Added)
    await store.storage.apply_all_configured_changes_to_database()
    indexes = execute(
        store,
        "select indisvalid from pg_index where indrelid = '{schema}.mt_events'::regclass"
        " and pg_get_indexdef(indexrelid) ilike '%using gin%'",
    )
    assert indexes == [(True,)]


@pytest.mark.baseline(f"{TAGS}.deleting_a_stream_without_a_tenant_takes_the_rows_no_other_stream_carries")
@pytest.mark.parametrize("storage", TagStorage)
async def test_tags_of_a_deleted_stream(open_store: OpenStore, execute: Query, storage: TagStorage) -> None:
    store: DocumentStore = await open_store(tag_storage=storage, tenancy=TenancyStyle.CONJOINED)
    for tag_type in (Course, Student):
        store.events.register_tag(tag_type)
    course, student = Course(uuid4()), Student("Ann")
    doomed, survivor = uuid4(), uuid4()
    await append(store, doomed, NewEvent(Added(number=1), tags=[course, student]), tenant="acme")
    await append(store, survivor, NewEvent(Added(number=1), tags=[student]), tenant="acme")

    def versions() -> dict[str, int]:
        return dict(execute(store, "select tag_value, version from {schema}.mt_dcb_tag_version"))

    before = versions()
    assert set(before) == {str(course.root), "Ann"}
    await store.clean.delete_single_event_stream(doomed)
    after = versions()
    assert set(after) == {"Ann"}
    assert after["Ann"] > before["Ann"]
    async with store.query_session(tenant="acme") as query:
        assert await query.events.fetch_stream_state(doomed) is None
        assert len(await query.events.query_by_tags(TagQuery(student))) == 1


class Counted(BaseModel):
    tag: str


class TagCount(BaseModel):
    id: str
    count: int = 0


class TagCounts(MultiStreamProjection[TagCount]):
    """Reads streams with the session it is given, which is that of the tenant."""

    def __init__(self) -> None:
        super().__init__()
        self.custom_grouping(self._group)

    @staticmethod
    async def _group(session: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
        for event in events:
            state = await session.events.fetch_stream_state(event.stream_id)
            assert state is not None
            grouping.add_event(event.data.tag, event)

    @applies
    def counted(self, _: Counted, count: TagCount) -> None:
        count.count += 1


@pytest.mark.baseline(f"{TENANCY}.CanQueryTenantedStreamsInAsyncProjectionGrouper")
async def test_groups_read_streams_of_the_tenant(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(tenancy=TenancyStyle.CONJOINED, stream_identity=StreamIdentity.STRING)
    store.projections.add(TagCounts(), ProjectionLifecycle.ASYNC)
    store.documents.register(TagCount, tenancy=TenancyStyle.CONJOINED)
    tags = ["Foo", "Bar", "Bar", "Baz", "Baz", "Baz"]
    await append(store, "stream", *(Counted(tag=tag) for tag in tags), tenant="mine")
    await store.projection_daemon().catch_up()
    async with store.query_session(tenant="mine") as query:
        assert {each.id: each.count for each in await query.query(TagCount).to_list()} == Counter(tags)


@pytest.mark.baseline(f"{TENANCY}.async_projection_folds_one_stream_despite_disagreeing_tenant_ids")
async def test_wrong_tenants_do_not_matter_without_tenancy(open_store: OpenStore, execute: Query) -> None:
    store: DocumentStore = await open_store()
    store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
    await append(store, stream_id := uuid4(), *(Added(number=number) for number in (1, 2, 4)))
    execute(store, "update {schema}.mt_events set tenant_id = 'Marten' where version > 1")
    await store.projection_daemon().catch_up()
    async with store.query_session() as query:
        assert await query.query(Tally).to_list() == [Tally(id=stream_id, total=7)]


class Named(BaseModel):
    name: str


class Failed(BaseModel):
    pass


class Probe(BaseModel):
    id: UUID
    name: Annotated[str, NaturalKey()] = ""
    total: int = 0
    fails: bool = False

    @natural_key_source
    @applies
    def named(self, event: Named) -> None:
        self.name = event.name

    @applies
    def added(self, event: Added) -> None:
        self.total += event.number

    @applies
    def failed(self, _: Failed) -> None:
        raise RuntimeError("this event is broken")


@pytest.mark.baseline(
    f"{EVENTS}.fetch_for_writing_regressions.an_async_fetch_by_natural_key_does_not_fold_a_skipped_event",
    f"{EVENTS}.fetch_for_writing_regressions.the_reported_recovery_recipe_unblocks_fetch_for_writing",
)
@pytest.mark.parametrize("rebuild", [False, True])
async def test_skipping_a_broken_event(open_store: OpenStore, *, rebuild: bool) -> None:
    store: DocumentStore = await open_store()
    store.projections.snapshot(Probe, SnapshotLifecycle.ASYNC)
    stream_id = uuid4()
    await append(store, stream_id, Named(name="probe"), Added(number=1))
    await store.projection_daemon().catch_up()
    await append(store, stream_id, Failed(), Added(number=2))
    async with store.lightweight_session() as session:
        with pytest.raises(Exception, match="this event is broken"):
            await session.events.fetch_for_writing(Probe, stream_id)
        broken = (await session.events.fetch_stream(stream_id))[2]
    await store.mark_events_as_skipped([broken.sequence])
    if rebuild:
        await store.rebuild_single_stream(Probe, stream_id)
    expected = Probe(id=stream_id, name="probe", total=3)
    async with store.lightweight_session() as session:
        assert (await session.events.fetch_for_writing(Probe, "probe")).aggregate == expected
        assert await session.events.fetch_latest(Probe, "probe") == expected
        assert (await session.events.fetch_for_writing(Probe, stream_id)).aggregate == expected


class Status(Enum):
    ACTIVE = 1
    SUSPENDED = 2


class Part(BaseModel):
    value: str


class StatusChanged(BaseModel):
    status: Status
    previous: Status | None = None
    part: Part
    other: Part | None = None


class Statuses(FlatTableProjection):
    table = sa.Table(
        "statuses",
        sa.MetaData(),
        sa.Column("id", sa.Uuid, primary_key=True),
        sa.Column("status", sa.String),
        sa.Column("previous", sa.String),
        sa.Column("part", sa.String),
        sa.Column("other", sa.String),
    )

    def __init__(self) -> None:
        super().__init__()
        self.project(StatusChanged).map("status").map("previous").map("part", lambda event: event.part.value).map(
            "other", lambda event: event.other.value if event.other else None
        )


@pytest.mark.baseline(
    f"{FLAT}.add_event_that_requires_mapping_a_struct_and_a_class",
    f"{FLAT}.enum_stored_as_string_when_DuplicatedFieldEnumStorage_is_AsString",
    f"{FLAT}.nullable_enum_stored_as_string_with_value_present",
    f"{PLACES}.table_should_be_built",
)
async def test_values_in_the_table_of_a_projection(open_store: OpenStore, execute: Query) -> None:
    store: DocumentStore = await open_store(json=JsonOptions(column_enums=EnumStorage.STRING))
    store.projections.add(Statuses(), ProjectionLifecycle.INLINE)
    await store.storage.apply_all_configured_changes_to_database()
    assert execute(store, "select * from {schema}.statuses") == []
    first, second = sorted((uuid4(), uuid4()))
    await append(store, first, StatusChanged(status=Status.ACTIVE, part=Part(value="a")))
    changed = StatusChanged(
        status=Status.ACTIVE, previous=Status.SUSPENDED, part=Part(value="b"), other=Part(value="c")
    )
    await append(store, second, changed)
    assert execute(store, "select * from {schema}.statuses order by id") == [
        (first, "Active", None, "a", None),
        (second, "Active", "Suspended", "b", "c"),
    ]
