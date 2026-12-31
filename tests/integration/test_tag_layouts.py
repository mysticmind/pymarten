"""Tags in every layout of the event tables, and what happens to streams that are compacted or archived."""

import asyncio
from collections.abc import Sequence
from datetime import date
from itertools import product
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    Compacted,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventTag,
    NewEvent,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
    fields,
    has_tag,
)
from pymarten.errors import ArchivedStreamError
from pymarten.events.bulk import NewStream
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests"
CONJOINED = f"{EVENTS}.conjoined_tenancy_dcb_tag_tests"
IN_COLUMN = f"{EVENTS}.hstore_conjoined_tenancy_dcb_tag_tests"
ARCHIVED = f"{EVENTS}.hstore_archived_partitioning_dcb_tag_tests"
MEMBERS = f"{EVENTS}.dcb_tag_members_across_storage_modes"
DAYS = f"{EVENTS}.date_only_tags"
TABLES = f"{EVENTS}.building_events_and_streams_table_based_on_partitioning"
SAFETY = f"{EVENTS}.stream_compacting_safety"
MISMATCH = f"{EVENTS}.stream_compacting_identity_mismatch"
FINISHED = f"{EVENTS}.archiving_and_compacting_one_stream"


class StudentId(RootModel[UUID], frozen=True):
    pass


class CourseId(RootModel[UUID], frozen=True):
    pass


class Day(RootModel[date], frozen=True):
    pass


class Unknown(RootModel[UUID], frozen=True):
    pass


class Enrolled(BaseModel):
    name: str


class Graded(BaseModel):
    score: int


class Marked(BaseModel):
    student: Annotated[StudentId, EventTag()]
    course: Annotated[CourseId, EventTag()]


class Booked(BaseModel):
    guest: str
    day: Annotated[Day, EventTag()]


class Load(BaseModel):
    """What a boundary decides with. It has no id, because it is no document."""

    names: list[str] = []
    bookings: int = 0

    @applies
    def enrolled(self, event: Enrolled) -> None:
        self.names.append(event.name)

    @applies
    def booked(self, _: Booked) -> None:
        self.bookings += 1


class Moves(BaseModel):
    id: UUID
    names: list[str] = []

    @applies
    def enrolled(self, event: Enrolled) -> None:
        self.names.append(event.name)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"layouts_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


def open_store(conninfo: str, settings: StoreOptions) -> DocumentStore:
    store = DocumentStore(conninfo, settings)
    store.events.register_tag(StudentId, "student")
    store.events.register_tag(CourseId, "course")
    return store


def rows(conninfo: str, query: str, *values: object) -> list[tuple[Any, ...]]:
    with psycopg.connect(conninfo) as connection:
        return connection.execute(query.encode(), values).fetchall()


async def start(store: DocumentStore, *events: BaseModel | NewEvent[Any], tenant: str | None = None) -> UUID:
    stream_id = uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream_id, *events)
        await session.save_changes()
    return stream_id


@pytest.mark.baseline(
    f"{EVENTS}.archived_partitioning_dcb_tag_tests.can_query_events_exist_with_tags_and_archived_partitioning",
    f"{ARCHIVED}.can_append_events_with_hstore_tags_and_archived_partitioning",
    f"{ARCHIVED}.can_create_schema_with_archived_partitioning_and_hstore_tags",
    f"{ARCHIVED}.can_query_events_exist_with_hstore_tags_and_archived_partitioning",
    f"{CONJOINED}.can_create_schema_with_conjoined_tenancy_and_tag_types",
    f"{CONJOINED}.can_create_schema_with_conjoined_tenancy_archived_partitioning_and_tags",
    f"{CONJOINED}.schema_is_idempotent_with_conjoined_tenancy_and_tag_types",
    f"{IN_COLUMN}.can_create_schema_with_conjoined_tenancy_and_hstore_tags",
    f"{IN_COLUMN}.can_create_schema_with_conjoined_tenancy_archived_partitioning_and_hstore_tags",
    f"{IN_COLUMN}.schema_is_idempotent_with_conjoined_tenancy_and_hstore_tags",
    f"{EVENTS}.hstore_dcb_tag_tests.events_table_carries_hstore_tags_column_in_hstore_mode",
)
@pytest.mark.parametrize(("storage", "tenancy", "partitioned"), [*product(TagStorage, TenancyStyle, [False, True])])
async def test_every_layout(conninfo: str, storage: TagStorage, tenancy: TenancyStyle, *, partitioned: bool) -> None:
    settings = options(tag_storage=storage, tenancy=tenancy, partition_archived_streams=partitioned)
    tenant = "one" if tenancy is TenancyStyle.CONJOINED else None
    await open_store(conninfo, settings).storage.apply_all_configured_changes_to_database()
    again = open_store(conninfo, settings)
    await again.storage.assert_database_matches_configuration()
    async with again as store:
        student, course = StudentId(uuid4()), CourseId(uuid4())
        await start(store, NewEvent(Enrolled(name="Bob"), tags=[student, course]), tenant=tenant)
        async with store.query_session(tenant=tenant) as query:
            assert await query.events.events_exist(TagQuery(student))
            assert await query.events.events_exist(TagQuery(course))
            assert not await query.events.events_exist(TagQuery(StudentId(uuid4())))
        if tenant:
            async with store.query_session(tenant="two") as query:
                assert not await query.events.events_exist(TagQuery(student))
    tables = rows(
        conninfo,
        "select 1 from pg_class where relnamespace = %s::regnamespace and relname like 'mt\\_event\\_tag\\_%%'"
        " and relkind in ('r', 'p') and not relispartition",
        settings.schema,
    )
    types = rows(
        conninfo,
        "select udt_name from information_schema.columns"
        " where table_schema = %s and table_name = 'mt_events' and udt_name = 'hstore'",
        settings.schema,
    )
    assert (len(tables), len(types)) == ((0, 1) if storage is TagStorage.HSTORE else (2, 0))


class Remark(BaseModel):
    id: UUID
    text: str


@pytest.mark.compliance(
    "DcbTagQueryAndConsistencyCompliance.a_query_session_batch_loads_a_document_beside_its_tag_reads",
)
@pytest.mark.baseline(
    f"{EVENTS}.dcb_tag_linq_where_tests.has_tag_composes_with_a_normal_event_predicate_in_one_where",
    f"{EVENTS}.dcb_tag_linq_where_tests.has_tag_works_in_hstore_storage_mode",
    f"{EVENTS}.dcb_tag_queries_in_a_batch.query_and_aggregate_by_tags_in_a_query_session_batch",
    f"{EVENTS}.dcb_inferred_boundary_aggregate_tests"
    ".fetch_for_writing_and_aggregate_by_tags_with_an_inferred_boundary_aggregate",
    f"{EVENTS}.dcb_inferred_boundary_aggregate_tests.the_inferred_aggregate_is_a_boundary_aggregate",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_finding_and_building(conninfo: str, storage: TagStorage) -> None:
    async with open_store(conninfo, options(tag_storage=storage)) as store:
        alice, bob, course = StudentId(uuid4()), StudentId(uuid4()), CourseId(uuid4())
        await start(store, NewEvent(Enrolled(name="Alice"), tags=[alice, course]))
        await start(store, NewEvent(Graded(score=95), tags=[alice]))
        await start(store, NewEvent(Enrolled(name="Bob"), tags=[bob]))
        remark = Remark(id=uuid4(), text="beside the tags")
        async with store.lightweight_session() as session:
            session.store(remark)
            await session.save_changes()
        e = fields(Event)
        async with store.query_session() as query:
            found = query.events.query_all_raw_events()
            assert await found.where(has_tag(alice)).count() == 2
            [both] = await found.where(has_tag(alice), has_tag(course)).to_list()
            assert both.data == Enrolled(name="Alice")
            [graded] = await found.where(has_tag(alice), e.type_name == "graded").to_list()
            assert graded.data == Graded(score=95)
            events, load, missing, known, unknown = await query.batch(
                query.events.query_by_tags(TagQuery(alice)),
                query.events.aggregate_by_tags(Load, TagQuery(alice, bob)),
                query.events.aggregate_by_tags(Load, TagQuery(StudentId(uuid4()))),
                query.load(Remark, remark.id),
                query.load(Remark, uuid4()),
            )
            assert (known, unknown) == (remark, None)
            assert [event.data for event in events] == [both.data, graded.data]
            assert events[0].stream_id != events[1].stream_id
            assert load == Load(names=["Alice", "Bob"])
            assert missing is None
        async with store.lightweight_session() as session:
            boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(bob))
            assert boundary.aggregate == Load(names=["Bob"])
            boundary.append(NewEvent(Enrolled(name="Bob again"), tags=[bob]))
            await session.save_changes()
            assert await session.events.aggregate_by_tags(Load, TagQuery(bob)) == Load(names=["Bob", "Bob again"])
    assert not rows(
        conninfo,
        "select 1 from pg_tables where schemaname = %s and tablename = 'mt_doc_load'",
        store.options.schema,
    )


@pytest.mark.baseline(
    f"{EVENTS}.dcb_noop_boundary_tag_version_tests.a_session_that_appends_is_still_checked_against_the_boundary",
    f"{EVENTS}.dcb_noop_boundary_tag_version_tests.a_session_that_appends_nothing_leaves_the_tag_version_row_alone",
    f"{EVENTS}.dcb_repeated_boundary_fetch_edge_cases.hstore_mode_collapses_repeated_rows_the_same_way",
    f"{EVENTS}.dcb_repeated_boundary_fetch_edge_cases.two_disjoint_boundaries_in_one_session_both_survive_the_collapse",
    f"{EVENTS}.hstore_auto_discover_tag_types_from_projections"
    ".auto_discovered_tag_type_works_for_fetch_for_writing_in_hstore_mode",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_what_a_boundary_checks(conninfo: str, storage: TagStorage) -> None:
    settings = options(tag_storage=storage)
    async with DocumentStore(conninfo, settings) as store:
        store.events.register(Marked)  # Its tags are found, without registering them.
        alice, bob = StudentId(uuid4()), StudentId(uuid4())
        versions = f"select * from {settings.schema}.mt_dcb_tag_version order by 1, 2"  # noqa: S608

        def graded(student: StudentId) -> NewEvent[Graded]:
            return NewEvent(Graded(score=1), tags=[student])

        async with store.lightweight_session() as session:
            # Twice the same, and another one that has nothing in common with it.
            for student in (alice, alice, bob):
                boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(student))
            boundary.append(graded(bob))
            await session.save_changes()
        before = rows(conninfo, versions)
        async with store.lightweight_session() as session:
            await session.events.fetch_for_writing_by_tags(Load, TagQuery(bob))
            await session.save_changes()
        assert rows(conninfo, versions) == before
        async with store.lightweight_session() as late, store.lightweight_session() as early:
            stale = await late.events.fetch_for_writing_by_tags(Load, TagQuery(alice))
            (await early.events.fetch_for_writing_by_tags(Load, TagQuery(alice))).append(graded(alice))
            await early.save_changes()
            stale.append(graded(alice))
            with pytest.raises(TagConcurrencyError):
                await late.save_changes()


@pytest.mark.baseline(
    f"{MEMBERS}.an_explicit_tag_of_an_unregistered_type_is_refused_rather_than_dropped",
    f"{MEMBERS}.dcb_tag_members_survive_a_bulk_insert",
    f"{MEMBERS}.dcb_tag_members_tag_an_ordinary_append",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_fields_that_are_tags(conninfo: str, storage: TagStorage) -> None:
    async with open_store(conninfo, options(tag_storage=storage)) as store:
        store.events.register(Marked)
        student, course = StudentId(uuid4()), CourseId(uuid4())
        await start(store, Marked(student=student, course=course))
        await store.bulk_insert_streams([NewStream(id=uuid4(), events=[Marked(student=student, course=course)])])
        async with store.lightweight_session() as session:
            for tag in (student, course):
                assert len(await session.events.query_by_tags(TagQuery(tag))) == 2
            with pytest.raises(ConfigurationError, match="Unknown"):
                session.events.start_stream(uuid4(), NewEvent(Graded(score=1), tags=[Unknown(uuid4())]))


@pytest.mark.baseline(
    f"{DAYS}.a_date_tag_boundary_aggregates_under_a_calendar_with_another_year",
    f"{DAYS}.a_date_tag_type_is_discovered_from_its_dcb_tag_member",
    f"{DAYS}.a_date_tag_written_under_one_culture_is_found_and_read_back_under_another",
    f"{DAYS}.the_dcb_check_sees_a_conflict_written_under_another_culture",
)
@pytest.mark.parametrize(("storage", "tenancy"), [*product(TagStorage, TenancyStyle)])
async def test_a_day_as_tag(conninfo: str, storage: TagStorage, tenancy: TenancyStyle) -> None:
    """The text of a date does not depend on settings of the process or the connection."""
    settings = options(tag_storage=storage, tenancy=tenancy)
    tenant = "one" if tenancy is TenancyStyle.CONJOINED else None
    german = psycopg.conninfo.make_conninfo(conninfo, options="-c DateStyle=German")
    async with DocumentStore(conninfo, settings) as one, DocumentStore(german, settings) as other:
        for store in (one, other):
            store.events.register(Booked)
        day = Day(date(2026, 3, 4))
        await start(one, Booked(guest="Alice", day=day), tenant=tenant)
        async with other.query_session(tenant=tenant) as query:
            [found] = await query.events.query_by_tags(TagQuery(day), include_tags=True)
            assert (found.data, found.tags) == (Booked(guest="Alice", day=day), (day,))
            assert await query.events.events_exist(TagQuery(day))
            assert await query.events.aggregate_by_tags(Load, TagQuery(day)) == Load(bookings=1)
        async with one.lightweight_session(tenant=tenant) as session:
            boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(day))
            await start(other, Booked(guest="Dave", day=day), tenant=tenant)
            boundary.append(Booked(guest="Erin", day=day))
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()


@pytest.mark.baseline(
    f"{TABLES}.archived_partitioning_when_it_is_turned_on",
    f"{TABLES}.events_table_build_partitioning_when_active",
    f"{TABLES}.no_partitioning_by_default",
    f"{TABLES}.no_partitioning_when_archived_partitioning_is_off",
    f"{TABLES}.streams_table_build_partitioning_when_active",
    f"{TABLES}.streams_table_does_not_include_legacy_snapshot_columns",
    f"{EVENTS}.opting_into_index_on_event_id.opt_into_the_event",
)
@pytest.mark.parametrize("partitioned", [False, True])
async def test_the_event_tables(conninfo: str, *, partitioned: bool) -> None:
    settings = options(partition_archived_streams=partitioned, unique_event_ids=not partitioned)
    store = DocumentStore(conninfo, settings)
    store.events.register(Enrolled)
    await store.storage.apply_all_configured_changes_to_database()
    for table in ("mt_events", "mt_streams"):
        name = f"{settings.schema}.{table}"
        kind = rows(
            conninfo, "select relkind::text, pg_get_partkeydef(oid) from pg_class where oid = %s::regclass", name
        )
        parts = rows(
            conninfo,
            "select pg_get_expr(relpartbound, oid) from pg_class join pg_inherits on inhrelid = oid"
            " where inhparent = %s::regclass",
            name,
        )
        [(key,)] = rows(
            conninfo,
            "select pg_get_constraintdef(oid) from pg_constraint where conrelid = %s::regclass and contype = 'p'",
            name,
        )
        assert kind == ([("p", "LIST (is_archived)")] if partitioned else [("r", None)])
        assert {bound for (bound,) in parts} == ({"FOR VALUES IN (true)", "DEFAULT"} if partitioned else set())
        assert ("is_archived" in key) == partitioned
    columns = "select 1 from information_schema.columns where table_schema = %s and column_name like 'snapshot%%'"
    assert not rows(conninfo, columns, settings.schema)
    index = "select 1 from pg_indexes where schemaname = %s and indexname = 'idx_mt_events_event_id'"
    assert len(rows(conninfo, index, settings.schema)) == int(not partitioned)


@pytest.mark.baseline(
    f"{EVENTS}.aggregate_stream_stats_with_archived_partitioning.archived_partition_counts_only_when_asked_for",
    f"{EVENTS}.event_statistics.fetch_from_non_empty_event_store",
)
async def test_counting(conninfo: str) -> None:
    async with DocumentStore(conninfo, options(partition_archived_streams=True)) as store:
        store.projections.snapshot(Moves, SnapshotLifecycle.INLINE)
        streams = {uuid4(): 2, uuid4(): 4}
        async with store.lightweight_session() as session:
            for stream_id, count in streams.items():
                session.events.start_stream(stream_id, *[Enrolled(name="x")] * count, aggregate=Moves)
            await session.save_changes()
            session.events.archive_stream([*streams][1])
            await session.save_changes()
        size = await store.fetch_event_store_statistics()
        assert (size.event_count, size.stream_count, size.event_sequence_number) == (6, 2, 6)
        [live] = await store.fetch_stream_stats(longest=1)
        [every] = await store.fetch_stream_stats(include_archived=True, longest=1)
        assert (live.aggregate_type, live.stream_count, live.max_version) == (Moves, 1, 2)
        assert (every.stream_count, every.total_events, every.max_version) == (2, 6, 4)


@pytest.mark.baseline(
    f"{EVENTS}.ignoring_indexes_on_event_store_tables.ignore_index_is_idempotent",
    f"{EVENTS}.ignoring_indexes_on_event_store_tables.ignore_index_rejects_blank_names",
)
def test_names_of_ignored_indexes() -> None:
    assert options(ignored_event_indexes=frozenset(["mine", "mine"])).ignored_event_indexes == {"mine"}
    for name in ("", "   "):
        with pytest.raises(ConfigurationError, match="empty"):
            options(ignored_event_indexes=frozenset({name}))


NAMES = ["a", "b", "c"]


async def moved(store: DocumentStore) -> UUID:
    return await start(store, *(Enrolled(name=name) for name in NAMES))


@pytest.mark.baseline(
    f"{SAFETY}.an_archiver_closed_over_the_session_runs_before_the_events_are_deleted",
    f"{SAFETY}.an_archiver_closed_over_the_operations_type_still_runs",
    f"{MISMATCH}.store_level_guid_overload_against_string_store_names_the_real_mistake",
    f"{MISMATCH}.store_level_string_overload_against_guid_store_names_the_real_mistake",
)
async def test_what_compacting_needs(conninfo: str) -> None:
    kept: list[int] = []

    async def archive(session: DocumentSession, events: Sequence[Event[Any]]) -> None:
        kept.extend(event.version for event in events)
        assert len(await session.events.fetch_stream(events[0].stream_id)) == 3

    async with DocumentStore(conninfo, options()) as store:
        stream_id = await moved(store)
        async with store.lightweight_session() as session:
            with pytest.raises(ConfigurationError, match="UUID"):
                await session.events.compact_stream(Moves, str(stream_id))
            assert await session.events.compact_stream(Moves, stream_id, archive=archive)
            await session.save_changes()
    assert kept == [1, 2, 3]
    by_name = options(stream_identity=StreamIdentity.STRING)
    async with DocumentStore(conninfo, by_name) as store, store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="str"):
            await session.events.compact_stream(Moves, stream_id)


@pytest.mark.baseline(f"{MISMATCH}.the_requests_cancellation_token_is_honored")
async def test_cancelling_a_compaction(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        stream_id = await moved(store)
        reached = asyncio.Event()

        async def archive(_: DocumentSession, __: Sequence[Event[Any]]) -> None:
            reached.set()
            await asyncio.sleep(60)

        async def compact() -> None:
            async with store.lightweight_session() as session:
                await session.events.compact_stream(Moves, stream_id, archive=archive)
                await session.save_changes()

        task = asyncio.create_task(compact())
        await reached.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        async with store.query_session() as query:
            assert len(await query.events.fetch_stream(stream_id)) == 3


@pytest.mark.baseline(
    f"{FINISHED}.a_compacted_stream_still_takes_appends_and_an_archived_one_does_not",
    f"{FINISHED}.compact_a_finished_stream_then_archive_it",
    f"{FINISHED}.compacting_an_archived_stream_does_nothing",
)
@pytest.mark.parametrize("partitioned", [False, True])
async def test_compacting_and_archiving(conninfo: str, *, partitioned: bool) -> None:
    async with DocumentStore(conninfo, options(partition_archived_streams=partitioned)) as store:
        compacted, archived = await moved(store), await moved(store)
        e = fields(Event)
        async with store.lightweight_session() as session:
            await session.events.compact_stream(Moves, compacted)
            session.events.archive_stream(archived)
            await session.save_changes()
            assert not await session.events.compact_stream(Moves, archived)
            await session.save_changes()
            every = session.events.query_all_raw_events().include_archived()
            untouched = await every.where(e.stream_id == archived).to_list()
            assert [(event.is_archived, event.data) for event in untouched] == [(True, Enrolled(name=n)) for n in NAMES]
            state = await session.events.fetch_stream_state(archived)
            assert state is not None
            assert state.compacted_version == 0

            session.events.append(compacted, Enrolled(name="d"))
            await session.save_changes()
            assert await session.events.aggregate_stream(Moves, compacted) == Moves(id=compacted, names=[*NAMES, "d"])
            await session.events.compact_stream(Moves, compacted)
            session.events.archive_stream(compacted)
            await session.save_changes()
            [only] = await every.where(e.stream_id == compacted).to_list()
            assert only.is_archived
            assert isinstance(only.data, Compacted)
            assert only.data.snapshot == Moves(id=compacted, names=[*NAMES, "d"])
        async with store.lightweight_session() as session:
            session.events.append(archived, Enrolled(name="d"))
            with pytest.raises(ArchivedStreamError):
                await session.save_changes()


class Profile(BaseModel):
    id: UUID


@pytest.mark.parametrize("storage", TagStorage)
@pytest.mark.parametrize("known", [True, False])
@pytest.mark.parametrize("how", ["append", "assign", "bulk"])
async def test_tenants_that_share_their_events(conninfo: str, storage: TagStorage, how: str, *, known: bool) -> None:
    """If only documents have tenants, a boundary depends on what the sessions of all tenants save."""
    store = open_store(conninfo, options(tag_storage=storage))
    store.documents.register(Profile, tenancy=TenancyStyle.CONJOINED)
    async with store:
        student = StudentId(uuid4())
        plain = await start(store, Enrolled(name="Bob"), tenant="two")
        if known:
            await start(store, NewEvent(Enrolled(name="Alice"), tags=[student]), tenant="three")
        async with store.lightweight_session(tenant="one") as session:
            boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(student))
            assert (boundary.aggregate.names if boundary.aggregate else []) == (["Alice"] if known else [])
            async with store.lightweight_session(tenant="two") as other:
                if how == "assign":
                    e = fields(Event)
                    other.events.assign_tag_where(student, e.stream_id == plain)
                elif how == "append":
                    other.events.start_stream(uuid4(), NewEvent(Enrolled(name="Carol"), tags=[student]))
                await other.save_changes()
            if how == "bulk":
                new = NewStream(id=uuid4(), events=[NewEvent(Enrolled(name="Carol"), tags=[student])])
                await store.bulk_insert_streams([new], tenant="two")
            boundary.append(NewEvent(Enrolled(name="Dave"), tags=[student]))
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()
        async with store.lightweight_session(tenant="four") as session:
            boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(student))
            boundary.append(NewEvent(Enrolled(name="Dave"), tags=[student]))
            await session.save_changes()


@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_events_are_found_by_index_without_statistics(conninfo: str, tenancy: TenancyStyle) -> None:
    student, settings = StudentId(uuid4()), options(tenancy=tenancy)
    tenant = "berlin" if tenancy is TenancyStyle.CONJOINED else None
    async with open_store(conninfo, settings) as store:
        await start(store, NewEvent(Enrolled(name="Alice"), tags=[student]), tenant=tenant)
        async with store.query_session(tenant=tenant) as session:
            [event] = await session.events.query_by_tags(TagQuery(student))
            statement, values = session.events._tags._selecting(TagQuery(student), ["enrolled"])
        assert event.data == Enrolled(name="Alice")
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            # Many more events of others. The transaction stays open, so nothing collects statistics about them.
            events, tags = (sql.Identifier(settings.schema, name) for name in ("mt_events", "mt_event_tag_student"))
            await connection.execute(
                sql.SQL(
                    "insert into {events} (seq_id, id, stream_id, version, data, type, tenant_id)"
                    " select n, gen_random_uuid(), stream_id, n, data, type, tenant_id"
                    " from {events}, generate_series(1000, 61000) n"
                ).format(events=events)
            )
            await connection.execute(
                sql.SQL(
                    "insert into {tags} (value, seq_id{owner}) select md5((seq_id / 20)::text)::uuid, seq_id{owner}"
                    " from {events} where seq_id >= 1000"
                ).format(tags=tags, events=events, owner=sql.SQL(", tenant_id" if tenant else ""))
            )
            cursor = await connection.execute(b"explain " + statement, values)
            plan = "\n".join(line for (line,) in await cursor.fetchall())
    assert "Seq Scan on mt_events" not in plan, plan


@pytest.mark.parametrize(("storage", "tenancy"), list(product(TagStorage, TenancyStyle)))
async def test_a_remembered_query_finds_what_a_new_one_does(
    conninfo: str, storage: TagStorage, tenancy: TenancyStyle
) -> None:
    """Queries that differ only in their values share a text, and all others have their own."""
    student, other, course = StudentId(uuid4()), StudentId(uuid4()), CourseId(uuid4())
    tenant = "berlin" if tenancy is TenancyStyle.CONJOINED else None
    async with open_store(conninfo, options(tag_storage=storage, tenancy=tenancy)) as store:
        await start(store, NewEvent(Enrolled(name="Alice"), tags=[student, course]), tenant=tenant)
        await start(store, NewEvent(Graded(score=1), tags=[student]), tenant=tenant)
        await start(store, NewEvent(Enrolled(name="Bob"), tags=[other]), tenant=tenant)
        queries = [
            TagQuery(student),
            TagQuery(other),
            TagQuery(course),
            TagQuery(student, types=[Enrolled]),
            TagQuery(student, types=[Graded]),
            TagQuery(other, types=[Graded]),
            TagQuery(other) | TagQuery(student, types=[Graded]),
            TagQuery(student, types=[Graded]) | TagQuery(other),
            TagQuery(course, other),
            TagQuery(*[other] * 11, student),
        ]
        async with store.query_session(tenant=tenant) as session:
            tags = session.events._tags
            kept = session.events._context.tag_selections
            known: list[dict[Any, int]] = [dict.fromkeys(tags.keys(query), 0) for query in queries]
            ways: list[dict[str, Any]] = [
                {"event_types": types, "up_to": up_to, "archived": archived, "among": among, "stream_type": kind}
                for types, up_to, archived, among, kind in product(
                    ((), ("enrolled",)), (None, 2), (False, True), ((), (1, 3)), (None, Load)
                )
            ]
            cases: list[tuple[TagQuery, dict[str, Any]]] = [
                (query, way | {"unless": unless})
                for query, versions in zip(queries, known, strict=True)
                for way in ways
                for unless in (None, versions)
            ]
            new = []
            for query, way in cases:
                kept.clear()
                new.append(tags._selecting(query, **way))
            kept.clear()
            for _ in range(2):
                assert [tags._selecting(query, **way) for query, way in cases] == new
            assert 0 < len(kept) <= 200
            assert not [selection for selection in kept if len(selection.shape) > 10]
            found = [[event.sequence for event in await session.events.query_by_tags(query)] for query in queries]
    assert found == [[1, 2], [3], [1], [1], [2], [], [2, 3], [2, 3], [1, 3], [1, 2, 3]]
