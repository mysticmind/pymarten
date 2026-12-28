"""Tags read by sessions that only read, versions that projections see, and exclusive fetches within a batch."""

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    NewEvent,
    NewStream,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    StreamLockedError,
    StreamState,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases
from tests.loose import fields

EVENTS = "EventSourcingTests"
TAGS = f"{EVENTS}.dcb_tag_queries_on_a_query_session"
BATCHED = f"{EVENTS}.batched_exclusive_fetch_followups"
QUICK = f"{EVENTS}.Bug_3310_inline_projections_with_quick_append"
VERSIONS = f"{EVENTS}.fetch_for_writing_and_projection_metadata_for_inline_projections"
STREAMS = f"{EVENTS}.query_stream_states_refusals"
RULES = f"{EVENTS}.declarative_event_tag_rules"


class Student(RootModel[UUID], frozen=True):
    pass


class Course(RootModel[UUID], frozen=True):
    pass


class Enrolled(BaseModel):
    name: str


class Submitted(BaseModel):
    title: str


class Raised(BaseModel):
    student: UUID


class Enrollment(BaseModel):
    name: str = ""
    titles: list[str] = []

    @applies
    def enrolled(self, event: Enrolled) -> None:
        self.name = event.name

    @applies
    def submitted(self, event: Submitted) -> None:
        self.titles.append(event.title)


class Added(BaseModel):
    number: int


class Other(BaseModel):
    pass


class Sum(BaseModel):
    id: str
    version: int = 0
    total: int = 0
    seen: list[int] = []

    @applies
    def added(self, event: Event[Added]) -> None:
        self.total += event.data.number
        self.seen.append(event.version)


class Unrelated(BaseModel):
    id: UUID = Field(default_factory=uuid4)


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"followups_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


@pytest.fixture
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    settings = options(stream_identity=StreamIdentity.STRING)
    async with DocumentStore(marten_databases.empty(), settings) as store:
        store.projections.snapshot(Sum, getattr(request, "param", SnapshotLifecycle.INLINE))
        yield store


@pytest.mark.baseline(
    f"{TAGS}.query_by_tags_through_a_query_session",
    f"{TAGS}.aggregate_by_tags_through_a_query_session",
    f"{TAGS}.aggregate_by_tags_through_a_query_session_is_null_without_events",
    f"{TAGS}.events_exist_through_a_query_session",
    f"{TAGS}.tag_queries_through_a_query_session_are_isolated_by_tenant",
)
@pytest.mark.parametrize("storage", TagStorage)
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_tags_in_a_query_session(
    marten_databases: MartenDatabases, storage: TagStorage, tenancy: TenancyStyle
) -> None:
    shared = tenancy is TenancyStyle.CONJOINED
    settings = options(tag_storage=storage, tenancy=tenancy)
    student, course = Student(uuid4()), Course(uuid4())
    async with DocumentStore(marten_databases.empty(), settings) as store:
        store.events.register_tag(Student)
        store.events.register_tag(Course)
        for tenant, name in (("a", "Alice"), ("b", "Bob")) if shared else ((None, "Alice"),):
            async with store.lightweight_session(tenant=tenant) as session:
                for event in (Enrolled(name=name), Submitted(title=f"by {name}")):
                    session.events.start_stream(uuid4(), NewEvent(event, tags=(student, course)))
                await session.save_changes()
        for reader, own in {"a": "Alice", "b": "Bob", "c": ""}.items() if shared else [(None, "Alice")]:
            async with store.query_session(tenant=reader) as query:
                found = await query.events.query_by_tags(TagQuery(student))
                expected = [Enrolled(name=own), Submitted(title=f"by {own}")] if own else []
                assert [event.data for event in found] == expected
                assert len({event.stream_id for event in found}) == len(expected)
                built = await query.events.aggregate_by_tags(Enrollment, TagQuery(student, course))
                assert built == (Enrollment(name=own, titles=[f"by {own}"]) if own else None)
                assert await query.events.events_exist(TagQuery(course)) is bool(own)
                assert not await query.events.events_exist(TagQuery(Course(uuid4())))
                assert await query.events.aggregate_by_tags(Enrollment, TagQuery(Student(uuid4()))) is None


@pytest.mark.baseline(
    f"{RULES}.a_rule_producing_an_unregistered_tag_type_says_so",
    f"{RULES}.tags_from_a_rule_survive_a_bulk_insert",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_rules_for_tags(marten_databases: MartenDatabases, storage: TagStorage) -> None:
    async with DocumentStore(marten_databases.empty(), options(tag_storage=storage)) as store:
        store.events.register_tag(Student)
        store.events.tag_with(Raised, lambda event: Student(event.student))
        student = uuid4()
        await store.bulk_insert_streams([NewStream(id=uuid4(), events=[Raised(student=student)])])
        async with store.query_session() as query:
            assert len(await query.events.query_by_tags(TagQuery(Student(student)))) == 1
        store.events.tag_with(Added, lambda _: Course(uuid4()))
        async with store.lightweight_session() as session:
            with pytest.raises(ConfigurationError, match="Course is not a registered tag type"):
                session.events.start_stream(uuid4(), Added(number=1))


@pytest.mark.baseline(
    f"{VERSIONS}.can_use_version_metadata_on_new_stream",
    f"{VERSIONS}.can_use_version_metadata_on_start_stream",
    f"{VERSIONS}.can_use_version_metadata_on_existing_stream",
    f"{VERSIONS}.can_use_version_metadata_on_existing_stream_with_expected_version",
    f"{QUICK}.start_and_append_events_to_same_stream",
)
@pytest.mark.parametrize("fetched", [False, True])
async def test_versions_that_an_inline_projection_sees(store: DocumentStore, *, fetched: bool) -> None:
    async with store.lightweight_session() as session:
        for expected in (0, 3, 6):
            events = [Added(number=1), Other(), Added(number=2)]
            if fetched:
                stream = await session.events.fetch_for_writing(Sum, "s", expected_version=expected or None)
                stream.append(*events)
            elif expected:
                session.events.append("s", *events)
            else:
                session.events.start_stream("s", *events)
            await session.save_changes()
        assert await session.load(Sum, "s") == Sum(id="s", version=9, total=9, seen=[1, 3, 4, 6, 7, 9])


@pytest.mark.baseline(
    f"{QUICK}.create_1_stream_with_many_events",
    f"{QUICK}.create_many_streams_with_1_event",
    f"{QUICK}.update_1_stream_with_many_events",
    f"{QUICK}.update_many_streams_with_1_event",
)
async def test_many_events_and_streams(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        for _ in range(3):
            session.events.append("one", *(Added(number=number) for number in range(1, 11)))
            for number in range(10):
                session.events.append(f"many {number}", Added(number=number))
            await session.save_changes()
        one = await session.load(Sum, "one")
        assert one is not None
        assert (one.version, one.total, one.seen) == (30, 165, list(range(1, 31)))
        many = await session.load_many(Sum, [f"many {number}" for number in range(10)])
        assert [(each.version, each.total) for each in many] == [(3, 3 * number) for number in range(10)]


@pytest.mark.baseline(f"{VERSIONS}.fetch_for_writing_without_appending_does_not_block_unrelated_inserts")
async def test_fetching_without_appending(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.events.start_stream("s", Added(number=1))
        await session.save_changes()
        stream = await session.events.fetch_for_writing(Sum, "s")
        assert stream.aggregate is not None
        async with asyncio.timeout(10):
            async with store.lightweight_session() as other:
                other.store(Unrelated())
                other.events.append("s", Added(number=1))
                await other.save_changes()
        session.store(Unrelated())
        await session.save_changes()
        assert await session.query(Unrelated).count() == 2


@pytest.mark.baseline(
    f"{BATCHED}.the_lock_is_held_for_a_string_identified_stream",
    f"{BATCHED}.a_mixed_batch_works_and_keeps_the_lock",
    f"{BATCHED}.an_async_snapshot_fetch_for_writing_can_come_after_other_operations",
    f"{BATCHED}.an_async_snapshot_fetch_for_writing_is_fine_first_in_its_batch",
)
@pytest.mark.parametrize("store", [SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC], indirect=True)
@pytest.mark.parametrize("exclusive_first", [False, True])
async def test_exclusive_fetches_in_a_batch(store: DocumentStore, *, exclusive_first: bool) -> None:
    async with store.lightweight_session() as session:
        session.events.start_stream("locked", Added(number=1))
        session.events.start_stream("free", Added(number=2))
        await session.save_changes()

    async with store.lightweight_session() as holder:
        exclusive = holder.events.fetch_for_exclusive_writing(Sum, "locked")
        plain = holder.events.fetch_for_writing(Sum, "free")
        count = holder.query(Unrelated).count()
        if exclusive_first:
            locked, free, found = await holder.batch(exclusive, plain, count)
        else:
            found, free, locked = await holder.batch(count, plain, exclusive)
        assert found == 0
        assert (locked.aggregate and locked.aggregate.total, free.aggregate and free.aggregate.total) == (1, 2)

        async with store.lightweight_session(options=SessionOptions(timeout=timedelta(seconds=1))) as other:
            with pytest.raises(StreamLockedError):
                await other.events.fetch_for_exclusive_writing(Sum, "locked")

        async def append() -> int:
            async with store.lightweight_session() as other:
                stream = await other.events.fetch_for_exclusive_writing(Sum, "locked")
                assert stream.aggregate is not None
                return stream.aggregate.total

        waiting = asyncio.create_task(append())
        done, _ = await asyncio.wait([waiting], timeout=0.5)
        assert not done
        locked.append(Added(number=5))
        await holder.save_changes()
        assert await waiting == 6


@pytest.mark.baseline(f"{BATCHED}.a_cancelled_execute_does_not_send_the_batch")
async def test_a_batch_that_is_cancelled_at_once(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.events.start_stream("s", Added(number=1))
        await session.save_changes()
        before = session.request_count
        reads = session.events.fetch_for_exclusive_writing(Sum, "s"), session.query(Sum).count()
        task = asyncio.create_task(session.batch(*reads))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert session.request_count == before
        async with asyncio.timeout(10), store.lightweight_session() as other:
            await other.events.fetch_for_exclusive_writing(Sum, "s")


@pytest.mark.baseline(
    f"{STREAMS}.an_untranslatable_member_expression_is_refused_not_silently_matched",
    f"{STREAMS}.an_unsupported_operator_is_refused_by_name",
)
async def test_what_streams_cannot_be_asked(store: DocumentStore) -> None:
    s = fields(StreamState)
    async with store.query_session() as session:
        with pytest.raises((ConfigurationError, AttributeError)):
            session.events.query_stream_states().where(s.nothing == 1)
        with pytest.raises(ConfigurationError, match=r"call select\(\) before distinct\(\)"):
            session.events.query_stream_states().distinct()
