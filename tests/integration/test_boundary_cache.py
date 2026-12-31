"""States that are remembered between decisions by tags have to be those that all events would result in."""

import asyncio
import random
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import DictRow
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    EventTag,
    NewEvent,
    SessionOptions,
    StoreOptions,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
    fields,
)
from pymarten.events.context import EventStoreContext
from tests.database import MartenDatabases


class StudentId(RootModel[UUID], frozen=True):
    pass


class CourseId(RootModel[UUID], frozen=True):
    pass


class Enrolled(BaseModel):
    student: Annotated[StudentId, EventTag()]
    course: Annotated[CourseId, EventTag()]
    number: int = 0


class Graded(BaseModel):
    student: Annotated[StudentId, EventTag()]
    score: int


class Noted(BaseModel):
    text: str


class Load(BaseModel):
    numbers: list[int] = []
    scores: list[int] = []
    seen: list[tuple[UUID, int, str]] = []
    """What each event says about itself, to notice if one is not used as it is stored."""

    @applies
    def enrolled(self, event: Event[Enrolled]) -> None:
        self.numbers.append(event.data.number)
        self.seen.append((event.id, event.sequence, event.timestamp.isoformat()))

    @applies
    def graded(self, event: Event[Graded]) -> None:
        self.scores.append(event.data.score)
        self.seen.append((event.id, event.sequence, event.timestamp.isoformat()))


class RefusedError(Exception):
    pass


@asynccontextmanager
async def opened(conninfo: str, schema: str, *, cached: bool = True, **settings: Any) -> AsyncGenerator[DocumentStore]:  # noqa: ANN401
    options = StoreOptions(schema=schema, auto_create=AutoCreate.CREATE_OR_UPDATE, **settings)
    store = DocumentStore(conninfo, options)
    store.events.register_tag(StudentId, "student")
    store.events.register_tag(CourseId, "course")
    store.events.register(Enrolled, Graded, Noted)
    if cached:
        store.events.cache_by_tags(Load)
    async with store:
        yield store


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
def schema() -> str:
    return f"remembered_{uuid4().hex}"


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The sequence numbers of the events that were read."""
    found: list[int] = []
    original = EventStoreContext.read_event

    async def read_event(self: EventStoreContext, row: DictRow, *args: Any, **settings: Any) -> Event[Any]:  # noqa: ANN401
        event = await original(self, row, *args, **settings)
        found.append(event.sequence)
        return event

    monkeypatch.setattr(EventStoreContext, "read_event", read_event)
    return found


async def append(store: DocumentStore, *events: BaseModel | NewEvent[Any], tenant: str | None = None) -> UUID:
    stream_id = uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream_id, *events)
        await session.save_changes()
    return stream_id


async def state_of(store: DocumentStore, query: TagQuery, tenant: str | None = None) -> tuple[Load | None, int]:
    async with store.lightweight_session(tenant=tenant) as session:
        boundary = await session.events.fetch_for_writing_by_tags(Load, query)
        return boundary.aggregate, boundary.last_sequence


def enroll(command: Enrolled, state: Load | None) -> Enrolled:
    if state is not None and len(state.numbers) >= 1000:
        raise RefusedError
    return command.model_copy(update={"number": len(state.numbers) if state else 0})


@pytest.mark.parametrize("tag_storage", TagStorage)
@pytest.mark.parametrize("tenancy", TenancyStyle)
@pytest.mark.parametrize("seed", range(3))
async def test_any_history(
    conninfo: str, schema: str, tag_storage: TagStorage, tenancy: TenancyStyle, seed: int
) -> None:
    choose = random.Random(seed)  # noqa: S311
    settings: dict[str, Any] = {"tag_storage": tag_storage, "tenancy": tenancy}
    tenants = ["berlin", "paris"] if tenancy is TenancyStyle.CONJOINED else [None]
    students, courses = [StudentId(uuid4()) for _ in range(2)], [CourseId(uuid4()) for _ in range(2)]
    streams: dict[str | None, list[UUID]] = {tenant: [] for tenant in tenants}
    archived: set[UUID] = set()

    def event() -> Enrolled | Graded:
        student = choose.choice(students)
        if choose.random() < 0.3:
            return Graded(student=student, score=choose.randrange(100))
        return Enrolled(student=student, course=choose.choice(courses), number=choose.randrange(100))

    queries = [
        *(TagQuery(tag) for tag in (*students, *courses)),
        TagQuery(students[0], courses[1]),
        TagQuery(students[1], types=[Graded]) | TagQuery(courses[0], types=[Enrolled]),
    ]
    async with (
        opened(conninfo, schema, **settings) as store,
        opened(conninfo, schema, cached=False, **settings) as other,
    ):
        for _ in range(40):
            tenant, query = choose.choice(tenants), choose.choice(queries)
            own = [stream for stream in streams[tenant] if stream not in archived]
            match choose.randrange(8):
                case 0 | 1:
                    streams[tenant].append(await append(other, *(event() for _ in range(3)), tenant=tenant))
                case 2 | 3 | 4:  # A decision that saves one or several events, not always such that it depends on.
                    async with store.lightweight_session(tenant=tenant) as session:
                        boundary = await session.events.fetch_for_writing_by_tags(Load, query)
                        boundary.append(*(event() for _ in range(choose.randrange(1, 3))))
                        await session.save_changes()
                case 5 if own:
                    async with choose.choice((store, other)).lightweight_session(tenant=tenant) as session:
                        boundary = await session.events.fetch_for_writing_by_tags(Load, query)
                        session.events.archive_stream(gone := choose.choice(own))
                        if choose.random() < 0.5:
                            boundary.append(event())
                        await session.save_changes()
                    archived.add(gone)
                case 6 if own:
                    async with other.lightweight_session(tenant=tenant) as session:
                        e = fields(Event)
                        session.events.assign_tag_where(choose.choice(courses), e.stream_id == choose.choice(own))
                        if tag_storage is TagStorage.TABLES:
                            await session.save_changes()
                case 7 if own:
                    await other.clean.delete_single_event_stream(gone := choose.choice(own), tenant=tenant)
                    streams[tenant].remove(gone)
            for each in tenants:
                for query in queries:
                    assert await state_of(store, query, each) == await state_of(other, query, each)


async def test_only_new_events_are_read(conninfo: str, schema: str, reads: list[int]) -> None:
    student, course = StudentId(uuid4()), CourseId(uuid4())
    query, command = TagQuery(student, course), Enrolled(student=student, course=course)
    async with opened(conninfo, schema) as store:
        await append(store, *(command for _ in range(20)))
        await store.decide_by_tags(Load, query, enroll, command)
        assert len(reads) == 20
        for _ in range(3):
            reads.clear()
            boundary = await store.decide_by_tags(Load, TagQuery(course, student), enroll, command)
            assert reads == [boundary.last_sequence]
        reads.clear()
        with pytest.raises(RefusedError):  # A decision against it needs no event, nor does the next.
            await store.decide_by_tags(Load, query, refuse, command)
        assert len(reads) == 1
        await state_of(store, query)
        assert len(reads) == 1
        # Somebody else, who has no idea of this.
        async with opened(conninfo, schema, cached=False) as other:
            await append(other, command)
        reads.clear()
        state, _ = await state_of(store, query)
        assert (state is not None and len(state.numbers), len(reads)) == (25, 25)


def refuse(_: Enrolled, _state: Load | None) -> Enrolled:
    raise RefusedError


async def test_the_caller_can_change_the_state(conninfo: str, schema: str) -> None:
    student, course = StudentId(uuid4()), CourseId(uuid4())
    async with opened(conninfo, schema) as store:
        await append(store, Enrolled(student=student, course=course, number=7))
        for _ in range(3):
            state, _ = await state_of(store, TagQuery(student))
            assert state is not None
            assert state.numbers == [7]
            state.numbers.append(8)


async def test_conflicts_are_found_as_before(conninfo: str, schema: str) -> None:
    student, course = StudentId(uuid4()), CourseId(uuid4())
    event = Enrolled(student=student, course=course)
    async with opened(conninfo, schema) as store:
        await append(store, event)
        await state_of(store, TagQuery(student))
        async with store.lightweight_session() as session:
            boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(student))
            await append(store, event)
            boundary.append(event)
            with pytest.raises(TagConcurrencyError) as caught:
                await session.save_changes()
        assert caught.value.last_sequence == boundary.last_sequence
        state, _ = await state_of(store, TagQuery(student))
        assert state is not None
        assert len(state.numbers) == 2


async def test_many_at_once(conninfo: str, schema: str) -> None:
    student, course = StudentId(uuid4()), CourseId(uuid4())
    command = Enrolled(student=student, course=course)
    async with opened(conninfo, schema) as store, opened(conninfo, schema) as other:

        async def work(own: DocumentStore) -> None:
            for _ in range(6):
                await own.decide_by_tags(Load, TagQuery(student), enroll, command, retries=200)

        async with asyncio.TaskGroup() as tasks:
            for own in (store, other) * 3:
                tasks.create_task(work(own))
        for own in (store, other):
            state, _ = await state_of(own, TagQuery(student))
            assert state is not None
            assert state.numbers == list(range(36))


async def test_a_transaction_that_is_undone(conninfo: str, schema: str) -> None:
    student, course = StudentId(uuid4()), CourseId(uuid4())
    command = Enrolled(student=student, course=course)
    async with opened(conninfo, schema) as store, await psycopg.AsyncConnection.connect(conninfo) as connection:
        await append(store, command)
        before = await state_of(store, TagQuery(student))
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            await connection.execute("select 1")
            await session.events.decide_by_tags(Load, TagQuery(student), enroll, command)
            await session.save_changes()
            boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(student))
            assert boundary.aggregate is not None
            assert len(boundary.aggregate.numbers) == 2
        await connection.rollback()
        assert await state_of(store, TagQuery(student)) == before


async def test_what_changes_old_events(conninfo: str, schema: str) -> None:
    student, course = StudentId(uuid4()), CourseId(uuid4())
    async with opened(conninfo, schema) as store:
        await append(store, *(Enrolled(student=student, course=course, number=n) for n in range(3)))
        async with store.lightweight_session() as session:
            first, second, _ = await session.events.query_by_tags(TagQuery(student))
            await state_of(store, TagQuery(student))
            changed = Enrolled(student=student, course=course, number=50)
            session.events.overwrite_event(replace(first, data=changed))
            await session.save_changes()
        state, _ = await state_of(store, TagQuery(student))
        assert state is not None
        assert state.numbers == [50, 1, 2]
        await store.mark_events_as_skipped([second.sequence])
        state, _ = await state_of(store, TagQuery(student))
        assert state is not None
        assert state.numbers == [50, 2]


async def test_what_was_read_before_a_change_is_not_kept_after_it(conninfo: str, schema: str) -> None:
    student = StudentId(uuid4())
    async with opened(conninfo, schema) as store, store.lightweight_session() as session:
        await append(store, Graded(student=student, score=1))
        boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(student))
        async with store.lightweight_session() as other:
            [event] = await other.events.query_by_tags(TagQuery(student))
            other.events.overwrite_event(replace(event, data=Graded(student=student, score=5)))
            await other.save_changes()
        boundary.append(Graded(student=student, score=2))
        await session.save_changes()  # Overwriting is no conflict, but this session knows the old event.
        state, _ = await state_of(store, TagQuery(student))
        assert state is not None
        assert state.scores == [5, 2]


async def test_the_events_are_not_there(conninfo: str, schema: str) -> None:
    async with opened(conninfo, schema) as store, store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(StudentId(uuid4())))
        assert (boundary.aggregate, boundary.last_sequence) == (None, 0)
        with pytest.raises(ConfigurationError, match="cache_by_tags"):
            _ = boundary.events


async def test_the_least_recently_used_is_forgotten(conninfo: str, schema: str, reads: list[int]) -> None:
    students = [StudentId(uuid4()) for _ in range(3)]
    async with opened(conninfo, schema, remembered_boundaries=2) as store:
        await append(store, *(Graded(student=student, score=1) for student in students))
        for student in students:
            await state_of(store, TagQuery(student))
        reads.clear()
        for student in (students[2], students[1], students[0]):
            await state_of(store, TagQuery(student))
        assert len(reads) == 1
    with pytest.raises(ValueError, match="at least one"):
        DocumentStore(conninfo, StoreOptions(remembered_boundaries=0))


@pytest.mark.parametrize("cached", [False, True])
async def test_a_save_can_archive_what_it_is_based_on(conninfo: str, schema: str, *, cached: bool) -> None:
    student, unused = StudentId(uuid4()), CourseId(uuid4())
    async with opened(conninfo, schema, cached=cached) as store:
        first, second = [await append(store, Graded(student=student, score=score)) for score in (1, 2)]
        async with store.lightweight_session() as session:
            boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(student, unused))
            session.events.archive_stream(first)
            boundary.append(Graded(student=student, score=3))
            await session.save_changes()
        state, _ = await state_of(store, TagQuery(student, unused))
        assert state is not None
        assert state.scores == [2, 3]
        # What somebody else takes away still counts, also next to this.
        async with store.lightweight_session() as session:
            boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(student, unused))
            session.events.archive_stream(second)
            boundary.append(Graded(student=student, score=4))
            await store.clean.delete_single_event_stream(second)
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()


@pytest.mark.parametrize("tag_storage", TagStorage)
async def test_compacting(conninfo: str, schema: str, tag_storage: TagStorage) -> None:
    student = StudentId(uuid4())
    async with opened(conninfo, schema, tag_storage=tag_storage) as store:
        stream_id = await append(store, *(Graded(student=student, score=score) for score in range(4)))
        await append(store, Graded(student=student, score=9))
        await state_of(store, TagQuery(student))
        async with store.lightweight_session() as session:
            await session.events.compact_stream(Transcript, stream_id)
            await session.save_changes()
        async with opened(conninfo, schema, cached=False, tag_storage=tag_storage) as other:
            assert await state_of(store, TagQuery(student)) == await state_of(other, TagQuery(student))


class Transcript(BaseModel):
    id: UUID
    total: int = 0

    @applies
    def graded(self, event: Graded) -> None:
        self.total += event.score


async def test_skipped_events_leave_the_aggregates_of_streams_too(conninfo: str, schema: str) -> None:
    student = StudentId(uuid4())
    async with opened(conninfo, schema) as store:
        store.events.cache_for_writing(Transcript)
        stream_id = await append(store, Graded(student=student, score=1), Graded(student=student, score=2))
        async with store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(Transcript, stream_id)
            stream.append(Graded(student=student, score=4))
            await session.save_changes()
            first, *_ = await session.events.fetch_stream(stream_id)
        await store.mark_events_as_skipped([first.sequence])
        async with store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(Transcript, stream_id)
        assert stream.aggregate is not None
        assert stream.aggregate.total == 6
