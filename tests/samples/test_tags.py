"""Samples for the page about decisions on the events of several streams."""

from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Annotated
from uuid import UUID, uuid7

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    DocumentStore,
    Event,
    EventTag,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    applies,
    fields,
    has_tag,
)


# region sample_tag_types
class StudentId(RootModel[UUID], frozen=True):
    pass


class CourseId(RootModel[UUID], frozen=True):
    pass


# endregion


# region sample_tagged_events
class CourseOpened(BaseModel):
    course: Annotated[CourseId, EventTag()]
    seats: int


class StudentEnrolled(BaseModel):
    student: Annotated[StudentId, EventTag()]
    course: Annotated[CourseId, EventTag()]


# endregion


# region sample_boundary_state
class Enrollment(BaseModel, frozen=True):
    """What the decision needs to know, from the events of one course and one student."""

    seats: dict[CourseId, int] = {}
    enrolled: list[tuple[StudentId, CourseId]] = []

    @classmethod
    def evolve(cls, state: Enrollment | None, event: CourseOpened | StudentEnrolled) -> Enrollment:
        state = state or cls()
        match event:
            case CourseOpened(course=course, seats=seats):
                return state.model_copy(update={"seats": {**state.seats, course: seats}})
            case StudentEnrolled(student=student, course=course):
                return state.model_copy(update={"enrolled": [*state.enrolled, (student, course)]})


# endregion


# region sample_boundary_decider
class Enroll(BaseModel):
    student: StudentId
    course: CourseId


class RefusedError(Exception):
    pass


def enroll(command: Enroll, state: Enrollment | None) -> StudentEnrolled:
    state = state or Enrollment()
    if sum(course == command.course for _, course in state.enrolled) >= state.seats.get(command.course, 0):
        raise RefusedError("the course is full")
    if sum(student == command.student for student, _ in state.enrolled) >= 5:
        raise RefusedError("the student has too many courses")
    return StudentEnrolled(student=command.student, course=command.course)


# endregion


@pytest.fixture
async def store(dsn: str, options: StoreOptions) -> AsyncIterator[DocumentStore]:
    store = DocumentStore(dsn, options)
    # region sample_register_tags
    store.events.register_tag(StudentId, "student")
    store.events.register_tag(CourseId, "course", stream_identity=True)
    # endregion
    store.events.register(CourseOpened, StudentEnrolled)
    async with store:
        yield store


async def _open(store: DocumentStore, seats: int) -> CourseId:
    course = CourseId(uuid7())
    async with store.lightweight_session() as session:
        session.events.append(course.root, CourseOpened(course=course, seats=seats))
        await session.save_changes()
    return course


async def test_boundary(store: DocumentStore) -> None:
    student, course = StudentId(uuid7()), await _open(store, seats=2)

    # region sample_decide_by_tags
    query = TagQuery(student) | TagQuery(course, types=[CourseOpened, StudentEnrolled])
    await store.decide_by_tags(Enrollment, query, enroll, Enroll(student=student, course=course))
    # endregion

    # region sample_session_decide_by_tags
    async with store.lightweight_session() as session:
        command = Enroll(student=StudentId(uuid7()), course=course)
        await session.events.decide_by_tags(Enrollment, TagQuery(command.student, course), enroll, command)
        await session.save_changes()  # TagConcurrencyError if others have saved events that the query finds
    # endregion
    with pytest.raises(RefusedError):
        await store.decide_by_tags(Enrollment, query, enroll, Enroll(student=student, course=course))

    async with store.lightweight_session() as session, store.lightweight_session() as other:
        # region sample_fetch_for_writing_by_tags
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(course))
        print(boundary.aggregate, len(boundary.events), boundary.last_sequence)
        boundary.append(CourseOpened(course=course, seats=30))
        # endregion
        other.events.append(course.root, StudentEnrolled(student=student, course=course))
        await other.save_changes()
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()

    async with store.lightweight_session() as session:
        # region sample_query_by_tags
        events = await session.events.query_by_tags(TagQuery(student), include_tags=True)
        state = await session.events.aggregate_by_tags(Enrollment, TagQuery(course))
        is_known = await session.events.events_exist(TagQuery(student))

        e = fields(Event)
        await session.events.query_all_raw_events().where(has_tag(student), e.version > 1).include_tags().to_list()
        # endregion
        assert events[0].tags is not None
        assert state is not None
        assert is_known

    # region sample_fetch_tag_values
    page = await store.fetch_tag_values(CourseId, limit=100)
    while page.next_after is not None:
        page = await store.fetch_tag_values(CourseId, after=page.next_after)
    # endregion


class Imported(BaseModel):
    student: UUID


async def test_other_ways_to_tag(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_tag_with
    store.events.register_tag(StudentId, "student")
    store.events.tag_with(Imported, lambda event: StudentId(event.student))
    # endregion
    student = StudentId(uuid7())
    async with store, store.lightweight_session() as session:
        # region sample_tags_of_new_event
        event = Imported(student=student.root)
        stream_id = session.events.start_stream(None, NewEvent(event, tags=[student]))
        await session.save_changes()
        # endregion
        # region sample_assign_tags
        e = fields(Event)
        session.events.assign_tag_where(StudentId(uuid7()), e.stream_id == stream_id)
        await session.save_changes()
        # endregion
        assert await session.events.events_exist(TagQuery(student))


# region sample_snapshot_by_tag
class Course(BaseModel):
    id: CourseId
    students: int = 0

    @applies
    def on_enrolled(self, _: StudentEnrolled) -> None:
        self.students += 1


# endregion


# region sample_identity_from_tag
class Student(BaseModel):
    id: StudentId
    courses: int = 0


class StudentProjection(MultiStreamProjection[Student]):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(StudentId)

    @applies
    def on_enrolled(self, _: StudentEnrolled, student: Student) -> None:
        student.courses += 1


# endregion


async def test_projections_by_tag(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_register_by_tag
    store.events.register_tag(CourseId, "course")
    store.events.register_tag(StudentId, "student")
    store.projections.snapshot(Course, SnapshotLifecycle.INLINE, by_tag=CourseId)
    store.projections.add(StudentProjection(), ProjectionLifecycle.INLINE)
    # endregion
    student, course = StudentId(uuid7()), CourseId(uuid7())
    async with store, store.lightweight_session() as session:
        session.events.start_stream(None, StudentEnrolled(student=student, course=course))
        await session.save_changes()
        assert await session.load(Course, course) == Course(id=course, students=1)
        assert await session.load(Student, student) == Student(id=student, courses=1)


async def test_hstore(dsn: str, options: StoreOptions) -> None:
    # region sample_tag_storage
    store = DocumentStore(dsn, replace(options, tag_storage=TagStorage.HSTORE))
    # endregion
    store.events.register(CourseOpened, StudentEnrolled)
    async with store:
        course = await _open(store, seats=1)
        await store.decide_by_tags(
            Enrollment, TagQuery(course), enroll, Enroll(student=StudentId(uuid7()), course=course)
        )


async def test_cache_by_tags(dsn: str, options: StoreOptions) -> None:
    # region sample_cache_by_tags
    store = DocumentStore(dsn, replace(options, remembered_boundaries=5000))
    store.events.cache_by_tags(Enrollment)
    # endregion
    store.events.register_tag(StudentId, "student")
    store.events.register_tag(CourseId, "course", stream_identity=True)
    async with store:
        course = await _open(store, seats=2)
        for _ in range(2):
            command = Enroll(student=StudentId(uuid7()), course=course)
            await store.decide_by_tags(Enrollment, TagQuery(course), enroll, command)
        with pytest.raises(RefusedError):
            await store.decide_by_tags(Enrollment, TagQuery(course), enroll, command)
