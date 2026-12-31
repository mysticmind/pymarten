"""Events that are found by their tags.

Ports ``DcbTagQueryAndConsistencyCompliance``, ``DcbTagRuleCompliance``, ``DcbTagAttributeCompliance``,
``AssignTagWhereCompliance``, ``DcbHasTagLinqCompliance``, ``EventTagReadCompliance``,
``DcbStreamIdentityTagCompliance``, ``DcbConjoinedTenancyCompliance`` and most of ``DcbDateOnlyTagCompliance``.
"""

from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from random import randrange
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel
from sqlalchemy import ColumnElement

from pymarten import (
    AmbiguousTagError,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    Event,
    EventTag,
    NewEvent,
    SnapshotLifecycle,
    StreamIdentity,
    TagConcurrencyError,
    TagQuery,
    TenancyStyle,
    applies,
    has_tag,
)
from tests.compliance.tagging import (
    AssignmentSubmitted,
    CourseId,
    CourseLoad,
    Enrollment,
    StudentEnrolled,
    StudentGraded,
    StudentId,
    TagStores,
    append,
    count,
    find,
    new_course,
    new_student,
    ports,
    tagged,
)
from tests.loose import fields

MAIN = "DcbTagQueryAndConsistency"
e = fields(Event)


def register_students(store: DocumentStore) -> None:
    store.events.register_tag(StudentId, "student", aggregate=Enrollment)
    store.events.register_tag(CourseId, "course", aggregate=Enrollment)


@pytest.fixture
async def store(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(register_students) as store:
        yield store


# Finding events


@ports(MAIN, "can_query_events_by_single_tag", "query_returns_empty_when_no_matching_tags")
async def test_finds_the_events_with_a_tag(store: DocumentStore) -> None:
    student = new_student()
    await append(store, StudentEnrolled(student="Alice"), student, new_course())
    [event] = await find(store, student)
    assert event.data == StudentEnrolled(student="Alice")
    assert event.tags is None
    assert await find(store, new_student()) == []


@ports(
    MAIN,
    "can_query_events_by_multiple_tags_with_or",
    "can_query_events_across_distinct_tag_types_with_or",
    "events_across_multiple_streams_can_be_queried_by_tag",
)
async def test_finds_the_events_with_any_of_several_tags(store: DocumentStore) -> None:
    alice, bob, course = new_student(), new_student(), new_course()
    await append(store, StudentEnrolled(student="Alice"), alice)
    await append(store, StudentEnrolled(student="Bob"), bob)
    await append(store, AssignmentSubmitted(assignment="HW1"), course)
    await append(store, AssignmentSubmitted(assignment="HW2"), alice)
    assert await count(store, TagQuery(alice, bob)) == 3
    assert await count(store, TagQuery(alice) | TagQuery(course)) == 3
    found = await find(store, alice)
    assert len({event.stream_id for event in found}) == 2


@ports(MAIN, "can_query_events_by_tag_with_event_type_filter", "events_exist_with_event_type_filter")
async def test_a_tag_can_be_limited_to_types_of_events(store: DocumentStore) -> None:
    student, course = new_student(), new_course()
    stream = await append(store, StudentEnrolled(student="Alice"), student, course)
    await append(store, AssignmentSubmitted(assignment="HW1"), student, course, stream=stream)
    [event] = await find(store, TagQuery(student, types=[AssignmentSubmitted]))
    assert event.data == AssignmentSubmitted(assignment="HW1")
    async with store.query_session() as session:
        assert await session.events.events_exist(TagQuery(student, types=[StudentEnrolled]))
        assert not await session.events.events_exist(TagQuery(student, types=[StudentGraded]))


@ports(MAIN, "query_events_ordered_by_sequence")
async def test_events_come_in_their_order(store: DocumentStore) -> None:
    student = new_student()
    async with store.lightweight_session() as session:
        for name in ("HW1", "HW2", "HW3"):
            session.events.append(uuid4(), tagged(AssignmentSubmitted(assignment=name), student))
        await session.save_changes()
    found = await find(store, student)
    assert [event.data.assignment for event in found] == ["HW1", "HW2", "HW3"]
    assert [event.sequence for event in found] == sorted(event.sequence for event in found)


@ports(MAIN, "can_aggregate_events_by_tags", "aggregate_by_tags_returns_null_when_no_events")
async def test_builds_an_aggregate_from_events_with_tags(store: DocumentStore) -> None:
    student, course = new_student(), new_course()
    await append(store, StudentEnrolled(student="Alice"), student)
    await append(store, AssignmentSubmitted(assignment="HW1"), course)
    async with store.query_session() as session:
        enrollment = await session.events.aggregate_by_tags(Enrollment, TagQuery(student, course))
        assert enrollment is not None
        assert (enrollment.student, enrollment.assignments) == ("Alice", ["HW1"])
        assert await session.events.aggregate_by_tags(Enrollment, TagQuery(new_student())) is None


@ports(
    MAIN,
    "can_aggregate_by_tags_into_identity_less_boundary_aggregate",
    "can_fetch_for_writing_by_tags_with_identity_less_boundary_aggregate",
    "can_fetch_for_writing_by_tags_with_a_boundary_aggregate_inferred_from_its_use",
)
async def test_an_aggregate_needs_no_id(store: DocumentStore) -> None:
    student = new_student()
    await append(store, StudentEnrolled(student="Alice"), student)
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(CourseLoad, TagQuery(student))
        assert boundary.aggregate == CourseLoad(enrollments=1)
        assert boundary.last_sequence > 0
        boundary.append(tagged(AssignmentSubmitted(assignment="HW1"), student))
        await session.save_changes()
        after = await session.events.aggregate_by_tags(CourseLoad, TagQuery(student))
    assert after == CourseLoad(enrollments=1, assignments=1)


@ports(
    MAIN, "events_exist_returns_true_when_matching_events_found", "events_exist_returns_false_when_no_matching_events"
)
async def test_tells_whether_there_are_events(store: DocumentStore) -> None:
    student = new_student()
    await append(store, StudentEnrolled(student="Alice"), student)
    async with store.query_session() as session:
        assert await session.events.events_exist(TagQuery(student))
        assert not await session.events.events_exist(TagQuery(new_student()))


@ports(
    MAIN,
    "events_exist_via_batch_query_positive",
    "events_exist_via_batch_query_negative",
    "query_and_aggregate_by_tags_in_a_query_session_batch",
    "tag_queries_answer_through_a_plain_query_session",
)
async def test_can_be_read_in_a_batch_of_a_query_session(store: DocumentStore) -> None:
    student, course = new_student(), new_course()
    await append(store, StudentEnrolled(student="Alice"), student, course)
    await append(store, AssignmentSubmitted(assignment="HW1"), student, course)
    async with store.query_session() as session:
        events, enrollment, missing, exist, nothing = await session.batch(
            session.events.query_by_tags(TagQuery(student)),
            session.events.aggregate_by_tags(Enrollment, TagQuery(student, course)),
            session.events.aggregate_by_tags(Enrollment, TagQuery(new_student())),
            session.events.events_exist(TagQuery(student)),
            session.events.events_exist(TagQuery(new_student())),
        )
    assert [event.data for event in events] == [
        StudentEnrolled(student="Alice"),
        AssignmentSubmitted(assignment="HW1"),
    ]
    assert enrollment is not None
    assert enrollment.assignments == ["HW1"]
    assert missing is None
    assert (exist, nothing) == (True, False)


@ports(MAIN, "a_batched_tag_query_needs_a_condition", "fetch_for_writing_by_tags_throws_on_empty_query")
def test_a_query_needs_a_tag() -> None:
    with pytest.raises(ValueError, match="at least one"):
        TagQuery()


async def test_unregistered_tags_cannot_be_found(store: DocumentStore) -> None:
    with pytest.raises(ConfigurationError, match="RegionId is not a registered tag type"):
        await find(store, RegionId(uuid4()))


# Boundaries


@ports(MAIN, "can_fetch_for_writing_by_tags_happy_path", "can_fetch_for_writing_by_tags_via_batch_query")
async def test_a_boundary_appends_events(store: DocumentStore) -> None:
    student = new_student()
    await append(store, StudentEnrolled(student="Alice"), student)
    async with store.lightweight_session() as session:
        [boundary] = await session.batch(session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student)))
        assert boundary.aggregate is not None
        assert boundary.aggregate.student == "Alice"
        assert len(boundary.events) == 1
        assert boundary.last_sequence == boundary.events[0].sequence
        boundary.append(tagged(AssignmentSubmitted(assignment="HW1"), student))
        await session.save_changes()
    assert await count(store, student) == 2


@ports(MAIN, "fetch_for_writing_appends_to_existing_tag_derived_stream_without_collision")
async def test_a_boundary_appends_to_the_stream_of_a_tag(store: DocumentStore) -> None:
    student = new_student()
    await append(store, StudentEnrolled(student="Alice"), student, stream=student.root)
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student))
        boundary.append(tagged(AssignmentSubmitted(assignment="HW1"), student))
        await session.save_changes()
        assert len(await session.events.fetch_stream(student.root)) == 2


@ports(
    MAIN,
    "fetch_for_writing_by_tags_detects_concurrency_violation",
    "a_concurrency_violation_names_the_conflicting_sequence_and_event_type",
    "batch_query_fetch_for_writing_by_tags_detects_concurrency_violation",
    "a_batched_boundary_violation_names_the_conflicting_sequence",
)
async def test_a_boundary_notices_other_events(store: DocumentStore) -> None:
    student, course = new_student(), new_course()
    stream = await append(store, StudentEnrolled(student="Alice"), student, course)
    query = TagQuery(student)
    async with store.lightweight_session() as session:
        [boundary] = await session.batch(session.events.fetch_for_writing_by_tags(Enrollment, query))
        await append(store, AssignmentSubmitted(assignment="other"), student, course, stream=stream)
        boundary.append(tagged(AssignmentSubmitted(assignment="HW1"), student, course))
        with pytest.raises(TagConcurrencyError) as caught:
            await session.save_changes()
    [_, other] = await find(store, student)
    error = caught.value
    assert error.query is query
    assert error.last_sequence == boundary.last_sequence
    assert error.conflicting_tags == (student,)
    assert (error.conflicting_sequence, error.conflicting_event_type) == (other.sequence, "assignment_submitted")
    assert f"assignment_submitted, sequence {other.sequence}) was appended after sequence" in str(error)


@ports(MAIN, "a_concurrency_violation_names_only_the_tags_that_moved")
async def test_a_conflict_names_only_the_tags_that_others_used(store: DocumentStore) -> None:
    student, course = new_student(), new_course()
    await append(store, StudentEnrolled(student="Alice"), student, course)
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student, course))
        await append(store, StudentEnrolled(student="Bob"), new_student(), course)
        boundary.append(tagged(AssignmentSubmitted(assignment="HW1"), student, course))
        with pytest.raises(TagConcurrencyError) as caught:
            await session.save_changes()
    assert caught.value.conflicting_tags == (course,)
    assert str(course.root) in str(caught.value)
    assert str(student.root) not in str(caught.value)


@ports(MAIN, "a_concurrency_violation_reports_the_first_conflicting_event_and_every_tag_that_moved")
async def test_a_conflict_names_the_first_event_and_all_tags(store: DocumentStore) -> None:
    student, course = new_student(), new_course()
    await append(store, StudentEnrolled(student="Alice"), student, course)
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student, course))
        await append(store, StudentEnrolled(student="Bob"), new_student(), course)
        await append(store, AssignmentSubmitted(assignment="late"), student)
        boundary.append(tagged(AssignmentSubmitted(assignment="HW1"), student, course))
        with pytest.raises(TagConcurrencyError) as caught:
            await session.save_changes()
    [_, first, _] = await find(store, TagQuery(student, course))
    assert caught.value.conflicting_tags == (student, course)
    assert caught.value.conflicting_sequence == first.sequence
    assert caught.value.conflicting_event_type == "student_enrolled"


@ports(
    MAIN,
    "fetch_for_writing_with_empty_result_still_enforces_consistency",
    "a_violation_of_an_empty_boundary_names_the_event_that_appeared",
)
async def test_a_boundary_without_events_is_guarded_too(store: DocumentStore) -> None:
    student = new_student()
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student))
        assert (boundary.aggregate, boundary.events, boundary.last_sequence) == (None, (), 0)
        await append(store, StudentEnrolled(student="Alice"), student)
        boundary.append(tagged(StudentEnrolled(student="Alice"), student))
        with pytest.raises(TagConcurrencyError) as caught:
            await session.save_changes()
    [only] = await find(store, student)
    assert caught.value.conflicting_sequence == only.sequence
    assert caught.value.conflicting_tags == (student,)


@ports(MAIN, "fetch_for_writing_by_tags_no_violation_when_unrelated_events_appended")
async def test_events_with_other_tags_do_not_matter(store: DocumentStore) -> None:
    student, course = new_student(), new_course()
    await append(store, StudentEnrolled(student="Alice"), student, course)
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student))
        await append(store, StudentEnrolled(student="Bob"), new_student(), course)
        boundary.append(tagged(AssignmentSubmitted(assignment="HW1"), student, course))
        await session.save_changes()
    assert await count(store, course) == 3


@ports(MAIN, "a_batched_aggregate_by_tags_adds_no_boundary_check_to_the_save")
async def test_only_reading_guards_nothing(store: DocumentStore) -> None:
    student = new_student()
    await append(store, StudentEnrolled(student="Alice"), student)
    async with store.lightweight_session() as session:
        await session.events.aggregate_by_tags(Enrollment, TagQuery(student))
        await append(store, AssignmentSubmitted(assignment="HW1"), student)
        session.events.append(uuid4(), tagged(AssignmentSubmitted(assignment="HW2"), student))
        await session.save_changes()
    assert await count(store, student) == 3


@ports(MAIN, "append_event_with_inferred_tags_from_properties", "append_already_wrapped_event_with_explicit_tags_works")
@pytest.mark.parametrize("explicit", [True, False])
async def test_a_boundary_finds_tags_in_the_event(store: DocumentStore, explicit: bool) -> None:
    student, course = new_student(), new_course()
    await append(store, StudentEnrolled(student="Alice"), student, course)
    graded = StudentGraded(student_id=student, course_id=course, grade=95)
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student))
        boundary.append(tagged(graded, student, course) if explicit else graded)
        await session.save_changes()
    assert [event.data for event in await find(store, course)][1:] == [graded]


@ports(MAIN, "append_event_with_no_tags_and_no_inferable_properties_throws")
async def test_a_boundary_refuses_events_without_tags(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(new_student()))
        with pytest.raises(ConfigurationError, match="StudentEnrolled has no tags"):
            boundary.append(StudentEnrolled(student="Alice"))


@ports(MAIN, "append_event_with_tag_having_no_aggregate_type_creates_new_stream")
async def test_without_an_aggregate_each_event_starts_a_stream(tag_stores: TagStores) -> None:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(StudentId, "student", aggregate=Enrollment)
        store.events.register_tag(CourseId, "course")

    student, course = new_student(), new_course()
    async with tag_stores.open(register) as store, store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student))
        boundary.append(tagged(StudentGraded(student_id=student, course_id=course, grade=90), course))
        await session.save_changes()
        [event] = await session.events.query_by_tags(TagQuery(course))
        assert event.stream_id not in (student.root, course.root)


# Types that nobody registered


class TicketId(RootModel[UUID]):
    pass


class TicketRaised(BaseModel):
    title: str


class TicketTriaged(BaseModel):
    priority: str


class Ticket(BaseModel):
    id: TicketId
    title: str = ""
    priority: str | None = None

    @applies
    def on_raised(self, event: TicketRaised) -> None:
        self.title = event.title

    @applies
    def on_triaged(self, event: TicketTriaged) -> None:
        self.priority = event.priority


@pytest.mark.compliance(
    "DcbTagLifecycleCompliance.discovery_keeps_an_identity_it_can_store",
)
@ports(
    MAIN,
    "a_projection_identity_can_be_queried_as_a_tag_without_registering_it",
    "a_discovered_tag_type_bounds_the_projected_aggregate",
)
async def test_typed_ids_of_aggregates_are_tag_types(tag_stores: TagStores) -> None:
    ticket = TicketId(uuid4())
    async with tag_stores.open(lambda store: store.projections.snapshot(Ticket, SnapshotLifecycle.INLINE)) as store:
        await append(store, TicketRaised(title="Printer"), ticket, stream=ticket.root)
        await append(store, TicketRaised(title="Coffee"), TicketId(uuid4()))
        async with store.lightweight_session() as session:
            boundary = await session.events.fetch_for_writing_by_tags(Ticket, TagQuery(ticket))
            assert boundary.aggregate is not None
            assert boundary.aggregate.title == "Printer"
            boundary.append(tagged(TicketTriaged(priority="High"), ticket))
            await session.save_changes()
            # Because the type has an aggregate, the event went to the stream of the ticket.
            stored = await session.load(Ticket, ticket)
        assert stored == Ticket(id=ticket, title="Printer", priority="High")


async def test_can_do_without_types_that_nobody_registered(tag_stores: TagStores) -> None:
    def register(store: DocumentStore) -> None:
        store.projections.snapshot(Ticket, SnapshotLifecycle.INLINE)

    async with tag_stores.open(register, auto_discover_tag_types=False) as store:
        with pytest.raises(ConfigurationError, match="TicketId is not a registered tag type"):
            await append(store, TicketRaised(title="Printer"), TicketId(uuid4()))


# Tags that events have by themselves


class RosterStudentId(RootModel[UUID]):
    pass


class RosterCourseId(RootModel[UUID]):
    pass


class RosterTermId(RootModel[UUID]):
    pass


class RosterSectionId(RootModel[UUID]):
    pass


class RosterCourseEvent(BaseModel):
    course: Annotated[RosterCourseId, EventTag()]


class RosterUpdated(RosterCourseEvent):
    student: Annotated[RosterStudentId, EventTag()]
    change: str = ""


class RosterSeatReserved(RosterCourseEvent):
    seats: int


class RosterNoteAdded(BaseModel):
    course: Annotated[RosterCourseId | None, EventTag()]
    note: str


class RosterSectionMoved(BaseModel):
    section: Annotated[RosterSectionId, EventTag()]


class RosterAnnouncement(BaseModel):
    text: str


class RosterLoad(BaseModel):
    updates: int = 0
    seats: int = 0

    @applies
    def on_update(self, _: RosterUpdated) -> None:
        self.updates += 1

    @applies
    def on_reservation(self, event: RosterSeatReserved) -> None:
        self.seats += event.seats


def register_roster(store: DocumentStore) -> None:
    store.events.register_tag(RosterStudentId)
    store.events.register_tag(RosterCourseId)
    store.events.register_tag(RosterTermId)


FIELDS = "DcbTagAttribute"


@pytest.fixture
async def roster(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(register_roster) as store:
        yield store


@ports(
    FIELDS,
    "dcb_tag_members_tag_an_ordinary_append",
    "an_envelope_built_first_carries_the_tags",
    "a_member_declared_on_a_base_type_tags_the_derived_event",
    "a_field_can_carry_the_tag",
)
async def test_marked_fields_are_tags(roster: DocumentStore) -> None:
    student, course = RosterStudentId(uuid4()), RosterCourseId(uuid4())
    async with roster.lightweight_session() as session:
        stream = session.events.start_stream(None, RosterUpdated(student=student, course=course, change="enrolled"))
        await session.save_changes()
        session.events.append(stream, RosterUpdated(student=student, course=course, change="moved"))
        await session.save_changes()
    await append(roster, RosterSeatReserved(course=course, seats=3))
    assert await count(roster, student) == 2
    found = await find(roster, course, include_tags=True)
    assert [event.tags for event in found] == [(course, student), (course, student), (course,)]


@ports(FIELDS, "a_null_member_adds_no_tag")
async def test_a_missing_value_is_no_tag(roster: DocumentStore) -> None:
    course = RosterCourseId(uuid4())
    await append(roster, RosterNoteAdded(course=None, note="none"))
    await append(roster, RosterNoteAdded(course=course, note="one"))
    assert [event.data.note for event in await find(roster, course)] == ["one"]


@ports(FIELDS, "an_explicit_tag_wins_over_the_member")
async def test_a_tag_of_the_event_wins_over_a_field(roster: DocumentStore) -> None:
    student, declared, given = RosterStudentId(uuid4()), RosterCourseId(uuid4()), RosterCourseId(uuid4())
    await append(roster, RosterUpdated(student=student, course=declared), given)
    assert [await count(roster, tag) for tag in (given, declared, student)] == [1, 0, 1]


@ports(FIELDS, "a_dcb_tag_member_type_is_discovered_without_registering_it")
async def test_types_of_marked_fields_are_tag_types(tag_stores: TagStores) -> None:
    course = RosterCourseId(uuid4())
    async with (
        tag_stores.open(lambda store: store.events.register(RosterSeatReserved)) as store,
        store.lightweight_session() as session,
    ):
        await append(store, RosterSeatReserved(course=course, seats=1))
        await append(store, RosterSeatReserved(course=RosterCourseId(uuid4()), seats=5))
        boundary = await session.events.fetch_for_writing_by_tags(RosterLoad, TagQuery(course))
        assert boundary.aggregate == RosterLoad(seats=1)
        boundary.append(RosterSeatReserved(course=course, seats=2))
        await session.save_changes()
        assert await count(store, course) == 2


@ports(
    FIELDS, "a_member_of_an_unregistered_tag_type_is_refused", "an_explicit_tag_of_an_unregistered_tag_type_is_refused"
)
async def test_refuses_tags_of_unregistered_types(roster: DocumentStore) -> None:
    section = RosterSectionId(uuid4())
    for event in (RosterSectionMoved(section=section), tagged(RosterAnnouncement(text="moved"), section)):
        with pytest.raises(ConfigurationError, match="RosterSectionId is not a registered tag type"):
            await append(roster, event)


@ports(FIELDS, "a_boundary_appends_by_the_declared_tags", "a_declared_tag_is_part_of_the_consistency_boundary")
async def test_marked_fields_are_guarded_too(roster: DocumentStore) -> None:
    course, student = RosterCourseId(uuid4()), RosterStudentId(uuid4())
    query = TagQuery(course)
    await append(roster, RosterSeatReserved(course=course, seats=2))
    async with roster.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(RosterLoad, query)
        boundary.append(RosterUpdated(student=student, course=course))
        await session.save_changes()
        assert await session.events.aggregate_by_tags(RosterLoad, query) == RosterLoad(updates=1, seats=2)
        boundary = await session.events.fetch_for_writing_by_tags(RosterLoad, query)
        await append(roster, RosterSeatReserved(course=course, seats=1))
        boundary.append(RosterSeatReserved(course=course, seats=1))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()


@ports(FIELDS, "declared_tags_compose_with_tag_rules")
async def test_a_field_wins_over_a_rule(tag_stores: TagStores) -> None:
    student, course = RosterStudentId(uuid4()), RosterCourseId(uuid4())
    ruled, term = RosterCourseId(uuid4()), RosterTermId(uuid4())

    def register(store: DocumentStore) -> None:
        register_roster(store)
        store.events.tag_with(RosterUpdated, lambda _: ruled)
        store.events.tag_with(BaseModel, lambda event: [term] if isinstance(event, RosterUpdated) else None)

    async with tag_stores.open(register) as store:
        await append(store, RosterUpdated(student=student, course=course))
        assert [await count(store, tag) for tag in (course, ruled, term, student)] == [1, 0, 1, 1]


# Rules


class InvoiceId(RootModel[UUID]):
    pass


class LineId(RootModel[UUID]):
    pass


class InvoiceEvent(BaseModel):
    invoice: UUID


class InvoiceRaised(InvoiceEvent):
    amount: Decimal


class LineInvoiced(InvoiceEvent):
    line: UUID


class InvoiceTotal(BaseModel):
    total: Decimal = Decimal(0)
    lines: int = 0

    @applies
    def on_raised(self, event: InvoiceRaised) -> None:
        self.total += event.amount

    @applies
    def on_line(self, _: LineInvoiced) -> None:
        self.lines += 1


def register_invoices(store: DocumentStore) -> None:
    store.events.register_tag(InvoiceId)
    store.events.register_tag(LineId)


def invoice_of(event: InvoiceEvent) -> InvoiceId | None:
    return None if isinstance(event, InvoiceRaised) and event.amount == 0 else InvoiceId(event.invoice)


@pytest.fixture
async def invoices(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    def register(store: DocumentStore) -> None:
        register_invoices(store)
        store.events.tag_with(InvoiceEvent, invoice_of)
        store.events.tag_with(LineInvoiced, lambda event: LineId(event.line))

    async with tag_stores.open(register) as store:
        yield store


@ports(
    "DcbTagRule",
    "a_rule_tags_an_ordinary_append",
    "an_event_no_rule_matches_is_left_alone",
    "a_rule_that_returns_null_leaves_the_event_untagged",
    "a_typed_rule_tags_exactly_like_an_untyped_one",
)
async def test_rules_give_tags(invoices: DocumentStore) -> None:
    free, paid, line = uuid4(), uuid4(), uuid4()
    await append(invoices, InvoiceRaised(invoice=free, amount=Decimal(0)))
    await append(invoices, InvoiceRaised(invoice=paid, amount=Decimal(7)))
    await append(invoices, LineInvoiced(invoice=paid, line=line))
    await append(invoices, RosterAnnouncement(text="not an invoice"))
    assert await count(invoices, InvoiceId(free)) == 0
    assert await count(invoices, InvoiceId(paid)) == 2
    assert [event.data for event in await find(invoices, LineId(line))] == [LineInvoiced(invoice=paid, line=line)]


@ports("DcbTagRule", "an_explicit_tag_wins_over_the_rule", "a_rule_and_an_explicit_tag_of_another_type_both_land")
async def test_a_tag_of_the_event_wins_over_a_rule(invoices: DocumentStore) -> None:
    invoice, given, line = uuid4(), uuid4(), uuid4()
    await append(invoices, InvoiceRaised(invoice=invoice, amount=Decimal(1)), InvoiceId(given))
    assert [await count(invoices, InvoiceId(tag)) for tag in (given, invoice)] == [1, 0]
    await append(invoices, InvoiceRaised(invoice=invoice, amount=Decimal(1)), LineId(line))
    assert [await count(invoices, tag) for tag in (InvoiceId(invoice), LineId(line))] == [1, 1]


@ports("DcbTagRule", "one_store_wide_rule_can_carry_every_tag")
async def test_one_rule_can_give_all_tags(tag_stores: TagStores) -> None:
    def tags_of(event: BaseModel) -> list[RootModel[Any]]:
        match event:
            case LineInvoiced():
                return [InvoiceId(event.invoice), LineId(event.line)]
            case InvoiceEvent():
                return [InvoiceId(event.invoice)]
            case _:
                return []

    def register(store: DocumentStore) -> None:
        register_invoices(store)
        store.events.tag_with(BaseModel, tags_of)

    invoice, line = uuid4(), uuid4()
    async with tag_stores.open(register) as store:
        await append(store, InvoiceRaised(invoice=invoice, amount=Decimal(4)))
        await append(store, LineInvoiced(invoice=invoice, line=line))
        await append(store, RosterAnnouncement(text="not an invoice"))
        assert [await count(store, tag) for tag in (InvoiceId(invoice), LineId(line))] == [2, 1]


@ports("DcbTagRule", "a_rule_producing_an_unregistered_tag_type_says_so")
async def test_a_rule_can_only_give_registered_tags(tag_stores: TagStores) -> None:
    def register(store: DocumentStore) -> None:
        store.events.tag_with(RosterAnnouncement, lambda _: InvoiceId(uuid4()))

    async with tag_stores.open(register) as store:
        with pytest.raises(ConfigurationError, match="InvoiceId is not a registered tag type"):
            await append(store, RosterAnnouncement(text="boom"))


@ports("DcbTagRule", "a_rule_tags_what_a_boundary_appends", "a_rule_derived_tag_is_part_of_the_consistency_boundary")
async def test_tags_of_rules_are_guarded_too(invoices: DocumentStore) -> None:
    invoice = uuid4()
    query = TagQuery(InvoiceId(invoice))
    await append(invoices, InvoiceRaised(invoice=invoice, amount=Decimal(10)))
    async with invoices.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(InvoiceTotal, query)
        boundary.append(LineInvoiced(invoice=invoice, line=uuid4()))
        await session.save_changes()
        total = await session.events.aggregate_by_tags(InvoiceTotal, query)
        assert total == InvoiceTotal(total=Decimal(10), lines=1)
        boundary = await session.events.fetch_for_writing_by_tags(InvoiceTotal, query)
        await append(invoices, InvoiceRaised(invoice=invoice, amount=Decimal(1)))
        boundary.append(LineInvoiced(invoice=invoice, line=uuid4()))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()


# Tags for events that are stored already


class RegionId(RootModel[UUID]):
    pass


class OrderPlaced(BaseModel):
    number: str


class OrderShipped(BaseModel):
    number: str


class OrderCancelled(BaseModel):
    number: str


def new_region() -> RegionId:
    return RegionId(uuid4())


@pytest.fixture
async def orders(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(lambda store: store.events.register_tag(RegionId, "region")) as store:
        yield store


async def assign(
    store: DocumentStore, tag: RootModel[Any], *conditions: ColumnElement[bool], tenant: str | None = None
) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.assign_tag_where(tag, *conditions)
        await session.save_changes()


@ports(
    "AssignTagWhere",
    "assign_tag_where_by_event_type_name",
    "assign_tag_where_with_compound_predicate",
    "assign_tag_where_is_idempotent",
)
async def test_assigns_a_tag_by_the_type_of_events(orders: DocumentStore) -> None:
    async with orders.lightweight_session() as session:
        session.events.append(uuid4(), OrderPlaced(number="1"), OrderShipped(number="1"), OrderCancelled(number="1"))
        await session.save_changes()
    east, west = new_region(), new_region()
    for _ in range(2):
        await assign(orders, east, e.type_name == "order_placed")
    assert [event.data for event in await find(orders, east)] == [OrderPlaced(number="1")]
    await assign(orders, west, e.type_name.in_(["order_placed", "order_cancelled"]))
    assert [type(event.data) for event in await find(orders, west)] == [OrderPlaced, OrderCancelled]


@ports("AssignTagWhere", "assign_tag_where_by_stream_id", "assign_tag_where_does_not_affect_unmatched_events")
async def test_assigns_a_tag_by_stream(orders: DocumentStore) -> None:
    first, second = [await append(orders, OrderPlaced(number=number)) for number in ("1", "2")]
    east, west = new_region(), new_region()
    await assign(orders, east, e.stream_id == first)
    await assign(orders, west, e.stream_id == second)
    assert [event.stream_id for event in await find(orders, east)] == [first]
    assert [event.stream_id for event in await find(orders, west)] == [second]


@ports("AssignTagWhere", "assign_tag_where_throws_for_unregistered_tag_type")
async def test_assigns_only_registered_tags(orders: DocumentStore) -> None:
    async with orders.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="not a registered tag type"):
            session.events.assign_tag_where(InvoiceId(uuid4()), e.sequence > 0)
        with pytest.raises(ConfigurationError, match="which events"):
            session.events.assign_tag_where(new_region())


# Tags as conditions of other queries

HAS_TAG = "DcbHasTagLinq"


@ports(
    HAS_TAG,
    "has_tag_matches_only_events_carrying_that_tag_value",
    "has_tag_composes_with_a_normal_event_predicate_in_one_where",
    "has_tag_composes_with_a_timestamp_predicate",
    "and_of_two_tag_predicates_requires_both_tags",
)
async def test_a_tag_can_be_a_condition(store: DocumentStore) -> None:
    alice, math = new_student(), new_course()
    await append(store, StudentEnrolled(student="Alice", course="Math"), alice, math)
    await append(store, AssignmentSubmitted(assignment="HW1"), alice)
    await append(store, StudentEnrolled(student="Bob"), new_student())

    async with store.query_session() as session:
        query = session.events.query_all_raw_events()
        assert await query.where(has_tag(alice)).count() == 2
        [event] = await query.where(has_tag(alice), e.type_name == "student_enrolled").to_list()
        assert event.data == StudentEnrolled(student="Alice", course="Math")
        assert await query.where(has_tag(alice), e.timestamp > datetime.now(UTC) - timedelta(days=1)).count() == 2
        assert await query.where(has_tag(alice), has_tag(math)).count() == 1
        assert await query.where(~has_tag(alice)).count() == 1


@ports(HAS_TAG, "has_tag_for_an_unregistered_tag_type_throws")
async def test_an_unregistered_tag_cannot_be_a_condition(store: DocumentStore) -> None:
    async with store.query_session() as session:
        with pytest.raises(ConfigurationError, match="not a registered tag type"):
            await session.events.query_all_raw_events().where(has_tag(new_region())).to_list()


async def test_only_events_have_tags(store: DocumentStore) -> None:
    async with store.query_session() as session:
        with pytest.raises(ConfigurationError, match="only queries for events"):
            await session.query(Enrollment).where(has_tag(new_student())).to_list()


# Reading tags

READ = "EventTagRead"


class DepotId(RootModel[UUID]):
    pass


class RouteCode(RootModel[str]):
    pass


class ToteScanned(BaseModel):
    where: str


def register_depots(store: DocumentStore) -> None:
    store.events.register_tag(DepotId, "depot")
    store.events.register_tag(RouteCode, "route")


@pytest.fixture
async def depots(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(register_depots) as store:
        yield store


@ports(
    READ,
    "an_event_query_including_tags_carries_every_tag_of_each_event",
    "an_untagged_event_read_with_its_tags_carries_an_empty_list",
    "including_tags_returns_the_same_events_and_total",
    "a_later_page_carries_its_own_events_tags",
    "a_tag_condition_query_including_tags_carries_the_tags_it_did_not_select_on",
    "a_tag_values_query_including_tags_carries_every_tag",
)
async def test_a_query_can_read_tags(depots: DocumentStore) -> None:
    depot, north, south = DepotId(uuid4()), RouteCode('no"r\\th'), RouteCode("south, 1")
    await append(depots, ToteScanned(where="Leeds"), depot, north)
    await append(depots, ToteScanned(where="York"), south)
    await append(depots, ToteScanned(where="Hull"))
    async with depots.query_session() as session:
        query = session.events.query_all_raw_events().order_by(e.sequence)
        assert [event.tags for event in await query.include_tags().to_list()] == [(depot, north), (south,), ()]
        assert [event.tags for event in await query.to_list()] == [None, None, None]
        assert [event.tags for event in await query.include_tags().offset(1).limit(1).to_list()] == [(south,)]
        [event] = await query.include_tags().where(has_tag(north)).to_list()
        assert event.tags == (depot, north)


@ports(
    READ,
    "an_event_matching_several_conditions_carries_each_tag_once",
    "query_by_tags_including_tags_carries_every_tag",
    "query_by_tags_without_including_tags_answers_as_the_original_overload",
)
@ports(MAIN, "a_query_session_reads_tags_back_when_asked")
async def test_a_query_for_tags_can_read_them_all(depots: DocumentStore) -> None:
    depot, route = DepotId(uuid4()), RouteCode("north01")
    await append(depots, ToteScanned(where="Leeds"), depot, route)
    await append(depots, ToteScanned(where="York"), depot)
    found = await find(depots, TagQuery(depot, route), include_tags=True)
    assert [event.tags for event in found] == [(depot, route), (depot,)]
    assert [event.sequence for event in await find(depots, depot)] == [event.sequence for event in found]


# The streams that boundaries append to

IDENTITY = "DcbStreamIdentityTag"


class VoyageId(RootModel[UUID]):
    pass


class PassengerId(RootModel[UUID]):
    pass


class ShipId(RootModel[UUID]):
    pass


class DeckNumber(RootModel[int]):
    pass


class BerthCode(RootModel[str]):
    pass


class VoyageBooked(BaseModel):
    voyage: VoyageId
    fare: Decimal


class VoyageCharged(BaseModel):
    amount: Decimal


class VoyageBoarded(BaseModel):
    voyage: VoyageId
    passenger: PassengerId


class ShipInspected(BaseModel):
    inspector: str


class VoyageSpending(BaseModel):
    fare: Decimal = Decimal(0)

    @applies
    def on_booked(self, event: VoyageBooked) -> None:
        self.fare = event.fare


class VoyageLedger(BaseModel):
    id: UUID
    total: Decimal = Decimal(0)

    @applies
    def on_booked(self, event: VoyageBooked) -> None:
        self.total = event.fare

    @applies
    def on_charged(self, event: VoyageCharged) -> None:
        self.total += event.amount


class ShipLog(BaseModel):
    id: UUID


@pytest.fixture
async def voyages(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(VoyageId, "voyage", stream_identity=True)
        store.events.register_tag(PassengerId, "passenger", stream_identity=True)
        store.events.register_tag(ShipId, "ship", aggregate=ShipLog)
        store.events.register_tag(DeckNumber, "deck")
        store.projections.snapshot(VoyageLedger, SnapshotLifecycle.INLINE)

    async with tag_stores.open(register) as store:
        yield store


async def decide(store: DocumentStore, voyage: VoyageId, *events: BaseModel | NewEvent[Any]) -> None:
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(VoyageSpending, TagQuery(voyage))
        boundary.append(*events)
        await session.save_changes()


def booked(voyage: VoyageId) -> VoyageBooked:
    return VoyageBooked(voyage=voyage, fare=Decimal(100))


def charged(amount: int = 5) -> VoyageCharged:
    return VoyageCharged(amount=Decimal(amount))


async def versions(store: DocumentStore, stream_id: UUID | str) -> list[int]:
    async with store.query_session() as session:
        return [event.version for event in await session.events.fetch_stream(stream_id)]


@ports(
    IDENTITY,
    "a_boundary_appends_a_voyages_events_to_the_voyages_stream",
    "the_document_over_the_tag_can_be_a_plain_single_stream_snapshot",
)
async def test_a_stream_identity_names_the_stream(voyages: DocumentStore) -> None:
    voyage = VoyageId(uuid4())
    await decide(voyages, voyage, booked(voyage))
    await decide(voyages, voyage, tagged(charged(30), voyage), tagged(charged(12), voyage))
    assert await versions(voyages, voyage.root) == [1, 2, 3]
    assert await count(voyages, voyage) == 3
    async with voyages.query_session() as session:
        assert await session.load(VoyageLedger, voyage.root) == VoyageLedger(id=voyage.root, total=Decimal(142))


@ports(
    IDENTITY,
    "a_plain_tag_beside_it_does_not_change_the_stream",
    "a_stream_identity_tag_routes_before_a_for_aggregate_tag_written_ahead_of_it",
    "an_event_with_no_stream_identity_tag_routes_by_for_aggregate_as_before",
    "the_same_value_tagged_twice_is_one_stream",
)
async def test_a_stream_identity_comes_before_other_tags(voyages: DocumentStore) -> None:
    voyage, ship = VoyageId(uuid4()), ShipId(uuid4())
    inspected = ShipInspected(inspector="Ahab")
    await decide(voyages, voyage, tagged(charged(), DeckNumber(4), voyage))
    await decide(voyages, voyage, tagged(inspected, ship, voyage))
    await decide(voyages, voyage, tagged(charged(), voyage, voyage))
    assert await versions(voyages, voyage.root) == [1, 2, 3]
    assert await versions(voyages, ship.root) == []
    await decide(voyages, voyage, tagged(inspected, ship))
    async with voyages.query_session() as session:
        state = await session.events.fetch_stream_state(ship.root)
    assert state is not None
    assert (state.version, state.aggregate_type) == (1, "ship_log")


@ports(IDENTITY, "without_the_declaration_each_event_gets_a_stream_of_its_own")
async def test_a_plain_tag_names_no_stream(tag_stores: TagStores) -> None:
    voyage = VoyageId(uuid4())
    async with tag_stores.open(lambda store: store.events.register_tag(VoyageId, "voyage")) as store:
        await decide(store, voyage, booked(voyage), tagged(charged(), voyage))
        streams = {event.stream_id for event in await find(store, voyage)}
    assert len(streams) == 2
    assert voyage.root not in streams


@ports(IDENTITY, "a_string_stream_identity_keys_a_string_stream")
async def test_a_string_can_name_the_stream(tag_stores: TagStores) -> None:
    berth = BerthCode("B-12")

    def register(store: DocumentStore) -> None:
        store.events.register_tag(BerthCode, "berth", stream_identity=True)

    async with (
        tag_stores.open(register, stream_identity=StreamIdentity.STRING) as store,
        store.lightweight_session() as session,
    ):
        boundary = await session.events.fetch_for_writing_by_tags(VoyageSpending, TagQuery(berth))
        boundary.append(tagged(charged(), berth))
        await session.save_changes()
        assert await versions(store, "B-12") == [1]


@ports(IDENTITY, "two_stream_identity_values_and_no_primary_are_refused_and_nothing_is_written")
async def test_refuses_to_choose_between_streams(voyages: DocumentStore) -> None:
    voyage, passenger = VoyageId(uuid4()), PassengerId(uuid4())
    async with voyages.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(VoyageSpending, TagQuery(voyage))
        with pytest.raises(AmbiguousTagError) as caught:
            boundary.append(VoyageBoarded(voyage=voyage, passenger=passenger))
        assert caught.value.event_type is VoyageBoarded
        assert caught.value.candidates == (voyage, passenger)
        await session.save_changes()
    assert await count(voyages, voyage) == 0


@ports(IDENTITY, "the_primary_stream_identity_names_the_stream")
async def test_the_primary_identity_names_the_stream(tag_stores: TagStores) -> None:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(VoyageId, "voyage", stream_identity=True, primary=True)
        store.events.register_tag(PassengerId, "passenger", stream_identity=True)

    voyage, passenger = VoyageId(uuid4()), PassengerId(uuid4())
    async with tag_stores.open(register) as store:
        await decide(store, voyage, VoyageBoarded(voyage=voyage, passenger=passenger))
        assert await versions(store, voyage.root) == [1]
        assert await versions(store, passenger.root) == []


@ports(IDENTITY, "two_decisions_over_one_voyage_conflict_on_the_dcb_check")
async def test_decisions_for_one_stream_conflict_by_their_tags(voyages: DocumentStore) -> None:
    voyage = VoyageId(uuid4())
    await decide(voyages, voyage, booked(voyage))
    async with voyages.lightweight_session() as first, voyages.lightweight_session() as second:
        for session in (first, second):
            boundary = await session.events.fetch_for_writing_by_tags(VoyageSpending, TagQuery(voyage))
            boundary.append(tagged(charged(80), voyage))
        await first.save_changes()
        with pytest.raises(TagConcurrencyError):
            await second.save_changes()
    assert await versions(voyages, voyage.root) == [1, 2]


@ports(IDENTITY, "a_writer_holding_the_stream_still_has_its_version_checked")
async def test_a_boundary_changes_the_version_of_the_stream(voyages: DocumentStore) -> None:
    voyage = VoyageId(uuid4())
    await decide(voyages, voyage, booked(voyage))
    async with voyages.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(VoyageLedger, voyage.root)
        await decide(voyages, voyage, tagged(charged(), voyage))
        stream.append(charged())
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


@ports(IDENTITY, "a_string_stream_identity_on_a_guid_store_is_refused")
async def test_a_string_cannot_name_a_stream_with_a_uuid(tag_stores: TagStores) -> None:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(BerthCode, "berth", stream_identity=True)

    async with tag_stores.open(register) as store:
        with pytest.raises(ConfigurationError, match="BerthCode cannot identify streams"):
            await append(store, charged())


# Tenants

TENANTS = "DcbConjoinedTenancy"
ACME, GLOBEX = "acme", "globex"


@pytest.fixture
async def tenants(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    def register(store: DocumentStore) -> None:
        register_students(store)
        register_depots(store)
        store.events.register_tag(RegionId, "region")

    async with tag_stores.open(register, tenancy=TenancyStyle.CONJOINED) as store:
        yield store


@ports(
    TENANTS,
    "tag_queries_are_isolated_by_tenant",
    "events_exist_is_isolated_by_tenant",
    "aggregate_by_tags_is_isolated_by_tenant",
    "batched_tag_queries_are_isolated_by_tenant",
    "fetch_for_writing_by_tags_is_isolated_by_tenant",
)
@ports(HAS_TAG, "has_tag_is_isolated_by_tenant_under_conjoined_tenancy")
@ports(READ, "a_tenant_query_reads_its_own_events_tags")
async def test_tenants_see_only_their_own_events(tenants: DocumentStore) -> None:
    student, course, stream = new_student(), new_course(), uuid4()
    await append(tenants, StudentEnrolled(student="Alice"), student, stream=stream, tenant=ACME)
    await append(tenants, StudentEnrolled(student="Bob"), student, course, stream=stream, tenant=GLOBEX)
    for tenant, name, tags in ((ACME, "Alice", (student,)), (GLOBEX, "Bob", (course, student))):
        async with tenants.lightweight_session(tenant=tenant) as session:
            events, enrollment, boundary, exist, conditional = await session.batch(
                session.events.query_by_tags(TagQuery(student), include_tags=True),
                session.events.aggregate_by_tags(Enrollment, TagQuery(student, course)),
                session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(course)),
                session.events.events_exist(TagQuery(course)),
                session.events.query_all_raw_events().where(has_tag(student)).to_list(),
            )
            assert [event.data.student for event in events] == [name]
            assert [event.data.student for event in conditional] == [name]
            assert enrollment is not None
            assert enrollment.student == name
            assert exist is (tenant == GLOBEX)
            assert len(boundary.events) == (1 if tenant == GLOBEX else 0)
            [event] = events
            assert event.tags is not None
            assert set(map(repr, event.tags)) == set(map(repr, tags))


@ports(
    TENANTS,
    "another_tenants_append_under_the_same_tag_is_not_a_conflict",
    "the_same_tenants_append_under_the_tag_is_a_conflict",
)
@pytest.mark.parametrize("other", [ACME, GLOBEX])
async def test_only_events_of_the_same_tenant_conflict(tenants: DocumentStore, other: str) -> None:
    student = new_student()
    await append(tenants, StudentEnrolled(student="Alice"), student, tenant=ACME)
    async with tenants.lightweight_session(tenant=ACME) as session:
        boundary = await session.events.fetch_for_writing_by_tags(Enrollment, TagQuery(student))
        await append(tenants, AssignmentSubmitted(assignment="other"), student, tenant=other)
        boundary.append(tagged(AssignmentSubmitted(assignment="HW1"), student))
        if other == GLOBEX:
            await session.save_changes()
        else:
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()


@ports(
    TENANTS,
    "a_tombstone_erases_a_tag_from_its_own_tenant_only",
    "archiving_one_tenants_stream_conflicts_with_that_tenants_boundary_only",
)
@pytest.mark.parametrize("delete", [True, False])
async def test_removing_a_stream_concerns_only_its_tenant(tenants: DocumentStore, delete: bool) -> None:
    student, stream = new_student(), uuid4()
    enrolled = StudentEnrolled(student="Alice")
    for tenant in (ACME, GLOBEX):
        await append(tenants, enrolled, student, stream=stream, tenant=tenant)
    async with (
        tenants.lightweight_session(tenant=ACME) as acme,
        tenants.lightweight_session(tenant=GLOBEX) as globex,
    ):
        for session in (acme, globex):
            boundary = await session.events.fetch_for_writing_by_tags(CourseLoad, TagQuery(student))
            boundary.append(tagged(enrolled, student))
        async with tenants.lightweight_session(tenant=ACME) as session:
            (session.events.tombstone_stream if delete else session.events.archive_stream)(stream)
            await session.save_changes()
        assert await count(tenants, student, tenant=ACME) == 0
        assert await count(tenants, student, tenant=GLOBEX) == 1
        await globex.save_changes()
        with pytest.raises(TagConcurrencyError):
            await acme.save_changes()


@ports(TENANTS, "a_tag_goes_from_a_tenant_with_its_own_last_carrier_and_stays_in_another_tenant")
async def test_a_tag_stays_until_the_last_stream_of_its_tenant_is_gone(tenants: DocumentStore) -> None:
    student, enrolled = new_student(), StudentEnrolled(student="Alice")
    first, second = [await append(tenants, enrolled, student, tenant=ACME) for _ in range(2)]
    await append(tenants, enrolled, student, tenant=GLOBEX)
    async with (
        tenants.lightweight_session(tenant=ACME) as acme,
        tenants.lightweight_session(tenant=GLOBEX) as globex,
    ):
        for session in (acme, globex):
            boundary = await session.events.fetch_for_writing_by_tags(CourseLoad, TagQuery(student))
            boundary.append(tagged(enrolled, student))
        for stream, left in ((first, 1), (second, 0)):
            async with tenants.lightweight_session(tenant=ACME) as session:
                session.events.tombstone_stream(stream)
                await session.save_changes()
            assert await count(tenants, student, tenant=ACME) == left
            assert await count(tenants, student, tenant=GLOBEX) == 1
        await globex.save_changes()
        with pytest.raises(TagConcurrencyError):
            await acme.save_changes()


@ports(TENANTS, "assign_tag_where_tags_only_the_session_tenants_events", "assign_tag_where_can_tag_an_archived_event")
async def test_assigns_tags_to_own_events_even_if_archived(tenants: DocumentStore) -> None:
    alice = await append(tenants, OrderPlaced(number="Alice"), tenant=ACME)
    await append(tenants, OrderPlaced(number="Bob"), tenant=ACME)
    await append(tenants, OrderPlaced(number="Carol"), tenant=GLOBEX)
    region = new_region()

    async def customers(tenant: str) -> list[str]:
        return [event.data.number for event in await find(tenants, region, tenant=tenant)]

    async with tenants.lightweight_session(tenant=ACME) as session:
        session.events.archive_stream(alice)
        await session.save_changes()
    await assign(tenants, region, (e.type_name == "order_placed") | (e.type_name == "other"), tenant=ACME)
    assert (await customers(ACME), await customers(GLOBEX)) == (["Bob"], [])
    async with tenants.lightweight_session(tenant=ACME) as session:
        session.events.unarchive_stream(alice)
        await session.save_changes()
    assert (await customers(ACME), await customers(GLOBEX)) == (["Alice", "Bob"], [])
    await assign(tenants, region, e.type_name == "order_placed", tenant=GLOBEX)
    assert (await customers(ACME), await customers(GLOBEX)) == (["Alice", "Bob"], ["Carol"])


# Days

DAYS = "DcbDateOnlyTag"


class StayDay(RootModel[date]):
    pass


class StayBooked(BaseModel):
    guest: str
    day: Annotated[StayDay, EventTag()]


class StayDayLoad(BaseModel):
    bookings: int = 0

    @applies
    def on_booked(self, _: StayBooked) -> None:
        self.bookings += 1


@pytest.fixture
async def stays(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(lambda store: store.events.register(StayBooked)) as store:
        yield store


@ports(
    DAYS,
    "a_date_tag_written_under_one_culture_is_found_under_another",
    "a_date_tag_is_read_back_as_the_tag_type",
    "the_dcb_check_sees_a_conflict_written_under_another_culture",
    "an_unrelated_day_is_not_a_conflict",
)
async def test_a_day_can_be_a_tag(stays: DocumentStore) -> None:
    day = date(2100, 1, 1) + timedelta(days=randrange(2_000_000))  # noqa: S311
    today, tomorrow = StayDay(day), StayDay(day + timedelta(days=1))
    await append(stays, StayBooked(guest="Alice", day=today))
    [event] = await find(stays, today, include_tags=True)
    assert (event.data.guest, event.tags) == ("Alice", (today,))
    async with stays.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(StayDayLoad, TagQuery(today))
        assert boundary.aggregate == StayDayLoad(bookings=1)
        await append(stays, StayBooked(guest="Grace", day=tomorrow))
        boundary.append(StayBooked(guest="Frank", day=today))
        await session.save_changes()
        boundary = await session.events.fetch_for_writing_by_tags(StayDayLoad, TagQuery(today))
        await append(stays, StayBooked(guest="Dave", day=today))
        boundary.append(StayBooked(guest="Erin", day=today))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()
