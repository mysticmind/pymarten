"""Decisions that are guarded by tags, also while others append, archive and delete events.

Ports ``DcbAppendConditionCompliance`` and most of ``DcbTagLifecycleCompliance``.
"""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from random import choice, randrange
from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg import AsyncConnection, sql
from pydantic import BaseModel, RootModel

from pymarten import (
    Compacted,
    DocumentSession,
    DocumentStore,
    Event,
    EventBoundary,
    Int64,
    StreamIdentity,
    TagConcurrencyError,
    TagQuery,
    applies,
    fields,
)
from tests.compliance.tagging import TagStores, append, count, find, ports, tagged

APPEND, LIFE = "DcbAppendCondition", "DcbTagLifecycle"
e = fields(Event)


def regressions(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"EventSourcingTests.dcb_boundary_regressions.{name}" for name in names))


class SeatsTag(RootModel[UUID]):
    pass


class WaitlistTag(RootModel[UUID]):
    pass


class LoanTag(RootModel[UUID]):
    pass


class UsernameTag(RootModel[str]):
    pass


class SeriesTag(RootModel[UUID]):
    pass


class CourseTag(RootModel[UUID]):
    pass


class StudentTag(RootModel[UUID]):
    pass


class SeatTaken(BaseModel):
    pass


class WaitlistJoined(BaseModel):
    pass


class BookReturned(BaseModel):
    pass


class ReminderSent(BaseModel):
    pass


class LoanExtended(BaseModel):
    pass


class UsernameClaimed(BaseModel):
    pass


class UsernameReleased(BaseModel):
    pass


class UsernameLookedUp(BaseModel):
    pass


class InvoiceNumbered(BaseModel):
    number: int


class SeriesViewed(BaseModel):
    by: str


class CourseSubscribed(BaseModel):
    course: UUID
    student: UUID


class Seating(BaseModel):
    taken: int = 0

    @applies
    def on_taken(self, _: SeatTaken) -> None:
        self.taken += 1


class LoanState(BaseModel):
    returned: int = 0
    reminders: int = 0
    extended: int = 0

    @applies
    def on_returned(self, _: BookReturned) -> None:
        self.returned += 1

    @applies
    def on_reminder(self, _: ReminderSent) -> None:
        self.reminders += 1

    @applies
    def on_extended(self, _: LoanExtended) -> None:
        self.extended += 1


class Username(BaseModel):
    is_taken: bool = False

    @applies
    def on_claimed(self, _: UsernameClaimed) -> None:
        self.is_taken = True

    @applies
    def on_released(self, _: UsernameReleased) -> None:
        self.is_taken = False


class InvoiceSeries(BaseModel):
    highest: int = 0

    @applies
    def on_numbered(self, event: InvoiceNumbered) -> None:
        self.highest = max(self.highest, event.number)


class Subscriptions(BaseModel):
    all: list[CourseSubscribed] = []

    @applies
    def on_subscribed(self, event: CourseSubscribed) -> None:
        self.all.append(event)


@pytest.fixture
async def store(tag_stores: TagStores, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[DocumentStore]:
    # A deadlock that is tried again would go unnoticed.
    monkeypatch.setattr("pymarten.session.SAVE_DELAYS", ())

    def register(store: DocumentStore) -> None:
        for tag_type in (SeatsTag, WaitlistTag, LoanTag, UsernameTag, SeriesTag, CourseTag, StudentTag):
            store.events.register_tag(tag_type)

    async with tag_stores.open(register) as store:
        yield store


async def fetch[T: BaseModel](session: DocumentSession, model: type[T], *tags: Any) -> EventBoundary[T]:  # noqa: ANN401
    query = tags[0] if isinstance(tags[0], TagQuery) else TagQuery(*tags)
    return await session.events.fetch_for_writing_by_tags(model, query)


async def race(attempts: Iterable[Callable[[], Awaitable[None]]]) -> list[BaseException]:
    """Do all of this at once, and return what failed."""
    results = await asyncio.gather(*(attempt() for attempt in attempts), return_exceptions=True)
    return [result for result in results if isinstance(result, BaseException)]


def all_conflicts(failures: list[BaseException]) -> bool:
    return all(isinstance(failure, TagConcurrencyError) for failure in failures)


async def seed_seat(store: DocumentStore, workshop: UUID) -> None:
    await append(store, SeatTaken(), SeatsTag(workshop))


def returns_of(loan: LoanTag) -> TagQuery:
    return TagQuery(loan, types=[BookReturned])


# What conflicts


@ports(APPEND, "two_boundaries_whose_appends_carry_no_tag_the_other_reads_both_commit")
@pytest.mark.parametrize("seeded", [True, False])
async def test_appends_with_other_tags_do_not_conflict(store: DocumentStore, seeded: bool) -> None:
    workshop = uuid4()
    if seeded:
        await seed_seat(store, workshop)
    async with store.lightweight_session() as a, store.lightweight_session() as b:
        for session in (a, b):
            boundary = await fetch(session, Seating, SeatsTag(workshop))
            boundary.append(tagged(WaitlistJoined(), WaitlistTag(workshop)))
        await a.save_changes()
        await b.save_changes()
    assert await count(store, WaitlistTag(workshop)) == 2


@ports(
    APPEND,
    "an_append_matching_the_query_still_conflicts",
    "a_plain_append_matching_the_query_conflicts_with_a_boundary_appending_elsewhere",
)
@pytest.mark.parametrize("seeded", [True, False])
@pytest.mark.parametrize("plain", [True, False])
async def test_an_append_that_the_query_finds_conflicts(store: DocumentStore, seeded: bool, plain: bool) -> None:
    workshop = uuid4()
    if seeded:
        await seed_seat(store, workshop)
    async with store.lightweight_session() as a, store.lightweight_session() as b:
        if plain:
            a.events.append(uuid4(), tagged(SeatTaken(), SeatsTag(workshop)))
        else:
            (await fetch(a, Seating, SeatsTag(workshop))).append(tagged(SeatTaken(), SeatsTag(workshop)))
        (await fetch(b, Seating, SeatsTag(workshop))).append(tagged(WaitlistJoined(), WaitlistTag(workshop)))
        await a.save_changes()
        with pytest.raises(TagConcurrencyError):
            await b.save_changes()


@ports(APPEND, "a_boundary_appending_events_its_own_query_matches_commits_them_all")
async def test_own_events_do_not_conflict(store: DocumentStore) -> None:
    series = SeriesTag(uuid4())
    query = TagQuery(series, types=[InvoiceNumbered])
    async with store.lightweight_session() as session:
        boundary = await fetch(session, InvoiceSeries, query)
        boundary.append(*(tagged(InvoiceNumbered(number=number), series) for number in (1, 2, 3)))
        await session.save_changes()
    assert await count(store, query) == 3


@ports(APPEND, "a_rejected_append_writes_nothing")
async def test_a_conflict_writes_nothing(store: DocumentStore) -> None:
    series = SeriesTag(uuid4())
    query = TagQuery(series, types=[InvoiceNumbered])
    async with store.lightweight_session() as loser:
        boundary = await fetch(loser, InvoiceSeries, query)
        await append(store, InvoiceNumbered(number=1), series)
        boundary.append(tagged(InvoiceNumbered(number=1), series), tagged(SeriesViewed(by="loser"), series))
        with pytest.raises(TagConcurrencyError):
            await loser.save_changes()
    assert await count(store, series) == 1
    async with store.lightweight_session() as session:
        boundary = await fetch(session, InvoiceSeries, query)
        assert boundary.aggregate == InvoiceSeries(highest=1)
        boundary.append(tagged(InvoiceNumbered(number=2), series))
        await session.save_changes()


@ports(APPEND, "an_event_of_a_selected_type_with_another_tag_value_does_not_conflict")
async def test_the_same_type_with_another_tag_does_not_conflict(store: DocumentStore) -> None:
    mine, other = UsernameTag(f"alice-{uuid4()}"), UsernameTag(f"bob-{uuid4()}")
    async with store.lightweight_session() as session:
        boundary = await fetch(session, Username, TagQuery(mine, types=[UsernameClaimed, UsernameReleased]))
        await append(store, UsernameClaimed(), other)
        boundary.append(tagged(UsernameClaimed(), mine))
        await session.save_changes()


@ports(
    APPEND,
    "an_event_of_a_type_the_condition_does_not_name_does_not_conflict",
    "an_event_of_a_type_the_condition_names_conflicts",
    "a_condition_naming_no_event_type_conflicts_with_any_type",
    "a_condition_naming_several_types_conflicts_with_each_of_them_only",
)
@pytest.mark.parametrize(
    ("types", "other", "conflicts"),
    [
        ([BookReturned], ReminderSent(), False),
        ([BookReturned], BookReturned(), True),
        ([], LoanExtended(), True),
        ([BookReturned, ReminderSent], LoanExtended(), False),
        ([BookReturned, ReminderSent], ReminderSent(), True),
        ([BookReturned, ReminderSent], BookReturned(), True),
    ],
)
async def test_only_events_of_the_types_conflict(
    store: DocumentStore, types: list[type[BaseModel]], other: BaseModel, conflicts: bool
) -> None:
    loan = LoanTag(uuid4())
    async with store.lightweight_session() as session:
        boundary = await fetch(session, LoanState, TagQuery(loan, types=types))
        await append(store, other, loan)
        boundary.append(tagged(BookReturned(), loan))
        if conflicts:
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()
        else:
            await session.save_changes()


@ports(APPEND, "the_boundary_reads_exactly_the_events_its_condition_selects")
async def test_reads_only_events_of_the_types(store: DocumentStore) -> None:
    loan = LoanTag(uuid4())
    for event in (ReminderSent(), ReminderSent(), LoanExtended()):
        await append(store, event, loan)
    async with store.lightweight_session() as session:
        boundary = await fetch(session, LoanState, TagQuery(loan, types=[ReminderSent]))
    assert boundary.aggregate == LoanState(reminders=2)
    assert len(boundary.events) == 2


@ports(APPEND, "an_event_in_flight_below_what_the_decision_read_still_conflicts")
async def test_an_append_under_way_conflicts(store: DocumentStore) -> None:
    course, student = CourseTag(uuid4()), StudentTag(uuid4())
    written, release = asyncio.Event(), asyncio.Event()

    async def hold(_: AsyncConnection[Any]) -> None:
        written.set()
        await release.wait()

    async with store.lightweight_session() as slow, store.lightweight_session() as session:
        slow.events.append(uuid4(), tagged(CourseSubscribed(course=course.root, student=uuid4()), course))
        slow.add_transaction_participant(hold)
        saving = asyncio.create_task(slow.save_changes())
        await written.wait()
        await append(store, CourseSubscribed(course=uuid4(), student=student.root), student)
        boundary = await fetch(session, Subscriptions, course, student)
        assert len(boundary.events) == 1
        release.set()
        await saving
        subscribed = CourseSubscribed(course=course.root, student=student.root)
        boundary.append(tagged(subscribed, course, student))
        with pytest.raises(TagConcurrencyError) as caught:
            await session.save_changes()
    # The event is older than the last one that was read, so it cannot be named.
    assert caught.value.conflicting_tags == (course,)
    assert caught.value.conflicting_sequence is None


# Several boundaries in one session


def subscribed(student: StudentTag) -> Any:  # noqa: ANN401
    course = CourseTag(uuid4())
    return tagged(CourseSubscribed(course=course.root, student=student.root), student, course)


@ports(
    APPEND,
    "the_same_boundary_fetched_twice_can_still_append",
    "two_boundaries_overlapping_on_one_tag_can_still_append",
    "appending_through_both_of_two_boundaries_over_one_tag",
    "two_disjoint_boundaries_in_one_session_can_append",
)
async def test_a_session_can_have_several_boundaries(store: DocumentStore) -> None:
    student, other = StudentTag(uuid4()), StudentTag(uuid4())
    async with store.lightweight_session() as session:
        first = await fetch(session, Subscriptions, student)
        second = await fetch(session, Subscriptions, student)
        await fetch(session, Subscriptions, student, CourseTag(uuid4()))
        await fetch(session, Subscriptions, other)
        first.append(subscribed(student))
        second.append(subscribed(student))
        await session.save_changes()
    assert await count(store, student) == 2


@ports(
    APPEND,
    "a_twice_fetched_boundary_is_still_checked_against_a_concurrent_append",
    "the_oldest_read_of_a_boundary_is_the_one_enforced",
)
@pytest.mark.parametrize("between", [True, False])
@regressions("the_oldest_capture_of_a_row_is_the_one_enforced")
async def test_the_oldest_read_counts(store: DocumentStore, between: bool) -> None:
    student = StudentTag(uuid4())
    async with store.lightweight_session() as session:
        first = await fetch(session, Subscriptions, student)
        if between:
            await append(store, subscribed(student))
        boundary = await fetch(session, Subscriptions, student)
        if not between:
            await append(store, subscribed(student))
        boundary.append(subscribed(student))
        with pytest.raises(TagConcurrencyError) as caught:
            await session.save_changes()
    assert caught.value.query is first.query


@ports(APPEND, "a_boundary_re_fetched_after_a_committed_save_is_still_enforced")
async def test_can_go_on_after_a_save(store: DocumentStore) -> None:
    student = StudentTag(uuid4())
    async with store.lightweight_session() as session:
        for _ in range(2):
            (await fetch(session, Subscriptions, student)).append(subscribed(student))
            await session.save_changes()
        boundary = await fetch(session, Subscriptions, student)
        await append(store, subscribed(student))
        boundary.append(subscribed(student))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()


@ports(
    APPEND,
    "two_sessions_that_append_nothing_do_not_conflict",
    "a_session_that_appends_nothing_does_not_invalidate_a_concurrent_append",
    "a_session_that_appends_nothing_does_not_throw_when_the_boundary_moved",
    "a_boundary_re_fetched_after_a_no_op_save_can_append",
)
async def test_a_session_without_events_checks_nothing(store: DocumentStore) -> None:
    student = StudentTag(uuid4())
    async with store.lightweight_session() as reader, store.lightweight_session() as writer:
        await fetch(reader, Subscriptions, student)
        boundary = await fetch(writer, Subscriptions, student)
        await reader.save_changes()
        boundary.append(subscribed(student))
        await writer.save_changes()
        await reader.save_changes()
        boundary = await fetch(reader, Subscriptions, student)
        boundary.append(subscribed(student))
        reader.eject_all_pending_changes()
        (await fetch(reader, Subscriptions, student)).append(subscribed(student))
        await reader.save_changes()
    assert await count(store, student) == 2


# Races


@ports(
    APPEND,
    "concurrent_boundaries_whose_appends_the_others_do_not_read_all_commit",
    "concurrent_decisions_appending_types_the_others_do_not_select_all_commit",
)
@pytest.mark.parametrize("seeded", [True, False])
@pytest.mark.parametrize("by_type", [True, False])
async def test_all_can_win_if_nobody_reads_what_others_write(store: DocumentStore, seeded: bool, by_type: bool) -> None:
    for _ in range(20):
        workshop = uuid4()
        loan = LoanTag(workshop)
        event = tagged(ReminderSent(), loan) if by_type else tagged(WaitlistJoined(), WaitlistTag(workshop))
        if seeded:
            await append(store, BookReturned(), loan, SeatsTag(workshop))
        gate = asyncio.Barrier(16)

        async def decide() -> None:
            async with store.lightweight_session() as session:
                query = returns_of(loan) if by_type else TagQuery(SeatsTag(workshop))  # noqa: B023
                boundary = await fetch(session, LoanState, query)
                await gate.wait()  # noqa: B023
                boundary.append(tagged(event.data, *event.tags))  # noqa: B023
                await session.save_changes()

        assert await race([decide] * 16) == []
        assert await count(store, TagQuery(event.tags[0], types=[type(event.data)])) == 16


@ports(APPEND, "concurrent_decisions_appending_the_type_they_select_elect_one_winner")
async def test_only_one_can_win_if_all_read_what_others_write(store: DocumentStore) -> None:
    for _ in range(20):
        loan, gate = LoanTag(uuid4()), asyncio.Barrier(16)

        async def decide() -> None:
            async with store.lightweight_session() as session:
                boundary = await fetch(session, LoanState, returns_of(loan))  # noqa: B023
                await gate.wait()  # noqa: B023
                boundary.append(tagged(BookReturned(), loan))  # noqa: B023
                await session.save_changes()

        failures = await race([decide] * 16)
        assert len(failures) == 15
        assert all_conflicts(failures)


@ports(
    APPEND,
    "crossed_boundaries_lose_with_a_dcb_conflict_not_a_deadlock",
    "decisions_crossed_by_event_type_lose_with_a_dcb_conflict_not_a_deadlock",
)
@pytest.mark.parametrize("by_type", [True, False])
async def test_one_of_two_crossed_decisions_wins(store: DocumentStore, by_type: bool) -> None:
    for _ in range(50):
        key, gate = uuid4(), asyncio.Barrier(2)
        loan = LoanTag(key)
        seats, waitlist = SeatsTag(key), WaitlistTag(key)
        sides: list[tuple[TagQuery, BaseModel, RootModel[Any]]] = [
            (TagQuery(seats), SeatTaken(), seats),
            (TagQuery(waitlist), WaitlistJoined(), waitlist),
        ]
        if by_type:
            sides = [
                (returns_of(loan), BookReturned(), loan),
                (TagQuery(loan, types=[ReminderSent]), ReminderSent(), loan),
            ]

        async def decide(mine: int) -> None:
            async with store.lightweight_session() as session:
                boundary = await fetch(session, LoanState, sides[mine][0])  # noqa: B023
                await gate.wait()  # noqa: B023
                _, data, tag = sides[1 - mine]  # noqa: B023
                boundary.append(tagged(data, tag))
                await session.save_changes()

        failures = await race([lambda: decide(0), lambda: decide(1)])
        assert len(failures) == 1
        assert all_conflicts(failures)


@ports(APPEND, "disjoint_boundaries_in_parallel_never_conflict")
async def test_unrelated_decisions_never_conflict(store: DocumentStore) -> None:
    async def number() -> None:
        series = SeriesTag(uuid4())
        async with store.lightweight_session() as session:
            boundary = await fetch(session, InvoiceSeries, TagQuery(series, types=[InvoiceNumbered]))
            boundary.append(tagged(InvoiceNumbered(number=1), series))
            await session.save_changes()

    for _ in range(10):
        assert await race([number] * 24) == []


@ports(APPEND, "a_raced_username_is_claimed_exactly_once")
async def test_a_name_is_claimed_once(store: DocumentStore) -> None:
    for _ in range(15):
        name, gate = UsernameTag(f"user-{uuid4()}"), asyncio.Barrier(13)

        async def look_up() -> None:
            await gate.wait()  # noqa: B023
            for _ in range(5):
                await append(store, UsernameLookedUp(), name)  # noqa: B023

        async def claim() -> None:
            async with store.lightweight_session() as session:
                query = TagQuery(name, types=[UsernameClaimed, UsernameReleased])  # noqa: B023
                boundary = await fetch(session, Username, query)
                await gate.wait()  # noqa: B023
                if boundary.aggregate is None or not boundary.aggregate.is_taken:
                    boundary.append(tagged(UsernameClaimed(), name))  # noqa: B023
                    await session.save_changes()

        failures = await race([look_up, *[claim] * 12])
        assert all_conflicts(failures)
        assert await count(store, TagQuery(name, types=[UsernameClaimed])) == 1
        assert await count(store, TagQuery(name, types=[UsernameLookedUp])) == 5


@ports(APPEND, "concurrently_allocated_invoice_numbers_are_gapless_and_unique")
async def test_numbers_have_no_gaps(store: DocumentStore) -> None:
    series = SeriesTag(uuid4())
    query = TagQuery(series, types=[InvoiceNumbered])

    async def audit() -> None:
        while True:
            await append(store, SeriesViewed(by="auditor"), series)
            await asyncio.sleep(0.005)

    async def allocate() -> None:
        missing = 5
        while missing:
            async with store.lightweight_session() as session:
                boundary = await fetch(session, InvoiceSeries, query)
                number = boundary.aggregate.highest + 1 if boundary.aggregate else 1
                boundary.append(tagged(InvoiceNumbered(number=number), series))
                try:
                    await session.save_changes()
                except TagConcurrencyError:
                    continue
                missing -= 1

    noise = asyncio.create_task(audit())
    try:
        assert await race([allocate] * 10) == []
        assert not noise.done()
    finally:
        noise.cancel()
    assert [event.data.number for event in await find(store, query)] == list(range(1, 51))


@ports(APPEND, "raced_course_subscriptions_respect_both_limits")
async def test_two_limits_hold_at_once(store: DocumentStore) -> None:
    courses, students = [uuid4() for _ in range(4)], [uuid4() for _ in range(8)]

    async def subscribe(student: UUID) -> None:
        course = choice(courses)  # noqa: S311
        tags = CourseTag(course), StudentTag(student)
        async with store.lightweight_session() as session:
            boundary = await fetch(session, Subscriptions, TagQuery(*tags, types=[CourseSubscribed]))
            known = boundary.aggregate.all if boundary.aggregate else []
            if (
                sum(one.course == course for one in known) < 3
                and sum(one.student == student for one in known) < 2
                and CourseSubscribed(course=course, student=student) not in known
            ):
                boundary.append(tagged(CourseSubscribed(course=course, student=student), *tags))
                await session.save_changes()

    failures = await race([lambda student=student: subscribe(student) for student in students * 6])
    assert all_conflicts(failures)
    found = [event.data for event in await find(store, TagQuery(*map(CourseTag, courses)))]
    assert found
    assert all(sum(one.course == course for one in found) <= 3 for course in courses)
    assert all(sum(one.student == student for one in found) <= 2 for student in students)
    assert len({(one.course, one.student) for one in found}) == len(found)


# Streams that are deleted, archived or tagged later


class LifeTag(RootModel[UUID]):
    pass


class OtherTag(RootModel[UUID]):
    pass


class Email(RootModel[str]):
    pass


class Number(RootModel[int]):
    pass


class Account(RootModel[Int64]):
    pass


class Happened(BaseModel):
    name: str = "one"


class Noted(BaseModel):
    text: str = ""


class Counter(BaseModel):
    count: int = 0

    @applies
    def on_happened(self, _: Happened) -> None:
        self.count += 1

    @applies
    def on_noted(self, _: Noted) -> None:
        self.count += 1


class Ledger(Counter):
    id: UUID


def register_lives(store: DocumentStore) -> None:
    for tag_type in (LifeTag, OtherTag, Email, Number, Account):
        store.events.register_tag(tag_type)


@pytest.fixture
async def lives(tag_stores: TagStores) -> AsyncIterator[DocumentStore]:
    async with tag_stores.open(register_lives) as store:
        yield store


def new_life() -> LifeTag:
    return LifeTag(uuid4())


def happened(*tags: RootModel[Any]) -> Any:  # noqa: ANN401
    return tagged(Happened(), *tags)


async def change(store: DocumentStore, action: Callable[[DocumentSession], object]) -> None:
    async with store.lightweight_session() as session:
        action(session)
        await session.save_changes()


async def tombstone(store: DocumentStore, stream_id: UUID | str) -> None:
    await change(store, lambda session: session.events.tombstone_stream(stream_id))


async def archive(store: DocumentStore, stream_id: UUID) -> None:
    await change(store, lambda session: session.events.archive_stream(stream_id))


async def unarchive(store: DocumentStore, stream_id: UUID) -> None:
    await change(store, lambda session: session.events.unarchive_stream(stream_id))


async def assign(store: DocumentStore, stream_id: UUID, tag: RootModel[Any]) -> None:
    await change(store, lambda session: session.events.assign_tag_where(tag, e.stream_id == stream_id))


@ports(LIFE, "a_stale_read_cannot_match_the_tag_written_again_after_a_tombstone")
@regressions("the_stale_capture_cannot_match_the_row_created_after_the_tombstone", "a_value_is_never_given_out_twice")
async def test_a_deleted_version_never_comes_back(lives: DocumentStore) -> None:
    tag = new_life()
    stream = await append(lives, happened(tag))
    async with lives.lightweight_session() as stale, lives.lightweight_session() as fresh:
        old = await fetch(stale, Counter, tag)
        await tombstone(lives, stream)
        new = await fetch(fresh, Counter, tag)
        assert new.aggregate is None
        new.append(happened(tag))
        await fresh.save_changes()
        old.append(happened(tag))
        with pytest.raises(TagConcurrencyError):
            await stale.save_changes()


@pytest.mark.baseline(
    "EventSourcingTests.dcb_boundary_regressions.deleting_a_stream_takes_the_rows_of_tags_no_other_stream_carries",
)
@ports(
    LIFE,
    "a_tag_value_goes_from_tag_reads_with_the_last_stream_carrying_it",
    "the_same_value_under_another_tag_type_survives_a_tombstone",
)
@ports("StreamTombstoning", "tombstoning_a_tagged_stream_deletes_its_tags")
@regressions("only_the_tags_nothing_else_carries_go", "the_same_value_under_another_tag_type_is_another_row")
async def test_deleting_a_stream_deletes_its_tags(lives: DocumentStore) -> None:
    value = uuid4()
    shared, own, same = Email("ann@example.com"), LifeTag(value), OtherTag(value)
    first = await append(lives, happened(shared, own))
    second = await append(lives, happened(shared, same))
    await tombstone(lives, first)
    assert [await count(lives, tag) for tag in (own, shared, same)] == [0, 1, 1]
    await tombstone(lives, second)
    assert [await count(lives, tag) for tag in (own, shared, same)] == [0, 0, 0]


@ports(
    LIFE,
    "a_boundary_over_a_tag_another_stream_still_carries_loses_and_the_retry_saves",
    "a_boundary_that_read_a_tombstoned_streams_events_loses_and_the_retry_starts_empty",
    "a_boundary_fetched_in_a_batch_loses_to_a_tombstone_too",
)
@pytest.mark.parametrize("shared", [True, False])
@regressions("the_same_goes_for_a_boundary_fetched_in_a_batch")
async def test_deleting_what_was_read_conflicts(lives: DocumentStore, shared: bool) -> None:
    tag = new_life()
    doomed = await append(lives, happened(tag))
    if shared:
        await append(lives, happened(tag))
    async with lives.lightweight_session() as session:
        [boundary] = await session.batch(session.events.fetch_for_writing_by_tags(Counter, TagQuery(tag)))
        assert boundary.aggregate == Counter(count=1 + shared)
        await tombstone(lives, doomed)
        boundary.append(happened(tag))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()
    async with lives.lightweight_session() as session:
        boundary = await fetch(session, Counter, tag)
        assert boundary.aggregate == (Counter(count=1) if shared else None)
        boundary.append(happened(tag))
        await session.save_changes()


@ports(LIFE, "tombstoning_a_stream_the_boundary_did_not_read_leaves_it_alone")
async def test_deleting_something_else_does_not_conflict(lives: DocumentStore) -> None:
    tag = new_life()
    other = await append(lives, happened(new_life()))
    await append(lives, happened(tag))
    async with lives.lightweight_session() as session:
        boundary = await fetch(session, Counter, tag)
        await tombstone(lives, other)
        boundary.append(happened(tag))
        await session.save_changes()


@ports(LIFE, "a_boundary_over_a_new_tag_and_an_old_one_saves", "a_boundary_over_a_new_tag_and_a_tombstoned_one_loses")
@pytest.mark.parametrize("deleted", [True, False])
async def test_a_boundary_can_have_a_tag_that_is_new(lives: DocumentStore, deleted: bool) -> None:
    known, fresh = new_life(), new_life()
    stream = await append(lives, happened(known))
    async with lives.lightweight_session() as session:
        boundary = await fetch(session, Counter, known, fresh)
        if deleted:
            await tombstone(lives, stream)
        boundary.append(happened(fresh))
        if deleted:
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()
        else:
            await session.save_changes()


@ports(LIFE, "two_boundaries_in_one_session_either_side_of_a_tombstone_lose")
async def test_two_reads_that_differ_conflict(lives: DocumentStore) -> None:
    tag = new_life()
    stream = await append(lives, happened(tag))
    async with lives.lightweight_session() as session:
        await fetch(session, Counter, tag)
        await tombstone(lives, stream)
        boundary = await fetch(session, Counter, tag)
        assert boundary.aggregate is None
        boundary.append(happened(tag))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()


async def test_an_event_that_came_and_went_conflicts(lives: DocumentStore) -> None:
    tag = new_life()
    async with lives.lightweight_session() as session:
        await fetch(session, Counter, tag)
        stream = await append(lives, happened(tag))
        boundary = await fetch(session, Counter, tag)
        assert boundary.aggregate == Counter(count=1)
        await tombstone(lives, stream)
        # The tag has no version again, as at first, but the last decision was based on the event.
        boundary.append(happened(tag))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()


async def test_a_save_with_other_changes_only_checks_nothing(lives: DocumentStore) -> None:
    tag = new_life()
    other = await append(lives, happened(new_life()))
    async with lives.lightweight_session() as session:
        await fetch(session, Counter, tag)
        await append(lives, happened(tag))
        session.events.archive_stream(other)
        await session.save_changes()


@regressions(
    "a_boundary_that_captured_0_over_events_loses_when_they_are_tombstoned",
    "a_boundary_that_captured_0_loses_when_another_stream_keeps_the_tag",
    "a_boundary_with_no_row_is_left_alone_while_its_events_are_all_there",
)
@pytest.mark.parametrize(("streams", "deletes"), [(1, True), (2, True), (1, False)])
async def test_notices_that_events_without_a_version_are_deleted(
    lives: DocumentStore, streams: int, deletes: bool
) -> None:
    tag = new_life()
    doomed, *_ = [await append(lives, happened(tag)) for _ in range(streams)]

    async def forget(connection: AsyncConnection[Any]) -> None:
        # As if the events were from a version of Marten that had no such table.
        await connection.execute(sql.SQL("delete from {}").format(versions_table(lives)))

    await change(lives, lambda session: session.add_transaction_participant(forget))
    assert await versions(lives) == []
    async with lives.lightweight_session() as session:
        boundary = await fetch(session, Counter, tag)
        assert boundary.aggregate == Counter(count=streams)
        if deletes:
            await tombstone(lives, doomed)
        boundary.append(happened(tag))
        if deletes:
            with pytest.raises(TagConcurrencyError, match="have changed"):
                await session.save_changes()
        else:
            await session.save_changes()


@ports(LIFE, "a_tag_assigned_after_the_fact_still_conflicts_with_a_tombstone")
@regressions("a_tag_assigned_after_the_fact_has_no_row_and_still_conflicts")
async def test_deleting_events_that_were_tagged_later_conflicts(lives: DocumentStore) -> None:
    tag = new_life()
    stream = await append(lives, happened(new_life()))
    await assign(lives, stream, tag)
    async with lives.lightweight_session() as session:
        boundary = await fetch(session, Counter, tag)
        assert boundary.aggregate == Counter(count=1)
        await tombstone(lives, stream)
        boundary.append(happened(tag))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()


@ports(LIFE, "an_archived_stream_still_carries_the_tag_through_a_tombstone")
@regressions("an_archived_stream_still_carries_the_tag")
async def test_an_archived_stream_keeps_its_tags(lives: DocumentStore) -> None:
    tag = new_life()
    archived, doomed = await append(lives, happened(tag)), await append(lives, happened(tag))
    await archive(lives, archived)
    await tombstone(lives, doomed)
    assert await count(lives, tag) == 0
    await unarchive(lives, archived)
    assert await count(lives, tag) == 1


@ports(
    LIFE,
    "an_append_in_the_same_save_keeps_the_tag",
    "an_append_to_the_tombstoned_stream_in_the_same_save_does_not_keep_the_tag",
)
@pytest.mark.parametrize("same", [True, False])
@regressions("an_append_in_the_same_save_keeps_the_tag")
async def test_a_save_can_append_and_delete(lives: DocumentStore, same: bool) -> None:
    tag = new_life()
    doomed = await append(lives, happened(tag))
    async with lives.lightweight_session() as session:
        session.events.append(doomed if same else uuid4(), happened(tag))
        session.events.tombstone_stream(doomed)
        await session.save_changes()
    assert await count(lives, tag) == (0 if same else 1)


@ports(LIFE, "two_tombstones_in_one_save_erase_the_tag_they_share")
@regressions("two_tombstones_in_one_save_erase_the_tag_they_share")
async def test_a_save_can_delete_two_streams_with_one_tag(lives: DocumentStore) -> None:
    tag = new_life()
    streams = [await append(lives, happened(tag)) for _ in range(2)]
    async with lives.lightweight_session() as session:
        for stream in streams:
            session.events.tombstone_stream(stream)
        await session.save_changes()
    assert await count(lives, tag) == 0
    assert await versions(lives) == []


def versions_table(store: DocumentStore) -> sql.Identifier:
    return sql.Identifier(store.options.schema, "mt_dcb_tag_version")


async def versions(store: DocumentStore) -> list[str]:
    """All tags in the table of versions."""
    found: list[str] = []

    async def read(connection: AsyncConnection[Any]) -> None:
        rows = await connection.execute(
            sql.SQL("select distinct tag_value from {} order by 1").format(versions_table(store))
        )
        found.extend([value for (value,) in await rows.fetchall()])

    await change(store, lambda session: session.add_transaction_participant(read))
    return found


@ports(LIFE, "every_kind_of_tag_value_is_erased")
@regressions("every_kind_of_tag_value_reaches_its_row", "the_row_goes_with_the_last_stream_carrying_the_tag")
async def test_nothing_is_left_of_a_deleted_tag(lives: DocumentStore) -> None:
    tags: list[RootModel[Any]] = [
        Email(f"ann@example.com-{uuid4()}"),
        Number(randrange(1, 2**31)),  # noqa: S311
        Account(9_000_000_000 + randrange(2**31)),  # noqa: S311
        new_life(),
    ]
    stream = await append(lives, happened(*tags))
    assert [await count(lives, tag) for tag in tags] == [1, 1, 1, 1]
    assert await versions(lives) == sorted(str(tag.root) for tag in tags)
    await tombstone(lives, stream)
    assert [await count(lives, tag) for tag in tags] == [0, 0, 0, 0]
    assert await versions(lives) == []


@ports(LIFE, "a_string_keyed_stream_is_erased_the_same_way")
@regressions("a_string_stream_is_erased_the_same_way")
async def test_streams_with_strings_are_deleted_alike(tag_stores: TagStores) -> None:
    email, shared = Email("ann@example.com"), new_life()
    async with tag_stores.open(register_lives, stream_identity=StreamIdentity.STRING) as store:
        await append(store, happened(email, shared), stream="doomed")
        await append(store, happened(shared), stream="other")
        await tombstone(store, "doomed")
        assert [await count(store, tag) for tag in (email, shared)] == [0, 1]


@ports(
    LIFE,
    "a_boundary_that_read_a_stream_conflicts_when_it_is_archived",
    "a_boundary_that_read_while_the_stream_was_archived_conflicts_with_the_un_archive",
    "archiving_reaches_a_boundary_over_any_tag_type_on_the_stream",
)
@pytest.mark.parametrize("by_type", [True, False])
@pytest.mark.parametrize("back", [True, False])
@regressions(
    "a_boundary_that_read_an_archived_stream_conflicts",
    "a_boundary_that_read_while_the_stream_was_archived_conflicts_with_the_un_archive",
)
async def test_archiving_conflicts(lives: DocumentStore, by_type: bool, back: bool) -> None:
    tag, email = new_life(), Email(f"ann-{uuid4()}")
    stream = await append(lives, happened(tag, email))
    if back:
        await archive(lives, stream)
    async with lives.lightweight_session() as first, lives.lightweight_session() as second:
        for session, guard in ((first, tag), (second, email)):
            boundary = await fetch(session, Counter, TagQuery(guard, types=[Happened] if by_type else []))
            assert boundary.aggregate == (None if back else Counter(count=1))
            boundary.append(happened(new_life()))
        await (unarchive if back else archive)(lives, stream)
        for session in (first, second):
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()


@ports(
    LIFE,
    "archiving_leaves_a_boundary_over_another_tag_value_alone",
    "archiving_and_un_archiving_an_untagged_stream_still_works",
)
async def test_archiving_something_else_does_not_conflict(lives: DocumentStore) -> None:
    tag = new_life()
    other, untagged = await append(lives, happened(new_life())), await append(lives, Happened())
    async with lives.lightweight_session() as session:
        boundary = await fetch(session, Counter, tag)
        for stream in (other, untagged):
            await archive(lives, stream)
            await unarchive(lives, stream)
        boundary.append(happened(tag))
        await session.save_changes()
        state = await session.events.fetch_stream_state(untagged)
    assert state is not None
    assert not state.is_archived


@ports(
    LIFE,
    "a_boundary_conflicts_with_a_tag_assigned_to_events_it_did_not_read",
    "a_boundary_over_a_tag_nothing_carried_conflicts_with_its_first_assignment",
)
@pytest.mark.parametrize("by_type", [True, False])
@pytest.mark.parametrize("known", [True, False])
@regressions("a_boundary_conflicts_with_a_tag_assigned_to_events_it_did_not_read")
async def test_tagging_stored_events_conflicts(lives: DocumentStore, by_type: bool, known: bool) -> None:
    tag = new_life()
    if known:
        await append(lives, happened(tag))
    untagged = await append(lives, Happened())
    async with lives.lightweight_session() as session:
        boundary = await fetch(session, Counter, TagQuery(tag, types=[Happened] if by_type else []))
        await assign(lives, untagged, tag)
        boundary.append(happened(tag))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()


@ports(LIFE, "an_assignment_that_matches_nothing_leaves_a_boundary_alone")
@regressions("an_assignment_that_matches_nothing_writes_no_row")
async def test_tagging_nothing_does_not_conflict(lives: DocumentStore) -> None:
    tag = new_life()
    async with lives.lightweight_session() as session:
        boundary = await fetch(session, Counter, tag)
        await assign(lives, uuid4(), tag)
        assert await versions(lives) == []
        boundary.append(happened(tag))
        await session.save_changes()
    assert await count(lives, tag) == 1


async def test_a_session_can_tag_what_it_guards(lives: DocumentStore) -> None:
    tag = new_life()
    untagged = await append(lives, Happened())
    async with lives.lightweight_session() as session:
        boundary = await fetch(session, Counter, tag)
        boundary.append(happened(tag))
        session.events.assign_tag_where(tag, e.stream_id == untagged)
        await session.save_changes()
    assert await count(lives, tag) == 2


@pytest.mark.compliance(
    "DcbTagLifecycleCompliance.tombstoning_a_compacted_stream_leaves_nothing_in_the_tag_reads",
)
@ports(LIFE, "compacting_a_tagged_stream_leaves_its_survivor_and_its_neighbour_in_the_tag_reads")
async def test_compacting_keeps_the_tags_of_what_is_left(lives: DocumentStore) -> None:
    tag, email = new_life(), Email(f"ledger-{uuid4()}")
    async with lives.lightweight_session() as session:
        stream = session.events.start_stream(
            None, *(tagged(data, tag, email) for data in (Happened(), Noted(), Noted())), aggregate=Ledger
        )
        neighbour = session.events.start_stream(None, happened(tag), aggregate=Ledger)
        await session.save_changes()
        assert await count(lives, tag) == 4
        await session.events.compact_stream(Ledger, stream)
        await session.save_changes()
        [compacted] = await session.events.fetch_stream(stream)
        assert isinstance(compacted.data, Compacted)
        assert compacted.data.snapshot == Ledger(id=UUID(str(stream)), count=3)
        assert len(await session.events.fetch_stream(neighbour)) == 1
    assert [await count(lives, tag), await count(lives, email)] == [2, 1]
    async with lives.lightweight_session() as session:
        for each in (stream, neighbour):
            session.events.tombstone_stream(each)
        await session.save_changes()
        assert [await count(lives, tag), await count(lives, email)] == [0, 0]
        boundary = await fetch(session, Counter, tag)
        assert boundary.aggregate is None
        boundary.append(happened(tag))
        await session.save_changes()
    assert await count(lives, tag) == 1


@pytest.mark.baseline(
    "EventSourcingTests.explicit_tag_type_registration.honours_a_custom_table_suffix",
)
@ports(LIFE, "tags_queries_and_the_boundary_work_from_an_explicit_registration")
async def test_suffixes_can_be_chosen(tag_stores: TagStores) -> None:
    def register(store: DocumentStore) -> None:
        store.events.register_tag(LifeTag, "lifecycle_enrollee")
        store.events.register_tag(Email, "lifecycle_cohort")

    enrollee, cohort = new_life(), Email("cohort")
    async with tag_stores.open(register) as store, store.lightweight_session() as session:
        await append(store, happened(enrollee, cohort))
        assert await count(store, cohort) == 1
        boundary = await fetch(session, Counter, enrollee)
        boundary.append(tagged(Noted(text="week 1"), enrollee))
        await session.save_changes()
        assert await session.events.aggregate_by_tags(Counter, TagQuery(enrollee)) == Counter(count=2)


# Deleting and appending at the same time


async def saved_but_held(session: DocumentSession) -> tuple[asyncio.Task[None], asyncio.Event]:
    """Save, but stop before the commit until the event is set."""
    reached, release = asyncio.Event(), asyncio.Event()

    async def hold(_: AsyncConnection[Any]) -> None:
        reached.set()
        await release.wait()

    session.add_transaction_participant(hold)
    saving = asyncio.create_task(session.save_changes())
    await reached.wait()
    return saving, release


async def is_waiting(task: asyncio.Task[None]) -> bool:
    done, _ = await asyncio.wait([task], timeout=0.5)
    return not done


@pytest.mark.compliance(
    "DcbTagLifecycleCompliance.a_tombstone_behind_an_append_in_flight_leaves_the_tag_with_the_append",
    "DcbTagLifecycleCompliance.an_append_behind_a_tombstone_carries_the_tag_again",
)
@regressions(
    "a_tombstone_behind_an_append_in_flight_sees_the_append_and_keeps_the_row",
    "an_append_behind_a_tombstone_creates_the_row_again",
)
@pytest.mark.parametrize("delete_first", [True, False])
async def test_deleting_and_appending_wait_for_each_other(lives: DocumentStore, delete_first: bool) -> None:
    tag = new_life()
    doomed = await append(lives, happened(tag))
    async with lives.lightweight_session() as first, lives.lightweight_session() as second:
        deleting, appending = (first, second) if delete_first else (second, first)
        deleting.events.tombstone_stream(doomed)
        appending.events.append(uuid4(), happened(tag))
        saving, release = await saved_but_held(first)
        waiting = asyncio.create_task(second.save_changes())
        assert await is_waiting(waiting)
        release.set()
        await asyncio.gather(saving, waiting)
    assert await count(lives, tag) == 1
    assert await versions(lives) == [str(tag.root)]


@pytest.mark.compliance(
    "DcbTagLifecycleCompliance.a_boundary_behind_a_tombstone_loses",
)
@regressions("a_boundary_behind_a_tombstone_loses")
async def test_a_boundary_loses_against_a_deletion_under_way(lives: DocumentStore) -> None:
    tag = new_life()
    doomed = await append(lives, happened(tag))
    async with lives.lightweight_session() as session, lives.lightweight_session() as deleting:
        boundary = await fetch(session, Counter, tag)
        deleting.events.tombstone_stream(doomed)
        saving, release = await saved_but_held(deleting)
        boundary.append(happened(tag))
        waiting = asyncio.create_task(session.save_changes())
        assert await is_waiting(waiting)
        release.set()
        await saving
        with pytest.raises(TagConcurrencyError):
            await waiting
    assert await versions(lives) == []


@regressions("appends_and_tombstones_racing_over_shared_tags_leave_the_table_right")
async def test_nothing_is_left_after_a_race(lives: DocumentStore) -> None:
    ones = [new_life() for _ in range(3)]
    others = [OtherTag(uuid4()) for _ in range(3)]

    async def work() -> None:
        for _ in range(15):
            stream = await append(lives, happened(choice(ones), choice(others)))  # noqa: S311
            await tombstone(lives, stream)

    await asyncio.gather(*(work() for _ in range(6)))
    assert await versions(lives) == []
    for tag in ones:
        await append(lives, happened(tag))
    assert await versions(lives) == sorted(str(tag.root) for tag in ones)
