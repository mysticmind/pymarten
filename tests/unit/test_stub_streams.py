"""Testing decisions without a database."""

from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import EventStream, NewEvent
from pymarten.testing import StubEventStream

STUBS = "EventSourcingTests.StubEventStreamTests"


class BookingId(RootModel[UUID]):
    pass


class Booking(BaseModel):
    id: UUID | BookingId
    seats: int
    is_cancelled: bool = False


class BookingStarted(BaseModel):
    seats: int


class SeatsReserved(BaseModel):
    seats: int


class SeatsReleased(BaseModel):
    seats: int


class Rejected(BaseModel):
    reason: str


def reserve(stream: EventStream[Booking], seats: int) -> None:
    booking = stream.aggregate
    if booking is None:
        stream.append(BookingStarted(seats=seats))
    elif booking.is_cancelled:
        stream.append(Rejected(reason="cancelled"))
    elif seats:
        stream.append(SeatsReserved(seats=seats))


def transfer(source: EventStream[Booking], target: EventStream[Booking], seats: int) -> None:
    if source.id == target.id:
        source.append(Rejected(reason="the same"))
        return
    source.append(SeatsReleased(seats=seats))
    target.append(SeatsReserved(seats=seats))


@pytest.mark.baseline(
    f"{STUBS}.the_happy_path",
    f"{STUBS}.the_stream_does_not_exist_yet",
    f"{STUBS}.nothing_to_append",
)
def test_decisions() -> None:
    known = StubEventStream(Booking(id=uuid4(), seats=10))
    reserve(known, 2)
    assert known.appended == [SeatsReserved(seats=2)]
    missing = StubEventStream[Booking](None)
    reserve(missing, 4)
    assert missing.appended == [BookingStarted(seats=4)]
    unchanged = StubEventStream(Booking(id=uuid4(), seats=10))
    reserve(unchanged, 0)
    assert unchanged.appended == []


@pytest.mark.baseline(f"{STUBS}.a_command_that_spans_two_streams", f"{STUBS}.the_two_streams_are_the_same_stream")
def test_two_streams() -> None:
    first, second = (StubEventStream(Booking(id=uuid4(), seats=10)) for _ in range(2))
    transfer(first, second, 3)
    assert (first.appended, second.appended) == ([SeatsReleased(seats=3)], [SeatsReserved(seats=3)])
    again = StubEventStream(first.aggregate, stream_id=second.id)
    transfer(again, second, 3)
    assert again.appended == [Rejected(reason="the same")]


@pytest.mark.baseline(
    f"{STUBS}.events_appended_versus_event_envelopes",
    f"{STUBS}.versions_are_settable_for_a_version_sensitive_handler",
    f"{STUBS}.append_one",
    f"{STUBS}.append_many",
)
def test_identity_versions_and_metadata() -> None:
    booking = Booking(id=BookingId(uuid4()), seats=1)
    stream = StubEventStream(booking, starting_version=4)
    assert BookingId(UUID(str(stream.id))) == booking.id
    stream.append(SeatsReserved(seats=1), NewEvent(SeatsReserved(seats=2), user_name="Ann"))
    assert (stream.starting_version, stream.current_version) == (4, 6)
    assert [event.user_name for event in stream.events] == [None, "Ann"]
    assert StubEventStream(booking, stream_id="booking-1").id == "booking-1"
    assert StubEventStream(None).starting_version == 0
