"""Ports ``EventMetadataCompliance``."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import DEFAULT_TENANT, DocumentSession, DocumentStore, Event, NewEvent

SUITE = "EventMetadataCompliance"


class ShipmentBooked(BaseModel):
    reference: str


BOOKED = ShipmentBooked(reference="SHP-1")


async def save_and_fetch(
    session: DocumentSession, *events: BaseModel | NewEvent[ShipmentBooked]
) -> list[Event[ShipmentBooked]]:
    stream_id = session.events.start_stream(None, *events)
    await session.save_changes()
    return await session.events.fetch_stream(stream_id)


@pytest.mark.compliance(f"{SUITE}.version_is_per_stream_and_one_based")
@pytest.mark.compliance(f"{SUITE}.sequence_is_store_global_and_monotonic_across_streams")
async def test_versions_count_per_stream_and_sequences_across_the_store(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        first = await save_and_fetch(session, BOOKED, BOOKED)
        second = await save_and_fetch(session, BOOKED)
    assert [event.version for event in first] == [1, 2]
    assert [event.version for event in second] == [1]
    assert second[0].sequence > first[1].sequence


@pytest.mark.compliance(f"{SUITE}.events_carry_the_default_tenant_in_a_single_tenant_store")
@pytest.mark.compliance(f"{SUITE}.event_type_name_matches_the_registry")
async def test_events_carry_the_default_tenant_and_their_type(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        [event] = await save_and_fetch(session, BOOKED)
    assert event.tenant_id == DEFAULT_TENANT
    assert event.type_name == store.events.alias_for(ShipmentBooked)


@pytest.mark.compliance(f"{SUITE}.headers_survive_the_round_trip")
async def test_headers_survive_the_round_trip(metadata_store: DocumentStore) -> None:
    async with metadata_store.lightweight_session() as session:
        [event] = await save_and_fetch(session, NewEvent(BOOKED, headers={"origin": "compliance", "attempt": 3}))
    assert event.headers == {"origin": "compliance", "attempt": 3}


@pytest.mark.compliance(f"{SUITE}.an_event_with_no_headers_saves_with_every_metadata_column_enabled")
async def test_an_event_needs_no_headers(metadata_store: DocumentStore) -> None:
    async with metadata_store.lightweight_session() as session:
        [event] = await save_and_fetch(session, BOOKED)
    assert event.headers is None


def describe(session: DocumentSession) -> None:
    session.metadata.correlation_id = "test-correlation-id"
    session.metadata.causation_id = "test-causation-id"
    session.metadata.last_modified_by = "Last Person"
    session.metadata.headers["my-custom-metadata"] = "my-custom-metadata-value"


@pytest.mark.compliance(f"{SUITE}.the_session_correlation_and_causation_ids_are_stamped_on_every_event_when_enabled")
@pytest.mark.compliance(f"{SUITE}.the_session_user_name_is_stamped_on_every_event_when_enabled")
@pytest.mark.compliance(f"{SUITE}.a_session_header_is_stamped_on_every_event_when_enabled")
async def test_the_sessions_metadata_is_recorded_on_every_event(metadata_store: DocumentStore) -> None:
    async with metadata_store.lightweight_session() as session:
        describe(session)
        events = await save_and_fetch(session, BOOKED, BOOKED, BOOKED)
    assert len(events) == 3
    for event in events:
        assert event.correlation_id == "test-correlation-id"
        assert event.causation_id == "test-causation-id"
        assert event.user_name == "Last Person"
        assert event.headers == {"my-custom-metadata": "my-custom-metadata-value"}


@pytest.mark.compliance(f"{SUITE}.the_session_correlation_and_causation_ids_are_dropped_when_disabled")
@pytest.mark.compliance(f"{SUITE}.the_session_user_name_is_dropped_when_disabled")
@pytest.mark.compliance(f"{SUITE}.a_session_header_is_dropped_when_headers_are_disabled")
async def test_metadata_is_dropped_when_the_store_does_not_record_it(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        describe(session)
        [event] = await save_and_fetch(session, BOOKED)
    assert (event.correlation_id, event.causation_id, event.user_name, event.headers) == (None, None, None, None)


@pytest.mark.compliance(f"{SUITE}.a_user_name_set_on_one_event_beats_the_sessions")
@pytest.mark.compliance(f"{SUITE}.correlation_and_causation_set_on_one_event_beat_the_sessions")
async def test_an_events_own_metadata_wins_over_the_sessions(metadata_store: DocumentStore) -> None:
    own = NewEvent(
        BOOKED,
        correlation_id="own-correlation",
        causation_id="own-causation",
        user_name="Kevin McHale",
        headers={"my-custom-metadata": "own", "extra": True},
    )
    async with metadata_store.lightweight_session() as session:
        describe(session)
        first, second = await save_and_fetch(session, own, BOOKED)
    assert (first.correlation_id, first.causation_id, first.user_name) == (
        "own-correlation",
        "own-causation",
        "Kevin McHale",
    )
    assert first.headers == {"my-custom-metadata": "own", "extra": True}
    assert (second.correlation_id, second.user_name) == ("test-correlation-id", "Last Person")


@pytest.mark.compliance(f"{SUITE}.an_event_id_set_before_the_save_is_kept")
async def test_an_event_id_can_be_chosen(store: DocumentStore) -> None:
    event_id = uuid4()
    async with store.lightweight_session() as session:
        _, event = await save_and_fetch(session, BOOKED, NewEvent(BOOKED, id=event_id))
    assert event.id == event_id


@pytest.mark.compliance(f"{SUITE}.the_envelope_is_fully_populated_after_a_round_trip")
@pytest.mark.compliance(f"{SUITE}.the_typed_event_wrapper_exposes_the_same_metadata")
@pytest.mark.compliance(f"{SUITE}.an_event_without_headers_reports_no_header_rather_than_throwing")
async def test_an_event_has_all_of_its_metadata(store: DocumentStore) -> None:
    before = datetime.now(UTC) - timedelta(minutes=1)
    async with store.lightweight_session() as session:
        stream_id = session.events.start_stream(None, BOOKED)
        await session.save_changes()
        [event] = await session.events.fetch_stream(stream_id)
        typed = await session.events.load(event.id, ShipmentBooked)
    assert event.id != UUID(int=0)
    assert (event.stream_id, event.version, event.data, event.is_archived) == (stream_id, 1, BOOKED, False)
    assert event.sequence > 0
    assert event.type_name == "shipment_booked"
    assert before < event.timestamp < datetime.now(UTC) + timedelta(minutes=1)
    assert not event.headers
    assert typed == event


@pytest.mark.compliance(f"{SUITE}.timestamps_advance_with_the_stream")
async def test_later_events_have_later_timestamps(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        stream_id = session.events.start_stream(None, BOOKED)
        await session.save_changes()
        session.events.append(stream_id, BOOKED)
        await session.save_changes()
        first, second = await session.events.fetch_stream(stream_id)
    assert first.timestamp < second.timestamp


@pytest.mark.compliance(f"{SUITE}.each_event_keeps_its_own_value_of_a_header")
@pytest.mark.compliance(f"{SUITE}.a_header_on_an_event_built_from_an_object_typed_body_is_kept_on_append")
async def test_each_event_has_its_own_headers(metadata_store: DocumentStore) -> None:
    async with metadata_store.lightweight_session() as session:
        colors = ["red", "blue", "green", "orange"]
        *started, appended = [NewEvent(BOOKED, headers={"color": color}) for color in colors]
        stream_id = session.events.start_stream(None, *started)
        await session.save_changes()
        session.events.append(stream_id, appended)
        await session.save_changes()
        events = await session.events.fetch_stream(stream_id)
    assert [event.headers for event in events] == [{"color": color} for color in colors]


@pytest.mark.compliance(f"{SUITE}.a_timestamp_set_on_an_event_that_starts_a_stream_is_kept")
@pytest.mark.compliance(f"{SUITE}.a_timestamp_set_on_an_appended_event_is_kept")
async def test_a_timestamp_can_be_chosen(store: DocumentStore) -> None:
    timestamp = datetime(2020, 2, 29, 12, 30, 15, 123456, tzinfo=UTC)
    async with store.lightweight_session() as session:
        stream_id = session.events.start_stream(None, NewEvent(BOOKED, timestamp=timestamp), BOOKED)
        await session.save_changes()
        session.events.append(stream_id, NewEvent(BOOKED, timestamp=timestamp), BOOKED)
        await session.save_changes()
        events = await session.events.fetch_stream(stream_id)
    assert [event.timestamp == timestamp for event in events] == [True, False, True, False]
