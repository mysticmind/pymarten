"""Ports most of ``EventMetadataCompliance``."""

from uuid import uuid4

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
