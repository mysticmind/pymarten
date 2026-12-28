"""Ports the part of ``EventQueryCompliance`` that is about tags."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from opentelemetry import trace
from pydantic import BaseModel, RootModel, ValidationError
from sqlalchemy import ColumnElement

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    NewEvent,
    StoreOptions,
    TagStorage,
    has_tag,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases
from tests.loose import fields

SUITE = "EventQuery"
e = fields(Event)


class ManifestId(RootModel[UUID]):
    pass


class ShipperCode(RootModel[str]):
    pass


class CargoLoaded(BaseModel):
    cargo: str


class CargoInspected(BaseModel):
    inspector: str


class CargoUnloaded(BaseModel):
    port: str


class Port:
    """A store in which each event is one of a stream of its own."""

    def __init__(self, store: DocumentStore) -> None:
        self.store = store

    async def append(self, data: BaseModel, *tags: RootModel[Any]) -> int:
        async with self.store.lightweight_session() as session:
            session.events.append(uuid4(), NewEvent(data, tags=tags))
            await session.save_changes()
            assert session.last_appended_position is not None
            return session.last_appended_position.sequence

    async def find(self, *conditions: ColumnElement[bool]) -> list[int]:
        async with self.store.query_session() as session:
            query = session.events.query_all_raw_events().where(*conditions)
            found = [event.sequence for event in await query.to_list()]
            assert await query.count() == len(found)
            return found


@pytest.fixture(params=list(TagStorage), ids=lambda storage: storage.name.lower())
async def port(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[Port]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, event_metadata=True, tag_storage=request.param)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.events.register_tag(ManifestId, "manifest")
        store.events.register_tag(ShipperCode, "shipper")
        yield Port(store)


@pytest.mark.baseline(
    "EventSourcingTests.event_query_tag_values_tests.tag_values_filter_in_both_storage_modes",
    "EventSourcingTests.event_query_tag_values_tests.tag_values_match_a_value_regardless_of_casing",
    "EventSourcingTests.event_query_tag_values_tests.query_by_tags_accepts_either_spelling_of_the_name",
    "EventSourcingTests.event_query_tag_values_tests.query_by_tags_matches_a_value_regardless_of_casing",
    "EventSourcingTests.event_query_tag_conditions_hstore_tests.tag_conditions_filter_by_hstore_containment",
    "EventSourcingTests.event_query_tag_conditions_hstore_tests.a_condition_scoped_to_an_event_type_narrows_the_unscoped_match",
    "EventSourcingTests.event_query_tag_conditions_hstore_tests.tag_conditions_and_compose_with_the_other_filters",
)
@ports(
    SUITE,
    "filters_by_tag_conditions",
    "tag_conditions_combine_with_the_other_filters_as_and",
    "filters_by_tags_and_sequence_window_together",
    "a_tag_condition_scoped_to_an_event_type_narrows_the_unscoped_match",
    "tagged_events_across_streams_return_in_global_sequence_order",
    "filters_by_a_tag_name_and_value",
    "a_tag_name_is_either_the_table_suffix_or_the_clr_type_name",
    "tag_name_matching_is_case_insensitive",
    "a_tag_value_matches_regardless_of_its_casing",
    "tag_values_combine_with_the_other_filters_as_and",
    "a_tag_value_matching_nothing_is_an_empty_answer_not_an_error",
    "every_filter_alone_returns_an_empty_answer_when_nothing_matches",
)
async def test_one_tag(port: Port) -> None:
    manifest, other = ManifestId(uuid4()), ManifestId(uuid4())
    grain = await port.append(CargoLoaded(cargo="grain"), manifest)
    await port.append(CargoInspected(inspector="noise"))
    alice = await port.append(CargoInspected(inspector="alice"), manifest)
    await port.append(CargoLoaded(cargo="coal"), other)
    lisbon = await port.append(CargoUnloaded(port="Lisbon"), manifest)
    text = str(manifest.root)
    for condition in (
        has_tag(manifest),
        *(has_tag(name, text) for name in ("manifest", "MANIFEST", "ManifestId", "manifestid")),
        has_tag("manifest", text.upper()),
    ):
        assert await port.find(condition) == [grain, alice, lisbon]
        assert await port.find(condition, e.type_name == "cargo_loaded") == [grain]
        assert await port.find(condition, e.sequence.between(alice, lisbon - 1)) == [alice]
    for nothing in (
        has_tag(ManifestId(uuid4())),
        has_tag("manifest", str(uuid4())),
        e.type_name.in_(["no_such_event_type", "nor_this_one"]),
        e.stream_id == uuid4(),
        e.correlation_id == "none",
        e.causation_id == "none",
        e.user_name == "nobody",
    ):
        assert await port.find(nothing) == []


@pytest.mark.baseline(
    "EventSourcingTests.event_query_tag_values_tests.multiple_tag_values_and_together",
)
@ports(SUITE, "overlapping_tag_conditions_do_not_duplicate_events", "multiple_tag_entries_are_combined_with_and")
async def test_several_tags(port: Port) -> None:
    manifest, shipper = ManifestId(uuid4()), ShipperCode("acme")
    both = await port.append(CargoLoaded(cargo="both"), manifest, shipper)
    first = await port.append(CargoInspected(inspector="manifest only"), manifest)
    second = await port.append(CargoUnloaded(port="shipper only"), shipper)
    await port.append(CargoLoaded(cargo="none"))
    assert await port.find(has_tag(manifest) | has_tag(shipper)) == [both, first, second]
    assert await port.find(has_tag("manifest", str(manifest.root)), has_tag("shipper", "acme")) == [both]


@ports(SUITE, "the_lossy_tag_filter_keeps_paging_and_the_total_count")
async def test_pages(port: Port) -> None:
    manifest = ManifestId(uuid4())
    expected = []
    for number in range(5):
        expected.append(await port.append(CargoLoaded(cargo=f"match {number}"), manifest))
        await port.append(CargoInspected(inspector="noise"))
    async with port.store.query_session() as session:
        query = session.events.query_all_raw_events().where(has_tag("manifest", str(manifest.root)))
        pages = [await query.to_page(number, size=2) for number in (1, 2, 3)]
    assert [len(page.items) for page in pages] == [2, 2, 1]
    assert {page.total for page in pages} == {5}
    assert [event.sequence for page in pages for event in page.items] == expected


@pytest.mark.baseline(
    "EventSourcingTests.event_query_tag_values_tests.query_by_tags_refuses_an_unregistered_name",
)
@ports(SUITE, "an_unregistered_tag_name_is_refused")
async def test_mistakes(port: Port) -> None:
    with pytest.raises(ConfigurationError, match=r"'no_such_tag' is not a registered tag.*ManifestId, ShipperCode"):
        await port.find(has_tag("no_such_tag", "whatever"))
    with pytest.raises(ValidationError, match="ManifestId"):
        await port.find(has_tag("manifest", "whatever"))


@ports(
    SUITE,
    "a_kitchen_sink_query_isolates_exactly_one_event",
    "a_kitchen_sink_query_with_the_lossy_tag_filter_isolates_exactly_one_event",
)
@pytest.mark.usefixtures("telemetry")
async def test_everything_at_once(port: Port) -> None:
    manifest, shipper, stream = ManifestId(uuid4()), ShipperCode("acme"), uuid4()
    tracer, bullseye = trace.get_tracer("tests"), CargoLoaded(cargo="bullseye")
    with tracer.start_as_current_span("outer"), tracer.start_as_current_span("inner"):
        async with port.store.lightweight_session() as session:
            causation = session.metadata.causation_id
            assert causation is not None
            session.metadata.correlation_id = "sink"
            session.metadata.last_modified_by = "sink-user"
            session.events.append(
                stream,
                NewEvent(bullseye, tags=[manifest, shipper]),
                NewEvent(CargoInspected(inspector="wrong type"), tags=[manifest, shipper]),
                NewEvent(CargoLoaded(cargo="no shipper"), tags=[manifest]),
            )
            session.events.append(uuid4(), NewEvent(CargoLoaded(cargo="wrong stream"), tags=[manifest, shipper]))
            await session.save_changes()
    async with port.store.lightweight_session() as session:
        session.events.append(stream, CargoLoaded(cargo="untagged"))
        await session.save_changes()
        every = await session.events.query_all_raw_events().to_list()
        assert len(every) == 5
        for tags in (
            has_tag(manifest) & has_tag(shipper),
            has_tag("manifest", str(manifest.root)) & has_tag("ShipperCode", "acme"),
        ):
            query = session.events.query_all_raw_events().where(
                e.stream_id == stream,
                e.type_name.in_(["cargo_unloaded", "cargo_loaded"]),
                e.correlation_id == "sink",
                e.causation_id == causation,
                e.user_name == "sink-user",
                e.timestamp.between(every[0].timestamp, every[-1].timestamp),
                e.sequence.between(every[0].sequence, every[-1].sequence),
                tags,
            )
            [event] = await query.to_list()
            assert event.data == bullseye
