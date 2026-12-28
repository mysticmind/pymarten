"""Ports ``EventDataQueryCompliance``, ``StreamStateQueryCompliance``, ``AggregateToLinqOperatorCompliance``, and
``EventQueryCompliance`` without the tags, which are in ``test_event_query_tags``.

.NET takes the filters of ``EventQuery`` as an object. Here they are ordinary conditions.
"""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel
from sqlalchemy import ColumnElement

from pymarten import (
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventQuery,
    MultipleDocumentsError,
    NewEvent,
    NoDocumentError,
    StoreOptions,
    StreamIdentity,
    StreamState,
    TenancyStyle,
    UnknownEventTypeError,
    applies,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases
from tests.loose import fields


def event_query(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"EventQueryCompliance.{name}" for name in names))


def event_data(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"EventDataQueryCompliance.{name}" for name in names))


def stream_states(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"StreamStateQueryCompliance.{name}" for name in names))


def aggregate_to(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"AggregateToLinqOperatorCompliance.{name}" for name in names))


@pytest.fixture
def conninfo(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> str:
    """A database of its own, because these queries see every event."""
    return marten_databases.new(StoreOptions(), metadata="metadata_store" in request.fixturenames)


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(conninfo) as store:
        yield store


@pytest.fixture
async def metadata_store(store: DocumentStore) -> DocumentStore:
    return store


@pytest.fixture
async def string_store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(stream_identity=StreamIdentity.STRING)
    async with DocumentStore(marten_databases.new(options), options) as store:
        yield store


@pytest.fixture
async def conjoined_store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.new(options), options) as store:
        yield store


class CargoLoaded(BaseModel):
    cargo: str
    tonnes: int = 0


class CargoInspected(BaseModel):
    inspector: str


class CargoUnloaded(BaseModel):
    port: str


class NeverHappened(BaseModel):
    cargo: str


e, s, loaded = fields(Event), fields(StreamState), fields(CargoLoaded)
ONE, TWO = uuid4(), uuid4()
START = datetime(2026, 1, 1, tzinfo=UTC)
CORRELATIONS = ("x", "x", "y", "x", "y")
USERS = ("helen", "greta", "helen", "helen", "greta")
CARGOES = (
    (ONE, CargoLoaded(cargo="grain", tonnes=50)),
    (TWO, CargoLoaded(cargo="coal", tonnes=100)),
    (ONE, CargoInspected(inspector="alice")),
    (TWO, CargoInspected(inspector="bob")),
    (ONE, CargoUnloaded(port="Lisbon")),
)


def minute(count: int) -> datetime:
    return START + timedelta(minutes=count)


async def load_cargo(store: DocumentStore) -> None:
    """Five events, one a minute, of two streams that take turns."""
    async with store.lightweight_session() as session:
        for position, (stream, event) in enumerate(CARGOES):
            session.metadata.correlation_id = CORRELATIONS[position]
            session.metadata.causation_id = f"cause {position}"
            session.metadata.last_modified_by = USERS[position]
            session.events.append(stream, NewEvent(event, timestamp=minute(position)))
            await session.save_changes()


def raw(session: DocumentSession) -> EventQuery[Event[Any]]:
    return session.events.query_all_raw_events()


type Condition = ColumnElement[bool]
CASES: list[tuple[str, Condition, list[int]]] = [
    ("results_are_ordered_by_sequence_ascending_across_streams", e.version > 0, [0, 1, 2, 3, 4]),
    ("filters_by_a_single_event_type_name", e.type_name == "cargo_inspected", [2, 3]),
    ("filters_by_multiple_event_type_names", e.type_name.in_(["cargo_loaded", "cargo_unloaded"]), [0, 1, 4]),
    (
        "the_single_event_type_name_unions_into_the_list",
        (e.type_name == "cargo_loaded") | e.type_name.in_(["cargo_unloaded"]),
        [0, 1, 4],
    ),
    (
        "an_unknown_event_type_name_unions_quietly_with_known_ones",
        e.type_name.in_(["cargo_loaded", "no_such_type"]),
        [0, 1],
    ),
    ("duplicate_event_type_names_do_not_double_count", e.type_name.in_(["cargo_loaded"] * 2), [0, 1]),
    (
        "a_single_name_overlapping_the_list_dedupes",
        (e.type_name == "cargo_loaded") | e.type_name.in_(["cargo_loaded", "cargo_unloaded"]),
        [0, 1, 4],
    ),
    ("filters_by_stream_id", e.stream_id == ONE, [0, 2, 4]),
    ("filters_by_correlation_id", e.correlation_id == "x", [0, 1, 3]),
    ("filters_by_causation_id", e.causation_id == "cause 3", [3]),
    ("filters_by_user_name", e.user_name == "helen", [0, 2, 3]),
    ("timestamp_window_is_inclusive_and_filters", e.timestamp.between(minute(1), minute(3)), [1, 2, 3]),
    ("timestamp_from_alone_is_a_half_open_window", e.timestamp >= minute(1), [1, 2, 3, 4]),
    ("timestamp_to_alone_is_a_half_open_window", e.timestamp <= minute(2), [0, 1, 2]),
    (
        "a_timestamp_window_of_one_instant_returns_exactly_the_events_at_it",
        e.timestamp.between(minute(3), minute(3)),
        [3],
    ),
    ("an_inverted_window_matches_nothing_by_contract", (e.timestamp >= minute(3)) & (e.timestamp <= minute(1)), []),
    ("a_window_matching_nothing_is_an_empty_answer_not_an_error", e.timestamp > minute(10), []),
    (
        "filters_by_event_type_and_stream_together",
        (e.type_name == "cargo_loaded") & (e.stream_id == ONE),
        [0],
    ),
    (
        "filters_by_event_type_and_timestamp_window_together",
        (e.type_name == "cargo_loaded") & e.timestamp.between(minute(1), minute(2)),
        [1],
    ),
    (
        "filters_by_correlation_id_and_event_type_together",
        (e.correlation_id == "x") & (e.type_name == "cargo_inspected"),
        [3],
    ),
    (
        "filters_by_correlation_id_and_timestamp_window_together",
        (e.correlation_id == "x") & e.timestamp.between(minute(1), minute(2)),
        [1],
    ),
    ("filters_by_user_name_and_event_type_together", (e.user_name == "helen") & (e.type_name == "cargo_loaded"), [0]),
    (
        "filters_by_multiple_event_types_and_stream_together",
        e.type_name.in_(["cargo_loaded", "cargo_unloaded"]) & (e.stream_id == ONE),
        [0, 4],
    ),
]


@pytest.mark.parametrize(
    ("condition", "expected"),
    [pytest.param(condition, expected, marks=event_query(name), id=name) for name, condition, expected in CASES],
)
async def test_conditions(metadata_store: DocumentStore, condition: Condition, expected: list[int]) -> None:
    await load_cargo(metadata_store)
    async with metadata_store.lightweight_session() as session:
        found = await raw(session).where(condition).to_page(1, size=100)
        assert [event.data for event in found.items] == [CARGOES[position][1] for position in expected]
        assert [event.timestamp for event in found.items] == [minute(position) for position in expected]
        assert await raw(session).where(condition).count() == found.total == len(expected)


@event_query(
    "sequence_window_is_inclusive_and_filters",
    "sequence_floor_alone_is_a_half_open_window",
    "sequence_ceiling_alone_is_a_half_open_window",
    "a_sequence_window_of_one_sequence_returns_exactly_that_event",
    "windows_pinned_to_the_first_and_last_events_are_inclusive_at_both_extremes",
    "filters_by_event_type_and_sequence_window_together",
    "filters_by_stream_and_sequence_window_together",
    "type_and_both_windows_intersect_as_and",
)
async def test_sequences(metadata_store: DocumentStore) -> None:
    await load_cargo(metadata_store)
    async with metadata_store.lightweight_session() as session:
        every = [event.sequence for event in await raw(session).to_list()]

        async def found(*conditions: Condition) -> list[int]:
            return [every.index(event.sequence) for event in await raw(session).where(*conditions).to_list()]

        assert every == sorted(set(every))
        assert await found(e.sequence.between(every[1], every[3])) == [1, 2, 3]
        assert await found(e.sequence >= every[2]) == [2, 3, 4]
        assert await found(e.sequence <= every[2]) == [0, 1, 2]
        assert await found(e.sequence.between(every[2], every[2])) == [2]
        assert await found(e.sequence.between(every[0], every[-1])) == [0, 1, 2, 3, 4]
        assert await found(e.timestamp.between(minute(0), minute(4))) == [0, 1, 2, 3, 4]
        assert await found(e.type_name == "cargo_inspected", e.sequence.between(every[1], every[3])) == [2, 3]
        assert await found(e.stream_id == ONE, e.sequence >= every[1]) == [2, 4]
        window = e.timestamp.between(minute(1), minute(4)), e.sequence <= every[3]
        assert await found(e.type_name == "cargo_loaded", *window) == [1]


@event_query(
    "paging_walks_the_sequence_ordering_and_reports_the_total",
    "paging_composes_with_filtering",
)
async def test_pages(metadata_store: DocumentStore, conninfo: str) -> None:
    await load_cargo(metadata_store)
    with psycopg.connect(conninfo) as connection:  # Moves the first event behind the others in the table.
        connection.execute("update mt_events set is_skipped = false where version = 1 and stream_id = %s", (ONE,))
    async with metadata_store.lightweight_session() as session:
        pages = [await raw(session).to_page(number, size=2) for number in (1, 2, 3, 4)]
        assert [len(page.items) for page in pages] == [2, 2, 1, 0]
        assert {page.total for page in pages} == {5}
        assert [event.data for page in pages for event in page.items] == [event for _, event in CARGOES]

        page = await raw(session).where(e.stream_id == ONE).to_page(2, size=2)
        assert ([event.data for event in page.items], page.total) == ([CARGOES[4][1]], 3)
        assert await raw(session).order_by(e.sequence.desc()).select(e.version).limit(2).to_list() == [3, 2]
        # The limit applies to the oldest events here too.
        assert await raw(session).limit(3).max(e.timestamp) == minute(2)


@event_data(
    "only_events_of_the_requested_type_across_every_stream",
    "where_on_a_numeric_member",
    "where_on_a_string_member",
    "a_predicate_over_several_members",
    "ordering_and_paging_over_a_body_member",
    "the_shared_terminators_dispatch_against_this_queryable",
    "a_queryable_composes_across_statements",
    "an_empty_answer_when_nothing_matches",
    "an_event_type_with_no_events_is_an_empty_answer",
)
@pytest.mark.baseline("EventSourcingTests.querying_event_data_with_linq.can_query_against_event_type")
async def test_event_data(store: DocumentStore) -> None:
    grain, coal, ore = (
        CargoLoaded(cargo=cargo, tonnes=tonnes) for cargo, tonnes in (("grain", 999), ("coal", 1000), ("ore", 2500))
    )
    async with store.lightweight_session() as session:
        query = session.events.query_raw_event_data_only(CargoLoaded)
        assert not await query.exists()
        session.events.append(uuid4(), grain, CargoInspected(inspector="coal"), coal)
        await session.save_changes()
        session.events.append(uuid4(), ore, CargoUnloaded(port="coal"))
        await session.save_changes()

        assert await query.to_list() == [grain, coal, ore]
        assert await query.where(loaded.tonnes >= 1000).to_list() == [coal, ore]
        assert await query.where(loaded.cargo == "coal").to_list() == [coal]
        assert await query.where(loaded.tonnes > 100, loaded.cargo != "coal").to_list() == [grain, ore]
        assert await query.where(loaded.tonnes > 100).where(loaded.cargo == "ore").to_list() == [ore]
        assert await query.where(loaded.tonnes > 9000).to_list() == []

        ordered = query.order_by(loaded.tonnes.desc())
        assert await ordered.offset(1).limit(1).to_list() == [coal]
        assert await ordered.first() == ore
        assert await query.where(loaded.cargo == "lead").first() is None
        assert await query.count() == 3
        assert await query.sum(loaded.tonnes) == 4499

        # What Marten recorded about the events can be used too.
        assert await query.where(e.version == 1).select(loaded.cargo, e.version).to_list() == [("grain", 1), ("ore", 1)]
        assert await session.events.query_raw_event_data_only(NeverHappened).to_list() == []


@event_data(
    "a_raw_event_predicate_true_of_every_event_returns_every_event",
    "raw_events_by_version",
    "raw_events_by_stream",
    "raw_events_by_sequence",
    "raw_events_by_event_type_name",
    "raw_events_by_timestamp",
)
@pytest.mark.baseline(
    *(
        f"EventSourcingTests.querying_event_data_with_linq.{name}"
        for name in (
            "can_fetch_all_events",
            "can_fetch_all_events_after_now",
            "can_fetch_all_events_before_now",
            "can_fetch_events_by_sequence",
            "can_fetch_by_version",
            "can_search_by_stream",
            "can_search_by_event_types",
            "can_make_the_query_with_distinct_and_count",
        )
    )
)
async def test_raw_events(store: DocumentStore) -> None:
    await load_cargo(store)
    async with store.lightweight_session() as session:
        query = raw(session)
        assert len(await query.where(e.version > 0).to_list()) == 5
        assert [event.stream_id for event in await query.where(e.version == 1).to_list()] == [ONE, TWO]
        assert {event.stream_id for event in await query.where(e.stream_id == TWO).to_list()} == {TWO}
        [first, second, *_] = await query.to_list()
        assert await query.where(e.sequence <= second.sequence).count() == 2
        assert await query.where(e.timestamp > minute(5)).to_list() == []
        assert await query.where(e.id == first.id).one() == first
        assert await query.where(e.id.in_([first.id, second.id])).to_list() == [first, second]
        assert await query.of_types(CargoInspected, CargoUnloaded).count() == 3
        assert await query.of_types(NeverHappened).count() == 0
        assert set(await query.include_archived().select(e.stream_id).distinct().to_list()) == {ONE, TWO}
        assert await query.include_archived().select(e.stream_id).distinct().count() == 2
        with pytest.raises(MultipleDocumentsError, match="Event"):
            await query.one()
        with pytest.raises(NoDocumentError, match="Event"):
            await query.where(e.id == uuid4()).one()


class ComplianceFreighter(BaseModel):
    id: UUID
    dockings: int = 0


class ComplianceTugboat(BaseModel):
    id: UUID


class Fleet:
    def __init__(self, store: DocumentStore, conninfo: str) -> None:
        self.store = store
        self._conninfo = conninfo

    async def launch(
        self, version: int = 1, kind: type[BaseModel] | None = ComplianceFreighter, *, compacted: int = 0
    ) -> UUID:
        async with self.store.lightweight_session() as session:
            events = [CargoUnloaded(port=str(number)) for number in range(version)]
            stream = session.events.start_stream(None, *events, aggregate=kind)
            await session.save_changes()
        if compacted:  # Only .NET can do this so far.
            with psycopg.connect(self._conninfo) as connection:
                connection.execute("update mt_streams set compacted_version = %s where id = %s", (compacted, stream))
        assert isinstance(stream, UUID)
        return stream

    async def archive(self, stream: UUID) -> None:
        async with self.store.lightweight_session() as session:
            session.events.archive_stream(stream)
            await session.save_changes()

    async def find(self, *conditions: Condition) -> list[StreamId]:
        async with self.store.query_session() as session:
            query = session.events.query_stream_states().where(*conditions).order_by(s.created, s.id)
            found = [stream.id for stream in await query.to_list()]
            assert await query.count() == len(found)
            assert await query.exists() == bool(found)
            return found


@pytest.fixture
def fleet(store: DocumentStore, conninfo: str) -> Fleet:
    return Fleet(store, conninfo)


@stream_states(
    "where_on_id",
    "where_on_version",
    "where_on_aggregate_type_typeof_equality",
    "where_on_is_archived_in_both_directions",
    "where_on_compacted_version",
    "the_compaction_policy_shape",
    "version_bound_combines_with_aggregate_type",
    "a_queryable_composes_across_statements",
    "every_predicate_returns_an_empty_answer_when_nothing_matches",
)
async def test_stream_conditions(fleet: Fleet) -> None:
    small = await fleet.launch(3)
    grown = await fleet.launch(9, compacted=5)
    compacted = await fleet.launch(9, compacted=9)
    tugboat = await fleet.launch(9, ComplianceTugboat)
    untyped = await fleet.launch(1, None)
    archived = await fleet.launch(9)
    await fleet.archive(archived)

    freighter = s.aggregate_type == ComplianceFreighter
    assert await fleet.find() == [small, grown, compacted, tugboat, untyped, archived]
    assert await fleet.find(s.id == grown) == [grown]
    assert await fleet.find(s.id.in_([small, tugboat])) == [small, tugboat]
    assert await fleet.find(s.version >= 3, s.version < 9) == [small]
    assert await fleet.find(freighter) == [small, grown, compacted, archived]
    assert await fleet.find(s.aggregate_type == "compliance_tugboat") == [tugboat]
    assert await fleet.find(s.aggregate_type.is_(None)) == [untyped]
    assert await fleet.find(s.is_archived) == [archived]
    assert await fleet.find(~s.is_archived) == [small, grown, compacted, tugboat, untyped]
    assert await fleet.find(s.compacted_version == 5) == [grown]
    assert await fleet.find(freighter, s.version - s.compacted_version > 3, ~s.is_archived) == [grown]
    assert await fleet.find(freighter, s.version >= 9, ~s.is_archived) == [grown, compacted]
    for nothing in (s.id == uuid4(), s.version > 1000, s.created > datetime.now(UTC) + timedelta(days=1)):
        assert await fleet.find(nothing) == []


@stream_states("where_on_created", "where_on_last_timestamp", "fetch_stream_state_carries_the_compaction_watermark")
async def test_times_of_streams(fleet: Fleet) -> None:
    first, second = await fleet.launch(9, compacted=5), await fleet.launch()
    async with fleet.store.lightweight_session() as session:
        session.events.append(first, CargoUnloaded(port="later"))
        await session.save_changes()
        one, two = [await session.events.fetch_stream_state(stream) for stream in (first, second)]
        assert one is not None
        assert two is not None
        assert (one.version, one.compacted_version, two.compacted_version) == (10, 5, 0)
        assert await session.events.query_stream_states().where(s.id == first).one() == one
    assert await fleet.find(s.created >= two.created) == [second]
    assert await fleet.find(s.last_timestamp >= one.last_timestamp) == [first]


@stream_states("paging_walks_the_stated_ordering", "the_shared_terminators_dispatch_against_this_queryable")
async def test_pages_of_streams(fleet: Fleet) -> None:
    created = [await fleet.launch(version) for version in (4, 1, 1, 1, 1)]
    async with fleet.store.query_session() as session:
        ordered = session.events.query_stream_states().order_by(s.created, s.id)
        pages = [await ordered.to_page(number, size=2) for number in (1, 2, 3, 4)]
        assert [state.id for page in pages for state in page.items] == created
        assert {page.total for page in pages} == {5}
        oldest = await ordered.first()
        assert oldest is not None
        assert oldest.id == created[0]
        assert await ordered.where(s.version >= 3).count() == 1
        assert await ordered.select(s.id, s.version).limit(1).to_list() == [(created[0], 4)]
        assert await ordered.sum(s.version) == 8


@stream_states("where_on_key_for_a_string_identified_store")
async def test_string_keys(string_store: DocumentStore) -> None:
    async with string_store.lightweight_session() as session:
        for key in ("freighter-a", "freighter-b"):
            session.events.start_stream(key, CargoUnloaded(port=key))
        await session.save_changes()
        state = await session.events.query_stream_states().where(s.id == "freighter-b").one()
        assert (state.id, state.version) == ("freighter-b", 1)
        assert await raw(session).where(e.stream_id.startswith("freighter-")).count() == 2
        assert await raw(session).where(e.stream_id.in_(["freighter-a"])).count() == 1
        with pytest.raises(ConfigurationError, match=r"STRING stream ids .*, so UUID"):
            await raw(session).where(e.stream_id == uuid4()).to_list()


class TrailStarted(BaseModel):
    name: str


class MilesWalked(BaseModel):
    miles: int


class _Trail(BaseModel):
    name: str = ""
    miles: int = 0

    @applies
    def on_started(self, event: TrailStarted) -> None:
        self.name = event.name

    @applies
    def on_walked(self, event: MilesWalked) -> None:
        self.miles += event.miles


class Trail(_Trail):
    id: UUID


class TrailByKey(_Trail):
    id: str


@aggregate_to(
    "can_aggregate_events_to_aggregate_type_asynchronously",
    "can_aggregate_with_initial_state_asynchronously",
    "returns_null_when_the_query_matches_no_events",
    "gets_the_id_set",
)
async def test_aggregating_a_query(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        first = session.events.start_stream(None, TrailStarted(name="Long Trail"), MilesWalked(miles=10))
        second = session.events.start_stream(None, MilesWalked(miles=5), MilesWalked(miles=7))
        await session.save_changes()
        assert isinstance(first, UUID)

        trail = await raw(session).aggregate_to(Trail)
        assert trail is not None
        assert (trail.id, trail.name, trail.miles) == (second, "Long Trail", 22)

        only_first = raw(session).where(e.stream_id == first)
        assert await only_first.aggregate_to(Trail) == Trail(id=first, name="Long Trail", miles=10)
        start = Trail(id=uuid4(), miles=100)
        assert await only_first.aggregate_to(Trail, start) == Trail(id=first, name="Long Trail", miles=110)
        assert await raw(session).where(e.stream_id == uuid4()).aggregate_to(Trail, start) is None
        with pytest.raises(ConfigurationError, match="needs whole events"):
            await session.events.query_raw_event_data_only(MilesWalked).aggregate_to(Trail)


@aggregate_to("gets_the_key_set")
async def test_aggregating_a_query_by_key(string_store: DocumentStore) -> None:
    async with string_store.lightweight_session() as session:
        for key in ("long", "other"):
            session.events.start_stream(key, TrailStarted(name=key))
        await session.save_changes()
        assert await raw(session).where(e.stream_id == "long").aggregate_to(TrailByKey) == TrailByKey(
            id="long", name="long"
        )


async def test_tenants(conjoined_store: DocumentStore) -> None:
    shared = uuid4()
    for tenant, port in (("acme", "Kiel"), ("umbrella", "Oslo")):
        async with conjoined_store.lightweight_session(tenant=tenant) as session:
            session.events.append(shared, CargoUnloaded(port=port))
            await session.save_changes()

    async with conjoined_store.lightweight_session(tenant="acme") as session:
        ports = session.events.query_raw_event_data_only(CargoUnloaded).select(fields(CargoUnloaded).port)
        states = session.events.query_stream_states().order_by(s.tenant_id)
        assert await ports.to_list() == ["Kiel"]
        assert await ports.for_tenants("umbrella").to_list() == ["Oslo"]
        assert await ports.for_all_tenants().to_list() == ["Kiel", "Oslo"]
        assert await raw(session).for_all_tenants().where(e.tenant_id == "umbrella").count() == 1
        assert [state.tenant_id for state in await states.to_list()] == ["acme"]
        assert [state.tenant_id for state in await states.for_all_tenants().to_list()] == ["acme", "umbrella"]


async def test_mistakes(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        for condition, message in (
            (e.is_archived, r"is_archived cannot be used here: .*include_archived\(\)"),
            (e.correlation_id == "x", "correlation_id cannot be used here: the event store does not record it"),
            (e.stream_id == "text", r"GUID stream ids \(StoreOptions.stream_identity\), so 'text' must be a UUID"),
            (s.version > 1, "a query for Event cannot use a field of StreamState"),
            (loaded.tonnes > 1, "a query for Event cannot use a field of CargoLoaded"),
        ):
            with pytest.raises(ConfigurationError, match=message):
                await raw(session).where(condition).to_list()
        with pytest.raises(ConfigurationError, match="CargoUnloaded cannot use a field of CargoLoaded"):
            await session.events.query_raw_event_data_only(CargoUnloaded).where(loaded.tonnes > 1).to_list()
        with pytest.raises(ConfigurationError, match="not multi-tenant"):
            raw(session).for_all_tenants()
        with pytest.raises(ConfigurationError, match="only for CargoLoaded already"):
            session.events.query_raw_event_data_only(CargoLoaded).of_types(CargoUnloaded)
    with pytest.raises(AttributeError, match=r"queries cannot use Event\.data"):
        _ = e.data


async def test_documents_have_no_event_fields(documents: DocumentStore) -> None:
    async with documents.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="a query for Trail cannot use a field of Event"):
            await session.query(Trail).where(e.version > 1).to_list()


async def test_event_types_of_others(store: DocumentStore, conninfo: str) -> None:
    """They cannot be read, but what Marten recorded about them can."""
    await load_cargo(store)
    async with (
        DocumentStore(conninfo) as other,
        other.query_session() as session,
    ):
        query = session.events.query_all_raw_events()
        assert await query.select(e.type_name).distinct().count() == 3
        with pytest.raises(UnknownEventTypeError):
            await query.to_list()
        assert len(await query.of_types(CargoLoaded).to_list()) == 2
