"""Capturing events and reading them back, with both types of stream ids and with and without tenants."""

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentSession,
    DocumentStore,
    Event,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    fields,
)
from pymarten.errors import StreamId
from pymarten.events.aggregation import Aggregator
from tests.database import MartenDatabases

GUIDS = "EventSourcingTests.end_to_end_event_capture_and_fetching_the_stream"
STRINGS = f"{GUIDS}_with_string_identifiers"
TENANTS = "EventSourcingTests.multi_tenancy_and_event_capture"
STATE = "EventSourcingTests.fetching_stream_state"
VERSION = "EventSourcingTests.setting_version_number_on_aggregate"
LAST = "EventSourcingTests.when_finding_the_last_good_aggregation"
AT = "EventSourcingTests.aggregate_stream_returns_null_if_the_aggregate_is_null_at_that_point_in_stream"
PLANS = "EventSourcingTests.fetching_stream_query_plans"
SINGLE = "EventSourcingTests.fetch_a_single_event_with_metadata"


def both(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{suite}.{name}" for name in names for suite in (GUIDS, STRINGS)))


class Started(BaseModel):
    name: str


class Joined(BaseModel):
    members: list[str]


class Departed(BaseModel):
    members: list[str]


class Ended(BaseModel):
    pass


class _Party(BaseModel):
    version: int = 0
    name: str = ""
    members: list[str] = []

    @applies
    def on_started(self, event: Started) -> None:
        self.name = event.name

    @applies
    def on_joined(self, event: Joined) -> None:
        self.members += event.members

    @applies
    def on_departed(self, event: Departed) -> None:
        self.members = [member for member in self.members if member not in event.members]

    def should_delete(self, _: Ended) -> bool:
        return True


class PartyByGuid(_Party):
    id: UUID


class PartyByKey(_Party):
    id: str


STARTED = Started(name="Destroy the Ring")
JOINED = Joined(members=["Frodo", "Sam", "Boromir"])
DEPARTED = Departed(members=["Boromir"])


class Quests:
    def __init__(self, store: DocumentStore) -> None:
        self.store = store
        self.by_guid = store.options.stream_identity is StreamIdentity.GUID
        self.tenants = ["Green", "Red"] if store.options.tenancy is TenancyStyle.CONJOINED else [None]
        self.model: type[PartyByGuid | PartyByKey] = PartyByGuid if self.by_guid else PartyByKey

    def new_id(self) -> StreamId:
        return uuid4() if self.by_guid else f"quest/{uuid4()}"

    def session(self, tenant: str | None = None) -> AbstractAsyncContextManager[DocumentSession]:
        return self.store.lightweight_session(tenant=tenant or self.tenants[0])

    async def append(self, stream: StreamId, *events: BaseModel, tenant: str | None = None) -> None:
        async with self.session(tenant) as session:
            session.events.append(stream, *events)
            await session.save_changes()


@pytest.fixture(params=StreamIdentity, ids=lambda identity: identity.name.lower())
def identity(request: pytest.FixtureRequest) -> Any:  # noqa: ANN401
    return request.param


@pytest.fixture(params=[TenancyStyle.SINGLE, TenancyStyle.CONJOINED], ids=lambda style: style.name.lower())
async def quests(
    request: pytest.FixtureRequest, marten_databases: MartenDatabases, identity: StreamIdentity
) -> AsyncIterator[Quests]:
    options = StoreOptions(
        schema=f"basics_{uuid4().hex}",
        tenancy=request.param,
        stream_identity=identity,
        event_metadata=True,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield Quests(store)


@both(
    "capture_events_to_a_new_stream_and_fetch_the_events_back",
    "capture_events_to_a_new_stream_and_fetch_the_events_back_async",
    "capture_events_to_a_new_stream_and_fetch_the_events_back_async_with_linq",
    "capture_events_to_a_new_stream_and_fetch_the_events_back_with_stream_id_provided",
    "capture_events_to_a_non_existing_stream_and_fetch_the_events_back",
    "capture_events_to_an_existing_stream_and_fetch_the_events_back",
    "capture_events_to_a_new_stream_and_fetch_the_events_back_in_another_database_schema",
    "capture_events_to_a_non_existing_stream_and_fetch_the_events_back_in_another_database_schema",
    "capture_events_to_an_existing_stream_and_fetch_the_events_back_in_another_database_schema",
)
@pytest.mark.parametrize("how", ["given", "generated", "append", "several"])
async def test_events_come_back(quests: Quests, how: str) -> None:
    before = datetime.now(UTC) - timedelta(minutes=1)
    stream: StreamId = quests.new_id()
    async with quests.session() as session:
        if how == "append":
            session.events.append(stream, STARTED, JOINED, DEPARTED)
        elif how == "several":
            session.events.start_stream(stream, STARTED)
            await session.save_changes()
            session.events.append(stream, JOINED)
            session.events.append(stream, DEPARTED)
        else:
            given = stream if how == "given" else None
            stream = session.events.start_stream(given, STARTED, JOINED, DEPARTED, aggregate=quests.model)
        await session.save_changes()
    async with quests.session() as session:
        e = fields(Event)
        query = session.events.query_all_raw_events().where(e.stream_id == stream).order_by(e.version)
        for events in await session.events.fetch_stream(stream), await query.to_list():
            assert [event.data for event in events] == [STARTED, JOINED, DEPARTED]
            assert [event.version for event in events] == [1, 2, 3]
            assert {event.stream_id for event in events} == {stream}
            assert all(event.timestamp > before for event in events)


@pytest.mark.baseline(
    f"{STATE}.can_fetch_the_stream_version_and_aggregate_type",
    f"{STATE}.can_fetch_the_stream_version_and_aggregate_type_async",
    f"{STATE}.can_fetch_the_stream_version_through_batch_query",
    f"{STATE}.can_fetch_the_stream_events_through_batch_query",
    f"{STATE}_string_id.can_fetch_the_stream_version_and_aggregate_type",
    f"{STATE}_string_id.can_fetch_the_stream_version_and_aggregate_type_async",
    f"{STATE}_string_id.can_fetch_the_stream_version_through_batch_query",
    f"{STATE}_string_id.can_fetch_the_stream_events_through_batch_query",
    f"{STATE}_string_id.call_fetch_stream_state_on_new_stream",
    f"{PLANS}.fetch_stream_state_by_query_plan",
    f"{PLANS}.fetch_stream_state_by_query_plan_with_string_identity",
    f"{PLANS}.fetch_stream_state_by_query_plan_for_missing_stream_is_null",
    f"{PLANS}.fetch_stream_by_query_plan",
    f"{PLANS}.fetch_stream_by_query_plan_with_string_identity",
    f"{PLANS}.fetch_stream_by_query_plan_with_version_cap",
    f"{PLANS}.fetch_stream_by_query_plan_for_missing_stream_is_empty",
    f"{PLANS}.use_both_plans_in_one_batch",
)
async def test_the_state_of_a_stream(quests: Quests) -> None:
    before = datetime.now(UTC) - timedelta(minutes=1)
    async with quests.session() as session:
        stream = session.events.start_stream(None, STARTED, JOINED, aggregate=quests.model)
        await session.save_changes()
        state, events, first, missing, nothing = await session.batch(
            session.events.fetch_stream_state(stream),
            session.events.fetch_stream(stream),
            session.events.fetch_stream(stream, version=1),
            session.events.fetch_stream_state(quests.new_id()),
            session.events.fetch_stream(quests.new_id()),
        )
        assert state == await session.events.fetch_stream_state(stream)
    assert state is not None
    assert (state.id, state.version) == (stream, 2)
    assert state.aggregate_type == ("party_by_guid" if quests.by_guid else "party_by_key")
    assert state.created >= before
    assert state.last_timestamp >= state.created
    assert [event.data for event in events] == [STARTED, JOINED]
    assert [event.data for event in first] == [STARTED]
    assert (missing, nothing) == (None, [])


@both("live_aggregate_equals_inlined_aggregate_without_hidden_contracts", "aggregate_stream_async_has_the_id")
@pytest.mark.baseline(
    f"{VERSION}.set_on_live_aggregation",
    f"{VERSION}.set_on_inline_single_stream_aggregation",
    f"{VERSION}.set_on_async_single_stream_aggregation",
)
@pytest.mark.parametrize("lifecycle", ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
async def test_every_lifecycle_has_the_same_result(quests: Quests, lifecycle: ProjectionLifecycle) -> None:
    if lifecycle is not ProjectionLifecycle.LIVE:
        quests.store.projections.snapshot(quests.model, SnapshotLifecycle[lifecycle.name])
    stream = quests.new_id()
    await quests.append(stream, STARTED, JOINED)
    await quests.append(stream, DEPARTED)
    if lifecycle is ProjectionLifecycle.ASYNC:
        await quests.store.projection_daemon().catch_up()
    async with quests.session() as session:
        live = await session.events.aggregate_stream(quests.model, stream)
        expected = {"id": stream, "version": 3, "name": STARTED.name, "members": ["Frodo", "Sam"]}
        assert live == quests.model.model_validate(expected)
        if lifecycle is not ProjectionLifecycle.LIVE:
            assert await session.load(quests.model, stream) == live


@both("query_before_saving")
@pytest.mark.baseline(f"{STRINGS}.open_persisted_stream_in_new_store_with_same_settings")
async def test_another_store_with_the_same_settings(marten_databases: MartenDatabases, quests: Quests) -> None:
    quests.store.projections.snapshot(quests.model, SnapshotLifecycle.INLINE)
    stream = quests.new_id()
    async with quests.session() as session:
        assert await session.query(quests.model).count() == 0
    await quests.append(stream, STARTED, JOINED)
    await quests.append(stream, DEPARTED)
    async with DocumentStore(marten_databases.empty(), quests.store.options) as store:
        store.events.register(Started, Joined, Departed)
        now = datetime.now(UTC)
        async with store.query_session(tenant=quests.tenants[0]) as session:
            aggregate = session.events.aggregate_stream
            party = await aggregate(quests.model, stream)
            assert party is not None
            assert party.members == ["Frodo", "Sam"]
            earlier = await aggregate(quests.model, stream, version=2)
            assert earlier is not None
            assert (earlier.members, earlier.version) == (JOINED.members, 2)
            assert await aggregate(quests.model, stream, timestamp=now + timedelta(minutes=1)) == party
            assert await aggregate(quests.model, stream, timestamp=now - timedelta(days=1)) is None
            # The stream has not come that far.
            assert await aggregate(quests.model, stream, version=4) is None
            assert await aggregate(quests.model, quests.new_id()) is None


async def test_going_on_from_an_earlier_state(quests: Quests) -> None:
    stream = quests.new_id()
    await quests.append(stream, STARTED, JOINED, DEPARTED)
    async with quests.session() as session:
        aggregate = session.events.aggregate_stream
        whole = await aggregate(quests.model, stream)
        earlier = await aggregate(quests.model, stream, version=2)
        assert await aggregate(quests.model, stream, state=earlier, from_version=3) == whole
        assert await aggregate(quests.model, stream, state=whole, from_version=4) is whole


@pytest.mark.baseline(
    f"{LAST}.finding_last_aggregate_using_guid",
    f"{LAST}.finding_last_aggregate_using_string",
    f"{LAST}.a_version_past_the_end_of_the_stream_finds_nothing",
    f"{AT}.return_null_when_the_stream_does_not_exist_as_guid_identity",
    f"{AT}.return_null_when_the_stream_does_not_exist_as_string_identity",
    f"{AT}.return_correct_data_at_version_as_guid_identity",
    f"{AT}.return_correct_data_at_version_as_string_identity",
)
async def test_an_aggregate_that_is_deleted_on_the_way(quests: Quests) -> None:
    stream = quests.new_id()
    await quests.append(stream, STARTED, JOINED, Ended(), Ended(), Joined(members=["Gimli"]), Ended())
    async with quests.session() as session:
        found = [await session.events.aggregate_stream(quests.model, stream, version=v) for v in range(1, 8)]
        assert [party and party.members for party in found] == [[], JOINED.members, None, None, ["Gimli"], None, None]
        last_known = session.events.aggregate_stream_to_last_known
        assert await last_known(quests.model, stream) == found[4]
        for version, expected in enumerate([found[0], found[1], found[1], found[1], found[4], found[4], None], 1):
            assert await last_known(quests.model, stream, version=version) == expected
        assert await last_known(quests.model, quests.new_id()) is None


@pytest.mark.baseline(f"{LAST}.does_not_rebuild_from_the_start_for_every_event_it_walks_back")
async def test_the_last_known_state_of_a_long_stream(quests: Quests, monkeypatch: pytest.MonkeyPatch) -> None:
    stream = quests.new_id()
    await quests.append(stream, STARTED, JOINED, *[Ended()] * 200)
    fold, applied = Aggregator.fold, 0

    async def counting(self: Aggregator[Any], session: Any, events: Any, *args: Any) -> Any:  # noqa: ANN401
        nonlocal applied
        applied += len(events)
        return await fold(self, session, events, *args)

    monkeypatch.setattr(Aggregator, "fold", counting)
    async with quests.session() as session:
        party = await session.events.aggregate_stream_to_last_known(quests.model, stream)
    assert party is not None
    assert party.members == JOINED.members
    assert applied <= 3 * 202


@pytest.mark.baseline(
    f"{TENANTS}.capture_events_for_a_tenant",
    f"{TENANTS}.capture_events_for_a_tenant_async",
    f"{TENANTS}.capture_events_for_a_tenant_with_string_identifier",
    f"{TENANTS}.capture_events_for_a_tenant_async_as_string_identifier",
    f"{TENANTS}.append_to_events_a_second_time_with_same_tenant_id",
    f"{TENANTS}.try_to_append_across_tenants_with_tenancy_style_conjoined",
    f"{TENANTS}.tenanted_session_should_not_see_other_tenants_events",
    f"{TENANTS}.capture_events_for_multiple_tenants_in_one_session_as_string_identified",
    f"{TENANTS}.capture_events_for_multiple_tenants_in_one_session_as_guid_identified",
)
@pytest.mark.parametrize("together", [False, True])
async def test_the_same_stream_id_for_two_tenants(quests: Quests, *, together: bool) -> None:
    if quests.tenants == [None]:
        pytest.skip("needs tenants")
    stream = quests.new_id()
    if together:
        async with quests.session("Blue") as session:
            for tenant, events in ("Green", [STARTED, JOINED]), ("Red", [STARTED, JOINED, DEPARTED]):
                session.for_tenant(tenant).events.start_stream(stream, *events)
            await session.save_changes()
    else:
        await quests.append(stream, STARTED, tenant="Green")
        await quests.append(stream, STARTED, JOINED, tenant="Red")
        await quests.append(stream, JOINED, tenant="Green")
        await quests.append(stream, DEPARTED, tenant="Red")
    for tenant, expected in ("Green", [STARTED, JOINED]), ("Red", [STARTED, JOINED, DEPARTED]), ("Blue", []):
        async with quests.session(tenant) as session:
            found = await session.events.fetch_stream(stream)
            assert [event.data for event in found] == expected
            assert [event.version for event in found] == list(range(1, len(expected) + 1))
            assert {event.tenant_id for event in found} == ({tenant} if expected else set())
            assert await session.events.query_raw_event_data_only(Joined).count() == (JOINED in expected)


@pytest.mark.baseline(
    f"{SINGLE}.fetch_with_metadata_asynchronously", f"{SINGLE}.fetch_asynchronously", f"{SINGLE}.fetch_in_batch_query"
)
async def test_one_event_by_its_id(quests: Quests) -> None:
    async with quests.session() as session:
        session.metadata.correlation_id, session.metadata.causation_id = "the correlation", "the cause"
        stream = session.events.start_stream(None, STARTED, JOINED, DEPARTED)
        await session.save_changes()
        events = await session.events.fetch_stream(stream)
        assert {(event.correlation_id, event.causation_id) for event in events} == {("the correlation", "the cause")}
        one, same, missing = await session.batch(
            session.events.load(events[1].id), session.events.load(events[1].id, Joined), session.events.load(uuid4())
        )
        assert one == same == events[1]
        assert missing is None
        assert await session.events.load(uuid4(), Joined) is None
