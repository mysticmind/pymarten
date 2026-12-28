"""Queries for the states of streams: across tenants, after compacting, and what they refuse."""

from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    StoreOptions,
    StreamIdentity,
    StreamState,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases
from tests.loose import fields

ALL = "EventSourcingTests.query_stream_states_for_all_tenants"
REFUSED = "EventSourcingTests.query_stream_states_refusals"
COMPACTED = "EventSourcingTests.compaction_watermark_on_string_identified_streams"
s = fields(StreamState)


class Counted(BaseModel):
    by: int = 1


class Counter(BaseModel):
    id: UUID | str
    value: int = 0

    @applies
    def on_counted(self, event: Counted) -> None:
        self.value += event.by


def options(**changes: object) -> StoreOptions:
    return StoreOptions(schema=f"states_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, **changes)  # type: ignore[arg-type]


async def start(store: DocumentStore, stream: UUID | str, events: int, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream, *[Counted()] * events, aggregate=Counter)
        await session.save_changes()


@pytest.fixture
async def tenants(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    conjoined = options(tenancy=TenancyStyle.CONJOINED, allow_default_tenant=False)
    async with DocumentStore(marten_databases.empty(), conjoined) as store:
        yield store


@pytest.mark.baseline(
    f"{ALL}.the_reported_case_every_tenants_streams_with_the_default_tenant_disabled",
    f"{ALL}.the_tenant_is_translatable_in_where_and_order_by",
    f"{ALL}.tenant_scoped_stream_states_carry_their_tenant",
)
async def test_streams_of_all_tenants(tenants: DocumentStore) -> None:
    shared, other = uuid4(), uuid4()
    await start(tenants, shared, 2, "a")
    await start(tenants, shared, 1, "b")
    await start(tenants, other, 3, "b")
    with pytest.raises(ConfigurationError):
        async with tenants.query_session() as session:
            await session.events.query_stream_states().to_list()
    async with tenants.query_session(tenant="a") as session:
        own = session.events.query_stream_states()
        assert [(state.id, state.tenant_id) for state in await own.to_list()] == [(shared, "a")]
        every = own.for_all_tenants()
        found = {(state.id, state.tenant_id, state.version) for state in await every.to_list()}
        assert found == {(shared, "a", 2), (shared, "b", 1), (other, "b", 3)}
        assert {state.id for state in await every.where(s.tenant_id == "b").to_list()} == {shared, other}
        ordered = await every.where(s.id == shared).order_by(s.tenant_id.desc()).to_list()
        assert [state.tenant_id for state in ordered] == ["b", "a"]
        assert await every.where(s.tenant_id != "b").count() == 1


@pytest.mark.baseline(
    f"{ALL}.single_tenanted_events_read_as_the_tenant_less_query_with_the_default_tenant",
    f"{REFUSED}.a_tenant_scope_on_a_tenantless_store_is_refused_by_name",
)
async def test_a_store_without_tenants(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.empty(), options()) as store:
        streams = {uuid4(), uuid4()}
        for stream in streams:
            await start(store, stream, 1)
        async with store.query_session() as session:
            states = await session.events.query_stream_states().to_list()
            assert {state.id for state in states} == streams
            assert {state.tenant_id for state in states} == {DEFAULT_TENANT}
            with pytest.raises(ConfigurationError):
                await session.events.query_stream_states().for_tenants("a").to_list()


@pytest.mark.baseline(f"{COMPACTED}.partial_then_full_compaction_move_the_watermark")
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_the_compacted_version(marten_databases: MartenDatabases, identity: StreamIdentity) -> None:
    async with DocumentStore(marten_databases.empty(), options(stream_identity=identity)) as store:
        stream: UUID | str = uuid4() if identity is StreamIdentity.GUID else "counter"
        await start(store, stream, 9)
        async with store.lightweight_session() as session:
            grown = session.events.query_stream_states().where(s.id == stream, s.version - s.compacted_version > 3)
            await session.events.compact_stream(Counter, stream, version=5)
            await session.save_changes()
            assert [(state.version, state.compacted_version) for state in await grown.to_list()] == [(9, 5)]
            await session.events.compact_stream(Counter, stream)
            await session.save_changes()
            assert await grown.count() == 0
            state = await session.events.fetch_stream_state(stream)
            assert state is not None
            assert (state.version, state.compacted_version) == (9, 9)
