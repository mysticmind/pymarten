"""Looking at the streams of stores with several databases.

Ports ``DatabasePerTenantExplorerCompliance`` and ``ShardedTenancyExplorerCompliance``. Marten has methods for this;
here they are queries in a session, whose store and tenant say what they can see.
"""

from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    ConfigurationError,
    DatabasePool,
    DocumentStore,
    ExplicitAssignment,
    ManagedTenantPartitions,
    MultiDatabaseStore,
    QuerySession,
    StaticDatabases,
    StoreOptions,
    StreamIdentity,
    StreamState,
    TenancyStyle,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases
from tests.loose import fields

APART, SHARDED = "DatabasePerTenantExplorer", "ShardedTenancyExplorer"
SCOPES = "TenantPartitionedEventsTests.sharded_explorer_tenant_scoping_5383"
s = fields(StreamState)


class Sighted(BaseModel):
    text: str


async def append(store: MultiDatabaseStore, tenant: str, stream: UUID | str, *texts: str) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *[Sighted(text=text) for text in texts])
        await session.save_changes()


async def streams(session: QuerySession) -> list[UUID | str]:
    found = await session.events.query_stream_states().order_by(s.last_timestamp.desc()).limit(50).to_list()
    return [each.id for each in found]


async def all_streams(store: DocumentStore) -> list[tuple[str, UUID | str]]:
    async with store.query_session(tenant=DEFAULT_TENANT) as session:
        found = await session.events.query_stream_states().for_all_tenants().order_by(s.tenant_id, s.id).to_list()
        return [(each.tenant_id, each.id) for each in found]


@pytest.fixture
async def apart(marten_databases: MartenDatabases) -> AsyncIterator[MultiDatabaseStore]:
    databases = {"a": (marten_databases.new(None), ["red"]), "b": (marten_databases.new(None), ["blue"])}
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with MultiDatabaseStore(StaticDatabases(databases), options) as store:
        store.events.register(Sighted)
        yield store


@pytest.fixture
async def sharded(marten_databases: MartenDatabases) -> AsyncIterator[MultiDatabaseStore]:
    """Red and blue share a database, and green is in another one."""
    shards = {name: marten_databases.new(None) for name in ("first", "second")}
    pool = DatabasePool(marten_databases.new(None), schema="pool", databases=shards, assignment=ExplicitAssignment())
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING,
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=ManagedTenantPartitions(schema="tenants"),
        partition_events_by_tenant=True,
    )
    async with MultiDatabaseStore(pool, options) as store:
        store.events.register(Sighted)
        for tenant, shard in (("red", "first"), ("blue", "first"), ("green", "second")):
            await store.add_tenant(tenant, shard)
        yield store


@ports(
    APART,
    "the_store_is_genuinely_backed_by_more_than_one_database",
    "a_database_scoped_listing_answers_only_that_database",
    "a_database_scoped_stream_read_does_not_see_another_databases_stream",
    "a_database_scoped_metadata_read_answers_only_that_database",
    "a_tenant_scoped_listing_answers_from_that_tenants_database",
)
@ports(
    "EventStoreExplorer",
    "recent_streams_scoped_to_the_database_agree_with_the_store_global_read",
    "stream_metadata_scoped_to_the_database_agrees_with_the_store_global_read",
    "stream_events_scoped_to_the_database_agree_with_the_store_global_read",
)
async def test_a_database_shows_its_own_streams(apart: MultiDatabaseStore) -> None:
    first, second = await apart.databases()
    assert (first.database, second.database) == ("a", "b")
    red, blue = uuid4(), uuid4()
    await append(apart, "red", red, "one", "two")
    await append(apart, "blue", blue, "one")
    for store, tenant, own, other in ((first, "red", red, blue), (second, "blue", blue, red)):
        for session in (store.query_session(tenant=tenant), apart.query_session(tenant=tenant)):
            async with session as opened:
                assert await streams(opened) == [own]
                assert len(await opened.events.fetch_stream(own)) == (2 if own == red else 1)
                assert await opened.events.fetch_stream_state(own) is not None
                assert await opened.events.fetch_stream(other) == []
                assert await opened.events.fetch_stream_state(other) is None


@ports(
    APART,
    "a_store_global_listing_is_not_a_silent_partial_answer",
    "a_store_global_stream_read_is_not_a_silent_partial_answer",
)
async def test_all_databases_or_none(apart: MultiDatabaseStore) -> None:
    red, blue = uuid4(), uuid4()
    await append(apart, "red", red, "one")
    await append(apart, "blue", blue, "one")
    assert set(await apart.query_across_databases(streams)) == {red, blue}
    with pytest.raises(ConfigurationError, match="needs a tenant"):
        async with apart.query_session(tenant=""):
            pass


@pytest.mark.baseline(
    f"{SCOPES}.recent_streams_for_one_tenant_must_not_list_a_co_located_tenants_streams",
    f"{SCOPES}.reading_a_stream_for_one_tenant_must_not_return_a_co_located_tenants_events",
)
@ports(
    SHARDED,
    "the_store_is_genuinely_backed_by_more_than_one_database",
    "a_database_scoped_listing_with_no_tenant_sees_every_co_located_tenant",
    "a_tenant_scoped_listing_does_not_leak_a_co_located_tenants_streams",
    "a_tenant_scoped_stream_read_does_not_leak_a_co_located_tenants_events",
    "tenant_scoped_stream_metadata_does_not_leak_a_co_located_tenants_stream",
    "a_database_and_tenant_scoped_read_applies_both",
    "a_tenant_in_another_shard_is_not_visible_from_this_one",
)
async def test_tenants_that_share_a_database(sharded: MultiDatabaseStore) -> None:
    first, second = sorted(await sharded.databases(), key=lambda store: str(store.database))
    await append(sharded, "red", "same", "red")
    await append(sharded, "blue", "same", "blue", "blue again")
    await append(sharded, "blue", "own", "blue")
    await append(sharded, "green", "far", "green")
    assert await all_streams(first) == [("blue", "own"), ("blue", "same"), ("red", "same")]
    assert await all_streams(second) == [("green", "far")]
    for session in (first.query_session(tenant="red"), sharded.query_session(tenant="red")):
        async with session as red:
            assert await streams(red) == ["same"]
            assert [event.data for event in await red.events.fetch_stream("same")] == [Sighted(text="red")]
            assert (state := await red.events.fetch_stream_state("same")) is not None
            assert (state.version, state.tenant_id) == (1, "red")
            assert await red.events.fetch_stream_state("own") is None
            assert await red.events.fetch_stream_state("far") is None
