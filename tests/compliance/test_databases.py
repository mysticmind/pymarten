"""Stores whose tenants have databases of their own.

Ports ``MultiDatabaseTenancyCompliance`` and ``MultiDatabaseDaemonCompliance``.
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    EventPosition,
    MultiDatabaseStore,
    QuerySession,
    SnapshotLifecycle,
    StaticDatabases,
    StoreOptions,
    UnknownTenantError,
    WaitOutcome,
    applies,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

TENANCY, DAEMON = "MultiDatabaseTenancy", "MultiDatabaseDaemon"
RED, GREEN, BLUE = TENANTS = ("mdt_red", "mdt_green", "mdt_blue")
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=20), slow_polling=timedelta(milliseconds=50))
SOON = timedelta(seconds=30)


class ParcelShipped(BaseModel):
    label: str


class ShipmentTally(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def ship(self, _: ParcelShipped) -> None:
        self.count += 1


class Parcel(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    label: str


@pytest.fixture
async def databases(marten_databases: MartenDatabases) -> AsyncIterator[MultiDatabaseStore]:
    conninfos = {f"db_{tenant}": (marten_databases.new(StoreOptions()), [tenant]) for tenant in TENANTS}
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with MultiDatabaseStore(StaticDatabases(conninfos), options) as store:
        store.projections.snapshot(ShipmentTally, SnapshotLifecycle.ASYNC)
        yield store


async def append(store: MultiDatabaseStore, tenant: str, count: int) -> EventPosition:
    async with store.lightweight_session(tenant=tenant) as session:
        for number in range(count):
            session.events.start_stream(None, ParcelShipped(label=f"{tenant}-{number}"))
        await session.save_changes()
        assert session.last_appended_position is not None
        return session.last_appended_position


async def store_parcels(store: MultiDatabaseStore) -> None:
    for index, tenant in enumerate(TENANTS):
        async with store.lightweight_session(tenant=tenant) as session:
            session.store(*(Parcel(label=f"{tenant}-{number}") for number in range(index + 1)))
            await session.save_changes()


async def all_parcels(session: QuerySession) -> list[Parcel]:
    return await session.query(Parcel).to_list()


async def name(session: QuerySession) -> list[str]:
    assert session.database is not None
    return [session.database]


@ports(
    TENANCY,
    "the_store_has_a_database_per_tenant",
    "find_database_for_tenant_resolves_each_tenant_to_its_own_database",
    "find_database_for_tenant_answers_null_for_an_unknown_tenant_and_provisions_nothing",
)
async def test_each_tenant_has_a_database(databases: MultiDatabaseStore) -> None:
    every = [store.database for store in await databases.databases()]
    assert every == [f"db_{tenant}" for tenant in TENANTS]
    for tenant in TENANTS:
        found = await databases.find_for_tenant(tenant)
        assert found is await databases.for_tenant(tenant)
        assert found.database == f"db_{tenant}"
    assert await databases.find_for_tenant("mdt_never_seen") is None
    with pytest.raises(UnknownTenantError, match="mdt_never_seen"):
        await databases.for_tenant("mdt_never_seen")
    assert [store.database for store in await databases.databases()] == every


@ports(TENANCY, "a_tenants_documents_live_only_in_its_database")
async def test_documents_are_in_one_database(databases: MultiDatabaseStore) -> None:
    parcel = Parcel(label="red only")
    async with databases.lightweight_session(tenant=RED) as session:
        session.store(parcel)
        await session.save_changes()
    async with databases.query_session(tenant=RED) as session:
        assert await session.load(Parcel, parcel.id) == parcel
    async with databases.query_session(tenant=GREEN) as session:
        assert await session.load(Parcel, parcel.id) is None


@ports(TENANCY, "a_session_that_names_no_tenant_is_refused")
@ports(DAEMON, "a_daemon_with_no_tenant_is_refused_when_the_default_tenant_is_disabled")
async def test_a_tenant_is_needed(databases: MultiDatabaseStore) -> None:
    with pytest.raises(TypeError, match="tenant"):
        databases.lightweight_session()  # type: ignore[call-arg]
    with pytest.raises(ConfigurationError, match="needs a tenant"):
        async with databases.lightweight_session(tenant=""):
            pass
    # A daemon is for all databases, or comes from the store of a tenant.
    with pytest.raises(ConfigurationError, match="needs a tenant"):
        await databases.for_tenant("")
    with pytest.raises(ConfigurationError, match="needs a tenant"):
        async with (await databases.for_tenant(RED)).lightweight_session():
            pass


@pytest.mark.baseline(
    "MultiTenancyTests.read_your_writes_per_database.the_position_names_the_tenants_database",
)
@ports(TENANCY, "an_appended_position_names_the_tenants_database")
async def test_positions_have_the_database(databases: MultiDatabaseStore) -> None:
    assert await append(databases, RED, 3) == EventPosition(3, RED, f"db_{RED}")
    assert await append(databases, GREEN, 1) == EventPosition(1, GREEN, f"db_{GREEN}")


@pytest.mark.baseline(
    "MultiTenancyTests.read_your_writes_per_database.each_database_is_waited_on_by_its_own_progression",
)
@ports(TENANCY, "each_database_is_waited_on_by_its_own_progression")
async def test_waiting_for_one_database(databases: MultiDatabaseStore) -> None:
    red, green = await append(databases, RED, 3), await append(databases, GREEN, 1)
    async with (await databases.for_tenant(RED)).projection_daemon(QUICK):
        assert (await databases.wait_for_projections(red, ShipmentTally, timeout=SOON)).reached
    result = await databases.wait_for_projections(green, ShipmentTally, timeout=timedelta(milliseconds=300))
    assert result.outcome is WaitOutcome.TIMED_OUT
    assert list(result.sequences.values()) == [None]
    async with (await databases.for_tenant(GREEN)).projection_daemon(QUICK):
        assert (await databases.wait_for_projections(green, ShipmentTally, timeout=SOON)).reached


@pytest.mark.baseline(
    "MultiTenancyTests.read_your_writes_per_database.a_position_read_back_from_a_header_finds_its_database",
)
@ports(TENANCY, "a_position_read_back_from_its_text_finds_its_database")
async def test_waiting_for_a_position_from_text(databases: MultiDatabaseStore) -> None:
    position = EventPosition.parse(str(await append(databases, BLUE, 2)))
    async with (await databases.for_tenant(BLUE)).projection_daemon(QUICK):
        assert (await databases.wait_for_projections(position, ShipmentTally, timeout=SOON)).reached
    for unknown in (EventPosition(1, BLUE), EventPosition(1, BLUE, "elsewhere")):
        with pytest.raises((ValueError, ConfigurationError), match="database"):
            await databases.wait_for_projections(unknown, ShipmentTally, timeout=SOON)


@ports(
    TENANCY,
    "query_across_all_databases_flattens_every_databases_results",
    "query_across_all_databases_keeps_each_databases_results_together",
    "query_across_all_databases_hands_each_database_to_the_query_once",
)
async def test_queries_across_databases(databases: MultiDatabaseStore) -> None:
    await store_parcels(databases)
    labels = [parcel.label for parcel in await databases.query_across_databases(all_parcels, at_once=2)]
    assert sorted(labels) == [f"{BLUE}-0", f"{BLUE}-1", f"{BLUE}-2", f"{GREEN}-0", f"{GREEN}-1", f"{RED}-0"]
    tenants = [label.rpartition("-")[0] for label in labels]
    assert len([tenant for index, tenant in enumerate(tenants) if tenants[index - 1] != tenant]) == len(TENANTS)
    assert sorted(await databases.query_across_databases(name)) == sorted(f"db_{tenant}" for tenant in TENANTS)


@ports(
    TENANCY,
    "query_across_named_tenants_visits_only_their_databases",
    "query_across_no_named_tenants_is_an_empty_result",
    "query_across_an_unknown_tenant_is_refused_before_any_database_is_queried",
)
async def test_queries_for_some_tenants(databases: MultiDatabaseStore) -> None:
    await store_parcels(databases)
    assert await databases.query_across_databases(name, tenants=[GREEN]) == [f"db_{GREEN}"]
    found = await databases.query_across_databases(all_parcels, tenants=[GREEN, BLUE])
    assert sorted({parcel.label.rpartition("-")[0] for parcel in found}) == [BLUE, GREEN]
    assert len(found) == 5

    async def never(_: QuerySession) -> list[Any]:
        raise AssertionError("this must not run")

    assert await databases.query_across_databases(never, tenants=[]) == []
    with pytest.raises(UnknownTenantError, match="mdt_nobody"):
        await databases.query_across_databases(never, tenants=[RED, "mdt_nobody"])


@ports(
    TENANCY,
    "query_across_all_databases_never_runs_more_queries_at_once_than_the_limit",
    "query_across_all_databases_refuses_a_parallelism_below_one",
)
async def test_the_limit_of_queries_at_once(databases: MultiDatabaseStore) -> None:
    running, peak = 0, 0

    async def measure(_: QuerySession) -> list[int]:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.1)
        running -= 1
        return []

    await databases.query_across_databases(measure, at_once=2)
    assert peak == 2
    with pytest.raises(ValueError, match="at least 1"):
        await databases.query_across_databases(measure, at_once=0)


@ports(TENANCY, "query_across_all_databases_fails_when_one_database_fails")
async def test_a_failing_query(databases: MultiDatabaseStore) -> None:
    async def fail(session: QuerySession) -> list[int]:
        if session.database == f"db_{GREEN}":
            raise RuntimeError("boom")
        return [1]

    with pytest.raises(RuntimeError, match="boom"):
        await databases.query_across_databases(fail)


@ports(
    "ProjectionCoordinator",
    "the_main_database_daemon_is_reachable_and_projecting",
    "all_daemons_includes_the_main_database_daemon",
)
@ports(DAEMON, "each_tenants_events_are_projected_into_its_own_database")
async def test_daemons_of_all_databases(databases: MultiDatabaseStore) -> None:
    stream = uuid4()
    for index, tenant in enumerate(TENANTS):
        async with databases.lightweight_session(tenant=tenant) as session:
            session.events.start_stream(stream, *(ParcelShipped(label=str(number)) for number in range(index + 1)))
            await session.save_changes()
    async with databases.projection_daemon(QUICK) as daemon:
        assert daemon.daemons.keys() == {f"db_{tenant}" for tenant in TENANTS}
        for store in await databases.databases():
            await store.wait_for_non_stale_projection_data(SOON)
    for index, tenant in enumerate(TENANTS):
        async with databases.query_session(tenant=tenant) as session:
            assert await session.load(ShipmentTally, stream) == ShipmentTally(id=stream, count=index + 1)


@ports(DAEMON, "a_tenants_daemon_runs_against_that_tenants_database_only")
async def test_the_daemon_of_one_database(databases: MultiDatabaseStore) -> None:
    for tenant in (RED, GREEN):
        await append(databases, tenant, 2)
    red, green = await databases.for_tenant(RED), await databases.for_tenant(GREEN)
    async with red.projection_daemon(QUICK):
        await red.wait_for_non_stale_projection_data(SOON)
    assert await databases.query_across_databases(lambda session: session.query(ShipmentTally).to_list(), tenants=[RED])
    assert not await databases.query_across_databases(
        lambda session: session.query(ShipmentTally).to_list(), tenants=[GREEN]
    )
    assert {row.sequence for row in await red.projection_progress()} == {2}
    assert await green.projection_progress() == []
