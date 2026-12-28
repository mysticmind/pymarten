"""Projections of a running daemon can be started and stopped by themselves, also for one tenant."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeListener,
    ConfigurationError,
    DaemonMode,
    DaemonOptions,
    DocumentStore,
    EventRange,
    ShardState,
    SnapshotLifecycle,
    StartFrom,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    UnknownTenantError,
    applies,
)
from tests.database import MartenDatabases

BY_TENANT = "TenantPartitionedEventsTests"
SOON = timedelta(seconds=15)
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=30))
NOTHING = replace(QUICK, only=frozenset())
TENANTS = ["alpha", "beta"]


class Counted(BaseModel):
    pass


class Count(BaseModel):
    id: UUID
    events: int = 0

    @applies
    def counted(self, _: Counted) -> None:
        if self.events >= Trouble.after:
            raise OSError("no")
        self.events += 1


class Other(BaseModel):
    id: UUID
    events: int = 0

    @applies
    def counted(self, _: Counted) -> None:
        self.events += 1


class Trouble:
    after = 1_000_000


class Recorder(Subscription):
    start_from = StartFrom.present()

    def __init__(self) -> None:
        self.seen: list[int] = []
        self.entered, self.go_on = asyncio.Event(), asyncio.Event()
        self.go_on.set()

    async def process_events(
        self, page: EventRange, _: SubscriptionController, __: SubscriptionSession
    ) -> ChangeListener | None:
        self.entered.set()
        await self.go_on.wait()
        self.seen += [event.sequence for event in page.events]
        return None


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def new_store(conninfo: str, *, by_tenant: bool = False, schema: str | None = None) -> DocumentStore:
    options = StoreOptions(
        schema=schema or f"choosing_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED if by_tenant else TenancyStyle.SINGLE,
        partition_events_by_tenant=by_tenant,
    )
    store = DocumentStore(conninfo, options)
    for model in (Count, Other):
        store.projections.snapshot(model, SnapshotLifecycle.ASYNC)
    return store


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with new_store(conninfo) as store:
        yield store


@pytest.fixture
async def shared(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with new_store(conninfo, by_tenant=True) as store:
        await store.storage.add_tenants(TENANTS)
        yield store


async def count(store: DocumentStore, times: int = 1, *, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(uuid4(), *(Counted() for _ in range(times)))
        await session.save_changes()


async def reaches(store: DocumentStore, name: str, sequence: int) -> None:
    async def there() -> bool:
        return any(row.name == name and row.sequence >= sequence for row in await store.projection_progress())

    await until(there)


async def until(condition: Callable[[], Awaitable[bool]]) -> None:
    async with asyncio.timeout(SOON.total_seconds()):
        while not await condition():  # noqa: ASYNC110
            await asyncio.sleep(0.02)


async def progress(store: DocumentStore) -> dict[str, int]:
    return {row.name: row.sequence for row in await store.projection_progress() if row.projection != "HighWaterMark"}


@pytest.mark.baseline("DaemonTests.basic_functionality.start_and_stop_a_projection")
async def test_one_stops_and_goes_on_later(store: DocumentStore) -> None:
    async with store.projection_daemon(QUICK) as daemon:
        await count(store, 3)
        await store.wait_for_non_stale_projection_data(SOON)
        await daemon.stop_projection(Count)
        assert daemon.states["Count:All"] == (ShardState.STOPPED, None)
        assert daemon.running == ["Other"]
        [row] = [row for row in await store.projection_progress() if row.name == "Count:All"]
        assert row.status == "Stopped"

        await count(store, 2)
        await reaches(store, "Other:All", 5)
        await asyncio.sleep(0.2)
        assert await progress(store) == {"Count:All": 3, "Other:All": 5}

        await daemon.stop_projection("Count")  # It does not matter if it has stopped already.
        await daemon.start_projection("Count")
        await store.wait_for_non_stale_projection_data(SOON)
        assert await progress(store) == {"Count:All": 5, "Other:All": 5}
        assert daemon.running == ["Count", "Other"]


async def test_starts_everything_again_with_the_daemon(store: DocumentStore) -> None:
    daemon = store.projection_daemon(QUICK)
    async with daemon:
        await daemon.stop_projection(Count)
    async with daemon:
        assert sorted(daemon.running) == ["Count", "Other"]
        await count(store)
        await store.wait_for_non_stale_projection_data(SOON)


async def test_runs_only_what_was_chosen(store: DocumentStore) -> None:
    recorder = Recorder()
    store.projections.subscribe(recorder)
    await count(store, 2)
    async with store.projection_daemon(NOTHING) as daemon:
        assert daemon.running == []
        await daemon.start_projection(Other)
        await reaches(store, "Other:All", 2)
        await daemon.start_projection(Recorder)
        await count(store)
        await reaches(store, "Recorder:All", 3)
        assert recorder.seen == [3]
        assert "Count:All" not in await progress(store)


async def test_finishes_what_it_does(store: DocumentStore) -> None:
    recorder = Recorder()
    store.projections.subscribe(recorder)
    async with store.projection_daemon(QUICK) as daemon:
        recorder.go_on.clear()
        await count(store)
        await asyncio.wait_for(recorder.entered.wait(), SOON.total_seconds())
        stopping = asyncio.create_task(daemon.stop_projection(Recorder))
        await asyncio.sleep(0.1)
        assert not stopping.done()
        recorder.go_on.set()
        await asyncio.wait_for(stopping, SOON.total_seconds())
        assert recorder.seen == [1]
        assert (await progress(store))["Recorder:All"] == 1


async def test_need_not_wait_for_the_next_attempt(store: DocumentStore, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Trouble, "after", 0)
    async with store.projection_daemon(replace(QUICK, park_failures=False)) as daemon:
        await count(store)

        async def has_failed_twice() -> bool:
            return "Count" in daemon.failures

        await until(has_failed_twice)
        await asyncio.sleep(1.2)  # The next one comes two seconds after the second.
        monkeypatch.setattr(Trouble, "after", 1_000_000)
        async with asyncio.timeout(1):
            await daemon.stop_projection(Count)
            assert not daemon.failures
            await daemon.start_projection(Count)
            await reaches(store, "Count:All", 1)


@pytest.mark.baseline(
    f"{BY_TENANT}.per_tenant_agent_start_routes_high_water"
    ".starting_each_per_tenant_agent_individually_advances_its_projection",
)
async def test_for_one_tenant_after_the_other(shared: DocumentStore) -> None:
    for tenant in TENANTS:
        await count(shared, 2, tenant=tenant)
    async with shared.projection_daemon(NOTHING) as daemon:
        await daemon.start_projection(Count, tenant="alpha")
        await reaches(shared, "Count:All:alpha", 2)
        assert daemon.running == ["Count:All:alpha"]
        assert await progress(shared) == {"Count:All:alpha": 2}
        await daemon.start_projection(Count, tenant="beta")
        await reaches(shared, "Count:All:beta", 2)
        await daemon.stop_projection(Count, tenant="alpha")
        for tenant in TENANTS:
            await count(shared, tenant=tenant)
        await reaches(shared, "Count:All:beta", 3)
        assert await progress(shared) == {"Count:All:alpha": 2, "Count:All:beta": 3}


@pytest.mark.baseline(
    f"{BY_TENANT}.per_tenant_subscription_starting_position"
    ".a_tenant_agent_started_by_its_shard_name_seeds_from_that_tenants_height",
)
async def test_starts_from_the_present_of_a_tenant(shared: DocumentStore) -> None:
    recorder = Recorder()
    shared.projections.subscribe(recorder)
    for tenant, times in zip(TENANTS, (3, 5), strict=True):
        await count(shared, times, tenant=tenant)
    async with shared.projection_daemon(NOTHING) as daemon:
        await daemon.start_projection(Recorder, tenant="beta")
        await reaches(shared, "Recorder:All:beta", 5)
        assert daemon.states["Recorder:All:beta"][0] is ShardState.RUNNING
        assert await progress(shared) == {"Recorder:All:beta": 5}
        assert recorder.seen == []


async def test_a_choice_holds_for_tenants_that_come_later(shared: DocumentStore) -> None:
    async with shared.projection_daemon(QUICK) as daemon:
        await daemon.stop_projection(Count)
        await daemon.start_projection(Count, tenant="alpha")
        await shared.storage.add_tenants(["gamma"])
        for tenant in (*TENANTS, "gamma"):
            await count(shared, tenant=tenant)
            await reaches(shared, f"Other:All:{tenant}", 1)
        await reaches(shared, "Count:All:alpha", 1)
        counts = {name for name, reached in (await progress(shared)).items() if name.startswith("Count") and reached}
        assert counts == {"Count:All:alpha"}
        # What is chosen for all replaces what was chosen for one.
        await daemon.stop_projection(Count)
        await count(shared, tenant="alpha")
        await reaches(shared, "Other:All:alpha", 2)
        assert (await progress(shared))["Count:All:alpha"] == 1


async def test_another_process_takes_over(store: DocumentStore, conninfo: str) -> None:
    options = replace(QUICK, mode=DaemonMode.HOT_COLD)
    async with new_store(conninfo, schema=store.options.schema) as second:  # noqa: SIM117
        async with store.projection_daemon(options) as one, second.projection_daemon(options) as two:
            assert (sorted(one.running), two.running) == (["Count", "Other"], [])
            await one.stop_projection(Count)

            async def moved() -> bool:
                return two.running == ["Count"]

            await until(moved)
            assert one.running == ["Other"]
            await one.start_projection(Count)
            assert one.running == ["Other"]
            await count(store)
            await store.wait_for_non_stale_projection_data(SOON)


async def test_refuses_what_makes_no_sense(store: DocumentStore, shared: DocumentStore) -> None:
    async def fails(call: Awaitable[Any], message: str, kind: type[Exception] = ConfigurationError) -> None:
        with pytest.raises(kind, match=message):
            await call

    daemon = store.projection_daemon(QUICK)
    await fails(daemon.start_projection(Count), "start the daemon")
    await fails(daemon.stop_projection(Count), "does not run")
    async with daemon:
        await fails(daemon.stop_projection("Nobody"), "no async projection")
        await fails(daemon.stop_projection(Count, tenant="alpha"), "partition_events_by_tenant")
        assert sorted(daemon.running) == ["Count", "Other"]
    async with shared.projection_daemon(QUICK) as other:
        await fails(other.start_projection(Count, tenant="nobody"), "nobody", UnknownTenantError)
