"""Starting and stopping daemons, and taking over from others.

Ports ``ProjectionCoordinatorCompliance``. Python has no container of services, so an application holds the
daemon itself.
"""

import asyncio
import time
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from typing import ClassVar
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonMode,
    DaemonOptions,
    DocumentStore,
    MultiDatabaseStore,
    SnapshotLifecycle,
    StaticDatabases,
    StoreOptions,
    applies,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "ProjectionCoordinator"
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=20), slow_polling=timedelta(milliseconds=50))
HOT_COLD = DaemonOptions(mode=DaemonMode.HOT_COLD, fast_polling=QUICK.fast_polling, slow_polling=QUICK.slow_polling)
SOON = timedelta(seconds=30)
OPTIONS = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)


class WingOpened(BaseModel):
    name: str


class WingRoster(BaseModel):
    id: UUID
    name: str = ""

    @applies
    def open(self, event: WingOpened) -> None:
        self.name = event.name


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(OPTIONS)


@pytest.fixture
async def wings(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(conninfo, OPTIONS) as store:
        store.projections.snapshot(WingRoster, SnapshotLifecycle.ASYNC)
        yield store


async def open_wing(store: DocumentStore, name: str, tenant: str | None = None) -> UUID:
    async with store.lightweight_session(tenant=tenant) as session:
        stream = session.events.start_stream(None, WingOpened(name=name), aggregate=WingRoster)
        await session.save_changes()
        assert isinstance(stream, UUID)
        return stream


async def check(store: DocumentStore, wing: UUID, name: str, tenant: str | None = None) -> None:
    await store.wait_for_non_stale_projection_data(SOON)
    async with store.query_session(tenant=tenant) as session:
        assert await session.load(WingRoster, wing) == WingRoster(id=wing, name=name)


@ports(SUITE, "pause_then_resume_leaves_the_daemon_projecting", "stopping_the_coordinator_twice_is_quiet_and_safe")
async def test_a_daemon_can_start_again(wings: DocumentStore) -> None:
    daemon = wings.projection_daemon(QUICK)
    await daemon.start()
    before = await open_wing(wings, "Before Pause")
    await check(wings, before, "Before Pause")
    await daemon.stop()
    await daemon.stop()
    await daemon.start()
    await check(wings, await open_wing(wings, "After Resume"), "After Resume")
    await check(wings, before, "Before Pause")
    await daemon.stop()


@ports(SUITE, "overlapping_stops_and_pauses_never_throw_and_a_resume_projects_again")
@pytest.mark.parametrize("several", [False, True], ids=["one", "several"])
async def test_overlapping_stops(wings: DocumentStore, conninfo: str, several: bool) -> None:
    async with MultiDatabaseStore(StaticDatabases({"one": (conninfo, ["museum"])}), OPTIONS) as databases:
        databases.projections.snapshot(WingRoster, SnapshotLifecycle.ASYNC)
        daemon = (databases if several else wings).projection_daemon(QUICK)
        tenant = "museum" if several else None
        for _ in range(20):
            await daemon.start()
            await asyncio.gather(*(daemon.stop() for _ in range(16)))
        started = time.monotonic()
        for _ in range(5):
            # A start waits for the stop that is under way, which does not have to give up.
            await daemon.start()
            stops = [asyncio.create_task(daemon.stop()) for _ in range(3)]
            await asyncio.sleep(0)
            await daemon.start()
            await asyncio.gather(*stops)
            await daemon.stop()
        assert time.monotonic() - started < QUICK.drain_timeout.total_seconds()
        await daemon.start()
        store = await databases.for_tenant("museum") if several else wings
        await check(store, await open_wing(store, "After The Race", tenant), "After The Race", tenant)
        await daemon.stop()


@ports(SUITE, "a_second_hot_cold_node_runs_nothing_until_the_first_one_goes_away")
async def test_taking_over(wings: DocumentStore, conninfo: str) -> None:
    async with DocumentStore(conninfo, OPTIONS) as second:
        second.projections.snapshot(WingRoster, SnapshotLifecycle.ASYNC)
        first_daemon, second_daemon = wings.projection_daemon(HOT_COLD), second.projection_daemon(HOT_COLD)
        async with first_daemon:
            await check(wings, await open_wing(wings, "Day Shift"), "Day Shift")
            assert first_daemon.running == ["WingRoster"]
            await second_daemon.start()
            await asyncio.sleep(0.5)
            assert second_daemon.running == []
        async with asyncio.timeout(SOON.total_seconds()):
            while not second_daemon.running:  # noqa: ASYNC110
                await asyncio.sleep(0.02)
        await check(second, await open_wing(second, "Night Shift"), "Night Shift")
        await second_daemon.stop()


class Inspected(BaseModel):
    pass


class Inspection(BaseModel):
    id: UUID
    inspections: int = 0

    is_out: ClassVar[bool] = True

    @applies
    def inspect(self, _: Inspected) -> None:
        if self.is_out:
            raise RuntimeError("the inspector is out")
        self.inspections += 1


@ports(SUITE, "a_paused_shard_is_restarted_by_the_coordinator")
async def test_a_failed_projection_goes_on(wings: DocumentStore, monkeypatch: pytest.MonkeyPatch) -> None:
    wings.projections.snapshot(Inspection, SnapshotLifecycle.ASYNC)
    async with wings.projection_daemon(replace(QUICK, park_failures=False)) as daemon:
        async with wings.lightweight_session() as session:
            session.events.append(stream := uuid4(), Inspected())
            await session.save_changes()
        async with asyncio.timeout(SOON.total_seconds()):
            while "Inspection" not in daemon.failures:  # noqa: ASYNC110
                await asyncio.sleep(0.02)
        monkeypatch.setattr(Inspection, "is_out", False)
        await wings.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}
    async with wings.query_session() as session:
        assert await session.load(Inspection, stream) == Inspection(id=stream, inspections=1)


@ports(SUITE, "an_ancillary_stores_coordinator_runs_its_own_stores_projections")
async def test_daemons_of_two_stores(wings: DocumentStore, conninfo: str) -> None:
    async with DocumentStore(conninfo, replace(OPTIONS, schema="annex")) as annex:
        annex.projections.snapshot(WingRoster, SnapshotLifecycle.ASYNC)
        async with wings.projection_daemon(QUICK), annex.projection_daemon(QUICK):
            wing = await open_wing(annex, "Annex")
            await check(annex, wing, "Annex")
            async with wings.query_session() as session:
                assert await session.load(WingRoster, wing) is None
            await check(wings, await open_wing(wings, "Main"), "Main")
