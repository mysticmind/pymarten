"""Several daemons for one database, in the scenarios of ``DaemonTests.ManualOnly``."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonMode,
    DocumentStore,
    ProjectionDaemon,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    applies,
)
from tests.database import MartenDatabases
from tests.integration.test_daemon_behaviour import QUICK, SOON

MANUAL = "DaemonTests.ManualOnly"
ELECTION = f"{MANUAL}.HotCold_leadership_election"
VERSIONS = f"{MANUAL}.blue_green_projection_deployments"
GAPS = f"{MANUAL}.high_water_advances_past_dead_gaps_with_slow_transactions"
SHARED = replace(QUICK, mode=DaemonMode.HOT_COLD)


class A(BaseModel):
    pass


class B(BaseModel):
    pass


class Letters(BaseModel):
    id: UUID
    a: int = 0
    b: int = 0
    version: int = 0

    @applies
    def on_a(self, _: A) -> None:
        self.a += 1

    @applies
    def on_b(self, _: B) -> None:
        self.b += 1


class Counts(BaseModel):
    id: UUID
    a: int = 0
    b: int = 0
    version: int = 0


class Blue(SingleStreamProjection[Counts]):
    name = "Baseline"
    step = 1

    @applies
    def on_a(self, _: A, counts: Counts) -> None:
        counts.a += self.step

    @applies
    def on_b(self, _: B, counts: Counts) -> None:
        counts.b += self.step


class Green(Blue):
    version = 2
    step = 2


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


def options() -> StoreOptions:
    return StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)


async def append(store: DocumentStore, *events: BaseModel) -> UUID:
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()
    return stream


async def until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(SOON.total_seconds()):
        while not condition():  # noqa: ASYNC110
            await asyncio.sleep(0.01)


@pytest.fixture
async def daemons(conninfo: str) -> AsyncIterator[Callable[[], ProjectionDaemon]]:
    """Makes a daemon with a store of its own, like another process."""
    async with AsyncExitStack[Any]() as stack:
        stores = []
        for _ in range(5):
            store = DocumentStore(conninfo, options())
            store.projections.snapshot(Letters, SnapshotLifecycle.ASYNC)
            stores.append(await stack.enter_async_context(store))
        remaining = iter(stores)
        yield lambda: next(remaining).projection_daemon(SHARED)


@pytest.mark.baseline(
    f"{ELECTION}.one_additional_node_will_take_over_leadership_mechanics",
    f"{ELECTION}.spin_up_several_daemons_and_fail_over",
)
@pytest.mark.parametrize("others", [1, 4])
async def test_another_daemon_takes_over(daemons: Callable[[], ProjectionDaemon], others: int) -> None:
    first, *rest = (daemons() for _ in range(others + 1))
    await first.start()
    try:
        await until(lambda: first.running == ["Letters"])
        for daemon in rest:
            await daemon.start()
        await asyncio.sleep(0.5)
        assert first.running == ["Letters"]
        assert [daemon.running for daemon in rest] == [[]] * others
        await first.stop()
        await until(lambda: any(daemon.running for daemon in rest))
        await asyncio.sleep(0.2)
        assert sorted(daemon.running for daemon in rest) == [*[[]] * (others - 1), ["Letters"]]
    finally:
        for daemon in (first, *rest):
            await daemon.stop()


@pytest.mark.parametrize(
    ("count", "before"),
    [
        pytest.param(
            1,
            True,
            marks=pytest.mark.baseline(f"{ELECTION}.detect_high_water_mark_when_running_after_events_are_posted"),
        ),
        pytest.param(1, False, marks=pytest.mark.baseline(f"{ELECTION}.end_to_end_with_events_already_published")),
        pytest.param(
            2, False, marks=pytest.mark.baseline(f"{ELECTION}.end_to_end_with_events_already_published_several_daemons")
        ),
    ],
)
async def test_what_daemons_build_together(conninfo: str, count: int, *, before: bool) -> None:
    async with DocumentStore(conninfo, options()) as store, AsyncExitStack[Any]() as stack:
        store.projections.snapshot(Letters, SnapshotLifecycle.ASYNC)
        streams = {}

        async def publish() -> None:
            for number in range(10):
                streams[await append(store, *[A()] * number, B())] = number

        if before:
            await publish()
        for _ in range(count):
            other = DocumentStore(conninfo, options())
            other.projections.snapshot(Letters, SnapshotLifecycle.ASYNC)
            await stack.enter_async_context(other)
            daemon = other.projection_daemon(SHARED)
            await stack.enter_async_context(daemon)
            assert daemon.is_started
        if not before:
            await publish()
        await store.wait_for_non_stale_projection_data(SOON)
        assert (await store.preview_high_water_advance()).mark == 55
        async with store.query_session() as session:
            found = await session.query(Letters).to_list()
        assert {each.id: (each.a, each.b) for each in found} == {key: (a, 1) for key, a in streams.items()}


@pytest.mark.baseline(
    f"{VERSIONS}.do_not_use_projection_version_as_part_of_shard_name_if_version_is_1",
    f"{VERSIONS}.using_projection_version_as_part_of_shard_names_of_async_projections",
    f"{VERSIONS}.shard_name_uses_non_1_as_suffix_in_shard_name_identifier",
)
@pytest.mark.baseline(f"{VERSIONS}.end_to_end", f"{VERSIONS}.test_through_host")
@pytest.mark.parametrize("mode", DaemonMode)
async def test_two_versions_at_once(conninfo: str, mode: DaemonMode) -> None:
    blue, green = DocumentStore(conninfo, options()), DocumentStore(conninfo, options())
    blue.projections.add(Blue(), ProjectionLifecycle.ASYNC)
    green.projections.add(Green(), ProjectionLifecycle.ASYNC)
    settings = replace(QUICK, mode=mode)
    async with blue, green, blue.projection_daemon(settings), green.projection_daemon(settings):
        stream = await append(blue, A(), A(), B())
        for store, step in ((blue, 1), (green, 2)):
            await store.wait_for_non_stale_projection_data(SOON)
            async with store.query_session() as session:
                assert await session.load(Counts, stream) == Counts(id=stream, a=2 * step, b=step, version=3)
        names = {each.name for each in await blue.projection_progress()}
        assert names == {"HighWaterMark", "Baseline:All", "Baseline:V2:All"}


@pytest.mark.baseline(f"{GAPS}.restarted_daemon_advances_past_a_dead_gap_with_slow_sessions_present")
async def test_a_gap_while_other_transactions_are_open(conninfo: str, daemons: Callable[[], ProjectionDaemon]) -> None:
    async with DocumentStore(conninfo, options()) as store, AsyncExitStack[Any]() as stack:
        store.projections.snapshot(Letters, SnapshotLifecycle.ASYNC)
        for key in (51080001, 51080002, 51080003):
            slow = await stack.enter_async_context(await psycopg.AsyncConnection.connect(conninfo))
            await slow.execute("select pg_advisory_xact_lock(%s)", (key,))
        await append(store, A(), A(), A())
        async with daemons():
            await store.wait_for_non_stale_projection_data(SOON)
        with psycopg.connect(conninfo) as connection:
            connection.execute("select nextval('mt_events_sequence')")
            connection.rollback()
        stream = await append(store, A(), B())
        async with daemons():
            await store.wait_for_non_stale_projection_data(SOON)
        assert (await store.preview_high_water_advance()).mark == 6
        async with store.query_session() as session:
            assert await session.load(Letters, stream) == Letters(id=stream, a=1, b=1, version=2)


@pytest.mark.baseline(f"{GAPS}.daemon_advances_when_its_own_advisory_lock_is_the_only_open_transaction")
async def test_events_that_were_deleted_before_the_first_run(
    conninfo: str, daemons: Callable[[], ProjectionDaemon]
) -> None:
    async with DocumentStore(conninfo, options()) as store:
        store.projections.snapshot(Letters, SnapshotLifecycle.ASYNC)
        await append(store, A(), A(), A())
        with psycopg.connect(conninfo) as connection:
            connection.execute("delete from mt_events")
            connection.execute("delete from mt_streams")
        await append(store, A(), B())
        async with daemons():
            await store.wait_for_non_stale_projection_data(SOON)
        assert (await store.preview_high_water_advance()).mark == 5
