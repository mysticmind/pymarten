"""A primary server with a standby that lags behind it. From ``MultiHostTests``."""

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import AsyncConnection
from pydantic import BaseModel
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.network import Network

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    SnapshotLifecycle,
    StoreOptions,
    TargetServer,
    applies,
)

HOSTS = "MultiHostTests.MultiHostTests"
LAGGING = "MultiHostTests.Bug_5888_daemon_reads_events_from_primary"
IMAGE = "postgres:18-alpine"
SOON = timedelta(seconds=20)


class Tick(BaseModel):
    pass


class Ticks(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def tick(self, _: Tick) -> None:
        self.count += 1


class Servers:
    def __init__(self, primary: PostgresContainer, standby: PostgresContainer) -> None:
        self.primary, self.standby = (
            f"host={each.get_container_host_ip()} port={each.get_exposed_port(5432)}"
            f" user={each.username} password={each.password} dbname={each.dbname}"
            for each in (primary, standby)
        )
        first, second = (psycopg.conninfo.conninfo_to_dict(each) for each in (self.primary, self.standby))
        # The standby comes first, so that whoever does not ask for the primary server gets the wrong one.
        self.both = psycopg.conninfo.make_conninfo(
            self.primary, host=f"{second['host']},{first['host']}", port=f"{second['port']},{first['port']}"
        )

    @asynccontextmanager
    async def lagging(self) -> AsyncIterator[None]:
        """Let the standby catch up, and then stay where it is."""
        async with (
            await AsyncConnection.connect(self.primary, autocommit=True) as primary,
            await AsyncConnection.connect(self.standby, autocommit=True) as standby,
        ):

            async def reached(query: str, value: str) -> None:
                async with asyncio.timeout(SOON.total_seconds()):
                    while (await (await standby.execute(query.encode(), (value,))).fetchone()) != (True,):
                        await standby.execute("select pg_sleep(0.02)")

            [position] = await (await primary.execute("select pg_current_wal_lsn()::text")).fetchone() or ("",)
            await reached("select pg_last_wal_replay_lsn() >= %s::pg_lsn", position)
            try:
                await standby.execute("select pg_wal_replay_pause()")
                await reached("select pg_get_wal_replay_pause_state() = %s", "paused")
                yield
            finally:
                await standby.execute("select pg_wal_replay_resume()")


@pytest.fixture(scope="module")
def servers() -> Iterator[Servers]:
    copy = "pg_basebackup -h primary -U test -D $PGDATA -R -X stream -c fast && chmod 700 $PGDATA && exec postgres"
    with Network() as network:
        primary = PostgresContainer(IMAGE, driver=None).with_network(network).with_network_aliases("primary")
        with primary:
            allow = "echo 'host replication all all scram-sha-256' >> $PGDATA/pg_hba.conf && kill -HUP 1"
            assert primary.exec(["sh", "-c", allow]).exit_code == 0
            standby = PostgresContainer(IMAGE, driver=None).with_network(network).with_env("PGPASSWORD", "test")
            standby = standby.with_kwargs(user="postgres", entrypoint=["sh", "-c", copy])
            with standby:
                yield Servers(primary, standby)


def options(**changes: object) -> StoreOptions:
    return StoreOptions(
        schema=f"hosts_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        **{"read_from": TargetServer.PREFER_STANDBY, **changes},  # type: ignore[arg-type]
    )


@pytest.mark.baseline(f"{HOSTS}.QueryHitsReplicaWhenConfigured", f"{HOSTS}.QueryHitsPrimaryWhenConfigured")
@pytest.mark.parametrize(
    ("target", "is_standby"),
    [(TargetServer.STANDBY, True), (TargetServer.PREFER_STANDBY, True), (TargetServer.PRIMARY, False)],
)
async def test_which_server_a_session_uses(servers: Servers, target: TargetServer, *, is_standby: bool) -> None:
    async with DocumentStore(servers.both, options(read_from=target)) as store:
        async with store.query_session() as reading:
            assert await reading.query_rows(bool, t"select pg_is_in_recovery()") == [is_standby]
        async with store.lightweight_session() as writing:
            assert await writing.query_rows(bool, t"select pg_is_in_recovery()") == [False]


async def append(store: DocumentStore, stream: UUID, count: int) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream, *(Tick() for _ in range(count)))
        await session.save_changes()


@pytest.mark.baseline(
    f"{LAGGING}.async_projection_sees_every_event_while_the_standby_lags",
    f"{LAGGING}.event_loader_reads_from_the_primary_while_the_standby_lags",
)
async def test_only_sessions_that_read_may_be_behind(servers: Servers) -> None:
    quick = DaemonOptions(slow_polling=timedelta(milliseconds=50))
    async with DocumentStore(servers.both, options()) as store:
        store.projections.snapshot(Ticks, SnapshotLifecycle.ASYNC)
        stream = uuid4()
        await append(store, stream, 1)
        await store.projection_daemon().catch_up()
        async with servers.lagging():
            await append(store, stream, 9)
            async with store.projection_daemon(quick):
                await store.wait_for_non_stale_projection_data(SOON)
            async with store.lightweight_session() as writing:
                assert await writing.load(Ticks, stream) == Ticks(id=stream, count=10)
                assert (await writing.events.fetch_for_writing(Ticks, stream)).current_version == 10
            async with store.query_session() as reading:
                assert await reading.load(Ticks, stream) == Ticks(id=stream, count=1)
                assert len(await reading.events.fetch_stream(stream)) == 1
            await store.projection_daemon().rebuild(Ticks)
            async with store.lightweight_session() as writing:
                assert await writing.load(Ticks, stream) == Ticks(id=stream, count=10)
        async with servers.lagging(), store.query_session() as reading:
            assert await reading.load(Ticks, stream) == Ticks(id=stream, count=10)
