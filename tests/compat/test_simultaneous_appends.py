"""PyMarten and .NET Marten append to the same streams at the same moment."""

import asyncio
from itertools import pairwise

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import ConcurrencyError, DocumentStore, StoreOptions
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.database import MartenDatabases

WORKERS = 5
SAVES_PER_WORKER = 20
START_LOCK = 42


class OrderShipped(BaseModel):
    carrier: str


@pytest.fixture
def conninfo(marten_databases: MartenDatabases, options: StoreOptions) -> str:
    return marten_databases.new(options)


async def append_many(store: DocumentStore, tenant: str | None, streams: tuple[StreamId, StreamId]) -> int:
    """The same work as the bridge's ``append_many``."""

    async def work(worker: int) -> int:
        saved = 0
        for i in range(SAVES_PER_WORKER):
            async with store.lightweight_session(tenant=tenant) as session:
                for stream in streams if (worker + i) % 2 == 0 else reversed(streams):
                    session.events.append(stream, OrderShipped(carrier="python"))
                try:
                    await session.save_changes()
                    saved += 1
                except ConcurrencyError:
                    pass  # Another save created the stream at the same moment.
        return saved

    return sum(await asyncio.gather(*(work(worker) for worker in range(WORKERS))))


@pytest.mark.parametrize("existing", [True, False], ids=["existing-streams", "new-streams"])
async def test_no_event_is_lost_or_duplicated(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, *, existing: bool
) -> None:
    streams = (new_stream_id(options), new_stream_id(options))
    async with (
        DocumentStore(conninfo, options) as store,
        await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as control,
        asyncio.timeout(60),
    ):
        if existing:
            async with store.lightweight_session(tenant=tenant) as session:
                for stream in streams:
                    session.events.append(stream, OrderShipped(carrier="python"))
                await session.save_changes()

        await control.execute("select pg_advisory_lock(%s)", (START_LOCK,))
        dotnet = asyncio.create_task(
            asyncio.to_thread(
                dotnet_marten,
                "append_many",
                conninfo,
                options,
                tenant=tenant,
                stream=streams[0],
                taken=streams[1],
                events=[("order_shipped", {"Carrier": "dotnet"})],
                workers=WORKERS,
                savesPerWorker=SAVES_PER_WORKER,
                startLock=START_LOCK,
            )
        )
        waiting = "select count(*) from pg_locks where locktype = 'advisory' and not granted and objid = %s"
        while (await (await control.execute(waiting, (START_LOCK,))).fetchone()) == (0,):
            assert not dotnet.done(), dotnet.exception()
            await asyncio.sleep(0.01)
        await control.execute("select pg_advisory_unlock(%s)", (START_LOCK,))

        python_saved = await append_many(store, tenant, streams)
        dotnet_saved = (await dotnet)["saved"]

        if existing:  # Nothing can conflict, so nothing may be refused.
            assert (python_saved, dotnet_saved) == (WORKERS * SAVES_PER_WORKER,) * 2
        async with store.query_session(tenant=tenant) as session:
            for stream in streams:
                events = await session.events.fetch_stream(stream)
                carriers = [event.data.carrier for event in events]
                assert [event.version for event in events] == list(range(1, len(events) + 1))
                assert carriers.count("python") == python_saved + existing
                assert carriers.count("dotnet") == dotnet_saved
                # They really did run at the same time.
                assert sum(a != b for a, b in pairwise(carriers)) > 2
