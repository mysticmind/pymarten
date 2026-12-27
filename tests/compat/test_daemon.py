"""The async daemons of .NET and PyMarten do the same work, and saves that failed do not hold them up.

The bridge tells the daemon never to skip a gap in the event sequence. By default it waits for a few seconds first.
"""

import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from uuid import UUID

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TenancyStyle,
    applies,
)
from pymarten.errors import StreamId
from pymarten.events.daemon import lock_id_for
from tests.compat.bridge import DotnetError, DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_inline_projections import (
    Carrier,
    CarrierProjection,
    OrderPlaced,
    OrderShipped,
    Shipment,
    ShipmentProjection,
    placed,
)
from tests.database import MartenDatabases


@pytest.fixture
def conninfo(marten_databases: MartenDatabases, options: StoreOptions) -> str:
    return marten_databases.new(options)


def one(conninfo: str, query: str) -> object:
    with psycopg.connect(conninfo) as connection:
        row = connection.execute(query.encode()).fetchone()
    return row[0] if row else None


async def test_the_daemon_moves_past_failed_python_saves(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    async with DocumentStore(conninfo, options) as store:
        for carrier in ("DHL", "FedEx"):  # The second round resumes from where the daemon stopped.
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.append(stream_id, OrderShipped(carrier="lost"))
                await session.save_changes()

                session.events.append(new_stream_id(options), OrderShipped(carrier="lost"))
                session.events.start_stream(stream_id, OrderShipped(carrier="lost"))
                with pytest.raises(StreamAlreadyExistsError):
                    await session.save_changes()
                session.eject_all_pending_changes()

                session.events.append(stream_id, OrderShipped(carrier=carrier))
                await session.save_changes()

            # In a thread, because the tombstones are written while this waits.
            result = await asyncio.to_thread(
                dotnet_marten, "project", conninfo, options, tenant=tenant, stream=stream_id, timeoutSeconds=20
            )

            assert result["aggregate"] == {"Total": Decimal(0), "Carrier": carrier}
            high_water = one(conninfo, "select last_seq_id from mt_event_progression where name = 'HighWaterMark'")
            assert high_water == one(conninfo, "select last_value from mt_events_sequence")
    assert one(conninfo, "select count(*) from mt_events where type = 'tombstone'") == 2


async def test_an_unfilled_gap_would_stop_the_daemon(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    """Shows that the test above can fail."""
    async with DocumentStore(conninfo, options) as store, store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, OrderShipped(carrier="DHL"))
        await session.save_changes()
        one(conninfo, "select nextval('mt_events_sequence')")
        session.events.append(stream_id, OrderShipped(carrier="FedEx"))
        await session.save_changes()

    with pytest.raises(DotnetError, match="Timeout"):
        dotnet_marten("project", conninfo, options, tenant=tenant, stream=stream_id, timeoutSeconds=3)


class Totals(BaseModel):
    total: Decimal = Decimal(0)
    carrier: str | None = None


class _Order(BaseModel):
    summary: Totals = Totals()

    @applies
    def on_placed(self, event: OrderPlaced) -> None:
        self.summary.total += event.total

    @applies
    def on_shipped(self, event: OrderShipped) -> None:
        self.summary.carrier = event.carrier


class Order(_Order):
    id: UUID


class KeyedOrder(_Order):
    id: str


async def test_both_daemons_do_the_same(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    stream_id: StreamId,
) -> None:
    """The same events in four databases: one for each daemon, and two in which they take turns."""
    options = replace(options, auto_create=AutoCreate.CREATE_ONLY)
    model = Order if options.stream_identity is StreamIdentity.GUID else KeyedOrder
    other_stream = new_stream_id(options)
    # PyMarten does not write .NET type names, and a daemon only needs its fence if it finds a gap.
    contents = {
        f"mt_doc_{model.__name__.lower()}": "to_jsonb(d) - 'mt_last_modified' - 'mt_dotnet_type'",
        "mt_doc_carrier": "to_jsonb(d) - 'mt_last_modified' - 'mt_dotnet_type'",
        "mt_doc_shipment": "data - 'Id'",
        "(select * from mt_event_progression where name <> 'HighWaterAllocationFence')": "name || last_seq_id",
    }

    async def run(turns: str) -> dict[str, object]:
        conninfo = marten_databases.new(options)
        async with DocumentStore(conninfo, options) as store:
            store.projections.snapshot(model, SnapshotLifecycle.ASYNC)
            store.projections.add(CarrierProjection(), ProjectionLifecycle.ASYNC)
            store.projections.add(ShipmentProjection(), ProjectionLifecycle.ASYNC)
            for turn in turns:
                async with store.lightweight_session(tenant=tenant) as session:
                    session.events.append(stream_id, placed("1.50"), OrderShipped(carrier="DHL"), placed("2"))
                    session.events.append(other_stream, OrderShipped(carrier="UPS"), OrderShipped(carrier="DHL"))
                    await session.save_changes()
                if turn == "P":
                    await store.projection_daemon().catch_up()
                else:
                    await asyncio.to_thread(
                        dotnet_marten, "project", conninfo, options, tenant=tenant, stream=stream_id, timeoutSeconds=20
                    )
        return {
            table: one(conninfo, f"select jsonb_agg({row} order by {row}) from {table} d")  # noqa: S608
            for table, row in contents.items()
        }

    dotnet = await run("NNN")
    assert dotnet["mt_doc_carrier"]
    for turns in ("PPP", "PNP", "NPN"):
        assert await run(turns) == dotnet


async def test_both_daemons_at_the_same_time(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, stream_id: StreamId, options: StoreOptions
) -> None:
    """Neither takes locks here, as if both were set up as the only daemon."""
    if options.stream_identity is StreamIdentity.STRING or options.tenancy is TenancyStyle.CONJOINED:
        pytest.skip("one configuration is enough")
    options = replace(options, auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(Order, SnapshotLifecycle.ASYNC)
        store.projections.add(CarrierProjection(), ProjectionLifecycle.ASYNC)
        store.projections.add(ShipmentProjection(), ProjectionLifecycle.ASYNC)

        async def write(until: float) -> int:
            saves = 0
            while asyncio.get_running_loop().time() < until:
                async with store.lightweight_session() as session:
                    session.events.append(stream_id, placed("1"), OrderShipped(carrier="DHL"))
                    await session.save_changes()
                saves += 1
                await asyncio.sleep(0.01)
            return saves

        async def dotnet() -> None:
            await asyncio.to_thread(
                dotnet_marten, "project", conninfo, options, stream=stream_id, timeoutSeconds=30, runSeconds=6
            )

        async def python() -> None:
            await asyncio.sleep(3)  # Lets .NET get to work first, so that we take over while it is at it.
            await daemon.start()

        daemon = store.projection_daemon()
        try:
            saves, *_ = await asyncio.gather(write(asyncio.get_running_loop().time() + 6), dotnet(), python())
            await store.wait_for_non_stale_projection_data(timedelta(seconds=30))
        finally:
            await daemon.stop()
        async with store.query_session() as session:
            order = await session.load(Order, stream_id)
            carrier = await session.load(Carrier, "DHL")
            assert await session.query(Shipment).count() == saves
        assert order is not None
        assert order.summary == Totals(total=Decimal(saves), carrier="DHL")
        assert carrier is not None
        assert carrier.shipments == saves
    # Only .NET writes its type names, so both of them did some of the work.
    assert one(conninfo, "select count(distinct mt_dotnet_type is null) from mt_doc_shipment") == 2


@pytest.mark.parametrize("name", ["Order", "Carrier", "ShipmentProjection", "\u00e9\U0001f600"])
def test_both_use_the_same_locks(dotnet_marten: DotnetMarten, name: str) -> None:
    nowhere = "host=nowhere port=1 dbname=none user=none password=none"
    for schema in ("public", "sales"):
        answer = dotnet_marten("lock_id", nowhere, StoreOptions(), schema=schema, taken=name)
        assert answer == {"id": lock_id_for(schema, f"{name}:All", 4444)}
