"""The .NET async daemon projects events from PyMarten, and saves that failed do not hold it up.

The bridge tells the daemon never to skip a gap in the event sequence. By default it waits for a few seconds first.
"""

import asyncio
from decimal import Decimal

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import DocumentStore, StoreOptions, StreamAlreadyExistsError
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetError, DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.database import MartenDatabases


class OrderShipped(BaseModel):
    carrier: str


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
