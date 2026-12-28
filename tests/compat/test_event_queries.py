"""Both sides find the same events and streams."""

from decimal import Decimal
from typing import Any
from uuid import uuid4

import psycopg
import pytest

from pymarten import DocumentStore, Event, StoreOptions, StreamAlreadyExistsError, StreamState
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_inline_projections import OrderPlaced, OrderShipped
from tests.compat.test_views import OrderCancelled
from tests.database import MartenDatabases
from tests.loose import fields

PLACED = OrderPlaced(customer_id=uuid4(), total=Decimal(1))
e, s = fields(Event), fields(StreamState)


async def fill(store: DocumentStore, options: StoreOptions, tenant: str | None) -> StreamId:
    """Three streams, one of them archived, and the traces of a save that failed. Tenants get one stream more."""
    first, second, archived = (new_stream_id(options) for _ in range(3))
    async with store.lightweight_session(tenant=tenant) as session:
        for carrier in "abcd":
            session.events.append(first, OrderShipped(carrier=carrier))
        session.events.append(second, PLACED, OrderShipped(carrier="b"))
        session.events.append(archived, PLACED, OrderShipped(carrier="z"), OrderShipped(carrier="y"))
        await session.save_changes()
        session.events.archive_stream(archived)
        await session.save_changes()
        session.events.append(second, OrderShipped(carrier="lost"))
        session.events.start_stream(first, OrderShipped(carrier="never"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()
    if tenant:
        async with store.lightweight_session(tenant="other") as session:
            session.events.append(first, PLACED)
            await session.save_changes()
    return first


async def test_the_same_answers(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, options: StoreOptions, tenant: str | None
) -> None:
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        stream = await fill(store, options, tenant)
    with psycopg.connect(conninfo) as connection:
        connection.execute("update mt_events set is_skipped = true where seq_id = 2")
        [[tombstone]] = connection.execute("select seq_id from mt_events where type = 'tombstone'")

    async with DocumentStore(conninfo, options) as store:
        store.events.register(OrderPlaced, OrderShipped, OrderCancelled)
        async with store.query_session(tenant=tenant) as session:
            query = session.events.query_all_raw_events()
            events = {
                "all": query,
                "archived": query.only_archived(),
                "maybe archived": query.include_archived(),
                "stream": query.where(e.stream_id == stream),
                "types": query.of_types(OrderPlaced, OrderCancelled),
                "version": query.where(e.version > 1, e.version <= 3),
                "type name": query.where(e.type_name == "order_shipped"),
            }
            if tenant:
                events |= {"all tenants": query.for_all_tenants(), "other tenant": query.for_tenants("other")}
            ours: dict[str, Any] = {name: [x.sequence for x in await q.to_list()] for name, q in events.items()}
            carrier = fields(OrderShipped).carrier
            data = session.events.query_raw_event_data_only(OrderShipped).where(carrier != "b")
            ours["data"] = await data.order_by(carrier).select(carrier).to_list()
            states = session.events.query_stream_states().where(s.version >= 2).order_by(s.version.desc())
            ours["states"] = [[state.version, state.is_archived] for state in await states.to_list()]

    assert ours["states"] == [[4, False], [3, True], [2, False]]
    theirs = dotnet_marten("query", conninfo, options, tenant=tenant, stream=stream)
    # .NET also returns what a failed save leaves behind, although nothing happened then.
    for name in ("all", "maybe archived", *(["all tenants"] if tenant else [])):
        theirs[name].remove(tombstone)
    assert theirs == ours
