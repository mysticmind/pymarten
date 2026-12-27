"""Both sides leave the same behind when they store many events at once."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg.rows import dict_row
from pydantic import BaseModel

from pymarten import DocumentStore, Event, NewStream, StoreOptions, StreamState
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_event_exchange import OrderShipped
from tests.database import MartenDatabases

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class Order(BaseModel):
    pass


def rows(conninfo: str, *, imported: bool) -> list[list[dict[str, Any]]]:
    """All that was written, except what differs each time."""
    generated = {"id", "timestamp"} if not imported else {"id"}
    with psycopg.connect(conninfo, row_factory=dict_row) as connection:
        streams = connection.execute("select * from mt_streams order by id").fetchall()
        events = connection.execute("select * from mt_events order by seq_id").fetchall()
        progress = connection.execute("select name, last_seq_id from mt_event_progression").fetchall()
        sequence = connection.execute("select last_value, is_called from mt_events_sequence").fetchall()
    times = set() if imported else {"created", "timestamp"}
    return [
        [{key: value for key, value in row.items() if key not in times} for row in streams],
        # Only .NET has a use for the names of its classes.
        [{key: value for key, value in row.items() if key not in {*generated, "mt_dotnet_type"}} for row in events],
        progress,
        sequence,
    ]


@pytest.mark.parametrize("how", ["new", "number", "keep"])
async def test_both_sides_store_the_same(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, options: StoreOptions, tenant: str | None, how: str
) -> None:
    ours, theirs = marten_databases.new(options), marten_databases.new(options)
    ids: list[StreamId] = [new_stream_id(options), new_stream_id(options)]
    dotnet_marten("bulk_events", theirs, options, tenant=tenant, stream=ids[0], taken=ids[1], start=how)

    async with DocumentStore(ours, options) as store:
        store.events.register(OrderShipped)
        if how == "new":
            data = [OrderShipped(carrier="one"), OrderShipped(carrier="two")]
            await store.bulk_insert_streams(
                [NewStream(id=ids[0], events=data, aggregate=Order), NewStream(id=ids[1], events=data)], tenant=tenant
            )
        else:
            states = [
                StreamState(
                    id=stream_id,
                    version=2,
                    aggregate_type=None if number else "order",
                    is_archived=bool(number),
                    compacted_version=number,
                    created=EPOCH,
                    last_timestamp=EPOCH + timedelta(days=1),
                    tenant_id="another",
                )
                for number, stream_id in enumerate(ids)
            ]
            shipped = Event(
                id=uuid4(),
                sequence=0,
                version=0,
                stream_id=ids[0],
                type_name="order_shipped",
                data=OrderShipped(carrier="one"),
                timestamp=EPOCH,
                tenant_id="another",
            )
            events = [
                replace(
                    shipped,
                    id=uuid4(),
                    sequence=10 * (number + 1),
                    version=number // 2 + 1,
                    stream_id=ids[number % 2],
                    data=OrderShipped(carrier="one" if number < 2 else "two"),
                    timestamp=EPOCH + timedelta(hours=number),
                    is_archived=number % 2 == 1,
                )
                for number in range(4)
            ]
            await store.import_events(states, events, tenant=tenant, keep_sequences=how == "keep")
        ours_rows, their_rows = (rows(each, imported=how != "new") for each in (ours, theirs))
        assert ours_rows[1]
        assert ours_rows[:2] == their_rows[:2]
        if how == "keep":
            assert ours_rows[2:] == their_rows[2:]
        else:
            # .NET moves the mark of the daemon here too, even past events that somebody else is still saving. It also
            # draws more numbers than it needs.
            assert ours_rows[2:] == [[], [{"last_value": 4, "is_called": True}]]

    # .NET goes on in what Python wrote.
    dotnet_marten("append", ours, options, tenant=tenant, stream=ids[0], events=[("order_shipped", {"Carrier": "x"})])
    assert rows(ours, imported=False)[1][-1]["version"] == 3
