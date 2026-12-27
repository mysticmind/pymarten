"""PyMarten and .NET Marten 10.7 share streams, in every configuration."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import DocumentStore, StoreOptions, StreamAlreadyExistsError, StreamIdentity
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetError, DotnetMarten


class Priority(IntEnum):
    NORMAL = 0
    EXPRESS = 1
    SAME_DAY = 2


class Address(BaseModel):
    city: str


class OrderPlaced(BaseModel):
    customer_id: UUID
    total: Decimal
    priority: Priority
    window: timedelta | None
    placed_at: datetime
    note: str | None
    ship_to: Address | None


class OrderShipped(BaseModel):
    carrier: str


CUSTOMER = UUID("810c5a72-0a76-4681-9b19-66d2dd80e314")

# The same event, as each side sees it.
PLACED = OrderPlaced(
    customer_id=CUSTOMER,
    total=Decimal("12345678901234567.89"),
    priority=Priority.SAME_DAY,
    window=timedelta(days=1, hours=2, milliseconds=5),
    placed_at=datetime(2026, 12, 27, 2, 50, 29, 547179, tzinfo=UTC),
    note="நன்றி, Été ☕",
    ship_to=Address(city="Chennai"),
)
PLACED_JSON: dict[str, Any] = {
    "CustomerId": str(CUSTOMER),
    "Total": Decimal("12345678901234567.89"),
    "Priority": 2,
    "Window": "1.02:00:00.0050000",
    "PlacedAt": "2026-12-27T02:50:29.547179+00:00",
    "Note": "நன்றி, Été ☕",
    "ShipTo": {"City": "Chennai"},
}


def test_dotnet_accepts_the_schema_the_tests_use(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None
) -> None:
    dotnet_marten("assert_schema", conninfo, options, tenant=tenant)


async def test_dotnet_reads_what_python_wrote(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    async with DocumentStore(conninfo, options) as store, store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream_id, PLACED, OrderShipped(carrier="DHL"))
        await session.save_changes()

    result = dotnet_marten("read", conninfo, options, tenant=tenant, stream=stream_id)

    tenant_id = tenant or "*DEFAULT*"
    assert result["events"] == [
        {"type": "order_placed", "version": 1, "tenant": tenant_id, "data": PLACED_JSON},
        {"type": "order_shipped", "version": 2, "tenant": tenant_id, "data": {"Carrier": "DHL"}},
    ]
    assert result["aggregate"] == {"Total": PLACED.total, "Carrier": "DHL"}


async def test_python_reads_what_dotnet_wrote(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    placed = PLACED_JSON | {"Total": 0.1}
    events: list[tuple[str, dict[str, Any]]] = [("order_placed", placed), ("order_shipped", {"Carrier": "FedEx"})]
    dotnet_marten("append", conninfo, options, tenant=tenant, stream=stream_id, events=events)

    async with DocumentStore(conninfo, options) as store:
        store.events.register(OrderPlaced, OrderShipped)
        async with store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream_id, OrderShipped(carrier="DHL"))
            await session.save_changes()
            stored = await session.events.fetch_stream(stream_id)

    assert [event.version for event in stored] == [1, 2, 3]
    assert [event.data for event in stored] == [
        PLACED.model_copy(update={"total": Decimal("0.1")}),
        OrderShipped(carrier="FedEx"),
        OrderShipped(carrier="DHL"),
    ]


async def test_dotnet_reads_events_that_python_changed(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    events = [("order_shipped", {"Carrier": "FedEx"}), ("order_shipped", {"Carrier": "UPS"})]
    dotnet_marten("append", conninfo, options, tenant=tenant, stream=stream_id, events=events)
    async with DocumentStore(conninfo, options) as store:
        store.events.register(OrderPlaced, OrderShipped)
        async with store.lightweight_session(tenant=tenant) as session:
            first, second = await session.events.fetch_stream(stream_id)
            session.events.overwrite_event(replace(first, data=PLACED))
            session.events.overwrite_event(replace(second, data=OrderShipped(carrier="DHL")))
            await session.save_changes()

    result = dotnet_marten("read", conninfo, options, tenant=tenant, stream=stream_id)
    assert [(event["type"], event["data"]) for event in result["events"]] == [
        ("order_placed", PLACED_JSON),
        ("order_shipped", {"Carrier": "DHL"}),
    ]
    assert result["aggregate"] == {"Total": PLACED.total, "Carrier": "DHL"}


async def test_python_refuses_to_start_a_stream_dotnet_started(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    shipped = [("order_shipped", {"Carrier": "FedEx"})]
    dotnet_marten("append", conninfo, options, tenant=tenant, stream=stream_id, events=shipped)
    async with DocumentStore(conninfo, options) as store, store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream_id, OrderShipped(carrier="DHL"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()


async def test_both_sides_write_the_same_tombstones(
    dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None, stream_id: StreamId
) -> None:
    other: StreamId = uuid4() if options.stream_identity is StreamIdentity.GUID else f"order-{uuid4().hex}"
    shipped = [("order_shipped", {"Carrier": "FedEx"})]
    dotnet_marten("append", conninfo, options, tenant=tenant, stream=stream_id, events=shipped)

    with pytest.raises(DotnetError) as error:
        dotnet_marten(
            "append_and_fail", conninfo, options, tenant=tenant, stream=other, taken=stream_id, events=shipped
        )
    assert error.value.name == "ExistingStreamIdCollisionException"
    from_dotnet = _last_event(conninfo)

    async with DocumentStore(conninfo, options) as store, store.lightweight_session(tenant=tenant) as session:
        session.events.append(other, OrderShipped(carrier="DHL"))
        session.events.start_stream(stream_id, OrderShipped(carrier="DHL"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()
    from_python = _last_event(conninfo)

    assert from_dotnet["type"] == "tombstone"
    assert from_python["seq_id"] == from_dotnet["seq_id"] + 1
    for row in (from_dotnet, from_python):
        assert row.pop("version") == row.pop("seq_id")
        del row["id"]
        if options.stream_identity is StreamIdentity.GUID:
            del row["stream_id"]  # Differs per process.
    assert from_python == from_dotnet


def _last_event(conninfo: str) -> dict[str, Any]:
    with psycopg.connect(conninfo) as connection:
        row = connection.execute("select to_jsonb(e) from mt_events e order by seq_id desc limit 1").fetchone()
    assert row is not None
    event: dict[str, Any] = row[0]
    return event
