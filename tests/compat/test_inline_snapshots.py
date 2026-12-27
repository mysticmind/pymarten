"""PyMarten and .NET Marten 10.7 keep the same inline snapshot up to date, in a table that PyMarten created."""

from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, SnapshotLifecycle, StoreOptions, StreamIdentity, applies
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases


class OrderPlaced(BaseModel):
    customer_id: UUID
    total: Decimal
    priority: int = 0
    placed_at: str = "2026-12-27T00:00:00+00:00"


class OrderShipped(BaseModel):
    carrier: str


class InvoiceTotal(BaseModel):
    id: UUID
    version: int = 0
    total: Decimal = Decimal(0)

    @applies
    def on_placed(self, event: OrderPlaced) -> None:
        self.total += event.total


class KeyedInvoiceTotal(BaseModel):
    id: str
    version: int = 0
    total: Decimal = Decimal(0)

    @applies
    def on_placed(self, event: OrderPlaced) -> None:
        self.total += event.total


def placed(total: str) -> OrderPlaced:
    return OrderPlaced(customer_id=uuid4(), total=Decimal(total))


def dotnet_placed(total: float) -> tuple[str, dict[str, Any]]:
    data = {"CustomerId": str(uuid4()), "Total": total, "Priority": 0, "PlacedAt": "2026-12-27T00:00:00+00:00"}
    return "order_placed", data


async def test_both_sides_maintain_one_snapshot(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    stream_id: StreamId,
) -> None:
    options = StoreOptions(
        stream_identity=options.stream_identity, tenancy=options.tenancy, auto_create=AutoCreate.CREATE_ONLY
    )
    conninfo = marten_databases.new(options)
    guids = options.stream_identity is StreamIdentity.GUID
    model: type[InvoiceTotal | KeyedInvoiceTotal] = InvoiceTotal if guids else KeyedInvoiceTotal

    def dotnet(command: str, *events: tuple[str, dict[str, Any]]) -> dict[str, Any]:
        return dotnet_marten(command, conninfo, options, tenant=tenant, stream=stream_id, events=events, inline=True)

    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(model, SnapshotLifecycle.INLINE)
        store.events.register(OrderShipped)

        async def append(*events: BaseModel) -> None:
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.append(stream_id, *events)
                await session.save_changes()

        async def python() -> tuple[int, Decimal]:
            async with store.query_session(tenant=tenant) as session:
                stored = await session.load(model, stream_id)
                live = await session.events.aggregate_stream(model, stream_id)
            assert stored is not None
            assert live is not None
            assert stored.total == live.total
            return stored.version, stored.total

        await append(placed("10.50"), placed("1"))
        dotnet("assert_schema")
        assert dotnet("fetch_total")["total"] == {"Id": str(stream_id), "Version": 2, "Total": Decimal("11.50")}

        dotnet("append", dotnet_placed(5))
        assert await python() == (3, Decimal("16.50"))

        await append(placed("2"))
        assert await python() == (4, Decimal("18.50"))
        assert dotnet("fetch_total")["total"]["Version"] == 4

        # Neither side touches the snapshot for an event that it ignores.
        dotnet("append", ("order_shipped", {"Carrier": "DHL"}))
        after_dotnet = await python()
        await append(OrderShipped(carrier="DHL"))
        assert after_dotnet == await python() == (4, Decimal("18.50"))

        dotnet("append", dotnet_placed(1))
        await append(placed("1"))
        assert await python() == (8, Decimal("20.50"))
        assert dotnet("fetch_total")["total"] == {"Id": str(stream_id), "Version": 8, "Total": Decimal("20.50")}
