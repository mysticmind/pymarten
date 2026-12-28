"""Flat tables and composite projections do the same on both sides."""

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from itertools import cycle
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel
from sqlalchemy import Column, DateTime, Integer, MetaData, Numeric, String, Table, Uuid

from pymarten import (
    AutoCreate,
    DocumentStore,
    Event,
    FlatTableProjection,
    MultiStreamProjection,
    ProjectionDeleted,
    ProjectionLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    Updated,
    applies,
)
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetMarten
from tests.compat.test_event_exchange import Address, OrderPlaced, Priority
from tests.compat.test_inline_projections import OrderShipped
from tests.database import MartenDatabases

PLACED_AT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
CUSTOMER = uuid4()


class OrderCancelled(BaseModel):
    reason: str = "none"


def placed(total: str, city: str | None = "Pune") -> OrderPlaced:
    return OrderPlaced(
        customer_id=CUSTOMER,
        total=Decimal(total),
        priority=Priority.EXPRESS,
        window=None,
        note=None,
        placed_at=PLACED_AT,
        ship_to=Address(city=city) if city else None,
    )


def shipped(carrier: str) -> OrderShipped:
    return OrderShipped(carrier=carrier)


def shipments(options: StoreOptions) -> FlatTableProjection:
    id_type = Uuid() if options.stream_identity is StreamIdentity.GUID else String()

    class Shipments(FlatTableProjection):
        table = Table(
            "shipments",
            MetaData(),
            Column("id", id_type, primary_key=True),
            Column("priority", Integer),
            Column("customer_id", Uuid),
            Column("total", Numeric),
            Column("placed_at", DateTime(timezone=True)),
            Column("note", String),
            Column("ship_to_city", String),
            Column("balance", Numeric),
            Column("revision", Integer),
            Column("countdown", Integer),
            Column("carrier", String),
        )

        def __init__(self) -> None:
            super().__init__()
            order = self.project(OrderPlaced)
            order.map("customer_id").map("total").map("priority").map("placed_at").map("note")
            order.map("ship_to_city", lambda event: event.ship_to and event.ship_to.city)
            order.decrement("balance", by="total").increment("revision").decrement("countdown").set("carrier", "open")
            self.project(OrderShipped).map("carrier").increment("revision").decrement("countdown")
            self.delete(OrderCancelled)

    return Shipments()


COLUMNS = "customer_id, priority, total, placed_at, note, ship_to_city, balance, revision, countdown, carrier"


@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_a_flat_table(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    tenant: str | None,
    stream_id: StreamId,
    lifecycle: ProjectionLifecycle,
) -> None:
    """The same steps, done by each side alone, and by both in turns."""
    options = replace(options, auto_create=AutoCreate.CREATE_ONLY)
    inline = lifecycle is ProjectionLifecycle.INLINE

    def row(*values: object) -> tuple[object, ...]:
        return (CUSTOMER, 1, *values)

    steps: list[tuple[list[BaseModel], tuple[object, ...] | None]] = [
        ([shipped("early")], None),
        ([placed("5.5")], row(Decimal("5.5"), PLACED_AT, None, "Pune", Decimal("-5.5"), 1, 0, "open")),
        (
            [shipped("x"), placed("7", None)],
            row(Decimal(7), PLACED_AT, None, None, Decimal("-12.5"), 3, -2, "open"),
        ),
        ([shipped("it's"), shipped("y")], row(Decimal(7), PLACED_AT, None, None, Decimal("-12.5"), 5, -4, "y")),
        ([OrderCancelled(), shipped("late")], None),
    ]
    for turns in ("n", "p", "np", "pn"):
        conninfo = marten_databases.new(options)
        async with DocumentStore(conninfo, options) as store:
            store.projections.add(shipments(options), lifecycle)
            for number, ((events, expected), side) in enumerate(zip(steps, cycle(turns), strict=False), start=1):
                if side == "n":
                    sent = [(store.events.alias_for(type(event)), _json(store, event)) for event in events]
                    dotnet_marten(
                        "views",
                        conninfo,
                        options,
                        tenant=tenant,
                        stream=stream_id,
                        events=sent,
                        start="table",
                        number=int(inline),
                        timeoutSeconds=0 if inline else 20,
                    )
                else:
                    async with store.lightweight_session(tenant=tenant) as session:
                        session.events.append(stream_id, *events)
                        await session.save_changes()
                    if not inline:
                        await store.projection_daemon().catch_up()
                with psycopg.connect(conninfo) as connection:
                    found = connection.execute(f"select {COLUMNS} from shipments".encode()).fetchall()  # noqa: S608
                assert found == ([expected] if expected else []), (turns, number)


class TenantLoad(BaseModel):
    id: str
    carriers: list[str] = []


class TenantLoadProjection(MultiStreamProjection[TenantLoad]):
    def __init__(self) -> None:
        super().__init__()
        self.roll_up_by_tenant()

    @applies
    def on_shipped(self, event: OrderShipped, load: TenantLoad) -> None:
        load.carriers.append(event.carrier)


class CarrierLoad(BaseModel):
    id: str
    shipments: list[str] = []


class CarrierLoadProjection(MultiStreamProjection[CarrierLoad]):
    def __init__(self) -> None:
        super().__init__()
        self.across_tenants()
        self.identity(OrderShipped, lambda event: event.carrier)

    @applies
    def on_shipped(self, event: Event[OrderShipped], load: CarrierLoad) -> None:
        load.shipments.append(f"{event.tenant_id} {event.sequence}")


@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_documents_over_all_tenants(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    options: StoreOptions,
    lifecycle: ProjectionLifecycle,
) -> None:
    if options.tenancy is not TenancyStyle.CONJOINED:
        pytest.skip("this is about tenants")
    options = replace(options, auto_create=AutoCreate.CREATE_ONLY)
    inline = lifecycle is ProjectionLifecycle.INLINE
    steps = [("acme", ["x", "y"]), ("beta", ["x"]), ("acme", ["x"]), ("beta", ["y", "z", "x"])]

    async def run(turns: str) -> list[object]:
        conninfo, stream = marten_databases.new(options), uuid4()
        results: list[object] = []
        async with DocumentStore(conninfo, options) as store:
            store.projections.add(TenantLoadProjection(), lifecycle)
            store.projections.add(CarrierLoadProjection(), lifecycle)
            for (tenant, carriers), side in zip(steps, cycle(turns), strict=False):
                stream_id = stream if options.stream_identity is StreamIdentity.GUID else str(stream)
                events = [shipped(carrier) for carrier in carriers]
                if side == "n":
                    sent = [("order_shipped", _json(store, event)) for event in events]
                    dotnet_marten(
                        "across_tenants",
                        conninfo,
                        options,
                        tenant=tenant,
                        stream=stream_id,
                        events=sent,
                        number=int(inline),
                    )
                else:
                    async with store.lightweight_session(tenant=tenant) as session:
                        session.events.append(stream_id, *events)
                        await session.save_changes()
                    if not inline:
                        await store.projection_daemon().catch_up()
                with psycopg.connect(conninfo) as connection:
                    results += [
                        connection.execute(query).fetchall()
                        for query in (
                            "select id, data, mt_version from mt_doc_tenantload order by id",
                            # .NET does not know the sequence of an event yet while it is saved.
                            "select id, regexp_replace(data::text, ' [0-9]+\"', '\"', 'g'), mt_version"
                            " from mt_doc_carrierload order by id"
                            if inline
                            else "select id, data::text, mt_version from mt_doc_carrierload order by id",
                            "select name, last_seq_id from mt_event_progression where name like '%:All' order by name",
                        )
                    ]
        return results

    dotnet, *others = [await run(turns) for turns in ("n", "p", "np", "pn")]
    assert [row[0] for row in dotnet[-3]] == ["acme", "beta"]  # type: ignore[attr-defined]
    for results in others:
        assert results == dotnet


def _json(store: DocumentStore, event: BaseModel) -> dict[str, Any]:
    import json

    context, _, _ = store._require_open()
    result: dict[str, Any] = json.loads(context.serializer.dumps(event))
    return result


class Bundle(BaseModel):
    id: UUID
    version: int = 0
    total: Decimal = Decimal(0)
    carrier: str | None = None

    @applies
    def on_placed(self, event: OrderPlaced) -> None:
        self.total += event.total

    @applies
    def on_shipped(self, event: OrderShipped) -> None:
        self.carrier = event.carrier

    def should_delete(self, _: OrderCancelled) -> bool:
        return True


class Digest(BaseModel):
    id: str
    version: int = 0
    log: list[str] = []


class DigestProjection(MultiStreamProjection[Digest]):
    def __init__(self) -> None:
        super().__init__()
        for event_type in (OrderShipped, OrderCancelled, Updated[Bundle], ProjectionDeleted[Bundle]):
            self.identity(event_type, lambda _: "all")

    @applies
    def on_shipped(self, event: Event[OrderShipped], digest: Digest) -> None:
        digest.log.append(f"shipped {event.data.carrier} {event.sequence}")

    @applies
    def on_cancelled(self, event: Event[OrderCancelled], digest: Digest) -> None:
        digest.log.append(f"cancelled {event.sequence}")

    @applies
    def on_updated(self, event: Event[Updated[Bundle]], digest: Digest) -> None:
        bundle = event.data.entity
        digest.log.append(
            f"updated {bundle.total} {bundle.carrier or ''} v{bundle.version} {_metadata(event)}",
        )

    @applies
    def on_deleted(self, event: Event[ProjectionDeleted[Bundle]], digest: Digest) -> None:
        digest.log.append(f"deleted {_metadata(event)}")


def _metadata(event: Event[Any]) -> str:
    return f"seq={event.sequence} ver={event.version} stream={bool(event.stream_id)} tenant={event.tenant_id}"


async def test_a_composite(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, options: StoreOptions, tenant: str | None
) -> None:
    if options.stream_identity is not StreamIdentity.GUID:
        pytest.skip("the projections of the bridge have UUIDs")
    options = replace(options, auto_create=AutoCreate.CREATE_ONLY)
    a, b, c = uuid4(), uuid4(), uuid4()
    batches: list[list[tuple[UUID, list[BaseModel]]]] = [
        [(a, [placed("5"), shipped("a1")])],
        [(b, [placed("6")]), (a, [shipped("a2"), placed("1")]), (b, [shipped("b1")])],
        [(a, [OrderCancelled()]), (uuid4(), [OrderCancelled()])],
        [(c, [placed("9")])],
        [(b, [shipped("b2")])],
    ]

    async def run(turns: str, number: int = 1) -> list[object]:
        conninfo, results = marten_databases.new(options), list[object]()
        table, shard = ("_2", ":V2:All") if number == 2 else ("", ":All")
        async with DocumentStore(conninfo, options) as store:
            composite = store.projections.composite("Fulfilment", version=number)
            composite.snapshot(Bundle)
            composite.add(DigestProjection(), stage=2)

            async def step(side: str, *, rebuild: bool) -> None:
                if side == "n":
                    dotnet_marten(
                        "views", conninfo, options, tenant=tenant, timeoutSeconds=20, broken=rebuild, number=number
                    )
                elif rebuild:
                    await store.projection_daemon().rebuild("Fulfilment")
                else:
                    await store.projection_daemon().catch_up()
                with psycopg.connect(conninfo) as connection:

                    def fetch(query: str) -> list[Any]:
                        return connection.execute(query.encode()).fetchall()

                    [(digest, version)] = fetch(f"select data, mt_version from mt_doc_digest{table}")  # noqa: S608
                    bundles = fetch(f"select data, mt_version from mt_doc_bundle{table} order by id")  # noqa: S608
                    progress = [
                        (name, fetch(f"select last_seq_id from mt_event_progression where name = '{name}{shard}'"))  # noqa: S608
                        for name in ("Fulfilment", "Bundle", "Digest")
                    ]
                results.append((_ordered(digest["Log"]), version, bundles, progress))

            for batch, side in zip(batches, cycle(turns), strict=False):
                for stream, events in batch:
                    async with store.lightweight_session(tenant=tenant) as session:
                        session.events.append(stream, *events)
                        await session.save_changes()
                await step(side, rebuild=False)
            await step(turns[-1], rebuild=True)
        return results

    dotnet, *others = [await run(turns) for turns in ("n", "p", "np", "pn")]
    assert len(dotnet) == len(batches) + 1
    for results in (*others, await run("np", number=2)):
        assert results == dotnet


def _ordered(log: list[str]) -> list[str]:
    """.NET passes on the changes to several documents in any order. Sort each run of these."""
    result: list[str] = []
    run: list[str] = []
    for entry in [*log, ""]:
        if "seq=0" in entry:
            run.append(entry)
        else:
            result += [*sorted(run), entry]
            run = []
    return result
