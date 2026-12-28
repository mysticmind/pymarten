"""What projections look up for the events they receive."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any, override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionLifecycle,
    QuerySession,
    References,
    SingleStreamProjection,
    StoreOptions,
    TenancyStyle,
    applies,
)
from pymarten.testing import ProjectionScenario
from tests.database import MartenDatabases

ASYNC = ProjectionLifecycle.ASYNC
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))
COMPOSITES = "DaemonTests.composite_projection_regressions"


class ProductCreated(BaseModel):
    sku: str
    price: int


class Product(BaseModel):
    id: UUID
    sku: str
    price: int


class Products(SingleStreamProjection[Product]):
    def create(self, event: Event[ProductCreated]) -> Product:
        return Product(id=UUID(str(event.stream_id)), sku=event.data.sku, price=event.data.price)


class Customer(BaseModel):
    id: UUID
    name: str


class OrderPlaced(BaseModel):
    customer_id: UUID | None = None
    product_ids: list[UUID] = []


class OrderSent(BaseModel):
    pass


class Order(BaseModel):
    id: UUID
    customer: str = ""
    skus: list[str] = []
    total: int = 0
    log: list[str] = []


class Rules:
    """The same for one stream and for many."""

    def look_up(self, projection: SingleStreamProjection[Order] | MultiStreamProjection[Order]) -> None:
        projection.enrich_with(Customer, OrderPlaced, lambda event: event.customer_id)
        projection.enrich_with_many(Product, Event[OrderPlaced], lambda event: event.data.product_ids)


class Orders(SingleStreamProjection[Order]):
    def __init__(self) -> None:
        super().__init__()
        Rules().look_up(self)

    @applies
    def on_customer(self, event: References[Customer], order: Order) -> None:
        order.customer = event.entity.name
        order.log.append("customer")
        event.entity.name = "?"  # Nobody else sees this.

    @applies
    def on_product(self, event: Event[References[Product]], order: Order) -> None:
        assert event.stream_id == order.id
        order.skus.append(event.data.entity.sku)
        order.total += event.data.entity.price
        order.log.append("product")

    @applies
    def on_sent(self, _: OrderSent, order: Order) -> None:
        order.log.append("sent")


class EvolvedOrders(MultiStreamProjection[Order]):
    def __init__(self) -> None:
        super().__init__()
        Rules().look_up(self)
        self.identity_from_stream(BaseModel)

    @override
    def evolve(
        self,
        snapshot: Order | None,
        identity: UUID,
        event: Event[OrderPlaced | OrderSent | References[Customer] | References[Product]],
        /,
    ) -> Order | None:
        order = snapshot or Order(id=identity)
        match event.data:
            case References(entity=Customer(name=name)):
                return order.model_copy(update={"customer": name, "log": [*order.log, "customer"]})
            case References(entity=Product(sku=sku, price=price)):
                changes = {"skus": [*order.skus, sku], "total": order.total + price, "log": [*order.log, "product"]}
                return order.model_copy(update=changes)
            case OrderSent():
                return order.model_copy(update={"log": [*order.log, "sent"]})
            case _:
                return order


type OpenStore = Callable[..., Awaitable[DocumentStore]]


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(tenancy: TenancyStyle = TenancyStyle.SINGLE) -> DocumentStore:
            options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=tenancy)
            return await stack.enter_async_context(DocumentStore(marten_databases.new(None), options))

        yield open_one


@pytest.mark.parametrize(
    ("projection", "lifecycle"),
    [
        (Orders, ProjectionLifecycle.INLINE),
        (Orders, ProjectionLifecycle.LIVE),
        (Orders, ASYNC),
        (EvolvedOrders, ProjectionLifecycle.INLINE),
        (EvolvedOrders, ASYNC),
    ],
)
async def test_documents_that_events_refer_to(
    open_store: OpenStore, projection: type[Orders | EvolvedOrders], lifecycle: ProjectionLifecycle
) -> None:
    store = await open_store()
    store.projections.add(projection(), lifecycle)
    customer = Customer(id=uuid4(), name="Ann")
    a, b = Product(id=uuid4(), sku="a", price=1), Product(id=uuid4(), sku="b", price=2)
    full, none, wrong = uuid4(), uuid4(), uuid4()
    async with store.lightweight_session() as session:
        session.store(customer, a, b)
        await session.save_changes()
        session.events.append(full, OrderPlaced(customer_id=customer.id, product_ids=[b.id, a.id, b.id]), OrderSent())
        session.events.append(none, OrderPlaced(), OrderSent())
        session.events.append(wrong, OrderPlaced(customer_id=customer.id, product_ids=[uuid4(), a.id]))
        await session.save_changes()
    expected = [
        # In the order of the ids, each once, and before the next event.
        Order(id=full, customer="Ann", skus=["b", "a"], total=3, log=["customer", "product", "product", "sent"]),
        Order(id=none, log=["sent"]),
        Order(id=wrong, customer="Ann", skus=["a"], total=1, log=["customer", "product"]),
    ]
    for rebuilds in (False, True):
        async with store.lightweight_session() as session:
            if lifecycle is ProjectionLifecycle.LIVE:
                found = [await session.events.aggregate_stream(Order, order.id) for order in expected]
            else:
                daemon = store.projection_daemon(QUICK)
                await (daemon.rebuild(Order) if rebuilds else daemon.catch_up())
                found = [await session.load(Order, order.id) for order in expected]
            assert found == expected
            events = await session.events.fetch_stream(full)
            assert [event.references for event in events] == [(), ()]  # Nothing of this is stored.


@pytest.mark.baseline(
    f"{COMPOSITES}.fan_out_one_event_to_many_upstream_references",
    f"{COMPOSITES}.a_second_scenario_starts_from_a_clean_slate",
)
@pytest.mark.parametrize("projection", [Orders, EvolvedOrders])
async def test_documents_of_an_earlier_stage(
    open_store: OpenStore, projection: type[Orders | EvolvedOrders], monkeypatch: pytest.MonkeyPatch
) -> None:
    store = await open_store()
    composite = store.projections.composite("Shop")
    composite.add(Products())
    composite.add(projection(), stage=2)
    lookups = list[type]()
    load_many = QuerySession.load_many

    async def count(self: QuerySession, model: type[BaseModel], document_ids: Any) -> list[Any]:  # noqa: ANN401
        lookups.append(model)
        return await load_many(self, model, document_ids)

    monkeypatch.setattr(QuerySession, "load_many", count)
    for _ in range(2):
        products = [uuid4() for _ in range(20)]
        orders = [uuid4() for _ in range(3)]
        async with ProjectionScenario(store) as scenario:
            async with scenario.session() as session:
                for number, product in enumerate(products):
                    session.events.append(product, ProductCreated(sku=f"{number}", price=number))
                for order in orders:
                    session.events.append(order, OrderPlaced(product_ids=products))
            for order in orders:
                found = await scenario.load(Order, order)
                assert found is not None
                assert (found.skus, found.total) == ([f"{n}" for n in range(20)], 190)
        assert lookups.count(Product) == 1  # for all orders
        lookups.clear()
        async with store.query_session() as reader:
            assert {order.id for order in await reader.query(Order).to_list()} == set(orders)
            assert {product.id for product in await reader.query(Product).to_list()} == set(products)


async def test_each_tenant_has_its_own(open_store: OpenStore) -> None:
    store = await open_store(TenancyStyle.CONJOINED)

    class Everything(EvolvedOrders):
        def __init__(self) -> None:
            super().__init__()
            self.across_tenants()

    store.projections.add(Everything(), ASYNC)
    same, streams = uuid4(), {"red": uuid4(), "blue": uuid4()}
    for tenant, stream in streams.items():
        async with store.lightweight_session(tenant=tenant) as session:
            session.store(Customer(id=same, name=f"Ann {tenant}"))
            session.events.append(stream, OrderPlaced(customer_id=same))
            await session.save_changes()
    await store.projection_daemon(QUICK).catch_up()
    async with store.query_session(tenant="*DEFAULT*") as reader:
        customers = {order.id: order.customer for order in await reader.query(Order).to_list()}
    assert customers == {stream: f"Ann {tenant}" for tenant, stream in streams.items()}


async def test_mistakes(open_store: OpenStore) -> None:
    class Forgetful(SingleStreamProjection[Order]):
        @applies
        def on_customer(self, event: References[Customer], order: Order) -> None: ...

    class Broken(Orders):
        def __init__(self) -> None:
            super().__init__()
            self.enrich_with(Customer, OrderSent, lambda event: event.who)  # type: ignore[attr-defined]

    store = await open_store()
    with pytest.raises(ConfigurationError, match=r"Order receives References\[Customer\], but no enrich_with\(\)"):
        store.projections.add(Forgetful(), ASYNC)
    store.projections.add(Broken(), ProjectionLifecycle.INLINE)
    async with store.lightweight_session() as session:
        session.events.append(uuid4(), OrderPlaced(), OrderSent())
        with pytest.raises(AttributeError) as caught:
            await session.save_changes()
    assert "finding the Customer for" in caught.value.__notes__[0]
