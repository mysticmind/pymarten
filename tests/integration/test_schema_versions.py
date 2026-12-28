"""Events of one name whose classes have changed several times, as in ``MultipleSchemaVersions``."""

from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, SnapshotLifecycle, StoreOptions, applies
from tests.database import MartenDatabases


class OpenedV1(BaseModel):
    client: UUID


class Client(BaseModel):
    id: UUID
    name: str = "Unknown"


class OpenedV2(BaseModel):
    client: Client


class OpenedV3(BaseModel):
    client: Client
    status: str


class AddedV1(BaseModel):
    product: str
    quantity: int


class AddedV2(BaseModel):
    product: str
    quantity: int
    price: float


class CartV1(BaseModel):
    id: UUID
    client: UUID | None = None
    products: dict[str, int] = {}

    @applies
    def opened(self, event: OpenedV1) -> None:
        self.client = event.client

    @applies
    def added(self, event: AddedV1) -> None:
        self.products[event.product] = self.products.get(event.product, 0) + event.quantity


class CartV3(BaseModel):
    id: UUID
    client: Client | None = None
    status: str = ""
    total: float = 0

    @applies
    def opened(self, event: OpenedV3) -> None:
        self.client, self.status = event.client, event.status

    @applies
    def added(self, event: AddedV2) -> None:
        self.total += event.quantity * event.price


@pytest.mark.baseline(
    "EventSourcingTests.MultipleSchemaVersions.UpcastingWithMultipleSchemaAndTheSameTypeNamesShouldWork"
)
@pytest.mark.parametrize("from_json", [False, True])
async def test_three_versions_of_a_store(marten_databases: MartenDatabases, *, from_json: bool) -> None:
    conninfo, options = (
        marten_databases.empty(),
        StoreOptions(schema=f"versions_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE),
    )
    cart, client = uuid4(), uuid4()

    async with DocumentStore(conninfo, options) as store:
        store.events.register_as("cart_opened", OpenedV1)
        store.events.register_as("item_added", AddedV1)
        store.projections.snapshot(CartV1, SnapshotLifecycle.INLINE)
        async with store.lightweight_session() as session:
            session.events.start_stream(cart, OpenedV1(client=client), AddedV1(product="pen", quantity=3))
            await session.save_changes()
            assert await session.load(CartV1, cart) == CartV1(id=cart, client=client, products={"pen": 3})

    async with DocumentStore(conninfo, options) as store:
        store.events.register_as("cart_opened_v2", OpenedV2)
        store.events.register_as("item_added_v2", AddedV2)
        if from_json:
            store.events.upcast("cart_opened", OpenedV2, lambda old: OpenedV2(client=Client(id=old["Client"])))
            store.events.upcast(
                "item_added", AddedV2, lambda old: AddedV2(product=old["Product"], quantity=old["Quantity"], price=2)
            )
        else:
            store.events.upcast(
                OpenedV1, OpenedV2, lambda old: OpenedV2(client=Client(id=old.client)), alias="cart_opened"
            )
            store.events.upcast(AddedV1, AddedV2, lambda old: AddedV2(**dict(old), price=2), alias="item_added")
        async with store.lightweight_session() as session:
            session.events.append(cart, AddedV2(product="cup", quantity=1, price=5))
            await session.save_changes()
            assert [event.data for event in await session.events.fetch_stream(cart)] == [
                OpenedV2(client=Client(id=client)),
                AddedV2(product="pen", quantity=3, price=2),
                AddedV2(product="cup", quantity=1, price=5),
            ]

    async with DocumentStore(conninfo, options) as store:
        store.events.register_as("cart_opened_v3", OpenedV3)
        store.events.register_as("item_added_v2", AddedV2)
        store.events.upcast(
            "cart_opened", OpenedV3, lambda old: OpenedV3(client=Client(id=old["Client"]), status="Opened")
        )
        store.events.upcast(
            "item_added", AddedV2, lambda old: AddedV2(product=old["Product"], quantity=old["Quantity"], price=2)
        )
        store.projections.live_stream_aggregation(CartV3)
        async with store.lightweight_session() as session:
            session.events.append(cart, AddedV2(product="cup", quantity=2, price=5))
            await session.save_changes()
            assert await session.events.fetch_latest(CartV3, cart) == CartV3(
                id=cart, client=Client(id=client), status="Opened", total=21
            )
