"""Smaller scenarios of ``EventSourcingTests``: versions of a schema, commits, and how streams are found."""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from json import loads
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeSet,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    Metadata,
    MultiStreamProjection,
    ProjectionLifecycle,
    SessionListener,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
)
from pymarten.errors import StreamLockedError
from tests.database import MartenDatabases
from tests.loose import fields

EVENTS = "EventSourcingTests"
E = fields(Event)

type OpenStore = Callable[..., Any]


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    """Opens stores for one schema, unless told otherwise."""
    conninfo, schema = marten_databases.empty(), f"details_{uuid4().hex}"
    async with AsyncExitStack[Any]() as stack:

        async def create(register: Callable[[DocumentStore], object], **settings: object) -> DocumentStore:
            given = {"schema": schema, "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
            store = DocumentStore(conninfo, StoreOptions(**given))  # type: ignore[arg-type]
            register(store)
            return await stack.enter_async_context(store)

        yield create


# Three versions of the events of a cart


class CartOpened(BaseModel):
    cart_id: UUID
    client_id: UUID


class ItemAdded(BaseModel):
    cart_id: UUID
    product_id: UUID
    quantity: int


class CartOpenedV2(CartOpened):
    status: str = "Opened"


class ItemAddedV2(ItemAdded):
    price: float


class ProductItem(BaseModel):
    product_id: UUID
    quantity: int
    price: float


class CartOpenedV3(BaseModel):
    cart_id: UUID
    client: UUID
    status: str = "Opened"


class ItemAddedV3(BaseModel):
    cart_id: UUID
    item: ProductItem


class Cart(BaseModel):
    id: UUID
    client_id: UUID | None = None
    products: dict[UUID, int] = {}

    def add(self, product_id: UUID, quantity: int) -> None:
        self.products[product_id] = self.products.get(product_id, 0) + quantity


class CartV1(Cart):
    @applies
    def opened(self, event: CartOpened) -> None:
        self.client_id = event.client_id

    @applies
    def added(self, event: ItemAdded) -> None:
        self.add(event.product_id, event.quantity)


class CartV2(Cart):
    status: str = ""

    @applies
    def opened(self, event: CartOpenedV2) -> None:
        self.client_id, self.status = event.client_id, event.status

    @applies
    def added(self, event: ItemAddedV2) -> None:
        self.add(event.product_id, event.quantity)


class CartV3(Cart):
    status: str = ""

    @applies
    def opened(self, event: CartOpenedV3) -> None:
        self.client_id, self.status = event.client, event.status

    @applies
    def added(self, event: ItemAddedV3) -> None:
        self.add(event.item.product_id, event.item.quantity)


OPENED, ADDED = "cart_opened", "item_added"
PRICE = 1.23


def with_classes(store: DocumentStore, version: int) -> None:
    """Reads old events with the classes that they had."""
    events = store.events
    if version == 2:
        events.upcast(CartOpened, CartOpenedV2, lambda old: CartOpenedV2(**old.model_dump()))
        events.upcast(ItemAdded, ItemAddedV2, lambda old: ItemAddedV2(**old.model_dump(), price=PRICE))
        return

    def added(old: ItemAdded, price: float) -> ItemAddedV3:
        item = ProductItem(product_id=old.product_id, quantity=old.quantity, price=price)
        return ItemAddedV3(cart_id=old.cart_id, item=item)

    events.upcast(CartOpened, CartOpenedV3, lambda old: CartOpenedV3(cart_id=old.cart_id, client=old.client_id))
    events.upcast(ItemAdded, ItemAddedV3, lambda old: added(old, PRICE))
    events.upcast(ItemAddedV2, ItemAddedV3, lambda old: added(old, old.price))


def with_json(store: DocumentStore, version: int) -> None:
    """Reads the JSON of old events, whose classes are gone."""
    events = store.events

    def ids(old: dict[str, Any], *names: str) -> list[UUID]:
        return [UUID(old[name]) for name in names]

    if version == 2:

        def opened(old: dict[str, Any]) -> CartOpenedV2:
            cart, client = ids(old, "CartId", "ClientId")
            return CartOpenedV2(cart_id=cart, client_id=client)

        def priced(old: dict[str, Any]) -> ItemAddedV2:
            cart, product = ids(old, "CartId", "ProductId")
            return ItemAddedV2(cart_id=cart, product_id=product, quantity=old["Quantity"], price=PRICE)

        events.upcast(OPENED, CartOpenedV2, opened)
        events.upcast(ADDED, ItemAddedV2, priced)
        return

    def reopened(old: dict[str, Any]) -> CartOpenedV3:
        cart, client = ids(old, "CartId", "ClientId")
        return CartOpenedV3(cart_id=cart, client=client)

    async def nested(old: dict[str, Any]) -> ItemAddedV3:
        cart, product = ids(old, "CartId", "ProductId")
        item = ProductItem(product_id=product, quantity=old["Quantity"], price=old.get("Price", PRICE))
        return ItemAddedV3(cart_id=cart, item=item)

    events.upcast(OPENED, CartOpenedV3, reopened)
    events.upcast(ADDED, ItemAddedV3, nested)
    events.upcast("item_added_v2", ItemAddedV3, nested)


@pytest.mark.baseline(
    f"{EVENTS}.MultipleSchemaVersions.UpcastingWithMultipleSchemaAndDifferentTypeNamesShouldWork",
    f"{EVENTS}.UpcastersTests.HavingEvents_WithSchemaChange_AggregationShouldWork",
)
@pytest.mark.parametrize("upcast", [with_classes, with_json])
async def test_three_versions_of_a_schema(open_store: OpenStore, upcast: Callable[[DocumentStore, int], None]) -> None:
    """Each version of the application appends its own events, and reads those of all earlier ones as if they were."""
    cart, client, product = uuid4(), uuid4(), uuid4()

    async def add(store: DocumentStore, event: BaseModel) -> list[tuple[type, str]]:
        async with store.lightweight_session() as session:
            session.events.append(cart, event)
            await session.save_changes()
            return [(type(each.data), each.type_name) for each in await session.events.fetch_stream(cart)]

    async def carts[T: Cart](store: DocumentStore, model: type[T]) -> list[T | None]:
        async with store.query_session() as session:
            return [await session.events.aggregate_stream(model, cart), await session.load(model, cart)]

    first = await open_store(lambda store: store.projections.snapshot(CartV1, SnapshotLifecycle.INLINE))
    await add(first, CartOpened(cart_id=cart, client_id=client))
    await add(first, ItemAdded(cart_id=cart, product_id=product, quantity=3))
    assert await carts(first, CartV1) == [CartV1(id=cart, client_id=client, products={product: 3})] * 2

    def second_version(store: DocumentStore) -> None:
        store.projections.snapshot(CartV2, SnapshotLifecycle.INLINE)
        upcast(store, 2)

    second = await open_store(second_version)
    assert await add(second, ItemAddedV2(cart_id=cart, product_id=product, quantity=2, price=PRICE)) == [
        (CartOpenedV2, OPENED),
        (ItemAddedV2, ADDED),
        (ItemAddedV2, "item_added_v2"),
    ]
    # The new snapshot has not seen the first two events yet, but it goes on from what they say.
    [live, stored] = await carts(second, CartV2)
    assert live == CartV2(id=cart, client_id=client, products={product: 5}, status="Opened")
    assert stored == live

    def third_version(store: DocumentStore) -> None:
        store.projections.snapshot(CartV3, SnapshotLifecycle.INLINE)
        upcast(store, 3)

    third = await open_store(third_version)
    item = ProductItem(product_id=product, quantity=4, price=PRICE)
    assert await add(third, ItemAddedV3(cart_id=cart, item=item)) == [
        (CartOpenedV3, OPENED),
        (ItemAddedV3, ADDED),
        (ItemAddedV3, "item_added_v2"),
        (ItemAddedV3, "item_added_v3"),
    ]
    [newest, projected] = await carts(third, CartV3)
    assert newest == CartV3(id=cart, client_id=client, products={product: 9}, status="Opened")
    assert projected == newest


# Appending


class Joined(BaseModel):
    members: list[str]


class Departed(BaseModel):
    members: list[str]


class Party(BaseModel):
    id: UUID
    members: list[str] = []

    @applies
    def joined(self, event: Joined) -> None:
        self.members += event.members

    @applies
    def departed(self, event: Departed) -> None:
        self.members = [member for member in self.members if member not in event.members]


@pytest.mark.baseline(
    f"{EVENTS}.capturing_event_versions_on_existing_streams_after_append.running_asynchronously",
)
async def test_a_commit_reports_versions(open_store: OpenStore) -> None:
    class Recording(SessionListener):
        async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:  # noqa: ARG002
            reported.append([(event.version, event.sequence) for event in changes.events])

    store: DocumentStore = await open_store(lambda _: None)
    stream, reported = uuid4(), list[list[tuple[int, int]]]()
    for _ in range(3):
        async with store.lightweight_session(listeners=[Recording()]) as session:
            session.events.append(stream, Joined(members=["Egwene"]), Departed(members=["Perrin"]))
            await session.save_changes()
    assert [[version for version, _ in each] for each in reported] == [[1, 2], [3, 4], [5, 6]]
    sequences = [sequence for each in reported for _, sequence in each]
    assert sequences == sorted(set(sequences))
    assert sequences[0] > 0


@pytest.mark.baseline(
    f"{EVENTS}.Bug_6461_query_events_by_guid_shaped_stream_key"
    ".a_string_keyed_stream_whose_key_is_the_text_of_a_guid_is_found"
)
async def test_a_key_that_looks_like_a_guid(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(lambda _: None, stream_identity=StreamIdentity.STRING)
    keys = {f"party-{uuid4().hex}": 3, str(uuid4()): 2}
    async with store.lightweight_session() as session:
        for key, count in keys.items():
            session.events.start_stream(key, *[Joined(members=[])] * count)
        await session.save_changes()
        for key, count in keys.items():
            found = await session.events.query_all_raw_events().where(E.stream_id == key).to_list()
            assert [event.stream_id for event in found] == [key] * count
            assert len(await session.events.fetch_stream(key)) == count


@pytest.mark.baseline(
    f"{EVENTS}.stream_latest_json_from_a_query_session.streams_the_latest_aggregate_by_guid",
)
@pytest.mark.parametrize("lifecycle", [None, *SnapshotLifecycle])
async def test_the_latest_state_as_json(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    def register(store: DocumentStore) -> None:
        if lifecycle is None:
            store.projections.live_stream_aggregation(Party)
        else:
            store.projections.snapshot(Party, lifecycle)

    store: DocumentStore = await open_store(register)
    party = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(party, Joined(members=["Rand", "Thom"]), Departed(members=["Thom"]))
        await session.save_changes()
    async with store.query_session() as query:
        text = await query.events.fetch_latest_json(Party, party)
        assert text is not None
        assert loads(text) == {"Id": str(party), "Members": ["Rand"]}
        assert await query.events.fetch_latest_json(Party, uuid4()) is None


@pytest.mark.baseline(
    f"{EVENTS}.batched_exclusive_fetch_reports_a_locked_stream.a_slow_query_in_the_same_batch_stays_a_command_exception"
)
async def test_a_slow_query_beside_an_exclusive_fetch(open_store: OpenStore) -> None:
    """That is not mistaken for a stream that somebody else has locked."""
    store: DocumentStore = await open_store(
        lambda store: store.projections.snapshot(Party, SnapshotLifecycle.INLINE), command_timeout=timedelta(seconds=1)
    )
    party = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(party, Joined(members=["Rand"]))
        await session.save_changes()
    async with store.lightweight_session() as session:
        with pytest.raises(Exception, match="timeout") as refused:
            await session.batch(
                session.query_rows(str, t"select pg_sleep(3)::text"),
                session.events.fetch_for_exclusive_writing(Party, party),
            )
        assert not isinstance(refused.value, StreamLockedError)


# Projections


class Billed(BaseModel):
    customer_id: UUID
    shipment_id: UUID
    items: int


class Billing(BaseModel):
    id: UUID
    shipments: int = 0
    items: int = 0


class Billings(MultiStreamProjection[Billing]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Billed, lambda event: event.customer_id)

    @applies
    def billed(self, event: Billed, view: Billing) -> None:
        view.shipments += 1
        view.items += event.items


@pytest.mark.baseline(f"{EVENTS}.Bug_4261_multistream_sample_coverage.pattern3_async_same_batch_is_correct_by_design")
async def test_all_that_an_event_needs_is_in_it(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(lambda store: store.projections.add(Billings(), ProjectionLifecycle.ASYNC))
    customer, shipment = uuid4(), uuid4()
    async with store.projection_daemon():
        async with store.lightweight_session() as session:
            session.events.start_stream(shipment, Billed(customer_id=customer, shipment_id=shipment, items=5))
            await session.save_changes()
        await store.wait_for_non_stale_projection_data(timedelta(seconds=10))
    async with store.query_session() as query:
        assert await query.load(Billing, customer) == Billing(id=customer, shipments=1, items=5)


class SubscriptionEvent(BaseModel):
    subscription_id: UUID


class Subscribed(SubscriptionEvent):
    reader: str


class Opened(SubscriptionEvent):
    pass


class Unsubscribed(SubscriptionEvent):
    pass


class NewsletterSubscription(BaseModel):
    id: UUID
    reader: str = ""
    opens: int = 0


class Subscriptions(MultiStreamProjection[NewsletterSubscription]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(SubscriptionEvent, lambda event: event.subscription_id)

    def should_delete(self, _: Unsubscribed) -> bool:
        return True

    @applies
    def subscribed(self, event: Subscribed, view: NewsletterSubscription) -> None:
        view.reader = event.reader

    @applies
    def opened(self, _: Opened, view: NewsletterSubscription) -> None:
        view.opens += 1


@pytest.mark.baseline(
    f"{EVENTS}.project_events_from_multiple_streams_into_view"
    ".updateonly_event_for_custom_view_projection_should_not_create_new_document"
)
async def test_a_view_that_an_event_deletes(open_store: OpenStore) -> None:
    def register(store: DocumentStore) -> None:
        store.projections.add(Subscriptions(), ProjectionLifecycle.INLINE)

    store: DocumentStore = await open_store(register, tenancy=TenancyStyle.CONJOINED)
    subscription = uuid4()
    async with store.lightweight_session(tenant="a") as session:
        for event, expected in (
            (Subscribed(subscription_id=subscription, reader="John"), 0),
            (Opened(subscription_id=subscription), 1),
            (Unsubscribed(subscription_id=subscription), None),
        ):
            session.events.append(subscription, event)
            await session.save_changes()
            found = await session.load(NewsletterSubscription, subscription)
            assert (found.opens if found else None) == expected


class Owned(BaseModel):
    id: UUID
    tenant: Annotated[str, Metadata.TENANT_ID] = ""
    names: list[str] = []

    @applies
    def joined(self, event: Joined) -> None:
        self.names += event.members


@pytest.mark.baseline(f"{EVENTS}.aggregation_projection_regressions.workaround_IRevisioned_member_realigns_the_select")
async def test_a_projected_document_that_knows_its_tenant(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        lambda store: store.projections.snapshot(Owned, SnapshotLifecycle.INLINE),
        tenancy=TenancyStyle.CONJOINED,
    )
    own = uuid4()
    async with store.lightweight_session(tenant="tenant-a") as session:
        session.events.start_stream(own, Joined(members=["x"]))
        await session.save_changes()
    async with store.query_session(tenant="tenant-a") as query:
        expected = Owned(id=own, tenant="tenant-a", names=["x"])
        assert await query.load(Owned, own) == expected
        assert await query.query(Owned).to_list() == [expected]


class Nameless(BaseModel):
    names: list[str] = []

    @applies
    def joined(self, event: Joined) -> None:
        self.names += event.members


@pytest.mark.baseline(
    f"{EVENTS}.single_tag_projections.an_aggregate_by_tag_document_without_an_identity_member_is_refused"
)
def test_a_snapshot_needs_an_id() -> None:
    store = DocumentStore("", StoreOptions())
    with pytest.raises(ConfigurationError, match="Nameless"):
        store.projections.snapshot(Nameless, SnapshotLifecycle.INLINE)


class Revised(BaseModel):
    id: UUID
    names: list[str] = []
    version: int = 0

    @applies
    def joined(self, event: Joined) -> None:
        self.names += event.members


async def test_the_revision_of_a_snapshot(open_store: OpenStore) -> None:
    """It is always a `bigint`, which .NET accepts for every aggregate, also if it would make an `integer` itself."""
    store: DocumentStore = await open_store(lambda store: store.projections.snapshot(Revised, SnapshotLifecycle.INLINE))
    await store.storage.apply_all_configured_changes_to_database()
    own, schema = uuid4(), store.options.schema
    async with store.lightweight_session() as session:
        kinds = await session.query_rows(
            str,
            t"select data_type::text from information_schema.columns where table_schema = {schema}"
            t" and table_name = 'mt_doc_revised' and column_name = 'mt_version'",
        )
        assert kinds == ["bigint"]
        for name in ("first", "second"):
            session.events.append(own, Joined(members=[name]))
            await session.save_changes()
    async with store.query_session() as query:
        assert await query.load(Revised, own) == Revised(id=own, names=["first", "second"], version=2)
