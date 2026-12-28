"""Ports ``UpcastingCompliance``: old events are read as the types that replaced them."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, create_model

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    EventProjection,
    ProjectionLifecycle,
    SerializationError,
    SnapshotLifecycle,
    StoreOptions,
    applies,
    projects,
)
from tests.database import MartenDatabases
from tests.loose import fields


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"UpcastingCompliance.{name}" for name in names))


class CartOpened(BaseModel):
    cart_id: UUID
    client_id: UUID


class CouponClipped(BaseModel):
    cart_id: UUID
    percent: int


class GiftNoted(BaseModel):
    cart_id: UUID
    note: str


class CartInitialized(BaseModel):
    cart_id: UUID
    client_id: UUID
    status: str


class DiscountApplied(BaseModel):
    cart_id: UUID
    fraction: float


class GiftRecorded(BaseModel):
    cart_id: UUID
    note: str
    length: int


class CartSummary(BaseModel):
    id: UUID
    client_id: UUID
    status: str
    discount: float = 0
    gifts: int = 0

    @classmethod
    def create(cls, event: Event[CartInitialized]) -> CartSummary:
        return cls(id=UUID(str(event.stream_id)), client_id=event.data.client_id, status=event.data.status)

    @applies
    def discounted(self, event: DiscountApplied) -> None:
        self.discount = event.fraction

    @applies
    def gift(self, _: GiftRecorded) -> None:
        self.gifts += 1


async def record_gift(old: GiftNoted) -> GiftRecorded:
    return GiftRecorded(cart_id=old.cart_id, note=old.note, length=len(old.note))


def upcast(store: DocumentStore) -> None:
    store.events.upcast(
        CartOpened,
        CartInitialized,
        lambda old: CartInitialized(cart_id=old.cart_id, client_id=old.client_id, status="Opened"),
    )
    store.events.upcast(
        "coupon_clipped",
        DiscountApplied,
        lambda old: DiscountApplied(cart_id=old["CartId"], fraction=old["Percent"] / 100),
    )
    store.events.upcast(GiftNoted, GiftRecorded, record_gift)
    store.projections.snapshot(CartSummary, SnapshotLifecycle.ASYNC)


type Open = Callable[..., Awaitable[DocumentStore]]


@pytest.fixture
async def opened(marten_databases: MartenDatabases) -> AsyncIterator[Open]:
    """Opens stores for the same new database."""
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    async with AsyncExitStack() as stack:

        async def open_store(configure: Callable[[DocumentStore], None] = upcast) -> DocumentStore:
            store = DocumentStore(conninfo, options)
            configure(store)
            return await stack.enter_async_context(store)

        yield open_store


async def append(open_store: Open, *events: BaseModel) -> UUID:
    """Append with a store that only knows the old types."""
    return await append_to(await open_store(lambda _: None), *events)


async def append_to(store: DocumentStore, *events: BaseModel) -> UUID:
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, *events)
        await session.save_changes()
    return stream_id


@ports(
    "an_event_stored_under_the_old_name_deserializes_as_the_new_type",
    "a_raw_json_transformation_upcasts_without_the_old_clr_type",
    "an_async_only_upcast_applies_on_the_async_read_path",
)
async def test_every_way_to_read(opened: Open) -> None:
    cart, client = uuid4(), uuid4()
    stream_id = await append(
        opened,
        CartOpened(cart_id=cart, client_id=client),
        CouponClipped(cart_id=cart, percent=25),
        GiftNoted(cart_id=cart, note="happy birthday"),
    )
    expected = [
        CartInitialized(cart_id=cart, client_id=client, status="Opened"),
        DiscountApplied(cart_id=cart, fraction=0.25),
        GiftRecorded(cart_id=cart, note="happy birthday", length=14),
    ]
    store, e = await opened(), fields(Event)
    async with store.query_session() as session:
        events = await session.events.fetch_stream(stream_id)
        assert [event.data for event in events] == expected
        assert [event.type_name for event in events] == ["cart_opened", "coupon_clipped", "gift_noted"]
        assert await session.events.load(events[0].id, CartInitialized) == events[0]
        assert await session.events.query_all_raw_events().to_list() == events
        assert await session.events.query_all_raw_events().order_by(e.sequence).select(e.type_name).to_list() == [
            event.type_name for event in events
        ]


@ports("upcasting_applies_in_live_aggregation", "upcasting_applies_in_fetch_for_writing")
async def test_aggregates(opened: Open) -> None:
    cart, client = uuid4(), uuid4()
    stream_id = await append(
        opened, CartOpened(cart_id=cart, client_id=client), CouponClipped(cart_id=cart, percent=40)
    )
    store = await opened()
    async with store.lightweight_session() as session:
        assert await session.events.aggregate_stream(CartSummary, stream_id) == CartSummary(
            id=stream_id, client_id=client, status="Opened", discount=0.4
        )
        stream = await session.events.fetch_for_writing(CartSummary, stream_id)
        assert stream.aggregate is not None
        assert stream.aggregate.discount == 0.4
        stream.append(DiscountApplied(cart_id=cart, fraction=0.1))
        await session.save_changes()
        summary = await session.events.aggregate_stream(CartSummary, stream_id)
        assert summary is not None
        assert summary.discount == 0.1


@ports("upcasting_applies_in_async_daemon_projections")
async def test_async_projections(opened: Open) -> None:
    cart, client = uuid4(), uuid4()
    stream_id = await append(
        opened,
        CartOpened(cart_id=cart, client_id=client),
        GiftNoted(cart_id=cart, note="bow"),
        CouponClipped(cart_id=cart, percent=15),
    )
    store = await opened()
    await store.projection_daemon().catch_up()
    expected = CartSummary(id=stream_id, client_id=client, status="Opened", discount=0.15, gifts=1)
    async with store.query_session() as session:
        assert await session.load(CartSummary, stream_id) == expected
    await store.projection_daemon().rebuild_identity(CartSummary, stream_id)
    async with store.query_session() as session:
        assert await session.load(CartSummary, stream_id) == expected


@ports("a_typed_append_of_the_old_event_type_does_not_shadow_the_upcaster")
async def test_appending_the_old_type(opened: Open) -> None:
    store = await opened()
    stream_id = await append_to(store, CartOpened(cart_id=uuid4(), client_id=uuid4()))
    async with store.query_session() as session:
        [event] = await session.events.fetch_stream(stream_id)
        assert isinstance(event.data, CartInitialized)


async def test_two_versions_with_the_same_name(opened: Open) -> None:
    old: Any = create_model("OrderPlaced", total=int)
    new: Any = create_model("OrderPlaced", total=int, currency=str)

    def configure(store: DocumentStore) -> None:
        store.events.register_as("order_placed_v2", new)
        store.events.upcast(old, new, lambda event: new(total=event.total, currency="USD"))

    stream_id = await append(opened, old(total=5))
    store = await opened(configure)
    async with store.lightweight_session() as session:
        session.events.append(stream_id, new(total=6, currency="EUR"))
        await session.save_changes()
        events = await session.events.fetch_stream(stream_id)
        assert [event.data for event in events] == [new(total=5, currency="USD"), new(total=6, currency="EUR")]
        assert [event.type_name for event in events] == ["order_placed", "order_placed_v2"]

    def forget_the_name(store: DocumentStore) -> None:
        store.events.upcast(old, new, lambda event: new(total=event.total, currency="USD"))

    store = await opened(forget_the_name)
    with pytest.raises(ConfigurationError, match="so OrderPlaced needs another name"):
        await append_to(store, new(total=6, currency="EUR"))


async def test_another_stored_name(opened: Open) -> None:
    def before(store: DocumentStore) -> None:
        store.events.register_as("trolley_opened", CartOpened)

    def after(store: DocumentStore) -> None:
        store.events.upcast(
            CartOpened,
            CartInitialized,
            lambda old: CartInitialized(cart_id=old.cart_id, client_id=old.client_id, status="Opened"),
            alias="trolley_opened",
        )

    stream_id = await append_to(await opened(before), CartOpened(cart_id=uuid4(), client_id=uuid4()))
    async with (await opened(after)).query_session() as session:
        [event] = await session.events.fetch_stream(stream_id)
        assert isinstance(event.data, CartInitialized)


@pytest.mark.parametrize(
    ("transform", "message"),
    [(lambda old: old["Missing"], "failed: KeyError"), (lambda old: old, "returned {")],
)
async def test_failures(opened: Open, transform: Callable[[Any], Any], message: str) -> None:
    stream_id = await append(opened, CouponClipped(cart_id=uuid4(), percent=5))
    store = await opened(lambda store: store.events.upcast("coupon_clipped", DiscountApplied, transform))
    async with store.query_session() as session:
        with pytest.raises(SerializationError, match=message):
            await session.events.fetch_stream(stream_id)


async def test_event_projections(opened: Open) -> None:
    class Discount(BaseModel):
        id: UUID
        fraction: float

    class Discounts(EventProjection):
        @projects
        def applied(self, event: Event[DiscountApplied]) -> Discount:
            return Discount(id=event.id, fraction=event.data.fraction)

    def configure(store: DocumentStore) -> None:
        upcast(store)
        store.projections.add(Discounts(), ProjectionLifecycle.ASYNC)

    await append(opened, CouponClipped(cart_id=uuid4(), percent=50))
    store = await opened(configure)
    await store.projection_daemon().catch_up()
    async with store.query_session() as session:
        assert [discount.fraction for discount in await session.query(Discount).to_list()] == [0.5]


async def test_mistakes(opened: Open) -> None:
    store = await opened()
    with pytest.raises(ConfigurationError, match="already an upcast for event type 'cart_opened'"):
        store.events.upcast("cart_opened", CartInitialized, lambda _: CartInitialized.model_construct())
    store.events.register(GiftRecorded)
    with pytest.raises(ConfigurationError, match="already registered as GiftRecorded"):
        store.events.upcast("gift_recorded", CartInitialized, lambda _: CartInitialized.model_construct())
