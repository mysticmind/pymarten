"""Samples for the pages about events."""

from collections.abc import AsyncIterator, Sequence
from contextlib import aclosing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any
from uuid import UUID, uuid7

import pytest
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    AggregateKey,
    Archived,
    ArchivedStreamError,
    CachedAggregate,
    Compacted,
    ConcurrencyError,
    DocumentSession,
    DocumentStore,
    DuplicateNaturalKeyError,
    Event,
    EventBinarySerializer,
    EventPosition,
    MappedNaturalKey,
    Metadata,
    NaturalKey,
    NewEvent,
    NewStream,
    RecentlyUsedAggregates,
    RewriteProgress,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    StreamState,
    applies,
    asc,
    binary_event,
    desc,
    fields,
    natural_key_source,
    nested_event_alias,
)


# region sample_event_types
class OrderPlaced(BaseModel):
    customer: str
    lines: dict[str, int]


class OrderPaid(BaseModel):
    amount: int


class OrderShipped(BaseModel):
    carrier: str


class OrderCancelled(BaseModel):
    reason: str


type OrderEvent = OrderPlaced | OrderPaid | OrderShipped | OrderCancelled
# endregion


# region sample_decider_state
class Order(BaseModel, frozen=True):
    id: UUID
    customer: str
    paid: int = 0
    carrier: str | None = None

    @classmethod
    def evolve(cls, order: Order | None, event: Event[OrderEvent]) -> Order | None:
        match event.data:
            case OrderPlaced(customer=customer):
                return cls(id=event.stream_id, customer=customer)
            case OrderPaid(amount=amount) if order:
                return order.model_copy(update={"paid": order.paid + amount})
            case OrderShipped(carrier=carrier) if order:
                return order.model_copy(update={"carrier": carrier})
            case OrderCancelled():
                return None  # There is no such order any more.
        return order


# endregion


# region sample_decider_commands
class PlaceOrder(BaseModel):
    customer: str
    lines: dict[str, int]


class ShipOrder(BaseModel):
    carrier: str


class PayAndShip(BaseModel):
    amount: int
    carrier: str


class RefusedError(Exception):
    pass


# endregion


# region sample_deciders
def place(command: PlaceOrder, order: Order | None) -> OrderPlaced:
    if order is not None:
        raise RefusedError("this order was placed before")
    if not command.lines:
        raise RefusedError("an order needs at least one line")
    return OrderPlaced(customer=command.customer, lines=command.lines)


def ship(command: ShipOrder, order: Order | None) -> OrderShipped | None:
    if order is None:
        raise RefusedError("there is no such order")
    if order.carrier is not None:
        return None  # It is on its way already.
    if not order.paid:
        raise RefusedError("it is not paid")
    return OrderShipped(carrier=command.carrier)


# endregion


# region sample_decider_several_events
def pay_and_ship(command: PayAndShip, order: Order | None) -> list[OrderPaid | OrderShipped]:
    if order is None:
        raise RefusedError("there is no such order")
    return [OrderPaid(amount=command.amount), OrderShipped(carrier=command.carrier)]


# endregion


# region sample_decider_tests
ORDER = Order(id=uuid7(), customer="Alice", paid=20)


def test_a_paid_order_is_shipped() -> None:
    assert ship(ShipOrder(carrier="DHL"), ORDER) == OrderShipped(carrier="DHL")


def test_an_unpaid_order_is_not_shipped() -> None:
    with pytest.raises(RefusedError):
        ship(ShipOrder(carrier="DHL"), ORDER.model_copy(update={"paid": 0}))


# endregion


@pytest.fixture
async def store(dsn: str, options: StoreOptions) -> AsyncIterator[DocumentStore]:
    store = DocumentStore(dsn, options)
    store.events.register(OrderPlaced, OrderPaid, OrderShipped, OrderCancelled, Archived)
    async with store:
        yield store


async def _place(store: DocumentStore, *more: BaseModel) -> UUID:
    order_id = uuid7()
    async with store.lightweight_session() as session:
        session.events.start_stream(order_id, OrderPlaced(customer="Alice", lines={"tea": 2}), *more, aggregate=Order)
        await session.save_changes()
    return order_id


async def test_deciders(store: DocumentStore) -> None:
    # region sample_store_decide
    order_id = uuid7()
    await store.decide(Order, order_id, place, PlaceOrder(customer="Alice", lines={"tea": 2}))
    stream = await store.decide(Order, order_id, pay_and_ship, PayAndShip(amount=20, carrier="DHL"))
    assert stream.current_version == 3
    # endregion

    # region sample_store_decide_version
    # The version that the user has seen on the screen. If there is a newer one, this fails with ConcurrencyError.
    await store.decide(Order, order_id, ship, ShipOrder(carrier="DHL"), expected_version=3)
    # endregion
    with pytest.raises(ConcurrencyError):
        await store.decide(Order, order_id, ship, ShipOrder(carrier="DHL"), expected_version=2)

    # region sample_session_decide
    class Receipt(BaseModel):
        id: UUID
        carrier: str

    order_id = uuid7()
    async with store.lightweight_session() as session:
        await session.events.decide(Order, order_id, place, PlaceOrder(customer="Bob", lines={"tea": 1}))
        session.store(Receipt(id=order_id, carrier="DHL"))
        await session.save_changes()  # one transaction
    # endregion


async def test_appending(store: DocumentStore) -> None:
    # region sample_start_stream
    async with store.lightweight_session() as session:
        order_id = uuid7()
        session.events.start_stream(order_id, OrderPlaced(customer="Alice", lines={"tea": 2}), aggregate=Order)
        generated = session.events.start_stream(None, OrderPlaced(customer="Bob", lines={"cup": 1}))
        await session.save_changes()
    # endregion

    # region sample_append
    async with store.lightweight_session() as session:
        session.events.append(order_id, OrderPaid(amount=20), OrderShipped(carrier="DHL"))
        await session.save_changes()
    # endregion

    # region sample_fetch_for_writing
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Order, order_id)
        if stream.aggregate is not None and stream.aggregate.paid < 30:
            stream.append(OrderPaid(amount=30 - stream.aggregate.paid))
        await session.save_changes()  # ConcurrencyError if anybody else has changed the stream
        # endregion

        # region sample_fast_forward
        stream.fast_forward()
        stream.append(OrderPaid(amount=5))
        await session.save_changes()
        # endregion
        assert stream.current_version == 5

        # region sample_always_enforce_consistency
        stream = await session.events.fetch_for_writing(Order, order_id, expected_version=5)
        stream.always_enforce_consistency = True  # Also check the version if there is nothing to append.
        await session.save_changes()
        # endregion

    # region sample_write_to_aggregate
    async with (
        store.lightweight_session() as session,
        session.events.write_to_aggregate(Order, order_id) as stream,
    ):
        stream.append(OrderPaid(amount=1))
    # endregion

    # region sample_exclusive_writing
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_exclusive_writing(Order, order_id)  # Others have to wait now.
        stream.append(OrderPaid(amount=1))
        await session.save_changes()

    async with (
        store.lightweight_session() as session,
        session.events.write_exclusively_to_aggregate(Order, order_id) as stream,
    ):
        stream.append(OrderPaid(amount=1))
    # endregion

    # region sample_fetch_many_for_writing
    async with store.lightweight_session() as session:
        first, second = await session.events.fetch_many_for_writing(Order, [order_id, generated])
        first.append(OrderPaid(amount=-5))
        second.append(OrderPaid(amount=5))
        await session.save_changes()
    # endregion


async def test_new_events(store: DocumentStore) -> None:
    order_id = await _place(store)
    # region sample_new_event
    async with store.lightweight_session() as session:
        paid = NewEvent(OrderPaid(amount=20), timestamp=datetime(2020, 5, 1, tzinfo=UTC), headers={"source": "import"})
        session.events.append(order_id, paid)
        await session.save_changes()
    # endregion


async def test_metadata(dsn: str, options: StoreOptions) -> None:
    # region sample_event_metadata
    options = replace(options, event_metadata=True)  # or only some: frozenset({Metadata.CORRELATION_ID})
    store = DocumentStore(dsn, options)
    async with store, store.lightweight_session() as session:
        session.metadata.correlation_id = "request-17"
        session.metadata.causation_id = "command-4"
        session.metadata.last_modified_by = "alice"
        session.metadata.headers["source"] = "shop"
        order_id = session.events.start_stream(None, OrderPlaced(customer="Alice", lines={}))
        await session.save_changes()

        [event] = await session.events.fetch_stream(order_id)
        print(event.sequence, event.version, event.timestamp, event.user_name, event.correlation_id, event.headers)
    # endregion
    assert (event.user_name, event.headers) == ("alice", {"source": "shop"})
    assert Metadata.CORRELATION_ID in options.recorded_event_metadata


async def test_reading(store: DocumentStore) -> None:
    order_id = await _place(store, OrderPaid(amount=20), OrderShipped(carrier="DHL"))
    yesterday = datetime.now(UTC) - timedelta(days=1)
    async with store.query_session() as session:
        # region sample_fetch_stream
        events = await session.events.fetch_stream(order_id)
        early = await session.events.fetch_stream(order_id, version=2)
        later = await session.events.fetch_stream(order_id, from_version=3)
        before = await session.events.fetch_stream(order_id, timestamp=yesterday)
        # endregion
        assert [len(each) for each in (events, early, later, before)] == [3, 2, 1, 0]

        # region sample_fetch_stream_state
        state = await session.events.fetch_stream_state(order_id)
        assert state is not None
        print(state.version, state.created, state.last_timestamp, state.is_archived)
        # endregion

        # region sample_load_event
        event = await session.events.load(events[0].id, OrderPlaced)
        # endregion
        assert event == events[0]

        # region sample_aggregate_stream
        order = await session.events.aggregate_stream(Order, order_id)
        as_it_was = await session.events.aggregate_stream(Order, order_id, version=2)
        yesterdays = await session.events.aggregate_stream(Order, order_id, timestamp=yesterday)
        # endregion
        assert order is not None
        assert as_it_was is not None
        assert yesterdays is None
        # region sample_aggregate_stream_from
        order = await session.events.aggregate_stream(Order, order_id, state=as_it_was, from_version=3)
        # endregion
        assert order is not None
        assert order.carrier == "DHL"

        # region sample_fetch_latest
        latest = await session.events.fetch_latest(Order, order_id)
        text = await session.events.fetch_latest_json(Order, order_id)
        # endregion
        assert latest == order
        assert text is not None

        # region sample_query_events
        e = fields(Event)
        recent = (
            await session.events.query_all_raw_events()
            .where(e.timestamp > yesterday, e.stream_id == order_id)
            .of_types(OrderPaid, OrderShipped)
            .order_by(desc(e.sequence))
            .to_page(1, size=50)
        )
        # endregion
        assert recent.total == 2

        # region sample_query_event_data
        s = fields(OrderShipped)
        with_dhl = await session.events.query_raw_event_data_only(OrderShipped).where(s.carrier == "DHL").to_list()
        # endregion
        assert with_dhl == [OrderShipped(carrier="DHL")]

        # region sample_query_stream_states
        t = fields(StreamState)
        long = await session.events.query_stream_states().where(t.version >= 3).order_by(asc(t.created)).to_list()
        # endregion
        assert [each.id for each in long] == [order_id]

        # region sample_aggregate_query
        orders = session.events.query_all_raw_events().where(e.stream_id == order_id)
        combined = await orders.aggregate_to(Order)
        # endregion
        assert combined == order

        # region sample_step_through
        for step in await session.events.step_through(Order, events):
            print(step.event.type_name, step.before, step.after, step.error)
        # endregion


async def test_deleted_aggregate(store: DocumentStore) -> None:
    order_id = await _place(store, OrderCancelled(reason="too late"))
    async with store.query_session() as session:
        # region sample_last_known
        assert await session.events.aggregate_stream(Order, order_id) is None
        cancelled = await session.events.aggregate_stream_to_last_known(Order, order_id)
        # endregion
        assert cancelled is not None


async def test_project_latest(store: DocumentStore) -> None:
    order_id = await _place(store)

    # region sample_project_latest
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Order, order_id)
        stream.append(OrderPaid(amount=20))
        preview = await session.events.project_latest(Order, order_id)  # with the pending event
        exact = await session.events.project_latest_for_commit(Order, order_id)  # also with its metadata
        await session.save_changes()
    # endregion
    assert preview == exact
    assert preview is not None
    assert preview.paid == 20


async def test_pending_streams(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        # region sample_pending_streams
        session.events.append(uuid7(), OrderPaid(amount=20))
        for pending in session.pending_streams:
            print(pending.stream_id, [event.data for event in pending.events])
        await session.save_changes()

        position = session.last_appended_position
        assert position is not None
        header = str(position)  # for a response, so that the next request can wait for projections
        assert EventPosition.parse(header) == position
        # endregion


async def test_archiving(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    store.projections.snapshot(Order, SnapshotLifecycle.INLINE)
    async with store:
        await _archive(store)


async def _archive(store: DocumentStore) -> None:
    order_id = await _place(store)
    # region sample_archive_stream
    async with store.lightweight_session() as session:
        session.events.archive_stream(order_id)
        await session.save_changes()
        # endregion
        assert await session.events.fetch_stream(order_id) == []
        session.events.append(order_id, OrderPaid(amount=1))
        with pytest.raises(ArchivedStreamError):
            await session.save_changes()
        session.eject_all_pending_changes()

        # region sample_query_archived
        await session.events.query_all_raw_events().include_archived().to_list()
        await session.events.query_all_raw_events().only_archived().to_list()
        # endregion

        # region sample_unarchive_stream
        session.events.unarchive_stream(order_id)
        await session.save_changes()
        # endregion

        # region sample_archived_event
        session.events.append(order_id, OrderShipped(carrier="DHL"), Archived(reason="done"))
        await session.save_changes()
        # endregion
        state = await session.events.fetch_stream_state(order_id)
        assert state is not None
        assert state.is_archived

        # region sample_tombstone_stream
        session.events.tombstone_stream(order_id)
        await session.save_changes()
        # endregion
        assert await session.events.fetch_stream_state(order_id) is None


class OldEvents(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    stream: UUID
    events: list[dict[str, Any]]


async def test_compacting(store: DocumentStore) -> None:
    order_id = await _place(store, *(OrderPaid(amount=1) for _ in range(9)))

    # region sample_compact_stream
    async def keep(session: DocumentSession, events: Sequence[Event[Any]]) -> None:
        session.store(OldEvents(stream=order_id, events=[event.data.model_dump() for event in events]))

    async with store.lightweight_session() as session:
        await session.events.compact_stream(Order, order_id, version=8, archive=keep)
        await session.save_changes()

        events = await session.events.fetch_stream(order_id)
        assert [type(event.data) for event in events] == [Compacted[Order], OrderPaid, OrderPaid]
        # endregion
        order = await session.events.aggregate_stream(Order, order_id)
        assert order is not None
        assert order.paid == 9


async def test_changing_history(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)

    # region sample_masking_rule
    def forget_customer(event: OrderPlaced) -> None:
        event.customer = "****"

    store.events.add_masking_rule(OrderPlaced, forget_customer)
    # endregion
    store.projections.snapshot(Order, SnapshotLifecycle.INLINE)
    async with store:
        order_id = await _place(store, OrderPaid(amount=1), OrderPaid(amount=1))
        # region sample_apply_masking
        e = fields(Event)
        await store.apply_event_data_masking(e.stream_id == order_id, headers={"masked": "case-17"})
        # endregion
        async with store.lightweight_session() as session:
            events = await session.events.fetch_stream(order_id)
            assert events[0].data.customer == "****"

            # region sample_overwrite_event
            wrong = events[1]
            session.events.overwrite_event(replace(wrong, data=OrderPaid(amount=20)))
            await session.save_changes()
            # endregion
            # region sample_replace_event
            session.events.completely_replace_event(events[2].sequence, OrderCancelled(reason="fraud"))
            await session.save_changes()
            # endregion
            # region sample_skip_events
            await store.mark_events_as_skipped([events[2].sequence])
            await store.rebuild_single_stream(Order, order_id)
            # endregion
            order = await session.events.aggregate_stream(Order, order_id)
            assert order is not None
            assert order.paid == 20

        # region sample_rewrite_events
        async def report(progress: RewriteProgress) -> None:
            print(progress.visited, progress.rewritten, progress.cursor)  # pass the cursor as resume_from to go on

        await store.rewrite_stored_events(OrderPlaced, dry_run=True)
        await store.rewrite_stored_events(
            transforms={OrderPaid: lambda paid: OrderPaid(amount=paid.amount * 100)}, on_progress=report
        )
        # endregion


# region sample_natural_key
class OrderNumber(RootModel[str], frozen=True):
    pass


class Placed(BaseModel):
    number: OrderNumber
    customer: str


class Renumbered(BaseModel):
    number: OrderNumber


class NumberedOrder(BaseModel):
    id: UUID
    number: Annotated[OrderNumber, NaturalKey()]
    customer: str

    @natural_key_source
    @classmethod
    def create(cls, event: Event[Placed]) -> NumberedOrder:
        return cls(id=event.stream_id, number=event.data.number, customer=event.data.customer)

    @natural_key_source
    @applies
    def on_renumbered(self, event: Renumbered) -> None:
        self.number = event.number


# endregion


# region sample_mapped_natural_key
class OrderSummary(BaseModel):
    id: UUID
    number: Annotated[OrderNumber, MappedNaturalKey(NumberedOrder)]

    @classmethod
    def create(cls, event: Event[Placed]) -> OrderSummary:
        return cls(id=event.stream_id, number=event.data.number)


# endregion


async def test_natural_keys(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_use_natural_key
    store.projections.snapshot(NumberedOrder, SnapshotLifecycle.INLINE)
    store.projections.snapshot(OrderSummary, SnapshotLifecycle.INLINE)
    async with store, store.lightweight_session() as session:
        session.events.start_stream(uuid7(), Placed(number=OrderNumber("A-17"), customer="Alice"))
        await session.save_changes()

        order = await session.events.fetch_latest(NumberedOrder, OrderNumber("A-17"))
        stream = await session.events.fetch_for_writing(NumberedOrder, OrderNumber("A-17"))
        stream.append(Renumbered(number=OrderNumber("B-17")))
        await session.save_changes()
        # endregion
        assert order is not None
        session.events.start_stream(uuid7(), Placed(number=OrderNumber("B-17"), customer="Bob"))
        with pytest.raises(DuplicateNaturalKeyError):
            await session.save_changes()


async def test_string_streams(dsn: str, options: StoreOptions) -> None:
    # region sample_string_streams
    store = DocumentStore(dsn, replace(options, stream_identity=StreamIdentity.STRING))
    async with store, store.lightweight_session() as session:
        session.events.append("order-17", OrderPaid(amount=20))
        await session.save_changes()
    # endregion


# region sample_nested_events
class UserEvents:
    class Created(BaseModel):
        name: str


class TeamEvents:
    class Created(BaseModel):
        title: str


# endregion


# region sample_old_event
class ShippedV1(BaseModel):
    company: str


# endregion


async def test_versioning(dsn: str, options: StoreOptions) -> None:
    async with DocumentStore(dsn, options) as old, old.lightweight_session() as session:
        order_id = session.events.start_stream(None, ShippedV1(company="DHL"))
        await session.save_changes()

    store = DocumentStore(dsn, options)
    # region sample_upcast
    store.events.upcast(ShippedV1, OrderShipped, lambda old: OrderShipped(carrier=old.company))
    # endregion
    async with store, store.query_session() as session:
        assert [e.data for e in await session.events.fetch_stream(order_id)] == [OrderShipped(carrier="DHL")]

    by_name = DocumentStore(dsn, options)
    # region sample_upcast_json
    by_name.events.upcast("shipped_v1", OrderShipped, lambda old: OrderShipped(carrier=old["Company"]))
    # endregion
    async with by_name, by_name.query_session() as session:
        assert [e.data for e in await session.events.fetch_stream(order_id)] == [OrderShipped(carrier="DHL")]


def test_event_names(options: StoreOptions) -> None:
    # region sample_event_names
    store = DocumentStore("dbname=shop", replace(options, event_names=nested_event_alias))
    store.events.register(UserEvents.Created, TeamEvents.Created)
    store.events.register_as("order_dispatched", OrderShipped, dotnet_type="Shop.OrderDispatched, Shop")

    assert store.events.alias_for(UserEvents.Created) == "user_events.created"
    assert store.events.alias_for(OrderShipped) == "order_dispatched"
    # endregion


# region sample_binary_serializer
class CompactJson(EventBinarySerializer):
    """In practice, use MessagePack, Protocol Buffers or the like."""

    def serialize(self, data: BaseModel) -> bytes:
        return data.model_dump_json().encode()

    def deserialize[E: BaseModel](self, event_type: type[E], data: bytes) -> E:
        return event_type.model_validate_json(data)


@binary_event
class Measured(BaseModel):
    value: float


# endregion


async def test_binary_events(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_use_binary_serializer
    store.events.default_binary_serializer = CompactJson()  # for classes with @binary_event
    store.events.use_binary_serializer(OrderPaid, CompactJson())  # for one that you name
    # endregion
    async with store, store.lightweight_session() as session:
        stream_id = session.events.start_stream(None, Measured(value=1.5), OrderPaid(amount=3))
        await session.save_changes()
        events = await session.events.fetch_stream(stream_id)
        assert [event.data for event in events] == [Measured(value=1.5), OrderPaid(amount=3)]


async def test_bulk(store: DocumentStore, dsn: str) -> None:
    # region sample_bulk_insert_streams
    streams = (
        NewStream(events=[OrderPlaced(customer=f"Customer {number}", lines={}), OrderPaid(amount=number)])
        for number in range(1000)
    )
    count = await store.bulk_insert_streams(streams)
    # endregion
    assert count == 2000

    old_store = store
    async with DocumentStore(dsn, replace(store.options, schema="copy")) as new_store:
        # region sample_import_events
        async with old_store.query_session() as session:
            states = session.events.query_stream_states().stream()
            events = session.events.query_all_raw_events().include_archived().include_tags().stream()
            async with aclosing(states), aclosing(events):
                await new_store.import_events(states, events, keep_sequences=True)
        # endregion
        assert (await new_store.fetch_event_store_statistics()).event_count == 2000


async def test_statistics(store: DocumentStore) -> None:
    await _place(store)
    # region sample_event_statistics
    size = await store.fetch_event_store_statistics()
    print(size.event_count, size.stream_count, size.event_sequence_number)

    for stats in await store.fetch_stream_stats(at_least=[100, 1000], longest=3):
        print(stats.alias, stats.stream_count, stats.average_version, stats.max_version, stats.at_least, stats.longest)

    usage = await store.describe_event_store()
    print(usage.event_types, usage.projections)
    # endregion
    assert size.event_count == 1


# region sample_aggregate_write_cache
class CacheWithoutVips(RecentlyUsedAggregates):
    def store(self, key: AggregateKey, cached: CachedAggregate) -> None:
        if key.tenant_id != "vip":
            super().store(key, cached)


# endregion


async def test_write_cache(dsn: str, options: StoreOptions) -> None:
    # region sample_cache_for_writing
    store = DocumentStore(dsn, replace(options, aggregate_write_cache=CacheWithoutVips(size=5000)))
    store.events.cache_for_writing(Order)
    # endregion
    async with store:
        order_id = uuid7()
        await store.decide(Order, order_id, place, PlaceOrder(customer="Alice", lines={"tea": 2}))
        await store.decide(Order, order_id, pay_and_ship, PayAndShip(amount=20, carrier="DHL"))


async def test_event_store_options(dsn: str, options: StoreOptions) -> None:
    # region sample_event_store_options
    options = replace(
        options,
        event_schema="history",
        index_event_types=True,  # if projections or queries look for few of many types
        mandatory_stream_types=True,  # every start_stream needs an aggregate
        unique_event_ids=True,
        partition_archived_streams=True,
    )
    # endregion
    store = DocumentStore(dsn, options)
    store.events.register(OrderPlaced)
    async with store:
        await _place(store)
