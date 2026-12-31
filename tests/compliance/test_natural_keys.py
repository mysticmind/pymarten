"""Streams that are found by a name from the business.

Ports ``NaturalKeyCompliance``, ``MappedNaturalKeyCompliance`` and ``NaturalKeyRegistrationCompliance``.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from decimal import Decimal
from typing import Annotated
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, ConfigDict, RootModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    DuplicateNaturalKeyError,
    Event,
    Int64,
    MappedNaturalKey,
    MultiStreamProjection,
    NaturalKey,
    ProjectionLifecycle,
    SchemaMismatchError,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    natural_key_source,
)
from tests.database import MartenDatabases

INLINE, ASYNC = SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC


def ports(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{suite}Compliance.{name}" for name in names))


class OrderNumber(RootModel[str]):
    pass


class Placed(BaseModel):
    number: OrderNumber
    customer: str


class ItemAdded(BaseModel):
    item: str
    price: Decimal


class Renumbered(BaseModel):
    number: OrderNumber


class Completed(BaseModel):
    pass


class InvoiceRaised(BaseModel):
    code: str
    amount: Decimal


class TicketOpened(BaseModel):
    code: str


class TicketCodeMaybeChanged(BaseModel):
    new_code: str | None


class TicketCodeCleared(BaseModel):
    pass


class Order(BaseModel):
    id: UUID
    number: Annotated[OrderNumber, NaturalKey()]
    customer: str = ""
    total: Decimal = Decimal(0)
    complete: bool = False

    @natural_key_source
    @classmethod
    def create(cls, event: Event[Placed]) -> Order:
        return cls(id=event.stream_id, number=event.data.number, customer=event.data.customer)

    @applies
    def on_item(self, event: ItemAdded) -> None:
        self.total += event.price

    @natural_key_source
    @applies
    def on_renumbered(self, event: Renumbered) -> None:
        self.number = event.number

    @applies
    def on_completed(self, _: Completed) -> None:
        self.complete = True


class KeyedOrder(BaseModel):
    id: str
    number: Annotated[OrderNumber, NaturalKey()]
    customer: str = ""
    total: Decimal = Decimal(0)

    @natural_key_source
    @classmethod
    def create(cls, event: Event[Placed]) -> KeyedOrder:
        return cls(id=str(event.stream_id), number=event.data.number, customer=event.data.customer)

    @applies
    def on_item(self, event: ItemAdded) -> None:
        self.total += event.price


class Invoice(BaseModel):
    id: UUID
    code: Annotated[str, NaturalKey()]
    amount: Decimal

    @natural_key_source
    @classmethod
    def create(cls, event: Event[InvoiceRaised]) -> Invoice:
        return cls(id=event.stream_id, code=event.data.code, amount=event.data.amount)


class Ticket(BaseModel):
    id: UUID
    code: Annotated[str | None, NaturalKey()] = None

    @natural_key_source
    @classmethod
    def create(cls, event: Event[TicketOpened]) -> Ticket:
        return cls(id=event.stream_id, code=event.data.code)

    @natural_key_source
    @applies
    def on_maybe_changed(self, event: TicketCodeMaybeChanged) -> None:
        if event.new_code is not None:
            self.code = event.new_code

    @natural_key_source
    @staticmethod
    def code_after(_: TicketCodeCleared) -> str | None:
        return None

    @applies
    def on_cleared(self, _: TicketCodeCleared) -> None:
        self.code = None


class Summary(BaseModel):
    id: UUID
    number: Annotated[OrderNumber | None, MappedNaturalKey(Order)] = None
    invoice_code: Annotated[str | None, MappedNaturalKey(Invoice)] = None
    items: int = 0
    total: Decimal = Decimal(0)

    @applies
    def on_placed(self, event: Placed | Renumbered) -> None:
        self.number = event.number

    @applies
    def on_item(self, event: ItemAdded) -> None:
        self.items += 1
        self.total += event.price

    @applies
    def on_invoice(self, event: InvoiceRaised) -> None:
        self.invoice_code = event.code


type OpenStore = Callable[..., AbstractAsyncContextManager[DocumentStore]]


@pytest.fixture
def open_store(marten_databases: MartenDatabases) -> OpenStore:
    @asynccontextmanager
    async def open_one(
        register: Callable[[DocumentStore], None],
        stream_identity: StreamIdentity = StreamIdentity.GUID,
        tenancy: TenancyStyle = TenancyStyle.SINGLE,
    ) -> AsyncIterator[DocumentStore]:
        options = StoreOptions(
            schema=f"keys_{uuid4().hex}",
            auto_create=AutoCreate.CREATE_OR_UPDATE,
            stream_identity=stream_identity,
            tenancy=tenancy,
        )
        store = DocumentStore(marten_databases.empty(), options)
        register(store)
        async with store:
            yield store

    return open_one


def orders(lifecycle: SnapshotLifecycle = INLINE) -> Callable[[DocumentStore], None]:
    return lambda store: store.projections.snapshot(Order, lifecycle)


def everything(store: DocumentStore) -> None:
    for model in (Order, Invoice, Ticket):
        store.projections.snapshot(model, INLINE)
    store.projections.snapshot(Summary, ASYNC)


@pytest.fixture
async def store(open_store: OpenStore) -> AsyncIterator[DocumentStore]:
    async with open_store(everything) as store:
        yield store


async def place(
    store: DocumentStore, number: OrderNumber, *more: BaseModel, tenant: str | None = None, customer: str = "Alice"
) -> UUID:
    stream_id = uuid4()
    await append(store, stream_id, Placed(number=number, customer=customer), *more, tenant=tenant)
    return stream_id


async def append(store: DocumentStore, stream_id: UUID | str, *events: BaseModel, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()


async def latest[T: BaseModel](
    store: DocumentStore, model: type[T], key: OrderNumber | str | int, tenant: str | None = None
) -> T | None:
    async with store.query_session(tenant=tenant) as session:
        return await session.events.fetch_latest(model, key)


async def id_of(store: DocumentStore, key: OrderNumber, tenant: str | None = None) -> UUID | None:
    order = await latest(store, Order, key, tenant)
    return order.id if order else None


async def rebuild(store: DocumentStore, model: type[BaseModel]) -> None:
    await store.projection_daemon().rebuild(model)


def widget(price: str = "9.99") -> ItemAdded:
    return ItemAdded(item="Widget", price=Decimal(price))


ONE, TWO, THREE = OrderNumber("ORD-1"), OrderNumber("ORD-2"), OrderNumber("ORD-3")


@ports(
    "NaturalKey",
    "fetch_for_writing_existing_stream_by_natural_key",
    "fetch_for_writing_and_append_events_by_natural_key",
    "fetch_latest_by_natural_key",
    "fetch_latest_returns_null_for_nonexistent_natural_key",
)
async def test_a_stream_is_read_and_written_by_its_natural_key(store: DocumentStore) -> None:
    stream_id = await place(store, ONE, widget())
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Order, ONE)
        assert stream.id == stream_id
        assert stream.aggregate is not None
        assert (stream.aggregate.number, stream.aggregate.customer) == (ONE, "Alice")
        stream.append(widget("5.01"), Completed())
        await session.save_changes()
    order = await latest(store, Order, ONE)
    assert order is not None
    assert (order.total, order.complete) == (Decimal(15), True)
    assert await latest(store, Order, TWO) is None


@ports("NaturalKey", "fetch_for_exclusive_writing_by_natural_key")
async def test_a_stream_is_locked_by_its_natural_key(store: DocumentStore) -> None:
    stream_id = await place(store, ONE)
    async with store.lightweight_session() as session, store.lightweight_session() as other:
        stream = await session.events.fetch_for_exclusive_writing(Order, ONE)
        waiting = asyncio.create_task(other.events.fetch_for_exclusive_writing(Order, ONE))
        await asyncio.sleep(0.3)
        assert not waiting.done()
        stream.append(widget())
        await session.save_changes()
        after = await waiting
    assert (after.id, after.starting_version) == (stream_id, 2)
    assert after.aggregate is not None
    assert after.aggregate.total == Decimal("9.99")


async def test_a_key_that_moves_while_waiting_for_the_lock_leads_to_the_other_stream(store: DocumentStore) -> None:
    first = await place(store, ONE)
    async with store.lightweight_session() as session, store.lightweight_session() as other:
        stream = await session.events.fetch_for_exclusive_writing(Order, first)
        waiting = asyncio.create_task(other.events.fetch_for_exclusive_writing(Order, ONE))
        await asyncio.sleep(0.3)
        stream.append(Renumbered(number=TWO))
        second = session.events.start_stream(None, Placed(number=ONE, customer="Bob"))
        await session.save_changes()
        after = await waiting
    assert after.id == second
    assert after.aggregate is not None
    assert after.aggregate.customer == "Bob"


@pytest.mark.compliance(
    "NaturalKeyRegistrationCompliance.a_bare_string_natural_key_on_a_guid_identity_store_is_accepted",
)
@ports("NaturalKey", "natural_key_with_a_primitive_string_key")
async def test_a_key_can_be_a_plain_string(store: DocumentStore) -> None:
    stream_id = uuid4()
    await append(store, stream_id, InvoiceRaised(code="INV-1", amount=Decimal(250)))
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Invoice, "INV-1")
    assert stream.id == stream_id
    invoice = await latest(store, Invoice, "INV-1")
    assert invoice is not None
    assert invoice.amount == 250


@ports(
    "NaturalKey",
    "natural_key_is_mutable_fetch_after_change",
    "renaming_the_natural_key_retires_the_previous_key",
)
async def test_a_key_can_change(store: DocumentStore) -> None:
    stream_id = await place(store, ONE)
    await append(store, stream_id, Renumbered(number=TWO))
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Order, TWO)
    assert stream.id == stream_id
    assert await id_of(store, ONE) is None
    # It is free for another one.
    assert await id_of(store, ONE) != await place(store, ONE)


@ports("NaturalKey", "a_null_from_an_inferred_key_source_keeps_the_key")
async def test_an_event_that_leaves_the_key_empty_does_not_remove_it(store: DocumentStore) -> None:
    stream_id = uuid4()
    await append(store, stream_id, TicketOpened(code="T-1"))
    await append(store, stream_id, TicketCodeMaybeChanged(new_code=None))
    ticket = await latest(store, Ticket, "T-1")
    assert ticket is not None
    assert (ticket.id, ticket.code) == (stream_id, "T-1")
    await append(store, stream_id, TicketCodeMaybeChanged(new_code="T-2"))
    assert await latest(store, Ticket, "T-1") is None
    assert await latest(store, Ticket, "T-2") is not None


@ports("NaturalKey", "a_null_from_an_explicit_key_source_removes_the_key")
async def test_a_method_that_returns_no_key_removes_it(store: DocumentStore) -> None:
    stream_id = uuid4()
    await append(store, stream_id, TicketOpened(code="T-1"))
    await append(store, stream_id, TicketCodeCleared())
    assert await latest(store, Ticket, "T-1") is None
    await append(store, uuid4(), TicketOpened(code="T-1"))


@ports("NaturalKey", "a_second_stream_cannot_claim_a_live_natural_key")
async def test_two_streams_cannot_have_the_same_key(store: DocumentStore) -> None:
    first, second = await place(store, ONE, widget()), uuid4()
    with pytest.raises(DuplicateNaturalKeyError) as caught:
        await append(store, second, Placed(number=ONE, customer="Mallory"))
    error = caught.value
    assert (error.key, error.aggregate_type) == ("ORD-1", Order)
    assert (error.existing_stream_id, error.claiming_stream_id) == (first, second)
    order = await latest(store, Order, ONE)
    assert order is not None
    assert (order.id, order.customer) == (first, "Alice")


@ports("NaturalKey", "an_archived_stream_no_longer_resolves_by_natural_key")
async def test_the_key_of_an_archived_stream_is_free(store: DocumentStore) -> None:
    stream_id = await place(store, ONE)
    async with store.lightweight_session() as session:
        session.events.archive_stream(stream_id)
        await session.save_changes()
    assert await latest(store, Order, ONE) is None
    second = await place(store, ONE)
    assert await id_of(store, ONE) == second


@ports("NaturalKey", "cleaning_the_event_data_clears_the_natural_key_lookup")
async def test_deleting_all_events_frees_all_keys(store: DocumentStore) -> None:
    await place(store, ONE)
    await store.clean.delete_all_event_data()
    assert await latest(store, Order, ONE) is None
    second = await place(store, ONE)
    assert await id_of(store, ONE) == second


@ports(
    "NaturalKey",
    "string_identity_fetch_for_writing_by_natural_key",
    "string_identity_fetch_latest_by_natural_key",
)
async def test_streams_with_string_ids_have_natural_keys_too(open_store: OpenStore) -> None:
    def register(store: DocumentStore) -> None:
        store.projections.snapshot(KeyedOrder, INLINE)

    async with open_store(register, stream_identity=StreamIdentity.STRING) as store:
        await append(store, "order/1", Placed(number=ONE, customer="Iris"), widget())
        async with store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(KeyedOrder, ONE)
            by_id = await session.events.fetch_latest(KeyedOrder, "order/1")
            new = await session.events.fetch_for_writing(KeyedOrder, TWO)
        assert stream.id == "order/1"
        assert stream.aggregate == by_id == await latest(store, KeyedOrder, ONE)
        assert isinstance(new.id, str)


@ports("NaturalKey", "a_tombstoned_streams_natural_key_can_be_claimed_by_a_new_stream")
async def test_the_key_of_a_deleted_stream_is_free(store: DocumentStore) -> None:
    stream_id = await place(store, ONE)
    async with store.lightweight_session() as session:
        session.events.tombstone_stream(stream_id)
        await session.save_changes()
    assert await latest(store, Order, ONE) is None
    second = await place(store, ONE)
    assert await id_of(store, ONE) == second


@ports(
    "NaturalKey",
    "the_natural_key_lookup_is_isolated_by_tenant",
    "under_conjoined_tenancy_a_tombstoned_natural_key_can_be_claimed_and_other_tenants_keep_theirs",
)
async def test_every_tenant_has_keys_of_its_own(open_store: OpenStore) -> None:
    async with open_store(orders(), tenancy=TenancyStyle.CONJOINED) as store:
        acme, globex = [await place(store, ONE, tenant=tenant) for tenant in ("acme", "globex")]
        assert await id_of(store, ONE, "acme") == acme
        assert await id_of(store, ONE, "globex") == globex
        assert await id_of(store, ONE, "initech") is None
        async with store.lightweight_session(tenant="acme") as session:
            session.events.tombstone_stream(acme)
            await session.save_changes()
        assert await id_of(store, ONE, "acme") is None
        assert await id_of(store, ONE, "globex") == globex
        again = await place(store, ONE, tenant="acme")
        assert await id_of(store, ONE, "acme") == again
        # Changing a key leaves those of another tenant's stream with the same id alone.
        await append(store, globex, Placed(number=TWO, customer="Bob"), tenant="acme")
        assert await id_of(store, ONE, "globex") == globex


@ports(
    "NaturalKey",
    "natural_key_resolves_after_a_projection_rebuild",
    "a_renamed_natural_key_resolves_after_a_projection_rebuild",
    "an_archived_stream_does_not_come_back_on_rebuild",
)
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_a_rebuild_finds_the_keys_again(open_store: OpenStore, lifecycle: SnapshotLifecycle) -> None:
    async with open_store(orders(lifecycle)) as store:
        first, archived = await place(store, ONE, widget()), await place(store, THREE)
        await append(store, first, Renumbered(number=TWO))
        async with store.lightweight_session() as session:
            session.events.archive_stream(archived)
            await session.save_changes()
        await _forget_keys(store)
        assert await latest(store, Order, TWO) is None
        await rebuild(store, Order)
        order = await latest(store, Order, TWO)
        assert order is not None
        assert (order.id, order.total) == (first, Decimal("9.99"))
        assert await latest(store, Order, ONE) is None
        assert await latest(store, Order, THREE) is None


async def test_a_rebuild_removes_keys_that_no_event_gives(open_store: OpenStore) -> None:
    async with open_store(orders()) as store:
        stream_id = await place(store, ONE)
        async with store.lightweight_session() as session:
            session.events.archive_stream(stream_id)
            await session.save_changes()
        assert await _count_keys(store) == 1
        await rebuild(store, Order)
        assert await _count_keys(store) == 0


async def _count_keys(store: DocumentStore) -> int:
    async with await psycopg.AsyncConnection.connect(store._conninfo) as connection:
        query = sql.SQL("select from {}.mt_natural_key_order").format(sql.Identifier(store.options.schema))
        return (await connection.execute(query)).rowcount


async def _forget_keys(store: DocumentStore) -> None:
    async with await psycopg.AsyncConnection.connect(store._conninfo) as connection:
        await connection.execute(
            sql.SQL("delete from {}.mt_natural_key_order").format(sql.Identifier(store.options.schema))
        )


async def test_a_rebuild_finds_the_key_in_the_snapshot_of_a_compacted_stream(open_store: OpenStore) -> None:
    async with open_store(orders()) as store:
        stream_id = await place(store, ONE, widget())
        async with store.lightweight_session() as session:
            assert await session.events.compact_stream(Order, stream_id)
            await session.save_changes()
        assert await id_of(store, ONE) == stream_id
        await rebuild(store, Order)
        assert await id_of(store, ONE) == stream_id


async def test_a_rebuild_lets_the_last_of_two_streams_with_one_key_have_it(open_store: OpenStore) -> None:
    async with open_store(orders()) as store:
        await place(store, ONE)
        await _forget_keys(store)
        second = await place(store, ONE)
        await rebuild(store, Order)
        assert await id_of(store, ONE) == second


@ports("NaturalKey", "several_streams_claiming_distinct_keys_in_one_save_all_commit")
async def test_one_save_can_set_many_keys(store: DocumentStore) -> None:
    ids = [uuid4() for _ in range(3)]
    async with store.lightweight_session() as session:
        for stream_id, number in zip(ids, (ONE, TWO, THREE), strict=True):
            session.events.start_stream(stream_id, Placed(number=number, customer="Alice"))
        session.events.append(ids[2], Renumbered(number=OrderNumber("ORD-3b")))
        await session.save_changes()
    assert [await id_of(store, number) for number in (ONE, TWO, OrderNumber("ORD-3b"))] == ids
    assert await id_of(store, THREE) is None


@ports("NaturalKey", "a_duplicate_among_several_claims_in_one_save_is_refused_and_names_both_streams")
async def test_one_duplicate_key_undoes_the_whole_save(store: DocumentStore) -> None:
    first, second = await place(store, ONE), uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(None, Placed(number=TWO, customer="Bob"))
        session.events.start_stream(second, Placed(number=ONE, customer="Mallory"))
        with pytest.raises(DuplicateNaturalKeyError) as caught:
            await session.save_changes()
    assert (caught.value.existing_stream_id, caught.value.claiming_stream_id) == (first, second)
    assert await id_of(store, TWO) is None


@ports(
    "NaturalKey",
    "fetch_for_writing_by_natural_key_at_the_expected_version",
    "fetch_for_writing_by_natural_key_at_a_stale_version_is_a_concurrency_failure",
)
async def test_the_expected_version_is_that_of_the_stream(store: DocumentStore) -> None:
    await place(store, ONE, widget())
    async with store.lightweight_session() as session:
        with pytest.raises(ConcurrencyError, match="'ORD-1'"):
            await session.events.fetch_for_writing(Order, ONE, expected_version=1)
        stream = await session.events.fetch_for_writing(Order, ONE, expected_version=2)
        assert stream.current_version == 2
        with pytest.raises(ConcurrencyError):
            await session.events.fetch_for_writing(Order, TWO, expected_version=1)


@ports(
    "NaturalKey", "fetch_many_for_writing_by_natural_key", "fetch_many_for_writing_by_natural_key_checks_its_arguments"
)
async def test_several_streams_are_fetched_by_their_keys(store: DocumentStore) -> None:
    first, second = await place(store, ONE, widget("10")), await place(store, TWO, widget("20"))
    async with store.lightweight_session() as session:
        streams = await session.events.fetch_many_for_writing(Order, [TWO, ONE])
        assert [stream.id for stream in streams] == [second, first]
        for stream in streams:
            stream.append(widget("5"))
        await session.save_changes()
        assert await session.events.fetch_many_for_writing(Order, []) == []
        with pytest.raises(ValueError, match="more than once"):
            await session.events.fetch_many_for_writing(Order, [ONE, ONE])
    assert [order and order.total for order in (await latest(store, Order, ONE), await latest(store, Order, TWO))] == [
        15,
        25,
    ]


async def test_a_new_key_starts_a_stream(store: DocumentStore) -> None:
    async with store.lightweight_session() as session, session.events.write_to_aggregate(Order, ONE) as stream:
        assert stream.aggregate is None
        stream.append(Placed(number=ONE, customer="Alice"))
    assert await id_of(store, ONE) == stream.id


async def test_keys_are_found_in_a_batch(store: DocumentStore) -> None:
    stream_id = await place(store, ONE)
    async with store.query_session() as session:
        order, summary, missing = await session.batch(
            session.events.fetch_latest(Order, ONE),
            session.events.fetch_latest(Summary, ONE),
            session.events.fetch_latest(Order, TWO),
        )
    assert order is not None
    assert summary is not None
    assert order.id == summary.id == stream_id
    assert missing is None


@ports(
    "MappedNaturalKey",
    "fetch_latest_async_aggregate_by_mapped_key",
    "fetch_latest_returns_null_for_a_nonexistent_mapped_key",
    "fetch_for_writing_async_aggregate_by_mapped_key_and_append",
    "a_mapped_key_follows_a_rename_by_the_owner",
    "each_mapped_key_resolves_through_its_own_source",
    "a_mapped_key_resolves_the_stored_snapshot_after_a_rebuild",
)
@ports(
    "NaturalKeyRegistration",
    "a_nullable_mapped_key_resolves_through_an_owner_that_declares_the_key",
)
async def test_an_aggregate_can_use_the_keys_of_others(store: DocumentStore) -> None:
    stream_id = await place(store, ONE, widget("10"), InvoiceRaised(code="INV-1", amount=Decimal(10)))
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Summary, ONE)
        assert stream.aggregate is not None
        assert stream.aggregate.items == 1
        stream.append(widget("2.50"))
        await session.save_changes()
    expected = Summary(id=stream_id, number=ONE, invoice_code="INV-1", items=2, total=Decimal("12.50"))
    assert await latest(store, Summary, ONE) == expected
    assert await latest(store, Summary, "INV-1") == expected
    assert await latest(store, Summary, TWO) is None
    await append(store, stream_id, Renumbered(number=TWO))
    assert await latest(store, Summary, ONE) is None
    await rebuild(store, Summary)
    summary = await latest(store, Summary, TWO)
    assert summary is not None
    assert (summary.id, summary.number) == (stream_id, TWO)


@ports("MappedNaturalKey", "a_mapped_key_is_isolated_by_tenant")
async def test_mapped_keys_belong_to_a_tenant(open_store: OpenStore) -> None:
    async with open_store(everything, tenancy=TenancyStyle.CONJOINED) as store:
        acme = await place(store, ONE, widget("1"), tenant="acme")
        globex = await place(store, ONE, widget("2"), tenant="globex")
        for tenant, stream_id, total in (("acme", acme, Decimal(1)), ("globex", globex, Decimal(2))):
            summary = await latest(store, Summary, ONE, tenant)
            assert summary is not None
            assert (summary.id, summary.total) == (stream_id, total)


class Numbered(BaseModel):
    """A key with no type of its own, and events it cannot be read from directly."""

    id: UUID
    number: Annotated[Int64 | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def on_added(self, event: ItemAdded) -> None:
        self.number = int(event.price)


async def test_the_method_is_tried_out_if_the_event_does_not_show_the_key(open_store: OpenStore) -> None:
    async with open_store(lambda store: store.projections.snapshot(Numbered, INLINE)) as store:
        stream_id = uuid4()
        await append(store, stream_id, widget(str(2**40)))
        found = await latest(store, Numbered, 2**40)
        assert found is not None
        assert found.id == stream_id
        # Zero is a key like any other.
        await append(store, stream_id, widget("0"))
        assert await latest(store, Numbered, 0) is not None


class Shipment(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: UUID
    number: Annotated[OrderNumber | None, NaturalKey()] = None
    past: tuple[OrderNumber, ...] = ()


class Swapped(BaseModel):
    old: OrderNumber
    new: OrderNumber


class ShipmentProjection(SingleStreamProjection[Shipment]):
    @natural_key_source
    @applies
    def on_placed(self, event: Placed, shipment: Shipment) -> Shipment:
        return shipment.model_copy(update={"number": event.number})

    @natural_key_source
    @applies
    def on_swapped(self, event: Event[Swapped], shipment: Shipment) -> Shipment:
        return shipment.model_copy(update={"number": event.data.new, "past": (*shipment.past, event.data.old)})

    @natural_key_source
    def number_after(self, event: Renumbered | Completed) -> OrderNumber | None:
        return event.number if isinstance(event, Renumbered) else None


@pytest.mark.parametrize("lifecycle", list(ProjectionLifecycle))
async def test_a_projection_class_can_set_the_key(open_store: OpenStore, lifecycle: ProjectionLifecycle) -> None:
    async with open_store(lambda store: store.projections.add(ShipmentProjection(), lifecycle)) as store:
        stream_id = uuid4()
        await append(store, stream_id, Placed(number=ONE, customer="Alice"))
        assert await latest(store, Shipment, ONE) == Shipment(id=stream_id, number=ONE)
        await append(store, stream_id, Swapped(old=ONE, new=TWO))
        assert await latest(store, Shipment, TWO) == Shipment(id=stream_id, number=TWO, past=(ONE,))
        await append(store, stream_id, Renumbered(number=THREE))
        assert await latest(store, Shipment, THREE) is not None
        await append(store, stream_id, Completed())
        assert await latest(store, Shipment, THREE) is None


async def test_the_table_is_part_of_the_schema(marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.empty()
    options = StoreOptions(schema=f"keys_{uuid4().hex}")
    store = DocumentStore(conninfo, options)
    everything(store)
    migration = await store.storage.create_migration()
    assert "mt_natural_key_order" in migration.update_sql
    await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()
    async with store:
        await place(store, ONE)
        assert await latest(store, Order, ONE) is not None


async def test_a_missing_table_is_reported(marten_databases: MartenDatabases) -> None:
    store = DocumentStore(marten_databases.for_options(StoreOptions()))
    store.projections.snapshot(Order, INLINE)
    async with store:
        with pytest.raises(SchemaMismatchError, match="has no table mt_natural_key_order"):
            await latest(store, Order, ONE)


# What can go wrong when an aggregate is registered.


class TwoOwnedKeys(BaseModel):
    id: UUID
    number: Annotated[OrderNumber, NaturalKey()]
    other: Annotated[str, NaturalKey()]

    @natural_key_source
    @applies
    def on_placed(self, event: Placed) -> None:
        self.number = event.number


class TwoKeysOfOneType(BaseModel):
    id: UUID
    number: Annotated[OrderNumber, NaturalKey()]
    mapped: Annotated[OrderNumber | None, MappedNaturalKey(Order)]

    @natural_key_source
    @applies
    def on_placed(self, event: Placed) -> None:
        self.number = event.number


class GuidKey(BaseModel):
    id: UUID
    key: Annotated[UUID, NaturalKey()]

    @applies
    def on_placed(self, event: Placed) -> None: ...


class SourceWithoutEvent(BaseModel):
    id: UUID
    number: Annotated[OrderNumber | None, NaturalKey()] = None

    @natural_key_source
    @staticmethod
    def reset() -> OrderNumber | None: ...

    @applies
    def on_placed(self, event: Placed) -> None: ...


class KeyNeverSet(BaseModel):
    id: UUID
    number: Annotated[OrderNumber | None, NaturalKey()] = None

    @applies
    def on_placed(self, event: Placed) -> None: ...


class MappedOnlyWithSource(BaseModel):
    id: UUID
    number: Annotated[OrderNumber | None, MappedNaturalKey(Order)] = None

    @natural_key_source
    @applies
    def on_placed(self, event: Placed) -> None: ...


class MappedToUnregistered(BaseModel):
    id: UUID
    number: Annotated[OrderNumber | None, MappedNaturalKey(Ticket)] = None

    @applies
    def on_placed(self, event: Placed) -> None: ...


class MappedToOwnerWithoutKey(BaseModel):
    id: UUID
    number: Annotated[OrderNumber | None, MappedNaturalKey(Plain)] = None

    @applies
    def on_placed(self, event: Placed) -> None: ...


class MappedToAnotherType(BaseModel):
    id: UUID
    number: Annotated[int | None, MappedNaturalKey(Order)] = None

    @applies
    def on_placed(self, event: Placed) -> None: ...


class TwoSources(BaseModel):
    id: UUID
    number: Annotated[OrderNumber | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def on_placed(self, event: Placed) -> None: ...

    @natural_key_source
    @staticmethod
    def key_of(event: Placed) -> OrderNumber:
        return event.number


class WrongResult(BaseModel):
    id: UUID
    number: Annotated[OrderNumber | None, NaturalKey()] = None

    @natural_key_source
    @staticmethod
    def key_of(event: Placed) -> str:
        return event.customer

    @applies
    def on_placed(self, event: Placed) -> None: ...


class CannotBeEmpty(BaseModel):
    id: UUID
    number: Annotated[str, NaturalKey()]
    customer: str

    @natural_key_source
    @applies
    def on_placed(self, event: Placed) -> None: ...


class Unfinished(BaseModel):
    id: UUID
    number: Annotated[OrderNumber | None, NaturalKey] = None

    @applies
    def on_placed(self, event: Placed) -> None: ...


class Plain(BaseModel):
    id: UUID

    @natural_key_source
    @applies
    def on_placed(self, event: Placed) -> None: ...


class WithoutKey(BaseModel):
    id: UUID

    @applies
    def on_placed(self, event: Placed) -> None: ...


@ports(
    "NaturalKeyRegistration",
    "two_owned_keys_are_refused",
    "two_keys_of_one_type_are_refused",
    "a_key_type_that_cannot_be_stored_is_refused",
    "a_source_without_an_event_is_refused",
    "a_key_no_event_sets_is_refused",
    "a_source_on_an_aggregate_with_only_mapped_keys_is_refused",
    "a_mapped_key_whose_owner_is_not_registered_is_refused",
    "a_mapped_key_of_another_type_than_the_owners_is_refused",
)
@pytest.mark.parametrize(
    ("model", "problem"),
    [
        (TwoOwnedKeys, "not both number and other"),
        (TwoKeysOfOneType, "both a OrderNumber"),
        (GuidKey, "must be an int or a str"),
        (SourceWithoutEvent, "must take one event"),
        (KeyNeverSet, "no event sets"),
        (MappedOnlyWithSource, "only has mapped natural keys"),
        (MappedToUnregistered, "register the projection of Ticket before"),
        (MappedToAnotherType, "is a int, but the natural key of Order is a OrderNumber"),
        (TwoSources, "two sources"),
        (WrongResult, "must return a OrderNumber"),
        (CannotBeEmpty, "customer of the aggregate have no default"),
        (Unfinished, r"write NaturalKey\(\) instead"),
        (Plain, "has no natural key"),
    ],
)
def test_mistakes_are_found_at_registration(model: type[BaseModel], problem: str) -> None:
    store = DocumentStore("")
    store.projections.snapshot(Order, INLINE)
    with pytest.raises(ConfigurationError, match=problem):
        store.projections.snapshot(model, INLINE)


@ports("NaturalKeyRegistration", "a_mapped_key_whose_owner_has_no_key_is_refused")
def test_a_key_cannot_be_mapped_to_an_aggregate_without_one() -> None:
    class Mapped(BaseModel):
        id: UUID
        number: Annotated[OrderNumber | None, MappedNaturalKey(WithoutKey)] = None

        @applies
        def on_placed(self, event: Placed) -> None: ...

    store = DocumentStore("")
    store.projections.snapshot(WithoutKey, INLINE)
    with pytest.raises(ConfigurationError, match="WithoutKey has no NaturalKey"):
        store.projections.snapshot(Mapped, ASYNC)


@ports(
    "NaturalKeyRegistration",
    "an_owned_key_declared_nullable_is_fetched_by_its_underlying_type",
    "a_mapped_key_resolves_through_an_owner_that_declares_the_key_nullable",
)
async def test_keys_that_can_be_empty_are_the_same_keys(open_store: OpenStore) -> None:
    class View(BaseModel):
        id: UUID
        number: Annotated[OrderNumber, MappedNaturalKey(ShipmentProjection)]

        @classmethod
        def create(cls, event: Event[Placed]) -> View:
            return cls(id=event.stream_id, number=event.data.number)

    def register(store: DocumentStore) -> None:
        store.projections.add(ShipmentProjection(), ProjectionLifecycle.INLINE)
        store.projections.snapshot(View, ASYNC)

    async with open_store(register) as store:
        stream_id = uuid4()
        await append(store, stream_id, Placed(number=ONE, customer="Alice"))
        view = await latest(store, View, ONE)
        assert view is not None
        assert view.id == stream_id


def test_only_a_stream_of_its_own_gives_an_aggregate_a_natural_key() -> None:
    class Totals(MultiStreamProjection[Order]):
        @applies
        def on_item(self, event: ItemAdded, order: Order) -> None: ...

        @natural_key_source
        def key_of(self, event: ItemAdded) -> OrderNumber | None: ...

    store = DocumentStore("")
    with pytest.raises(ConfigurationError, match="many streams"):
        store.projections.add(Totals(), ProjectionLifecycle.INLINE)
    composite = store.projections.composite("Orders")
    with pytest.raises(ConfigurationError, match="cannot be a part of Orders"):
        composite.snapshot(Order)


@pytest.mark.compliance(
    "NaturalKeyRegistrationCompliance.a_natural_key_of_the_stream_identity_type_is_refused",
)
def test_a_plain_string_is_a_stream_id_if_those_are_strings() -> None:
    class Bill(BaseModel):
        id: str
        code: Annotated[str, NaturalKey()]

        @natural_key_source
        @staticmethod
        def code_of(event: InvoiceRaised) -> str:
            return event.code

        @applies
        def on_raised(self, event: InvoiceRaised) -> None: ...

    store = DocumentStore("", StoreOptions(stream_identity=StreamIdentity.STRING))
    with pytest.raises(ConfigurationError, match="cannot be told from a stream id"):
        store.projections.snapshot(Bill, INLINE)


async def test_other_values_do_not_name_a_stream(store: DocumentStore) -> None:
    session: DocumentSession
    async with store.lightweight_session() as session:
        for reference in ("ORD-1", 7, None):
            with pytest.raises(ConfigurationError, match="must be a UUID"):
                await session.events.fetch_latest(Order, reference)  # type: ignore[arg-type]
