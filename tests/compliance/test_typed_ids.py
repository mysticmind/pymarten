"""Ports ``StrongTypedDocumentIdCompliance``, ``StrongTypedIdentityCompliance`` and ``DateOnlyIdDocumentCompliance``."""

from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from enum import IntEnum
from typing import Any, NewType
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    Event,
    EventGrouping,
    Index,
    Int64,
    MultiStreamProjection,
    ParkedOutcome,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from tests.compliance.widgets import persist
from tests.database import MartenDatabases
from tests.loose import fields


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"StrongTypedDocumentIdCompliance.{name}" for name in names))


def days(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DateOnlyIdDocumentCompliance.{name}" for name in names))


def aggregates(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"StrongTypedIdentityCompliance.{name}" for name in names))


class BillNumber(RootModel[int], frozen=True):
    pass


class ParcelNumber(RootModel[Int64], frozen=True):
    pass


class VoucherCode(RootModel[str], frozen=True):
    pass


class CouponCode(RootModel[UUID], frozen=True):
    pass


class LedgerDay(RootModel[date], frozen=True):
    pass


class Bill(BaseModel):
    id: BillNumber = BillNumber(0)
    text: str = ""


class Parcel(BaseModel):
    id: ParcelNumber | None = None
    text: str = ""


class Voucher(BaseModel):
    id: VoucherCode
    text: str = ""


class Coupon(BaseModel):
    id: CouponCode | None = None
    text: str = ""


class DayLedger(BaseModel):
    id: LedgerDay
    text: str = ""


class DailyTotal(BaseModel):
    id: date
    amount: Decimal = Decimal(0)
    orders: int = 0


KINDS: list[tuple[Any, Any, Any]] = [
    (Bill, BillNumber(424242), BillNumber(987654)),
    (Parcel, ParcelNumber(5_000_000_000), ParcelNumber(987654)),
    (Voucher, VoucherCode("it's 100%"), VoucherCode("missing")),
    (Coupon, CouponCode(uuid4()), CouponCode(uuid4())),
    (DayLedger, LedgerDay(date(2026, 12, 20)), LedgerDay(date(2026, 12, 21))),
    (DailyTotal, date(2026, 12, 17), date(2026, 12, 18)),
]


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        yield store


@ports("an_int_backed_identity_left_at_default_is_assigned", "a_long_backed_identity_left_at_default_is_assigned")
async def test_ids_are_assigned(store: DocumentStore) -> None:
    bills, parcels, coupons = [[model() for _ in range(5)] for model in (Bill, Parcel, Coupon)]
    async with store.lightweight_session() as session:
        session.store(*bills, *parcels, *coupons)
        assert all(isinstance(coupon.id, CouponCode) for coupon in coupons)
        await session.save_changes()
    for documents, kind in ((bills, BillNumber), (parcels, ParcelNumber), (coupons, CouponCode)):
        ids = {document.id for document in documents}
        assert len(ids) == 5
        assert all(type(each) is kind for each in ids)
    assert Bill().id not in {bill.id for bill in bills}


@ports(
    "an_assigned_numeric_identity_is_kept",
    "load_by_each_backing",
    "load_of_a_missing_identity_returns_null",
    "insert_with_each_backing",
    "update_with_each_backing",
    "delete_by_document_with_each_backing",
    "check_exists_with_each_backing",
    "the_identity_in_a_where_clause",
    "the_identity_in_a_select",
)
@days("a_document_keyed_by_a_day_round_trips", "a_document_keyed_by_a_day_is_deleted")
@days("a_document_keyed_by_a_strong_typed_day_round_trips", "storing_the_same_day_again_updates_the_one_document")
@pytest.mark.compliance(
    "DocumentLoadAndStoreCompliance.store_and_load_by_strong_typed_identity",
    "DocumentLoadAndStoreCompliance.load_returns_null_for_a_missing_strong_typed_identity",
)
@pytest.mark.parametrize(("model", "given", "missing"), KINDS)
async def test_each_kind_of_id(store: DocumentStore, model: Any, given: Any, missing: Any) -> None:  # noqa: ANN401
    m, document, other = fields(model), model(id=given), model(id=missing)
    async with store.lightweight_session() as session:
        session.insert(document, other)
        await session.save_changes()
        assert document.id == given
        session.delete(other)
        await session.save_changes()
        assert await session.load(model, missing) is None
        assert not await session.check_exists(model, missing)
        assert await session.check_exists(model, given)
        assert await session.metadata_for(document) is not None

        loaded = await session.load(model, given)
        assert loaded == document
        assert type(loaded.id) is type(given)
        for text, save in (("updated", session.update), ("stored", session.store)):
            if "text" in model.model_fields:
                document.text = text
            save(document)
            await session.save_changes()
            assert await session.load_many(model, [given, missing]) == [document]

        assert await session.query(model).where(m.id == given).to_list() == [document]
        assert await session.query(model).where(m.id != given).to_list() == []
        assert await session.query(model).where(m.id.in_([given, missing])).select(m.id).to_list() == [given]
        session.patch(model, given)
        session.delete(model, given)
        await session.save_changes()
        assert await session.query(model).count() == 0


@ports("an_int_backed_identity_in_a_captured_collection", "a_string_backed_identity_in_a_captured_collection")
@ports("the_identity_in_an_order_by")
async def test_queries(store: DocumentStore) -> None:
    b, p, v = fields(Bill), fields(Parcel), fields(Voucher)
    await persist(store, *(Bill(id=BillNumber(n), text=f"C{n}") for n in (30, 10, 20)))
    await persist(store, *(Parcel(id=ParcelNumber(n)) for n in (300, 100, 200)))
    await persist(store, *(Voucher(id=VoucherCode(f"v{n}")) for n in range(4)))
    async with store.query_session() as session:
        wanted = [BillNumber(10), BillNumber(30)]
        assert await session.query(Bill).where(b.id.in_(wanted)).order_by(b.id).select(b.text).to_list() == [
            "C10",
            "C30",
        ]
        assert await session.query(Bill).order_by(b.id).select(b.id).limit(2).to_list() == [
            BillNumber(10),
            BillNumber(20),
        ]
        assert await session.query(Bill).where(b.id > BillNumber(10)).count() == 2
        found = await session.query(Parcel).order_by(p.id.desc()).select(p.id).to_list()
        assert [each.root for each in found] == [300, 200, 100]
        codes = [VoucherCode("v1"), VoucherCode("v2")]
        assert await session.query(Voucher).where(v.id.in_(codes)).count() == 2
        assert await session.query(Voucher).where(v.id.startswith("v")).count() == 4


@ports(
    "loading_an_int_backed_document_by_the_wrong_type_is_refused",
    "loading_by_a_guid_or_another_wrapper_is_refused",
)
async def test_other_ids_are_refused(store: DocumentStore) -> None:
    wrong: list[tuple[Any, Any]] = [
        *((Bill, value) for value in (1, "something", ParcelNumber(1), VoucherCode("text"))),
        *((Parcel, value) for value in (uuid4(), 1)),
        *((Voucher, value) for value in ("text", CouponCode(uuid4()))),
        *(
            (DailyTotal, value)
            for value in (datetime(2026, 1, 1, tzinfo=UTC), LedgerDay(date(2026, 1, 1)), "2026-01-01")
        ),
    ]
    async with store.lightweight_session() as session:
        for model, value in wrong:
            with pytest.raises(ConfigurationError, match="is not an id of"):
                await session.load(model, value)
            with pytest.raises(ConfigurationError, match="is not an id of"):
                session.delete(model, value)
        with pytest.raises(ConfigurationError, match="needs an id"):
            session.store(DailyTotal(id=date.min))
        with pytest.raises(ConfigurationError, match="needs an id"):
            session.store(Voucher(id=VoucherCode("")))


@days("a_week_of_days_is_queried_by_range_in_date_order", "written_under_one_culture_and_read_under_another")
async def test_days_in_order(store: DocumentStore) -> None:
    monday, d = date(2025, 6, 2), fields(DailyTotal)
    await persist(store, *(DailyTotal(id=monday + timedelta(n), orders=n + 1) for n in (3, -1, 0, 7, 6)))
    async with store.query_session() as session:
        week = session.query(DailyTotal).where(d.id >= monday, d.id < monday + timedelta(7)).order_by(d.id)
        assert await week.select(d.orders).to_list() == [1, 4, 7]
        assert "->>" not in (await week.to_command()).sql.partition("where")[2]


class Grade(IntEnum):
    LOW = 0
    HIGH = 1


class Rating(RootModel[Grade], frozen=True):
    pass


class Moment(RootModel[datetime], frozen=True):
    pass


Shelf = NewType("Shelf", str)
BoxId = NewType("BoxId", UUID)


class Box(BaseModel):
    """Has value types in other places than its id."""

    id: BoxId
    coupon: CouponCode
    bill: BillNumber | None = None
    rating: Rating = Rating(Grade.LOW)
    opened: Moment = Moment(datetime(2026, 1, 1, tzinfo=UTC))
    shelf: Shelf = Shelf("a")
    codes: list[VoucherCode] = []
    counts: dict[BillNumber, int] = {}


async def test_value_types_elsewhere(store: DocumentStore) -> None:
    store.documents.register(Box, duplicated=["coupon", "rating", "opened"], indexes=[Index("bill")])
    b, code, later = fields(Box), CouponCode(uuid4()), Moment(datetime(2026, 6, 1, tzinfo=UTC))
    box = Box(
        id=BoxId(uuid4()),
        coupon=code,
        bill=BillNumber(5),
        rating=Rating(Grade.HIGH),
        opened=later,
        codes=[VoucherCode("x"), VoucherCode("y")],
        counts={BillNumber(7): 1},
    )
    await persist(store, box, Box(id=BoxId(uuid4()), coupon=CouponCode(uuid4())))
    async with store.lightweight_session() as session:
        assert await session.load(Box, box.id) == box
        conditions: list[Any] = [
            b.coupon == code,
            b.bill == BillNumber(5),
            b.bill > BillNumber(4),
            b.rating == Rating(Grade.HIGH),
            b.opened > Moment(datetime(2026, 2, 1, tzinfo=UTC)),
            b.codes.contains(VoucherCode("x")),
            b.codes.any(lambda each: each == VoucherCode("y")),
            b.counts[BillNumber(7)] == 1,
            b.counts.has_key(BillNumber(7)),
        ]
        found = [[each.id for each in await session.query(Box).where(c).to_list()] for c in conditions]
        assert found == [[box.id]] * len(conditions)
        chosen = session.query(Box).where(b.id == box.id)
        assert await chosen.select(b.coupon, b.rating, b.opened, b.codes, b.shelf).one() == (
            code,
            box.rating,
            later,
            box.codes,
            "a",
        )
        new = CouponCode(uuid4())
        patch = session.patch(Box, box.id).set(b.coupon, new).append(b.codes, VoucherCode("z")).increment(b.bill, 2)
        patch.remove_where(b.codes, lambda each: each == VoucherCode("x")).increment(b.counts[BillNumber(7)])
        await session.save_changes()
        changed = await session.query(Box).where(b.coupon == new).one()
        assert changed == box.model_copy(
            update={
                "coupon": new,
                "bill": BillNumber(7),
                "codes": [VoucherCode("y"), VoucherCode("z")],
                "counts": {BillNumber(7): 2},
            }
        )


class PaymentRaised(BaseModel):
    amount: Decimal


class PaymentSettled(BaseModel):
    amount: Decimal
    day: date = date(2026, 12, 27)


class PaymentId(RootModel[UUID], frozen=True):
    pass


class PaymentKey(RootModel[str], frozen=True):
    pass


class _Payment(BaseModel):
    outstanding: Decimal = Decimal(0)

    @applies
    def raised(self, event: PaymentRaised) -> None:
        self.outstanding += event.amount

    @applies
    def settled(self, event: PaymentSettled) -> None:
        self.outstanding -= event.amount


class Payment(_Payment):
    id: PaymentId


class KeyedPayment(_Payment):
    id: PaymentKey = PaymentKey("")

    @classmethod
    def create(cls, event: Event[PaymentRaised]) -> KeyedPayment:
        return cls(outstanding=event.data.amount)


@pytest.mark.compliance(
    "StrongTypedIdentityCompliance.fetch_for_exclusive_writing_by_the_strong_typed_id_itself",
    "StrongTypedIdentityCompliance.fetch_for_writing_an_unknown_strong_typed_id_itself_yields_an_empty_handle",
    "StrongTypedIdentityCompliance.fetch_for_writing_by_a_string_backed_strong_typed_id_itself",
    "StrongTypedIdentityCompliance.fetch_for_writing_by_the_strong_typed_id_itself",
    "StrongTypedIdentityCompliance.fetch_for_writing_by_the_strong_typed_id_itself_and_an_expected_version",
    "StrongTypedIdentityCompliance.fetch_latest_on_an_inline_strong_typed_id_aggregate",
    "StrongTypedIdentityCompliance.project_latest_on_an_inline_strong_typed_id_aggregate_stores_the_committed_state",
)
@aggregates(
    "live_aggregation_hydrates_the_strong_typed_id",
    "an_inline_snapshot_persists_and_reads_back_by_the_strong_typed_id",
    "fetch_for_writing_by_the_strong_typed_id",
    "appending_through_a_strong_typed_write_handle_advances_the_aggregate",
    "fetch_for_exclusive_writing_by_the_strong_typed_id",
    "fetch_for_writing_an_unknown_strong_typed_id_yields_an_empty_handle",
    "an_async_snapshot_persists_with_the_strong_typed_id",
    "fetch_for_writing_by_strong_typed_id_under_every_lifecycle",
    "a_string_backed_strong_typed_id_hydrates_from_a_live_fold",
    "a_string_backed_inline_snapshot_reads_back_by_the_strong_typed_id",
    "fetch_for_writing_by_a_string_backed_strong_typed_id",
    "the_two_backings_do_not_collide_on_identity",
)
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC])
@pytest.mark.parametrize("identity", StreamIdentity)
@pytest.mark.parametrize("remembers", [False, True])
async def test_aggregates(
    marten_databases: MartenDatabases, identity: StreamIdentity, lifecycle: SnapshotLifecycle | None, *, remembers: bool
) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, stream_identity=identity)
    guid = identity is StreamIdentity.GUID
    model: Any = Payment if guid else KeyedPayment
    kind = PaymentId if guid else PaymentKey
    streams: list[Any] = [uuid4(), uuid4()] if guid else ["it's/1", "2"]
    async with DocumentStore(marten_databases.new(options), options) as store:
        if lifecycle is not None:
            store.projections.snapshot(model, lifecycle)
        async with store.lightweight_session() as session:
            for number, stream_id in enumerate(streams):
                events = [PaymentRaised(amount=Decimal(100 + number)), PaymentSettled(amount=Decimal(40))]
                session.events.start_stream(stream_id, *events, aggregate=model)
            await session.save_changes()
        if lifecycle is SnapshotLifecycle.ASYNC:
            await store.projection_daemon().catch_up()
        async with store.lightweight_session() as session:
            for number, stream_id in enumerate(streams):
                expected = model(id=kind(stream_id), outstanding=Decimal(60 + number))
                assert await session.events.fetch_latest(model, stream_id) == expected
                assert await session.events.fetch_latest(model, kind(stream_id)) == expected
                assert await session.events.aggregate_stream(model, stream_id) == expected
                if lifecycle is not None:
                    assert await session.load(model, kind(stream_id)) == expected
            stream = await session.events.fetch_for_writing(model, streams[0])
            assert stream.aggregate is not None
            assert stream.aggregate.id == kind(streams[0])
            stream.append(PaymentSettled(amount=Decimal(25)))
            await session.save_changes()
            locked = await session.events.fetch_for_exclusive_writing(model, streams[0])
            assert locked.aggregate is not None
            assert (locked.aggregate.id, locked.aggregate.outstanding) == (kind(streams[0]), 35)
            unknown: Any = uuid4() if guid else "unknown"
            for reference in (unknown, kind(unknown)):
                empty = await session.events.fetch_for_writing(model, reference)
                assert (empty.aggregate, empty.current_version) == (None, 0)
        async with store.identity_session() if remembers else store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(model, kind(streams[1]), expected_version=2)
            assert stream.aggregate is not None
            assert (stream.aggregate.id, stream.aggregate.outstanding) == (kind(streams[1]), 61)
            stream.append(PaymentSettled(amount=Decimal(11)))
            for reference in (streams[1], kind(streams[1])):
                projected = await session.events.project_latest(model, reference)
                assert projected == model(id=kind(streams[1]), outstanding=Decimal(50))
            await session.save_changes()
        async with store.lightweight_session() as session:
            with pytest.raises(ConcurrencyError):
                await session.events.fetch_for_writing(model, kind(streams[1]), expected_version=2)
            locked = await session.events.fetch_for_exclusive_writing(model, kind(streams[1]))
            assert locked.aggregate is not None
            assert locked.aggregate.outstanding == 50
            assert await session.events.fetch_latest(model, streams[1]) == locked.aggregate


class LedgerOfDay(BaseModel):
    id: LedgerDay
    settled: Decimal = Decimal(0)


class Ledgers(MultiStreamProjection[LedgerOfDay]):
    @applies
    def settle(self, event: PaymentSettled, ledger: LedgerOfDay) -> None:
        ledger.settled += event.amount

    def __init__(self) -> None:
        super().__init__()
        self.identity(PaymentSettled, lambda event: LedgerDay(event.day))


async def test_documents_of_many_streams(store: DocumentStore) -> None:
    store.projections.add(Ledgers(), ProjectionLifecycle.INLINE)
    async with store.lightweight_session() as session:
        for amount in (1, 2):
            session.events.start_stream(uuid4(), PaymentSettled(amount=Decimal(amount)))
            await session.save_changes()
        day = LedgerDay(date(2026, 12, 27))
        assert await session.load(LedgerOfDay, day) == LedgerOfDay(id=day, settled=Decimal(3))


def test_plain_and_typed_ids_are_the_same_document() -> None:
    groups, day = EventGrouping(), date(2026, 1, 1)
    groups.add_event(day, PaymentSettled(amount=Decimal(1)))
    groups.add_event(LedgerDay(day), PaymentSettled(amount=Decimal(1)))
    assert [(key, len(events)) for key, events in groups] == [(day, 2)]


class PaymentFailed(BaseModel):
    pass


class FragilePayment(Payment):
    @applies
    def failed(self, _: PaymentFailed) -> None:
        raise ValueError("no money")


@pytest.mark.compliance("ParkedIdentityCompliance.a_parked_identity_replays_by_the_value_its_row_was_read_with")
async def test_a_parked_document_is_named_by_either_id(store: DocumentStore) -> None:
    store.projections.snapshot(FragilePayment, SnapshotLifecycle.ASYNC)
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, PaymentRaised(amount=Decimal(1)), PaymentFailed())
        await session.save_changes()
    daemon = store.projection_daemon()
    await daemon.catch_up()
    [parked] = await daemon.parked_identities(FragilePayment)
    for reference in (parked.identity, stream_id, PaymentId(stream_id)):
        result = await daemon.replay_parked_identity(FragilePayment, reference)
        assert (result.identity, result.outcome) == (parked.identity, ParkedOutcome.FAILED_AGAIN)
