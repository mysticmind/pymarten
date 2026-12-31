"""Conditions on fields that have one of several types."""

from collections.abc import AsyncIterator, Callable
from decimal import Decimal
from typing import Annotated, Any, Literal
from uuid import uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Casing,
    ConfigurationError,
    DocumentStore,
    EnumStorage,
    JsonOptions,
    StoreOptions,
)
from tests.database import MartenDatabases
from tests.loose import fields

UNIONS = "LinqTests.union_member_linq_tests"


class Card(BaseModel):
    last4: str
    limits: list[int] = []


class Cash(BaseModel):
    amount: Decimal


class Sent(BaseModel):
    """Has all that `Cash` has."""

    amount: Decimal
    reason: str


class Circle(BaseModel):
    kind: Literal["circle", "round"] = "circle"
    size: int


class Square(BaseModel):
    kind: Literal["square"] = "square"
    size: int


class Holder(BaseModel):
    shape: Annotated[Circle | Square, Field(discriminator="kind")]


class Bill(BaseModel):
    id: int
    payment: Card | Cash | Sent | None = None
    code: int | str | bool | list[int] | None = None
    shape: Annotated[Circle | Square, Field(discriminator="kind")] | None = None
    shapes: list[Circle | Square] = []
    holder: Holder | None = None
    alike: int | float = 0


BILLS = [
    Bill(id=1, payment=Card(last4="1234", limits=[5, 6]), code=5, shape=Circle(size=1), shapes=[Circle(size=9)]),
    Bill(id=2, payment=Cash(amount=Decimal(100)), code="5", shape=Square(size=2), shapes=[Square(size=9)]),
    Bill(id=3, payment=Sent(amount=Decimal(70), reason="gift"), code=True, holder=Holder(shape=Square(size=7))),
    Bill(id=4, payment=Cash(amount=Decimal(3)), code=[1, 2], shape=Circle(kind="round", size=3)),
    Bill(id=5),
]
b = fields(Bill)


@pytest.fixture(params=[JsonOptions(), JsonOptions(casing=Casing.CAMEL, enums=EnumStorage.STRING)])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"unions_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=request.param)
    async with DocumentStore(marten_databases.empty(), options) as store:
        async with store.lightweight_session() as session:
            session.store(*BILLS)
            await session.save_changes()
        yield store


@pytest.mark.compliance(
    "LinqWhereCompliance.a_document_with_a_union_member_round_trips",
    "LinqWhereCompliance.a_type_test_finds_the_documents_holding_that_case",
    "LinqWhereCompliance.the_default_union_is_a_null_test",
    "LinqWhereCompliance.a_case_member_is_compared_and_matches_only_while_the_union_holds_that_case",
    "LinqWhereCompliance.a_primitive_case_is_compared_through_its_cast",
    "LinqWhereCompliance.a_nullable_union_member_is_tested_through_its_value",
    "LinqWhereCompliance.one_case_whose_shape_contains_the_other_is_told_apart_by_what_it_lacks",
)
@pytest.mark.baseline(
    f"{UNIONS}.type_test_on_an_object_case",
    f"{UNIONS}.the_documents_read_back_with_their_cases",
    f"{UNIONS}.a_member_of_a_case",
    f"{UNIONS}.a_case_member_is_only_read_while_the_union_holds_that_case",
    f"{UNIONS}.a_primitive_case",
    f"{UNIONS}.the_default_union",
    f"{UNIONS}.a_nullable_union_and_a_nested_one",
    f"{UNIONS}.one_case_whose_shape_contains_the_other",
    f"{UNIONS}.the_case_shapes_come_from_the_serializer_options",
)
async def test_conditions(store: DocumentStore) -> None:
    async with store.query_session() as session:
        assert await session.query(Bill).order_by(b.id).to_list() == BILLS

        async def find(condition: Any) -> list[int]:  # noqa: ANN401
            return await session.query(Bill).where(condition).order_by(b.id).select(b.id).to_list()

        for condition, expected in (
            (b.payment.is_type(Card), [1]),
            (~b.payment.is_type(Card), [2, 3, 4, 5]),
            (b.payment.is_type(Cash), [2, 4]),
            (b.payment.is_type(Sent), [3]),
            (b.payment == None, [5]),  # noqa: E711
            (b.payment != None, [1, 2, 3, 4]),  # noqa: E711
            (b.payment.as_type(Card).last4 == "1234", [1]),
            # Another type has no such field, so this is as with null.
            (b.payment.as_type(Card).last4 != "1", [1]),
            (b.payment.as_type(Cash).amount > 50, [2]),
            (b.payment.as_type(Sent).amount > 50, [3]),
            (b.payment.as_type(Card).limits.contains(6), [1]),
            (b.payment.as_type(Card).limits.any(lambda limit: limit > 5), [1]),
            (b.code.is_type(int), [1]),
            (b.code.is_type(str), [2]),
            (b.code.is_type(bool), [3]),
            (b.code.is_type(list[int]), [4]),
            (b.code.as_type(int) > 3, [1]),
            (b.code.as_type(str) == "5", [2]),
            (b.code.as_type(bool), [3]),
            (b.code.as_type(list[int]).contains(2), [4]),
            (b.shape.is_type(Circle), [1, 4]),
            (b.shape.as_type(Square).size == 2, [2]),
            (b.shape.as_type(Circle).size >= 1, [1, 4]),
            (b.shapes.any(lambda shape: shape.is_type(Circle)), [1]),
            (b.shapes.any(lambda shape: shape.as_type(Square).size == 9), [2]),
            (b.holder.shape.as_type(Square).size == 7, [3]),
        ):
            assert await find(condition) == expected


@pytest.mark.compliance("LinqWhereCompliance.rows_stored_before_a_case_gained_a_property_are_still_that_case")
@pytest.mark.baseline(
    "LinqTests.Bug_6329_union_case_gains_a_property.rows_stored_before_a_case_gained_a_property_are_still_that_case",
    "LinqTests.Bug_6329_union_case_gains_a_property.a_case_still_requires_the_property_that_tells_it_from_another_case",
)
async def test_rows_from_before_a_field_was_added(store: DocumentStore) -> None:
    is_camel = store.options.json.casing is Casing.CAMEL
    async with store.lightweight_session() as session:
        # A card can do without its limits, but without a reason, what was sent looks like cash.
        session.patch(Bill, 1).delete("payment.limits" if is_camel else "Payment.Limits")
        session.patch(Bill, 3).delete("payment.reason" if is_camel else "Payment.Reason")
        await session.save_changes()
        query = session.query(Bill).order_by(b.id).select(b.id)
        assert await query.where(b.payment.is_type(Card)).to_list() == [1]
        assert await query.where(b.payment.is_type(Sent)).to_list() == []
        assert await query.where(b.payment.is_type(Cash)).to_list() == [2, 3, 4]


@pytest.mark.compliance("LinqWhereCompliance.a_case_member_is_ordered_and_selected")
@pytest.mark.baseline(f"{UNIONS}.ordering_and_projecting_a_case_member")
async def test_values(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Bill).order_by(b.id)
        assert await query.select(b.payment).to_list() == [bill.payment for bill in BILLS]
        assert await query.select(b.code).to_list() == [bill.code for bill in BILLS]
        cash = b.payment.as_type(Cash)
        assert await query.select(cash).to_list() == [None, BILLS[1].payment, None, BILLS[3].payment, None]
        by_amount = session.query(Bill).where(b.payment.is_type(Cash)).order_by(cash.amount)
        assert await by_amount.select(b.id, cash.amount).to_list() == [(4, Decimal(3)), (2, Decimal(100))]
        shape = b.shapes.each("shape")
        joined = session.query(Bill).join(shape).where(shape.is_type(Circle))
        assert await joined.select(b.id, shape.as_type(Circle).size).to_list() == [(1, 9)]


@pytest.mark.compliance(
    "PatchingCompliance.patching_through_the_value_of_a_union_is_refused_and_nothing_is_written",
    "PatchingCompliance.patching_the_whole_union_member_writes_the_new_case",
)
@pytest.mark.baseline(
    f"{UNIONS}.patching_through_a_case_is_refused_and_the_whole_union_can_be_patched",
    "LinqTests.polecat_1234_patch_through_union_value.patching_the_value_of_a_union_is_refused_and_nothing_is_written",
)
async def test_replacing_a_value(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.patch(Bill, 1).set(b.payment, Cash(amount=Decimal(8)))
        await session.save_changes()
        assert (bill := await session.load(Bill, 1)) is not None
        assert bill.payment == Cash(amount=Decimal(8))
        with pytest.raises(ConfigurationError, match="as a whole"):
            session.patch(Bill, 1).set(b.payment.as_type(Cash).amount, 9)
        await session.save_changes()
        assert await session.load(Bill, 1) == bill
        session.patch(Bill, 1).set(b.payment, Card(last4="5678"))
        await session.save_changes()
        assert await session.query(Bill).where(b.payment.as_type(Card).last4 == "5678").select(b.id).to_list() == [1]


class Same(BaseModel):
    amount: Decimal


class Vague(BaseModel):
    id: int
    payment: Cash | Same


@pytest.mark.compliance(
    "LinqWhereCompliance.a_type_test_for_a_type_that_is_not_a_case_is_refused",
    "LinqWhereCompliance.a_type_test_between_two_primitive_cases_of_one_json_kind_is_refused",
    "LinqWhereCompliance.the_union_compared_to_a_value_is_refused",
    "LinqWhereCompliance.ordering_by_the_whole_union_is_refused",
)
@pytest.mark.baseline(f"{UNIONS}.refusals")
async def test_what_cannot_be_told_apart(store: DocumentStore) -> None:
    v = fields(Vague)
    refused: list[tuple[type[BaseModel], Callable[[], Any], str]] = [
        (Vague, lambda: v.payment.is_type(Cash), "Literal"),
        (Bill, lambda: b.alike.is_type(int), "JSON number"),
        (Bill, lambda: b.payment.is_type(Circle), "not one of the types Card, Cash, Sent"),
    ]
    async with store.query_session() as session:
        for model, condition, reason in refused:
            with pytest.raises(ConfigurationError, match=reason):
                await session.query(model).where(condition()).to_list()
        for whole in b.payment, b.code, b.shape:
            with pytest.raises(ConfigurationError, match="as_type"):
                await session.query(Bill).order_by(whole).to_list()
    for union, value in ((b.payment, Card(last4="1")), (b.code, "5"), (b.code, 5)):
        with pytest.raises(TypeError, match="as_type"):
            assert union == value
