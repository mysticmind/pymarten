"""Joins of documents by all kinds of keys, compared with what Python finds. From ``LinqTests``."""

from collections.abc import AsyncIterator
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, StoreOptions, fields
from tests.database import MartenDatabases


class Customer(BaseModel):
    id: UUID
    name: str
    city: str


class Purchase(BaseModel):
    id: UUID
    customer_id: UUID
    status: str
    amount: Decimal


class Employee(BaseModel):
    id: UUID
    name: str
    city: str


ALICE, BOB, CHARLIE = CUSTOMERS = [
    Customer(id=uuid4(), name="Alice", city="Seattle"),
    Customer(id=uuid4(), name="Bob", city="Portland"),
    Customer(id=uuid4(), name="Charlie", city="Seattle"),
]
PURCHASES = [
    Purchase(id=uuid4(), customer_id=ALICE.id, status="Active", amount=Decimal(100)),
    Purchase(id=uuid4(), customer_id=ALICE.id, status="Shipped", amount=Decimal(200)),
    Purchase(id=uuid4(), customer_id=BOB.id, status="Active", amount=Decimal(300)),
    Purchase(id=uuid4(), customer_id=uuid4(), status="Orphaned", amount=Decimal(400)),
]
EMPLOYEES = [
    Employee(id=uuid4(), name="Eve", city="Seattle"),
    Employee(id=uuid4(), name="Frank", city="Portland"),
    Employee(id=uuid4(), name="Grace", city="Denver"),
]
c, o, e = fields(Customer), fields(Purchase), fields(Employee)

JOINS, GROUPS = "LinqTests.join_operators", "LinqTests.group_join_operator"


@pytest.fixture(params=["json", "inner", "outer", "both"])
async def store(request: pytest.FixtureRequest, marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    """With the keys in the JSON, or in columns of their own on either side."""
    inner, outer = request.param in ("inner", "both"), request.param in ("outer", "both")
    async with DocumentStore(marten_databases.new(None), StoreOptions(auto_create=AutoCreate.ALL)) as store:
        store.documents.register(Customer, duplicated=["city"] if outer else [])
        store.documents.register(Purchase, duplicated=["customer_id", "amount"] if inner else [])
        store.documents.register(Employee, duplicated=["city"] if inner else [])
        async with store.lightweight_session() as session:
            session.store(*CUSTOMERS, *PURCHASES, *EMPLOYEES)
            await session.save_changes()
        yield store


@pytest.mark.baseline(
    f"{GROUPS}.GroupJoin_inner_join_with_duplicated_guid_key",
    f"{GROUPS}.GroupJoin_inner_join_with_duplicated_projected_fields",
)
async def test_by_id(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Customer).join(o, o.customer_id == c.id).order_by(o.amount)
        rows = await query.select(c.name, o.status, o.amount).to_list()
    assert rows == [("Alice", "Active", 100), ("Alice", "Shipped", 200), ("Bob", "Active", 300)]


@pytest.mark.baseline(
    f"{GROUPS}.GroupJoin_on_string_field",
    f"{GROUPS}.GroupJoin_inner_join_with_duplicated_outer_key",
    f"{GROUPS}.GroupJoin_inner_join_with_both_keys_duplicated",
)
async def test_by_text(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Customer).join(e, e.city == c.city).order_by(c.name)
        rows = await query.select(c.name, e.name, c.city).to_list()
    assert rows == [("Alice", "Eve", "Seattle"), ("Bob", "Frank", "Portland"), ("Charlie", "Eve", "Seattle")]


@pytest.mark.baseline(f"{GROUPS}.GroupJoin_left_join_with_both_keys_duplicated")
async def test_outer_join_by_text(store: DocumentStore) -> None:
    async with store.query_session() as session:
        found = (
            await session.query(Customer)
            .outer_join(e, e.city == c.city)
            .order_by(c.name)
            .select(c.name, e.name)
            .to_list()
        )
        other = (
            await session.query(Employee)
            .outer_join(c, e.city == c.city)
            .order_by(e.name, c.name)
            .select(e.name, c.name)
            .to_list()
        )
    assert found == [("Alice", "Eve"), ("Bob", "Frank"), ("Charlie", "Eve")]
    assert other == [("Eve", "Alice"), ("Eve", "Charlie"), ("Frank", "Bob"), ("Grace", None)]


@pytest.mark.baseline(f"{JOINS}.join_on_a_string_key")
async def test_with_the_same_documents(store: DocumentStore) -> None:
    second = fields(Customer, alias="second")
    async with store.query_session() as session:
        query = session.query(Customer).join(second, second.city == c.city).order_by(c.name, second.name)
        rows = await query.select(c.name, second.name).to_list()
    assert rows == [(a.name, b.name) for a in CUSTOMERS for b in CUSTOMERS if a.city == b.city]


@pytest.mark.baseline(
    f"{JOINS}.right_join_keeps_an_unmatched_inner_with_a_null_outer",
    f"{JOINS}.tuple_right_join_has_a_null_outer_for_an_unmatched_inner",
)
async def test_a_right_join_starts_from_the_other_documents(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Purchase).outer_join(c, o.customer_id == c.id).order_by(o.amount)
        rows = await query.select(c.name, o.amount).to_list()
        documents = await query.select(c, o).to_list()
    assert rows == [("Alice", 100), ("Alice", 200), ("Bob", 300), (None, 400)]
    assert documents == list(zip([ALICE, ALICE, BOB, None], PURCHASES, strict=True))


@pytest.mark.baseline(f"{JOINS}.right_join_filters_both_sources")
async def test_an_outer_join_with_filters_on_both_sides(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Purchase).where(o.status == "Active").order_by(o.amount)
        query = query.outer_join(c, (o.customer_id == c.id) & (c.city == "Seattle"))
        assert await query.select(c.name, o.amount).to_list() == [("Alice", 100), (None, 300)]


@pytest.mark.baseline(f"{JOINS}.tuple_left_join_with_no_match_at_all_has_every_inner_null")
async def test_an_outer_join_without_any_match(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Customer).order_by(c.name)
        query = query.outer_join(o, (o.customer_id == c.id) & (o.status == "Cancelled"))
        assert await query.select(c, o).to_list() == [(customer, None) for customer in CUSTOMERS]


@pytest.mark.baseline(f"{JOINS}.join_then_select")
async def test_one_value_of_a_join(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Customer).join(o, o.customer_id == c.id).order_by(o.amount)
        assert await query.select(o.amount).to_list() == [100, 200, 300]
        assert await query.count() == 3
        assert not await query.where(o.amount > 1000).exists()
