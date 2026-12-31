"""Ports ``LinqGroupByCompliance`` and ``LinqJoinCompliance``."""

from collections import Counter
from collections.abc import AsyncIterator
from decimal import Decimal
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field
from sqlalchemy import func

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    Event,
    Int64,
    Query,
    StoreOptions,
    TenancyStyle,
)
from tests.compliance.widgets import persist
from tests.database import MartenDatabases
from tests.loose import fields


def groups(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"LinqGroupByCompliance.{name}" for name in names))


def joins(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"LinqJoinCompliance.{name}" for name in names))


class Color(IntEnum):
    BLUE = 0
    GREEN = 1
    RED = 2


class Target(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    color: Color
    category: str
    number: int
    big: Int64
    string: str
    double: float
    decimal: Decimal
    flag: bool


def target(color: Color, number: int, string: str, double: float) -> Target:
    return Target(
        color=color, category=color.name.lower(), number=number, big=number, string=string, double=double,
        decimal=number * Decimal("1.1"), flag=number % 20 == 0,
    )  # fmt: skip


TARGETS = [
    target(Color.BLUE, 10, "alpha", 1.5),
    target(Color.BLUE, 20, "alpha", 2.5),
    target(Color.GREEN, 30, "beta", 3.5),
    target(Color.GREEN, 40, "beta", 4.5),
    target(Color.GREEN, 50, "gamma", 5.5),
    target(Color.RED, 60, "gamma", 6.5),
]
x, count = fields(Target), func.count()


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        yield store


@pytest.fixture(params=[False, True], ids=["json", "columns"])
async def grouped(store: DocumentStore, request: pytest.FixtureRequest) -> DocumentStore:
    if request.param:
        store.documents.register(Target, duplicated=["color", "category", "number", "string", "decimal"])
    await persist(store, *TARGETS)
    return store


@groups(
    "group_by_a_key_and_count_each_group",
    "group_by_a_key_and_sum_each_group",
    "several_aggregates_over_one_group",
    "average_over_a_group",
    "a_decimal_sum_over_a_group_is_exact",
    "group_by_a_string_key",
    "group_by_a_composite_key",
    "selecting_the_key_alone",
    "long_count_over_a_group",
    "a_where_before_the_group_filters_rows",
)
async def test_groups(grouped: DocumentStore) -> None:
    async with grouped.query_session() as session:
        query = session.query(Target)
        values = (count, func.sum(x.number), func.min(x.number), func.max(x.number), func.sum(x.decimal))
        rows = await query.group_by(x.color).order_by(x.color).select(x.color, *values, func.avg(x.double)).to_list()
        assert rows == [
            (Color.BLUE, 2, 30, 10, 20, Decimal("33.0"), 2.0),
            (Color.GREEN, 3, 120, 30, 50, Decimal("132.0"), 4.5),
            (Color.RED, 1, 60, 60, 60, Decimal("66.0"), 6.5),
        ]
        assert isinstance(rows[0][0], Color)
        [(total, highest, count_)] = (
            await query.group_by(x.category)
            .where(x.category == "red")
            .select(func.sum(x.big).label("total"), func.max(x.color), count.label("n"))
            .to_list()
        )
        assert (type(total), highest, count_) == (int, Color.RED, 1)
        assert isinstance(highest, Color)
        assert dict(await query.group_by(x.string).select(x.string, count).to_list()) == {
            "alpha": 2,
            "beta": 2,
            "gamma": 2,
        }
        assert set(await query.group_by(x.color, x.string).select(x.color, x.string, count).to_list()) == {
            (Color.BLUE, "alpha", 2),
            (Color.GREEN, "beta", 2),
            (Color.GREEN, "gamma", 1),
            (Color.RED, "gamma", 1),
        }
        assert set(await query.group_by(x.color).select(x.color).to_list()) == set(Color)
        filtered = query.where(x.number > 20).group_by(x.color).select(x.color, count)
        assert dict(await filtered.to_list()) == {Color.GREEN: 3, Color.RED: 1}


@groups(
    "a_where_after_the_group_filters_groups",
    "having_clauses_compose_and_reverse",
    "count_with_a_predicate_counts_only_the_matching_rows_of_a_group",
    "a_scalar_count_predicate_over_each_group",
    "long_count_with_a_predicate_over_a_group",
    "several_count_predicates_in_one_projection_stay_independent",
    "a_count_predicate_in_a_having_filters_the_groups",
)
async def test_conditions_on_groups(grouped: DocumentStore) -> None:
    async with grouped.query_session() as session:
        by_category = session.query(Target).group_by(x.category).order_by(x.category).select(x.category)
        assert await by_category.having(count > 1).to_list() == ["blue", "green"]
        assert await by_category.having(count > 1, func.max(x.number) > 40).to_list() == ["green"]
        assert await by_category.having(count > 1).having(func.sum(x.number) > 50).to_list() == ["green"]
        assert await by_category.having(count.filter(x.number > 30) >= 1).to_list() == ["green", "red"]

        def number_of(*conditions: Any) -> Any:  # noqa: ANN401
            return count.filter(*conditions)

        rows = by_category.select(
            x.category, number_of(x.number < 50), number_of(x.number > 10, x.number < 50), number_of(x.flag), count
        )
        assert await rows.to_list() == [("blue", 2, 1, 1, 2), ("green", 2, 2, 1, 3), ("red", 0, 0, 1, 1)]
        assert await by_category.select(number_of(x.number > 45)).to_list() == [0, 1, 1]
        assert await by_category.select(func.min(x.color).filter(x.number > 45)).to_list() == [
            None,
            Color.GREEN,
            Color.RED,
        ]


@groups(
    "count_after_a_grouping_counts_the_groups",
    "long_count_after_a_grouping_counts_the_groups",
    "any_and_count_over_groups_and_over_no_groups",
    "first_of_groups_ordered_by_their_size",
    "ordering_the_selected_keys",
    "ordering_a_scalar_aggregate_projection",
    "ordering_a_projection_by_one_of_its_aggregates",
    "ordering_and_paging_the_groups_takes_the_right_page",
    "ordering_the_groups_before_the_select",
    "ordering_by_a_member_the_projection_did_not_set_is_refused",
)
async def test_results_of_groups(grouped: DocumentStore) -> None:
    total = func.sum(x.number)
    async with grouped.query_session() as session:
        query = session.query(Target).group_by(x.category)
        keys = query.select(x.category)
        assert await keys.count() == 3
        assert await keys.exists()
        assert not await keys.having(count > 5).exists()
        assert await keys.where(x.number > 1000).count() == 0
        assert await query.select(x.category, count).order_by(count.desc()).first() == ("green", 3)
        assert await keys.order_by(x.category.desc()).to_list() == ["red", "green", "blue"]
        assert await query.select(count).order_by(count).to_list() == [1, 2, 3]
        largest = query.select(x.category, total).order_by(total.desc())
        assert await largest.to_list() == [("green", 120), ("red", 60), ("blue", 30)]
        assert await largest.offset(1).limit(1).one() == ("red", 60)
        page = await keys.order_by(x.category).to_page(2, size=2)
        assert (page.items, page.total) == (["red"], 3)
        with pytest.raises(ConfigurationError, match="groups are not documents"):
            await query.to_list()
        with pytest.raises(ConfigurationError, match="before having"):
            session.query(Target).having(count > 1)
        with pytest.raises(ConfigurationError, match="at least one value"):
            session.query(Target).group_by()
    async with grouped.query_session() as session:
        with pytest.raises(psycopg.errors.GroupingError):
            await session.query(Target).group_by(x.category).select(x.category).order_by(x.number).to_list()


class Shipped(BaseModel):
    carrier: str


async def test_groups_of_events(store: DocumentStore) -> None:
    e, s = fields(Event), fields(Shipped)
    async with store.lightweight_session() as session:
        session.events.start_stream(uuid4(), Shipped(carrier="DHL"), Shipped(carrier="UPS"), Shipped(carrier="DHL"))
        await session.save_changes()
        carriers = session.events.query_raw_event_data_only(Shipped).group_by(s.carrier).select(s.carrier, count)
        assert dict(await carriers.to_list()) == {"DHL": 2, "UPS": 1}
        types = session.events.query_all_raw_events().group_by(e.type_name).select(e.type_name, func.max(e.version))
        assert await types.to_list() == [("shipped", 3)]


class Customer(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str
    city: str
    tags: list[str] = []


class Order(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    customer_id: UUID
    status: str
    amount: Decimal
    tags: list[str] = []


class Item(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    code: str
    parent_id: UUID | None = None


ALICE, BOB = Customer(name="Alice", city="Seattle", tags=["vip"]), Customer(name="Bob", city="Portland")
CHARLIE = Customer(name="Charlie", city="Seattle")
CUSTOMERS = [ALICE, BOB, CHARLIE]
ORDERS = [
    Order(customer_id=ALICE.id, status="Active", amount=Decimal(100), tags=["rush"]),
    Order(customer_id=ALICE.id, status="Shipped", amount=Decimal(200)),
    Order(customer_id=BOB.id, status="Active", amount=Decimal(300)),
    Order(customer_id=uuid4(), status="Orphaned", amount=Decimal(400)),
]
INNER = [("Alice", "Active", 100), ("Alice", "Shipped", 200), ("Bob", "Active", 300)]
c, o = fields(Customer), fields(Order)
ON = o.customer_id == c.id
ROW = (c.name, o.status, o.amount)


@pytest.fixture(params=[False, True], ids=["json", "columns"])
async def shop(store: DocumentStore, request: pytest.FixtureRequest) -> DocumentStore:
    if request.param:
        store.documents.register(Customer, duplicated=["name", "city"])
        store.documents.register(Order, duplicated=["customer_id", "status", "amount"])
    await persist(store, *CUSTOMERS, *ORDERS)
    return store


@joins(
    "group_join_with_select_many_is_an_inner_join",
    "group_join_projects_members_of_the_outer_side",
    "a_where_on_the_inner_source_of_an_inner_join",
    "ordering_and_paging_after_the_join",
    "a_where_after_the_join_filters_the_joined_rows",
    "count_and_any_over_a_join_ask_about_the_joined_rows",
    "count_over_a_paged_join_counts_the_page",
    "first_over_a_join",
    "join_returns_the_matching_rows",
    "join_with_a_where_before_on_both_sources_and_after",
    "join_ordered_and_paged_after_the_join",
    "count_and_any_over_a_plain_join",
    "scalar_aggregates_over_the_joined_rows",
)
async def test_inner_joins(shop: DocumentStore) -> None:
    async with shop.query_session() as session:
        joined = session.query(Customer).join(Order, ON)
        rows = joined.select(*ROW).order_by(o.amount)
        assert await rows.to_list() == INNER
        assert sorted(await joined.select(c.city).to_list()) == ["Portland", "Seattle", "Seattle"]
        active = session.query(Customer).join(Order, ON, o.status == "Active")
        assert await active.order_by(o.amount).select(*ROW).to_list() == [INNER[0], INNER[2]]
        amounts = joined.select(o.amount)
        assert await amounts.order_by(o.amount.desc()).to_list() == [300, 200, 100]
        assert await amounts.order_by(o.amount.desc()).offset(1).limit(1).to_list() == [200]
        assert await joined.order_by(c.name.desc(), o.amount).select(c.name).to_list() == ["Bob", "Alice", "Alice"]
        assert await amounts.where(o.amount > 150).order_by(o.amount).to_list() == [200, 300]
        assert await joined.count() == 3
        assert await joined.where(o.amount > 150).count() == 2
        assert not await joined.where(o.amount > 1000).exists()
        assert not await joined.where(c.name == "Charlie").exists()
        assert await rows.limit(2).count() == 2
        assert await rows.limit(10).count() == 3
        assert await rows.first() == INNER[0]
        assert await joined.select(*ROW).where(o.status == "Active").order_by(o.amount.desc()).first() == INNER[2]
        both = joined.where(c.city == "Seattle", o.status != "Cancelled", o.amount > 150)
        assert await both.select(*ROW).to_list() == [INNER[1]]
        assert [await joined.sum(o.amount), await joined.min(o.amount), await joined.max(o.amount)] == [600, 100, 300]
        assert await joined.average(o.amount) == 200
        # Lists of both sides
        assert await joined.where(c.tags.contains("vip"), o.tags.contains("rush")).select(o.id).to_list() == [
            ORDERS[0].id
        ]
        assert await joined.where(o.tags.any(lambda tag: tag == c.name)).count() == 0
        assert await joined.where(o.tags.any(lambda _: c.name == "Alice")).select(o.amount).to_list() == [100]
        spent = joined.group_by(c.id, c.name).order_by(c.name).select(c.name, func.sum(o.amount), func.count())
        assert await spent.to_list() == [("Alice", 300, 2), ("Bob", 300, 1)]


@pytest.mark.compliance(
    "LinqJoinCompliance.group_join_with_default_if_empty_reads_the_unmatched_side_without_a_null_check",
    "LinqJoinCompliance.left_join_reads_the_unmatched_side_without_a_null_check",
    "LinqJoinCompliance.right_join_reads_the_unmatched_side_without_a_null_check",
    "LinqJoinCompliance.two_wheres_chained_on_the_inner_source_of_an_inner_join",
)
@joins(
    "group_join_with_default_if_empty_is_a_left_join",
    "a_where_on_the_inner_source_does_not_turn_a_left_join_into_an_inner_one",
    "left_join_keeps_an_unmatched_outer_row",
    "left_join_with_a_where_before_and_an_ordering_after",
    "right_join_keeps_an_unmatched_inner_row",
    "right_join_filters_both_sources",
)
async def test_outer_joins(shop: DocumentStore) -> None:
    async with shop.query_session() as session:

        async def rows(query: Query[Any]) -> list[Any]:
            return await query.select(*ROW).order_by(c.name, o.amount).to_list()

        left = session.query(Customer).outer_join(Order, ON)
        assert await rows(left) == [*INNER, ("Charlie", None, None)]
        assert await left.count() == 4
        active = session.query(Customer).outer_join(Order, ON, o.status == "Active")
        assert await rows(active) == [INNER[0], INNER[2], ("Charlie", None, None)]
        assert [name for name, *_ in await rows(left.where(c.city == "Seattle"))] == ["Alice", "Alice", "Charlie"]
        # Refused by .NET
        assert await rows(left.where(o.id.is_(None))) == [("Charlie", None, None)]
        # A right join is an outer join from the other side.
        right = session.query(Order).outer_join(Customer, ON)
        assert await rows(right) == [*INNER, (None, "Orphaned", 400)]
        seattle = session.query(Order).where(o.status == "Active").outer_join(Customer, ON, c.city == "Seattle")
        assert await rows(seattle) == [INNER[0], (None, "Active", 300)]
        inner = session.query(Order).where(o.status == "Active").where(o.amount > 200).join(Customer, ON)
        assert await rows(inner) == [INNER[2]]


@joins("the_tuple_overload_of_join_returns_both_documents")
async def test_whole_documents(shop: DocumentStore) -> None:
    async with shop.query_session() as session:
        pairs = await session.query(Customer).outer_join(Order, ON).order_by(c.name, o.amount).select(c, o).to_list()
        assert pairs == [(ALICE, ORDERS[0]), (ALICE, ORDERS[1]), (BOB, ORDERS[2]), (CHARLIE, None)]
        mixed = session.query(Customer).join(Order, ON).where(o.amount == 200).select(o.amount, o, c.tags, c)
        assert await mixed.one() == (200, ORDERS[1], ["vip"], ALICE)
        assert await session.query(Customer).join(Order, ON).where(o.amount == 200).to_list() == [ALICE]


@pytest.mark.compliance(
    "LinqJoinCompliance.a_join_of_a_join_answers_every_joined_row",
)
@joins(
    "join_on_a_string_key",
    "ordering_by_the_outer_sides_id_after_a_left_join",
    "then_by_the_outer_sides_id_with_paging_after_a_left_join",
)
async def test_joins_with_the_same_type(shop: DocumentStore) -> None:
    other = fields(Customer, alias="other")
    async with shop.query_session() as session:
        pairs = session.query(Customer).join(other, other.city == c.city).select(c.name, other.name)
        assert set(await pairs.to_list()) == {
            ("Alice", "Alice"),
            ("Alice", "Charlie"),
            ("Bob", "Bob"),
            ("Charlie", "Alice"),
            ("Charlie", "Charlie"),
        }
        vip = session.query(Customer).join(other, other.city == c.city).where(other.tags.contains("vip"))
        assert await vip.order_by(c.name).select(c.name, other).to_list() == [("Alice", ALICE), ("Charlie", ALICE)]
        neighbours = session.query(Order).join(Customer, ON).join(other, other.city == c.city)
        assert await neighbours.order_by(o.amount, other.name).select(other.name, o.amount).to_list() == [
            ("Alice", 100),
            ("Charlie", 100),
            ("Alice", 200),
            ("Charlie", 200),
            ("Bob", 300),
        ]

    top = Item(code="17")
    items = [top, Item(code="1700", parent_id=top.id), Item(code="17", parent_id=top.id), Item(code="19")]
    await persist(shop, *items)
    i, parent, grandparent = fields(Item), fields(Item, alias="parent"), fields(Item, alias="grandparent")
    async with shop.query_session() as session:
        query = session.query(Item).outer_join(parent, parent.id == i.parent_id)
        found = await query.order_by(i.id).select(i, parent.code).to_list()
        assert [item for item, _ in found] == sorted(items, key=lambda item: item.id)
        assert Counter(code for _, code in found) == {"17": 2, None: 2}
        paged = query.order_by(i.code, i.id.desc()).offset(1).limit(2).select(i.code)
        assert await paged.to_list() == ["17", "1700"]
        # .NET cannot join more than once.
        chain = query.outer_join(grandparent, grandparent.id == parent.parent_id)
        assert await chain.where(grandparent.id.is_(None)).count() == 4


@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_what_joins_must_not_show(marten_databases: MartenDatabases, tenancy: TenancyStyle) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, tenancy=tenancy)
    conjoined = tenancy is TenancyStyle.CONJOINED
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.documents.register(Order, soft_deleted=True, concurrency=Concurrency.OPTIMISTIC)
        one, two = Order(customer_id=ALICE.id, status="1", amount=Decimal(1)), ORDERS[1]
        await persist(store, ALICE, BOB, one, two, ORDERS[2], tenant="a" if conjoined else None)
        if conjoined:
            await persist(store, ALICE, ORDERS[0], tenant="b")
        async with store.lightweight_session(tenant="a" if conjoined else None) as session:
            session.delete(two)
            session.delete(ORDERS[2])
            await session.save_changes()
            joined = session.query(Customer).outer_join(Order, ON).order_by(c.name)
            assert await joined.select(c.name, o.status).to_list() == [("Alice", "1"), ("Bob", None)]
            if conjoined:
                everywhere = session.query(Customer).for_all_tenants().join(Order, ON).select(o.status)
                assert sorted(await everywhere.to_list()) == ["1", "Active"]
            # A document found by a join is as good as a loaded one.
            [(order, _)] = await session.query(Order).join(Customer, ON).select(o, c).to_list()
            order.status = "changed"
            session.store(order)
            await session.save_changes()
            assert await session.query(Order).select(o.status).to_list() == ["changed"]


async def test_mistakes_with_joins(shop: DocumentStore) -> None:
    other = fields(Customer, alias="other")
    async with shop.query_session() as session:
        customers = session.query(Customer)
        with pytest.raises(ConfigurationError, match="needs a condition"):
            customers.join(Order)
        with pytest.raises(ConfigurationError, match="in this query already"):
            customers.join(Customer, sa.true())
        with pytest.raises(ConfigurationError, match="in this query already"):
            customers.join(Order, ON).join(Order, ON)
        with pytest.raises(ConfigurationError, match="two joins have the alias 'other'"):
            customers.join(other, sa.true()).join(other, sa.true())
        with pytest.raises(ConfigurationError, match="needs a document type"):
            customers.join(fields(Target).number, sa.true())
        with pytest.raises(ConfigurationError, match="cannot use fields of Item"):
            await customers.join(Order, ON).where(fields(Item).code == "1").to_list()
        with pytest.raises(ConfigurationError, match="has the alias 'other'"):
            await customers.where(other.name == "x").to_list()
        with pytest.raises(ConfigurationError, match="has the alias 'other'"):
            await customers.join(Order, ON).where(other.name == "x").to_list()
    for alias in ("d", "d2", "i", "i_x", "each_x", "it's", "Upper", ""):
        with pytest.raises(ConfigurationError, match="cannot be an alias"):
            fields(Customer, alias=alias)
    with pytest.raises(ConfigurationError, match="cannot be joined"):
        fields(Event, alias="e")
