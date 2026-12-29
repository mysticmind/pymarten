"""Samples for the pages about queries and indexes."""

from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import aclosing
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID, uuid7

import pytest
from pydantic import BaseModel, Field, computed_field
from sqlalchemy import func

from pymarten import (
    CascadeAction,
    DocumentStore,
    Duplicate,
    ForeignKey,
    FullTextIndex,
    GinIndex,
    Index,
    IndexCasing,
    IndexMethod,
    Metadata,
    NgramIndex,
    StoreOptions,
    TextSearch,
    TextWeight,
    asc,
    col,
    desc,
    each,
    fields,
    not_,
    text_search,
)


# region sample_query_models
class Customer(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    name: str
    city: str | None = None


class Line(BaseModel):
    product: str
    quantity: int
    price: Decimal


class Order(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    customer_id: UUID
    status: Literal["open", "sent"] = "open"
    placed_at: datetime
    lines: list[Line] = []
    tags: list[str] = []
    notes: dict[str, str] = {}

    @computed_field  # type: ignore[prop-decorator]
    @property
    def total(self) -> Decimal:
        return sum((line.quantity * line.price for line in self.lines), Decimal(0))


# endregion


ALICE = Customer(name="Alice", city="Berlin")
BOB = Customer(name="Bob", city="London")
CAROL = Customer(name="Carol")
MAY = datetime(2026, 5, 1, tzinfo=UTC)
ORDERS = [
    Order(
        customer_id=ALICE.id,
        placed_at=MAY,
        lines=[Line(product="tea", quantity=2, price=Decimal(5)), Line(product="cup", quantity=1, price=Decimal(9))],
        tags=["gift", "urgent"],
        notes={"door": "blue"},
    ),
    Order(customer_id=ALICE.id, placed_at=MAY.replace(day=2), status="sent", tags=["gift"]),
    Order(customer_id=BOB.id, placed_at=MAY.replace(day=3), lines=[Line(product="tea", quantity=30, price=Decimal(5))]),
]


@pytest.fixture
async def store(dsn: str, options: StoreOptions) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(dsn, options) as store, store.lightweight_session() as session:
        session.store(ALICE, BOB, CAROL, *ORDERS)
        await session.save_changes()
        yield store


async def test_conditions(store: DocumentStore) -> None:
    async with store.query_session() as session:
        # region sample_query
        o = fields(Order)
        orders = (
            await session.query(Order).where(o.status == "open", o.total > 10).order_by(desc(o.placed_at)).to_list()
        )
        # endregion
        assert orders == [ORDERS[2], ORDERS[0]]

        # region sample_query_results
        query = session.query(Order).where(o.status == "open").order_by(o.placed_at)
        everything = await query.to_list()
        first = await query.first()  # None if there is none
        last = await query.last()
        count = await query.count()
        found = await query.exists()

        only = session.query(Order).where(o.status == "sent")
        sent = await only.one()  # fails unless there is exactly one
        maybe = await only.one_or_none()  # fails if there are several
        # endregion
        assert (first, last) == (everything[0], everything[-1])
        assert (count, found) == (2, True)
        assert sent == maybe == ORDERS[1]

        # region sample_query_totals
        query = session.query(Order)
        total = await query.sum(o.total)
        lowest, highest, average = await query.min(o.total), await query.max(o.total), await query.average(o.total)
        # endregion
        assert (total, lowest, highest) == (169, 0, 150)
        assert average is not None

        # region sample_combine_conditions
        c = fields(Customer)
        await session.query(Order).where((o.status == "sent") | (o.total > 100)).to_list()
        await session.query(Order).where((o.status == "open") & (o.placed_at >= MAY)).to_list()
        await session.query(Customer).where(not_(c.name.startswith("A"))).to_list()
        # endregion

        # region sample_query_nulls
        unknown = await session.query(Customer).where(col(c.city).is_(None)).to_list()
        known = await session.query(Customer).where(col(c.city).is_not(None)).order_by(c.name).to_list()
        # endregion
        assert (unknown, known) == ([CAROL], [ALICE, BOB])

        # region sample_query_values
        some = await session.query(Customer).where(col(c.city).in_(["London", "Paris"])).to_list()
        others = await session.query(Customer).where(col(c.city).not_in(["London", "Paris"])).to_list()
        # endregion
        assert (some, others) == ([BOB], [ALICE])

        # region sample_query_strings
        await session.query(Customer).where(c.name.startswith("As")).to_list()
        await session.query(Customer).where(c.name.endswith("a")).to_list()
        await session.query(Customer).where(col(c.name).contains("sh")).to_list()

        # These ignore the case.
        await session.query(Customer).where(col(c.name).istartswith("al")).to_list()
        await session.query(Customer).where(col(c.name).iendswith("A")).to_list()
        await session.query(Customer).where(col(c.name).icontains("SH")).to_list()
        # endregion

        # region sample_query_moments
        may = await session.query(Order).where(col(o.placed_at).month == 5, col(o.placed_at).year == 2026).count()
        # endregion
        assert may == 3


async def test_lists(store: DocumentStore) -> None:
    async with store.query_session() as session:
        o = fields(Order)
        # region sample_query_lists
        tagged = await session.query(Order).where(col(o.tags).contains("urgent")).to_list()
        both = await session.query(Order).where(col(o.tags).contains_all(["gift", "urgent"])).to_list()
        only_gifts = await session.query(Order).where(col(o.tags).is_subset_of(["gift"])).to_list()
        long = await session.query(Order).where(col(o.tags).length() > 1).to_list()
        # endregion
        assert tagged == both == long == [ORDERS[0]]
        assert ORDERS[1] in only_gifts

        # region sample_query_items
        with_tea = session.query(Order).where(col(o.lines).any(lambda line: line.product == "tea"))
        all_big = session.query(Order).where(col(o.lines).all(lambda line: line.quantity > 10))
        many_cheap = session.query(Order).where(col(o.lines).count(lambda line: line.price < 10) > 1)
        heavy = session.query(Order).where(col(o.lines).sum(lambda line: line.quantity) > 20)
        # endregion
        assert await with_tea.count() == 2
        assert ORDERS[2] in await all_big.to_list()
        assert await many_cheap.to_list() == [ORDERS[0]]
        assert await heavy.to_list() == [ORDERS[2]]
        # region sample_query_item_extremes
        lines = col(o.lines)
        await (
            session.query(Order)
            .where(lines.max(lambda line: line.price) < 10, lines.min(lambda line: line.quantity) >= 1)
            .order_by(lines.average(lambda line: line.price))
            .to_list()
        )
        # endregion

        # region sample_query_dictionaries
        notes = col(o.notes)
        await session.query(Order).where(notes.has_key("door"), o.notes["door"] == "blue").to_list()
        await session.query(Order).where(notes.keys().contains("door"), notes.values().contains("blue")).to_list()
        await session.query(Order).where(notes.values().any(lambda note: note == "blue"), notes.length() == 1).to_list()
        # endregion

        # region sample_each
        line = each(o.lines)
        sold = (
            await session.query(Order)
            .join(line)
            .group_by(line.product)
            .select(line.product, func.sum(line.quantity))
            .to_list()
        )
        assert sorted(sold) == [("cup", 1), ("tea", 32)]
        # endregion


async def test_select(store: DocumentStore) -> None:
    async with store.query_session() as session:
        c, o = fields(Customer), fields(Order)

        # region sample_select
        cities = await session.query(Customer).select(c.city).distinct().order_by(asc(c.city)).to_list()
        pairs = await session.query(Customer).select(c.name, c.city).order_by(c.name).to_list()
        # endregion
        assert cities[:2] == ["Berlin", "London"]
        assert pairs[0] == ("Alice", "Berlin")

        # region sample_select_as
        class Contact(BaseModel):
            name: str
            place: str | None

        contacts = (
            await session.query(Customer).order_by(c.name).select_as(Contact, name=c.name, place=c.city).to_list()
        )
        assert contacts[0] == Contact(name="Alice", place="Berlin")
        # endregion

        # region sample_group_by
        busy = (
            await session.query(Order)
            .group_by(o.status)
            .having(func.count() > 1)
            .select(o.status, func.count(), func.sum(o.total))
            .to_list()
        )
        assert busy == [("open", 2, 169)]
        # endregion

        # region sample_distinct_on
        latest = await session.query(Order).distinct_on(o.customer_id).order_by(desc(o.placed_at)).to_list()
        # endregion
        assert ORDERS[1] in latest

        # region sample_from_self
        recent = session.query(Order).order_by(desc(o.placed_at)).limit(10)
        big_among_recent = await recent.from_self().where(o.total > 100).to_list()
        # endregion
        assert big_among_recent == [ORDERS[2]]


async def test_related(store: DocumentStore) -> None:
    async with store.query_session() as session:
        # region sample_join
        c, o = fields(Customer), fields(Order)
        rows = (
            await session.query(Customer)
            .join(Order, o.customer_id == c.id)
            .where(o.total > 100)
            .select(c, o.total)
            .to_list()
        )
        assert rows == [(BOB, 150)]
        # endregion

        # region sample_outer_join
        counts = (
            await session.query(Customer)
            .outer_join(Order, o.customer_id == c.id)
            .group_by(c.name)
            .order_by(c.name)
            .select(c.name, func.count(col(o.id)))
            .to_list()
        )
        assert counts == [("Alice", 2), ("Bob", 1), ("Carol", 0)]
        # endregion

        # region sample_include
        customers: dict[UUID, Customer] = {}
        orders = await session.query(Order).include(Customer, customers, on=o.customer_id).to_list()
        for order in orders:
            print(order.total, customers[order.customer_id].name)
        # endregion
        assert customers[BOB.id] == BOB

        # region sample_include_many
        by_customer: defaultdict[UUID, list[Order]] = defaultdict(list)
        await session.query(Customer).include(Order, by_customer, on=c.id, key=o.customer_id).to_list()
        assert len(by_customer[ALICE.id]) == 2
        # endregion


async def test_pages(store: DocumentStore) -> None:
    async with store.query_session() as session:
        o = fields(Order)
        # region sample_paging
        query = session.query(Order).order_by(o.placed_at, o.id)
        page = await query.to_page(1, size=2)
        print(page.items, page.total, page.page_count, page.has_next)

        third = await query.offset(2).limit(1).to_list()
        # endregion
        assert third == [ORDERS[2]]
        assert page.total == 3

        # region sample_cursor_paging
        cursor = None
        while True:
            some = await query.page_after(cursor, size=2)
            for order in some.items:
                print(order.id)
            cursor = some.next_cursor
            if cursor is None:
                break
        # endregion

        # region sample_stream
        async for order in query.stream(batch_size=500):
            print(order.id)
        # endregion

        # region sample_stream_partly
        async with aclosing(query.stream()) as stream:
            async for order in stream:
                if order.status == "sent":
                    break  # The connection is free again when the block ends.
        # endregion


async def test_json(store: DocumentStore) -> None:
    async with store.query_session() as session:
        o = fields(Order)
        # region sample_query_json
        results = session.query(Order).order_by(o.placed_at, o.id).json()
        text = await results.to_text()  # an array
        first = await results.first()
        page = await results.to_page(1, size=2)
        more = await results.page_after(None, size=2)
        async for part in results.stream():  # for the response of a web server
            print(part)
        # endregion
        assert text.startswith("[")
        assert first is not None
        assert page
        assert more
        # region sample_query_json_one
        sent = session.query(Order).where(o.status == "sent").json()
        await sent.one()
        await sent.one_or_none()
        # endregion


async def test_sql(store: DocumentStore) -> None:
    async with store.query_session() as session:
        c, o = fields(Customer), fields(Order)
        # region sample_query_sql
        city = "London"  # What is in braces is sent as a parameter, not as SQL.
        found = await session.query_sql(Customer, t"where d.data ->> 'City' = {city}")
        # endregion
        assert found == [BOB]
        # region sample_explain
        plan = await session.query(Customer).where(c.city == "London").explain(analyze=True)
        sql, parameters = await session.query(Customer).where(c.city == "London").to_command()
        # endregion
        assert "Execution Time" in plan
        assert "mt_doc_customer" in str(sql)
        assert parameters
        # region sample_batch
        customer, open_orders = await session.batch(
            session.load(Customer, BOB.id),
            session.query(Order).where(o.status == "open").count(),
        )
        # endregion
        assert (customer, open_orders) == (BOB, 2)
        # region sample_with_id
        await session.query(Customer).with_id(BOB.id).where(col(c.city).is_not(None)).to_list()
        # endregion


# region sample_reusable_query
async def orders_of(store: DocumentStore, customer_id: UUID, status: str | None = None) -> list[Order]:
    o = fields(Order)
    async with store.query_session() as session:
        query = session.query(Order).where(o.customer_id == customer_id)
        if status is not None:
            query = query.where(o.status == status)
        return await query.to_list()


# endregion


async def test_reusable_query(store: DocumentStore) -> None:
    assert await orders_of(store, ALICE.id, "sent") == [ORDERS[1]]


# region sample_union_models
class Card(BaseModel):
    last_digits: str


class Cash(BaseModel):
    amount: int


class Invoice(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    payment: Card | Cash | None = None


# endregion


async def test_unions(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        card, cash = Invoice(payment=Card(last_digits="0123")), Invoice(payment=Cash(amount=70))
        session.store(card, cash, Invoice())
        await session.save_changes()
        # region sample_query_unions
        i = fields(Invoice)
        by_card = await session.query(Invoice).where(col(i.payment).is_type(Card)).to_list()
        a_lot = await session.query(Invoice).where(col(i.payment).as_type(Cash).amount > 50).to_list()
        unpaid = await session.query(Invoice).where(col(i.payment).is_(None)).count()
        # endregion
        assert (by_card, a_lot, unpaid) == ([card], [cash], 1)


async def test_indexes(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_indexes
    store.documents.register(
        Customer,
        indexes=[
            Index("city"),
            Index("name", unique=True, casing=IndexCasing.LOWER),
            Index("city", "name", name="customers_by_city", where="data ->> 'City' is not null"),
            Index("name", method=IndexMethod.HASH),
            Index(Metadata.LAST_MODIFIED, descending=True),
        ],
    )
    # endregion
    # region sample_duplicated
    store.documents.register(
        Order,
        duplicated=["status", Duplicate("placed_at", not_null=True)],
        indexes=[Index("customer_id", include=["status"]), GinIndex("tags")],
        ignored_indexes=["orders_by_hand"],
    )
    # endregion
    # region sample_foreign_key
    store.documents.register(
        Invoice2,
        foreign_keys=[ForeignKey("order_id", Order, on_delete=CascadeAction.CASCADE)],
        gin_index=True,
    )
    # endregion
    async with store, store.lightweight_session() as session:
        order = ORDERS[0]
        # region sample_foreign_key_order
        session.store(Invoice2(order_id=order.id))
        session.store(order)
        await session.save_changes()  # stores the order first
        # endregion
        session.store(ALICE)
        await session.save_changes()
        # region sample_index_usage
        usage = await store.describe_index_usage(Customer)
        for index in usage.indexes:
            print(index.name, index.scans, index.size_bytes, index.last_used)
        # endregion


class Invoice2(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    order_id: UUID


# region sample_article
class Article(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    title: str
    body: str
    changed_at: Annotated[datetime | None, Metadata.LAST_MODIFIED] = None


# endregion


async def test_full_text(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_full_text_index
    store.documents.register(
        Article,
        indexes=[
            FullTextIndex({"title": TextWeight.A, "body": TextWeight.B}),
            NgramIndex("title"),
        ],
    )
    # endregion
    async with store, store.lightweight_session() as session:
        fox = Article(title="The snow fox", body="A white fox of the north.")
        session.store(fox, Article(title="Desert life", body="Another fox lives in the desert."))
        await session.save_changes()

        # region sample_text_search
        a = fields(Article)
        match = text_search(a, '"snow fox" -desert')
        best = await session.query(Article).where(match).order_by(desc(match.rank)).limit(10).to_list()
        # endregion
        assert [each.id for each in best] == [fox.id]

        # region sample_text_search_modes
        await session.query(Article).where(text_search(a, "snow & fo:*", mode=TextSearch.RAW)).to_list()
        await session.query(Article).where(text_search(a, "white fox", mode=TextSearch.PHRASE)).to_list()
        # endregion

        # region sample_ngram_search
        partial = await session.query(Article).where(col(a.title).ngram_search("now fo")).to_list()
        # endregion
        assert [each.id for each in partial] == [fox.id]
