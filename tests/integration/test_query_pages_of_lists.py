"""Lists of a page of documents, a few of their items, and queries that run again with other values."""

from collections.abc import AsyncIterator
from enum import IntEnum
from uuid import uuid4

import pytest
from pydantic import BaseModel
from sqlalchemy import func

from pymarten import (
    AutoCreate,
    DocumentStore,
    Index,
    MultipleDocumentsError,
    Query,
    QuerySession,
    StoreOptions,
    TenancyStyle,
)
from tests.database import MartenDatabases
from tests.loose import each, fields

LISTS = "LinqTests.select_many_regressions"
FIRST = "LinqTests.first_and_single_after_select_many"
GROUPS = "LinqTests.group_by_predicate_aggregates"
PLANS = "LinqTests.query_plan_index_details"
SUMS = "LinqTests.collection_aggregate_predicates"
FILTERS = "LinqTests.collection_filter_improvements"


class Color(IntEnum):
    RED = 0
    BLUE = 1
    GREEN = 2


class Line(BaseModel):
    name: str
    number: int


class Order(BaseModel):
    id: int
    number: int
    color: Color = Color.RED
    flag: bool = False
    tags: list[str] = []
    numbers: list[int] = []
    lines: list[Line] = []


ORDERS = [
    Order(
        id=n,
        number=10 - n,
        color=list(Color)[n % 3],
        flag=n % 2 == 0,
        tags=[f"tag-{k}" for k in range(n % 4)],
        numbers=[n, n + 1][: n % 3],
        lines=[Line(name="abc"[k], number=30 * n + k) for k in range(n % 4)],
    )
    for n in range(1, 10)
]
o = fields(Order)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"pages_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Order, indexes=[Index("number", name="by_number")])
        for tenant, orders in (("one", ORDERS), ("two", ORDERS[:4])):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(*orders)
                await session.save_changes()
        yield store


@pytest.fixture
async def session(store: DocumentStore) -> AsyncIterator[QuerySession]:
    async with store.query_session(tenant="one") as session:
        yield session


@pytest.mark.baseline(
    f"{LISTS}.paged_parents_are_their_own_cte",
    f"{LISTS}.paged_any_asks_the_page",
    f"{LISTS}.paged_first_limits_the_flattened_rows",
    f"{LISTS}.the_projection_runs_over_the_flattened_rows",
)
@pytest.mark.parametrize(("offset", "limit"), [(0, 3), (1, 3), (3, 1), (20, 5)])
async def test_the_items_of_a_page(session: QuerySession, offset: int, limit: int) -> None:
    line, tag = each(o.lines), each(o.tags)
    page = sorted(ORDERS, key=lambda order: order.number)[offset : offset + limit]
    query = session.query(Order).order_by(o.number).offset(offset).limit(limit).from_self()
    lines = query.join(line).order_by(o.number, line.number).select(line.name, line.number)
    expected = [(item.name, item.number) for order in page for item in order.lines]
    assert await lines.to_list() == expected
    assert await lines.count() == len(expected)
    assert await lines.exists() == bool(expected)
    assert await lines.first() == (expected[0] if expected else None)
    assert await lines.offset(1).limit(2).to_list() == expected[1:3]
    tags = query.join(tag).order_by(o.number, tag).select(tag)
    assert await tags.to_list() == [each_tag for order in page for each_tag in order.tags]


@pytest.mark.baseline(
    f"{FIRST}.first_limits_the_flattened_rows_to_one_and_not_the_parents",
    f"{FIRST}.first_or_default_limits_the_flattened_value_rows_to_one",
    f"{FIRST}.single_limits_the_flattened_rows_to_two",
    f"{FIRST}.single_limits_the_flattened_value_rows_to_two",
)
async def test_one_of_all_items(session: QuerySession) -> None:
    line, number = each(o.lines), each(o.numbers)
    lines = session.query(Order).join(line).order_by(o.id, line.number)
    numbers = session.query(Order).join(number).select(number).order_by(o.id, number)
    assert await lines.select(line.name, line.number).first() == ("a", 30)
    assert await numbers.first() == 1
    assert await lines.where(line.number == 61).select(line.name).one() == "b"
    assert await numbers.where(number == 6).to_list() == [6]
    with pytest.raises(MultipleDocumentsError):
        await lines.where(line.name == "a").select(line.number).one()
    with pytest.raises(MultipleDocumentsError):
        await numbers.where(number.in_([1, 2])).one_or_none()


def above(session: QuerySession, limit: int) -> Query[tuple[Color, int]]:
    """A query that is used again and again, as compiled queries of .NET are."""
    count = func.count().filter(o.number > limit)
    return session.query(Order).group_by(o.color).select(o.color, count).order_by(count.desc(), o.color)


@pytest.mark.baseline(
    f"{GROUPS}.compiled_group_predicates_rebind_values_and_tenants",
    f"{GROUPS}.duplicated_nullable_has_value_remains_explicitly_unsupported",
)
async def test_groups_count_what_fits(store: DocumentStore) -> None:
    for tenant, orders in (("one", ORDERS), ("two", ORDERS[:4])):
        async with store.query_session(tenant=tenant) as session:
            for limit in (2, 8, 4):
                counts = dict.fromkeys({order.color for order in orders}, 0)
                for order in orders:
                    counts[order.color] += order.number > limit
                expected = sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))
                assert await above(session, limit).to_list() == expected


@pytest.mark.baseline(f"{GROUPS}.boolean_predicates_over_grouped_joins_keep_their_cte_aliases")
async def test_groups_of_a_join_count_what_fits(session: QuerySession) -> None:
    right = fields(Order, alias="right_side")
    count = func.count().filter(right.flag)
    query = session.query(Order).where(o.number > 0).join(right, right.id == o.id)
    counts = await query.group_by(o.color).select(o.color, count).to_list()
    assert dict(counts) == {color: sum(order.flag for order in ORDERS if order.color == color) for color in Color}


@pytest.mark.baseline(f"{SUMS}.aggregate_in_compiled_query_rebinds", f"{SUMS}.combined_with_other_filters")
async def test_sums_of_items_with_other_conditions(session: QuerySession) -> None:
    for limit in (100, 300, 500):
        found = session.query(Order).where(o.lines.sum(lambda x: x.number) > limit).order_by(o.id).select(o.id)
        expected = [order for order in ORDERS if sum(x.number for x in order.lines) > limit]
        assert await found.to_list() == [order.id for order in expected]
        found = found.where(o.lines.any(lambda x: x.number > 200))
        assert await found.to_list() == [order.id for order in expected if any(x.number > 200 for x in order.lines)]


@pytest.mark.baseline(
    f"{PLANS}.an_index_scan_names_its_index_condition_and_direction",
    f"{PLANS}.a_sequential_scan_reports_its_filter_and_with_analyze_the_rows_it_removed",
)
async def test_plans_say_which_index_is_used(store: DocumentStore) -> None:
    async with store.lightweight_session(tenant="one") as session:
        session.store(*(Order(id=n, number=n) for n in range(100, 3000)))
        await session.save_changes()
        plan = await session.query(Order).where(o.number == 2222).explain()
        assert "by_number" in plan  # Read directly, or through a bitmap.
        assert "Index Cond" in plan
        plan = await session.query(Order).where(o.flag).explain(analyze=True)
        assert "Filter" in plan
        assert "Rows Removed by Filter" in plan
