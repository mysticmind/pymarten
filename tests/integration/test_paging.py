"""Pages and numbers of results are the same as those of Python lists. From ``LinqTests``."""

from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any

import pytest
from pydantic import BaseModel
from sqlalchemy import func

from pymarten import AutoCreate, DocumentStore, QuerySession, StoreOptions
from tests.database import MartenDatabases
from tests.loose import each, fields

COUNTS = "LinqTests.paging_regressions"
PAGES = "LinqTests.statistics_and_paged_list"


class Child(BaseModel):
    value: int


class Doc(BaseModel):
    id: int
    color: str
    children: list[Child] = []
    tags: list[int] = []


d = fields(Doc)
c, t = each(d.children), each(d.tags)
DOCS = [
    Doc(
        id=i,
        color=["red", "green", "blue"][i % 3],
        children=[Child(value=n) for n in range(1, i % 4 + 1)],
        tags=[i % 6, (i + 1) % 6],
    )
    for i in range(1, 11)
]
CHILDREN = [child for doc in DOCS for child in doc.children]
TAGS = [tag for doc in DOCS for tag in doc.tags]
COLORS = ["blue", "green", "red"]


@pytest.fixture
async def session(marten_databases: MartenDatabases) -> AsyncIterator[QuerySession]:
    async with DocumentStore(
        marten_databases.new(None), StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    ) as store:
        await store.bulk_insert(DOCS)
        async with store.query_session() as session:
            yield session


SHAPES: list[Any] = [
    pytest.param(lambda q: q.order_by(d.id), DOCS, id="documents"),
    pytest.param(
        lambda q: q.order_by(d.id.desc()),
        DOCS[::-1],
        id="last first",
        marks=pytest.mark.baseline(f"{COUNTS}.order_by_descending_skip_take"),
    ),
    pytest.param(
        lambda q: q.where(d.id > 3).order_by(d.id),
        DOCS[3:],
        id="some",
        marks=pytest.mark.baseline(f"{COUNTS}.where_then_take"),
    ),
    pytest.param(
        lambda q: q.order_by(d.id).select(d.id),
        [doc.id for doc in DOCS],
        id="values",
        marks=pytest.mark.baseline(
            f"{COUNTS}.select_scalar_then_take",
            f"{COUNTS}.return_the_correct_number_of_results",
            f"{COUNTS}.return_the_correct_number_of_results_when_skip_take_is_after_select_statement",
            f"{COUNTS}.return_the_correct_number_of_results_when_skip_take_is_before_select_statement",
        ),
    ),
    pytest.param(
        lambda q: q.select(d.color).distinct().order_by(d.color),
        COLORS,
        id="different values",
        marks=pytest.mark.baseline(f"{COUNTS}.distinct_then_take"),
    ),
    pytest.param(
        lambda q: q.join(c).order_by(d.id, c.value).select(c),
        CHILDREN,
        id="items",
        marks=pytest.mark.baseline(
            f"{COUNTS}.select_many_then_take",
            f"{COUNTS}.select_many_then_skip",
            f"{COUNTS}.select_many_then_skip_take",
        ),
    ),
    pytest.param(
        lambda q: q.join(c).where(c.value > 1).order_by(d.id, c.value).select(c),
        [child for child in CHILDREN if child.value > 1],
        id="some items",
        marks=pytest.mark.baseline(f"{COUNTS}.select_many_where_then_take"),
    ),
    pytest.param(
        lambda q: q.join(t).order_by(t).select(t),
        sorted(TAGS),
        id="numbers",
        marks=pytest.mark.baseline(f"{COUNTS}.select_many_scalar_then_take"),
    ),
    pytest.param(
        lambda q: q.join(t).select(t).distinct().order_by(t),
        sorted(set(TAGS)),
        id="different numbers",
        marks=pytest.mark.baseline(f"{COUNTS}.select_many_distinct_then_take"),
    ),
    pytest.param(
        lambda q: q.group_by(d.color).order_by(d.color).select(d.color, func.count()),
        [(color, sum(doc.color == color for doc in DOCS)) for color in COLORS],
        id="groups",
        marks=pytest.mark.baseline(f"{COUNTS}.group_by_then_take"),
    ),
]


@pytest.mark.baseline(f"{COUNTS}.any_after_skip", f"{COUNTS}.any_after_skip_take")
@pytest.mark.parametrize(("shape", "everything"), SHAPES)
async def test_counts(session: QuerySession, shape: Callable[[Any], Any], everything: Sequence[object]) -> None:
    query = shape(session.query(Doc))
    for offset, limit in [
        *((0, limit) for limit in (0, 1, 3, 10, 25)),
        *((offset, None) for offset in (0, 1, 4, 10, 25)),
        *[(4, 3), (8, 5), (10, 3), (15, 2), (2, 25), (3, 0)],
    ]:
        page = query.offset(offset) if limit is None else query.offset(offset).limit(limit)
        expected = list(everything[offset:] if limit is None else everything[offset : offset + limit])
        assert await page.to_list() == expected
        assert await page.count() == len(expected), (offset, limit)
        assert await page.exists() == bool(expected), (offset, limit)


@pytest.mark.baseline(f"{COUNTS}.skip_take_then_select_many", f"{COUNTS}.skip_then_select_many")
async def test_items_of_a_page(session: QuerySession) -> None:
    for offset, limit in [(0, 3), (4, 3), (8, 5), (10, 3), (2, 25), (3, 0), (1, None)]:
        page = session.query(Doc).order_by(d.id).offset(offset)
        page = (page if limit is None else page.limit(limit)).from_self()
        docs = DOCS[offset:] if limit is None else DOCS[offset : offset + limit]
        children = [child for doc in docs for child in doc.children]
        assert await page.join(c).count() == len(children)
        assert await page.join(c).order_by(d.id, c.value).select(c).to_list() == children


@pytest.mark.baseline(
    *(
        f"{PAGES}.{name}"
        for name in (
            "can_return_paged_result",
            "can_return_paged_result_async",
            "can_return_paged_result_using_separate_count_query",
            "can_get_the_total_in_results",
            "can_get_the_total_in_results_async",
            "check_computed_pagecount",
            "check_total_items_count",
            "check_has_previous_page",
            "check_has_no_previous_page",
            "check_has_next_page",
            "check_has_no_next_page",
            "check_is_first_page",
            "check_is_not_first_page",
            "check_is_last_page",
            "check_is_not_last_page",
            "check_first_item_on_page",
            "check_last_item_on_page",
            "zero_records_document_should_return_pagedlist_gracefully",
            "check_query_with_where_clause_followed_by_to_pagedlist",
        )
    )
)
@pytest.mark.parametrize(("shape", "everything"), [*SHAPES, pytest.param(lambda q: q.where(d.id > 99), [], id="none")])
async def test_pages(session: QuerySession, shape: Callable[[Any], Any], everything: Sequence[object]) -> None:
    total = len(everything)
    for size in (1, 3, 10, 100):
        count = -(-total // size)
        for number in range(1, count + 2):
            page = await shape(session.query(Doc)).to_page(number, size)
            start = (number - 1) * size
            items = list(everything[start : start + size])
            assert (page.items, page.total, page.page_count) == (items, total, count)
            assert (page.has_previous, page.has_next) == (number > 1, number < count)
            assert (page.first, page.last) == ((start + 1, start + len(items)) if items else (0, 0))


@pytest.mark.baseline(
    f"{PAGES}.can_get_the_total_in_batch_query",
    f"{PAGES}.can_get_the_total_from_a_compiled_query_running_in_a_batch",
    f"{PAGES}.can_get_the_total_from_a_compiled_query",
    f"{PAGES}.try_to_use_in_compiled_query",
)
async def test_pages_in_a_batch(session: QuerySession) -> None:
    some, every = await session.batch(
        session.query(Doc).where(d.id > 3).order_by(d.id).to_page(2, 5),
        session.query(Doc).order_by(d.id).to_page(1, 2),
    )
    assert (some.items, some.total) == (DOCS[8:], 7)
    assert (every.items, every.total) == (DOCS[:2], 10)


@pytest.mark.baseline(
    f"{PAGES}.statistics_over_a_where_after_paging_count_what_the_page_was_cut_from",
    f"{PAGES}.statistics_over_a_second_page_count_what_the_second_page_was_cut_from",
)
async def test_pages_of_pages(session: QuerySession) -> None:
    first = session.query(Doc).where(d.id > 2).order_by(d.id).limit(6).from_self()
    page = await first.where(d.id >= 5).to_page(1, 3)
    assert (page.items, page.total) == (DOCS[4:7], 4)


@pytest.mark.baseline(
    f"{PAGES}.invalid_pagenumber_should_throw_exception", f"{PAGES}.invalid_pagesize_should_throw_exception"
)
@pytest.mark.parametrize(("number", "size"), [(0, 10), (-1, 10), (1, 0), (1, -1)])
async def test_no_such_page(session: QuerySession, number: int, size: int) -> None:
    with pytest.raises(ValueError, match="start at 1"):
        await session.query(Doc).to_page(number, size)
