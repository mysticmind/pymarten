"""Other ways to read documents: as JSON, one after the other, and in pages that follow each other."""

import base64
import json
from collections.abc import AsyncIterator
from contextlib import aclosing
from datetime import date, timedelta
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    Casing,
    ConfigurationError,
    CursorPage,
    DocumentStore,
    EnumStorage,
    JsonOptions,
    MultipleDocumentsError,
    NoDocumentError,
    StoreOptions,
    TenancyStyle,
)
from tests.database import MartenDatabases
from tests.loose import each, fields

STREAMING = "DocumentDbTests.streaming_json_results"
PAGING = "DocumentDbTests.cursor_paging_tests"
NULLS = "DocumentDbTests.cursor_paging_with_nullable_keys"
JSON = "DocumentDbTests.json_streaming_regressions"


class Color(Enum):
    RED = 0
    DARK_BLUE = 1


class Code(RootModel[str], frozen=True):
    pass


class Item(BaseModel):
    id: int
    name: str = ""
    rank: int | None = None
    day: date | None = None
    price: Decimal = Decimal(0)
    span: timedelta = timedelta()
    color: Color = Color.RED
    code: Code | None = None
    tags: list[str] = []


class Tag(BaseModel):
    id: str


i = fields(Item)
ITEMS = [
    Item(
        id=number,
        name=f'n{number % 3} "é"',
        rank=None if number % 4 == 0 else number % 5,
        day=None if number % 3 == 0 else date(2024, 1, 1 + number % 2),
        price=Decimal(number) / 4,
        span=timedelta(hours=number % 6),
        color=Color(number % 2),
        code=Code(f"c{number % 4}") if number % 7 else None,
        tags=["a", "b", "c"][: number % 4],
    )
    for number in range(1, 24)
]


@pytest.fixture(params=[JsonOptions(), JsonOptions(casing=Casing.CAMEL, enums=EnumStorage.STRING)])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    schema = f"reading_{uuid4().hex}"
    options = StoreOptions(schema=schema, auto_create=AutoCreate.CREATE_OR_UPDATE, json=request.param)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Item, duplicated=["rank"], soft_deleted=True)
        async with store.lightweight_session() as session:
            session.store(*ITEMS)
            await session.save_changes()
        yield store


@pytest.mark.baseline(
    "LinqTests.AsyncEnumerable.query_to_async_enumerable",
)
async def test_streams(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        query = session.query(Item).order_by(i.id)
        assert [item async for item in query.stream(batch_size=5)] == ITEMS
        assert [found async for found in query.where(i.id > 20).select(i.id, i.color).stream()] == [
            (item.id, item.color) for item in ITEMS if item.id > 20
        ]
        # The session can do other things meanwhile, and leaving early is fine.
        async with aclosing(query.stream(batch_size=2)) as items:
            async for item in items:
                assert await session.load(Item, item.id) == item
                if item.id == 5:
                    break
        assert await query.count() == len(ITEMS)
        with pytest.raises(ConfigurationError, match="batch"):
            await session.batch(anext(query.stream()), query.count())


@pytest.mark.baseline(
    "DocumentDbTests.document_session_find_json_Tests.when_find_then_a_json_should_be_returned",
    "DocumentDbTests.document_session_find_json_Tests.when_find_then_a_null_should_be_returned",
    "DocumentDbTests.get_raw_json_Tests.when_get_json_then_raw_json_should_be_returned",
    f"{STREAMING}.stream_by_id_miss",
    f"{STREAMING}.stream_by_int_id_hit",
    f"{STREAMING}.stream_many_with_no_hits",
    f"{STREAMING}.stream_many_with_multiple_hits",
    f"{STREAMING}.stream_many_with_one_hit",
    f"{STREAMING}.first_or_default_returns_first",
    f"{STREAMING}.first_or_default_returns_default",
    f"{STREAMING}.single_returns_only_match",
    f"{STREAMING}.single_throws_when_none_found",
    f"{STREAMING}.single_throws_when_more_than_one_found",
    f"{STREAMING}.single_or_default_returns_default_when_none_found",
    f"{STREAMING}.use_select_to_another_type_as_json",
    f"{STREAMING}.stream_one_with_linq_miss",
    f"{STREAMING}.stream_one_with_linq_hit",
    f"{STREAMING}.try_stream_single_with_linq_miss",
    f"{STREAMING}.try_stream_single_with_linq_hit",
    f"{STREAMING}.try_stream_single_with_more_than_one_hit_throws",
    f"{STREAMING}.to_list",
    f"{STREAMING}.to_list_async",
    f"{STREAMING}.first_returns_first",
    f"{STREAMING}.first_async_returns_first",
    f"{STREAMING}.first_or_default_returns_first_async",
    f"{STREAMING}.first_or_default_async_returns_default",
    f"{STREAMING}.single_returns_first_and_only",
    f"{STREAMING}.single_async_returns_only_match",
    f"{STREAMING}.single_async_returns_first_and_only",
    f"{STREAMING}.single_async_throws_when_none_returned",
    f"{STREAMING}.single_async_throws_when_more_than_one_returned",
    f"{STREAMING}.single_or_default_returns_first",
    f"{STREAMING}.single_or_default_returns_first_async",
    f"{STREAMING}.single_or_default_throws_when_more_than_one_found",
    f"{STREAMING}.single_or_default_async_returns_default_when_none_found",
    f"{STREAMING}.use_select_to_anonymous_type_with_first_as_json",
    f"{STREAMING}.stream_json_single_throws_like_to_json_single_when_more_than_one_matches",
    f"{STREAMING}.stream_json_single_throws_like_to_json_single_when_nothing_matches",
    f"{STREAMING}.stream_json_single_writes_the_only_match",
    f"{STREAMING}.select_many_with_select_and_as_json",
    f"{JSON}.stream_array_of_enum_as_string_projection_emits_valid_json",
    f"{JSON}.stream_array_of_string_projection_emits_valid_json",
    f"{JSON}.stream_array_of_string_projection_escapes_embedded_special_characters",
    f"{JSON}.stream_array_of_int_projection_still_emits_valid_json",
    f"{JSON}.stream_array_of_jsonb_documents_still_emits_valid_json",
    "DocumentDbTests.streaming_json_results.first_returns_first_line",
    "DocumentDbTests.streaming_json_results.first_async_returns_first_line",
    "DocumentDbTests.streaming_json_results.first_or_default_returns_first_line",
    "DocumentDbTests.streaming_json_results.first_or_default_returns_first_line_async",
    "DocumentDbTests.streaming_json_results.single_or_default_returns_first_and_only_line",
    "DocumentDbTests.streaming_json_results.single_or_default_returns_first_line_async",
)
async def test_json(store: DocumentStore) -> None:
    is_camel = store.options.json.casing is Casing.CAMEL
    async with store.lightweight_session() as session:
        assert (text := await session.load_json(Item, 1)) is not None
        assert json.loads(text)["name" if is_camel else "Name"] == ITEMS[0].name
        assert await session.load_json(Item, 99) is None
        query = session.query(Item).order_by(i.id)
        everything = json.loads(await query.json().to_text())
        assert everything[0] == json.loads(text)
        assert len(everything) == len(ITEMS)
        for some in (query, query.where(i.id == 2), query.where(i.id > 99)):
            streamed = b"".join([part async for part in some.json().stream(batch_size=4)])
            assert streamed.decode() == await some.json().to_text()
        assert await query.json().first() == text
        assert await query.where(i.id == 1).json().one() == text
        assert await query.where(i.id == 1).json().one_or_none() == text
        assert await query.where(i.id == 99).json().one_or_none() is None
        assert await query.where(i.id == 99).json().first() is None
        with pytest.raises(NoDocumentError):
            await query.where(i.id == 99).json().one()
        with pytest.raises(MultipleDocumentsError):
            await query.json().one()
        with pytest.raises(MultipleDocumentsError):
            await query.json().one_or_none()
        third = query.where(i.id == 3)
        assert await third.select(i.color).json().to_text() == ('["DarkBlue"]' if is_camel else "[1]")
        assert json.loads(await third.select(i.id, i.name, i.price).json().one()) == [3, ITEMS[2].name, 0.75]
        summary = await third.select_as(dict, item_name=i.name, how_long=i.span, tags=i.tags).json().one()
        names = ("itemName", "howLong", "tags") if is_camel else ("ItemName", "HowLong", "Tags")
        assert summary == serialized(dict(zip(names, (ITEMS[2].name, "03:00:00", ["a", "b", "c"]), strict=True)))
        assert await query.select_as(dict, item_name=i.name).json().first() == serialized({names[0]: ITEMS[0].name})
        tag = each(i.tags)
        assert await third.join(tag).select(tag).json().to_text() == '["a","b","c"]'
        colors = session.query(Item).select(i.color).distinct().order_by(i.color)
        assert json.loads(await colors.json().to_text()) == (["DarkBlue", "Red"] if is_camel else [0, 1])


def serialized(value: Any) -> str:  # noqa: ANN401
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


@pytest.mark.baseline(
    f"{STREAMING}.stream_paged_json_array_wire_format_is_camel_case",
    f"{STREAMING}.stream_paged_json_array_total_reflects_filter",
    f"{STREAMING}.stream_paged_json_array_first_page",
    f"{STREAMING}.stream_paged_json_array_middle_page",
    f"{STREAMING}.stream_paged_json_array_last_partial_page",
    f"{STREAMING}.stream_paged_json_array_no_hits",
    f"{STREAMING}.stream_paged_json_array_page_beyond_end_of_nonempty_set",
    f"{STREAMING}.stream_paged_json_array_single_page",
    f"{STREAMING}.stream_paged_json_array_no_hits_beyond_first_page_has_previous_page",
    f"{STREAMING}.stream_paged_json_array_throws_for_page_size_below_one",
    f"{STREAMING}.stream_paged_json_array_throws_for_page_number_below_one",
)
async def test_pages_of_json(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Item).where(i.id <= 5).order_by(i.id).select(i.id).json()
        assert await query.to_page(2, size=2) == (
            '{"pageNumber":2,"pageSize":2,"totalItemCount":5,"pageCount":3,"hasNextPage":true,"hasPreviousPage":true,'
            '"items":[3,4]}'
        )
        last = json.loads(await query.to_page(3, size=2))
        assert (last["items"], last["hasNextPage"]) == ([5], False)
        none = json.loads(await session.query(Item).where(i.id > 99).json().to_page(1, size=2))
        assert (none["items"], none["totalItemCount"], none["pageCount"], none["hasNextPage"]) == ([], 0, 0, False)
        beyond = json.loads(await query.to_page(9, size=2))
        assert (beyond["items"], beyond["totalItemCount"], beyond["pageCount"]) == ([], 5, 3)
        assert (beyond["hasNextPage"], beyond["hasPreviousPage"]) == (False, True)
        single = json.loads(await query.to_page(1, size=5))
        assert (single["items"], single["pageCount"]) == ([1, 2, 3, 4, 5], 1)
        assert (single["hasNextPage"], single["hasPreviousPage"]) == (False, False)
        nothing = json.loads(await session.query(Item).where(i.id > 99).json().to_page(3, size=2))
        assert (nothing["totalItemCount"], nothing["hasNextPage"], nothing["hasPreviousPage"]) == (0, False, True)
        for number, size in ((0, 2), (1, 0), (1, -1)):
            with pytest.raises(ValueError, match=r"at 1|at least 1"):
                await query.to_page(number, size=size)


ORDERS = {
    "id": (i.id,),
    "id down": (i.id.desc(),),
    "name": (i.name, i.id),
    "rank": (i.rank, i.id.desc()),
    "rank down": (i.rank.desc(), i.id),
    "day and rank": (i.day.desc(), i.rank, i.id),
    "rank and day": (i.rank, i.day.desc(), i.id),
    "price": (i.price.desc(), i.id),
    "span": (i.span, i.id),
    "color": (i.color.desc(), i.name, i.id),
    "code": (i.code, i.id),
    "expression": (sa.func.lower(i.name).desc(), i.id.asc()),
    "sum": (i.id % 3, i.id),
}


@pytest.mark.baseline(
    f"{PAGING}.first_page_with_no_cursor_returns_items_and_next_cursor",
    f"{PAGING}.subsequent_page_with_cursor_returns_next_items_with_no_overlap",
    f"{PAGING}.last_page_has_fewer_rows_than_page_size_and_no_next_cursor",
    f"{PAGING}.exact_multiple_of_page_size_ends_with_no_next_cursor",
    f"{PAGING}.empty_result_set_yields_empty_page_and_no_cursor",
    f"{PAGING}.mixed_sort_directions_paginate_correctly",
    f"{PAGING}.duplicate_leading_sort_key_is_disambiguated_by_terminal_tie_breaker",
    f"{NULLS}.pages_through_every_row_with_a_nullable_int_leading_key",
    f"{NULLS}.pages_through_every_row_with_a_nullable_date_leading_key",
    f"{NULLS}.pages_through_every_row_with_two_nullable_keys",
)
@pytest.mark.parametrize("order", ORDERS.values(), ids=ORDERS.keys())
async def test_pages_that_follow_each_other(store: DocumentStore, order: tuple[Any, ...]) -> None:
    async with store.query_session() as session:
        query = session.query(Item).order_by(*order)
        expected = await query.to_list()
        for size in (1, 4, 22, 23, 50):
            found, cursor, pages = list[Item](), None, 0
            while pages == 0 or cursor:
                page = await query.page_after(cursor, size=size)
                found, cursor, pages = [*found, *page.items], page.next_cursor, pages + 1
            assert found == expected
            assert pages == -(-len(ITEMS) // size)
        nothing = session.query(Item).where(i.id > 99).order_by(*order)
        assert await nothing.page_after(None, size=5) == CursorPage([], None)
        selected = await query.select(i.name).json().page_after(None, size=2)
        assert selected.items == [serialized(item.name) for item in expected[:2]]
        assert (await query.page_after(selected.next_cursor, size=2)).items == expected[2:4]


def cursor_of(text: str) -> str:
    return f"v1:{base64.b64encode(text.encode()).decode()}"


@pytest.mark.baseline(
    f"{PAGING}.missing_order_by_throws",
    f"{PAGING}.non_unique_terminal_sort_key_throws",
    f"{PAGING}.non_positive_page_size_throws",
    f"{PAGING}.malformed_cursor_value_that_cannot_bind_to_key_type_throws_argument_exception",
)
async def test_wrong_cursors_and_orders(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Item).order_by(i.rank, i.id)
        assert (await query.page_after(cursor_of("[4, 0]"), size=2)).items != []
        wrong = ["", "x", "v1:", "v1:%", "v2:WzEsMl0=", cursor_of("5"), cursor_of("[1]"), cursor_of('["x", 1]')]
        for cursor in [*wrong, cursor_of("[1, null]"), cursor_of('[1, {"a": 1}]'), cursor_of("nope")]:
            with pytest.raises(ValueError, match="cursor"):
                await query.page_after(cursor, size=2)
        with pytest.raises(ValueError, match="size"):
            await query.page_after(None, size=0)
        for bad in (session.query(Item), session.query(Item).order_by(i.id, i.rank)):
            with pytest.raises(ConfigurationError, match="ends with id"):
                await bad.page_after(None, size=2)
        with pytest.raises(ConfigurationError, match="nulls"):
            await session.query(Item).order_by(i.rank.nulls_first(), i.id).page_after(None, size=2)
        with pytest.raises(ConfigurationError, match=r"distinct\(\)"):
            await query.distinct_on(i.rank).page_after(None, size=2)
        with pytest.raises(ConfigurationError, match="limit"):
            await query.limit(5).page_after(None, size=2)


async def test_pages_of_a_tenant(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"reading_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED
    )
    t = fields(Tag)
    async with DocumentStore(marten_databases.empty(), options) as store:
        for tenant in ("one", "two"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(*(Tag(id=f"{number}") for number in range(3)))
                await session.save_changes()
        async with store.query_session(tenant="one") as session:
            query = session.query(Tag).order_by(t.id)
            page = await query.page_after(None, size=2)
            assert (await query.page_after(page.next_cursor, size=2)).items == [Tag(id="2")]
            assert len([tag async for tag in query.for_all_tenants().stream()]) == 6
            with pytest.raises(ConfigurationError, match="one tenant"):
                await query.for_all_tenants().page_after(None, size=2)


@pytest.mark.baseline(
    "LinqTests.diagnostic_methods.retrieves_query_plan",
    "LinqTests.diagnostic_methods.retrieves_query_plan_with_where",
    "LinqTests.diagnostic_methods.retrieves_query_plan_with_where_and_all_options_enabled",
)
async def test_plans(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Item).where(i.name == "100% 'x'")
        plan = await query.explain()
        assert "mt_doc_item" in plan
        assert "actual" not in plan
        assert "actual" in await query.explain(analyze=True)


@pytest.mark.baseline(
    "LinqTests.is_subset_of_operator.Can_query_by_array",
    "LinqTests.is_super_set_of_operator.Can_query_by_array",
)
async def test_lists_with_several_values(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Item).order_by(i.id)
        assert await query.where(i.tags.contains_all(["b", "a"])).to_list() == [x for x in ITEMS if len(x.tags) >= 2]
        assert await query.where(i.tags.is_subset_of(["b", "a"])).to_list() == [x for x in ITEMS if len(x.tags) <= 2]


SEQUENCES = "CoreTests.next_sequence_value_tests"


@pytest.mark.baseline(
    f"{SEQUENCES}.next_sequence_value_returns_sequential_ints_with_qualified_string_name",
    f"{SEQUENCES}.next_sequence_value_as_long_handles_values_above_int32_max",
    f"{SEQUENCES}.next_sequence_value_honors_start_value",
)
async def test_sequences(store: DocumentStore) -> None:
    schema = store.options.schema
    async with store.lightweight_session() as session:
        async with session._connection() as connection:
            await connection.execute(t"create sequence {schema:i}.numbers start 5000000000")
        assert await session.next_sequence_value(f"{schema}.numbers") == 5000000000
        assert await session.next_sequence_value(f"{schema}.numbers") == 5000000001
