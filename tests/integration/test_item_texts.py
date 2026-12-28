"""Conditions on the texts in lists, compared with what Python finds. From ``LinqTests``."""

import random
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields

FILTERS = "LinqTests.jsonpath_string_all_contains_filters"


class Line(BaseModel):
    item: str | None
    number: int
    amounts: list[int] = []


class Order(BaseModel):
    id: int
    lines: list[Line] = []
    tags: list[str | None] = []


def _orders() -> list[Order]:
    chosen = random.Random(20260711)  # noqa: S311
    orders = [
        Order(
            id=number,
            lines=[
                Line(
                    item=f"item-{chosen.randrange(20)}",
                    number=chosen.randrange(101),
                    amounts=[chosen.randrange(101), chosen.randrange(101)],
                )
                for _ in range(5)
            ]
            + ([Line(item="sentinel", number=-1)] if number % 10 == 0 else []),
            tags=[f"tag-{chosen.randrange(10)}" for _ in range(3)],
        )
        for number in range(1, 41)
    ]
    odd = ["we!rd (item) 50%", "it'em ok", 'he said "hi" \\path', "under_score", "new\nline", "$^.*[a]{2}|+?"]
    return [
        *orders,
        Order(id=50, lines=[Line(item=None, number=1)], tags=["tag-1", None]),
        Order(id=51),
        Order(id=52, lines=[Line(item=text, number=number) for number, text in enumerate(odd, 3)]),
        Order(id=53, lines=[Line(item="uniform", number=number) for number in range(60, 64)]),
        Order(id=54, lines=[Line(item="ITEM-MiXeD", number=42)], tags=["TAG-1"]),
    ]


ORDERS = _orders()
o = fields(Order)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.new(None), StoreOptions(auto_create=AutoCreate.ALL)) as store:
        async with store.lightweight_session() as session:
            session.store(*ORDERS)
            await session.save_changes()
        yield store


async def check(store: DocumentStore, *questions: tuple[Any, Callable[[Order], bool]]) -> None:
    async with store.query_session() as session:
        for condition, matches in questions:
            expected = [order.id for order in ORDERS if matches(order)]
            assert expected, "the question must have an answer"
            assert await session.query(Order).where(condition).order_by(o.id).select(o.id).to_list() == expected


def has(test: Callable[[str], bool]) -> Callable[[Order], bool]:
    return lambda order: any(line.item is not None and test(line.item) for line in order.lines)


@pytest.mark.baseline(
    f"{FILTERS}.starts_with_uses_parameterized_jsonpath",
    f"{FILTERS}.starts_with_ignore_case_uses_like_regex",
    f"{FILTERS}.ends_with_uses_anchored_like_regex",
    f"{FILTERS}.contains_uses_like_regex_and_escapes_metacharacters",
)
async def test_parts_of_texts(store: DocumentStore) -> None:
    await check(
        store,
        (o.lines.any(lambda line: line.item.startswith("item-1")), has(lambda text: text.startswith("item-1"))),
        (
            o.lines.any(lambda line: line.item.istartswith("item-m")),
            has(lambda text: text.lower().startswith("item-m")),
        ),
        (o.lines.any(lambda line: line.item.endswith("-19")), has(lambda text: text.endswith("-19"))),
        (o.lines.any(lambda line: line.item.iendswith("MIXED")), has(lambda text: text.lower().endswith("mixed"))),
        (o.lines.any(lambda line: line.item.contains("(item)")), has(lambda text: "(item)" in text)),
        (o.lines.any(lambda line: line.item.icontains("EM-1")), has(lambda text: "em-1" in text.lower())),
    )


@pytest.mark.baseline(f"{FILTERS}.string_values_with_quotes_and_backslashes_are_safe")
@pytest.mark.parametrize(
    "part", ["it'em", 'said "hi" \\path', "50%", "r_s", "w\nl", "$^.*[a]", "{2}|+?", "\\", "%", "_"]
)
async def test_special_characters(store: DocumentStore, part: str) -> None:
    await check(store, (o.lines.any(lambda line: line.item.contains(part)), has(lambda text: part in text)))
    async with store.query_session() as session:
        unsafe = o.lines.any(lambda line: line.item.contains("nope'; drop table students; --"))
        assert not await session.query(Order).where(unsafe).exists()


@pytest.mark.baseline(f"{FILTERS}.mixed_string_and_numeric_predicate_is_one_jsonpath")
async def test_texts_and_numbers_of_the_same_item(store: DocumentStore) -> None:
    await check(
        store,
        (
            o.lines.any(lambda line: line.item.startswith("item-1") & (line.number > 50)),
            lambda order: any((line.item or "").startswith("item-1") and line.number > 50 for line in order.lines),
        ),
    )


@pytest.mark.baseline(f"{FILTERS}.complex_element_contains_uses_containment")
async def test_a_whole_item(store: DocumentStore) -> None:
    sentinel = Line(item="sentinel", number=-1)
    await check(store, (o.lines.contains(sentinel), lambda order: sentinel in order.lines))


@pytest.mark.baseline(
    f"{FILTERS}.all_with_inequality_uses_negated_jsonpath",
    f"{FILTERS}.negated_all_reverses_cleanly",
    f"{FILTERS}.all_with_equality_now_uses_jsonpath",
    f"{FILTERS}.all_with_string_method",
)
async def test_all_items(store: DocumentStore) -> None:
    await check(
        store,
        (o.lines.all(lambda line: line.number > 10), lambda order: all(line.number > 10 for line in order.lines)),
        (~o.lines.all(lambda line: line.number > 10), lambda order: any(line.number <= 10 for line in order.lines)),
        (o.lines.all(lambda line: line.item == "uniform"), lambda order: all(x.item == "uniform" for x in order.lines)),
        (
            o.lines.all(lambda line: line.item.startswith("uni")),
            lambda order: all((line.item or "").startswith("uni") for line in order.lines),
        ),
        (
            o.tags.all(lambda tag: tag.startswith("tag")),
            lambda order: all((x or "").startswith("tag") for x in order.tags),
        ),
        (
            o.tags.any(lambda tag: tag.startswith("TAG")),
            lambda order: any((x or "").startswith("TAG") for x in order.tags),
        ),
    )
