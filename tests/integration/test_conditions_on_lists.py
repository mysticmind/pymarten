"""``child_collection_queries`` and ``order_by_clauses``: the same answers as Python, however documents are stored."""

import random
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field

from pymarten import AutoCreate, Casing, DocumentStore, JsonOptions, StoreOptions, desc
from tests.database import MartenDatabases
from tests.loose import fields

NOW = datetime(2026, 6, 1, 12, tzinfo=UTC)
TEXTS = ["Orange", "Red", "one", "other", "Blue", "two"]


class Color(IntEnum):
    RED = 0
    BLUE = 1
    GREEN = 2


class Child(BaseModel):
    text: str
    moment: datetime | None = None


class Inner(BaseModel):
    number: int = 0
    numbers: list[int] = []
    children: list[Child] | None = None


class Target(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    number: int = 0
    text: str = ""
    other: str = ""
    color: Color = Color.RED
    numbers: list[int] | None = None
    texts: list[str] | None = None
    children: list[Child] | None = None
    inner: Inner | None = None


def some_children(rng: random.Random) -> list[Child] | None:
    if rng.random() < 0.25:
        return None
    return [
        Child(text=rng.choice(TEXTS), moment=rng.choice([None, NOW + timedelta(days=rng.randint(-9, 9))]))
        for _ in range(rng.randint(0, 3))
    ]


def some_targets() -> list[Target]:
    rng = random.Random(2401)  # noqa: S311
    return [
        Target(
            number=rng.randint(0, 5),
            text=rng.choice(TEXTS),
            other=rng.choice(TEXTS),
            color=rng.choice(list(Color)),
            numbers=rng.choice([None, [], [1], [1, 2, 3]]),
            texts=rng.choice([None, [], rng.sample(TEXTS, 2), rng.sample(TEXTS, 3)]),
            children=some_children(rng),
            inner=rng.choice([None, Inner(number=n, numbers=[1] * rng.randint(0, 2), children=some_children(rng))]),
        )
        for n in range(600)
    ]


TARGETS = some_targets()
t = fields(Target)


def starts(found: Target) -> bool:
    return any(child.text.startswith("o") for child in found.children or ())


def deep(found: Target) -> Inner | None:
    return found.inner if found.inner is not None and found.inner.children is not None else None


o_child = t.children.any(lambda c: c.text.startswith("o"))
has_inner = sa.and_(t.inner.is_not(None), t.inner.children.is_not(None))
CONDITIONS: dict[str, tuple[Any, Callable[[Target], bool]]] = {
    "children": (t.children.any(), lambda x: bool(x.children)),
    "no children": (~t.children.any(), lambda x: not x.children),
    "a child": (o_child, starts),
    "a child and more": (sa.and_(t.color == Color.BLUE, o_child), lambda x: x.color is Color.BLUE and starts(x)),
    "a child or else": (sa.or_(t.color == Color.BLUE, o_child), lambda x: x.color is Color.BLUE or starts(x)),
    "numbers": (t.numbers.any(), lambda x: bool(x.numbers)),
    "no numbers": (~t.numbers.any(), lambda x: not x.numbers),
    "inner numbers": (
        sa.and_(has_inner, t.inner.numbers.any()),
        lambda x: (inner := deep(x)) is not None and bool(inner.numbers),
    ),
    "no inner numbers": (
        sa.and_(has_inner, ~t.inner.numbers.any()),
        lambda x: (inner := deep(x)) is not None and not inner.numbers,
    ),
    "inner children": (
        sa.and_(has_inner, t.inner.children.any()),
        lambda x: (inner := deep(x)) is not None and bool(inner.children),
    ),
    "no inner children": (
        sa.and_(has_inner, ~t.inner.children.any()),
        lambda x: (inner := deep(x)) is not None and not inner.children,
    ),
    "a text": (
        t.texts.any(lambda each: each.startswith("o")),
        lambda x: any(each.startswith("o") for each in x.texts or ()),
    ),
    "with red": (
        sa.and_(t.texts.is_not(None), t.text == "Orange", t.texts.contains("Red")),
        lambda x: x.texts is not None and x.text == "Orange" and "Red" in x.texts,
    ),
    "without red": (
        sa.and_(t.texts.is_not(None), ~t.texts.contains("Red"), t.text == "Orange"),
        lambda x: x.texts is not None and x.text == "Orange" and "Red" not in x.texts,
    ),
    "with red and one": (
        sa.and_(t.texts.is_not(None), t.text == "Orange", t.texts.contains("Red"), t.other == "one"),
        lambda x: x.texts is not None and x.text == "Orange" and "Red" in x.texts and x.other == "one",
    ),
    "a moment": (
        t.children.any(lambda c: c.moment <= NOW),
        lambda x: any(c.moment is not None and c.moment <= NOW for c in x.children or ()),
    ),
}

COLUMNS = ["number", "text", "color", "numbers"]


@pytest.fixture(params=["plain", "camel", "columns"])
async def store(request: pytest.FixtureRequest, marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"on_lists_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        json=JsonOptions(casing=Casing.CAMEL if request.param == "camel" else Casing.DEFAULT),
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Target, duplicated=COLUMNS if request.param == "columns" else [])
        await store.bulk_insert(TARGETS)
        yield store


CHILDREN = "LinqTests.child_collection_queries"


@pytest.mark.baseline(
    f"{CHILDREN}.run_query", f"{CHILDREN}.run_query_with_camel_casing", f"{CHILDREN}.with_duplicated_fields"
)
async def test_conditions_on_lists(store: DocumentStore) -> None:
    async with store.query_session() as session:
        for name, (condition, holds) in CONDITIONS.items():
            expected = {target.id for target in TARGETS if holds(target)}
            assert 0 < len(expected) < len(TARGETS), name
            assert set(await session.query(Target).where(condition).select(t.id).to_list()) == expected, name


@pytest.mark.baseline("LinqTests.order_by_clauses.with_duplicated_fields")
async def test_orders(store: DocumentStore) -> None:
    def key(target: Target) -> tuple[str, str]:
        return target.text, str(target.id)

    texts = sa.collate(t.text, "C")
    async with store.query_session() as session:

        async def ids(*order: Any, limit: int = len(TARGETS)) -> list[UUID]:  # noqa: ANN401
            found: list[UUID] = await session.query(Target).order_by(*order).limit(limit).select(t.id).to_list()
            return found

        by_text = sorted(TARGETS, key=key)
        reverse = sorted(sorted(TARGETS, key=lambda x: str(x.id)), key=lambda x: x.text, reverse=True)
        assert await ids(texts, t.id) == [x.id for x in by_text]
        assert await ids(desc(texts), t.id) == [x.id for x in reverse]
        for order, given, sign in (
            ((t.number, texts, t.id), by_text, 1),
            ((t.number, desc(texts), t.id), reverse, 1),
            ((desc(t.number), texts, t.id), by_text, -1),
        ):
            expected = sorted(given, key=lambda x: sign * x.number)
            assert await ids(*order, limit=10) == [x.id for x in expected[:10]]
        inner = await session.query(Target).order_by(desc(t.inner.number)).select(t.inner.number).to_list()
        numbers = sorted((x.inner.number for x in TARGETS if x.inner is not None), reverse=True)
        # As in .NET, those without a value come first when the order is descending.
        assert inner == [None] * (len(TARGETS) - len(numbers)) + numbers
