"""PostgreSQL gives the same answers as Python does for the same conditions."""

from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from operator import eq, ge, gt, le, lt, ne
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, RootModel

from pymarten import AutoCreate, DocumentStore, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields


class Color(Enum):
    RED = 0
    GREEN = 1
    BLUE = 2


class Code(RootModel[str], frozen=True):
    pass


class Child(BaseModel):
    name: str
    age: int = 0
    tags: list[str] = []
    color: Color = Color.RED


class Deep(BaseModel):
    child: Child | None = None
    children: list[Child] = []


class Doc(BaseModel):
    """Has no nulls, except where there is an object or none, because these follow the rules of SQL."""

    id: int
    text: str
    number: int = 0
    price: Decimal = Decimal(0)
    ratio: float = 0.0
    flag: bool = False
    color: Color = Color.RED
    code: Code = Code("")
    day: date = date(2024, 1, 1)
    moment: datetime = datetime(2024, 1, 1, tzinfo=UTC)
    span: timedelta = timedelta()
    clock: time = time(0, 0)
    tags: list[str] = []
    numbers: list[int] = []
    maybe: list[int | None] | None = None
    colors: list[Color] = []
    children: list[Child] = []
    child: Child | None = None
    deep: Deep = Deep()
    names: dict[str, int] = {}
    people: dict[str, Child] = {}


ANN = Child(name="ann", age=30, tags=["x", "y"], color=Color.GREEN)
BOB = Child(name="bob", age=5)
CY = Child(name="Cy%_\\", age=70, tags=["x"])
LEAP = datetime(2024, 2, 29, 23, 59, 59, 123456, tzinfo=UTC)
DOCS = [
    Doc(id=1, text="zebra"),
    Doc(
        id=2,
        text="Hello",
        number=5,
        price=Decimal("1.10"),
        ratio=1.5,
        flag=True,
        color=Color.BLUE,
        code=Code("a"),
        day=LEAP.date(),
        moment=LEAP,
        span=timedelta(days=1, hours=2),
        clock=time(12, 30),
        tags=["a", "b"],
        numbers=[1, 2, 3],
        maybe=[],
        colors=[Color.RED, Color.BLUE],
        children=[ANN, BOB],
        child=ANN,
        deep=Deep(child=BOB, children=[ANN, CY]),
        names={"one": 1, "two": 2},
        people={"a": ANN},
    ),
    Doc(
        id=3,
        text="hello world",
        number=-5,
        price=Decimal("-10.5"),
        ratio=-0.1,
        code=Code("b"),
        tags=["b"],
        numbers=[3],
        maybe=[None],
        children=[BOB],
        child=BOB,
        names={"one": 2},
        span=timedelta(minutes=-5),
        clock=time(23, 59, 59),
    ),
    Doc(
        id=4,
        text="",
        number=100000,
        ratio=1e10,
        tags=["", "a'b", "100%"],
        numbers=[0, -1],
        children=[CY],
        child=CY,
        deep=Deep(children=[BOB]),
        names={"it's.a": 3, "": 4},
        day=date(1999, 12, 31),
        moment=datetime(1999, 12, 31, tzinfo=UTC),
    ),
    Doc(
        id=5,
        text="100%_\\ \"q\" 'z' é",
        number=5,
        flag=True,
        color=Color.GREEN,
        people={"b": BOB, "c": CY},
        tags=["a", "a"],
        numbers=[5, 5],
    ),
]

type Test = Callable[[Any], Any]
"""For the fields of a document, or for a document."""

VALUES: dict[str, list[Any]] = {
    "text": ["Hello", "", "hello world"],
    "number": [5, 0],
    "price": [Decimal("1.10"), 0],
    "ratio": [1.5, -0.1],
    "flag": [True, False],
    "color": [Color.BLUE],
    "code": [Code("a")],
    "day": [LEAP.date()],
    "moment": [LEAP, LEAP.astimezone(timezone(timedelta(hours=2)))],
    "span": [timedelta(days=1, hours=2), timedelta(minutes=-5)],
    "clock": [time(12, 30)],
}
TEXTS = ["Hel", "lo", "100%", "_", "\\", "", "'", "é", '"q"']


async def find(store: DocumentStore, condition: Any) -> list[int]:  # noqa: ANN401
    d = fields(Doc)
    async with store.query_session() as session:
        return await session.query(Doc).where(condition).order_by(d.id).select(d.id).to_list()


@pytest.fixture(scope="module")
def options() -> StoreOptions:
    return StoreOptions(schema=f"semantics_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)


async def check(databases: MartenDatabases, options: StoreOptions, tests: list[tuple[str, Any, Test]]) -> None:
    wrong = []
    async with DocumentStore(databases.empty(), options) as store:
        async with store.lightweight_session() as session:
            session.store(*DOCS)
            await session.save_changes()
        for name, condition, expected in tests:
            ids = [doc.id for doc in DOCS if expected(doc)]
            if (found := await find(store, condition)) != ids:
                wrong.append(f"{name}: {found}, not {ids}")
    assert wrong == []


def holds(field: str, compare: Callable[[Any, Any], Any], value: Any) -> Test:  # noqa: ANN401
    return lambda doc: compare(getattr(doc, field), value)


def differs(field: str, compare: Callable[[Any, Any], Any], value: Any) -> Test:  # noqa: ANN401
    return lambda doc: not compare(getattr(doc, field), value)


def comparisons(field: str, value: Any) -> Iterator[tuple[str, Any, Test]]:  # noqa: ANN401
    column = getattr(fields(Doc), field)
    for compare in (eq, ne) if field in ("flag", "color", "code") else (eq, ne, lt, le, gt, ge):
        name = f"{field} {compare.__name__} {value!r}"
        yield name, compare(column, value), holds(field, compare, value)
        yield f"not {name}", ~compare(column, value), differs(field, compare, value)


def memberships(field: str, values: list[Any]) -> Iterator[tuple[str, Any, Test]]:
    column = getattr(fields(Doc), field)
    yield f"{field} in", column.in_(values), lambda doc: getattr(doc, field) in values
    yield f"{field} not in", column.not_in(values), lambda doc: getattr(doc, field) not in values
    yield f"{field} in nothing", column.in_([]), lambda _: False
    yield f"{field} in null", column.in_([None, values[0]]), lambda doc: getattr(doc, field) == values[0]
    yield f"{field} not in null", column.not_in([None]), lambda _: True


def searches(text: str) -> Iterator[tuple[str, Any, Test]]:
    d = fields(Doc)
    yield f"starts {text}", d.text.startswith(text), lambda doc: doc.text.startswith(text)
    yield f"ends {text}", d.text.endswith(text), lambda doc: doc.text.endswith(text)
    yield f"has {text}", d.text.contains(text), lambda doc: text in doc.text
    yield f"has not {text}", ~d.text.contains(text), lambda doc: text not in doc.text
    yield f"has {text} in any case", d.text.icontains(text.upper()), lambda doc: text.lower() in doc.text.lower()
    yield f"holds {text}", d.tags.contains(text), lambda doc: text in doc.tags


async def test_comparisons(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    tests = [test for field, values in VALUES.items() for value in values for test in comparisons(field, value)]
    tests += [test for field, values in VALUES.items() for test in memberships(field, values)]
    tests += [test for text in TEXTS for test in searches(text)]
    await check(marten_databases, options, tests)


CONDITIONS: dict[str, tuple[Test, Test]] = {
    "sum": (lambda d: d.number + 1 == 6, lambda d: d.number + 1 == 6),
    "product": (lambda d: d.price * 2 == Decimal("2.20"), lambda d: d.price * 2 == Decimal("2.20")),
    "minus": (lambda d: -d.number == 5, lambda d: -d.number == 5),
    "between": (lambda d: d.number.between(0, 5), lambda d: 0 <= d.number <= 5),
    "flag": (lambda d: d.flag, lambda d: d.flag),
    "no flag": (lambda d: ~d.flag, lambda d: not d.flag),
    "and": (lambda d: d.flag & (d.number > 0), lambda d: d.flag and d.number > 0),
    "not or": (lambda d: ~(d.flag | (d.number < 0)), lambda d: not (d.flag or d.number < 0)),
    "length": (lambda d: sa.func.length(d.text) == 5, lambda d: len(d.text) == 5),
    "year": (lambda d: d.day.year == 1999, lambda d: d.day.year == 1999),
    "minute": (lambda d: d.moment.minute == 59, lambda d: d.moment.minute == 59),
    "list equals": (lambda d: d.numbers == [3], lambda d: d.numbers == [3]),
    "list differs": (lambda d: d.numbers != [3], lambda d: d.numbers != [3]),
    "empty list": (lambda d: d.tags == [], lambda d: d.tags == []),
    "enums equal": (lambda d: d.colors == [Color.RED, Color.BLUE], lambda d: d.colors == [Color.RED, Color.BLUE]),
    "models equal": (lambda d: d.children == [BOB], lambda d: d.children == [BOB]),
    "no list": (lambda d: d.maybe == None, lambda d: d.maybe is None),  # noqa: E711
    "some list": (lambda d: d.maybe != None, lambda d: d.maybe is not None),  # noqa: E711
    "dictionary equals": (lambda d: d.names == {"two": 2, "one": 1}, lambda d: d.names == {"two": 2, "one": 1}),
    "dictionary differs": (lambda d: d.names != {}, lambda d: d.names != {}),
    "any": (lambda d: d.numbers.any(lambda n: n > 2), lambda d: any(n > 2 for n in d.numbers)),
    "not any": (lambda d: ~d.numbers.any(lambda n: n > 2), lambda d: not any(n > 2 for n in d.numbers)),
    "all": (lambda d: d.numbers.all(lambda n: n > 2), lambda d: all(n > 2 for n in d.numbers)),
    "some": (lambda d: d.numbers.any(), lambda d: d.numbers),
    "none": (lambda d: ~d.numbers.any(), lambda d: not d.numbers),
    "count": (lambda d: d.numbers.count(lambda n: n > 1) == 2, lambda d: sum(n > 1 for n in d.numbers) == 2),
    "size": (lambda d: d.numbers.length() == 2, lambda d: len(d.numbers) == 2),
    "first": (lambda d: d.numbers[0] == 1, lambda d: d.numbers[:1] == [1]),
    "enum": (lambda d: d.colors.contains(Color.BLUE), lambda d: Color.BLUE in d.colors),
    "model": (lambda d: d.children.contains(BOB), lambda d: BOB in d.children),
    "child": (lambda d: d.children.any(lambda c: c.name == "bob"), lambda d: BOB in d.children),
    "children": (lambda d: d.children.all(lambda c: c.age > 6), lambda d: BOB not in d.children),
    "tag of child": (
        lambda d: d.children.any(lambda c: c.tags.contains("y")),
        lambda d: any("y" in c.tags for c in d.children),
    ),
    "no tag of child": (
        lambda d: d.children.any(lambda c: ~c.tags.contains("y")),
        lambda d: any("y" not in c.tags for c in d.children),
    ),
    "child and document": (
        lambda d: d.children.any(lambda c: c.age == d.number),
        lambda d: any(c.age == d.number for c in d.children),
    ),
    "tag of first": (lambda d: d.children[0].tags.contains("y"), lambda d: any("y" in c.tags for c in d.children[:1])),
    "second tag": (lambda d: d.children[0].tags[1] == "y", lambda d: any(c.tags[1:] == ["y"] for c in d.children[:1])),
    "no child": (lambda d: d.child == None, lambda d: d.child is None),  # noqa: E711
    "deep": (lambda d: d.deep.child.age > 1, lambda d: d.deep.child is not None),
    "deep tags": (lambda d: ~d.deep.child.tags.any(), lambda d: not (d.deep.child and d.deep.child.tags)),
    "deep children": (
        lambda d: d.deep.children.any(lambda c: c.name == "bob"),
        lambda d: BOB in d.deep.children,
    ),
    "key": (lambda d: d.names["one"] == 1, lambda d: d.names.get("one") == 1),
    "odd key": (lambda d: d.names["it's.a"] == 3, lambda d: d.names.get("it's.a") == 3),
    "empty key": (lambda d: d.names[""] == 4, lambda d: d.names.get("") == 4),
    "has key": (lambda d: d.names.has_key("one"), lambda d: "one" in d.names),
    "has no key": (lambda d: ~d.names.has_key("one"), lambda d: "one" not in d.names),
    "person": (lambda d: d.people["a"].name == "ann", lambda d: "a" in d.people),
    "tag of person": (lambda d: d.people["c"].tags.contains("x"), lambda d: "c" in d.people),
}


async def test_other_conditions(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    d = fields(Doc)
    tests = [(name, condition(d), expected) for name, (condition, expected) in CONDITIONS.items()]
    await check(marten_databases, options, tests)


async def test_functions(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    d = fields(Doc)
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        session.store(*DOCS)
        await session.save_changes()
        query = session.query(Doc).order_by(d.id)
        assert await query.sum(d.span) == timedelta(days=1, hours=1, minutes=55)
        assert await query.where(d.id > 9).sum(d.span) == timedelta()
        assert await query.where(d.id > 9).sum(d.number) == 0
        assert await query.sum(d.price) == Decimal("-9.40")
        assert await query.max(d.color) is Color.BLUE
        color = sa.func.coalesce(d.children[0].color, d.color)
        colors = [Color.RED, Color.GREEN, Color.RED, Color.RED, Color.GREEN]
        assert await query.select(color).to_list() == colors
