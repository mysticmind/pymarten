"""Conditions and patches that nobody thought of, compared with the same in Python."""

import operator
from collections.abc import AsyncIterator, Callable, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from enum import IntEnum
from random import Random
from statistics import fmean
from typing import Any
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, Int64, Patch, StoreOptions, fields
from tests.database import MartenDatabases


class Color(IntEnum):
    RED = 0
    GREEN = 1
    BLUE = 2


class Part(BaseModel):
    name: str | None = None
    number: int = 0
    price: Decimal | None = None
    made: datetime | None = None


class Box(BaseModel):
    number: int | None = None
    name: str | None = None


class Thing(BaseModel):
    id: int
    number: int = 0
    nullable_number: int | None = None
    big: Int64 = 0
    double: float = 0
    price: Decimal | None = None
    flag: bool | None = None
    text: str = ""
    nullable_text: str | None = None
    color: Color = Color.RED
    key: UUID | None = None
    at: datetime | None = None
    day: date | None = None
    span: timedelta | None = None
    box: Box | None = None
    parts: list[Part] = []
    numbers: list[int] = []
    tags: list[str] = []
    counts: dict[str, int] = {}


t: Any = fields(Thing)
START = datetime(2026, 1, 1, tzinfo=UTC)
TEXTS = ["", "a", "A", "ab", "aB%", "a_b", "é", "É", "b\\", "x'y", 'q"q', " a ", "null"]
OPERATORS = [operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge]
NUMBERS = ("number", "nullable_number", "big", "double", "price")
NULLABLE = {"nullable_number", "price", "flag", "nullable_text", "key", "at", "day", "span"}
UNORDERED = {"text", "nullable_text", "flag", "key"}
"""Text has another order in PostgreSQL than in Python."""

type Column = Any
type Truth = bool | None
"""As in SQL, comparing with nothing gives nothing."""
type Test = Callable[[Any], Truth]
type Condition = tuple[str, sa.ColumnElement[bool], Test]


def known(get: Callable[[Any], Any], test: Callable[[Any], bool]) -> Test:
    return lambda item: None if (value := get(item)) is None else test(value)


class Generator:
    def __init__(self, seed: int) -> None:
        self.random = Random(seed)  # noqa: S311
        choice, number = self.random.choice, self.random.randint
        self.values: dict[str, Callable[[], Any]] = {
            "number": lambda: number(-2, 4),
            "nullable_number": lambda: number(-2, 4),
            "big": lambda: choice([0, 1, 2**40, -(2**53) - 1, 2**62]),
            "double": lambda: choice([0.0, 0.1, 1.5, -2.25, 1e10]),
            "price": lambda: Decimal(number(-20, 40)) / choice([1, 2, 4, 10]),
            "flag": lambda: choice([True, False]),
            "text": lambda: choice(TEXTS),
            "nullable_text": lambda: choice(TEXTS),
            "color": lambda: choice(list(Color)),
            "key": lambda: UUID(int=number(0, 3)),
            "at": lambda: (
                START + choice([timedelta(), timedelta(microseconds=1), timedelta(hours=13), timedelta(days=-3)])
            ),
            "day": lambda: date(2026, 1, number(1, 4)),
            "span": lambda: timedelta(seconds=choice([0, 1, -5, 90061, 0.5])),
        }

    def maybe[T](self, make: Callable[[], T]) -> T | None:
        return None if self.random.random() < 0.3 else make()

    def some[T](self, make: Callable[[], T], most: int = 3) -> list[T]:
        return [make() for _ in range(self.random.randint(0, most))]

    def number(self) -> int:
        return self.random.randint(-2, 4)

    def text(self) -> str:
        return self.random.choice(TEXTS)

    def part(self) -> Part:
        price, made = self.maybe(self.values["price"]), self.maybe(self.values["at"])
        return Part(name=self.maybe(self.text), number=self.number(), price=price, made=made)

    def thing(self, thing_id: int) -> Thing:
        values: dict[str, Any] = {
            name: self.maybe(make) if name in NULLABLE else make() for name, make in self.values.items()
        }
        return Thing(
            id=thing_id,
            **values,
            box=self.maybe(lambda: Box(number=self.maybe(self.number), name=self.maybe(self.text))),
            parts=self.some(self.part),
            numbers=self.some(self.number),
            tags=self.some(self.text),
            counts={key: self.number() for key in self.some(lambda: self.random.choice(["a", "A", "a b"]))},
        )

    def condition(self, of: Any = t, depth: int = 2) -> Condition:  # noqa: ANN401
        kind = self.random.randint(0, 3) if depth else 3
        if kind == 3:
            return self._about_part(of) if of is not t else self._about_thing(depth)
        name, condition, test = self.condition(of, depth - 1)
        if kind == 0:
            return f"not ({name})", sa.not_(condition), known(test, operator.not_)
        other_name, other_condition, other_test = self.condition(of, depth - 1)
        decides = kind == 2  # `or` is true if one side is, and `and` is false if one side is.

        def both(item: object) -> Truth:
            sides = test(item), other_test(item)
            return decides if decides in sides else None if None in sides else not decides

        combined = (sa.or_ if decides else sa.and_)(condition, other_condition)
        return f"({name} {'or' if decides else 'and'} {other_name})", combined, both

    def _compared(
        self, name: str, column: Column, get: Callable[[Any], Any], make: Callable[[], Any], *, ordered: bool
    ) -> Condition:
        match self.random.randint(0, 6):
            case 0:
                return f"{name} is None", column.is_(None), lambda item: get(item) is None
            case 1:
                values = self.some(make)
                test = known(get, lambda value: value in values)
                return f"{name} in {values}", column.in_(values), test if values else lambda _: False
            case 2:
                values = self.some(make)
                test = known(get, lambda value: value not in values)
                return f"{name} not in {values}", column.not_in(values), test if values else lambda _: True
            case _:
                compare = self.random.choice(OPERATORS if ordered else OPERATORS[:2])
                value = make()
                name, is_item = f"{name} {compare.__name__} {value!r}", name.startswith("part.")
                if is_item and compare in (operator.eq, operator.ne):
                    return name, compare(column, value), lambda item: compare(get(item), value)
                return name, compare(column, value), known(get, lambda found: compare(found, value))

    def _searched(self, name: str, column: Column, get: Callable[[Any], Any]) -> Condition:
        text = self.text()
        ways: list[tuple[str, Any, Callable[[str], bool]]] = [
            ("contains", column.contains(text), lambda found: text in found),
            ("startswith", column.startswith(text), lambda found: found.startswith(text)),
            ("endswith", column.endswith(text), lambda found: found.endswith(text)),
            ("icontains", column.icontains(text), lambda found: text.lower() in found.lower()),
            ("istartswith", column.istartswith(text), lambda found: found.lower().startswith(text.lower())),
            ("upper", sa.func.upper(column) == text, lambda found: found.upper() == text),
            ("trim", sa.func.trim(column) == text, lambda found: found.strip(" ") == text),
        ]
        way, condition, test = self.random.choice(ways)
        return f"{name} {way} {text!r}", condition, known(get, test)

    def _about_part(self, part: Any) -> Condition:  # noqa: ANN401
        name = self.random.choice(["name", "number", "price", "made"])
        get = operator.attrgetter(name)
        if name == "name":
            return self._searched("part.name", part.name, get)
        make = self.values["at" if name == "made" else name]
        return self._compared(f"part.{name}", getattr(part, name), get, make, ordered=True)

    def _about_thing(self, depth: int) -> Condition:
        match self.random.randint(0, 9):
            case 0 | 1 | 2:
                name = self.random.choice([*self.values])
                make = self.values[name]
                ordered = name not in UNORDERED
                return self._compared(name, getattr(t, name), operator.attrgetter(name), make, ordered=ordered)
            case 3:
                name = self.random.choice(["text", "nullable_text"])
                return self._searched(name, getattr(t, name), operator.attrgetter(name))
            case 4:
                return self._compared(
                    "box.number", t.box.number, lambda item: item.box and item.box.number, self.number, ordered=True
                )
            case 5:
                first, second = self.random.sample(NUMBERS[:3], 2)
                compare = self.random.choice(OPERATORS)
                condition = compare(getattr(t, first), getattr(t, second))
                get = operator.attrgetter(first, second)
                return (
                    f"{first} {compare.__name__} {second}",
                    condition,
                    lambda item: None if None in get(item) else compare(*get(item)),
                )
            case 6:
                return self._about_numbers()
            case 7:
                if self.random.random() < 0.6:
                    return self._about_entries()
                key, number = self.random.choice(["a", "A", "a b", "b"]), self.number()
                if number % 2:
                    return f"counts has {key}", t.counts.has_key(key), lambda item: key in item.counts
                return self._compared(
                    f"counts[{key}]", t.counts[key], lambda item: item.counts.get(key), self.number, ordered=True
                )
            case 8 if depth:
                return self._about_parts(depth - 1)
            case _:
                text = self.text()
                return f"tags has {text!r}", t.tags.contains(text), lambda item: text in item.tags

    def _about_numbers(self) -> Condition:
        number, numbers = self.number(), self.some(self.number, 2)
        ways: list[Condition] = [
            ("contains", t.numbers.contains(number), lambda item: number in item.numbers),
            ("contains_all", t.numbers.contains_all(numbers), lambda item: {*numbers} <= {*item.numbers}),
            ("is_subset_of", t.numbers.is_subset_of(numbers), lambda item: {*item.numbers} <= {*numbers}),
            ("length", t.numbers.length() == number, lambda item: len(item.numbers) == number),
            ("any", t.numbers.any(lambda n: n > number), lambda item: any(n > number for n in item.numbers)),
            ("all", t.numbers.all(lambda n: n != number), lambda item: all(n != number for n in item.numbers)),
        ]
        name, condition, test = self.random.choice(ways)
        return f"numbers {name} {number} {numbers}", condition, test

    def _about_entries(self) -> Condition:
        number, key = self.number(), self.random.choice(["a", "A", "a b", "b"])
        keys, values = t.counts.keys(), t.counts.values()
        ways: list[Condition] = [
            ("length", t.counts.length() == number, lambda item: len(item.counts) == number),
            ("any", t.counts.any(), lambda item: bool(item.counts)),
            ("sum", values.sum() > number, lambda item: sum(item.counts.values()) > number),
            ("value", values.contains(number), lambda item: number in item.counts.values()),
            ("any value", values.any(lambda n: n < number), lambda item: any(n < number for n in item.counts.values())),
            ("key", keys.contains(key), lambda item: key in item.counts),
            ("no key", keys.all(lambda k: k != key), lambda item: key not in item.counts),
            ("only", keys.is_subset_of([key, "a"]), lambda item: {*item.counts} <= {key, "a"}),
        ]
        name, condition, test = self.random.choice(ways)
        return f"counts {name} {number} {key}", condition, test

    def _about_totals(self) -> Condition:
        """Aggregates of the items in a list, which ignore those that are null."""
        what = self.random.choice(["numbers", "number", "price", "made"])
        if what == "numbers":
            items, value = t.numbers, None
        else:
            items, value = t.parts, operator.attrgetter(what)
        ways: list[tuple[str, Callable[[list[Any]], Any]]] = [("min", min), ("max", max)]
        if what != "made":
            ways += [("sum", sum), ("average", fmean)]
        way, aggregate = self.random.choice(ways)

        def get(item: Any) -> Any:  # noqa: ANN401
            every = item.numbers if value is None else map(value, item.parts)
            found = [each for each in every if each is not None]
            return aggregate(found) if found or way == "sum" else None

        make = self.values["at" if what == "made" else "number"]
        return self._compared(f"{way} of {what}", getattr(items, way)(value), get, make, ordered=True)

    def _about_parts(self, depth: int) -> Condition:
        found: list[Condition] = []

        def about(part: object) -> sa.ColumnElement[bool]:
            found.append(self.condition(part, depth))
            return found[-1][1]

        match self.random.randint(0, 3):
            case 3:
                return self._about_totals()
            case 0:
                condition = t.parts.any(about)
                [(name, _, test)] = found
                return f"any part {name}", condition, lambda item: any(test(part) for part in item.parts)
            case 1:
                condition = t.parts.all(about)
                [(name, _, test)] = found
                return f"all parts {name}", condition, lambda item: all(test(part) for part in item.parts)
            case _:
                condition = t.parts.count(about) > 1
                [(name, _, test)] = found
                return f"parts {name} > 1", condition, lambda item: sum(bool(test(part)) for part in item.parts) > 1

    def change(self, patch: Patch[Thing], thing: Thing) -> str:
        """Add to a patch, and do the same to the document."""
        number, every = self.number(), self.random.random() < 0.5
        match self.random.randint(0, 9):
            case 0 | 1:
                name = self.random.choice([*self.values])
                value = self.maybe(self.values[name]) if name in NULLABLE else self.values[name]()
                patch.set(getattr(t, name), value)
                setattr(thing, name, value)
                return f"set {name} {value!r}"
            case 2:
                name = self.random.choice(NUMBERS)
                patch.increment(getattr(t, name), number)
                setattr(thing, name, (getattr(thing, name) or 0) + number)
                return f"increment {name} {number}"
            case 3:
                patch.append(t.numbers, number)
                thing.numbers.append(number)
                return f"append {number}"
            case 4:
                patch.append_if_not_exists(t.numbers, number)
                thing.numbers += [] if number in thing.numbers else [number]
                return f"append {number} if missing"
            case 5:
                index = self.random.randint(0, len(thing.numbers))
                patch.insert(t.numbers, number, index)
                thing.numbers.insert(index, number)
                return f"insert {number} at {index}"
            case 6:
                patch.remove(t.numbers, number, every=every)
                found = [i for i, value in enumerate(thing.numbers) if value == number][: None if every else 1]
                thing.numbers = [value for i, value in enumerate(thing.numbers) if i not in found]
                return f"remove {number} {every=}"
            case 7:
                patch.remove_where(t.parts, lambda part: part.number == number, every=every)
                found = [i for i, part in enumerate(thing.parts) if part.number == number][: None if every else 1]
                thing.parts = [part for i, part in enumerate(thing.parts) if i not in found]
                return f"remove parts {number} {every=}"
            case 8:
                key = self.random.choice(["a", "A", "new"])
                patch.increment(t.counts[key], number)
                thing.counts[key] = thing.counts.get(key, 0) + number
                return f"increment counts[{key}] {number}"
            case _:
                patch.duplicate(t.text, t.nullable_text)
                thing.nullable_text = thing.text
                return "duplicate text"


@pytest.fixture(params=[False, True], ids=["json", "columns"])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"random_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        columns = [*Generator(0).values, "box.number"] if request.param else []
        store.documents.register(Thing, duplicated=columns)
        yield store


async def save(store: DocumentStore, things: Sequence[Thing]) -> None:
    async with store.lightweight_session() as session:
        session.store(*(thing.model_copy(deep=True) for thing in things))
        await session.save_changes()


@pytest.mark.baseline("LinqTests.where_clauses.run_query", "LinqTests.where_clauses.with_duplicated_fields")
@pytest.mark.parametrize("seed", [1, 2])
async def test_conditions(store: DocumentStore, seed: int) -> None:
    generator = Generator(seed)
    things = [generator.thing(number) for number in range(1, 41)]
    await save(store, things)
    partly = 0
    async with store.query_session() as session:
        for _ in range(250):
            name, condition, test = generator.condition()
            expected = [thing.id for thing in things if test(thing)]
            found = await session.query(Thing).where(condition).order_by(t.id).select(t.id).to_list()
            assert found == expected, name
            partly += 0 < len(expected) < len(things)
    assert partly > 150  # Otherwise this would not tell much.


async def test_patches(store: DocumentStore) -> None:
    generator = Generator(3)
    for number in range(1, 101):
        thing = generator.thing(number)
        await save(store, [thing])
        async with store.lightweight_session() as session:
            patch = session.patch(Thing, number)
            changes = [generator.change(patch, thing) for _ in range(5)]
            await session.save_changes()
            assert await session.load(Thing, number) == thing, changes
            same = [
                column.is_(None) if (value := getattr(thing, name)) is None else column == value
                for name in ("number", "nullable_number", "price", "nullable_text", "at")
                for column in [getattr(t, name)]
            ]
            assert await session.query(Thing).where(t.id == number, *same).count() == 1, changes
