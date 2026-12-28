"""Conditions on the items of lists, and whether an index can answer them. From ``LinqTests/ChildCollections``."""

from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import AutoCreate, DocumentStore, EnumStorage, JsonOptions, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields


class Kind(IntEnum):
    PLAIN = 0
    GIFT = 1


class Sku(RootModel[str], frozen=True):
    pass


class Extra(BaseModel):
    amount: int = 0
    codes: list[int] = []


class Line(BaseModel):
    sku: Sku | None = None
    name: str = ""
    number: int = 0
    price: Decimal = Decimal(0)
    kind: Kind = Kind.PLAIN
    is_gift: bool = False
    key: UUID | None = None
    at: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    extras: list[Extra] = []
    main: Extra = Extra()


class Bundle(BaseModel):
    id: int
    lines: list[Line] = []
    words: list[str] = []
    grid: list[list[int]] = []


b = fields(Bundle)
KEY = uuid4()
BUNDLES = [
    Bundle(id=1, lines=[Line(name="a", number=1), Line(name="b", number=2, kind=Kind.GIFT)], words=["x", "y"]),
    Bundle(id=2, lines=[Line(name="a", number=2, price=Decimal("1.50"))], grid=[[1, 2], [3]]),
    Bundle(id=3, lines=[Line(name='it\'s "b"', is_gift=True, key=KEY)], words=["y"]),
    Bundle(id=4, lines=[Line(sku=Sku("s"), extras=[Extra(amount=1), Extra(amount=2, codes=[7])])]),
    Bundle(id=5, lines=[Line(extras=[Extra(amount=3)], main=Extra(amount=4, codes=[1, 2]))]),
    Bundle(id=6),
]

type Test = Callable[[Any], Any]

INDEXED: dict[str, tuple[Any, list[int]]] = {
    "one": (b.lines.any(lambda line: line.name == "a"), [1, 2]),
    "both": (b.lines.any(lambda line: (line.name == "a") & (line.number == 2)), [2]),
    "either": (b.lines.any(lambda line: (line.name == "b") | (line.price == Decimal("1.5"))), [1, 2]),
    "either of both": (
        b.lines.any(lambda line: ((line.name == "a") & (line.number == 1)) | (line.key == KEY)),
        [1, 3],
    ),
    "and more": (b.lines.any(lambda line: (line.name == "a") & (line.number > 1)), [2]),
    "quotes": (b.lines.any(lambda line: line.name == 'it\'s "b"'), [3]),
    "enum": (b.lines.any(lambda line: line.kind == Kind.GIFT), [1]),
    "flag": (b.lines.any(lambda line: line.is_gift), [3]),
    "value type": (b.lines.any(lambda line: line.sku == Sku("s")), [4]),
    "deep": (b.lines.any(lambda line: line.main.amount == 4), [5]),
    "nested": (b.lines.any(lambda line: line.extras.any(lambda extra: extra.amount == 2)), [4]),
    "nested twice": (
        b.lines.any(
            lambda line: line.extras.any(lambda extra: extra.amount == 1) & line.extras.any(lambda e: e.amount == 2)
        ),
        [4],
    ),
    "nested contains": (b.lines.any(lambda line: line.main.codes.contains(2) & line.main.codes.contains(1)), [5]),
    "word": (b.words.any(lambda word: word == "y"), [1, 3]),
    "contains": (b.words.contains("x"), [1]),
}
OTHERS: dict[str, tuple[Any, list[int]]] = {
    "time": (b.lines.any(lambda line: line.at == datetime(2026, 1, 1, tzinfo=UTC)), [1, 2, 3, 4, 5]),
    "none": (b.lines.any(lambda line: line.key == None), [1, 2, 4, 5]),  # noqa: E711
    "contradiction": (b.lines.any(lambda line: (line.number == 1) & (line.number == 2)), []),
    "either or more": (b.lines.any(lambda line: (line.name == "b") | (line.number > 1)), [1, 2]),
    "not": (~b.lines.any(lambda line: line.name == "a"), [3, 4, 5, 6]),
    "not both": (b.lines.any(lambda line: ~((line.sku == Sku("s")) & (line.number == 0))), [1, 2, 3, 5]),
    "row": (b.grid.any(lambda row: row.contains(3)), [2]),
    "row of": (b.grid[0].any(lambda number: number == 2), [2]),
}


def filters(names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"LinqTests.jsonpath_any_filters.{name}" for name in names.split()))


@filters("""
    or_of_equalities_uses_or_of_containment or_with_anded_branch_uses_or_of_containment
    mixed_and_predicate_uses_jsonpath_with_containment_prefilter equality_control_still_uses_containment
    value_collection_or_of_equalities_uses_or_of_containment doubly_nested_any_flattens_into_one_jsonpath
""")
@pytest.mark.parametrize("enums", EnumStorage)
async def test_an_index_finds_items(marten_databases: MartenDatabases, enums: EnumStorage) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, json=JsonOptions(enums=enums))
    store = DocumentStore(marten_databases.new(options), options)
    store.documents.register(Bundle, gin_index=True)
    async with store, store.lightweight_session() as session:
        session.store(*BUNDLES)
        await session.save_changes()
        for name, (condition, expected) in (INDEXED | OTHERS).items():
            query = session.query(Bundle).where(condition).order_by(b.id).select(b.id)
            assert await query.to_list() == expected, name
        # With many documents, PostgreSQL chooses the index by itself.
        await store.bulk_insert(Bundle(id=number, words=[str(number)] * 40) for number in range(10, 6000))
        async with session._connection() as connection:
            await connection.execute(t"analyze {options.schema:i}.mt_doc_bundle")
        for name, (condition, _) in INDEXED.items():
            assert "Bitmap Index Scan" in await session.query(Bundle).where(condition).explain(), name


def test_a_condition_is_only_asked_for_once() -> None:
    calls = []

    def is_a(line: Any) -> Any:  # noqa: ANN401
        calls.append(line)
        return line.name == "a"

    b.lines.any(is_a)
    assert len(calls) == 1
