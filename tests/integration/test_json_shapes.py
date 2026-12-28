"""Models that say more about their JSON than the types of their fields."""

from collections import defaultdict, deque
from collections.abc import AsyncIterator, Mapping, MutableMapping, MutableSequence, Sequence, Set
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum
from typing import Annotated, Any
from uuid import uuid4

import pytest
from pydantic import (
    BaseModel,
    ConfigDict,
    PlainSerializer,
    computed_field,
    field_serializer,
    field_validator,
    model_serializer,
)

from pymarten import (
    AutoCreate,
    Casing,
    ConfigurationError,
    DocumentStore,
    Index,
    JsonOptions,
    StoreOptions,
)
from tests.database import MartenDatabases
from tests.loose import fields

NEW_YEAR = datetime(2024, 1, 1, tzinfo=UTC)


class Size(Enum):
    SMALL = 1
    EXTRA_LARGE = 2


class Line(BaseModel):
    price: Decimal
    count: int = 1

    @computed_field  # type: ignore[prop-decorator]
    @property
    def total(self) -> Decimal:
        return self.price * self.count


class Order(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: int
    lines: list[Line] = []
    sizes: dict[Size, Line] = {}

    @computed_field  # type: ignore[prop-decorator]
    @property
    def total(self) -> Decimal:
        return sum((line.total for line in self.lines), Decimal(0))

    @computed_field(alias="Biggest")  # type: ignore[prop-decorator]
    @property
    def largest(self) -> Line | None:
        return max(self.lines, key=lambda line: line.total, default=None)


class Coded(BaseModel):
    id: int
    motto: str = ""
    moment: Annotated[datetime, PlainSerializer(lambda value: int(value.timestamp()))] = NEW_YEAR
    day: date = date(2024, 5, 6)
    price: Decimal = Decimal("1.50")

    @field_serializer("motto")
    def _hide(self, value: str) -> str:
        return value[::-1]

    @field_serializer("price", when_used="json")
    def _as_text(self, value: Decimal) -> str:
        return f"{value} INR"

    @field_validator("price", mode="before")
    @classmethod
    def _from_text(cls, value: Any) -> Any:  # noqa: ANN401
        return value.removesuffix(" INR") if isinstance(value, str) else value


class Folded(BaseModel):
    id: int
    first: str
    last: str = ""

    @model_serializer
    def _fold(self) -> dict[str, Any]:
        return {"id": self.id, "first": f"{self.first} {self.last}".strip(), "Written": Size.SMALL}


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"shapes_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Order, duplicated=["total"], indexes=[Index("largest.total")])
        yield store


async def test_computed_fields(store: DocumentStore) -> None:
    order = Order(id=1, lines=[Line(price=Decimal("2.5"), count=2), Line(price=Decimal(1))])
    o = fields(Order)
    async with store.lightweight_session() as session:
        session.store(order, Order(id=2))
        await session.save_changes()
        assert await session.query(Order).order_by(o.id).to_list() == [order, Order(id=2)]
        assert await session.query(Order).where(o.total == 6).to_list() == [order]
        assert await session.query(Order).where(o.largest.total == 5).to_list() == [order]
        assert await session.query(Order).where(o.lines.any(lambda line: line.total > 4)).to_list() == [order]
        assert await session.query(Order).where(o.largest == None).to_list() == [Order(id=2)]  # noqa: E711
        assert await session.query(Order).sum(o.total) == 6
    # They are calculated again, and what was stored is not kept.
    async with store.lightweight_session() as session:
        loaded = await session.load(Order, 1)
        assert loaded is not None
        loaded.lines.pop()
        session.store(loaded)
        await session.save_changes()
        assert await session.query(Order).where(o.total == 5).count() == 1


async def test_enums_as_keys(store: DocumentStore) -> None:
    order = Order(id=1, sizes={Size.EXTRA_LARGE: Line(price=Decimal(3))})
    o = fields(Order)
    async with store.lightweight_session() as session:
        session.store(order)
        await session.save_changes()
        assert await session.load(Order, 1) == order
        assert await session.query(Order).where(o.sizes[Size.EXTRA_LARGE].price == 3).count() == 1
        assert await session.query(Order).where(o.sizes.has_key(Size.SMALL)).count() == 0
        session.patch(Order, 1).append(o.sizes, Line(price=Decimal(4)), key=Size.SMALL)
        await session.save_changes()
        assert await session.query(Order).where(o.sizes.has_key(Size.SMALL)).count() == 1


async def test_own_serializers(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.store(Coded(id=1, motto="abc"), Folded(id=1, first="Ada", last="King"))
        await session.save_changes()
        assert await session.load(Coded, 1) == Coded(id=1, motto="cba")
        assert await session.load(Folded, 1) == Folded(id=1, first="Ada King")
        c = fields(Coded)
        assert await session.query(Coded).where(c.motto == "cba").count() == 1


class Child(BaseModel):
    name: str


class Bag(BaseModel):
    """With collections that are only described by what they can do."""

    id: int
    counts: Mapping[str, int] = {}
    parts: MutableMapping[str, Child] = {}
    groups: defaultdict[str, list[int]] = defaultdict(list)
    words: Sequence[str] = ()
    children: MutableSequence[Child] = []
    numbers: Set[int] = frozenset()
    recent: deque[int] = deque()
    pair: tuple[int, str, Child] | None = None


@pytest.mark.baseline("LinqTests.dictionary_regressions.read_only_dictionary_contains_entry")
@pytest.mark.parametrize("duplicated", [False, True])
@pytest.mark.parametrize("casing", Casing)
async def test_abstract_collections(marten_databases: MartenDatabases, casing: Casing, duplicated: bool) -> None:
    child, b = Child(name="ann"), fields(Bag)
    full = Bag(
        id=1,
        counts={"a": 1},
        parts={"k": child},
        groups=defaultdict(list, {"g": [1, 2]}),
        words=["x", "y"],
        children=[child],
        numbers=frozenset({3}),
        recent=deque([4, 5]),
        pair=(1, "one", child),
    )
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, json=JsonOptions(casing=casing))
    async with DocumentStore(marten_databases.new(None), options) as store:
        names = ["counts", "words", "numbers", "recent"] if duplicated else []
        store.documents.register(Bag, duplicated=names)
        async with store.lightweight_session() as session:
            session.store(full, Bag(id=2))
            await session.save_changes()
            session.patch(Bag, 1).append(b.words, "z").set(b.counts["b"], 2)
            await session.save_changes()

        async with store.query_session() as session:
            changed = full.model_copy(update={"words": ["x", "y", "z"], "counts": {"a": 1, "b": 2}})
            assert await session.load(Bag, 1) == changed
            for condition in (
                b.counts["a"] == 1,
                b.counts.has_key("b"),
                b.counts.values().contains(2),
                b.parts["k"].name == "ann",
                b.groups["g"].contains(2),
                b.words.contains("z"),
                b.words[1] == "y",
                b.children.any(lambda c: c.name == "ann"),
                b.numbers.contains(3),
                b.recent.length() == 2,
                b.pair[0] == 1,
                b.pair[1] == "one",
                b.pair[2].name == "ann",
            ):
                assert await session.query(Bag).where(condition).select(b.id).to_list() == [1]
            selected = "counts", "parts", "groups", "words", "children", "numbers", "recent", "pair"
            query = session.query(Bag).order_by(b.id).select(*(getattr(b, name) for name in selected))
            rows = await query.to_list()
            assert rows == [tuple(getattr(bag, name) for name in selected) for bag in (changed, Bag(id=2, words=[]))]
            assert [type(value) for value in rows[0]] == [dict, dict, defaultdict, list, list, frozenset, deque, tuple]
    with pytest.raises(ConfigurationError, match="only 3 items"):
        b.pair[3]
