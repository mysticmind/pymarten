"""Queries written so that editors and type checkers understand them. Only what `col` returns for objects is `Any`.

mypy checks this file too. An ``ignore`` that it does not need is an error, so these prove that it finds the mistakes.
"""

from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Any, assert_type, cast
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
import sqlalchemy as sa
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    QuerySession,
    StoreOptions,
    StreamState,
    asc,
    col,
    desc,
    each,
    fields,
    not_,
)
from pymarten.documents.expressions import Criterion, DatePart
from tests.database import MartenDatabases

pytestmark = pytest.mark.asyncio(loop_scope="module")


class Address(BaseModel):
    city: str


class Line(BaseModel):
    sku: str
    quantity: int = 1


class Card(BaseModel):
    number: str


class Cash(BaseModel):
    amount: int


class Customer(BaseModel):
    id: UUID
    name: str
    age: int = 0
    active: bool = True
    nickname: str | None = None
    address: Address
    billing: Address | None = None
    payment: Card | Cash | None = None
    notes: list[str] | None = None
    prices: dict[str, int] = {}
    joined: datetime | None = None
    tags: list[str] = []
    lines: list[Line] = []


c = fields(Customer)
ANN = Customer(
    id=uuid4(),
    name="Ann",
    age=20,
    address=Address(city="Pune"),
    tags=["vip", "new"],
    lines=[Line(sku="tea", quantity=12), Line(sku="cup")],
)
BOB = Customer(
    id=uuid4(),
    name="Bob",
    age=30,
    active=False,
    nickname="Bobby",
    address=Address(city="Chennai"),
    payment=Cash(amount=5),
    notes=["late"],
    prices={"tea": 3},
    joined=datetime(2026, 5, 1, tzinfo=UTC),
)
CLEO = Customer(
    id=uuid4(),
    name="Cleo",
    age=40,
    address=Address(city="Pune"),
    billing=Address(city="Delhi"),
    tags=["new"],
    lines=[Line(sku="tea")],
)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"typed_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        async with store.lightweight_session() as session:
            session.store(ANN, BOB, CLEO)
            await session.save_changes()
        yield store


@pytest_asyncio.fixture(loop_scope="module")
async def session(store: DocumentStore) -> AsyncIterator[QuerySession]:
    async with store.query_session() as session:
        yield session


@pytest.mark.parametrize(
    ("condition", "names"),
    [
        (c.address.city == "Pune", "Ann Cleo"),
        ((c.age >= 30) & (c.address.city == "Pune"), "Cleo"),
        ((c.age < 25) | (c.name == "Bob"), "Ann Bob"),
        (c.name.startswith("A"), "Ann"),
        (c.active, "Ann Cleo"),
        (not_(c.active), "Bob"),
        (not_(c.age == 20), "Bob Cleo"),
        (col(c.name).in_(["Ann", "Bob"]), "Ann Bob"),
        (col(c.name).not_in(["Ann", "Bob"]), "Cleo"),
        (col(c.nickname).in_(["Bobby"]), "Bob"),
        (col(c.nickname).is_(None), "Ann Cleo"),
        (not_(col(c.nickname).is_(None)), "Bob"),
        (col(c.billing).is_(None), "Ann Bob"),
        (col(c.billing).is_not(None), "Cleo"),
        (col(c.payment).is_(None), "Ann Cleo"),
        (col(c.payment).is_not(None), "Bob"),
        (col(c.payment).is_type(Cash), "Bob"),
        (col(c.notes).is_(None), "Ann Cleo"),
        (col(c.prices).has_key("tea"), "Bob"),
        (col(c.prices)["tea"] > 2, "Bob"),
        (col(c.prices).values().any(lambda price: price > 2), "Bob"),
        (col(c.joined).year == 2026, "Bob"),
        (col(c.age).between(25, 35), "Bob"),
        (col(c.name).regexp_match("^B"), "Bob"),
        (col(c.name).like("B%"), "Bob"),
        (col(c.name).ilike("b%"), "Bob"),
        (col(c.name).ngram_search("cle"), "Cleo"),
        (col(c.notes).is_not(None), "Bob"),
        (col(c.billing).city == "Delhi", "Cleo"),
        (col(c.tags).contains("vip"), "Ann"),
        (col(c.name).contains("o"), "Bob Cleo"),
        (col(c.tags).any(), "Ann Cleo"),
        (col(c.lines).any(lambda line: (line.sku == "tea") & (line.quantity > 10)), "Ann"),
        (col(c.lines).any(lambda line: col(line.sku).in_(["cup"])), "Ann"),
        (col(c.lines).all(lambda line: line.sku == "tea"), "Bob Cleo"),
        (col(c.tags).length() > 1, "Ann"),
        (col(c.name).istartswith("b"), "Bob"),
        (sa.true(), "Ann Bob Cleo"),
        (sa.false(), ""),
    ],
)
async def test_conditions(session: QuerySession, condition: Criterion, names: str) -> None:
    found = await session.query(Customer).where(condition).order_by(c.name).to_list()
    assert " ".join(each.name for each in found) == names


async def test_orders_and_values(session: QuerySession) -> None:
    query = session.query(Customer)
    assert [each.name for each in await query.order_by(desc(c.age)).to_list()] == ["Cleo", "Bob", "Ann"]
    assert [each.name for each in await query.order_by(asc(c.address.city), desc(c.name)).to_list()] == [
        *("Bob", "Cleo", "Ann")
    ]
    assert await query.order_by(c.name).select(c.name, c.address.city).to_list() == [
        *(("Ann", "Pune"), ("Bob", "Chennai"), ("Cleo", "Pune"))
    ]
    assert (await query.sum(c.age), await query.max(c.age)) == (90, 40)
    line = each(c.lines)
    assert_type(line, Line)
    amounts = query.join(line).where(line.quantity > 1).select(c.name, line.sku, line.quantity)
    assert await amounts.to_list() == [("Ann", "tea", 12)]
    other = fields(Customer, alias="other")
    pairs = query.join(other, (other.address.city == c.address.city) & (other.age > c.age)).select(c.name, other.name)
    assert await pairs.to_list() == [("Ann", "Cleo")]


async def test_what_type_checkers_know() -> None:
    assert_type(c, Customer)
    assert_type(c.address.city, str)
    assert_type(fields(StreamState).version, int)
    assert_type(fields(Event).sequence, int)
    assert_type(col(c.lines)[0], Line)
    assert_type(col(c.tags)[0], str)
    assert_type(col(c.prices)["tea"], int)
    assert_type(col(c.joined).year, DatePart)
    mistakes: list[Callable[[], object]] = [
        lambda: col(c.name).inn_(["Ann"]),  # type: ignore[attr-defined]
        lambda: col(c.nickname).is_type(str),  # type: ignore[attr-defined]
        lambda: col(c.joined).yaer,  # type: ignore[attr-defined]
        lambda: col(c.tags).contians("vip"),  # type: ignore[attr-defined]
        lambda: col(c.prices).has_kye("tea"),  # type: ignore[attr-defined]
    ]
    for wrong in mistakes:
        with pytest.raises(AttributeError):
            wrong()
    with pytest.raises(AttributeError, match="Customer has no field 'nmae'"):
        c.nmae  # type: ignore[attr-defined] # noqa: B018
    with pytest.raises(AttributeError, match="Address has no field 'town'"):
        c.address.town  # type: ignore[attr-defined] # noqa: B018
    with pytest.raises(AttributeError, match="Line has no field 'amount'"):
        col(c.lines).any(lambda line: line.amount > 1)  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "decide",
    [
        lambda: c.nickname is None,
        lambda: c.billing is not None,
        lambda: True,
        lambda: False,
    ],
)
async def test_what_python_has_decided(store: DocumentStore, decide: Callable[[], bool]) -> None:
    """``c.nickname is not None`` is always true, so that would delete every document."""
    async with store.lightweight_session() as session:
        for use in (
            lambda: session.query(Customer).where(decide()),
            lambda: session.query(Customer).group_by(c.age).having(decide()),
            lambda: session.query(Customer).join(Event, decide()),
            lambda: session.delete_where(Customer, c.age > 0, decide()),
            lambda: session.hard_delete_where(Customer, decide()),
            lambda: session.patch_where(Customer, decide()),
            lambda: col(c.lines).any(lambda _: decide()),
            lambda: col(c.lines).all(lambda _: decide()),
            lambda: not_(decide()),
        ):
            with pytest.raises(ConfigurationError, match="Python has decided it"):
                use()
        with pytest.raises(ConfigurationError, match="Python has decided it"):
            await store.apply_event_data_masking(decide())


@pytest.mark.parametrize(
    "decide",
    [
        lambda: not c.billing,
        lambda: not c.active,
        lambda: bool(c.tags and c.lines),
        lambda: c.age > 1 and c.age < 5,
        lambda: c.name in ["Ann"],
        lambda: "vip" in c.tags,
    ],
)
async def test_what_python_cannot_decide(decide: Callable[[], bool]) -> None:
    with pytest.raises(TypeError, match="is not true or false in Python"):
        decide()


async def test_is_only_compares_with_none() -> None:
    for field in (c.billing, c.payment, c.notes):
        for compare in (cast("Any", field).is_, cast("Any", field).is_not):
            with pytest.raises(TypeError, match="compare with None"):
                compare(5)
