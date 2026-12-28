"""What could silently select the wrong documents is refused, with a hint how to write it."""

from collections.abc import AsyncIterator, Callable
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel
from sqlalchemy import func

from pymarten import AutoCreate, ConfigurationError, DocumentStore, Query, QuerySession, StoreOptions, each, fields
from tests.database import MartenDatabases

JOINS = "LinqTests.join_operators_are_refused"


class Customer(BaseModel):
    id: int
    name: str
    city: str = ""
    score: int = 0
    active: bool = False
    tags: list[str] = []


class Order(BaseModel):
    id: int
    customer: int
    amount: int


c, o = fields(Customer), fields(Order)


@pytest.fixture
async def session(marten_databases: MartenDatabases) -> AsyncIterator[QuerySession]:
    options = StoreOptions(schema=f"mistakes_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        session.store(
            Customer(id=1, name="Ann", city="Mysore", score=1, active=True, tags=["a"]),
            Customer(id=2, name="Bob", city="Mysore", score=2),
            Customer(id=3, name="Cid", city="Hampi", score=3),
            Order(id=1, customer=1, amount=10),
            Order(id=2, customer=1, amount=30),
            Order(id=3, customer=2, amount=20),
        )
        await session.save_changes()
        yield session


@pytest.mark.parametrize(
    "condition",
    [
        lambda: c.id == 1 and c.score == 5,
        lambda: c.id != 1 and c.score == 5,
        lambda: c.id == 1 or c.score == 5,
        lambda: not (c.id == 1),  # noqa: SIM201
        lambda: not c.active,
        lambda: ~(c.id == 1) and c.score == 5,
        lambda: c.score + 1 == 5 and c.id == 1,
        lambda: 1 + c.score == 5 and c.id == 1,
        lambda: c.id == o.customer and c.id == 1,
        lambda: c.name.startswith("A") and c.id == 1,
        lambda: c.id in [1, 2],
        lambda: 1 < c.id < 3,
        lambda: 5 if c.id == 1 else 6,
        lambda: each(c.tags) == "a" and c.id == 1,
        lambda: c.tags.length() == 1 and c.id == 1,
        lambda: c.tags.any() and c.id == 1,
        lambda: c.tags.count(lambda tag: tag == "a") == 1 and c.id == 1,
    ],
)
def test_conditions_are_not_true_or_false(condition: Callable[[], object]) -> None:
    with pytest.raises(TypeError, match=r"combine conditions with &, \| and ~, .* in_\(\) instead of in"):
        condition()


async def test_conditions_can_be_combined(session: QuerySession) -> None:
    async def found(*conditions: Any) -> list[int]:  # noqa: ANN401
        return await session.query(Customer).where(*conditions).order_by(c.id).select(c.id).to_list()

    assert await found((c.id == 1) & (c.score == 5)) == []
    assert await found((c.id == 1) | (c.score == 2)) == [1, 2]
    assert await found(~(c.id == 1)) == [2, 3]
    assert await found(~(c.id != 1), c.score + 1 == 2) == [1]
    assert await found(3 - c.score == 1) == [2]
    assert await found(c.id.in_([1, 3])) == [1, 3]
    assert await found(sa.or_(c.id == 1, sa.and_(c.id > 1, c.score == 3))) == [1, 3]
    # What only is known later can start with something that is always true.
    assert await found(sa.true()) == [1, 2, 3]


def joined(query: Query[Any]) -> Query[Any]:
    return query.join(Order, o.customer == c.id).select(c.name, o.amount).order_by(o.id)


@pytest.mark.baseline(
    f"{JOINS}.an_operator_other_than_where_before_the_join_is_refused",
    f"{JOINS}.an_inner_source_that_is_not_a_filtered_document_query_is_refused",
    "LinqTests.select_regressions.untranslatable_where_after_a_projection_is_refused",
)
async def test_a_page_must_be_told_apart(session: QuerySession) -> None:
    page = session.query(Customer).order_by(c.id).limit(1)
    with pytest.raises(ConfigurationError, match=r"call join\(\) before limit\(\) .* or from_self\(\)"):
        joined(page)
    with pytest.raises(ConfigurationError, match=r"call where\(\) before limit\(\) .* or from_self\(\)"):
        page.where(c.id == 2)
    with pytest.raises(ConfigurationError, match=r"call group_by\(\) before limit\(\) .* or from_self\(\)"):
        page.group_by(c.city)
    assert await joined(page.from_self()).to_list() == [("Ann", 10), ("Ann", 30)]
    assert await page.from_self().where(c.id == 2).to_list() == []
    others: Any = session.query(Order).limit(1), [Order(id=1, customer=1, amount=1)]
    for other in others:
        with pytest.raises(ConfigurationError, match=r"join\(\) needs a document type"):
            session.query(Customer).join(other, o.customer == c.id)


@pytest.mark.baseline(f"{JOINS}.a_where_on_the_inner_side_after_a_left_join_is_refused")
async def test_conditions_after_a_left_join(session: QuerySession) -> None:
    """.NET refuses them, because it would apply them before the join. Here they apply after it, as in SQL."""
    query = session.query(Customer).outer_join(Order, o.customer == c.id).select(c.name, o.amount)
    assert await query.where(o.amount == 20).to_list() == [("Bob", 20)]
    assert await query.where(o.amount.is_(None)).to_list() == [("Cid", None)]


@pytest.mark.baseline(f"{JOINS}.a_composite_or_computed_key_is_refused")
async def test_joins_with_any_condition(session: QuerySession) -> None:
    """.NET refuses keys that are computed or have several parts."""
    query = session.query(Customer).order_by(o.id).select(c.name, o.amount)
    assert await query.join(Order, o.customer == c.id, o.amount == c.score * 10).to_list() == [("Ann", 10), ("Bob", 20)]
    assert await query.join(Order, o.customer == func.abs(-c.id)).to_list() == [("Ann", 10), ("Ann", 30), ("Bob", 20)]


async def test_orders_that_mean_nothing(session: QuerySession) -> None:
    query = session.query(Customer)
    for wrong in ("name", 5, c):
        with pytest.raises((ConfigurationError, sa.exc.SQLAlchemyError)):
            await query.order_by(wrong).to_list()  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="a query for Customer cannot use a field of Order"):
        await query.order_by(o.amount).to_list()
    with pytest.raises(ConfigurationError, match=r"last\(\) needs an order"):
        await query.last()
