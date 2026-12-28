"""What fields can do because they are expressions of SQLAlchemy."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields


class Part(BaseModel):
    label: str | None


class Machine(BaseModel):
    id: int
    name: str
    size: int
    weight: float = 0
    parts: list[Part] = []


m = fields(Machine)


@pytest.fixture(params=[(), ("name", "size")], ids=["json", "columns"])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"sa_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Machine, duplicated=request.param)
        async with store.lightweight_session() as session:
            session.store(
                Machine(id=1, name="Lathe", size=10, weight=2.5, parts=[Part(label="item-1"), Part(label="x")]),
                Machine(id=2, name="drill 7", size=15, weight=4, parts=[Part(label="item-22")]),
                Machine(id=3, name="Drill 12", size=20, weight=1, parts=[Part(label=None)]),
            )
            await session.save_changes()
        yield store


async def ids(store: DocumentStore, *where: sa.ColumnElement[bool], order: sa.ColumnElement[Any] = m.id) -> list[int]:
    async with store.query_session() as session:
        return await session.query(Machine).where(*where).order_by(order).select(m.id).to_list()


@pytest.mark.baseline(
    "LinqTests.query_with_modulo_Tests.use_modulo", "LinqTests.query_with_modulo_Tests.use_modulo_operands_reversed"
)
async def test_arithmetic(store: DocumentStore) -> None:
    assert await ids(store, m.size % 10 == 0) == [1, 3]
    assert await ids(store, 10 == m.size % 20) == [1]  # noqa: SIM300
    assert await ids(store, m.size + 5 == 20) == [2]
    assert await ids(store, m.size * m.weight > 30) == [2]
    assert await ids(store, m.size - m.id * 5 == 5) == [1, 2, 3]


@pytest.mark.baseline(
    "LinqTests.regex_is_match.top_level_string_member",
    "LinqTests.regex_is_match.top_level_member_uses_posix_operator",
    "LinqTests.regex_is_match.inside_child_collection_predicate",
)
async def test_regular_expressions(store: DocumentStore) -> None:
    assert await ids(store, m.name.regexp_match(r"^Drill \d+$")) == [3]
    assert await ids(store, m.name.regexp_match(r"^drill \d+$", flags="i")) == [2, 3]
    assert await ids(store, ~m.name.regexp_match(r"\d")) == [1]
    assert await ids(store, m.parts.any(lambda part: part.label.regexp_match(r"^item-\d$"))) == [1]


@pytest.mark.baseline(
    "LinqTests.order_by_sql.sort_by_literal_sql",
    "LinqTests.using_dynamic_props.order_by",
    "LinqTests.using_dynamic_props.order_by_descending",
    "LinqTests.using_dynamic_props.order_by_prop_with_sort_order_desc_text",
)
async def test_ordering(store: DocumentStore) -> None:
    """Fields can be found by name, and SQL can be used where they do not suffice."""
    assert await ids(store, order=m.size.desc()) == [3, 2, 1]
    assert await ids(store, order=sa.func.lower(m.name)) == [3, 2, 1]
    assert await ids(store, order=sa.literal_column("(d.data ->> 'Weight')::numeric")) == [3, 1, 2]
