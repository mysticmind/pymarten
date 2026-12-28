"""What tells how a query is run. From ``LinqTests``."""

import logging
import re
from collections.abc import AsyncIterator, Callable
from typing import Any, Literal

import psycopg
import pytest
from psycopg.rows import tuple_row
from pydantic import BaseModel
from sqlalchemy import func

from pymarten import AutoCreate, DocumentStore, SessionOptions, StoreOptions
from tests.database import MartenDatabases
from tests.loose import each, fields

PREVIEW, METHODS, PLANS = (
    f"LinqTests.{name}"
    for name in (
        "preview_command_matches_the_executed_command",
        "diagnostic_methods",
        "where_clause_custom_store_regressions",
    )
)


class Contact(BaseModel):
    name: str


class Customer(BaseModel):
    id: int
    name: str
    city: str
    numbers: list[int] = []
    contacts: list[Contact] = []


class Order(BaseModel):
    id: int
    customer: int
    amount: int


c, o = fields(Customer), fields(Order)
number, contact = each(c.numbers), each(c.contacts)


@pytest.fixture
async def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(None)


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.ALL)) as store:
        async with store.lightweight_session() as session:
            session.store(
                Customer(id=1, name="Alice", city="Seattle", numbers=[1, 3], contacts=[Contact(name="Al")]),
                Customer(id=2, name="Bob", city="Portland", numbers=[3]),
                Customer(id=3, name="Charlie", city="Seattle"),
                *(Order(id=key, customer=(key + 1) // 2, amount=key * 100) for key in range(1, 4)),
            )
            await session.save_changes()
        yield store


type Method = Literal["to_list", "first", "count", "exists"]


def plain(sql: str) -> str:
    """Without line breaks, and with the same sign for every parameter."""
    return " ".join(re.sub(r"%\(\w+\)s|\$\d+", "?", sql).split())


def _case(name: str, change: Callable[[Any], Any], *tests: str) -> Any:  # noqa: ANN401
    return pytest.param(change, id=name, marks=pytest.mark.baseline(*tests))


@pytest.mark.parametrize(
    "change",
    [
        _case("where", lambda q: q.where(c.city == "Seattle").select(c.name), f"{PREVIEW}.plain_where"),
        _case("select", lambda q: q.select(c.name, c.city), f"{PREVIEW}.select_projection"),
        _case("distinct", lambda q: q.select(c.city).distinct(), f"{PREVIEW}.distinct"),
        _case("any", lambda q: q.where(c.numbers.any(lambda n: n > 2)), f"{PREVIEW}.child_collection_any"),
        _case("contains", lambda q: q.where(c.numbers.contains(1)), f"{PREVIEW}.child_collection_contains"),
        _case("limit", lambda q: q.order_by(c.name).limit(2), f"{PREVIEW}.order_by_and_take"),
        _case("offset", lambda q: q.order_by(c.name).offset(1).limit(1), f"{PREVIEW}.order_by_skip_and_take"),
        _case(
            "items",
            lambda q: q.join(number).select(number),
            f"{PREVIEW}.select_many_over_a_child_value_collection",
            f"{METHODS}.preview_select_many",
        ),
        _case("groups", lambda q: q.group_by(c.city).select(c.city, func.count()), f"{PREVIEW}.group_by"),
        _case(
            "join",
            lambda q: q.join(o, o.customer == c.id).where(o.amount > 150).select(c.name, o.amount),
            f"{PREVIEW}.inner_join",
            f"{PREVIEW}.inner_join_filtered_after_the_join",
            f"{PREVIEW}.hand_written_group_join_and_select_many",
        ),
        _case(
            "join with conditions",
            lambda q: q.where(c.city == "Seattle").join(o, o.customer == c.id, o.amount > 100).select(c.name, o.amount),
            f"{PREVIEW}.join_with_a_where_on_the_inner_side",
        ),
        _case(
            "outer join",
            lambda q: q.outer_join(o, o.customer == c.id).select(c.name, o.amount),
            f"{PREVIEW}.left_join",
        ),
        _case(
            "outer join with conditions",
            lambda q: q.outer_join(o, o.customer == c.id, o.amount > 150).select(c.name, o.amount),
            f"{PREVIEW}.hand_written_group_join_and_select_many_with_default_if_empty",
        ),
        _case(
            "documents in a list",
            lambda q: q.join(contact).select(contact),
            f"{PREVIEW}.select_many_over_a_child_document_collection",
        ),
        _case("distinct page", lambda q: q.select(c.city).distinct().order_by(c.city).limit(1)),
    ],
)
async def test_the_command_finds_the_same(store: DocumentStore, conninfo: str, change: Callable[[Any], Any]) -> None:
    async with store.query_session() as session:
        query = change(session.query(Customer))
        expected = await query.to_list()
        sql, parameters = await query.to_command()
    assert set(re.findall(r"%\((\w+)\)s", sql)) == set(parameters)
    async with await psycopg.AsyncConnection.connect(conninfo, row_factory=tuple_row) as connection:
        found = await (await connection.execute(sql, parameters)).fetchall()
    assert len(found) == len(expected) > 0


@pytest.mark.baseline(
    f"{PREVIEW}.include",
    f"{PREVIEW}.right_join",
    f"{METHODS}.preview_basic_count_command",
    f"{METHODS}.preview_basic_any_command",
)
@pytest.mark.parametrize("method", ["to_list", "first", "count", "exists"])
async def test_the_command_is_what_a_method_runs(
    store: DocumentStore, conninfo: str, caplog: pytest.LogCaptureFixture, method: Method
) -> None:
    async with store.query_session() as session:
        for query in (
            session.query(Customer),
            session.query(Customer).where(c.city == "Seattle").order_by(c.name),
            session.query(Customer).order_by(c.name).offset(1).limit(3),
            session.query(Customer).select(c.city).distinct(),
            session.query(Customer).join(number).select(number),
            session.query(Customer).group_by(c.city).select(c.city, func.count()),
            session.query(Customer).join(o, o.customer == c.id).select(c.name, o.amount),
            session.query(Order).outer_join(c, o.customer == c.id).select(c.name, o.amount),
            session.query(Order).include(Customer, list[Customer](), on=o.customer),
            session.query(Customer).where(c.name == "nobody"),
        ):
            sql, parameters = await query.to_command(method)
            caplog.clear()
            with caplog.at_level(logging.DEBUG, "pymarten.sql"):
                result = await getattr(query, method)()
            assert plain(caplog.messages[0].partition("ms: ")[2]) == plain(sql)
            async with await psycopg.AsyncConnection.connect(conninfo, row_factory=tuple_row) as connection:
                rows = await (await connection.execute(sql, parameters)).fetchall()
            match method:
                case "to_list":
                    assert len(rows) == len(result)
                case "count":
                    assert rows == [(result,)]
                case _:
                    assert len(rows) == (1 if result else 0)


@pytest.mark.baseline(
    f"{METHODS}.preview_basic_select_command",
    f"{METHODS}.preview_command_with_where_and_parameters",
    f"{METHODS}.preview_select_on_query",
)
async def test_the_values_are_parameters(store: DocumentStore) -> None:
    async with store.query_session() as session:
        assert (await session.query(Customer).to_command()).parameters == {}
        sql, parameters = await session.query(Customer).where(c.name == "O'Hara", c.id > 7).select(c.name).to_command()
    assert "O'Hara" not in sql
    assert set(parameters.values()) == {"O'Hara", 7}


COST = re.compile(r"cost=[\d.]+\.\.([\d.]+)")


@pytest.mark.baseline(
    f"{PLANS}.a_session_over_a_caller_owned_transaction_explains_inside_it",
    f"{PLANS}.a_set_local_in_a_session_transaction_reaches_the_plan",
    f"{PLANS}.explain_analyze_sees_the_sessions_uncommitted_documents",
)
async def test_plans_are_of_the_transaction_of_the_session(store: DocumentStore, conninfo: str) -> None:
    async def cost(session: Any) -> float:  # noqa: ANN401
        found = COST.search(await session.query(Customer).explain())
        assert found
        return float(found[1])

    async with store.query_session() as other:
        before = await cost(other)
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            await connection.execute("set local seq_page_cost = 1000")
            async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
                assert await cost(session) > before * 10
                session.store(*(Customer(id=key, name="new", city="here") for key in range(10, 32)))
                await session.save_changes()
                assert re.search(r"actual .*rows=25\b", await session.query(Customer).explain(analyze=True))
            assert await other.query(Customer).count() == 3
            await connection.rollback()
