"""Conditions on lists use a GIN index on the list, and find the same documents as without one."""

from collections.abc import Callable
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, Casing, DocumentStore, GinIndex, JsonOptions, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields


class Line(BaseModel):
    item_name: str = ""
    count: int = 0


class Part(BaseModel):
    lines: list[Line] = []


class Order(BaseModel):
    id: int
    lines: list[Line] | None = []
    tags: list[str] | None = []
    part: Part | None = None


o = fields(Order)
lines, tags = o.lines, o.tags

CONDITIONS: dict[str, Callable[[], Any]] = {
    "any": lambda: lines.any(lambda line: line.item_name == "item-3"),
    "any-of-two": lambda: lines.any(lambda line: (line.item_name == "item-3") | (line.item_name == "item-4")),
    "any-with-more": lambda: lines.any(lambda line: (line.item_name == "item-3") & (line.count > 20)),
    "contains": lambda: tags.contains("tag-3"),
    "contains-all": lambda: tags.contains_all(["tag-3", "odd"]),
    "contains-nothing": lambda: tags.contains_all([]),
    "deep": lambda: o.part.lines.any(lambda line: line.item_name == "item-3"),
    "not-any": lambda: ~lines.any(lambda line: line.item_name == "item-3"),
    "not-contains": lambda: ~tags.contains("tag-3"),
    "not-both": lambda: ~(tags.contains("tag-3") & o.part.lines.any(lambda line: line.item_name == "item-3")),
    "not-either": lambda: ~(tags.contains("tag-3") | (o.id > 50)),
}


def orders() -> list[Order]:
    found = [
        Order(
            id=n,
            lines=[Line(item_name=f"item-{n % 10}", count=n)],
            tags=[f"tag-{n % 10}", "odd" if n % 2 else "even"],
            part=Part(lines=[Line(item_name=f"item-{n % 7}")]),
        )
        for n in range(1, 101)
    ]
    return [*found, Order(id=101), Order(id=102, lines=None, tags=None)]


@pytest.mark.baseline("DocumentDbTests.gin_index_on_json_data_member.containment_query_uses_the_expression_index")
@pytest.mark.parametrize("casing", Casing)
async def test_conditions_on_lists(marten_databases: MartenDatabases, casing: Casing) -> None:
    conninfo, name = marten_databases.empty(), uuid4().hex
    results: list[dict[str, list[int]]] = []
    for kind, indexes in (("without", []), ("with", [GinIndex("lines"), GinIndex("tags"), GinIndex("part")])):
        options = StoreOptions(
            schema=f"gin_{kind}_{name}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=JsonOptions(casing=casing)
        )
        async with DocumentStore(conninfo, options) as store:
            store.documents.register(Order, indexes=indexes)
            await store.bulk_insert(orders())
            async with store.lightweight_session() as session:
                # As in documents from before there were such fields.
                session.store(Order(id=103))
                await session.save_changes()
                session.queue_sql(t"update {options.schema:i}.mt_doc_order set data = '{{}}' where id = 103")
                await session.save_changes()
                results.append(
                    {
                        key: await session.query(Order).where(make()).order_by(o.id).select(o.id).to_list()
                        for key, make in CONDITIONS.items()
                    }
                )
                commands = [await session.query(Order).where(make()).to_command() for make in CONDITIONS.values()]
        if indexes:
            async with await psycopg.AsyncConnection.connect(conninfo) as connection:
                await connection.execute("set enable_seqscan = off")
                for key, command in zip(CONDITIONS, commands, strict=True):
                    sql = b"explain " + command.sql.encode()
                    rows = await (await connection.execute(sql, command.parameters)).fetchall()
                    plan = "\n".join(text for (text,) in rows)
                    is_used = "_gin" in plan
                    assert is_used == (not key.startswith("not")), plan
    without, with_index = results
    assert with_index == without
    assert without["any"] == list(range(3, 101, 10))
    assert {101, 102, 103} <= {*without["not-any"]} & {*without["not-contains"]} & {*without["not-both"]}
