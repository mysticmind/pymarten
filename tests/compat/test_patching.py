"""Patches change documents as those of .NET Marten do. ``dotnet/Bridge/Patches.cs`` has the same ones."""

from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from pymarten import AutoCreate, Concurrency, DocumentSession, DocumentStore, Int64, Patch, StoreOptions
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases
from tests.loose import fields


class Priority(IntEnum):
    NORMAL = 0
    EXPRESS = 1
    SAME_DAY = 2


class Line(BaseModel):
    sku: str = ""
    quantity: int = 0
    price: Decimal = Decimal(0)
    note: str | None = None


class Basket(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = "first"
    nick: str | None = None
    count: int = 5
    long: Int64 = 1
    weight: float = 1.5
    price: Decimal = Decimal("0.75")
    state: Priority = Priority.EXPRESS
    at: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    numbers: list[int] = [1, 2, 3, 2]
    words: list[str] = ["a", "b"]
    lines: list[Line] = [
        Line(sku="a", quantity=1, price=Decimal("0.5")),
        Line(sku="b", quantity=2, price=Decimal(3)),
        Line(sku="c", quantity=3, price=Decimal(4)),
        Line(sku="d", quantity=4),
    ]
    missing: list[int] | None = None
    missing_words: list[str] | None = None
    inner: Line | None = Line(sku="inner")
    nothing: Line | None = None
    by_key: dict[str, int] = {"tea": 1}
    lines_by_key: dict[str, Line] = {"one": Line(sku="one")}


b = fields(Basket)
NEW, FIRST = Line(sku="new", quantity=9, price=Decimal("1.50")), Line(sku="a", quantity=1, price=Decimal("0.5"))

# Both sides do what these tests of .NET do.
EXPRESSIONS = """
builds_patch_for_set_name builds_patch_for_set_name_deep builds_patch_for_set_shallow builds_patch_for_set_2_deep
increment_int_with_default increment_int_with_default_deep increment_long_with_explicit_interval
increment_double_with_explicit_interval increment_float_with_explicit_interval increment_decimal_with_explicit_interval
append_shallow append_if_not_exists_shallow insert_shallow insert_if_not_exists_shallow insert_at_a_nonzero_index
rename_shallow rename_2_deep remove_first remove_all delete_name delete_nested_name delete_nested_property
duplicate_property duplicate_property_to_multiple_targets
"""
API = """
set_an_immediate_property_by_id initialise_a_new_property_by_expression set_an_immediate_property_by_where_clause
duplicate_to_new_field duplicate_to_multiple_new_fields increment_for_int
increment_for_int_with_explicit_increment_from_dictionary append_complex_element insert_first_complex_element
rename_deep_prop remove_primitive_element remove_repeated_primitive_elements remove_complex_element
remove_takes_only_the_first_equal_complex_element_by_default remove_by_predicate_takes_only_the_first_match_by_default
remove_by_predicate_with_remove_all_takes_every_match append_into_an_absent_member_creates_the_array
delete_redundant_property delete_redundant_nested_property delete_existing_property
"""

PATCHES: dict[str, Callable[[Patch[Basket]], object]] = {
    "set": lambda p: (
        p.set(b.name, 'it\'s 100% "new"')
        .set(b.state, Priority.SAME_DAY)
        .set(b.at, datetime(2026, 12, 27, 1, 2, 3, tzinfo=UTC))
        .set(b.price, Decimal("12.50"))
    ),
    "set_deep": lambda p: p.set(b.inner.sku, "deep").set(b.inner.quantity, 7),
    "set_object": lambda p: p.set(b.inner, NEW),
    "set_null": lambda p: p.set(b.inner, None),
    "set_list": lambda p: p.set(b.numbers, [7, 8]),
    "set_in_nothing": lambda p: p.set(b.nothing.sku, "lost"),
    "set_by_name": lambda p: p.set("Extra", 5).set("Inner.Note", "n"),
    "where": lambda p: p.set(b.count, 0),
    "increment": lambda p: (
        p.increment(b.count)
        .increment(b.long, 5)
        .increment(b.weight, 2.5)
        .increment(b.price, Decimal("0.25"))
        .increment(b.by_key["tea"], 3)
        .increment(b.by_key["milk"], 2)
    ),
    "append": lambda p: (
        p.append(b.numbers, 1).append(b.lines, NEW).append(b.by_key, 4, key="milk").append(b.lines_by_key, NEW, key="k")
    ),
    "append_missing": lambda p: (
        p.append_if_not_exists(b.numbers, 2)
        .append_if_not_exists(b.numbers, 5)
        .append_if_not_exists(b.lines, FIRST)
        .append_if_not_exists(b.lines, NEW)
        .append_if_not_exists(b.by_key, 9, key="tea")
        .append_if_not_exists(b.by_key, 9, key="milk")
    ),
    "append_where": lambda p: p.append_if_not_exists(
        b.lines, NEW, where=lambda line: line.sku == "a"
    ).append_if_not_exists(b.lines, NEW, where=lambda line: line.quantity > 100),
    "append_to_nothing": lambda p: p.append(b.missing, 3).insert(b.missing_words, "w", 4),
    "insert": lambda p: (
        p.insert(b.numbers, 0, 0).insert(b.numbers, 9).insert(b.words, "m", 1).insert(b.words, "end", 99)
    ),
    "insert_missing": lambda p: (
        p.insert_if_not_exists(b.numbers, 2, 0)
        .insert_if_not_exists(b.numbers, 6, 1)
        .insert_if_not_exists(b.lines, NEW, 0, where=lambda line: line.sku == "a")
        .insert_if_not_exists(b.lines, NEW, 0, where=lambda line: line.sku == "zz")
    ),
    "remove": lambda p: p.remove(b.numbers, 2).remove(b.lines, FIRST).remove_key(b.by_key, "tea"),
    "remove_every": lambda p: p.remove(b.numbers, 2, every=True),
    "remove_where": lambda p: p.remove_where(b.lines, lambda line: (line.quantity > 1) & (line.sku != "c")),
    "remove_every_where": lambda p: p.remove_where(
        b.lines, lambda line: (line.sku == "a") | (line.price >= 3), every=True
    ),
    "rename": lambda p: p.set(b.count, 50).rename("Name", b.nick).increment(b.count),
    "rename_deep": lambda p: p.rename("Sku", b.inner.note),
    "duplicate": lambda p: p.set(b.name, "copied").duplicate(b.name, b.nick, b.inner.sku, b.nothing.sku),
    "delete": lambda p: p.delete(b.inner).delete("Name").delete(b.lines_by_key["one"].sku),
    "dotted": lambda p: (
        p.set(b.by_key["north.east"], 7)
        .increment(b.by_key["north.east"], 2)
        .set(b.lines_by_key["v1.2"], NEW)
        .set(b.lines_by_key["v1.2"].note, "n")
        .rename("Sku", b.lines_by_key["v1.2"].note)
        .duplicate(b.by_key["north.east"], b.count)
        .delete(b.lines_by_key["one"].sku)
    ),
    "gone": lambda p: p.rename("Unknown", b.nick).duplicate(b.lines_by_key["none"].sku, b.nick).set(b.count, 6),
    "nothing": lambda p: p,
}


@pytest.fixture(params=[False, True], ids=["versions", "revisions"])
def revisions(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


@pytest.fixture
async def store(
    marten_databases: MartenDatabases, options: StoreOptions, revisions: bool
) -> AsyncIterator[DocumentStore]:
    options = replace(options, schema=f"patched_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(
            Basket,
            duplicated=["name", "count", "inner.sku", "state"],
            concurrency=Concurrency.REVISIONS if revisions else Concurrency.NONE,
        )
        yield store


@pytest.mark.baseline(*(f"PatchingTests.PatchExpressionTests.{name}" for name in EXPRESSIONS.split()))
@pytest.mark.baseline(*(f"PatchingTests.patching_api.{name}" for name in API.split()))
async def test_both_sides_change_the_same(
    store: DocumentStore, dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, tenant: str | None,
    revisions: bool,
) -> None:  # fmt: skip
    conninfo, schema = marten_databases.empty(), store.options.schema
    ours, theirs = {name: Basket() for name in PATCHES}, {name: Basket() for name in PATCHES}

    def patch(session: DocumentSession, name: str) -> None:
        basket_id = ours[name].id
        by_id = name != "where"
        PATCHES[name](
            session.patch(Basket, basket_id) if by_id else session.patch_where(Basket, b.id == basket_id, b.count > 1)
        )

    async with store.lightweight_session(tenant=tenant) as session:
        session.store(*ours.values(), *theirs.values())
        await session.save_changes()
        for name in PATCHES:
            patch(session, name)
            await session.save_changes()
            dotnet_marten(
                "patch",
                conninfo,
                store.options,
                tenant=tenant,
                stream=theirs[name].id,
                schema=schema,
                start=name,
                broken=revisions,
            )
        changing = {"id", "mt_last_modified", "mt_dotnet_type", *(() if revisions else ("mt_version",))}

        def row(basket: Basket) -> dict[str, Any]:
            with psycopg.connect(conninfo, row_factory=dict_row) as connection:
                query = f'select * from "{schema}".mt_doc_basket where id = %s'  # noqa: S608
                [found] = connection.execute(query.encode(), (basket.id,)).fetchall()
            assert found["data"].pop("Id") == str(basket.id)
            return {column: value for column, value in found.items() if column not in changing}

        assert {name: row(basket) for name, basket in ours.items()} == {
            name: row(basket) for name, basket in theirs.items()
        }
        unchanged = {name for name in PATCHES if row(ours[name])["data"] == row(ours["nothing"])["data"]}
        assert unchanged == {"nothing", "set_in_nothing"}
        for name, basket in ours.items():
            if name not in ("rename", "delete"):  # Those remove a name that has a default.
                assert await session.load(Basket, basket.id) is not None
