"""Conditions treat values that are missing within lists as .NET does."""

from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, StoreOptions
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases
from tests.loose import fields


class BasinItem(BaseModel):
    name: str | None = None
    rank: int | None = None
    fragile: bool = False


class Basin(BaseModel):
    id: int
    label: str | None = None
    items: list[BasinItem] = []
    words: list[str] = []


def basin(number: int, *items: tuple[str | None, int | None], label: str | None = None, words: str = "") -> Basin:
    made = [BasinItem(name=name, rank=rank, fragile=rank == 5) for name, rank in items]
    return Basin(id=number, items=made, label=label, words=list(words))


BASINS = [
    basin(1),
    basin(2, ("a", 1), label="a", words="a"),
    basin(3, ("b", 1), label="b", words="b"),
    basin(4, (None, None)),
    basin(5, ("a", 1), (None, 1), words="ab"),
    basin(6, ("a", 5), ("b", None), label="ab"),
    basin(7, ("bab", 2), ("aba", 3), words="bb"),
]
NO_KEYS = 8
"""The items of this one have no keys at all."""

c = fields(Basin)
QUESTIONS: dict[str, Any] = {
    "label ne": c.label != "a",
    "label not startswith": ~c.label.startswith("a"),
    "label not eq": ~(c.label == "a"),
    "any ne": c.items.any(lambda i: i.name != "a"),
    "any not eq": c.items.any(lambda i: ~(i.name == "a")),
    "any rank ne": c.items.any(lambda i: i.rank != 1),
    "any rank gt": c.items.any(lambda i: i.rank > 1),
    "any rank not gt": c.items.any(lambda i: ~(i.rank > 1)),
    "any not startswith": c.items.any(lambda i: ~i.name.startswith("a")),
    "any not contains": c.items.any(lambda i: ~i.name.contains("a")),
    "any not endswith": c.items.any(lambda i: ~i.name.endswith("a")),
    "any null": c.items.any(lambda i: i.name == None),  # noqa: E711
    "any not null": c.items.any(lambda i: i.name != None),  # noqa: E711
    "any not fragile": c.items.any(lambda i: ~i.fragile),
    "any fragile ne": c.items.any(lambda i: i.fragile != True),  # noqa: E712
    "any both": c.items.any(lambda i: (i.name != "a") & (i.rank == 1)),
    "any either": c.items.any(lambda i: (i.name != "a") | (i.rank == 5)),
    "all ne": c.items.all(lambda i: i.name != "a"),
    "all eq": c.items.all(lambda i: i.name == "a"),
    "all rank gt": c.items.all(lambda i: i.rank > 0),
    "all null": c.items.all(lambda i: i.name == None),  # noqa: E711
    "count ne": c.items.count(lambda i: i.name != "a") == 1,
    "count eq": c.items.count(lambda i: i.name == "a") == 1,
    "words ne": c.words.any(lambda word: word != "a"),
    "words all ne": c.words.all(lambda word: word != "a"),
    "not any eq": ~c.items.any(lambda i: i.name == "a"),
    "not any ne": ~c.items.any(lambda i: i.name != "a"),
}


@pytest.mark.baseline(
    "LinqTests.sql_null_semantics_in_comparisons.not_equals_does_not_match_a_null_member",
    "LinqTests.jsonpath_any_filters.inequality_predicate_uses_jsonpath_and_matches_in_memory",
    "LinqTests.jsonpath_any_filters.not_equal_predicate_uses_jsonpath_with_csharp_null_semantics",
    "LinqTests.jsonpath_any_filters.negated_any_with_inequality_wraps_not",
    "LinqTests.jsonpath_string_all_contains_filters.all_with_inequality_uses_negated_jsonpath",
    "LinqTests.jsonpath_string_all_contains_filters.all_with_equality_now_uses_jsonpath",
)
async def test_missing_values(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> None:
    options = StoreOptions(schema=f"gaps_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    conninfo = marten_databases.empty()
    async with DocumentStore(conninfo, options) as store, store.lightweight_session() as session:
        session.store(*BASINS, basin(NO_KEYS, (None, None)))
        await session.save_changes()
        with psycopg.connect(conninfo) as connection:
            table = t"{options.schema:i}.mt_doc_basin"
            connection.execute(t"update {table:q} set data = data || {Jsonb({'Items': [{}]})} where id = {NO_KEYS}")
        theirs = dotnet_marten("gaps", conninfo, options, schema=options.schema)
        ours = {
            name: await session.query(Basin).where(condition).order_by(c.id).select(c.id).to_list()
            for name, condition in QUESTIONS.items()
        }
    # Any word but "a": .NET finds the documents that do not have the word "a".
    assert theirs.pop("words ne") == [1, 3, 4, 6, 7, 8]
    assert ours.pop("words ne") == [3, 5, 7]
    # A key that is not there is the same as None in Python, but not in the paths of .NET.
    of_none = {"any fragile ne", "any ne", "any not eq", "any rank ne", "any either", "all ne", "count ne"}
    assert {name for name in ours if ours[name] != theirs[name]} <= of_none | {"not any ne"}
    for name in of_none:
        assert ours[name] == sorted({*theirs[name], NO_KEYS})
    assert ours["not any ne"] == [number for number in theirs["not any ne"] if number != NO_KEYS]


class Rack(BaseModel):
    id: int
    labels: list[str] = []
    sizes: list[int] = []
    keys: list[UUID] = []


@pytest.mark.baseline(
    "DocumentDbTests.duplicated_field_regressions.can_create_array_duplicate_column_on_a_list_field",
)
async def test_lists_have_the_same_columns(marten_databases: MartenDatabases, dotnet_marten: DotnetMarten) -> None:
    options = StoreOptions(schema=f"racks_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    conninfo = marten_databases.empty()
    names = ("labels", "sizes", "keys")
    rack = Rack(id=1, labels=["a", 'b"c'], sizes=[1, 2], keys=[UUID(int=5)])
    assert dotnet_marten("racks", conninfo, options, schema=options.schema) == {"labelled": [1], "changed": []}
    store = DocumentStore(conninfo, options)
    store.documents.register(Rack, duplicated=names)
    async with store, store.lightweight_session() as session:
        assert "mt_doc_rack" not in (await store.storage.create_migration()).update_sql
        assert await session.load(Rack, 1) == rack
        session.store(rack.model_copy(update={"id": 2}))
        await session.save_changes()
        first, second = await session.query_rows(
            (list[str], list[int], list[UUID]),
            t"select to_jsonb(labels), to_jsonb(sizes), to_jsonb(keys) from {Rack} r order by id",
        )
        assert first == second == (rack.labels, rack.sizes, rack.keys)
    assert dotnet_marten("racks", conninfo, options, schema=options.schema) == {"labelled": [1, 2], "changed": []}
