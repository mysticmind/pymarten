"""Conditions find the same documents as the same conditions in Python."""

from collections.abc import AsyncIterator, Callable
from datetime import datetime
from enum import IntEnum
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field

from pymarten import AutoCreate, Casing, DocumentStore, EnumStorage, JsonOptions, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields

WHERE = "LinqTests.where_clause_regressions"
CHILD = "LinqTests.child_collection_regressions"


class Scope(IntEnum):
    TELESCOPE = 0
    PERISCOPE = 1


class Color(IntEnum):
    RED = 0
    BLUE = 1


class Child(BaseModel):
    text: str = ""
    color: Color = Color.RED
    guids: list[UUID] = []


class Nested(BaseModel):
    scope: Scope = Scope.TELESCOPE
    guids: list[UUID] = []
    more: list[UUID] = []


class Item(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    number: int
    text: str | None = None
    scope: Scope = Scope.TELESCOPE
    maybe: Scope | None = None
    owner: UUID | None = None
    flag: bool = False
    nested: Nested = Nested()
    children: list[Child] = []
    values: list[int] = []
    strings: list[str] = []
    scores: dict[str, int] = {}


G = [uuid4() for _ in range(4)]
ITEMS = [
    Item(number=1, text="a", owner=G[0], strings=["a", "d"], values=[1, 2], scores={"x": 3}),
    Item(number=2, text="b", scope=Scope.PERISCOPE, nested=Nested(scope=Scope.PERISCOPE, guids=[G[1]]), flag=True),
    Item(number=3, maybe=Scope.PERISCOPE, children=[Child(text="hello", color=Color.BLUE)], scores={"x": 1}),
    Item(number=4, owner=G[2], children=[Child(text="hello", guids=[G[3]]), Child(text="x")], strings=["c", "d"]),
    Item(number=5, text="a", nested=Nested(more=[G[2]]), values=[3], maybe=Scope.TELESCOPE, scores={"x": 2}),
]
i = fields(Item)
LIMITS = [[1, 2], [3, 4]]
KNOWN = {"a", "z"}
EMPTY: list[UUID] = []

type Condition = sa.ColumnElement[bool]
CASES: dict[str, tuple[Condition, Callable[[Item], bool]]] = {
    "number": (i.number > 3, lambda x: x.number > 3),
    "nested enum": (i.nested.scope == Scope.PERISCOPE, lambda x: x.nested.scope == Scope.PERISCOPE),
    "enum": (i.scope == Scope.PERISCOPE, lambda x: x.scope == Scope.PERISCOPE),
    "other enum": (i.scope != Scope.PERISCOPE, lambda x: x.scope != Scope.PERISCOPE),
    "optional enum": (i.maybe == Scope.PERISCOPE, lambda x: x.maybe == Scope.PERISCOPE),
    "ids": (i.id.in_([ITEMS[0].id, ITEMS[3].id]), lambda x: x.id in {ITEMS[0].id, ITEMS[3].id}),
    "optional ids": (i.owner.in_([G[0], G[1]]), lambda x: x.owner in {G[0], G[1]}),
    "no ids": (i.owner.in_(EMPTY), lambda x: x.owner in EMPTY),
    "a set": (i.text.in_(KNOWN), lambda x: x.text in KNOWN),
    "nothing": (sa.false(), lambda _: False),
    "from a list": (i.number != LIMITS[1][0], lambda x: x.number != LIMITS[1][0]),
    "contains": (i.values.contains(LIMITS[0][1]), lambda x: LIMITS[0][1] in x.values),
    "any value": (i.values.any(lambda v: v == LIMITS[1][0]), lambda x: LIMITS[1][0] in x.values),
    "not contained": (~i.strings.contains("c"), lambda x: "c" not in x.strings),
    "one but not the other": (
        i.strings.contains("d") & ~i.strings.contains("c"),
        lambda x: "d" in x.strings and "c" not in x.strings,
    ),
    "child": (
        i.children.any(lambda c: (c.text == "hello") & (c.color != Color.BLUE)),
        lambda x: any(c.text == "hello" and c.color != Color.BLUE for c in x.children),
    ),
    "list of a child": (
        i.children.any(lambda c: c.guids.contains(G[3])),
        lambda x: any(G[3] in c.guids for c in x.children),
    ),
    "either list": (
        i.nested.guids.any(lambda g: g.in_(G)) | i.nested.more.any(lambda g: g.in_(G)),
        lambda x: any(g in G for g in x.nested.guids) or any(g in G for g in x.nested.more),
    ),
    "flag or list": (i.flag | i.strings.contains("a"), lambda x: x.flag or "a" in x.strings),
    "not flag or list": ((i.flag == False) | i.values.contains(3), lambda x: not x.flag or 3 in x.values),  # noqa: E712
}


@pytest.fixture(params=EnumStorage)
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"alike_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        json=JsonOptions(casing=Casing.CAMEL, enums=request.param),
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        async with store.lightweight_session() as session:
            session.store(*ITEMS)
            await session.save_changes()
        yield store


@pytest.mark.baseline(
    f"{WHERE}.can_use_in_where_clauses",
    f"{WHERE}.can_query_against_the_nested_enum",
    f"{WHERE}.can_query_against_the_nested_enum_stored_as_string",
    f"{WHERE}.filtering_by_null_ids_works",
    f"{WHERE}.filtering_by_non_null_ids_using_value_fails_regression_from_641",
    f"{WHERE}.queries_an_enum_against_a_captured_variable_when_stored_as_a_string",
    f"{CHILD}.can_do_so",
    f"{CHILD}.can_query_through",
    f"{CHILD}.can_query_through_deeper",
    f"{CHILD}.try_to_query",
    f"{CHILD}.broken_linq_condition_3",
    f"{CHILD}.broken_linq_condition_2",
    "LinqTests.Bug_561_negation_of_query_on_contains_with_camel_casing.negated_contains",
    "LinqTests.Bug_561_negation_of_query_on_contains_with_camel_casing"
    ".NotContainsInExpressionThrowsNotSupportedException",
    "LinqTests.Bug_561_negation_of_query_on_contains_with_camel_casing.ExpressionWithNotContainsReturnsCorrectResults",
)
async def test_conditions(store: DocumentStore) -> None:
    found, expected = {}, {}
    async with store.query_session() as session:
        for name, (condition, check) in CASES.items():
            expected[name] = [item.number for item in ITEMS if check(item)]
            for _ in range(2):  # The same condition can be used again.
                query = session.query(Item).where(condition).order_by(i.number)
                found[name] = list(await query.select(i.number).to_list())
    assert found == expected


@pytest.mark.baseline(f"{WHERE}.queries_an_enum_against_a_captured_variable")
async def test_the_order_of_enums(store: DocumentStore) -> None:
    if store.options.json.enums is EnumStorage.STRING:
        pytest.skip("names have another order")
    async with store.query_session() as session:
        query = session.query(Item).where(i.scope > Scope.TELESCOPE)
        assert await query.select(i.number).to_list() == [2]


@pytest.mark.baseline(f"{WHERE}.order_by_document_dictionary_by_static_key")
async def test_the_order_of_what_a_key_has(store: DocumentStore) -> None:
    key = "x"
    async with store.query_session() as session:
        query = session.query(Item).where(i.scores[key] > 0)
        assert await query.order_by(i.scores[key]).select(i.number).to_list() == [3, 5, 1]
        assert await query.order_by(i.scores[key].desc()).select(i.number).to_list() == [1, 5, 3]


class Entity(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    deleted: bool = False
    deleted_at: datetime | None = None


@pytest.mark.baseline(f"{WHERE}.test_any", f"{WHERE}.test_list")
async def test_what_is_deleted_or_not(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(schema=f"alike_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Entity, soft_deleted=True)
        kept, gone = Entity(), Entity()
        async with store.lightweight_session() as session:
            session.store(kept, gone)
            await session.save_changes()
            session.delete(gone)
            await session.save_changes()
        async with store.query_session() as query:
            every = query.query(Entity).include_deleted()
            assert await every.exists()
            assert {entity.id for entity in await every.to_list()} == {kept.id, gone.id}
            assert await query.query(Entity).to_list() == [kept]
