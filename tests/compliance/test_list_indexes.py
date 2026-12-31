"""Items of lists by their index, in lists of every shape. Ports a part of ``LinqChildCollectionCompliance``."""

from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import AutoCreate, Casing, ConfigurationError, DocumentStore, EnumStorage, JsonOptions, StoreOptions
from tests.database import MartenDatabases
from tests.loose import fields

NOON = datetime(2026, 1, 1, 12, tzinfo=UTC)


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"LinqChildCollectionCompliance.{name}" for name in names))


class Shade(Enum):
    LIGHT = 0
    MID = 1
    DARK = 2


class Child(BaseModel):
    name: str
    score: int
    marks: list[int] = []


class Shapes(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    number: int
    category: str = ""
    values: list[int] = []
    names: list[str] = []
    ratios: list[float] = []
    flags: list[bool] = []
    grid: list[list[int]] = []
    words: list[list[str]] = []
    cube: list[list[list[int]]] = []
    children: list[Child] = []
    child_grid: list[list[Child]] = []
    shades: list[Shade] = []
    stamps: list[datetime] = []
    keys: list[UUID] = []


def shapes(i: int) -> Shapes:
    """Every value is found in one document only, or in a few, and no two lists have the same order."""

    def child(at: int) -> Child:
        return Child(name=f"c{(i * 3 + at) % 7}", score=(i * 5 + at) % 7, marks=[i + at, at])

    return Shapes(
        number=i,
        category="ab"[i % 2],
        values=[i % 3, (i * 3) % 7, (i * 5) % 7],
        names=[f"n{(i * 2) % 7}", f"n{(i * 4) % 7}"],
        ratios=[i * 0.5, ((i * 3) % 7) / 4],
        flags=[i % 2 == 0, i % 3 == 0],
        grid=[[i, (i * 3) % 7], [(i * 2) % 7, (i * 6) % 7]],
        words=[["w", f"w{(i * 3) % 7}"], [f"w{i}", f"w{(i * 5) % 7}"]],
        cube=[[[0, i], [i, (i * 2) % 7]], [[(i * 4) % 7, 1], [2, (i * 3) % 7]]],
        children=[child(0), child(1)],
        child_grid=[[child(2)], [child(3), child(4)]],
        shades=[Shade(i % 3), Shade((i + 1) % 3)],
        stamps=[NOON, NOON - timedelta(hours=(i * 3) % 7)],
        keys=[UUID(int=i), UUID(int=(i * 2) % 7)],
    )


ALL = [shapes(i) for i in range(1, 7)]
x = fields(Shapes)

type Get = Callable[[Any], Any]


@pytest.fixture(params=[JsonOptions(), JsonOptions(casing=Casing.CAMEL, enums=EnumStorage.STRING)])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"lists_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=request.param)
    async with DocumentStore(marten_databases.empty(), options) as store:
        async with store.lightweight_session() as session:
            session.store(*ALL)
            await session.save_changes()
        yield store


KEYS: dict[str, Get] = {
    "values": lambda d: d.values[2],
    "names": lambda d: d.names[1],
    "ratios": lambda d: d.ratios[1],
    "grid": lambda d: d.grid[0][1],
    "words": lambda d: d.words[0][1],
    "cube": lambda d: d.cube[1][1][1],
    "child": lambda d: d.children[1].score,
    "name of a child": lambda d: d.children[0].name,
    "child in a grid": lambda d: d.child_grid[1][0].score,
    "marks of a child": lambda d: d.children[1].marks[0],
    "stamps": lambda d: d.stamps[1],
}


@ports(
    "where_on_an_index_of_every_shape_matches_linq_to_objects",
    "an_indexed_enum_timestamp_or_guid_element",
    "an_index_into_a_collection_of_an_indexed_child",
)
async def test_conditions(store: DocumentStore) -> None:
    conditions: list[Get] = [
        lambda d: d.values[2] == 3,
        lambda d: d.names[1] == "n4",
        lambda d: d.ratios[1] > 0.6,
        lambda d: d.flags[1] == True,  # noqa: E712
        lambda d: d.flags[1] == False,  # noqa: E712
        lambda d: d.grid[1][0] > 3,
        lambda d: d.words[1][0] == "w2",
        lambda d: d.cube[1][0][0] == 4,
        lambda d: d.children[1].score > 3,
        lambda d: d.children[0].name == "c3",
        lambda d: d.child_grid[1][0].score < 4,
        lambda d: d.values[1] > d.values[2],
        lambda d: d.shades[0] == Shade.MID,
        lambda d: d.stamps[1] < NOON - timedelta(hours=3),
        lambda d: d.keys[0] == UUID(int=4),
        lambda d: d.children[0].marks[0] >= 4,
        lambda d: (d.grid[1][0] == 4) | (d.words[1][1] == "w3"),
    ]
    async with store.query_session() as session:
        for i, condition in enumerate(conditions):
            found = await session.query(Shapes).where(condition(x)).order_by(x.number).select(x.number).to_list()
            expected = [document.number for document in ALL if condition(document)]
            assert 0 < len(expected) < len(ALL), i
            assert found == expected, i
        flags = session.query(Shapes).order_by(x.number).select(x.number)
        assert await flags.where(x.flags[1]).to_list() == [3, 6]
        assert await flags.where(~x.flags[1]).to_list() == [1, 2, 4, 5]


@ports("order_by_an_index_of_every_shape", "then_by_a_jagged_index_descending")
async def test_order(store: DocumentStore) -> None:
    async with store.query_session() as session:
        numbers = session.query(Shapes).select(x.number)
        for name, key in KEYS.items():
            expected = [document.number for document in sorted(sorted(ALL, key=lambda d: d.number), key=key)]
            assert await numbers.order_by(key(x), x.number).to_list() == expected, name
            expected = [d.number for d in sorted(sorted(ALL, key=lambda d: d.number), key=key, reverse=True)]
            assert await numbers.order_by(key(x).desc(), x.number).to_list() == expected, name
        expected = [document.number for document in sorted(ALL, key=lambda d: (d.category, -d.grid[1][1]))]
        assert await numbers.order_by(x.category, x.grid[1][1].desc()).to_list() == expected


@ports(
    "select_an_index_of_every_shape",
    "select_an_indexed_row_of_a_jagged_array",
    "select_indexes_into_an_anonymous_type",
    "select_indexes_into_a_record",
)
async def test_values(store: DocumentStore) -> None:
    others: list[Get] = [
        lambda d: d.flags[1],
        lambda d: d.grid[1],
        lambda d: d.children[0],
        lambda d: d.child_grid[1],
        lambda d: d.shades[1],
        lambda d: d.keys[0],
    ]
    async with store.query_session() as session:
        query = session.query(Shapes).order_by(x.number)
        keys = [*KEYS.values(), *others]
        for key in keys:
            assert await query.select(key(x)).to_list() == [key(document) for document in ALL]
        rows = await query.select(*(key(x) for key in keys)).to_list()
        assert rows == [tuple(key(document) for key in keys) for document in ALL]


@ports(
    "an_index_past_the_end_matches_nothing",
    "selecting_an_index_past_the_end_reads_the_default",
    "ordering_by_an_index_past_the_end_puts_the_missing_values_where_the_store_says",
)
async def test_past_the_end(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        numbers = session.query(Shapes).select(x.number)
        for condition in (
            x.values[7] == 3,
            x.grid[1][7] == 3,
            x.grid[7][0] == 3,
            x.children[5].score > 0,
            x.names[7] == "n1",
        ):
            assert await numbers.where(condition).to_list() == []
        # There is no such value, so it is None, and not 0 as in .NET.
        for missing in x.values[7], x.names[7], x.grid[1][7], x.children[5].name:
            assert await session.query(Shapes).select(missing).to_list() == [None] * len(ALL)
        assert await numbers.order_by(x.values[7], x.number).to_list() == [1, 2, 3, 4, 5, 6]
        session.store(Shapes(number=99, values=[1]))
        await session.save_changes()
        found = await numbers.order_by(x.values[1], x.number).to_list()
        assert found == [*(d.number for d in sorted(ALL, key=lambda d: (d.values[1], d.number))), 99]


@ports("an_index_computed_from_the_document_is_refused")
def test_an_index_from_the_document() -> None:
    with pytest.raises((ConfigurationError, TypeError)):
        x.values[x.number]
