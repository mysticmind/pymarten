"""Groups, and what joins select, with values that look like SQL. From ``LinqTests``."""

from collections.abc import AsyncIterator
from datetime import date
from decimal import Decimal
from enum import IntEnum

import pytest
from pydantic import BaseModel
from sqlalchemy import func

from pymarten import AutoCreate, DocumentStore, StoreOptions, fields
from tests.database import MartenDatabases

GROUPS = "LinqTests.grouping_regressions"


class Tone(IntEnum):
    RED = 0
    GREEN = 1
    BLUE = 2


class Item(BaseModel):
    id: int
    category: str
    name: str
    number: int


class Parent(BaseModel):
    id: int
    name: str
    score: Decimal
    tone: Tone
    day: date


class Child(BaseModel):
    id: int
    parent: int
    amount: int


i, p, c = fields(Item), fields(Parent), fields(Child)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(marten_databases.new(None), StoreOptions(auto_create=AutoCreate.ALL)) as store:
        async with store.lightweight_session() as session:
            session.store(
                Item(id=1, category="alpha", name="aardvark", number=1),
                Item(id=2, category="alpha", name="antelope", number=2),
                Item(id=3, category="beta", name="badger", number=3),
                Item(id=4, category="irish", name="O'Brien", number=1),
                Parent(id=1, name="a", score=Decimal("1.5"), tone=Tone.RED, day=date(2026, 1, 1)),
                Parent(id=2, name="b", score=Decimal("2.5"), tone=Tone.BLUE, day=date(2026, 2, 2)),
                Parent(id=3, name="c", score=Decimal("3.5"), tone=Tone.GREEN, day=date(2026, 3, 3)),
                Child(id=1, parent=1, amount=10),
                Child(id=2, parent=1, amount=10),
                Child(id=3, parent=2, amount=20),
            )
            await session.save_changes()
        yield store


@pytest.mark.baseline(
    f"{GROUPS}.tautology_payload_does_not_match_every_group",
    f"{GROUPS}.quoted_tautology_payload_does_not_match_every_group",
    f"{GROUPS}.semicolon_payload_never_reaches_the_command_text",
)
@pytest.mark.parametrize("payload", ["'' OR 1=1 --", "'x' OR 1=1 --", "'x'; create table public.marker(i int); --"])
async def test_values_in_conditions_of_groups_are_no_sql(store: DocumentStore, payload: str) -> None:
    async with store.query_session() as session:
        query = session.query(Item).group_by(i.category).having(func.max(i.name) == payload)
        query = query.select(i.category, func.count())
        assert await query.to_list() == []
        command = await query.to_command()
        assert payload not in command.sql
        assert payload in command.parameters.values()
        assert await session.query(Item).count() == 4


@pytest.mark.baseline(
    f"{GROUPS}.a_legitimate_value_containing_a_quote_still_matches",
    f"{GROUPS}.numeric_having_still_filters",
)
async def test_conditions_of_groups(store: DocumentStore) -> None:
    async with store.query_session() as session:
        groups = session.query(Item).group_by(i.category).select(i.category, func.count())
        assert await groups.having(func.max(i.name) == "O'Brien").to_list() == [("irish", 1)]
        assert await groups.having(func.count() > 1).to_list() == [("alpha", 2)]


@pytest.mark.baseline(
    f"{GROUPS}.object_projection_sum_of_inner_member",
    f"{GROUPS}.nullable_scalar_sum_over_inner_join",
    f"{GROUPS}.post_select_many_select_reduces_to_scalar_member",
    f"{GROUPS}.post_select_many_select_reshuffles_to_new_anonymous_type",
    f"{GROUPS}.scalar_projection_tolist_without_distinct",
)
async def test_what_a_join_selects(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Parent).join(c, c.parent == p.id).order_by(c.id)
        assert await query.sum(c.amount) == 40
        assert await query.select(c.amount).to_list() == [10, 10, 20]
        assert await query.select(p.id).to_list() == [1, 1, 2]
        assert await query.select(p.name, c.amount).to_list() == [("a", 10), ("a", 10), ("b", 20)]
        # Marten refuses these two.
        assert await query.where(c.amount > 5, p.name == "a").count() == 2
        assert await query.select(c.amount + 1).to_list() == [11, 11, 21]


@pytest.mark.baseline(
    f"{GROUPS}.object_projection_distinct_tolist_dedupes",
    f"{GROUPS}.left_join_scalar_distinct_count_includes_childless_outer",
)
async def test_distinct_values_of_a_join(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Parent).join(c, c.parent == p.id)
        assert await query.select(c.amount).distinct().order_by(c.amount).to_list() == [10, 20]
        rows = await query.select(p.score, p.tone, p.day).distinct().order_by(p.score).to_list()
        assert rows == [
            (Decimal("1.5"), Tone.RED, date(2026, 1, 1)),
            (Decimal("2.5"), Tone.BLUE, date(2026, 2, 2)),
        ]
        every = session.query(Parent).outer_join(c, c.parent == p.id)
        assert await every.select(p.id).distinct().count() == 3
