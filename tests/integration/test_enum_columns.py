"""Enums in columns that have them in another form than the JSON."""

from enum import Enum
from typing import Any
from uuid import uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    EnumStorage,
    Index,
    JsonOptions,
    ListPartitions,
    StoreOptions,
)
from tests.database import MartenDatabases
from tests.loose import fields


class Mood(Enum):
    CALM = 0
    VERY_ANGRY = 3


class Inner(BaseModel):
    mood: Mood = Mood.CALM


class Cat(BaseModel):
    id: str
    mood: Mood = Mood.CALM
    before: Mood | None = None
    inner: Inner = Inner()
    moods: list[Mood] = []


c = fields(Cat)
CATS = [
    Cat(id="a", mood=Mood.VERY_ANGRY, before=Mood.CALM, inner=Inner(mood=Mood.VERY_ANGRY), moods=[Mood.CALM]),
    Cat(id="b", before=Mood.VERY_ANGRY),
    Cat(id="c", mood=Mood.VERY_ANGRY, before=Mood.VERY_ANGRY),
    Cat(id="d"),
]
CHOICES = [
    JsonOptions(enums=EnumStorage.STRING, column_enums=EnumStorage.INTEGER),
    JsonOptions(enums=EnumStorage.INTEGER, column_enums=EnumStorage.STRING),
    JsonOptions(enums=EnumStorage.STRING),
    JsonOptions(),
]


@pytest.mark.parametrize("json", CHOICES, ids=str)
@pytest.mark.parametrize(
    "settings",
    [
        {},
        {"duplicated": ["mood", "before", "inner.mood", "moods"]},
        {"duplicated": ["mood", "before"], "indexes": [Index("mood", "before"), Index("inner.mood")]},
        {"duplicated": ["mood"], "partition_by": ListPartitions("mood", {"calm": Mood.CALM, "angry": Mood.VERY_ANGRY})},
    ],
    ids=["none", "columns", "indexes", "partitions"],
)
async def test_queries(marten_databases: MartenDatabases, json: JsonOptions, settings: dict[str, Any]) -> None:
    options = StoreOptions(schema=f"enums_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=json)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Cat, **settings)
        await store.bulk_insert(CATS[:2])
        async with store.lightweight_session() as session:
            session.store(*CATS[2:])
            await session.save_changes()

            async def ids(*conditions: Any) -> str:  # noqa: ANN401
                return "".join(await session.query(Cat).where(*conditions).order_by(c.id).select(c.id).to_list())

            angry = Mood.VERY_ANGRY
            assert await ids(c.mood == angry) == "ac"
            assert await ids(c.mood != angry) == "bd"
            assert await ids(~(c.mood == angry)) == "bd"
            assert await ids(c.before != angry) == "a"
            assert await ids(c.before.is_(None)) == "d"
            assert await ids(c.before.is_not(None), c.inner.mood == angry) == "a"
            assert await ids(c.mood.in_([angry])) == "ac"
            assert await ids(c.before.in_([angry, None])) == "bcd"
            assert await ids(c.before.not_in([angry])) == "a"
            assert await ids(c.mood == c.before) == "c"
            assert await ids(c.moods.contains(Mood.CALM)) == "a"
            assert await ids((c.mood == angry) | (c.before == angry)) == "abc"
            ordered = await session.query(Cat).order_by(c.mood.desc(), c.id).select(c.id).to_list()
            assert ordered == ["a", "c", "b", "d"]
            assert await session.query(Cat).order_by(c.id).select(c.mood).to_list() == [cat.mood for cat in CATS]

            session.patch(Cat, "d").set(c.mood, angry)
            await session.save_changes()
            assert await ids(c.mood == angry) == "acd"
        await store.storage.assert_database_matches_configuration()
