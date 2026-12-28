"""Nested and generic events are found under the names that .NET gives them."""

from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from functools import partial
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import Archived, AutoCreate, DocumentStore, Int64, StoreOptions, StreamIdentity, nested_event_alias
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases


class UserRemoved(BaseModel):
    name: str


class Renamed[T](BaseModel):
    name: T


class GroupEvents:
    class Created(BaseModel):
        name: str

    class OfMembers:
        class MemberAdded(BaseModel):
            name: str

        class Moved[T](BaseModel):
            name: T


class UserEvents:
    class Changed[T](BaseModel):
        name: T


REMOVED = UserRemoved(name="d")
ADDED = GroupEvents.OfMembers.MemberAdded(name="e")
EVENTS: list[BaseModel] = [
    GroupEvents.Created(name="a"),
    GroupEvents.OfMembers.MemberAdded(name="b"),
    REMOVED,
    UserEvents.Changed[UserRemoved](name=REMOVED),
    UserEvents.Changed[GroupEvents.OfMembers.MemberAdded](name=ADDED),
    UserEvents.Changed[str](name="f"),
    UserEvents.Changed[int](name=1),
    UserEvents.Changed[bool](name=True),
    UserEvents.Changed[UUID](name=UUID("11111111-2222-3333-4444-555555555555")),
    UserEvents.Changed[Decimal](name=Decimal("1.5")),
    UserEvents.Changed[float](name=2.5),
    UserEvents.Changed[datetime](name=datetime(1970, 1, 1, tzinfo=UTC)),
    UserEvents.Changed[date](name=date(2026, 1, 2)),
    GroupEvents.OfMembers.Moved[UserRemoved](name=REMOVED),
    Renamed[str](name="g"),
    Renamed[UserRemoved](name=REMOVED),
    UserEvents.Changed[list[str]](name=["h"]),
    UserEvents.Changed[Renamed[int]](name=Renamed[int](name=3)),
    UserEvents.Changed[Int64](name=4),
    UserEvents.Changed[timedelta](name=timedelta(hours=1)),
    UserEvents.Changed[time](name=time(1, 2)),
    UserEvents.Changed[dict[str, int]](name={"i": 5}),
    Archived(reason="done"),
]


@pytest.mark.baseline(
    "EventSourcingTests.EventGraphTests.override_the_naming_style_1",
    "EventSourcingTests.EventGraphTests.override_the_naming_style_2",
)
@pytest.mark.parametrize("nested", [False, True])
async def test_names(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, nested: bool) -> None:
    conninfo = marten_databases.empty()
    options = StoreOptions(
        schema=f"names_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING,
        event_names=nested_event_alias if nested else None,
    )
    async with DocumentStore(conninfo, options) as store:
        async with store.lightweight_session() as session:
            session.events.append("python", *EVENTS)
            await session.save_changes()

        def dotnet(stream: str) -> object:
            exchange = partial(dotnet_marten, "event_names", conninfo, StoreOptions(), schema=options.schema)
            return exchange(stream=stream, start="nested") if nested else exchange(stream=stream)

        dotnet("dotnet")
        with psycopg.connect(conninfo) as connection:
            query = f"select stream_id, type from {options.schema}.mt_events order by seq_id"  # noqa: S608
            names = connection.execute(query.encode()).fetchall()
        expected = [name for stream, name in names if stream == "dotnet"]
        assert [name for stream, name in names if stream == "python"] == expected
        assert dotnet("python") == expected
        async with store.query_session() as query_session:
            found = await query_session.events.fetch_stream("dotnet")
            assert [event.data for event in found[: len(EVENTS)]] == EVENTS


class Outer:
    class Kept(BaseModel):
        id: str = ""

    class Inner:
        class Kept(BaseModel):
            id: str = ""

        class Held[T](BaseModel):
            id: str = ""
            value: T | None = None


class Pair[A, B](BaseModel):
    id: str = ""
    first: A | None = None
    second: B | None = None


MODELS: list[type[BaseModel]] = [
    Outer.Kept,
    Outer.Inner.Kept,
    Outer.Inner.Held[int],
    Pair[str, int],
    Pair[Int64, bool],
    Pair[float, Decimal],
    Pair[UUID, datetime],
    Pair[date, time],
    Pair[timedelta, UserRemoved],
    Pair[list[str], dict[str, UserRemoved]],
    Pair[Outer.Kept, Outer.Inner.Held[str]],
]


def test_tables_of_nested_and_generic_documents(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> None:
    store = DocumentStore("", StoreOptions())
    ours = [store.documents.mapping_for(model).table for model in MODELS]
    theirs: Any = dotnet_marten("table_names", marten_databases.empty(), StoreOptions())
    assert ours == theirs


class Counted[T](BaseModel):
    id: int = 0
    value: T


async def test_numeric_ids_of_generic_documents(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.new(options := StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE))
    async with DocumentStore(conninfo, options) as store, store.lightweight_session() as session:
        session.store(first := Counted[str](value="python"))
        await session.save_changes()
        theirs: Any = dotnet_marten("count_generic", conninfo, options)
        assert (first.id, theirs["id"]) == (1, 1001)
        found = await session.query(Counted[str]).to_list()
        assert {each.id: each.value for each in found} == {1: "python", 1001: "dotnet"}
