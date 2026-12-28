"""Nested and generic events are found under the names that .NET gives them."""

from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from functools import partial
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
