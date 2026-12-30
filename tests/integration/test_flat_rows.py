"""Events are combined before they are written to a flat table, and a rebuild happens in SQL. Nobody may notice."""

import logging
import random
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum, IntEnum
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from pydantic import AfterValidator, BaseModel, Field, RootModel, field_validator
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Double,
    ForeignKey,
    Integer,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Table,
    Text,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB

from pymarten import (
    AutoCreate,
    DocumentStore,
    EnumStorage,
    Event,
    FlatTableProjection,
    JsonOptions,
    ProjectionLifecycle,
    StoreOptions,
    TenancyStyle,
)
from tests.database import MartenDatabases

ASYNC = ProjectionLifecycle.ASYNC


class Colour(IntEnum):
    RED = 1
    DARK_BLUE = 2


class Size(Enum):
    SMALL = 0
    VERY_BIG = 7


class Label(RootModel[str], frozen=True):
    pass


type Amount = Decimal


class Everything(BaseModel):
    number: int
    big: int | None
    small: int = 3
    money: Amount
    rounded: Decimal | None = None
    ratio: float
    text: str
    short: str
    label: Label
    flag: bool | None
    colour: Colour
    size: Size | None
    day: date
    at: datetime
    other: UUID
    account: str = "a%b"


class Opened(Everything):
    pass


class Reopened(Everything):
    pass


class Moved(BaseModel):
    number: int
    money: Decimal | None
    big: int | None = None
    account: str = "a%b"


class Counted(BaseModel):
    number: Annotated[int, Field(ge=-(10**9))]
    account: str = "a%b"


class Renamed(BaseModel):
    text: str
    number: int
    account: str = "a%b"


class Closed(BaseModel):
    account: str = "a%b"


type Way = Callable[[], list[str]]

NAMES = ("big", "small", "rounded", "ratio", "text", "short", "label", "flag", "colour", "size", "day", "at", "other")


def flat(name: str, *, by_account: bool = False, one_by_one: bool = False) -> FlatTableProjection:
    """All of these do the same, but write to other tables."""

    class Flat(FlatTableProjection):
        table = Table(
            name,
            MetaData(),
            Column("account", String, primary_key=True) if by_account else Column("id", Uuid, primary_key=True),
            Column("number", Integer),
            Column("money", Numeric),
            Column("big", BigInteger),
            Column("small", SmallInteger),
            Column("rounded", Numeric(8, 1)),
            Column("ratio", Double),
            Column("text", Text),
            Column("short", String(3)),
            Column("label", String),
            Column("flag", Boolean),
            Column("colour", String),
            Column("size", String),
            Column("day", Date),
            Column("at", DateTime(timezone=True)),
            Column("other", Uuid),
            Column("steps", Integer),
            Column("left", Integer),
            Column("status 100%", String),
        )
        event_by_event = one_by_one

        def __init__(self) -> None:
            super().__init__()
            key = "account" if by_account else None
            opened, reopened = self.project(Opened, key=key), self.project(Reopened, key=key)
            opened.map("number").map("money").set("steps", 0).set("left", 10).set("status 100%", "it's 100% open")
            reopened.increment("number", by="number").decrement("money", by="money").increment("steps").decrement(
                "left"
            ).set("status 100%", None)
            for each in NAMES:
                opened.map(each)
                reopened.map(each)
            moved = self.project(Moved, key=key).increment("number", by="number").decrement("money", by="money")
            moved.increment("big", by="big").increment("steps").decrement("left")
            self.project(Counted, key=key).decrement("number", by="number").decrement("steps").set("status 100%", "%s")
            self.project(Renamed, key=key).map("text").map("number")
            self.delete(Closed, key=key)

    made: FlatTableProjection = type(name.title(), (Flat,), {"name": name})()
    return made


def make(chance: random.Random, account: str) -> BaseModel:
    def maybe[T](value: T) -> T | None:
        return None if chance.random() < 0.15 else value

    number = chance.randint(-50, 50)
    money = Decimal(chance.randint(-99999, 99999)).scaleb(-chance.randint(0, 4))
    zone = chance.choice([UTC, timezone(timedelta(hours=5, minutes=30)), timezone(-timedelta(hours=8))])
    everything: dict[str, Any] = {
        "number": number,
        "big": maybe(chance.randint(-(2**40), 2**40)),
        "small": chance.randint(-9, 9),
        "money": money,
        "rounded": maybe(money / 100),
        "ratio": chance.choice([0.1, 1e20, -3.25, 1 / 3, 5.0]),
        "text": chance.choice(["", "it's", "100%", "東京", '"\\', "NULL", "{a}"]),
        "short": chance.choice(["", "abc", "longer", "é%ß!"]),
        "label": Label(chance.choice(["x", " y "])),
        "flag": maybe(chance.random() < 0.5),
        "colour": chance.choice(list(Colour)),
        "size": maybe(chance.choice(list(Size))),
        "day": date(2026, 1, 1) + timedelta(days=chance.randint(-9999, 9999)),
        "at": datetime(2026, 3, 1, 1, 2, 3, chance.choice([0, 5, 120000, 999999]), zone),
        "other": UUID(int=chance.getrandbits(128)),
        "account": account,
    }
    kind = chance.choices([Opened, Reopened, Moved, Counted, Renamed, Closed], [3, 2, 8, 4, 2, 2])[0]
    match kind:
        case _ if kind is Moved:
            return Moved(number=number, money=maybe(money), big=maybe(number), account=account)
        case _ if kind is Counted:
            return Counted(number=number, account=account)
        case _ if kind is Renamed:
            return Renamed(text=everything["text"], number=number, account=account)
        case _ if kind is Closed:
            return Closed(account=account)
        case _:
            return Opened(**everything) if kind is Opened else Reopened(**everything)


def table(conninfo: str, name: str) -> list[str]:
    with psycopg.connect(conninfo) as connection:
        return [row for (row,) in connection.execute(f'select t::text from "{name}" t order by 1'.encode())]  # noqa: S608


@pytest.fixture
def way(caplog: pytest.LogCaptureFixture) -> Way:
    """Tells why projections were not rebuilt in SQL."""
    caplog.set_level(logging.INFO, "pymarten.events.flat_rebuild")
    return lambda: [record.getMessage() for record in caplog.records if "flat_rebuild" in record.name]


@pytest.mark.baseline(
    "EventSourcingTests.flat_table_batched_writes.combined_rows_are_what_one_statement_per_event_writes",
    "DaemonTests.flat_table_sql_rebuild.the_sql_rebuild_writes_what_the_event_by_event_rebuild_writes",
)
@pytest.mark.parametrize("by_account", [False, True])
@pytest.mark.parametrize("enums", list(EnumStorage))
@pytest.mark.parametrize("seed", range(4))
async def test_all_ways_give_the_same(
    marten_databases: MartenDatabases,
    way: Way,
    seed: int,
    enums: EnumStorage,
    *,
    by_account: bool,
) -> None:
    chance = random.Random(seed)  # noqa: S311
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, json=JsonOptions(enums=enums))
    conninfo = marten_databases.new(options)
    names = {"singly": True, "together": False, "inline": False}
    async with DocumentStore(conninfo, options) as store:
        for name, singly in names.items():
            lifecycle = ProjectionLifecycle.INLINE if name == "inline" else ASYNC
            store.projections.add(flat(name, by_account=by_account, one_by_one=singly), lifecycle)
        streams = [(uuid4(), f"{i}%") for i in range(12)]
        for _ in range(25):
            async with store.lightweight_session() as session:
                for _ in range(chance.randint(1, 30)):
                    stream, account = chance.choice(streams)
                    session.events.append(stream, make(chance, account))
                await session.save_changes()
        daemon = store.projection_daemon()
        await daemon.catch_up()
        expected = table(conninfo, "singly")
        assert expected
        assert table(conninfo, "together") == expected
        for name in names:
            await daemon.rebuild(name)
            assert table(conninfo, name) == expected
        assert way() == ["singly is rebuilt from events that are read into Python, because event_by_event is set"]


class Paid(BaseModel):
    amount: int
    note: str = "none"


class Trimmed(BaseModel):
    note: str

    @field_validator("note")
    @classmethod
    def trim(cls, note: str) -> str:
        return note.strip()


class Shouted(BaseModel):
    note: Annotated[str, AfterValidator(str.upper)]


def small(*columns: Column[Any], key: Column[Any] | None = None) -> Table:
    key = Column("id", Uuid, primary_key=True) if key is None else key
    return Table("small", MetaData(), key, *columns)


def projection(table: Table, declare: Any) -> FlatTableProjection:  # noqa: ANN401
    class Small(FlatTableProjection):
        def __init__(self) -> None:
            super().__init__()
            declare(self)

    Small.table = table
    return Small()


async def both_ways(store: DocumentStore, conninfo: str) -> list[str]:
    """What is in the table after catching up, and that a rebuild gives the same."""
    daemon = store.projection_daemon()
    await daemon.catch_up()
    before = table(conninfo, "small")
    await daemon.rebuild("Small")
    assert table(conninfo, "small") == before
    return before


@pytest.mark.baseline(
    "DaemonTests.flat_table_sql_rebuild.mappings_that_cannot_be_expressed_in_sql_say_why_and_are_rebuilt_event_by_event"
)
@pytest.mark.parametrize(
    ("columns", "declare", "event", "reason"),
    [
        (
            [Column("note", String)],
            lambda each: each.project(Paid).map("note", lambda event: event.note * 2),
            Paid(amount=1),
            "a function finds the value of note",
        ),
        (
            [Column("note", String)],
            lambda each: each.project(Event[Paid], key=lambda event: event.stream_id).map("note"),
            Paid(amount=1),
            "a function finds the key for Paid",
        ),
        ([Column("note", String)], lambda each: each.project(Trimmed).map("note"), Trimmed(note=" a "), "validators"),
        ([Column("note", String)], lambda each: each.project(Shouted).map("note"), Shouted(note="a"), "AfterValidator"),
        (
            [Column("amount", Numeric(9, 1))],
            lambda each: each.project(Paid).increment("amount", by="amount"),
            Paid(amount=1),
            "amount is rounded",
        ),
        (
            [Column("amount", Integer, unique=True)],
            lambda each: each.project(Paid).map("amount"),
            Paid(amount=1),
            "has constraints",
        ),
        (
            [Column("amount", Integer, index=True, unique=True)],
            lambda each: each.project(Paid).map("amount"),
            Paid(amount=1),
            "has constraints",
        ),
    ],
)
async def test_what_only_python_can_do(
    marten_databases: MartenDatabases,
    way: Way,
    columns: list[Column[Any]],
    declare: Any,  # noqa: ANN401
    event: BaseModel,
    reason: str,
) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(projection(small(*columns), declare), ASYNC)
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), event)
            await session.save_changes()
        assert len(await both_ways(store, conninfo)) == 1
    [message] = way()
    assert reason in message


@pytest.mark.baseline(
    "DaemonTests.flat_table_sql_rebuild.a_serializer_that_stores_members_under_other_names_is_noticed_and_the_events_are_applied_instead"
)
@pytest.mark.parametrize(
    ("data", "in_sql"),
    [
        ('{"Amount": 5, "Note": "x"}', True),
        ('{"Amount": 5}', True),  # an event from before there were notes
        ('{"Amount": 5.0, "Note": "x"}', False),
        ('{"Amount": "5", "Note": "x"}', False),
        ('{"Amount": true, "Note": "x"}', False),
        ('{"Amount": 5, "Note": "x", "amount": 7}', False),
        ('{"amount": 5}', False),
    ],
)
async def test_values_in_other_forms(
    marten_databases: MartenDatabases,
    way: Way,
    data: str,
    *,
    in_sql: bool,
) -> None:
    """Whatever Pydantic accepts is read as Pydantic does."""
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        declared = projection(
            small(Column("amount", Integer), Column("note", String)),
            lambda each: each.project(Paid).map("amount").map("note"),
        )
        store.projections.add(declared, ASYNC)
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), Paid(amount=1))
            await session.save_changes()
        with psycopg.connect(conninfo) as connection:
            connection.execute("update mt_events set data = %s::jsonb", [data])
        await both_ways(store, conninfo)
    assert bool(way()) is not in_sql


@pytest.mark.parametrize(("data", "error"), [('{"Note": "x"}', "Amount|amount"), ('{"Amount": null}', "amount")])
async def test_an_event_that_cannot_be_read(marten_databases: MartenDatabases, data: str, error: str) -> None:
    """The rebuild fails as it always does, and leaves the table as it was."""
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(
            projection(small(Column("amount", Integer)), lambda each: each.project(Paid).map("amount")), ASYNC
        )
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), Paid(amount=1))
            await session.save_changes()
        daemon = store.projection_daemon()
        await daemon.catch_up()
        before = table(conninfo, "small")
        with psycopg.connect(conninfo) as connection:
            connection.execute("update mt_events set data = %s::jsonb", [data])
        with pytest.raises(Exception, match=error):
            await daemon.rebuild("Small")
        assert table(conninfo, "small") == before


@pytest.mark.baseline(
    "DaemonTests.flat_table_sql_rebuild.with_conjoined_tenancy_the_events_of_every_tenant_are_rebuilt",
    "DaemonTests.flat_table_sql_rebuild.with_conjoined_tenancy_the_daemon_writes_the_rows_of_every_tenant",
)
@pytest.mark.parametrize("partitioned", [False, True])
async def test_tenants(marten_databases: MartenDatabases, way: Way, *, partitioned: bool) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_ONLY, tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=partitioned
    )
    schema = f"flat_{uuid4().hex}"
    options = replace(options, schema=schema)
    conninfo = make_conninfo(marten_databases.empty(), options=f"-c search_path={schema}")
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(
            projection(
                small(Column("amount", Integer)), lambda each: each.project(Paid).increment("amount", by="amount")
            ),
            ASYNC,
        )
        if partitioned:
            await store.storage.add_tenants(["alice", "bob"])
        for tenant in ("alice", "bob"):
            async with store.lightweight_session(tenant=tenant) as session:
                for _ in range(3):
                    session.events.append(uuid4(), Paid(amount=1), Paid(amount=2))
                await session.save_changes()
        assert len(await both_ways(store, conninfo)) == 6
    assert way() == []


@pytest.mark.baseline(
    "EventSourcingTests.flat_table_constraint_order.a_value_that_is_given_away_can_be_taken_by_another_row_in_the_same_page",
    "EventSourcingTests.flat_table_constraint_order.a_value_that_is_taken_is_refused_at_the_same_event",
    "EventSourcingTests.flat_table_constraint_order.a_value_that_is_taken_only_for_a_while_is_still_refused",
)
async def test_a_unique_value_changes_hands(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(
            projection(small(Column("amount", Integer, unique=True)), lambda each: each.project(Paid).map("amount")),
            ProjectionLifecycle.INLINE,
        )
        first, second = uuid4(), uuid4()
        async with store.lightweight_session() as session:
            session.events.append(first, Paid(amount=1))
            await session.save_changes()
            session.events.append(first, Paid(amount=2))
            session.events.append(second, Paid(amount=1))
            await session.save_changes()
        async with store.lightweight_session() as session:
            session.events.append(second, Paid(amount=2), Paid(amount=3))  # taken, though only for a while
            with pytest.raises(psycopg.errors.UniqueViolation):
                await session.save_changes()
        assert table(conninfo, "small") == sorted([f"({first},2)", f"({second},1)"])


@pytest.mark.baseline("EventSourcingTests.flat_table_constraint_order.a_row_that_refers_to_a_row_of_the_same_page")
async def test_a_row_that_refers_to_another(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    tree = small(Column("amount", Integer, ForeignKey("small.id")), key=Column("id", Integer, primary_key=True))
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(
            projection(tree, lambda each: each.project(Paid, key="amount").map("amount")), ProjectionLifecycle.INLINE
        )
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), Paid(amount=1), Paid(amount=2), Paid(amount=1))
            await session.save_changes()
        assert table(conninfo, "small") == ["(1,1)", "(2,2)"]


async def test_a_document_in_a_column(marten_databases: MartenDatabases, way: Way) -> None:
    class Listed(BaseModel):
        items: list[str]

    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(
            projection(small(Column("items", JSONB)), lambda each: each.project(Listed).map("items")), ASYNC
        )
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), Listed(items=["a"]), Listed(items=["b", "c"]))
            await session.save_changes()
        assert '[""b"", ""c""]' in (await both_ways(store, conninfo))[0]
    assert "is no simple value" in way()[0]


async def test_the_database_gives_up(
    marten_databases: MartenDatabases, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """For example after its time limit. The events are applied one by one then."""
    from pymarten.events import flat_rebuild

    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        store.projections.add(
            projection(small(Column("amount", Integer)), lambda each: each.project(Paid).map("amount")), ASYNC
        )
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), Paid(amount=1))
            await session.save_changes()

        async def cancel(_: object, connection: Any, *__: object) -> None:  # noqa: ANN401
            await connection.execute("set local statement_timeout = 1")
            await connection.execute("select pg_sleep(5)")

        monkeypatch.setattr(flat_rebuild._Statements, "run", cancel)
        assert len(await both_ways(store, conninfo)) == 1
    assert "could not be rebuilt within the database" in caplog.text
