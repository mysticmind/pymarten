"""Ports ``FlatTableProjectionCompliance``, and tests the rules of PyMarten's own API."""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import dict_row
from pydantic import BaseModel, RootModel
from sqlalchemy import Column, Index, Integer, MetaData, Numeric, String, Table, Uuid
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    FlatTableProjection,
    ProjectionLifecycle,
    SchemaMismatchError,
    StoreOptions,
    Updated,
)
from tests.database import MartenDatabases

SUITE = "FlatTableProjectionCompliance"


class FlatValuesDeleted(BaseModel):
    pass


class Values(BaseModel):
    a: int
    b: int
    c: int
    d: int


class FlatValuesAdded(Values):
    pass


class FlatValuesSubtracted(Values):
    pass


class FlatValuesSet(Values):
    member_count: int


class FlatValuesAccrued(FlatValuesSet):
    pass


class FlatValuesDrawnDown(FlatValuesSet):
    pass


class ComplianceFlatTable(FlatTableProjection):
    table = Table(
        "compliance_flat_values",
        MetaData(),
        Column("id", Uuid, primary_key=True),
        *[Column(name, Integer) for name in ("a", "b", "c", "d", "member_count")],
        Column("status", String),
        Column("revision", Integer),
    )

    def __init__(self) -> None:
        super().__init__()
        self.project(FlatValuesSet).map("a").map("b").map("c").map("d").map("member_count").set("status", "new").set(
            "revision", 1
        )
        added = self.project(FlatValuesAdded).increment("revision").set("status", "old")
        accrued = self.project(FlatValuesAccrued).increment("revision").set("status", "accrued")
        drawn = self.project(FlatValuesDrawnDown).decrement("revision").set("status", "drawn down")
        subtracted = self.project(FlatValuesSubtracted).decrement("revision").set("status", "old")
        for name in ("a", "b", "c", "d"):
            added.increment(name, by=name)
            accrued.increment(name, by=name)
            drawn.decrement(name, by=name)
            subtracted.decrement(name, by=name)
        accrued.increment("member_count", by="member_count")
        drawn.decrement("member_count", by="member_count")
        self.delete(FlatValuesDeleted)


type NewStore = Callable[..., Any]


@pytest.fixture
async def new_store(marten_databases: MartenDatabases) -> AsyncIterator[NewStore]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            projection: FlatTableProjection,
            lifecycle: ProjectionLifecycle = ProjectionLifecycle.INLINE,
            before: str | None = None,
            **settings: Any,  # noqa: ANN401
        ) -> tuple[DocumentStore, str]:
            options = StoreOptions(**{"auto_create": AutoCreate.CREATE_ONLY, **settings})
            conninfo = marten_databases.new(options)
            if before:
                with psycopg.connect(conninfo) as connection:
                    connection.execute(before.encode())
            store = DocumentStore(conninfo, options)
            store.projections.add(projection, lifecycle)
            return await stack.enter_async_context(store), conninfo

        yield create


async def append(store: DocumentStore, stream: UUID, *events: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()


def rows(conninfo: str, table: str = "compliance_flat_values") -> dict[Any, dict[str, Any]]:
    with psycopg.connect(conninfo, row_factory=dict_row) as connection:
        found = connection.execute(f"select * from {table}".encode()).fetchall()  # noqa: S608
    result = {row.pop("id"): row for row in found}
    assert len(result) == len(found)
    return result


def row(a: int, b: int, c: int, d: int, member_count: int, status: str, revision: int) -> dict[str, Any]:
    return {"a": a, "b": b, "c": c, "d": d, "member_count": member_count, "status": status, "revision": revision}


def drawn(sign: int) -> dict[str, int]:
    return {"a": sign * 3, "b": sign * 4, "c": sign * 5, "d": sign * 6, "member_count": sign * 7}


@pytest.mark.compliance(
    f"{SUITE}.the_projected_table_carries_the_mapped_columns",
    f"{SUITE}.mapping_an_event_writes_a_new_row",
    f"{SUITE}.column_names_are_derived_from_the_event_members",
    f"{SUITE}.a_later_event_updates_the_row_rather_than_inserting_a_second_one",
    f"{SUITE}.increment_and_decrement_move_the_column_in_both_directions",
    f"{SUITE}.a_delete_event_removes_the_row",
    f"{SUITE}.an_async_projection_produces_the_same_row_as_an_inline_one",
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_rows_follow_their_streams(new_store: NewStore, lifecycle: ProjectionLifecycle) -> None:
    store, conninfo = await new_store(ComplianceFlatTable(), lifecycle)
    stream, other = uuid4(), uuid4()

    async def after(*events: BaseModel) -> dict[Any, dict[str, Any]]:
        await append(store, stream, *events)
        if lifecycle is ProjectionLifecycle.ASYNC:
            await store.projection_daemon().catch_up()
        return rows(conninfo)

    await append(store, other, FlatValuesSet(a=0, b=0, c=0, d=0, member_count=0))
    untouched = {other: row(0, 0, 0, 0, 0, "new", 1)}
    # This changes some columns only, so it does not add a row.
    assert await after(FlatValuesAdded(a=1, b=1, c=1, d=1)) == untouched
    found = await after(FlatValuesSet(a=10, b=20, c=30, d=40, member_count=11))
    assert found == untouched | {stream: row(10, 20, 30, 40, 11, "new", 1)}
    found = await after(FlatValuesAdded(a=5, b=5, c=5, d=5), FlatValuesAdded(a=1, b=1, c=1, d=1))
    assert found[stream] == row(16, 26, 36, 46, 11, "old", 3)
    found = await after(FlatValuesSubtracted(a=2, b=2, c=2, d=2))
    assert found[stream] == row(14, 24, 34, 44, 11, "old", 2)
    assert await after(FlatValuesDeleted()) == untouched


@pytest.mark.compliance(
    f"{SUITE}.an_increment_on_a_row_that_does_not_exist_yet_counts_the_creating_event",
    f"{SUITE}.a_decrement_on_a_row_that_does_not_exist_yet_goes_negative",
)
async def test_counting_from_nothing(new_store: NewStore) -> None:
    store, conninfo = await new_store(ComplianceFlatTable())
    up, down = uuid4(), uuid4()
    await append(store, up, FlatValuesAccrued(**drawn(1)))
    await append(store, down, FlatValuesDrawnDown(**drawn(1)))
    assert rows(conninfo) == {
        up: {**drawn(1), "status": "accrued", "revision": 1},
        # Odd, but this is what .NET does.
        down: {**drawn(-1), "status": "drawn down", "revision": 0},
    }


@pytest.mark.compliance(f"{SUITE}.a_rebuild_empties_the_table_before_replaying_it")
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_rebuilding(new_store: NewStore, lifecycle: ProjectionLifecycle) -> None:
    store, conninfo = await new_store(ComplianceFlatTable(), lifecycle)
    archived, replayed = uuid4(), uuid4()
    await append(store, archived, FlatValuesSet(a=9, b=9, c=9, d=9, member_count=9))
    await append(
        store, replayed, FlatValuesSet(a=1, b=1, c=1, d=1, member_count=1), FlatValuesAdded(a=2, b=2, c=2, d=2)
    )
    daemon = store.projection_daemon()
    await daemon.catch_up()
    assert set(rows(conninfo)) == {archived, replayed}
    async with store.lightweight_session() as session:
        session.events.archive_stream(archived)
        await session.save_changes()
    await daemon.rebuild(ComplianceFlatTable)
    assert rows(conninfo) == {replayed: row(3, 3, 3, 3, 1, "old", 2)}


# PyMarten's own API


class Size(IntEnum):
    SMALL = 1
    LARGE = 2


class Label(BaseModel):
    text: str


class Packed(BaseModel):
    box: str
    size: Size = Size.LARGE
    weight: int = 7
    label: Label | None = None


class Unpacked(BaseModel):
    box: str


class Boxes(FlatTableProjection):
    table = Table(
        "boxes",
        MetaData(schema="reports"),
        Column("id", String, primary_key=True),
        Column("size", Integer),
        Column("weight", Numeric),
        Column("Label %s", JSONB),
        Column("sequence", Integer),
        Index("boxes_by_size", "size"),
    )

    def __init__(self) -> None:
        super().__init__()
        packed = self.project(Event[Packed], key=lambda event: event.data.box)
        packed.map("size").map("weight").map("Label %s", "label").map("sequence", lambda event: event.sequence)
        self.delete(Unpacked, key="box")


async def test_values_and_keys(new_store: NewStore) -> None:
    """Rows need not belong to streams, and tables need not be in the schema of the store."""
    store, conninfo = await new_store(Boxes())
    await append(store, uuid4(), Packed(box="x", label=Label(text="a'b")), Packed(box="y"), Packed(box="z"))
    await append(store, uuid4(), Packed(box="y", size=Size.SMALL, weight=8), Unpacked(box="z"))
    assert rows(conninfo, "reports.boxes") == {
        "x": {"size": 2, "weight": 7, "Label %s": {"Text": "a'b"}, "sequence": 1},
        "y": {"size": 1, "weight": 8, "Label %s": None, "sequence": 4},
    }
    with psycopg.connect(conninfo) as connection:
        indexes = connection.execute("select indexname from pg_indexes where schemaname = 'reports' order by 1")
        assert indexes.fetchall() == [("boxes_by_size",), ("pkey_boxes_id",)]


async def test_a_save_that_fails_leaves_no_row(new_store: NewStore) -> None:
    store, conninfo = await new_store(ComplianceFlatTable())
    huge = FlatValuesSet(a=2**40, b=0, c=0, d=0, member_count=0)
    with pytest.raises(psycopg.errors.NumericValueOutOfRange):
        await append(store, uuid4(), FlatValuesSet(a=1, b=1, c=1, d=1, member_count=1), huge)
    assert rows(conninfo) == {}
    assert rows(conninfo, "mt_streams") == {}


@pytest.mark.parametrize(
    ("table", "problem"),
    [
        ("id uuid primary key, size int", "it has no column weight; .* its column size|has no column"),
        (
            "id uuid, a int, b int, c int, d int, member_count int, status text, revision int",
            "id is not its primary key",
        ),
        (
            "id uuid primary key, a int, b int, c int, d int, member_count int, status text, revision int, more int",
            "its column more is not in the projection",
        ),
    ],
)
async def test_a_table_that_does_not_fit(new_store: NewStore, table: str, problem: str) -> None:
    store, _ = await new_store(ComplianceFlatTable(), before=f"create table compliance_flat_values ({table})")
    with pytest.raises(SchemaMismatchError, match=problem):
        await append(store, uuid4(), FlatValuesDeleted())


async def test_a_table_that_is_missing(new_store: NewStore) -> None:
    store, _ = await new_store(ComplianceFlatTable(), auto_create=AutoCreate.NONE)
    with pytest.raises(SchemaMismatchError, match="has no table compliance_flat_values"):
        await append(store, uuid4(), FlatValuesDeleted())


def mistake(declare: Callable[[FlatTableProjection], object]) -> FlatTableProjection:
    class Mistaken(FlatTableProjection):
        table = Boxes.table

    projection = Mistaken()
    declare(projection)
    return projection


@pytest.mark.parametrize(
    ("declare", "problem"),
    [
        (lambda _: None, "nothing to do"),
        (lambda flat: flat.project(Packed), "nothing to do"),
        (lambda flat: flat.project(Packed).map("colour"), "has no column colour"),
        (lambda flat: flat.project(Packed).map("sequence"), "Packed has no field sequence"),
        (lambda flat: flat.project(Packed).set("id", 1), "is the key"),
        (lambda flat: flat.project(Packed).map("size").increment("size"), "already changes"),
        (lambda flat: (flat.delete(Packed), flat.project(Packed)), "handles Packed twice"),
        (lambda flat: flat.project(int), "not an event type"),
        (lambda flat: flat.project(BaseModel), "not an event type"),
        (lambda flat: flat.delete(Updated[Packed]), "needs a key"),
        (lambda flat: flat.delete(Updated[Packed], key=lambda _: 1), "only the later stages"),
    ],
)
def test_mistakes(declare: Callable[[FlatTableProjection], object], problem: str) -> None:
    store = DocumentStore("")
    with pytest.raises(ConfigurationError, match=problem):
        store.projections.add(mistake(declare), ProjectionLifecycle.INLINE)


def test_tables_that_cannot_be_used() -> None:
    class NoTable(FlatTableProjection):
        pass

    class NoKey(FlatTableProjection):
        table = Table("no_key", MetaData(), Column("id", Integer))

    with pytest.raises(ConfigurationError, match="needs a class attribute"):
        NoTable()
    with pytest.raises(ConfigurationError, match="one column as its primary key"):
        NoKey()
    with pytest.raises(ConfigurationError, match="cannot be live"):
        DocumentStore("").projections.add(Boxes(), ProjectionLifecycle.LIVE)


class LegacyId(RootModel[int]):
    pass


class Code(RootModel[str]):
    pass


class Parts(RootModel[list[str]]):
    pass


class Status(IntEnum):
    ACTIVE = 0
    SUSPENDED = 1


class Assigned(BaseModel):
    id: LegacyId
    code: Code
    before: LegacyId | None = None
    status: Status = Status.ACTIVE
    previous_status: Status | None = None
    parts: Parts = Parts([])
    names: list[str] = []


class Wrapped(FlatTableProjection):
    table = Table(
        "wrapped",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("code", String),
        Column("before", Integer),
        Column("status", Integer),
        Column("previous_status", Integer),
        Column("parts", JSONB),
        Column("names", ARRAY(String)),
    )

    def __init__(self) -> None:
        super().__init__()
        assigned = self.project(Assigned, key="id")
        for column in ("code", "before", "status", "previous_status", "parts", "names"):
            assigned.map(column)


REGRESSIONS = "EventSourcingTests.flat_table_projection_regressions"


@pytest.mark.baseline(
    f"{REGRESSIONS}.value_type_property_is_auto_unwrapped_to_inner_primitive",
    f"{REGRESSIONS}.nullable_value_type_with_value_unwraps_to_inner_primitive",
    f"{REGRESSIONS}.nullable_value_type_with_null_writes_dbnull",
    f"{REGRESSIONS}.enum_stored_as_int_when_DuplicatedFieldEnumStorage_is_AsInteger",
    f"{REGRESSIONS}.nullable_enum_stored_as_dbnull_when_value_is_null",
)
async def test_values_of_other_types(new_store: NewStore) -> None:
    store, conninfo = await new_store(Wrapped())
    one = Assigned(id=LegacyId(1), code=Code("it's"), before=LegacyId(7), previous_status=Status.SUSPENDED)
    two = Assigned(id=LegacyId(2), code=Code("b"), parts=Parts(["x", "y"]), names=["p", "q"])
    await append(store, uuid4(), one, two)
    assert rows(conninfo, "wrapped") == {
        1: {"code": "it's", "before": 7, "status": 0, "previous_status": 1, "parts": [], "names": []},
        2: {
            "code": "b",
            "before": None,
            "status": 0,
            "previous_status": None,
            "parts": ["x", "y"],
            "names": ["p", "q"],
        },
    }


class Entered(BaseModel):
    other_id: UUID
    field: str


class Renamed(BaseModel):
    field: str


class Required(FlatTableProjection):
    table = Table(
        "required",
        MetaData(),
        Column("id", Uuid, primary_key=True),
        Column("other_id", Uuid, nullable=False),
        Column("field", String),
    )

    def __init__(self) -> None:
        super().__init__()
        self.project(Entered).map("other_id").map("field")
        self.project(Renamed).map("field")


@pytest.mark.baseline(
    f"{REGRESSIONS}.partial_event_on_existing_row_updates_without_violating_not_null",
    f"{REGRESSIONS}.partial_event_on_new_stream_is_a_safe_noop",
    f"{REGRESSIONS}.full_mapping_event_still_uses_insert_on_conflict",
)
async def test_a_column_that_is_required(new_store: NewStore) -> None:
    store, conninfo = await new_store(Required())
    known, unknown, other = uuid4(), uuid4(), uuid4()
    await append(store, known, Entered(other_id=other, field="first"))
    assert rows(conninfo, "required") == {known: {"other_id": other, "field": "first"}}
    await append(store, known, Renamed(field="changed"))
    await append(store, unknown, Renamed(field="nothing to change"))
    assert rows(conninfo, "required") == {known: {"other_id": other, "field": "changed"}}
