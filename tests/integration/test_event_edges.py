"""Tests of events that Marten has for problems of the past: keys of flat tables, tags for days, time zones, tenants
that must be named and decisions about streams that tags name. From ``EventSourcingTests``."""

from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row
from pydantic import AwareDatetime, BaseModel, RootModel
from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Uuid

from pymarten import (
    DEFAULT_TENANT,
    AmbiguousTagError,
    AutoCreate,
    Compacted,
    ConcurrencyError,
    ConfigurationError,
    DefaultTenantError,
    DocumentStore,
    Event,
    FlatTableProjection,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    StreamState,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
    fields,
)
from tests.database import MartenDatabases

INLINE, ASYNC = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC
LIFECYCLES = pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])

type MakeStore = Callable[..., DocumentStore]


def baseline(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"EventSourcingTests.{suite}.{name}" for name in names))


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
def make(conninfo: str) -> MakeStore:
    schema = f"edges_{uuid4().hex}"

    def make_store(connect: str = conninfo, **options: Any) -> DocumentStore:  # noqa: ANN401
        settings: dict[str, Any] = {"schema": schema, "auto_create": AutoCreate.CREATE_OR_UPDATE}
        return DocumentStore(connect, StoreOptions(**settings | options))

    return make_store


# Rows of a flat table with the key in the events


class ValuesSet(BaseModel):
    name: str
    a: int
    b: int
    guid: UUID
    time: AwareDatetime


class ValuesAdded(BaseModel):
    name: str
    a: int
    b: int


class ValuesSubtracted(ValuesAdded):
    pass


class ValuesDeleted(BaseModel):
    name: str


class Named(FlatTableProjection):
    table = Table(
        "member_values",
        MetaData(),
        Column("name", String, primary_key=True),
        Column("a", Integer),
        Column("b", Integer),
        Column("status", String),
        Column("revision", Integer),
        Column("guid", Uuid),
        Column("time", DateTime(timezone=True)),
    )

    def __init__(self) -> None:
        super().__init__()
        values = self.project(ValuesSet, key="name").map("a").map("b").map("guid").map("time")
        values.set("status", "new").set("revision", 1)
        added = self.project(ValuesAdded, key="name").increment("revision").set("status", "old")
        added.increment("a", by="a").increment("b", by="b")
        subtracted = self.project(ValuesSubtracted, key="name").decrement("revision").set("status", "old")
        subtracted.decrement("a", by="a").decrement("b", by="b")
        self.delete(ValuesDeleted, key="name")


class Keyed(FlatTableProjection):
    table = Table(
        "key_values", MetaData(), Column("id", String, primary_key=True), Column("a", Integer), Column("b", Integer)
    )

    def __init__(self) -> None:
        super().__init__()
        self.project(ValuesSet).map("a").map("b")
        self.project(ValuesAdded).increment("a", by="a").increment("b", by="b")
        self.project(ValuesSubtracted).decrement("a", by="a").decrement("b", by="b")
        self.delete(ValuesDeleted)


ROWS = (
    "table_should_be_built",
    "set_values_on_new_row",
    "set_values_on_existing_row",
    "increment_values_on_existing_row",
    "decrement_values_on_existing_row",
    "delete_a_row",
)


@baseline("flat_table_projection_with_event_member_identifier_end_to_end", *ROWS)
@baseline("flat_table_projection_with_stream_key_identifier_end_to_end", *ROWS)
@LIFECYCLES
async def test_rows_of_flat_tables(make: MakeStore, conninfo: str, lifecycle: ProjectionLifecycle) -> None:
    store = make(stream_identity=StreamIdentity.STRING)
    store.projections.add(Named(), lifecycle)
    store.projections.add(Keyed(), lifecycle)
    guid, time = uuid4(), datetime.now(UTC)

    def values(a: int, b: int) -> ValuesSet:
        return ValuesSet(name="blue", a=a, b=b, guid=guid, time=time)

    async def after(event: BaseModel) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        async with store.lightweight_session() as session:
            session.events.append("stream", event)
            await session.save_changes()
        await store.projection_daemon().catch_up()
        with psycopg.connect(conninfo, row_factory=dict_row) as connection:
            named, keyed = (
                connection.execute(f"select * from {store.options.schema}.{name}".encode()).fetchall()  # noqa: S608
                for name in ("member_values", "key_values")
            )
        return named, keyed

    fixed = {"name": "blue", "guid": guid, "time": time}
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        for event, a, b, status, revision in (
            (values(1, 2), 1, 2, "new", 1),
            (values(3, 4), 3, 4, "new", 1),
            (ValuesAdded(name="blue", a=5, b=6), 8, 10, "old", 2),
            (ValuesSubtracted(name="blue", a=1, b=2), 7, 8, "old", 1),
        ):
            named, keyed = await after(event)
            assert named == [fixed | {"a": a, "b": b, "status": status, "revision": revision}]
            assert keyed == [{"id": "stream", "a": a, "b": b}]
        assert await after(ValuesDeleted(name="blue")) == ([], [])


# Days as tags and as ids


class Day(RootModel[date], frozen=True):
    pass


class Placed(BaseModel):
    day: date
    amount: int


class DayTotal(BaseModel):
    id: date
    amount: int = 0
    orders: int = 0


class TypedDayTotal(BaseModel):
    id: Day
    amount: int = 0
    orders: int = 0


class Load(BaseModel):
    orders: int = 0

    @applies
    def on_placed(self, _: Placed) -> None:
        self.orders += 1


MONDAY, TUESDAY = date(2026, 12, 21), date(2026, 12, 22)


@baseline("date_only_projection_identity", "one_document_per_day", "one_document_per_raw_day")
@LIFECYCLES
@pytest.mark.parametrize("model", [DayTotal, TypedDayTotal])
async def test_a_document_for_each_day(
    make: MakeStore, lifecycle: ProjectionLifecycle, model: type[DayTotal | TypedDayTotal]
) -> None:
    store = make()

    class Totals(MultiStreamProjection[model]):  # type: ignore[valid-type]
        def __init__(self) -> None:
            super().__init__()
            self.identity(Placed, lambda event: event.day)

        @applies
        def on_placed(self, event: Placed, total: model) -> None:  # type: ignore[valid-type]
            total.amount += event.amount  # type: ignore[attr-defined]
            total.orders += 1  # type: ignore[attr-defined]

    store.projections.add(Totals(), lifecycle)
    async with store, store.lightweight_session() as session:
        session.events.start_stream(None, Placed(day=MONDAY, amount=10), Placed(day=TUESDAY, amount=5))
        session.events.start_stream(None, Placed(day=MONDAY, amount=2))
        await session.save_changes()
        await store.projection_daemon().catch_up()
        monday = await session.load(model, MONDAY if model is DayTotal else Day(MONDAY))
        assert monday is not None
        assert (monday.amount, monday.orders) == (12, 2)
        found = await session.query(model).order_by(fields(model).id).to_list()
        assert [each.orders for each in found] == [2, 1]


@baseline(
    "date_only_tags",
    "an_unrelated_day_is_not_a_conflict",
    "nothing_depends_on_the_session_date_style",
    "the_tag_value_listing_shows_the_canonical_text_in_date_order",
)
@pytest.mark.parametrize("tag_storage", TagStorage)
@pytest.mark.parametrize("style", ["ISO, MDY", "German, DMY", "SQL, DMY", "Postgres, MDY"])
async def test_days_as_tags(make: MakeStore, conninfo: str, tag_storage: TagStorage, style: str) -> None:
    store = make(make_conninfo(conninfo, options=f"-c DateStyle={style.replace(' ', '')}"), tag_storage=tag_storage)
    store.events.register_tag(Day, "day")

    async def place(day: date) -> None:
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), NewEvent(Placed(day=day, amount=1), tags=[Day(day)]))
            await session.save_changes()

    async with store:
        for day in (10, 2, 21):
            await place(date(1999, 3, day))
        page = await store.fetch_tag_values(Day, prefix="1999-03")
        assert [each.tag.root.day for each in page.tags] == [2, 10, 21]
        page = await store.fetch_tag_values(Day, prefix="1999-03", after=Day(date(1999, 3, 2)))
        assert [each.tag.root.day for each in page.tags] == [10, 21]
        for other, conflicts in ((TUESDAY, False), (MONDAY, True)):
            async with store.lightweight_session() as session:
                boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(Day(MONDAY)))
                await place(other)
                boundary.append(NewEvent(Placed(day=MONDAY, amount=1), tags=[Day(MONDAY)]))
                if conflicts:
                    with pytest.raises(TagConcurrencyError):
                        await session.save_changes()
                else:
                    await session.save_changes()
        async with store.query_session() as query:
            events = await query.events.query_by_tags(TagQuery(Day(MONDAY)))
            assert [event.data for event in events] == [Placed(day=MONDAY, amount=1)] * 2


# Times


@baseline(
    "event_schema_regressions",
    "quick_append_stamps_the_actual_instant",
    "compacting_a_stream_stamps_the_snapshot_with_the_actual_instant",
)
@pytest.mark.parametrize("zone", ["UTC", "America/New_York", "Asia/Kolkata"])
@pytest.mark.parametrize("identity", StreamIdentity)
@pytest.mark.parametrize("partitioned", [False, True])
async def test_times_in_other_zones(
    make: MakeStore, conninfo: str, zone: str, identity: StreamIdentity, *, partitioned: bool
) -> None:
    class Counted(BaseModel):
        id: UUID if identity is StreamIdentity.GUID else str  # type: ignore[valid-type]
        orders: int = 0

        @applies
        def on_placed(self, _: Placed) -> None:
            self.orders += 1

    connect = make_conninfo(conninfo, options=f"-c TimeZone={zone}")
    store = make(connect, stream_identity=identity, partition_archived_streams=partitioned)
    stream = uuid4() if identity is StreamIdentity.GUID else "stream"
    async with store, store.lightweight_session() as session:
        before = datetime.now(UTC) - timedelta(seconds=5)
        session.events.start_stream(stream, *[Placed(day=MONDAY, amount=1)] * 2)
        await session.save_changes()
        session.events.append(stream, Placed(day=MONDAY, amount=1))
        await session.save_changes()
        await session.events.compact_stream(Counted, stream, version=2)
        await session.save_changes()
        after = datetime.now(UTC) + timedelta(seconds=5)
        compacted, last = await session.events.fetch_stream(stream)
        assert isinstance(compacted.data, Compacted)
        state = await session.events.fetch_stream_state(stream)
        assert state is not None
        for time in (compacted.timestamp, last.timestamp, state.created, state.last_timestamp):
            assert before < time < after


# Tenants that have to be named


@baseline(
    "reading_the_event_store_with_the_default_tenant_disabled",
    "query_stream_states_is_reachable_for_a_tenant",
    "the_readers_tenant_less_members_answer_within_the_tenant",
    "the_tenant_less_overload_is_still_refused",
    "the_tenant_less_untyped_compaction_is_still_refused",
    "the_untyped_compaction_runs_in_the_tenants_scope",
)
async def test_a_store_without_a_default_tenant(make: MakeStore) -> None:
    class Counted(BaseModel):
        id: UUID
        orders: int = 0

        @applies
        def on_placed(self, _: Placed) -> None:
            self.orders += 1

    stream, own = uuid4(), uuid4()
    async with make(tenancy=TenancyStyle.CONJOINED, allow_default_tenant=False) as store:
        for tenant, count in (("a", 3), ("b", 2)):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(stream, *[Placed(day=MONDAY, amount=1)] * count)
                if tenant == "a":
                    session.events.start_stream(own, Placed(day=MONDAY, amount=1))
                await session.save_changes()
        for open_session in (store.query_session, store.lightweight_session):
            with pytest.raises(ConfigurationError, match="needs a tenant"):
                await open_session().__aenter__()
            with pytest.raises(DefaultTenantError):
                await open_session(tenant=DEFAULT_TENANT).__aenter__()
        async with store.lightweight_session(tenant="a") as session:
            states = await session.events.query_stream_states().order_by(fields(StreamState).version).to_list()
            assert [(state.id, state.version) for state in states] == [(own, 1), (stream, 3)]
            await session.events.compact_stream(Counted, stream)
            await session.save_changes()
            [event] = await session.events.fetch_stream(stream)
            assert isinstance(event.data, Compacted)
            assert event.data.snapshot == Counted(id=stream, orders=3)
        async with store.query_session(tenant="b") as query:
            assert len(await query.events.fetch_stream(stream)) == 2


# Tags that name the stream


class Folio(RootModel[UUID], frozen=True):
    pass


class Guest(RootModel[UUID], frozen=True):
    pass


class Room(RootModel[int], frozen=True):
    pass


class FolioDocument(BaseModel):
    id: UUID
    orders: int = 0

    @applies
    def on_placed(self, _: Placed) -> None:
        self.orders += 1


@baseline(
    "stream_identity_tags",
    "a_boundary_appends_to_the_stream_the_tag_keys",
    "a_second_decision_over_the_same_tag_fails_the_dcb_check",
    "a_writer_holding_the_stream_fails_its_own_version_check",
    "two_stream_identity_values_on_one_event_are_refused",
    "the_primary_stream_identity_wins",
)
@pytest.mark.parametrize("primary", [False, True])
async def test_tags_that_name_a_stream(make: MakeStore, *, primary: bool) -> None:
    store = make()
    store.events.register_tag(Folio, "folio", stream_identity=True, primary=primary)
    store.events.register_tag(Guest, "guest", stream_identity=True)
    store.events.register_tag(Room, "room")
    store.projections.snapshot(FolioDocument, SnapshotLifecycle.INLINE)
    folio, guest, placed = Folio(uuid4()), Guest(uuid4()), Placed(day=MONDAY, amount=1)

    async def place(*tags: RootModel[Any]) -> None:
        async with store.lightweight_session() as session:
            boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(folio))
            boundary.append(NewEvent(placed, tags=tags))
            await session.save_changes()

    async with store:
        await place(folio)
        await place(Room(101), folio)
        async with store.lightweight_session() as holder, store.lightweight_session() as decider:
            stream = await holder.events.fetch_for_writing(FolioDocument, folio.root)
            boundary = await decider.events.fetch_for_writing_by_tags(Load, TagQuery(folio))
            assert (stream.current_version, boundary.aggregate) == (2, Load(orders=2))
            await place(folio)
            stream.append(placed)
            with pytest.raises(ConcurrencyError):
                await holder.save_changes()
            boundary.append(NewEvent(placed, tags=[folio]))
            with pytest.raises(TagConcurrencyError):
                await decider.save_changes()
        if primary:
            await place(guest, folio)
        else:
            with pytest.raises(AmbiguousTagError):
                await place(guest, folio)
        async with store.query_session() as session:
            versions = [event.version for event in await session.events.fetch_stream(folio.root)]
            assert versions == [1, 2, 3, 4][: 3 + primary]
            assert await session.events.fetch_stream(guest.root) == []
            document = await session.load(FolioDocument, folio.root)
            assert document is not None
            assert document.orders == len(versions)


@baseline(
    "dcb_boundary_append_stream_routing",
    "with_for_aggregate_the_tag_value_is_the_stream",
    "without_for_aggregate_each_event_gets_its_own_stream_and_tag_reads_still_work",
)
@pytest.mark.parametrize("names", [False, True])
async def test_tags_of_an_aggregate(make: MakeStore, *, names: bool) -> None:
    store = make()
    store.events.register_tag(Folio, "folio", aggregate=FolioDocument if names else None)
    store.events.register_tag(Room, "room")
    folio = Folio(uuid4())
    async with store:
        for amount in (1, 2):
            async with store.lightweight_session() as session:
                boundary = await session.events.fetch_for_writing_by_tags(Load, TagQuery(folio))
                boundary.append(NewEvent(Placed(day=MONDAY, amount=amount), tags=[Room(1), folio]))
                await session.save_changes()
        async with store.query_session() as session:
            events: list[Event[Any]] = await session.events.query_by_tags(TagQuery(folio))
            state = await session.events.fetch_stream_state(folio.root)
            if names:
                assert [(event.stream_id, event.version) for event in events] == [(folio.root, 1), (folio.root, 2)]
                assert state is not None
                assert state.aggregate_type == "folio_document"
            else:
                assert len({event.stream_id for event in events} | {folio.root}) == 3
                assert state is None
            assert await session.events.aggregate_by_tags(Load, TagQuery(folio)) == Load(orders=2)


@baseline("async_fetch_edge_cases", "fetching_a_new_stream_twice_starts_it_once")
async def test_a_new_stream_that_is_fetched_twice(make: MakeStore) -> None:
    store, stream = make(), uuid4()
    store.projections.snapshot(FolioDocument, SnapshotLifecycle.ASYNC)
    async with store, store.lightweight_session() as session:
        first = await session.events.fetch_for_writing(FolioDocument, stream)
        second = await session.events.fetch_for_writing(FolioDocument, stream)
        assert (first.current_version, second.current_version) == (0, 0)
        session.events.append(stream, Placed(day=MONDAY, amount=1))
        second.append(Placed(day=TUESDAY, amount=2))
        assert len(session.pending_streams) == 1
        await session.save_changes()
        events = await session.events.fetch_stream(stream)
        assert [(event.version, event.data) for event in events] == [
            (1, Placed(day=MONDAY, amount=1)),
            (2, Placed(day=TUESDAY, amount=2)),
        ]
