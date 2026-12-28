"""What every event store does: starting, reading, correcting and rebuilding streams."""

from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    Compacted,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
    fields,
    projects,
)
from pymarten.errors import ArchivedStreamError, EmptyEventStreamError
from pymarten.listeners import ChangeSet, SessionListener
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests"
STARTING = f"{EVENTS}.marking_stream_as_isnew_on_capture"
EMPTY = f"{EVENTS}.cannot_start_a_stream_with_zero_events"
LIVE = f"{EVENTS}.when_doing_live_aggregations"
MONTHLY = f"{EVENTS}.monthly_account_activity_projection_tests"
REBUILDING = f"{EVENTS}.rebuilding_a_single_stream_projection"
TESTING = f"{EVENTS}.testing_projections"
EXPLICIT = f"{EVENTS}.using_explicit_code_for_live_aggregation"
CUSTOM = f"{EVENTS}.custom_projection_end_to_end"
FETCHING = f"{EVENTS}.fetching_live_aggregates_for_writing"
TAGGED = f"{EVENTS}.tag_grouped_projection_samples"
MEMBERS = f"{EVENTS}.identity_from_tag_documentation_samples"
BOUNDARY = f"{EVENTS}.dcb_boundary_regressions"
COMPACTING = f"{EVENTS}.stream_compacting"
COMMITTED = f"{EVENTS}.get_committed_events_from_listener_Tests"

type StreamKey = UUID | str


class A(BaseModel):
    pass


class B(BaseModel):
    pass


class C(BaseModel):
    pass


class Counts(BaseModel):
    id: UUID | str
    a: int = 0
    b: int = 0
    c: int = 0

    def add(self, event: BaseModel) -> None:
        name = type(event).__name__.lower()
        setattr(self, name, getattr(self, name) + 1)


class GuidCounts(Counts):
    id: UUID

    @applies
    def counted(self, event: A | B | C) -> None:
        self.add(event)


class StringCounts(Counts):
    id: str

    @applies
    def counted(self, event: A | B | C) -> None:
        self.add(event)


class ExplicitGuid(Counts):
    id: UUID


class ExplicitString(Counts):
    id: str


class GuidCounter(SingleStreamProjection[ExplicitGuid]):
    def evolve(self, counts: ExplicitGuid | None, stream_id: UUID, event: Event[A | B | C]) -> ExplicitGuid:
        counts = counts or ExplicitGuid(id=stream_id)
        counts.add(event.data)
        return counts


class StringCounter(SingleStreamProjection[ExplicitString]):
    def evolve(self, counts: ExplicitString | None, stream_id: str, event: Event[A | B | C]) -> ExplicitString:
        counts = counts or ExplicitString(id=stream_id)
        counts.add(event.data)
        return counts


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"basics_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


def new_id(identity: StreamIdentity) -> StreamKey:
    return uuid4() if identity is StreamIdentity.GUID else f"stream|{uuid4()}"


async def start(store: DocumentStore, stream_id: StreamKey, *events: BaseModel | NewEvent[Any]) -> None:
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, *events)
        await session.save_changes()


@pytest.mark.baseline(
    f"{STARTING}.isnew_on_start_stream",
    f"{STARTING}.isnew_on_start_stream_2",
    f"{STARTING}.should_be_existing_stream_on_append_event",
    f"{EMPTY}.should_be_unable_to_start_a_stream_without_any_events_as_guid",
    f"{EMPTY}.should_be_unable_to_start_a_stream_without_any_events_as_string",
    f"{EMPTY}.cannot_start_the_same_stream_twice_with_the_same_session",
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_starting_a_stream(conninfo: str, identity: StreamIdentity) -> None:
    async with DocumentStore(conninfo, options(stream_identity=identity)) as store:
        stream_id = new_id(identity)
        async with store.lightweight_session() as session:
            session.events.append(new_id(identity), A(), B())
            assert [stream.is_new for stream in session.pending_streams] == [False]
            session.eject_all_pending_changes()
            with pytest.raises(EmptyEventStreamError):
                session.events.start_stream(stream_id)
            session.events.start_stream(stream_id, A())
            assert [stream.is_new for stream in session.pending_streams] == [True]
            await session.save_changes()
            session.events.start_stream(stream_id, A())
            with pytest.raises(StreamAlreadyExistsError):
                await session.save_changes()


@pytest.mark.baseline(
    f"{EVENTS}.start_stream_should_enforce_that_it_is_a_new_stream"
    ".throw_exception_if_start_stream_is_called_on_existing_stream_with_the_same_tenant",
)
async def test_a_stream_is_new_to_its_tenant(conninfo: str) -> None:
    async with DocumentStore(conninfo, options(tenancy=TenancyStyle.CONJOINED)) as store:
        stream_id = uuid4()
        for tenant in ("one", "two"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(stream_id, A())
                await session.save_changes()
        async with store.lightweight_session(tenant="one") as session:
            session.events.start_stream(stream_id, A())
            with pytest.raises(StreamAlreadyExistsError):
                await session.save_changes()


@pytest.mark.baseline(
    f"{LIVE}.when_requesting_an_aggregate_for_an_invalid_version",
    f"{LIVE}.when_requesting_an_aggregate_for_an_invalid_version_with_string_identifiers",
)
@pytest.mark.parametrize(
    ("identity", "model"), [(StreamIdentity.GUID, GuidCounts), (StreamIdentity.STRING, StringCounts)]
)
async def test_a_version_that_is_not_reached(conninfo: str, identity: StreamIdentity, model: type[Counts]) -> None:
    async with DocumentStore(conninfo, options(stream_identity=identity)) as store:
        stream_id = new_id(identity)
        await start(store, stream_id, A(), B(), B(), C())
        async with store.query_session() as query:
            whole = await query.events.aggregate_stream(model, stream_id)
            assert whole == model(id=stream_id, a=1, b=2, c=1)
            assert await query.events.aggregate_stream(model, stream_id, version=4) == whole
            assert await query.events.aggregate_stream(model, stream_id, version=5) is None


@pytest.mark.baseline(
    f"{EVENTS}.time_travelling_samples.TimeTravellingByDateTimeShouldReturnStateAtPointOfTime",
)
async def test_an_aggregate_at_a_time(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        stream_id, now = uuid4(), datetime.now(UTC)
        times = [now - timedelta(hours=hours) for hours in (3, 2, 1)]
        await start(store, stream_id, *(NewEvent(A(), timestamp=time) for time in times))
        async with store.query_session() as query:
            events = query.events
            assert await events.aggregate_stream(GuidCounts, stream_id, timestamp=times[1]) == GuidCounts(
                id=stream_id, a=2
            )
            assert await events.aggregate_stream(GuidCounts, stream_id, version=2) == GuidCounts(id=stream_id, a=2)


@pytest.mark.baseline(
    f"{EXPLICIT}.does_not_create_tables",
    f"{EXPLICIT}.using_a_custom_projection_for_live_aggregation",
    f"{EXPLICIT}.using_a_custom_projection_for_live_aggregation_that_has_string_as_id",
    f"{EXPLICIT}.using_a_custom_projection_for_live_aggregation_with_query_session",
    f"{FETCHING}.using_a_custom_projection_fetch_latest",
    f"{FETCHING}.using_a_custom_projection_that_has_string_as_id_fetch_latest",
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.LIVE, ProjectionLifecycle.ASYNC])
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_an_aggregate_with_code_of_its_own(
    conninfo: str, identity: StreamIdentity, lifecycle: ProjectionLifecycle
) -> None:
    async with DocumentStore(conninfo, options(stream_identity=identity)) as store:
        model: type[Counts] = ExplicitGuid if identity is StreamIdentity.GUID else ExplicitString
        store.projections.add(GuidCounter() if identity is StreamIdentity.GUID else StringCounter(), lifecycle)
        stream_id = new_id(identity)
        await start(store, stream_id, A(), A(), B(), C(), C(), C())
        expected = model(id=stream_id, a=2, b=1, c=3)
        async with store.query_session() as query:
            assert await query.events.aggregate_stream(model, stream_id) == expected
            assert await query.events.fetch_latest(model, stream_id) == expected
        async with store.lightweight_session() as session:
            assert (await session.events.fetch_for_writing(model, stream_id)).aggregate == expected
        await store.storage.apply_all_configured_changes_to_database()
        with psycopg.connect(conninfo) as connection:
            found = connection.execute(
                "select count(*) from pg_tables where schemaname = %s and tablename like 'mt\\_doc\\_explicit%%'",
                (store.options.schema,),
            ).fetchone()
        assert found == (int(lifecycle is ProjectionLifecycle.ASYNC),)


class Opened(BaseModel):
    name: str


class Deposited(BaseModel):
    amount: int


class Withdrawn(BaseModel):
    amount: int


class Month(BaseModel):
    id: str
    deposits: int = 0
    withdrawals: int = 0
    transactions: int = 0


class ByMonth(MultiStreamProjection[Month]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Event[Deposited], self._month)
        self.identity(Event[Withdrawn], self._month)

    @staticmethod
    def _month(event: Event[Any]) -> str:
        return f"{event.stream_id}:{event.timestamp:%Y-%m}"

    @applies
    def deposited(self, event: Deposited, month: Month) -> None:
        month.deposits += event.amount
        month.transactions += 1

    @applies
    def withdrawn(self, event: Withdrawn, month: Month) -> None:
        month.withdrawals += event.amount
        month.transactions += 1


@pytest.mark.baseline(
    f"{MONTHLY}.events_across_months_produce_separate_documents",
    f"{MONTHLY}.multiple_accounts_same_month_are_separate",
)
async def test_a_document_for_each_month(conninfo: str) -> None:
    january, february = datetime(2026, 1, 15, 10, tzinfo=UTC), datetime(2026, 2, 3, 10, tzinfo=UTC)
    async with DocumentStore(conninfo, options()) as store:
        store.projections.add(ByMonth(), ProjectionLifecycle.INLINE)
        one, two = uuid4(), uuid4()
        await start(
            store,
            one,
            Opened(name="Checking"),
            NewEvent(Deposited(amount=1000), timestamp=january),
            NewEvent(Withdrawn(amount=200), timestamp=january + timedelta(days=5)),
        )
        await start(store, two, NewEvent(Deposited(amount=7), timestamp=january))
        async with store.lightweight_session() as session:
            session.events.append(one, NewEvent(Deposited(amount=2000), timestamp=february))
            await session.save_changes()
            assert await session.query(Month).order_by(fields(Month).deposits).to_list() == [
                Month(id=f"{two}:2026-01", deposits=7, transactions=1),
                Month(id=f"{one}:2026-01", deposits=1000, withdrawals=200, transactions=2),
                Month(id=f"{one}:2026-02", deposits=2000, transactions=1),
            ]


@pytest.mark.baseline(
    f"{EVENTS}.protecting_sensitive_data.overwrite_event_data_with_headers",
    f"{EVENTS}.protecting_sensitive_data.overwrite_event_data_without_headers",
    f"{EVENTS}.replacing_events.simple_replacement_all_metadata_turned_on",
    f"{EVENTS}.replacing_events.simple_replacement_default_settings",
)
@pytest.mark.parametrize("metadata", [False, True])
async def test_correcting_events(conninfo: str, *, metadata: bool) -> None:
    async with DocumentStore(conninfo, options(event_metadata=metadata)) as store:
        stream_id = uuid4()
        await start(store, stream_id, Opened(name="Destroy the ring"), Deposited(amount=1))
        async with store.lightweight_session() as session:
            first, last = await session.events.fetch_stream(stream_id)
            headers = {"reason": "privacy"} if metadata else {}
            session.events.overwrite_event(replace(first, data=Opened(name="Go home"), headers=headers))
            session.events.completely_replace_event(last.sequence, Withdrawn(amount=2))
            await session.save_changes()
            corrected, other = await session.events.fetch_stream(stream_id)
            loaded = await session.events.load(first.id)
        assert loaded is not None
        assert (loaded.data, loaded.headers or {}) == (Opened(name="Go home"), headers)
        assert (corrected.id, corrected.sequence, corrected.version) == (first.id, first.sequence, 1)
        assert (other.data, other.sequence, other.version) == (Withdrawn(amount=2), last.sequence, 2)
        assert other.type_name == "withdrawn"
        assert other.id != last.id
        assert other.timestamp != last.timestamp


@pytest.mark.baseline(
    f"{REBUILDING}.rebuild_by_guid_identity",
    f"{REBUILDING}.rebuild_by_string_identity",
    f"{REBUILDING}.rebuild_an_up_to_date_revisioned_aggregate_by_string_identity",
    f"{REBUILDING}.rebuild_existing_aggregate",
)
@pytest.mark.parametrize(
    ("identity", "model"), [(StreamIdentity.GUID, GuidCounts), (StreamIdentity.STRING, StringCounts)]
)
async def test_rebuilding_one_document(conninfo: str, identity: StreamIdentity, model: type[Counts]) -> None:
    async with DocumentStore(conninfo, options(stream_identity=identity)) as store:
        store.projections.snapshot(model, SnapshotLifecycle.INLINE)
        stream_id = new_id(identity)
        await start(store, stream_id, A(), A(), B())
        expected = model(id=stream_id, a=2, b=1)
        with psycopg.connect(conninfo) as connection:
            for change in ("", "delete from {}", "update {} set data = jsonb_set(data, '{{A}}', '7')"):
                if change:
                    table = f"{store.options.schema}.mt_doc_{model.__name__.lower()}"
                    connection.execute(change.format(table))
                    connection.commit()
                await store.rebuild_single_stream(model, stream_id)
                async with store.query_session() as query:
                    assert await query.load(model, stream_id) == expected


@pytest.mark.baseline(
    f"{EVENTS}.event_type_index_tests.event_type_index_is_created_when_enabled",
    f"{EVENTS}.event_type_index_tests.event_type_index_is_not_created_by_default",
)
@pytest.mark.parametrize("settings", [{}, {"index_event_types": True}])
async def test_an_index_for_event_types(conninfo: str, settings: dict[str, bool]) -> None:
    async with DocumentStore(conninfo, options(**settings)) as store:
        await start(store, uuid4(), A())
        with psycopg.connect(conninfo) as connection:
            found = connection.execute(
                "select 1 from pg_indexes where schemaname = %s and indexname like '%%event_type%%'",
                (store.options.schema,),
            ).fetchall()
        assert len(found) == len(settings)


@pytest.mark.baseline(
    f"{TESTING}.test_async_aggregation",
    f"{TESTING}.test_async_aggregation_with_wait_for",
    f"{TESTING}.test_inline_aggregation",
    f"{TESTING}.test_live_aggregation",
)
async def test_each_way_to_get_an_aggregate(conninfo: str) -> None:
    stream_id, expected = uuid4(), None
    settings = options()
    async with DocumentStore(conninfo, settings) as store:
        await start(store, stream_id, A(), B(), B())
        expected = GuidCounts(id=stream_id, a=1, b=2)
        async with store.query_session() as query:
            assert await query.events.aggregate_stream(GuidCounts, stream_id) == expected
    async with DocumentStore(conninfo, settings) as store:
        store.projections.snapshot(GuidCounts, SnapshotLifecycle.ASYNC)
        await store.projection_daemon().rebuild(GuidCounts)
        async with store.query_session() as query:
            assert await query.load(GuidCounts, stream_id) == expected
        async with store.projection_daemon():
            await start(store, other := uuid4(), A())
            await store.wait_for_non_stale_projection_data(timedelta(seconds=20))
            async with store.query_session() as query:
                assert await query.load(GuidCounts, other) == GuidCounts(id=other, a=1)


@pytest.mark.baseline(
    f"{EVENTS}.archiving_events.prevent_append_operation_for_archived_stream_on_sync_commit",
)
@pytest.mark.parametrize("partitioned", [False, True])
async def test_appending_to_an_archived_stream(conninfo: str, *, partitioned: bool) -> None:
    async with DocumentStore(conninfo, options(partition_archived_streams=partitioned)) as store:
        stream_id = uuid4()
        await start(store, stream_id, A())
        async with store.lightweight_session() as session:
            session.events.archive_stream(stream_id)
            await session.save_changes()
            session.events.append(stream_id, B())
            with pytest.raises(ArchivedStreamError) as caught:
                await session.save_changes()
        assert str(stream_id) in str(caught.value)


class RegionId(RootModel[str], frozen=True):
    pass


class AccountId(RootModel[UUID], frozen=True):
    pass


async def found_by(store: DocumentStore, tag: RootModel[Any], tenant: str | None = None) -> int:
    async with store.query_session(tenant=tenant) as query:
        return len(await query.events.query_by_tags(TagQuery(tag)))


@pytest.mark.baseline(
    f"{EVENTS}.dcb_multiple_tags_of_one_type_tests.append_stores_every_tag_of_one_type",
    f"{EVENTS}.dcb_multiple_tags_of_one_type_tests.start_stream_stores_every_tag_of_one_type",
)
async def test_several_tags_of_one_type(conninfo: str) -> None:
    async with DocumentStore(conninfo, options()) as store:
        store.events.register_tag(AccountId)
        one, two = AccountId(uuid4()), AccountId(uuid4())
        stream_id = uuid4()
        await start(store, stream_id, NewEvent(A(), tags=[one, two]))
        assert (await found_by(store, one), await found_by(store, two)) == (1, 1)
        async with store.lightweight_session() as session:
            session.events.append(stream_id, NewEvent(B(), tags=[one, two]))
            await session.save_changes()
        assert (await found_by(store, one), await found_by(store, two)) == (2, 2)


@pytest.mark.baseline(
    f"{EVENTS}.hstore_assign_tag_where_tests.assign_tag_where_merges_across_different_tag_types_on_same_event",
    f"{EVENTS}.hstore_assign_tag_where_tests.assign_tag_where_overwrites_same_tag_type_in_hstore_mode",
)
async def test_assigning_tags_in_one_column(conninfo: str) -> None:
    async with DocumentStore(conninfo, options(tag_storage=TagStorage.HSTORE)) as store:
        store.events.register_tag(RegionId)
        store.events.register_tag(AccountId)
        await start(store, uuid4(), A())
        east, west, account = RegionId("east"), RegionId("west"), AccountId(uuid4())
        counts = []
        for tag in (east, account, west):
            async with store.lightweight_session() as session:
                session.events.assign_tag_where(tag, fields(Event).type_name == "a")
                await session.save_changes()
            counts.append([await found_by(store, each) for each in (east, west, account)])
        assert counts == [[1, 0, 0], [1, 0, 1], [0, 1, 1]]


@pytest.mark.baseline(
    f"{EVENTS}.deleting_tagged_events.deleting_a_single_tagged_stream_through_the_cleaner",
    f"{EVENTS}.deleting_tagged_events.deleting_a_single_tagged_stream_of_one_tenant_through_the_cleaner",
    f"{BOUNDARY}.deleting_a_stream_without_a_tenant_deletes_it_in_every_tenant",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_deleting_one_stream(conninfo: str, storage: TagStorage) -> None:
    settings = options(tenancy=TenancyStyle.CONJOINED, tag_storage=storage)
    async with DocumentStore(conninfo, settings) as store:
        store.events.register_tag(AccountId)
        doomed, kept, tag = uuid4(), uuid4(), AccountId(uuid4())
        for tenant in ("one", "two"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(doomed, NewEvent(A(), tags=[tag]), NewEvent(B(), tags=[tag]))
                session.events.start_stream(kept, NewEvent(A(), tags=[tag]))
                await session.save_changes()
        await store.clean.delete_single_event_stream(doomed, tenant="one")
        assert (await found_by(store, tag, "one"), await found_by(store, tag, "two")) == (1, 3)
        async with store.query_session(tenant="one") as query:
            assert await query.events.fetch_stream(doomed) == []
            assert await query.events.fetch_stream_state(doomed) is None
            assert len(await query.events.fetch_stream(kept)) == 1
        for _ in range(2):  # The second time, there is nothing left to delete.
            await store.clean.delete_single_event_stream(kept)
        assert (await found_by(store, tag, "one"), await found_by(store, tag, "two")) == (0, 2)


@pytest.mark.baseline(f"{BOUNDARY}.a_boundary_that_read_a_deleted_stream_conflicts")
@pytest.mark.parametrize("storage", TagStorage)
async def test_deciding_on_a_deleted_stream(conninfo: str, storage: TagStorage) -> None:
    async with DocumentStore(conninfo, options(tag_storage=storage)) as store:
        store.events.register_tag(AccountId)
        tag = AccountId(uuid4())
        doomed = uuid4()
        for stream_id in (doomed, uuid4()):
            await start(store, stream_id, NewEvent(Received(account=stream_id, amount=1), tags=[tag]))
        async with store.lightweight_session() as session:
            boundary = await session.events.fetch_for_writing_by_tags(Total, TagQuery(tag))
            assert boundary.aggregate == Total(amount=2)
            await store.clean.delete_single_event_stream(doomed)
            boundary.append(NewEvent(Charged(amount=2), tags=[tag]))
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()


class Received(BaseModel):
    account: UUID
    amount: int


class Charged(BaseModel):
    amount: int


class Total(BaseModel):
    amount: int = 0

    @applies
    def received(self, event: Received) -> None:
        self.amount += event.amount


class Balance(BaseModel):
    id: UUID
    amount: int = 0


class ByAccount(MultiStreamProjection[Balance]):
    def __init__(self) -> None:
        super().__init__()
        self.identity_from_tag(AccountId)

    @applies
    def received(self, event: Received, balance: Balance) -> None:
        balance.amount += event.amount

    @applies
    def charged(self, event: Charged, balance: Balance) -> None:
        balance.amount -= event.amount


@pytest.mark.baseline(
    f"{TAGGED}.accounts_are_built_from_their_tagged_events",
    f"{TAGGED}.each_tenant_gets_its_own_document_for_one_tag_value",
    f"{MEMBERS}.async_projection_groups_by_tag_and_rebuilds_from_the_stored_tags",
    f"{MEMBERS}.inline_projection_groups_events_from_many_streams_by_their_tag",
    f"{MEMBERS}.tag_events_by_feeds_the_same_projection",
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_balances_by_tag(conninfo: str, lifecycle: ProjectionLifecycle) -> None:
    async with DocumentStore(conninfo, options(tenancy=TenancyStyle.CONJOINED)) as store:
        store.events.register_tag(AccountId)
        store.events.tag_with(Received, lambda event: AccountId(event.account))
        store.projections.add(ByAccount(), lifecycle)
        checking, savings = uuid4(), uuid4()

        async def check() -> None:
            async with store.query_session(tenant="red") as red, store.query_session(tenant="blue") as blue:
                found = [await red.load(Balance, checking), await red.load(Balance, savings)]
                assert found == [Balance(id=checking, amount=95), Balance(id=savings, amount=-5)]
                assert await blue.load(Balance, checking) == Balance(id=checking, amount=25)

        async with store.lightweight_session(tenant="red") as session:
            session.events.start_stream(uuid4(), Received(account=checking, amount=100))
            fee = NewEvent(Charged(amount=5), tags=[AccountId(checking), AccountId(savings)])
            session.events.start_stream(uuid4(), fee)
            await session.save_changes()
        async with store.lightweight_session(tenant="blue") as session:
            session.events.start_stream(uuid4(), Received(account=checking, amount=25))
            await session.save_changes()
        daemon = store.projection_daemon()
        await daemon.catch_up()
        await check()
        await daemon.rebuild_identity(ByAccount, checking, tenant="blue")
        await check()
        await daemon.rebuild(ByAccount)
        await check()


@pytest.mark.baseline(
    f"{COMPACTING}.end_to_end_string_identification_at_specified_version",
    f"{COMPACTING}.store_level_compaction_by_guid_identity",
    f"{COMPACTING}.store_level_compaction_by_string_identity",
)
@pytest.mark.parametrize("version", [None, 3])
@pytest.mark.parametrize(
    ("identity", "model"), [(StreamIdentity.GUID, GuidCounts), (StreamIdentity.STRING, StringCounts)]
)
async def test_compacting(conninfo: str, identity: StreamIdentity, model: type[Counts], version: int | None) -> None:
    async with DocumentStore(conninfo, options(stream_identity=identity)) as store:
        store.projections.snapshot(model, SnapshotLifecycle.INLINE)
        stream_id = new_id(identity)
        await start(store, stream_id, A(), B(), A(), C(), A())
        async with store.lightweight_session() as session:
            assert await session.events.compact_stream(model, stream_id, version=version)
            await session.save_changes()
            state = await session.events.fetch_stream_state(stream_id)
            first, *others = await session.events.fetch_stream(stream_id)
            whole = await session.events.aggregate_stream(model, stream_id)
        assert state is not None
        assert state.version == 5
        snapshot = model(id=stream_id, a=2, b=1) if version else model(id=stream_id, a=3, b=1, c=1)
        assert isinstance(first.data, Compacted)
        assert (first.version, first.data.snapshot) == (version or 5, snapshot)
        assert [event.data for event in others] == ([C(), A()] if version else [])
        assert whole == model(id=stream_id, a=3, b=1, c=1)


class Committed(SessionListener):
    def __init__(self) -> None:
        self.events: list[Sequence[Event[Any]]] = []

    @override
    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        self.events.append(changes.events)


@pytest.mark.baseline(
    f"{COMMITTED}.get_correct_events_across_multiple_stream",
    f"{COMMITTED}.get_correct_events_from_single_stream",
)
async def test_a_listener_gets_the_events(conninfo: str) -> None:
    committed = Committed()
    async with DocumentStore(conninfo, options(listeners=(committed,))) as store:
        one, two = uuid4(), uuid4()
        async with store.lightweight_session() as session:
            session.events.start_stream(one, A())
            await session.save_changes()
            session.events.append(one, B(), C())
            session.events.start_stream(two, A(), C())
            await session.save_changes()
    assert [[(event.stream_id, event.data) for event in events] for events in committed.events] == [
        [(one, A())],
        [(one, B()), (one, C()), (two, A()), (two, C())],
    ]


class Slain(BaseModel):
    name: str


class Monster(BaseModel):
    id: UUID
    name: str


class Monsters(EventProjection):
    @projects
    def slain(self, event: Event[Slain]) -> Monster:
        return Monster(id=event.id, name=event.data.name)


@pytest.mark.baseline(
    f"{EVENTS}.inline_transformation_of_events.async_projection_of_events",
    f"{EVENTS}.inline_transformation_of_events.sync_projection_of_events",
    f"{EVENTS}.inline_transformation_of_events.sync_projection_of_events_with_direct_configuration",
)
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_a_document_for_each_event(conninfo: str, tenancy: TenancyStyle) -> None:
    async with DocumentStore(conninfo, options(tenancy=tenancy)) as store:
        store.projections.add(Monsters(), ProjectionLifecycle.INLINE)
        tenant = "one" if tenancy is TenancyStyle.CONJOINED else None
        async with store.lightweight_session(tenant=tenant) as session:
            stream_id = uuid4()
            session.events.start_stream(stream_id, A(), Slain(name="Troll"), B(), Slain(name="Dragon"))
            await session.save_changes()
            events = await session.events.fetch_stream(stream_id)
            expected = [Monster(id=event.id, name=event.data.name) for event in events if isinstance(event.data, Slain)]
            assert len(expected) == 2
            assert await session.load_many(Monster, [each.id for each in expected]) == expected


@pytest.mark.baseline(
    f"{EVENTS}.native_batch_reads.load_many_by_string_makes_one_round_trip",
)
async def test_loading_many_with_one_statement(conninfo: str) -> None:
    async with DocumentStore(conninfo, options(stream_identity=StreamIdentity.STRING)) as store:
        store.projections.snapshot(StringCounts, SnapshotLifecycle.INLINE)
        ids = [f"key-{i}" for i in range(10)]
        for stream_id in ids:
            await start(store, stream_id, A())
        async with store.query_session() as session:
            before = session.request_count
            assert len(await session.load_many(StringCounts, ids)) == 10
            assert session.request_count == before + 1
