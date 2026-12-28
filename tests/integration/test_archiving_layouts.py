"""Archiving in every layout of the tables: with partitions or not, by tenant or not, and with both types of id."""

from collections.abc import AsyncIterator
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    Archived,
    ArchivedStreamError,
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    NaturalKey,
    NewEvent,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TenancyStyle,
    applies,
    natural_key_source,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

EVENTS = "EventSourcingTests.archiving_events"
REGRESSIONS = "EventSourcingTests.archiving_regressions"
DELETING = "EventSourcingTests.delete_single_event_stream"
AGAIN = "EventSourcingTests.unarchiving_streams"


class Number(RootModel[str], frozen=True):
    pass


class Opened(BaseModel):
    number: Number


class Posted(BaseModel):
    amount: int


class Closed(BaseModel):
    pass


class Ledger(BaseModel):
    id: Any = None
    number: Annotated[Number | None, NaturalKey()] = None
    balance: int = 0

    @natural_key_source
    @staticmethod
    def key_of(event: Opened) -> Number:
        return event.number

    @applies
    def on_opened(self, event: Opened) -> None:
        self.number = event.number

    @applies
    def on_posted(self, event: Posted) -> None:
        self.balance += event.amount

    def should_delete(self, _: Closed) -> bool:
        return True


class LedgerByGuid(Ledger):
    id: UUID


class LedgerByKey(Ledger):
    id: str


class Books:
    """A store with one of the layouts, and what can be seen of a stream in its tables."""

    def __init__(self, store: DocumentStore, conninfo: str) -> None:
        self.store, self.conninfo = store, conninfo
        self.tenant = "one" if store.options.tenancy is TenancyStyle.CONJOINED else None
        self.by_guid = store.options.stream_identity is StreamIdentity.GUID
        self.model: type[Ledger] = LedgerByGuid if self.by_guid else LedgerByKey

    def new_id(self) -> StreamId:
        return uuid4() if self.by_guid else f"ledger-{uuid4().hex}"

    async def append(self, stream: StreamId, *events: BaseModel, tenant: str | None = None) -> None:
        async with self.store.lightweight_session(tenant=tenant or self.tenant) as session:
            session.events.append(stream, *events)
            await session.save_changes()

    async def archive(self, stream: StreamId, *, back: bool = False) -> None:
        async with self.store.lightweight_session(tenant=self.tenant) as session:
            (session.events.unarchive_stream if back else session.events.archive_stream)(stream)
            await session.save_changes()

    async def is_archived(self, stream: StreamId, tenant: str | None = None) -> tuple[bool, list[bool]]:
        """Whether the stream is, and each of its events."""
        async with await psycopg.AsyncConnection.connect(self.conninfo) as connection:
            found = []
            for table, column in ("mt_streams", "id"), ("mt_events", "stream_id"):
                rows = await connection.execute(
                    f"select is_archived from {table} where {column} = %s and tenant_id = %s",  # noqa: S608
                    (stream, tenant or self.tenant or "*DEFAULT*"),
                )
                found.append([value for [value] in await rows.fetchall()])
        [[is_archived], events] = found
        return is_archived, events


@pytest.fixture(params=[False, True], ids=["together", "partitioned"])
def partitioned(request: pytest.FixtureRequest) -> bool:
    return bool(request.param)


@pytest.fixture(params=StreamIdentity, ids=lambda identity: identity.name.lower())
def identity(request: pytest.FixtureRequest) -> Any:  # noqa: ANN401
    return request.param


@pytest.fixture(params=[TenancyStyle.SINGLE, TenancyStyle.CONJOINED], ids=lambda style: style.name.lower())
async def books(
    request: pytest.FixtureRequest, marten_databases: MartenDatabases, *, partitioned: bool, identity: StreamIdentity
) -> AsyncIterator[Books]:
    options = StoreOptions(
        tenancy=request.param,
        stream_identity=identity,
        partition_archived_streams=partitioned,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
    )
    conninfo = marten_databases.new(options)
    async with DocumentStore(conninfo, options) as store:
        yield Books(store, conninfo)


def opened(*amounts: int, number: str = "L-1") -> list[BaseModel]:
    return [Opened(number=Number(number)), *(Posted(amount=amount) for amount in amounts)]


@pytest.mark.baseline(
    f"{EVENTS}.archive_stream_by_guid",
    f"{EVENTS}.archive_stream_by_string",
    f"{EVENTS}.archive_stream_by_guid_when_tenanted",
    f"{EVENTS}.fetch_stream_filters_out_archived_events",
    f"{EVENTS}.prevent_append_operation_for_archived_stream_on_async_commit",
    f"{EVENTS}.using_with_conjoined_tenancy_and_for_tenant_string_identity",
    f"{EVENTS}.using_with_conjoined_tenancy_and_for_tenant_guid_identity",
)
async def test_archiving(books: Books) -> None:
    stream, neighbour = books.new_id(), books.new_id()
    await books.append(stream, *opened(1, 2))
    await books.append(neighbour, *opened(3))
    if books.tenant:
        await books.append(stream, *opened(4), tenant="two")
    assert await books.is_archived(stream) == (False, [False] * 3)

    # With a session of another tenant, as `ForTenant` is used in .NET.
    async with books.store.lightweight_session(tenant="other" if books.tenant else None) as session:
        own = session.for_tenant(books.tenant) if books.tenant else session
        own.events.archive_stream(stream)
        await session.save_changes()
    assert await books.is_archived(stream) == (True, [True] * 3)
    assert await books.is_archived(neighbour) == (False, [False] * 2)
    if books.tenant:
        assert await books.is_archived(stream, "two") == (False, [False] * 2)

    async with books.store.lightweight_session(tenant=books.tenant) as session:
        state = await session.events.fetch_stream_state(stream)
        assert state is not None
        assert state.is_archived
        assert await session.events.fetch_stream(stream) == []
        assert len(await session.events.fetch_stream(neighbour)) == 2
        session.events.append(stream, Posted(amount=5))
        with pytest.raises(ArchivedStreamError) as refused:
            await session.save_changes()
    assert refused.value.stream_id == stream


@pytest.mark.baseline(
    f"{EVENTS}.capture_archived_event_with_inline_projection_will_archive_the_stream",
    f"{EVENTS}.capture_a_lone_archived_event_with_inline_projection_will_archive_the_stream",
    f"{EVENTS}.capture_archived_event_with_async_projection_will_archive_the_stream",
    f"{EVENTS}.capture_archived_event_with_inline_projection_will_archive_the_stream_string_identified",
    f"{EVENTS}.capture_archived_with_should_delete_event",
)
@pytest.mark.parametrize("lifecycle", SnapshotLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
@pytest.mark.parametrize("before", [[], [Posted(amount=2)], [Closed()]], ids=["alone", "with-another", "with-delete"])
async def test_the_archived_event(books: Books, lifecycle: SnapshotLifecycle, before: list[BaseModel]) -> None:
    books.store.projections.snapshot(books.model, lifecycle)
    stream, neighbour = books.new_id(), books.new_id()
    await books.append(stream, *opened(1))
    await books.append(neighbour, *opened(1, number="L-2"))
    if lifecycle is SnapshotLifecycle.ASYNC:
        await books.store.projection_daemon().catch_up()
    await books.append(stream, *before, Archived(reason="complete"))
    if lifecycle is SnapshotLifecycle.ASYNC:
        await books.store.projection_daemon().catch_up()
    assert await books.is_archived(stream) == (True, [True] * (3 + len(before)))
    assert await books.is_archived(neighbour) == (False, [False] * 2)
    async with books.store.query_session(tenant=books.tenant) as session:
        ledger = await session.load(books.model, stream)
    if before == [Closed()]:
        assert ledger is None
    else:
        assert ledger is not None
        assert ledger.balance == (3 if before else 1)


@pytest.mark.baseline(
    f"{AGAIN}.an_unarchived_stream_can_be_appended_to",
    f"{AGAIN}.an_unarchived_stream_accepts_an_append_at_its_expected_version",
    f"{AGAIN}.raw_event_queries_see_the_events_again",
    f"{AGAIN}.live_aggregation_and_fetch_for_writing_see_the_events_again",
    f"{AGAIN}.sample_usage",
)
async def test_unarchiving(books: Books) -> None:
    stream = books.new_id()
    await books.append(stream, *opened(7))
    await books.archive(stream)
    with pytest.raises(ArchivedStreamError):
        await books.append(stream, Posted(amount=1))
    async with books.store.query_session(tenant=books.tenant) as session:
        assert await session.events.query_all_raw_events().count() == 0
        assert await session.events.aggregate_stream(books.model, stream) is None

    await books.archive(stream, back=True)
    assert await books.is_archived(stream) == (False, [False] * 2)
    async with (
        books.store.lightweight_session(tenant=books.tenant) as session,
        books.store.lightweight_session(tenant=books.tenant) as late,
    ):
        assert await session.events.query_all_raw_events().count() == 2
        assert await session.events.query_raw_event_data_only(Posted).to_list() == [Posted(amount=7)]
        found = await session.events.fetch_for_writing(books.model, stream, expected_version=2)
        stale = await late.events.fetch_for_writing(books.model, stream, expected_version=2)
        assert found.aggregate is not None
        assert (found.aggregate.balance, found.current_version) == (7, 2)
        found.append(Posted(amount=3))
        await session.save_changes()
        stale.append(Posted(amount=100))
        with pytest.raises(ConcurrencyError):
            await late.save_changes()
        ledger = await session.events.aggregate_stream(books.model, stream)
        assert ledger is not None
        assert ledger.balance == 10


@pytest.mark.baseline(f"{AGAIN}.unarchiving_in_the_same_session_as_the_archive_leaves_the_stream_live")
async def test_both_in_one_save(books: Books) -> None:
    stream = books.new_id()
    await books.append(stream, *opened())
    async with books.store.lightweight_session(tenant=books.tenant) as session:
        session.events.archive_stream(stream)
        session.events.unarchive_stream(stream)
        await session.save_changes()
        assert len(await session.events.fetch_stream(stream)) == 1
    assert await books.is_archived(stream) == (False, [False])


@pytest.mark.baseline(
    f"{AGAIN}.unarchiving_with_the_wrong_identity_kind_is_refused",
    f"{AGAIN}.unarchiving_with_the_wrong_identity_kind_is_refused_for_string_streams",
)
async def test_the_wrong_type_of_id(books: Books) -> None:
    wrong: StreamId = "a key" if books.by_guid else uuid4()
    async with books.store.lightweight_session(tenant=books.tenant) as session:
        for action in session.events.archive_stream, session.events.unarchive_stream, session.events.tombstone_stream:
            with pytest.raises(ConfigurationError):
                action(wrong)


@pytest.mark.baseline(
    f"{AGAIN}.an_inline_snapshot_is_neither_touched_by_unarchiving_nor_rewound",
    f"{AGAIN}.an_async_projection_picks_up_new_events_after_unarchiving",
)
@pytest.mark.parametrize("lifecycle", SnapshotLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
async def test_the_snapshot_goes_on_where_it_was(books: Books, lifecycle: SnapshotLifecycle) -> None:
    books.store.projections.snapshot(books.model, lifecycle)
    daemon = books.store.projection_daemon()

    async def balance() -> int:
        if lifecycle is SnapshotLifecycle.ASYNC:
            await daemon.catch_up()
        async with books.store.query_session(tenant=books.tenant) as session:
            ledger = await session.load(books.model, stream)
        assert ledger is not None
        return ledger.balance

    stream = books.new_id()
    await books.append(stream, *opened(4))
    assert await balance() == 4
    await books.archive(stream)
    assert await balance() == 4
    await books.archive(stream, back=True)
    assert await balance() == 4
    await books.append(stream, Posted(amount=6))
    assert await balance() == 10


@pytest.mark.baseline(
    f"{AGAIN}.a_natural_key_claimed_while_archived_stays_with_its_new_owner",
    f"{AGAIN}.archiving_two_holders_of_one_natural_key_in_turn_succeeds",
)
@pytest.mark.parametrize("second_is_archived", [False, True])
async def test_two_streams_with_one_natural_key(books: Books, *, second_is_archived: bool) -> None:
    books.store.projections.snapshot(books.model, SnapshotLifecycle.INLINE)
    first, second = books.new_id(), books.new_id()
    await books.append(first, *opened(1))
    await books.archive(first)
    await books.append(second, *opened(2))
    if second_is_archived:
        await books.archive(second)
    await books.archive(first, back=True)
    assert await books.is_archived(first) == (False, [False] * 2)
    assert await books.is_archived(second) == (second_is_archived, [second_is_archived] * 2)
    async with books.store.query_session(tenant=books.tenant) as session:
        ledger = await session.events.fetch_latest(books.model, Number("L-1"))
    if second_is_archived and not books.store.options.partition_archived_streams:
        # As in .NET, there is one row for each key without partitions, and the second stream took it.
        assert ledger is None
    else:
        assert ledger is not None
        assert ledger.id == (first if second_is_archived else second)


@pytest.mark.baseline(f"{AGAIN}.the_unarchive_function_is_not_reported_as_drift")
async def test_the_schema_matches(books: Books) -> None:
    books.store.projections.snapshot(books.model, SnapshotLifecycle.INLINE)
    await books.store.storage.apply_all_configured_changes_to_database()
    await books.store.storage.assert_database_matches_configuration()


@pytest.mark.baseline(
    f"{DELETING}.delete_stream_by_guid_id_async",
    f"{DELETING}.delete_stream_by_guid_id_async_with_multi_tenancy",
    f"{DELETING}.delete_stream_by_guid_id",
    f"{DELETING}.delete_stream_by_guid_id_conjoined_tenancy",
    f"{DELETING}.delete_stream_by_string_key",
    f"{DELETING}.delete_stream_by_string_key_multi_tenanted",
)
@pytest.mark.parametrize("archived", [False, True])
async def test_deleting_a_stream(books: Books, *, archived: bool) -> None:
    stream, neighbour = books.new_id(), books.new_id()
    await books.append(stream, *opened(1))
    await books.append(neighbour, *opened(2, number="L-2"))
    if archived:
        await books.archive(stream)
    async with books.store.lightweight_session(tenant=books.tenant) as session:
        session.events.tombstone_stream(stream)
        await session.save_changes()
        assert await session.events.fetch_stream_state(stream) is None
        events = await session.events.query_all_raw_events().include_archived().to_list()
        assert [event.stream_id for event in events] == [neighbour] * 2
        session.events.start_stream(stream, *opened())
        await session.save_changes()
        assert [event.version for event in await session.events.fetch_stream(stream)] == [1]


@pytest.mark.baseline(
    f"{REGRESSIONS}.happy_path__no_partitioning__guid__throws_when_starting_with_id_of_archived_stream",
    f"{REGRESSIONS}.happy_path__no_partitioning__string_key__throws_when_starting_with_key_of_archived_stream",
)
async def test_starting_a_stream_with_the_id_of_an_archived_one(books: Books) -> None:
    stream = books.new_id()
    await books.append(stream, *opened())
    await books.archive(stream)
    async with books.store.lightweight_session(tenant=books.tenant) as session:
        session.events.start_stream(stream, *opened())
        with pytest.raises((StreamAlreadyExistsError, ArchivedStreamError)):
            await session.save_changes()
    assert await books.is_archived(stream) == (True, [True])


@pytest.mark.baseline(f"{REGRESSIONS}.archive_stream_succeeds_after_a_post_creation_column_add")
async def test_a_column_that_was_added_later(books: Books) -> None:
    """In the table it comes last, and not where a new table has it."""
    stream = books.new_id()
    await books.append(stream, *opened(1))
    async with await psycopg.AsyncConnection.connect(books.conninfo) as connection:
        await connection.execute("alter table mt_events drop column bdata")
        await connection.execute("alter table mt_events add column bdata bytea")
    async with DocumentStore(books.conninfo, books.store.options) as again:
        again.events.register(Opened, Posted)
        later = Books(again, books.conninfo)
        for back in False, True, False:
            await later.archive(stream, back=back)
            assert await later.is_archived(stream) == (not back, [not back] * 2)
        await later.archive(stream, back=True)
        async with again.query_session(tenant=books.tenant) as session:
            events = await session.events.fetch_stream(stream)
    assert [event.data for event in events] == opened(1)


class LedgerId(RootModel[str], frozen=True):
    pass


class AuditorId(RootModel[str], frozen=True):
    pass


@pytest.mark.baseline(
    f"{REGRESSIONS}.archiving_moves_every_registered_tag_table",
    f"{REGRESSIONS}.archiving_a_tagged_stream_under_conjoined_tenancy_leaves_other_tenants_alone",
    f"{REGRESSIONS}.an_untagged_stream_beside_a_registered_tag_type_still_archives",
)
async def test_archiving_a_tagged_stream(books: Books) -> None:
    books.store.events.register_tag(LedgerId, "ledger")
    books.store.events.register_tag(AuditorId, "auditor")
    stream, kept, untagged = books.new_id(), books.new_id(), books.new_id()
    tenants = ["one", "two"] if books.tenant else ["*DEFAULT*"]
    for tenant in tenants:
        async with books.store.lightweight_session(tenant=tenant if books.tenant else None) as session:
            for each, number in (stream, "L-1"), (kept, "L-2"):
                event = NewEvent(opened(number=number)[0], tags=(LedgerId(number), AuditorId("me")))
                session.events.append(each, event)
            session.events.append(untagged, Posted(amount=1))
            await session.save_changes()

    async def tags() -> set[tuple[str, str, str]]:
        """The tags of events that are archived: table, value and tenant."""
        found = set()
        async with await psycopg.AsyncConnection.connect(books.conninfo) as connection:
            for table in "ledger", "auditor":
                rows = await connection.execute(
                    f"select t.value, e.tenant_id from mt_event_tag_{table} t join mt_events e on e.seq_id = t.seq_id"  # noqa: S608
                    f"{same_tenant} where e.is_archived{and_the_tag}"
                )
                found |= {(table, value, tenant) for value, tenant in await rows.fetchall()}
        return found

    # With partitions, a tag moves along with its event.
    and_the_tag = " and t.is_archived" if books.store.options.partition_archived_streams else ""
    same_tenant = " and t.tenant_id = e.tenant_id" if books.tenant else ""
    assert await tags() == set()
    await books.archive(untagged)
    assert await books.is_archived(untagged) == (True, [True])
    assert await tags() == set()
    await books.archive(stream)
    assert await tags() == {("ledger", "L-1", tenants[0]), ("auditor", "me", tenants[0])}
    await books.archive(stream, back=True)
    assert await tags() == set()
