"""Ports ``StreamArchivingCompliance`` and ``StreamTombstoningCompliance``.

The parts that query events by tags are not written yet. Those about listeners are in `test_listeners`.
"""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    Archived,
    ArchivedStreamError,
    AutoCreate,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    EventRange,
    ProjectionDeleted,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    StreamState,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    applies,
    fields,
    projects,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

INLINE, ASYNC = SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC


def archiving(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"StreamArchivingCompliance.{name}" for name in names))


def tombstoning(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"StreamTombstoningCompliance.{name}" for name in names))


class LedgerOpened(BaseModel):
    name: str


class LedgerEntryPosted(BaseModel):
    amount: int


class LedgerClosed(BaseModel):
    pass


class _Ledger(BaseModel):
    name: str = ""
    balance: int = 0

    @applies
    def on_opened(self, event: LedgerOpened) -> None:
        self.name = event.name

    @applies
    def on_posted(self, event: LedgerEntryPosted) -> None:
        self.balance += event.amount

    def should_delete(self, _: LedgerClosed) -> bool:
        return True


class Ledger(_Ledger):
    id: UUID


class LedgerByKey(_Ledger):
    id: str


class LedgerCopy(_Ledger):
    id: UUID


type NewStore = Callable[..., Any]


@pytest.fixture
async def new_store(marten_databases: MartenDatabases) -> AsyncIterator[NewStore]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            *snapshots: tuple[type[BaseModel], SnapshotLifecycle],
            **settings: Any,  # noqa: ANN401
        ) -> tuple[DocumentStore, str]:
            options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, **settings)
            conninfo = marten_databases.new(options)
            store = await stack.enter_async_context(DocumentStore(conninfo, options))
            for model, lifecycle in snapshots:
                store.projections.snapshot(model, lifecycle)
            return store, conninfo

        yield create


OPENED = (LedgerOpened(name="Petty Cash"), LedgerEntryPosted(amount=25), LedgerEntryPosted(amount=75))


async def append(store: DocumentStore, stream: StreamId, *events: BaseModel, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *events)
        await session.save_changes()


async def a_ledger(store: DocumentStore, *, string: bool = False, tenant: str | None = None) -> Any:  # noqa: ANN401
    stream = f"ledger/{uuid4().hex}" if string else uuid4()
    await append(store, stream, *OPENED, tenant=tenant)
    return stream


async def change(store: DocumentStore, action: str, *streams: StreamId, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        for stream in streams:
            getattr(session.events, action)(stream)
        await session.save_changes()


async def state_of(store: DocumentStore, stream: StreamId, tenant: str | None = None) -> StreamState | None:
    async with store.query_session(tenant=tenant) as session:
        return await session.events.fetch_stream_state(stream)


async def summary(store: DocumentStore, stream: StreamId, tenant: str | None = None) -> tuple[int, bool, int] | None:
    """The version, whether it is archived, and how many events a read returns."""
    state = await state_of(store, stream, tenant)
    async with store.query_session(tenant=tenant) as session:
        events = await session.events.fetch_stream(stream)
    assert not any(event.is_archived for event in events)
    if state is None:
        assert not events
        return None
    return state.version, state.is_archived, len(events)


async def load[T: BaseModel](store: DocumentStore, model: type[T], stream: StreamId) -> T | None:
    async with store.query_session() as session:
        return await session.load(model, stream)


@archiving(
    "archiving_marks_the_stream_archived_in_its_state",
    "archiving_is_idempotent",
    "archiving_one_stream_leaves_its_neighbours_alone",
    "a_stream_read_leaves_out_the_events_of_an_archived_stream",
    "live_aggregation_folds_an_archived_stream_to_nothing",
    "an_archived_stream_can_still_be_aggregated_to_its_last_known_state",
    "appending_to_an_archived_stream_is_rejected",
)
async def test_archiving(store: DocumentStore) -> None:
    archived, untouched = await a_ledger(store), await a_ledger(store)
    for _ in range(2):
        await change(store, "archive_stream", archived)
        assert await summary(store, archived) == (3, True, 0)
    assert await summary(store, untouched) == (3, False, 3)
    async with store.query_session() as session:
        assert await session.events.aggregate_stream(Ledger, archived) is None
    with pytest.raises(ArchivedStreamError):
        await append(store, archived, LedgerEntryPosted(amount=10))
    assert await summary(store, archived) == (3, True, 0)
    async with store.lightweight_session() as session:
        session.events.start_stream(archived, LedgerOpened(name="Again"))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()


@archiving("events_of_an_archived_stream_report_themselves_as_archived")
async def test_archived_events_say_so(store: DocumentStore) -> None:
    stream = await a_ledger(store)
    async with store.query_session() as session:
        [event, *_] = await session.events.fetch_stream(stream)
    await change(store, "archive_stream", stream)
    async with store.query_session() as session:
        loaded = await session.events.load(event.id)
    assert loaded is not None
    assert loaded.is_archived


@archiving(
    "a_raw_event_query_leaves_out_the_events_of_an_archived_stream",
    "an_event_query_leaves_the_events_of_an_archived_stream_out_of_the_page_and_the_count",
    "an_event_data_query_leaves_out_the_events_of_an_archived_stream",
    "a_predicate_naming_is_archived_reads_only_the_archived_events",
    "a_predicate_naming_not_archived_reads_only_the_live_events",
    "unarchiving_restores_the_events_to_a_raw_event_query",
)
@pytest.mark.baseline(
    "EventSourcingTests.archiving_events.query_by_events_filters_out_archived_events_by_default",
    "EventSourcingTests.archiving_events.query_by_events_and_explicitly_search_for_archived_events",
    "EventSourcingTests.archiving_events.query_by_events_and_explicitly_search_for_maybe_archived_events",
    "EventSourcingTests.archiving_events.query_by_a_specific_event_filters_out_archived_events_by_default",
)
async def test_event_queries(new_store: NewStore) -> None:
    store, _ = await new_store()
    e = fields(Event)
    archived, untouched = await a_ledger(store), await a_ledger(store)
    await change(store, "archive_stream", archived)
    async with store.query_session() as session:
        query = session.events.query_all_raw_events()
        assert {event.stream_id for event in await query.to_list()} == {untouched}
        page = await query.where(e.stream_id == archived).to_page(1, size=10)
        assert (page.items, page.total) == ([], 0)
        found = await query.only_archived().to_list()
        assert [(event.stream_id, event.is_archived) for event in found] == [(archived, True)] * 3
        assert await query.include_archived().count() == 6
        assert await query.include_archived().where(~e.is_archived).count() == 3
        opened = session.events.query_raw_event_data_only(LedgerOpened)
        assert (await opened.count(), await opened.include_archived().count()) == (1, 2)

        await change(store, "unarchive_stream", archived)
        assert await query.count() == 6
        assert not await query.only_archived().exists()


@archiving(
    "archiving_a_stream_that_does_not_exist_is_not_an_error",
    "unarchiving_a_stream_that_does_not_exist_is_not_an_error",
)
@tombstoning("tombstoning_a_stream_that_does_not_exist_is_not_an_error")
@pytest.mark.parametrize("action", ["archive_stream", "unarchive_stream", "tombstone_stream"])
async def test_streams_that_do_not_exist(store: DocumentStore, action: str) -> None:
    unknown = uuid4()
    await change(store, action, unknown)
    assert await state_of(store, unknown) is None


@archiving(
    "unarchiving_clears_is_archived_on_the_stream_state",
    "unarchiving_restores_the_events_to_an_ordinary_stream_read",
    "unarchiving_makes_the_stream_appendable_again",
    "unarchiving_a_stream_that_was_never_archived_is_not_an_error",
    "unarchiving_one_stream_leaves_its_neighbours_archived",
    "unarchiving_restores_live_aggregation",
    "an_unarchived_stream_can_be_archived_again",
)
async def test_unarchiving(store: DocumentStore) -> None:
    stream, neighbour = await a_ledger(store), await a_ledger(store)
    await change(store, "unarchive_stream", stream)
    assert await summary(store, stream) == (3, False, 3)
    await change(store, "archive_stream", stream, neighbour)
    await change(store, "unarchive_stream", stream)
    assert await summary(store, stream) == (3, False, 3)
    assert await summary(store, neighbour) == (3, True, 0)
    async with store.query_session() as session:
        assert await session.events.aggregate_stream(Ledger, stream) == Ledger(
            id=stream, name="Petty Cash", balance=100
        )
    await append(store, stream, LedgerEntryPosted(amount=10))
    assert await summary(store, stream) == (4, False, 4)
    await change(store, "archive_stream", stream)
    with pytest.raises(ArchivedStreamError):
        await append(store, stream, LedgerEntryPosted(amount=10))
    assert await summary(store, stream) == (4, True, 0)


@archiving(
    "an_unarchived_stream_can_be_fetched_for_writing_and_appended_to",
    "an_unarchived_stream_accepts_an_append_at_its_expected_version",
)
async def test_fetching_an_unarchived_stream_for_writing(new_store: NewStore) -> None:
    store, _ = await new_store((Ledger, INLINE))
    stream = await a_ledger(store)
    await change(store, "archive_stream", stream)
    await change(store, "unarchive_stream", stream)
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Ledger, stream, expected_version=3)
        assert fetched.aggregate is not None
        assert fetched.aggregate.balance == 100
        fetched.append(LedgerEntryPosted(amount=10))
        await session.save_changes()
    assert await summary(store, stream) == (4, False, 4)
    ledger = await load(store, Ledger, stream)
    assert ledger is not None
    assert ledger.balance == 110


@archiving("unarchiving_a_string_keyed_stream")
@tombstoning("tombstoning_a_string_keyed_stream")
@pytest.mark.compliance("StringStreamIdentityCompliance.archive_a_string_keyed_stream")
async def test_string_keyed_streams(string_store: DocumentStore) -> None:
    store = string_store
    restored, archived, doomed = [await a_ledger(store, string=True) for _ in range(3)]
    await change(store, "archive_stream", restored, archived)
    await change(store, "unarchive_stream", restored)
    await change(store, "tombstone_stream", doomed)
    await append(store, restored, LedgerEntryPosted(amount=10))
    assert await summary(store, restored) == (4, False, 4)
    assert await summary(store, archived) == (3, True, 0)
    assert await summary(store, doomed) is None


@archiving("unarchiving_under_conjoined_tenancy_reopens_only_the_sessions_tenant")
@tombstoning("tombstoning_under_conjoined_tenancy_deletes_only_the_sessions_tenant")
async def test_tenants(conjoined_store: DocumentStore) -> None:
    store, stream = conjoined_store, uuid4()
    for tenant in ("a", "b"):
        await append(store, stream, *OPENED, tenant=tenant)
    await change(store, "archive_stream", stream, tenant="a")
    assert await summary(store, stream, "a") == (3, True, 0)
    assert await summary(store, stream, "b") == (3, False, 3)
    await change(store, "archive_stream", stream, tenant="b")
    await change(store, "unarchive_stream", stream, tenant="a")
    assert await summary(store, stream, "a") == (3, False, 3)
    assert await summary(store, stream, "b") == (3, True, 0)
    await change(store, "tombstone_stream", stream, tenant="a")
    assert await summary(store, stream, "a") is None
    assert await summary(store, stream, "b") == (3, True, 0)


# The Archived event


@archiving(
    "capturing_an_archived_event_through_an_inline_snapshot_archives_the_stream",
    "capturing_an_archived_event_through_an_async_snapshot_archives_the_stream",
    "a_snapshotted_stream_without_an_archived_event_stays_live",
)
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_archived_events(new_store: NewStore, lifecycle: SnapshotLifecycle) -> None:
    store, _ = await new_store((Ledger, lifecycle))
    stream, neighbour = await a_ledger(store), await a_ledger(store)
    await append(store, stream, LedgerEntryPosted(amount=1), Archived(reason="Closed out"))
    if lifecycle is ASYNC:
        assert await summary(store, stream) == (5, False, 5)
        await store.projection_daemon().catch_up()
    assert await summary(store, stream) == (5, True, 0)
    assert await summary(store, neighbour) == (3, False, 3)
    assert await load(store, Ledger, stream) == Ledger(id=stream, name="Petty Cash", balance=101)


@archiving("capturing_an_archived_event_archives_a_string_identified_stream")
async def test_archived_events_in_string_keyed_streams(new_store: NewStore) -> None:
    store, _ = await new_store((LedgerByKey, INLINE), stream_identity=StreamIdentity.STRING)
    stream = await a_ledger(store, string=True)
    await append(store, stream, Archived())
    assert await summary(store, stream) == (4, True, 0)


@archiving(
    "a_should_delete_event_followed_by_the_archived_marker_deletes_and_archives",
    "creating_and_deleting_within_one_batch_stores_nothing",
)
async def test_deletion(new_store: NewStore) -> None:
    store, _ = await new_store((Ledger, INLINE))
    stream, phantom = await a_ledger(store), uuid4()
    assert await load(store, Ledger, stream) is not None
    await append(store, stream, LedgerClosed(), Archived())
    await append(store, phantom, LedgerOpened(name="Phantom"), LedgerClosed())
    assert await load(store, Ledger, stream) is None
    assert await load(store, Ledger, phantom) is None
    assert await summary(store, stream) == (5, True, 0)
    assert await summary(store, phantom) == (2, False, 2)


class Deletion(BaseModel):
    id: UUID


class Deletions(EventProjection):
    @projects
    def on_deleted(self, event: ProjectionDeleted[Ledger]) -> Deletion:
        assert isinstance(event.identity, UUID)
        return Deletion(id=event.identity)


@archiving("creating_and_deleting_within_one_async_batch_hands_no_deletion_downstream")
async def test_deletions_in_a_composite(new_store: NewStore) -> None:
    store, _ = await new_store()
    composite = store.projections.composite("Ledgers")
    composite.snapshot(Ledger)
    composite.add(Deletions(), stage=2)
    phantom, real = uuid4(), await a_ledger(store)
    await append(store, phantom, LedgerOpened(name="Phantom"), LedgerClosed())
    daemon = store.projection_daemon()
    await daemon.catch_up()
    assert await load(store, Ledger, real) is not None
    await append(store, real, LedgerClosed())
    await daemon.catch_up()
    assert await load(store, Deletion, phantom) is None
    assert await load(store, Deletion, real) is not None


async def test_only_a_new_event_archives_and_only_with_a_document(new_store: NewStore) -> None:
    store, _ = await new_store((Ledger, INLINE))
    stream = uuid4()
    await append(store, stream, Archived())
    assert await summary(store, stream) == (1, False, 1)
    # This one creates the document, for which the whole stream is read.
    await append(store, stream, LedgerEntryPosted(amount=1))
    assert await load(store, Ledger, stream) == Ledger(id=stream, balance=1)
    assert await summary(store, stream) == (2, False, 2)


async def test_every_inline_projection_sees_the_stream_first(new_store: NewStore) -> None:
    """The second one was registered later, so it has to read the whole stream."""
    store, conninfo = await new_store((Ledger, INLINE))
    stream = await a_ledger(store)
    async with DocumentStore(conninfo, store.options) as later:
        later.projections.snapshot(Ledger, INLINE)
        later.projections.snapshot(LedgerCopy, INLINE)
        await append(later, stream, LedgerEntryPosted(amount=1), Archived())
        copy = await load(later, LedgerCopy, stream)
        assert copy is not None
        assert copy.balance == 101
        assert await summary(later, stream) == (5, True, 0)


class Watched(BaseModel):
    """Handles every event."""

    id: UUID
    seen: int = 0

    @applies
    def on_event(self, _: Event[BaseModel]) -> None:
        self.seen += 1


async def test_a_snapshot_of_every_event(new_store: NewStore) -> None:
    store, _ = await new_store((Watched, ASYNC))
    stream = await a_ledger(store)
    await append(store, stream, Archived())
    await store.projection_daemon().catch_up()
    assert await load(store, Watched, stream) == Watched(id=stream, seen=4)
    assert await summary(store, stream) == (4, True, 0)


class Janitor(EventProjection):
    @projects
    async def on_closed(self, event: Event[LedgerClosed], session: DocumentSession) -> None:
        session.events.archive_stream(event.stream_id)


@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_projections_can_archive(new_store: NewStore, lifecycle: ProjectionLifecycle) -> None:
    store, _ = await new_store()
    store.projections.add(Janitor(), lifecycle)
    stream = await a_ledger(store)
    await append(store, stream, LedgerClosed())
    if lifecycle is ProjectionLifecycle.ASYNC:
        await store.projection_daemon().catch_up()
    assert await summary(store, stream) == (4, True, 0)


class Closer(Subscription):
    async def process_events(
        self,
        page: EventRange,
        controller: SubscriptionController,  # noqa: ARG002
        session: SubscriptionSession,
    ) -> None:
        for event in page.events:
            if isinstance(event.data, LedgerClosed):
                session.for_tenant(event.tenant_id).events.archive_stream(event.stream_id)


async def test_subscriptions_can_archive(new_store: NewStore) -> None:
    store, _ = await new_store(tenancy=TenancyStyle.CONJOINED)
    store.projections.subscribe(Closer())
    stream = uuid4()
    for tenant in ("*DEFAULT*", "a", "b"):
        await append(store, stream, *OPENED, *([] if tenant == "b" else [LedgerClosed()]), tenant=tenant)
    await store.projection_daemon().catch_up()
    assert await summary(store, stream, "*DEFAULT*") == (4, True, 0)
    assert await summary(store, stream, "a") == (4, True, 0)
    assert await summary(store, stream, "b") == (3, False, 3)


# Deleting for good


@tombstoning(
    "tombstoning_deletes_the_stream_and_its_events",
    "tombstoning_one_stream_leaves_its_neighbours_alone",
    "tombstoning_is_queued_until_save_changes",
    "a_tombstoned_stream_identity_can_start_a_new_stream",
    "the_sequence_numbers_of_a_tombstoned_stream_are_not_reused",
)
async def test_tombstoning(store: DocumentStore) -> None:
    doomed, untouched = await a_ledger(store), await a_ledger(store)
    async with store.lightweight_session() as session:
        highest = (await session.events.fetch_stream(untouched))[-1].sequence
        session.events.tombstone_stream(doomed)
        assert await summary(store, doomed) == (3, False, 3)
        session.eject_all_pending_changes()
        await session.save_changes()
    assert await summary(store, doomed) == (3, False, 3)
    await change(store, "tombstone_stream", doomed)
    assert await summary(store, doomed) is None
    assert await summary(store, untouched) == (3, False, 3)
    async with store.lightweight_session() as session:
        session.events.start_stream(doomed, LedgerOpened(name="Second life"))
        await session.save_changes()
        [event] = await session.events.fetch_stream(doomed)
    assert event.version == 1
    assert event.sequence > highest


async def test_strict_identities_are_released(marten_databases: MartenDatabases) -> None:
    """The table that .NET adds with `EnableStrictStreamIdentityEnforcement`."""
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED)
    conninfo, stream = marten_databases.new(options), uuid4()
    with psycopg.connect(conninfo, autocommit=True) as connection:
        connection.execute("create table mt_streams_identity (tenant_id varchar, id uuid, primary key (tenant_id, id))")
        connection.execute("insert into mt_streams_identity values ('a', %(id)s), ('b', %(id)s)", {"id": stream})
        async with DocumentStore(conninfo, options) as store:
            await change(store, "tombstone_stream", stream, tenant="a")
        assert connection.execute("select tenant_id from mt_streams_identity").fetchall() == [("b",)]


@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_a_new_stream_does_not_continue_the_document_of_a_deleted_one(
    new_store: NewStore, lifecycle: SnapshotLifecycle, tenancy: TenancyStyle
) -> None:
    store, _ = await new_store((Ledger, lifecycle), tenancy=tenancy)
    tenant = "a" if tenancy is TenancyStyle.CONJOINED else None
    daemon = store.projection_daemon()
    stream = await a_ledger(store, tenant=tenant)
    if lifecycle is ASYNC:
        await daemon.catch_up()
    await change(store, "tombstone_stream", stream, tenant=tenant)
    await append(store, stream, LedgerEntryPosted(amount=1), LedgerEntryPosted(amount=2), tenant=tenant)
    if lifecycle is ASYNC:
        await daemon.catch_up()
    await append(store, stream, LedgerEntryPosted(amount=3), tenant=tenant)
    if lifecycle is ASYNC:
        await daemon.catch_up()
    async with store.query_session(tenant=tenant) as session:
        assert await session.load(Ledger, stream) == Ledger(id=stream, balance=6)


async def test_tenants_with_the_same_id_are_told_apart(new_store: NewStore) -> None:
    """Documents that were inline before are ahead of the daemon, which must not build them again."""
    store, conninfo = await new_store((Ledger, INLINE), tenancy=TenancyStyle.CONJOINED)
    stream = uuid4()
    for tenant in ("a", "b"):
        await append(store, stream, *OPENED, tenant=tenant)
    with psycopg.connect(conninfo) as connection:
        connection.execute("update mt_doc_ledger set data = jsonb_set(data, '{Name}', '\"Edited\"')")
    async with DocumentStore(conninfo, store.options) as later:
        later.projections.snapshot(Ledger, ASYNC)
        await later.projection_daemon().catch_up()
        for tenant in ("a", "b"):
            async with later.query_session(tenant=tenant) as session:
                assert await session.load(Ledger, stream) == Ledger(id=stream, name="Edited", balance=100)


# PyMarten's own API


@pytest.mark.parametrize("action", ["archive_stream", "unarchive_stream", "tombstone_stream"])
async def test_an_empty_database(marten_databases: MartenDatabases, action: str) -> None:
    async with DocumentStore(
        marten_databases.empty(), StoreOptions(schema=f"archiving_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)
    ) as store:
        await change(store, action, uuid4())


async def test_what_belongs_to_a_save(store: DocumentStore) -> None:
    stream = await a_ledger(store)
    async with store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="GUID stream ids"):
            session.events.archive_stream("text")
        session.events.archive_stream(stream)
        session.eject_all_pending_changes()
        await session.save_changes()
        assert await summary(store, stream) == (3, False, 3)

        # The last call counts, and nothing is left for the next save.
        session.events.unarchive_stream(stream)
        session.events.archive_stream(stream)
        await session.save_changes()
        assert await summary(store, stream) == (3, True, 0)
        await change(store, "unarchive_stream", stream)
        await session.save_changes()
        assert await summary(store, stream) == (3, False, 3)

        # A save that fails keeps its changes, and changes nothing.
        session.events.archive_stream(stream)
        session.events.append(stream, LedgerEntryPosted(amount=1))
        with pytest.raises(ArchivedStreamError):
            await session.save_changes()
        assert await summary(store, stream) == (3, False, 3)
