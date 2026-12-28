"""More of what the event store answers, about saves, tenants, tags and what was rewritten."""

from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DocumentStore,
    Event,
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
)
from pymarten.errors import ConcurrencyError, DocumentAlreadyExistsError, StreamId
from pymarten.events.progress import EventSpan
from tests.database import MartenDatabases
from tests.loose import fields

EVENTS = "EventSourcingTests"
COMMIT = f"{EVENTS}.project_latest_for_commit_tests"
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))


class LoanId(RootModel[UUID], frozen=True):
    pass


class Scanned(BaseModel):
    place: str = "Leeds"


class Sent(BaseModel):
    number: int = 0


class Delivered(BaseModel):
    parcel: int


class Receipt(BaseModel):
    id: int


class Shipment(BaseModel):
    id: UUID
    places: list[str] = []

    @applies
    def scanned(self, event: Scanned) -> None:
        self.places.append(event.place)


class Noted(BaseModel):
    places: list[str] = []

    @applies
    def scanned(self, event: Scanned) -> None:
        self.places.append(event.place)


type OpenStore = Callable[..., Any]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"again_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            *, register: Callable[[DocumentStore], None] | None = None, **settings: object
        ) -> DocumentStore:
            store = DocumentStore(conninfo, options(**settings))
            if register is not None:
                register(store)
            return await stack.enter_async_context(store)

        yield create


async def append(
    store: DocumentStore, stream_id: StreamId, *events: BaseModel | NewEvent[Any], tenant: str | None = None
) -> list[Event[Any]]:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()
        return list(await session.events.fetch_stream(stream_id))


async def value(conninfo: str, query: str) -> Any:  # noqa: ANN401
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        row = await (await connection.execute(query.encode())).fetchone()
        assert row is not None
        return row[0]


# Saving after a conflict


@pytest.mark.baseline(
    f"{COMMIT}.retrying_on_the_same_session_after_a_failed_commit",
)
async def test_a_session_after_a_conflict(open_store: OpenStore) -> None:
    """What was decided on an older state stays refused, however often it is saved, and nothing of it is stored."""
    store: DocumentStore = await open_store()
    shipment = uuid4()
    await append(store, shipment, Scanned())
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Shipment, shipment)
        stream.append(Scanned(place="York"))
        projected = await session.events.project_latest_for_commit(Shipment, shipment)
        assert projected == Shipment(id=shipment, places=["Leeds", "York"])
        await append(store, shipment, Scanned(place="Hull"))
        for _ in range(2):
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
            await session.events.fetch_for_writing(Shipment, shipment)
        with pytest.raises(ConcurrencyError):
            await session.events.project_latest_for_commit(Shipment, shipment)
    async with store.query_session() as session:
        assert await session.events.aggregate_stream(Shipment, shipment) == Shipment(
            id=shipment, places=["Leeds", "Hull"]
        )


async def test_deciding_again_on_the_newer_state(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    shipment = uuid4()
    await append(store, shipment, Scanned())
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Shipment, shipment)
        stream.append(Scanned(place="York"))
        await append(store, shipment, Scanned(place="Hull"))
        session.eject_all_pending_changes()
        stream = await session.events.fetch_for_writing(Shipment, shipment)
        stream.append(Scanned(place="York"))
        projected = await session.events.project_latest_for_commit(Shipment, shipment)
        await session.save_changes()
        assert projected == await session.events.aggregate_stream(Shipment, shipment)
        assert projected == Shipment(id=shipment, places=["Leeds", "Hull", "York"])


@pytest.mark.baseline(
    f"{EVENTS}.project_latest_tests.async_projection_snapshot_matches_the_stored_events_after_the_daemon_catches_up"
)
@pytest.mark.parametrize("has_snapshot", [False, True])
async def test_projecting_before_the_daemon(open_store: OpenStore, *, has_snapshot: bool) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Shipment, SnapshotLifecycle.ASYNC)
    )
    shipment, daemon = uuid4(), store.projection_daemon(QUICK)
    if has_snapshot:
        await append(store, shipment, Scanned())
        await daemon.catch_up()
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Shipment, shipment)
        stream.append(Scanned(place="York"))
        projected = await session.events.project_latest(Shipment, shipment)
        await session.save_changes()
    await daemon.catch_up()
    async with store.query_session() as session:
        assert projected == await session.load(Shipment, shipment)
        assert projected == await session.events.aggregate_stream(Shipment, shipment)


# Round trips


@pytest.mark.baseline(
    f"{EVENTS}.fetching_inline_aggregates_for_writing.fetch_for_writing_cache",
)
async def test_fetching_many_and_again(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Shipment, SnapshotLifecycle.INLINE)
    )
    ids = [uuid4() for _ in range(10)]
    for shipment in ids:
        await append(store, shipment, Scanned())
    async with store.identity_session() as session:
        streams = await session.events.fetch_many_for_writing(Shipment, ids)
        assert [stream.id for stream in streams] == ids
        streams[0].append(Scanned(place="York"))
        await session.save_changes()
        again = await session.events.fetch_for_writing(Shipment, ids[0])
        assert again.aggregate == Shipment(id=ids[0], places=["Leeds", "York"])


# Tenants


@pytest.mark.baseline(
    f"{EVENTS}.delete_single_event_stream.delete_stream_by_guid_id_conjoined_tenancy_with_no_tenant_id",
    f"{EVENTS}.end_to_end_event_capture_and_fetching_the_stream.assert_on_max_event_id_on_event_stream_append",
    f"{EVENTS}.end_to_end_event_capture_and_fetching_the_stream_with_string_identifiers"
    ".assert_on_max_event_id_on_event_stream_append",
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_deleting_the_streams_of_all_tenants(open_store: OpenStore, identity: StreamIdentity) -> None:
    store: DocumentStore = await open_store(tenancy=TenancyStyle.CONJOINED, stream_identity=identity)
    first, second = (uuid4(), uuid4()) if identity is StreamIdentity.GUID else ("first", "second")
    for tenant in ("one", "two"):
        for stream_id in (first, second):
            await append(store, stream_id, Scanned(), tenant=tenant)
            async with store.lightweight_session(tenant=tenant) as session:
                stream = await session.events.fetch_for_writing(Noted, stream_id, expected_version=1)
                stream.append(Scanned(), Scanned())
                await session.save_changes()
                assert (await session.events.fetch_stream(stream_id))[-1].version == 3
    await store.clean.delete_single_event_stream(first)
    for tenant in ("one", "two"):
        async with store.query_session(tenant=tenant) as session:
            found = await session.events.query_all_raw_events().to_list()
            assert [event.stream_id for event in found] == [second] * 3


@pytest.mark.baseline(
    f"{EVENTS}.tombstoning_streams.tombstoning_under_tenant_partitioned_events_deletes_only_the_sessions_tenant"
)
async def test_tombstoning_one_tenants_stream(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=True)
    await store.storage.add_tenants(["acme", "globex"])
    stream_id = uuid4()
    for tenant in ("acme", "globex"):
        await append(store, stream_id, Scanned(), Scanned(), tenant=tenant)
    async with store.lightweight_session(tenant="acme") as session:
        session.events.tombstone_stream(stream_id)
        await session.save_changes()
        assert await session.events.fetch_stream(stream_id) == []
        assert await session.events.fetch_stream_state(stream_id) is None
    async with store.query_session(tenant="globex") as session:
        assert len(await session.events.fetch_stream(stream_id)) == 2


@pytest.mark.baseline(
    f"{EVENTS}.reading_the_event_store_with_the_default_tenant_disabled.a_null_tenant_keeps_the_store_global_behaviour",
)
async def test_a_store_without_tenants(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    stream_id = uuid4()
    await append(store, stream_id, Scanned())
    async with store.query_session() as session:
        state = await session.events.fetch_stream_state(stream_id)
        assert state is not None
        assert state.version == 1


# Counting


@pytest.mark.baseline(
    f"{EVENTS}.event_range_counts_with_archived_stream_partitioning.archived_partition_never_counts",
    f"{EVENTS}.querying_with_non_stale_data.try_to_fetch_statistics_for_async_shards_smoke_tests",
)
async def test_counting_without_what_is_archived(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Shipment, SnapshotLifecycle.ASYNC),
        partition_archived_streams=True,
    )
    live, archived = uuid4(), uuid4()
    last = (await append(store, live, Scanned(), Scanned()))[-1].sequence
    head = (await append(store, archived, Scanned(), Scanned(), Scanned()))[-1].sequence
    assert await store.count_events(EventSpan(0, head)) == [5]
    async with store.lightweight_session() as session:
        session.events.archive_stream(archived)
        await session.save_changes()
    assert await store.count_events(EventSpan(0, head), EventSpan(last, head), EventSpan(0, last)) == [2, 0, 2]
    assert await store.progress_of(Shipment) is None
    await store.projection_daemon(QUICK).catch_up()
    progress = {row.projection: row.sequence for row in await store.projection_progress()}
    assert progress.keys() == {"Shipment", "HighWaterMark"}
    assert min(progress.values()) >= head


# Tags


@pytest.mark.parametrize("storage", TagStorage)
async def test_the_tag_decides(open_store: OpenStore, storage: TagStorage) -> None:
    class Loan(BaseModel):
        id: UUID
        sent: int = 0

    class Loans(MultiStreamProjection[Loan]):
        def __init__(self) -> None:
            super().__init__()
            self.identity_from_tag(LoanId)

        @applies
        def scanned(self, _: Scanned, loan: Loan) -> None:
            loan.sent += 1

    def register(store: DocumentStore) -> None:
        store.events.register_tag(LoanId, "loan")
        store.projections.add(Loans(), ProjectionLifecycle.ASYNC)

    store: DocumentStore = await open_store(register=register, tag_storage=storage)
    stream_id, loan = uuid4(), uuid4()
    await append(store, stream_id, NewEvent(Scanned(), tags=[LoanId(loan)]))
    await store.projection_daemon(QUICK).catch_up()
    async with store.query_session() as session:
        assert await session.query(Loan).to_list() == [Loan(id=loan, sent=1)]


@pytest.mark.baseline(
    f"{EVENTS}.dcb_conflict_scope_by_event_type.a_node_checking_event_types_sees_appends_from_a_node_recording_them",
)
@pytest.mark.parametrize("storage", TagStorage)
async def test_decisions_on_types_between_stores(conninfo: str, storage: TagStorage) -> None:
    """Conflicts are found by looking at the events, so all processes agree, and nothing is left of deleted ones."""
    settings, loan, doomed = options(tag_storage=storage), LoanId(uuid4()), uuid4()
    async with DocumentStore(conninfo, settings) as one, DocumentStore(conninfo, settings) as other:
        for store in (one, other):
            store.events.register_tag(LoanId, "loan")
        query = TagQuery(loan, types=[Scanned])
        await append(one, doomed, NewEvent(Scanned(), tags=[loan]))
        for event, conflicts in ((Sent(), False), (Scanned(), True)):
            async with one.lightweight_session() as session:
                boundary = await session.events.fetch_for_writing_by_tags(Noted, query)
                await append(other, uuid4(), NewEvent(event, tags=[loan]))
                boundary.append(NewEvent(Scanned(place="York"), tags=[loan]))
                if conflicts:
                    with pytest.raises(TagConcurrencyError):
                        await session.save_changes()
                else:
                    await session.save_changes()
        async with one.lightweight_session() as session:
            session.events.tombstone_stream(doomed)
            await session.save_changes()
            boundary = await session.events.fetch_for_writing_by_tags(Noted, query)
            assert boundary.aggregate == Noted(places=["York", "Leeds"])
            boundary.append(NewEvent(Scanned(place="Hull"), tags=[loan]))
            await session.save_changes()


def test_a_tag_is_registered_once() -> None:
    """.NET keeps the first name of the table without a word. That hides a mistake, so this refuses another one."""
    store = DocumentStore("", StoreOptions())
    store.events.register_tag(LoanId, "loan")
    with pytest.raises(ConfigurationError, match="LoanId"):
        store.events.register_tag(LoanId, "other")
    assert store.events.tags.size == 1


# Rewriting


@pytest.mark.baseline(
    f"{EVENTS}.rewriting_archived_compacted_and_tombstone_rows"
    ".every_row_of_the_store_reads_back_as_it_was_and_archived_history_is_rewritten_too"
)
@pytest.mark.parametrize("partitioned", [False, True])
async def test_rewriting_everything(open_store: OpenStore, *, partitioned: bool) -> None:
    settings = {"schema": f"again_{uuid4().hex}", "partition_archived_streams": partitioned}
    old: DocumentStore = await open_store(**settings)
    archived, compacted, taken = uuid4(), uuid4(), Receipt(id=1)
    await append(old, archived, Sent(number=7))
    await append(old, compacted, Scanned(), Scanned(), Scanned())
    async with old.lightweight_session() as session:
        session.events.archive_stream(archived)
        await session.events.compact_stream(Shipment, compacted)
        session.insert(taken)
        await session.save_changes()
    async with old.lightweight_session() as session:
        session.events.start_stream(uuid4(), Scanned())
        session.insert(taken)
        with pytest.raises(DocumentAlreadyExistsError):
            await session.save_changes()

    def register(store: DocumentStore) -> None:
        store.events.upcast(Sent, Delivered, lambda sent: Delivered(parcel=sent.number))
        store.projections.live_stream_aggregation(Shipment)

    store: DocumentStore = await open_store(register=register, **settings)
    result = await store.rewrite_stored_events(BaseModel, batch_size=2)
    # Only the archived event. The others are the compacted stream, and maybe what the failed save has left.
    assert (result.rewritten, result.skipped, result.unknown_types) == (1, 0, 0)
    assert (await store.rewrite_stored_events(BaseModel)).rewritten == 0
    e = fields(Event)
    async with store.query_session() as query:
        [event] = await query.events.query_all_raw_events().include_archived().where(e.stream_id == archived).to_list()
        assert (event.data, event.is_archived) == (Delivered(parcel=7), True)
        state = await query.events.aggregate_stream(Shipment, compacted)
        assert state == Shipment(id=compacted, places=["Leeds"] * 3)


# Queries


async def test_ordering_streams_by_type(open_store: OpenStore) -> None:
    """.NET refuses this. Here it is the name that is stored."""
    store: DocumentStore = await open_store()
    async with store.lightweight_session() as session:
        for model in (Shipment, Noted):
            session.events.start_stream(uuid4(), Scanned(), aggregate=model)
        await session.save_changes()
        s = fields(StreamState)
        found = await session.events.query_stream_states().order_by(s.aggregate_type).to_list()
        assert [state.aggregate_type for state in found] == ["noted", "shipment"]
