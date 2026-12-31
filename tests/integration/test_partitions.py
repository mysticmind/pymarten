"""Archived streams in partitions of their own."""

import asyncio
import itertools
from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    Archived,
    ArchivedStreamError,
    AutoCreate,
    DocumentStore,
    DuplicateNaturalKeyError,
    Event,
    NaturalKey,
    NewEvent,
    SchemaMigrationError,
    SchemaMismatchError,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
    fields,
    natural_key_source,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases


class Team(RootModel[str], frozen=True):
    pass


class Name(RootModel[str], frozen=True):
    pass


class Opened(BaseModel):
    name: Name


class Worked(BaseModel):
    hours: int


class _Project(BaseModel):
    name: Annotated[Name | None, NaturalKey()] = None
    hours: int = 0

    @natural_key_source
    @applies
    def on_opened(self, event: Opened) -> None:
        self.name = event.name

    @applies
    def on_worked(self, event: Worked) -> None:
        self.hours += event.hours


class Project(_Project):
    id: UUID


class KeyedProject(_Project):
    id: str


class Partitions:
    """One schema, opened with different options."""

    def __init__(self, conninfo: str, options: StoreOptions) -> None:
        self._conninfo = conninfo
        self.options = options
        self.tenant = "one" if options.tenancy is TenancyStyle.CONJOINED else None
        self.model: type[Project | KeyedProject] = (
            Project if options.stream_identity is StreamIdentity.GUID else KeyedProject
        )

    def store(self, **changes: Any) -> DocumentStore:  # noqa: ANN401
        store = DocumentStore(self._conninfo, replace(self.options, **changes))
        store.events.register(Opened, Worked)
        store.events.register_tag(Team)
        store.projections.snapshot(self.model, SnapshotLifecycle.INLINE)
        return store

    def new_id(self) -> StreamId:
        return uuid4() if self.model is Project else uuid4().hex

    def execute(self, query: str) -> list[tuple[Any, ...]]:
        with psycopg.connect(self._conninfo, options=f"-c search_path={self.options.schema}") as connection:
            cursor = connection.execute(query.encode())
            return cursor.fetchall() if cursor.description else []

    def counts(self, stream_id: StreamId) -> tuple[Any, ...]:
        """Live and archived rows: streams, events."""
        [found] = self.execute(
            f"select (select count(*) from mt_streams_default where id = '{stream_id}'),"  # noqa: S608
            f" (select count(*) from mt_streams_archived where id = '{stream_id}'),"
            f" (select count(*) from mt_events_default where stream_id = '{stream_id}'),"
            f" (select count(*) from mt_events_archived where stream_id = '{stream_id}')"
        )
        return found

    async def start(self, store: DocumentStore, name: str, stream_id: StreamId | None = None) -> StreamId:
        stream_id = stream_id or self.new_id()
        async with store.lightweight_session(tenant=self.tenant) as session:
            events = [Opened(name=Name(name)), Worked(hours=2)]
            session.events.start_stream(stream_id, *(NewEvent(event, tags=[Team("red")]) for event in events))
            await session.save_changes()
        return stream_id

    async def move(self, store: DocumentStore, stream_id: StreamId, *, archive: bool) -> None:
        async with store.lightweight_session(tenant=self.tenant) as session:
            change = session.events.archive_stream if archive else session.events.unarchive_stream
            change(stream_id)
            await session.save_changes()

    async def look(self, store: DocumentStore, name: str) -> tuple[int, StreamId | None]:
        """How many events the tag finds, and which stream the name."""
        async with store.query_session(tenant=self.tenant) as session:
            events = await session.events.query_by_tags(TagQuery(Team("red")))
            found = await session.events.fetch_latest(self.model, Name(name))
            return len(events), found.id if found else None


@pytest.fixture(params=itertools.product(StreamIdentity, TenancyStyle, TagStorage), ids=str)
def partitions(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> Partitions:
    identity, tenancy, storage = request.param
    options = StoreOptions(
        stream_identity=identity,
        tenancy=tenancy,
        schema=f"partitions_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        partition_archived_streams=True,
        tag_storage=storage,
    )
    return Partitions(marten_databases.empty(), options)


@pytest.fixture
async def store(partitions: Partitions) -> AsyncIterator[DocumentStore]:
    async with partitions.store() as store:
        yield store


@pytest.mark.compliance(
    "DcbTagLifecycleCompliance.over_archived_partitioning_tag_reads_leave_out_an_archived_streams_events",
    "DcbTagLifecycleCompliance.over_archived_partitioning_un_archiving_a_tagged_stream_brings_it_back_to_the_tag_reads",
)
@pytest.mark.compliance(
    "StreamArchivingCompliance.over_archived_partitioning_an_archived_stream_keeps_its_state_and_comes_back_whole",
)
@pytest.mark.baseline(
    "EventSourcingTests.partitioned_stream_archiving.archiving_twice_preserves_the_stream_and_events",
    "EventSourcingTests.archived_partitioning_dcb_tag_tests.can_create_schema_with_archived_partitioning_and_tags",
    "EventSourcingTests.archived_partitioning_dcb_tag_tests.can_append_events_with_tags_and_archived_partitioning",
    "EventSourcingTests.archived_partitioning_natural_key_tests.fetch_latest_with_archived_partitioning",
    "EventSourcingTests.archived_partitioning_natural_key_tests.schema_creation_idempotent_with_archived_partitioning",
    "EventSourcingTests.unarchiving_streams.unarchiving_restores_the_stream_and_its_events",
    "EventSourcingTests.unarchiving_streams.unarchiving_a_tagged_stream_brings_its_tags_back",
    "EventSourcingTests.unarchiving_streams.an_unarchived_stream_resolves_by_its_natural_key_again",
    "EventSourcingTests.unarchiving_streams.a_stream_can_be_archived_again_after_unarchiving",
    "EventSourcingTests.unarchiving_streams.unarchiving_a_live_stream_is_a_no_op",
    "EventSourcingTests.unarchiving_streams.unarchiving_a_stream_that_does_not_exist_is_a_no_op",
)
async def test_a_stream_moves_with_all_that_belongs_to_it(partitions: Partitions, store: DocumentStore) -> None:
    stream_id = await partitions.start(store, "a")
    assert await partitions.look(store, "a") == (2, stream_id)
    for _ in range(2):
        for _ in range(2):
            await partitions.move(store, stream_id, archive=True)
            assert partitions.counts(stream_id) == (0, 1, 0, 2)
            assert await partitions.look(store, "a") == (0, None)
        async with store.lightweight_session(tenant=partitions.tenant) as session:
            session.events.append(stream_id, Worked(hours=1))
            with pytest.raises((ArchivedStreamError, StreamAlreadyExistsError)):
                await session.save_changes()
        for _ in range(2):
            await partitions.move(store, stream_id, archive=False)
            assert partitions.counts(stream_id) == (1, 0, 2, 0)
            assert await partitions.look(store, "a") == (2, stream_id)
    await partitions.move(store, partitions.new_id(), archive=False)
    async with store.lightweight_session(tenant=partitions.tenant) as session:
        session.events.append(stream_id, Worked(hours=1))
        await session.save_changes()
        state = await session.events.fetch_stream_state(stream_id)
        assert state is not None
        assert (state.version, state.is_archived) == (3, False)
    await store.storage.assert_database_matches_configuration()


@pytest.mark.baseline(
    "EventSourcingTests.strict_stream_identity_enforcement.guid__start_archive_start_throws_when_strict_enforcement_enabled",
    "EventSourcingTests.strict_stream_identity_enforcement.string_key__start_archive_start_throws_when_strict_enforcement_enabled",
    "EventSourcingTests.strict_stream_identity_enforcement.strict_enforcement_still_throws_for_plain_duplicate_starts",
    "EventSourcingTests.strict_stream_identity_enforcement.strict_enforcement_does_not_block_appending_to_an_existing_stream",
    "EventSourcingTests.strict_stream_identity_for_appended_and_older_streams.a_stream_created_by_append_is_recorded",
    "EventSourcingTests.strict_stream_identity_for_appended_and_older_streams.a_string_keyed_stream_created_by_append_is_recorded",
    "EventSourcingTests.strict_stream_identity_for_appended_and_older_streams.a_conjoined_stream_created_by_append_is_recorded_for_its_tenant",
)
@pytest.mark.parametrize("partitioned", [True, False])
async def test_the_id_of_an_archived_stream_stays_taken(partitions: Partitions, *, partitioned: bool) -> None:
    async with partitions.store(partition_archived_streams=partitioned, strict_stream_ids=True) as store:
        appended = partitions.new_id()
        async with store.lightweight_session(tenant=partitions.tenant) as session:
            session.events.append(appended, Worked(hours=1))
            await session.save_changes()
            session.events.append(appended, Worked(hours=1))
            await session.save_changes()
        for stream_id in (await partitions.start(store, "a"), appended):
            with pytest.raises(StreamAlreadyExistsError):
                await partitions.start(store, "b", stream_id)
            await partitions.move(store, stream_id, archive=True)
            with pytest.raises(StreamAlreadyExistsError):
                await partitions.start(store, "b", stream_id)
        assert partitions.execute("select count(*) from mt_streams_identity") == [(2,)]


@pytest.mark.baseline(
    "EventSourcingTests.strict_stream_identity_enforcement.default_behavior_unchanged__flag_off_allows_reuse_under_partitioning",
    "EventSourcingTests.archiving_regressions.sad_path__partitioned__guid__id_of_archived_stream_can_be_reused",
    "EventSourcingTests.archiving_regressions.sad_path__partitioned__string_key__id_of_archived_stream_can_be_reused",
    "EventSourcingTests.partitioned_stream_archiving.a_reused_stream_id_still_reports_an_archive_collision",
    "EventSourcingTests.unarchiving_streams.unarchiving_is_refused_when_the_identity_was_reused_by_a_live_stream",
)
async def test_an_id_can_be_used_again_without_strict_ids(partitions: Partitions) -> None:
    async with partitions.store(strict_stream_ids=False) as store:
        stream_id = await partitions.start(store, "a")
        await partitions.move(store, stream_id, archive=True)
        async with store.lightweight_session(tenant=partitions.tenant) as session:
            session.events.start_stream(stream_id, Worked(hours=5))
            await session.save_changes()
            state = await session.events.fetch_stream_state(stream_id)
            assert state is not None
            assert (state.version, state.is_archived) == (1, False)
            assert [event.data for event in await session.events.fetch_stream(stream_id)] == [Worked(hours=5)]
            session.events.append(stream_id, Worked(hours=6))
            await session.save_changes()
            writing = await session.events.fetch_for_writing(partitions.model, stream_id)
            assert writing.current_version == 2
            writing.append(Worked(hours=1))
            await session.save_changes()
            unchanged = await session.events.fetch_for_writing(partitions.model, stream_id)
            unchanged.always_enforce_consistency = True
            await session.save_changes()
        for archive in (True, False):
            with pytest.raises(StreamAlreadyExistsError):
                await partitions.move(store, stream_id, archive=archive)
        assert partitions.counts(stream_id) == (1, 1, 3, 2)
        assert partitions.execute("select version from mt_streams order by is_archived") == [(3,), (2,)]


@pytest.mark.baseline("EventSourcingTests.partitioned_stream_archiving.concurrent_archives_preserve_one_copy")
async def test_two_can_archive_a_stream_at_once(partitions: Partitions, store: DocumentStore) -> None:
    stream_id = await partitions.start(store, "a")
    await asyncio.gather(*(partitions.move(store, stream_id, archive=True) for _ in range(5)))
    assert partitions.counts(stream_id) == (0, 1, 0, 2)


async def test_other_tenants_keep_their_streams(partitions: Partitions, store: DocumentStore) -> None:
    if partitions.tenant is None:
        pytest.skip("needs tenants")
    stream_id = await partitions.start(store, "a")
    partitions.tenant = "two"
    await partitions.start(store, "a", stream_id)
    for archive in (True, False):
        await partitions.move(store, stream_id, archive=archive)
        partitions.tenant = "one"
        assert await partitions.look(store, "a") == (2, stream_id)
        partitions.tenant = "two"


async def test_a_tag_goes_where_its_event_is(partitions: Partitions, store: DocumentStore) -> None:
    stream_id = await partitions.start(store, "a")
    await partitions.move(store, stream_id, archive=True)
    async with store.lightweight_session(tenant=partitions.tenant) as session:
        e = fields(Event)
        session.events.assign_tag_where(Team("blue"), e.stream_id == stream_id)
        await session.save_changes()
    await partitions.move(store, stream_id, archive=False)
    async with store.query_session(tenant=partitions.tenant) as session:
        assert len(await session.events.query_by_tags(TagQuery(Team("blue")))) == 2


@pytest.mark.baseline(
    "EventSourcingTests.archiving_regressions.archiving_a_tagged_stream_moves_its_tag_rows",
    "EventSourcingTests.archiving_regressions.archiving_a_tagged_stream_in_hstore_mode_still_works",
    "EventSourcingTests.archiving_regressions.tag_queries_exclude_archived_events",
    "EventSourcingTests.tombstoning_streams.tombstoning_reaches_both_archive_partitions",
    "EventSourcingTests.tombstoning_streams.tombstoning_deletes_tag_rows_in_a_partitioned_tag_table",
    "EventSourcingTests.tombstoning_streams.a_tombstoned_identity_is_free_again_under_strict_identity_enforcement",
)
async def test_a_deleted_stream_leaves_nothing(partitions: Partitions, store: DocumentStore) -> None:
    for archive in (True, False):
        stream_id = await partitions.start(store, "a")
        if archive:
            await partitions.move(store, stream_id, archive=True)
        async with store.lightweight_session(tenant=partitions.tenant) as session:
            session.events.tombstone_stream(stream_id)
            await session.save_changes()
        assert partitions.counts(stream_id) == (0, 0, 0, 0)
        for table in ("mt_streams_identity", "mt_natural_key_" + partitions.model.__name__.lower()):
            left = partitions.execute(f"select from {table} t where t::text like '%{stream_id}%'")
            assert left == []
        await partitions.start(store, "b" if archive else "a", stream_id)
    await store.clean.delete_all_event_data()
    assert partitions.counts(stream_id) == (0, 0, 0, 0)


@pytest.mark.baseline(
    "EventSourcingTests.partitioned_stream_archiving.async_projection_can_process_a_stream_archived_inline"
)
async def test_an_event_that_archives_its_stream(partitions: Partitions, store: DocumentStore) -> None:
    stream_id = partitions.new_id()
    async with store.lightweight_session(tenant=partitions.tenant) as session:
        session.events.start_stream(stream_id, Opened(name=Name("a")), Archived(reason="done"))
        await session.save_changes()
        assert partitions.counts(stream_id) == (0, 1, 0, 2)
        project = await session.load(partitions.model, stream_id)
        assert project is not None
        assert project.name == Name("a")


async def test_a_failed_append_leaves_a_tombstone(partitions: Partitions) -> None:
    async with partitions.store() as store:
        await partitions.start(store, "a")
        for _ in range(2):
            with pytest.raises(DuplicateNaturalKeyError):
                await partitions.start(store, "a")
    assert partitions.execute("select count(*) from mt_events where type = 'tombstone'") == [(4,)]


@pytest.mark.baseline(
    "EventSourcingTests.event_schema_regressions.try_it_out",
    "EventSourcingTests.event_schema_regressions.an_existing_event_store_keeps_its_events_and_keeps_appending_after_the_migration",
    "EventSourcingTests.strict_stream_identity_for_appended_and_older_streams.streams_that_predate_the_flag_are_recorded_when_the_identity_table_is_created",
)
async def test_an_existing_store_can_change(partitions: Partitions) -> None:
    async with partitions.store(partition_archived_streams=False) as store:
        archived, live = [await partitions.start(store, name) for name in "ab"]
        await partitions.move(store, archived, archive=True)
    keys = f"mt_natural_key_{partitions.model.__name__.lower()}"
    queries = [
        "select to_jsonb(t) from mt_streams t order by 1",
        "select to_jsonb(t) from mt_events t order by 1",
        f"select to_jsonb(t) - 'is_archived' from {keys} t order by 1",  # noqa: S608
    ]
    kept = [partitions.execute(query) for query in queries]
    for _ in range(2):
        async with partitions.store() as store:
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()
            assert [partitions.execute(query) for query in queries] == kept
            flags = partitions.execute(f"select is_archived from {keys} order by 1")  # noqa: S608
            assert flags == [(False,), (True,)]
            assert await partitions.look(store, "b") == (2, live)
            assert await partitions.look(store, "a") == (2, None)
            leftovers = partitions.execute("select relname from pg_class where relname like 'mt_before%'")
            assert leftovers == []
            assert partitions.counts(archived) == (0, 1, 0, 2)
            assert partitions.execute("select count(*) from mt_streams_identity") == [(2,)]
    async with partitions.store() as store:
        async with store.lightweight_session(tenant=partitions.tenant) as session:
            session.events.append(live, Worked(hours=3))
            await session.save_changes()
        with pytest.raises(StreamAlreadyExistsError):
            await partitions.start(store, "c", archived)


async def test_a_store_that_does_not_know_of_the_partitions(partitions: Partitions, store: DocumentStore) -> None:
    stream_id = await partitions.start(store, "a")
    async with partitions.store(auto_create=AutoCreate.CREATE_ONLY, partition_archived_streams=False) as other:
        await partitions.move(other, stream_id, archive=True)
        assert partitions.counts(stream_id) == (0, 1, 0, 2)
        with pytest.raises(StreamAlreadyExistsError):
            await partitions.start(other, "b", stream_id)
        live = await partitions.start(other, "a")
        assert await partitions.look(other, "a") == (2, live)
    other = partitions.store(partition_archived_streams=False)
    with pytest.raises(SchemaMismatchError, match="use `partition_archived_streams`"):
        await other.storage.apply_all_configured_changes_to_database()


async def test_only_an_update_adds_partitions(partitions: Partitions) -> None:
    async with partitions.store(partition_archived_streams=False) as store:
        await partitions.start(store, "a")
    store = partitions.store(auto_create=AutoCreate.CREATE_ONLY)
    with pytest.raises(SchemaMigrationError):
        await store.storage.apply_all_configured_changes_to_database()
