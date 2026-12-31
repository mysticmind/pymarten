"""Mistakes that the event store of .NET Marten once made, and that this one should not make either."""

import asyncio
from collections.abc import Callable
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    Archived,
    AutoCreate,
    Concurrency,
    DocumentStore,
    Event,
    NewEvent,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagConcurrencyError,
    TagQuery,
    applies,
    fields,
)
from tests.database import MartenDatabases

STORAGE = "EventSourcingTests.dcb_tag_storage_regressions"
BOUNDARIES = "EventSourcingTests.dcb_boundary_regressions"
APPENDING = "EventSourcingTests.appending_events_regressions"
SHAPES = "EventSourcingTests.closed_shape_event_storage_regressions"
REBUILDS = "EventSourcingTests.daemon_and_rebuild_regressions"
ARCHIVING = "EventSourcingTests.archiving_events"
VERSIONS_START = 10**15


class Course(RootModel[UUID]):
    pass


class Region(RootModel[str]):
    pass


class Happened(BaseModel):
    label: str = "one"


class Ended(BaseModel):
    pass


class Count(BaseModel):
    count: int = 0

    @applies
    def on_happened(self, _: Happened) -> None:
        self.count += 1


class Tally(Count):
    id: UUID


class TallyId(RootModel[UUID]):
    pass


class TallyCode(RootModel[str]):
    pass


class ById(Count):
    id: TallyId


class ByCode(Count):
    id: TallyCode


class Task(BaseModel):
    id: UUID
    name: str
    version: int = 0


class Schema:
    """One schema, for stores that are configured in different ways."""

    def __init__(self, conninfo: str) -> None:
        self._conninfo = conninfo
        self.name = f"regressions_{uuid4().hex}"

    def store(self, **settings: Any) -> DocumentStore:  # noqa: ANN401
        settings = {"schema": self.name, "auto_create": AutoCreate.CREATE_OR_UPDATE, **settings}
        store = DocumentStore(self._conninfo, StoreOptions(**settings))
        store.events.register(Happened, Ended)
        return store

    def with_tags(self, **settings: Any) -> DocumentStore:  # noqa: ANN401
        store = self.store(**settings)
        store.events.register_tag(Course)
        store.events.register_tag(Region)
        return store

    async def run(self, statement: str) -> list[Any]:
        """The values of the first column, if there are any. ``{}`` stands for the schema."""
        async with await psycopg.AsyncConnection.connect(self._conninfo, autocommit=True) as connection:
            cursor = await connection.execute(sql.SQL(statement).format(sql.Identifier(self.name)))
            return [value for (value, *_) in await cursor.fetchall()] if cursor.description else []

    async def sequences(self) -> list[Any]:
        query = "select start_value from pg_sequences where schemaname = '{}' and sequencename like '%tag_version%'"
        return await self.run(query.replace("{}", self.name))


@pytest.fixture
def schema(marten_databases: MartenDatabases) -> Schema:
    return Schema(marten_databases.empty())


async def append(store: DocumentStore, *tags: RootModel[Any], label: str = "one") -> UUID:
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, NewEvent(Happened(label=label), tags=tags))
        await session.save_changes()
    return stream


# Versions of tags


@pytest.mark.baseline(
    f"{STORAGE}.the_sequence_starts_above_a_counted_row",
    f"{STORAGE}.a_store_with_no_tag_types_has_no_sequence",
    f"{STORAGE}.completely_remove_all_takes_the_sequence",
)
async def test_the_sequence_for_versions_of_tags(schema: Schema) -> None:
    async with schema.store() as plain:
        await plain.storage.apply_all_configured_changes_to_database()
        assert await schema.sequences() == []
    async with schema.with_tags() as store:
        await store.storage.apply_all_configured_changes_to_database()
        assert await schema.sequences() == [VERSIONS_START]
        await store.clean.completely_remove_all()
        assert await schema.sequences() == []


async def make_older(schema: Schema, course: Course) -> None:
    """Marten 9 counted versions from 1, and had no sequence."""
    async with schema.with_tags() as store:
        await append(store, course)
    await schema.run("update {}.mt_dcb_tag_version set version = 7")
    await schema.run("drop sequence {}.mt_dcb_tag_version_sequence")


@pytest.mark.baseline(
    f"{STORAGE}.the_first_migration_of_an_upgraded_store_only_adds_the_sequence",
    f"{STORAGE}.a_session_on_an_upgraded_store_creates_the_sequence_for_itself",
    f"{STORAGE}.an_upgraded_row_moves_above_its_old_value_and_a_capture_of_it_still_works",
)
@pytest.mark.parametrize("migrate", [True, False])
async def test_a_store_from_before_the_sequence(schema: Schema, *, migrate: bool) -> None:
    course = Course(uuid4())
    await make_older(schema, course)
    async with schema.with_tags() as store:
        if migrate:
            change = (await store.storage.create_migration()).update_sql.lower()
            assert "create sequence" in change
            assert "table" not in change
            await store.storage.apply_all_configured_changes_to_database()
            assert (await store.storage.create_migration()).update_sql == ""
            assert set(await schema.run("select version from {}.mt_dcb_tag_version")) == {7}
        async with store.lightweight_session() as stale, store.lightweight_session() as session:
            old = await stale.events.fetch_for_writing_by_tags(Count, TagQuery(course))
            boundary = await session.events.fetch_for_writing_by_tags(Count, TagQuery(course))
            boundary.append(NewEvent(Happened(), tags=[course]))
            await session.save_changes()
            assert min(await schema.run("select version from {}.mt_dcb_tag_version")) >= VERSIONS_START
            old.append(NewEvent(Happened(), tags=[course]))
            with pytest.raises(TagConcurrencyError):
                await stale.save_changes()


@pytest.mark.baseline(f"{STORAGE}.auto_create_none_reports_the_missing_sequence")
async def test_a_missing_sequence_is_named(schema: Schema) -> None:
    course = Course(uuid4())
    await make_older(schema, course)
    async with schema.with_tags(auto_create=AutoCreate.NONE) as store:
        with pytest.raises(Exception, match="mt_dcb_tag_version_sequence"):
            await append(store, course)


@pytest.mark.baseline(f"{BOUNDARIES}.an_un_archive_of_a_tag_that_never_had_a_row_still_conflicts")
async def test_unarchiving_a_tag_without_a_version(schema: Schema) -> None:
    course = Course(uuid4())
    async with schema.with_tags() as store, store.lightweight_session() as session:
        stream = await append(store, course)
        async with store.lightweight_session() as other:
            other.events.archive_stream(stream)
            await other.save_changes()
        await schema.run("delete from {}.mt_dcb_tag_version")
        boundary = await session.events.fetch_for_writing_by_tags(Count, TagQuery(course))
        assert boundary.aggregate is None
        async with store.lightweight_session() as other:
            other.events.unarchive_stream(stream)
            await other.save_changes()
        boundary.append(NewEvent(Happened(), tags=[course]))
        with pytest.raises(TagConcurrencyError):
            await session.save_changes()


@pytest.mark.compliance(
    "DcbConjoinedTenancyCompliance.over_archived_partitioning_assign_tag_where_can_tag_an_archived_event",
)
@pytest.mark.baseline(f"{STORAGE}.assign_tag_where_can_tag_an_archived_event")
@pytest.mark.parametrize("partitions", [False, True])
async def test_tagging_archived_events(schema: Schema, *, partitions: bool) -> None:
    region, e = Region("north"), fields(Event)
    async with schema.with_tags(partition_archived_streams=partitions) as store, store.lightweight_session() as session:

        async def found() -> list[str]:
            events = await session.events.query_by_tags(TagQuery(region))
            return [event.data.label for event in events]

        archived = await append(store, label="Alice")
        await append(store, label="Bob")
        session.events.archive_stream(archived)
        await session.save_changes()
        session.events.assign_tag_where(region, e.type_name == "happened")
        await session.save_changes()
        assert await found() == ["Bob"]
        session.events.unarchive_stream(archived)
        await session.save_changes()
        assert await found() == ["Alice", "Bob"]


# Numbers and metadata


@pytest.mark.baseline(
    f"{APPENDING}.events_work_normally_with_bigint_enabled",
    f"{APPENDING}.bigint_enabled_handles_sequences_above_int32_max",
    f"{APPENDING}.bigint_events_is_true_by_default",
    f"{APPENDING}.function_uses_bigint_when_flag_is_true",
)
async def test_large_sequence_numbers(schema: Schema) -> None:
    large = 2**31 + 10
    async with schema.store() as store, store.lightweight_session() as session:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        stream = session.events.start_stream(None, Happened(), Happened())
        await session.save_changes()
        await schema.run(f"select setval('{schema.name}.mt_events_sequence', {large - 1})")
        session.events.append(stream, Happened())
        await session.save_changes()
        events = await session.events.fetch_stream(stream)
        assert [(event.version, event.sequence) for event in events] == [(1, 1), (2, 2), (3, large)]
        # A rebuild ends where numbers are missing, and the daemon goes on once it is sure that they stay missing.
        await store.projection_daemon().rebuild(Tally)
        await store.projection_daemon().catch_up()
        tally = await session.load(Tally, stream)
        assert tally is not None
        assert tally.count == 3


@pytest.mark.baseline(
    f"{SHAPES}.quick_round_trip_guid_identity",
    f"{SHAPES}.quick_round_trip_string_identity",
    f"{SHAPES}.quick_round_trip_with_scalar_metadata",
    f"{SHAPES}.event_skipping_flag_does_not_break_rich_closed_shape_path",
    f"{SHAPES}.all_metadata_binders_together_round_trip",
    f"{SHAPES}.scalar_metadata_binders_round_trip_under_closed_shape_storage",
    f"{SHAPES}.headers_round_trip_under_closed_shape_storage",
    f"{SHAPES}.start_stream_then_append_then_read_back_round_trip_guid_identity",
    f"{SHAPES}.start_stream_then_append_then_read_back_round_trip_string_identity",
)
@pytest.mark.parametrize("identity", StreamIdentity)
@pytest.mark.parametrize("metadata", [True, False])
async def test_events_come_back_as_they_were(schema: Schema, identity: StreamIdentity, *, metadata: bool) -> None:
    stream = "quest" if identity is StreamIdentity.STRING else uuid4()
    async with schema.store(stream_identity=identity, event_metadata=metadata) as store:
        async with store.lightweight_session() as session:
            if metadata:
                session.metadata.correlation_id = "correlation"
                session.metadata.causation_id = "cause"
                session.metadata.last_modified_by = "alice"
                session.metadata.headers = {"key": [1, "a"]}
            session.events.start_stream(stream, Happened(), Ended())
            await session.save_changes()
            session.events.append(stream, Happened(label="two"))
            await session.save_changes()
        async with store.query_session() as query:
            events = await query.events.fetch_stream(stream)
        assert [event.data for event in events] == [Happened(), Ended(), Happened(label="two")]
        assert [(event.version, event.sequence, event.stream_id) for event in events] == [
            (1, 1, stream),
            (2, 2, stream),
            (3, 3, stream),
        ]
        expected = ("correlation", "cause", "alice", {"key": [1, "a"]}) if metadata else (None, None, None, None)
        for event in events:
            assert (event.correlation_id, event.causation_id, event.user_name, event.headers or None) == expected


async def test_a_store_that_records_less_never_loses_metadata_silently(schema: Schema) -> None:
    """The stores replace the function of each other, as in .NET. Then appends fail, until the store is opened again."""
    async with schema.store(event_metadata=True) as recording, schema.store(event_metadata=False) as other:
        await append(recording)
        await append(other)
        with pytest.raises(psycopg.errors.UndefinedFunction):
            await append(recording)
    async with schema.store(event_metadata=True) as recording:
        await append(recording)


# Daemons and saves


@pytest.mark.baseline(
    f"{REBUILDS}.an_async_snapshot_already_past_the_start_catches_up_over_a_compaction",
    f"{REBUILDS}.an_async_snapshot_without_a_version_member_catches_up_over_a_compaction",
)
@pytest.mark.parametrize("caught_up", [True, False])
async def test_a_daemon_that_meets_a_compacted_stream(schema: Schema, *, caught_up: bool) -> None:
    async with schema.store() as store, store.lightweight_session() as session:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        stream = session.events.start_stream(None, Happened(), Happened())
        await session.save_changes()
        if caught_up:
            await store.projection_daemon().catch_up()
        session.events.append(stream, Happened())
        await session.save_changes()
        await session.events.compact_stream(Tally, stream)
        await session.save_changes()
        session.events.append(stream, Happened())
        await session.save_changes()
        await store.projection_daemon().catch_up()
        tally = await session.load(Tally, stream)
        assert tally is not None
        assert tally.count == 4


@pytest.mark.baseline(f"{REBUILDS}.rebuild_with_unregistered_events_does_not_cause_null_ref")
async def test_a_rebuild_among_unknown_events(schema: Schema) -> None:
    class Forgotten(BaseModel):
        pass

    async with schema.store() as store, store.lightweight_session() as session:
        session.events.start_stream(None, Forgotten(), Forgotten())
        await session.save_changes()
        stream = await append(store)
    async with schema.store() as store, store.query_session() as query:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        await store.projection_daemon().rebuild(Tally)
        assert [tally.id for tally in await query.query(Tally).to_list()] == [stream]


@pytest.mark.baseline(
    f"{REBUILDS}.inline_projection_in_same_transaction_as_listen_notify_append",
    f"{REBUILDS}.revisioned_document_updated_in_same_unit_of_work_as_listen_notify_append",
)
async def test_a_save_that_also_notifies(schema: Schema) -> None:
    async with schema.store(notify_daemons=True) as store, store.lightweight_session() as session:
        store.projections.snapshot(Tally, SnapshotLifecycle.INLINE)
        store.documents.register(Task, concurrency=Concurrency.REVISIONS)
        task = Task(id=uuid4(), name="initial")
        session.store(task)
        await session.save_changes()
        task.name = "updated"
        session.update_revision(task, 2)
        stream = session.events.start_stream(None, Happened(), Happened())
        await session.save_changes()
        assert task.version == 2
        assert await session.load(Task, task.id) == Task(id=task.id, name="updated", version=2)
        tally = await session.load(Tally, stream)
        assert tally is not None
        assert tally.count == 2


@pytest.mark.baseline(f"{REBUILDS}.can_use_custom_aggregation_with_non_stale_query_data")
async def test_waiting_for_a_running_daemon(schema: Schema) -> None:
    async with schema.store() as store, store.lightweight_session() as session:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        async with asyncio.timeout(30), store.projection_daemon():
            for count in (1, 2, 2):
                session.events.start_stream(None, *[Happened()] * count)
            await session.save_changes()
            await store.wait_for_non_stale_projection_data(timedelta(seconds=20))
            assert await session.query(Tally).where(fields(Tally).count == 2).count() == 2


# Archiving by event


@pytest.mark.baseline(
    f"{ARCHIVING}.capture_archived_event_with_inline_projection_will_archive_the_stream_guid_wrapped_strong_typed_identifier",
    f"{ARCHIVING}.capture_archived_event_with_inline_projection_will_archive_the_stream_string_wrapped_strong_typed_identifier",
)
@pytest.mark.parametrize(
    ("model", "new_id"),
    [(ById, lambda: TallyId(uuid4())), (ByCode, lambda: TallyCode("a"))],
)
async def test_archiving_streams_with_typed_ids(
    schema: Schema, model: type[BaseModel], new_id: Callable[[], RootModel[Any]]
) -> None:
    identity = StreamIdentity.STRING if model is ByCode else StreamIdentity.GUID
    async with schema.store(stream_identity=identity) as store, store.lightweight_session() as session:
        store.projections.snapshot(model, SnapshotLifecycle.INLINE)
        document_id = new_id()
        session.events.start_stream(document_id.root, Happened(), Happened())
        await session.save_changes()
        session.events.append(document_id.root, Happened(), Archived(reason="Complete"))
        await session.save_changes()
        events = await session.events.query_all_raw_events().include_archived().to_list()
        assert [event.is_archived for event in events] == [True] * 4
        state = await session.events.fetch_stream_state(document_id.root)
        assert state is not None
        assert state.is_archived
