"""Storing many events at once, and moving them from one store to another."""

from collections.abc import AsyncIterator, Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    EmptyEventStreamError,
    Event,
    NewEvent,
    NewStream,
    SnapshotLifecycle,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    StreamState,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
)
from pymarten.documents.mapping import plain
from tests.compliance.tagging import (
    AssignmentSubmitted,
    CourseId,
    CourseLoad,
    Enrollment,
    StudentDropped,
    StudentEnrolled,
    StudentId,
    TagStores,
    new_course,
    new_student,
    tagged,
)
from tests.database import MartenDatabases

BATCH, STREAMING, TAGS = (
    f"EventSourcingTests.{name}"
    for name in ("BulkEventAppendTests", "BulkEventStreamAppendTests", "dcb_tag_storage_regressions")
)
SOON = timedelta(seconds=30)


def enrolled(name: str) -> StudentEnrolled:
    return StudentEnrolled(student=name)


class EnrollmentByName(Enrollment):
    id: str  # type: ignore[assignment]


def enrollment_type(options: StoreOptions) -> type[Enrollment]:
    return Enrollment if options.stream_identity is StreamIdentity.GUID else EnrollmentByName


async def everything(store: DocumentStore, tenant: str | None = None) -> tuple[list[StreamState], list[Event[Any]]]:
    async with store.query_session(tenant=tenant) as session:
        return (
            await session.events.query_stream_states().to_list(),
            await session.events.query_all_raw_events().include_archived().include_tags().to_list(),
        )


@pytest.fixture(params=list(StreamIdentity), ids=lambda identity: identity.name.lower())
def identity(request: pytest.FixtureRequest) -> StreamIdentity:
    return StreamIdentity(request.param)


@pytest.fixture(params=list(TenancyStyle), ids=lambda tenancy: tenancy.name.lower())
def options(identity: StreamIdentity, request: pytest.FixtureRequest) -> StoreOptions:
    return StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE, stream_identity=identity, tenancy=request.param, event_metadata=True
    )


@pytest.fixture
def tenant(options: StoreOptions) -> str | None:
    return "acme" if options.tenancy is TenancyStyle.CONJOINED else None


@pytest.fixture
async def stores(
    marten_databases: MartenDatabases, options: StoreOptions
) -> AsyncIterator[tuple[DocumentStore, DocumentStore]]:
    """Two stores with the same options."""
    first, second = (DocumentStore(marten_databases.new(options, metadata=True), options) for _ in range(2))
    for store in (first, second):
        store.projections.snapshot(enrollment_type(options), SnapshotLifecycle.ASYNC)
        store.events.register(StudentEnrolled, AssignmentSubmitted, StudentDropped)
    async with first, second:
        yield first, second


@pytest.mark.baseline(
    f"{BATCH}.guid_identity_single_tenant",
    f"{BATCH}.guid_identity_conjoined_tenancy",
    f"{BATCH}.string_identity_single_tenant",
    f"{BATCH}.string_identity_conjoined_tenancy",
    f"{BATCH}.versions_correct_with_guid_identity",
    f"{BATCH}.versions_correct_with_string_identity",
    f"{BATCH}.sequences_are_globally_unique_and_ordered",
    f"{BATCH}.metadata_all_columns_enabled",
    f"{BATCH}.metadata_all_columns_with_nulls",
)
async def test_new_streams(stores: tuple[DocumentStore, DocumentStore], tenant: str | None) -> None:
    store, _ = stores
    guids = store.options.stream_identity is StreamIdentity.GUID
    first, second = (uuid4(), uuid4()) if guids else ("a, b)", "c")
    moment = datetime(2020, 2, 29, 12, 30, 15, 123456, tzinfo=UTC)
    rich = NewEvent(
        AssignmentSubmitted(assignment='tab\t "quote" \\N {ü}'),
        timestamp=moment,
        correlation_id="corr",
        causation_id="cause",
        user_name="alice",
        headers={"source": "import"},
    )
    streams = [
        NewStream(id=first, events=[enrolled("Ann"), rich], aggregate=Enrollment),
        NewStream(id=second, events=[enrolled("Bob")]),
        NewStream(events=[enrolled("Cid")]),
    ]
    assert await store.bulk_insert_streams(streams, tenant=tenant) == 4
    states, events = await everything(store, tenant)
    assert [(event.sequence, event.version) for event in events] == [(1, 1), (2, 2), (3, 1), (4, 1)]
    assert [event.stream_id for event in events[:3]] == [first, first, second]
    assert {event.tenant_id for event in events} == {tenant or "*DEFAULT*"}
    assert {state.id: (state.version, state.aggregate_type) for state in states} == {
        first: (2, "enrollment"),
        second: (1, None),
        events[3].stream_id: (1, None),
    }
    assert events[1] == Event(
        id=rich.id,
        sequence=2,
        version=2,
        stream_id=first,
        type_name="assignment_submitted",
        data=rich.data,
        timestamp=moment,
        tenant_id=tenant or "*DEFAULT*",
        correlation_id="corr",
        causation_id="cause",
        user_name="alice",
        headers={"source": "import"},
        tags=(),
    )

    # The streams go on as usual.
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(first, StudentDropped(reason="moved"))
        await session.save_changes()
        assert [event.sequence for event in await session.events.fetch_stream(first)] == [1, 2, 5]
    async with store.projection_daemon():
        await store.wait_for_non_stale_projection_data(SOON)

    with pytest.raises(StreamAlreadyExistsError) as caught:
        await store.bulk_insert_streams(
            [NewStream(events=[enrolled("Dan")]), NewStream(id=second, events=[enrolled("Eve")])], tenant=tenant
        )
    assert caught.value.stream_id == second
    assert len((await everything(store, tenant))[1]) == 5
    with pytest.raises(EmptyEventStreamError):
        await store.bulk_insert_streams([NewStream(events=[])], tenant=tenant)
    with pytest.raises(ConfigurationError, match="no stream id of this store"):
        await store.bulk_insert_streams([NewStream(id=1, events=[enrolled("F")])], tenant=tenant)  # type: ignore[arg-type]


@pytest.mark.baseline(f"{BATCH}.multiple_copy_batches", f"{BATCH}.batch_size_of_one")
async def test_more_than_one_batch(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.new(StoreOptions())) as store:

        def streams() -> Iterator[NewStream]:
            for number in range(450):
                yield NewStream(events=[enrolled(f"{number}")] * (2500 if number == 3 else 1), aggregate=Enrollment)

        assert await store.bulk_insert_streams(streams()) == 2949
        states, events = await everything(store)
        assert len(states) == 450
        assert [event.sequence for event in events] == list(range(1, 2950))
        assert [event.data.student for event in events if event.version == 1] == [str(n) for n in range(450)]


@pytest.mark.baseline(
    f"{STREAMING}.streaming_import_preserves_cross_stream_order",
    f"{STREAMING}.streaming_import_can_preserve_the_source_seq_ids_and_advance_the_sequence",
)
@pytest.mark.parametrize("keep", [False, True])
async def test_moving_to_another_store(
    stores: tuple[DocumentStore, DocumentStore], tenant: str | None, *, keep: bool
) -> None:
    old, new = stores
    guids = old.options.stream_identity is StreamIdentity.GUID
    one, two, archived = (uuid4(), uuid4(), uuid4()) if guids else ("one", "two", "archived")
    async with old.lightweight_session(tenant=tenant) as session:
        session.metadata.last_modified_by = "alice"
        for turn in range(3):
            session.events.append(one, enrolled(f"one {turn}"))
            session.events.append(two, NewEvent(enrolled(f"two {turn}"), headers={"turn": turn}))
            session.events.append(archived, enrolled(f"three {turn}"))
            await session.save_changes()
        session.events.archive_stream(archived)
        await session.save_changes()
        await old.mark_events_as_skipped([1], tenant=tenant)
        await session.events.compact_stream(enrollment_type(old.options), two)
        await session.save_changes()
    states, events = await everything(old, tenant)
    assert [event.sequence for event in events] != list(range(1, len(events) + 1))  # Compacting left gaps.

    async def one_by_one() -> AsyncIterator[Event[Any]]:
        for event in events:
            yield event

    assert await new.import_events(states, one_by_one(), tenant=tenant, keep_sequences=keep) == len(events)
    moved_states, moved = await everything(new, tenant)

    def by_id(found: list[StreamState]) -> dict[Any, StreamState]:
        return {state.id: state for state in found}

    assert by_id(moved_states) == by_id(states)
    assert any(state.is_archived for state in moved_states)
    assert any(state.compacted_version for state in moved_states)
    assert any(event.is_skipped for event in moved)
    if keep:
        assert moved == events
    else:
        assert moved == [replace(event, sequence=number) for number, event in enumerate(events, 1)]

    # New events follow, and daemons do not wait for the numbers that are missing.
    async with new.lightweight_session(tenant=tenant) as session:
        session.events.append(one, StudentDropped(reason="moved"))
        await session.save_changes()
        assert (await session.events.fetch_stream(one))[-1].sequence == moved[-1].sequence + 1
        async with new.projection_daemon():
            await new.wait_for_non_stale_projection_data(timedelta(seconds=2.5))
        found = await session.load(enrollment_type(old.options), one)
        assert found is not None
        assert found.is_dropped


@pytest.mark.baseline(f"{STREAMING}.streaming_import_rejects_non_ascending_sequences_in_preserve_mode")
async def test_numbers_that_cannot_be_kept(stores: tuple[DocumentStore, DocumentStore], tenant: str | None) -> None:
    old, new = stores
    await old.bulk_insert_streams([NewStream(events=[enrolled("a"), enrolled("b")])], tenant=tenant)
    states, events = await everything(old, tenant)
    with pytest.raises(ValueError, match="1 comes after 2"):
        await new.import_events(states, events[::-1], tenant=tenant, keep_sequences=True)
    assert await everything(new, tenant) == ([], [])


async def test_a_transaction_of_your_own(marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.new(StoreOptions())
    async with DocumentStore(conninfo) as store, await psycopg.AsyncConnection.connect(conninfo) as connection:
        await store.bulk_insert_streams([NewStream(events=[enrolled("lost")])], connection=connection)
        await connection.rollback()
        await store.bulk_insert_streams([NewStream(events=[enrolled("kept")])], connection=connection)
        assert (await everything(store))[1] == []
        await connection.commit()
        assert [event.data for event in (await everything(store))[1]] == [enrolled("kept")]


async def test_streams_that_dotnet_guards(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    """With strict stream ids, .NET keeps every id in a table of its own."""
    conninfo, stream = marten_databases.new(options, metadata=True), uuid4()
    stream_id = stream if options.stream_identity is StreamIdentity.GUID else str(stream)
    conjoined = options.tenancy is TenancyStyle.CONJOINED
    kind = sql.SQL("uuid" if options.stream_identity is StreamIdentity.GUID else "varchar")
    with psycopg.connect(conninfo) as connection:
        tenant_column = sql.SQL("tenant_id varchar, " if conjoined else "")
        connection.execute(sql.SQL("create table mt_streams_identity ({}id {})").format(tenant_column, kind))
    async with DocumentStore(conninfo, options) as store:
        await store.bulk_insert_streams(
            [NewStream(id=stream_id, events=[enrolled("a")])], tenant="acme" if conjoined else None
        )
    with psycopg.connect(conninfo) as connection:
        expected = ("acme", stream_id) if conjoined else (stream_id,)
        assert connection.execute("select * from mt_streams_identity").fetchall() == [expected]


@pytest.fixture(params=list(TagStorage), ids=lambda storage: storage.name.lower())
def tag_stores(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> TagStores:
    return TagStores(marten_databases.empty(), request.param)


def register(store: DocumentStore) -> None:
    store.events.register_tag(StudentId, "student")
    store.events.register_tag(CourseId, "course")
    store.events.register(StudentEnrolled, AssignmentSubmitted, StudentDropped)


@pytest.mark.baseline(
    f"{TAGS}.every_tag_source_is_found_by_a_tag_query_after_a_bulk_insert",
    f"{TAGS}.aggregate_by_tags_and_fetch_for_writing_by_tags_see_bulk_inserted_events",
    f"{TAGS}.a_boundary_that_read_before_the_bulk_insert_conflicts_with_it",
    f"{TAGS}.conjoined_tenancy_keeps_each_tenants_tags_to_itself",
    "EventSourcingTests.hstore_dcb_tags_survive_a_bulk_import.a_tagged_event_is_found_after_a_bulk_import",
    "EventSourcingTests.hstore_dcb_tags_survive_a_bulk_import.an_untagged_event_in_the_same_import_is_not_found",
    "EventSourcingTests.hstore_dcb_tags_survive_a_bulk_import.two_tags_of_one_type_are_refused_rather_than_silently_collapsed",
    f"{TAGS}.the_same_tag_twice_on_one_event_is_one_row_and_two_values_of_one_type_are_two",
)
@pytest.mark.parametrize("tenancy", list(TenancyStyle), ids=lambda tenancy: tenancy.name.lower())
async def test_tags(tag_stores: TagStores, tenancy: TenancyStyle) -> None:
    ann, bob, math = new_student(), new_student(), new_course()
    tenant, other = ("a", "b") if tenancy is TenancyStyle.CONJOINED else (None, None)
    async with tag_stores.open(register, tenancy=tenancy) as store, tag_stores.open(register, tenancy=tenancy) as copy:
        async with store.lightweight_session(tenant=tenant) as session:
            boundary = await session.events.fetch_for_writing_by_tags(CourseLoad, TagQuery(math))
            boundary.append(tagged(enrolled("late"), bob, math))
            await store.bulk_insert_streams(
                [
                    NewStream(events=[tagged(enrolled("Ann"), ann, math, math)]),
                    NewStream(events=[tagged(StudentDropped(reason="x"), bob, math), enrolled("nobody")]),
                ],
                tenant=tenant,
            )
            with pytest.raises(TagConcurrencyError):
                await session.save_changes()

        for each in (store, copy):
            if each is copy:
                await copy.import_events(*await everything(store, tenant), tenant=tenant)
            async with each.query_session(tenant=tenant) as session:
                found = await session.events.query_by_tags(TagQuery(math), include_tags=True)
                assert [{plain(tag) for tag in event.tags or ()} for event in found] == [
                    {ann.root, math.root},
                    {bob.root, math.root},
                ]
                assert len(await session.events.query_by_tags(TagQuery(ann))) == 1
                load = await session.events.aggregate_by_tags(CourseLoad, TagQuery(math))
                assert load == CourseLoad(enrollments=0)
            if other is not None:
                async with each.query_session(tenant=other) as session:
                    assert not await session.events.events_exist(TagQuery(math))

        two = NewStream(events=[tagged(enrolled("two"), ann, bob)])
        if tag_stores.tag_storage is TagStorage.HSTORE:
            with pytest.raises(ConfigurationError, match="several tags"):
                await store.bulk_insert_streams([two], tenant=tenant)
        else:
            await store.bulk_insert_streams([two], tenant=tenant)
            async with store.query_session(tenant=tenant) as session:
                assert len(await session.events.query_by_tags(TagQuery(bob))) == 2
