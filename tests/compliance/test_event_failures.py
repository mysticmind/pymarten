"""Ports ``EventFailureCategoryCompliance``, ``EventTypeMappingCompliance``, ``EventSkippingCompliance``, and the
parts of ``DaemonErrorHandlingCompliance`` about waiting for a fix.
"""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, ValidationError

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DeadLetterEvent,
    DocumentStore,
    EventProjection,
    ProjectionLifecycle,
    SerializationError,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    StreamLockedError,
    TenancyStyle,
    UnknownEventTypeError,
    applies,
    projects,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

WAITING = DaemonOptions(
    fast_polling=timedelta(milliseconds=10),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=300),
    park_failures=False,
)


def ports(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{suite}Compliance.{name}" for name in names))


class Ticked(BaseModel):
    pass


class Poisoned(BaseModel):
    pass


class Weighed(BaseModel):
    weight: int = 0


class _Tally(BaseModel):
    version: int = 0
    ticks: int = 0
    weight: int = 0

    @applies
    def on_ticked(self, _: Ticked) -> None:
        self.ticks += 1

    @applies
    def on_weighed(self, event: Weighed) -> None:
        self.weight += event.weight

    @applies
    def on_poisoned(self, _: Poisoned) -> None:
        raise ValueError("cannot be applied")


class Tally(_Tally):
    id: UUID


class TallyByKey(_Tally):
    id: str


class Watcher(EventProjection):
    @projects
    def on_poisoned(self, _: Poisoned) -> None:
        raise ValueError("cannot be handled")


type Open = Callable[..., Any]


@pytest.fixture
async def stores(marten_databases: MartenDatabases) -> AsyncIterator[Open]:
    """Opens several stores, one after the other, on the same database."""
    databases: dict[StoreOptions, str] = {}
    async with AsyncExitStack[Any]() as stack:

        async def open_store(identity: StreamIdentity = StreamIdentity.GUID, **settings: Any) -> DocumentStore:  # noqa: ANN401
            options = StoreOptions(stream_identity=identity, auto_create=AutoCreate.CREATE_ONLY, **settings)
            if options not in databases:
                databases[options] = marten_databases.new(options)
            store = DocumentStore(databases[options], options)
            return await stack.enter_async_context(store)

        open_store.databases = databases  # type: ignore[attr-defined]
        yield open_store


def execute(stores: Open, query: str, *values: object) -> None:
    [conninfo] = stores.databases.values()  # type: ignore[attr-defined]
    with psycopg.connect(conninfo, autocommit=True) as connection:
        connection.execute(query.encode(), values)


async def append(store: DocumentStore, stream: StreamId, *events: BaseModel, tenant: str | None = None) -> list[int]:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *events)
        await session.save_changes()
        return [event.sequence for event in await session.events.fetch_stream(stream)]


# What reading a stream can fail with


@ports("EventFailureCategory", "reading_a_stream_with_an_event_of_an_unknown_type_fails_as_an_unknown_event_type")
async def test_an_unknown_type(stores: Open) -> None:
    store, stream = await stores(), uuid4()
    *_, last = await append(store, stream, Ticked(), Weighed(weight=1))
    execute(stores, "update mt_events set type = 'never_heard_of' where seq_id = %s", last)
    async with store.query_session() as session:
        with pytest.raises(UnknownEventTypeError, match="never_heard_of") as caught:
            await session.events.fetch_stream(stream)
    assert caught.value.__notes__ == [f"while reading event {last} (never_heard_of), version 2 of stream {stream}"]


@ports("EventFailureCategory", "reading_a_stream_with_an_unreadable_event_fails_as_a_deserialization_failure")
async def test_unreadable_data(stores: Open) -> None:
    store, stream = await stores(), uuid4()
    *_, last = await append(store, stream, Ticked(), Weighed(weight=1))
    execute(stores, """update mt_events set data = '{"Weight": "heavy"}' where seq_id = %s""", last)
    async with store.query_session() as session:
        with pytest.raises(SerializationError) as caught:
            await session.events.fetch_stream(stream)
    assert isinstance(caught.value.__cause__, ValidationError)
    assert caught.value.__notes__ == [f"while reading event {last} (weighed), version 2 of stream {stream}"]


@ports("EventFailureCategory", "an_exclusive_fetch_of_a_stream_another_session_holds_fails_as_stream_locked")
async def test_a_locked_stream(stores: Open, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pymarten.events.operations._LOCK_TIMEOUT", "100ms")
    store, stream = await stores(), uuid4()
    await append(store, stream, Ticked())
    async with store.lightweight_session() as holder, store.lightweight_session() as other:
        held = await holder.events.fetch_for_exclusive_writing(Tally, stream)
        assert held.aggregate == Tally(id=stream, version=1, ticks=1)
        with pytest.raises(StreamLockedError):
            await other.events.fetch_for_exclusive_writing(Tally, stream)


# What a projection does that must not park


async def failure(store: DocumentStore, projection: str) -> Exception:
    async with asyncio.timeout(20), store.projection_daemon(WAITING) as daemon:
        while projection not in daemon.failures:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        return daemon.failures[projection]


@ports("DaemonErrorHandling", "an_apply_error_under_the_pause_policy_pauses_the_shard_naming_the_failing_event")
async def test_waiting_at_an_event_that_cannot_be_applied(stores: Open) -> None:
    store, stream = await stores(), uuid4()
    store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
    await append(store, stream, Ticked())
    await store.projection_daemon(WAITING).catch_up()
    before = await store.projection_progress()
    *_, poisoned = await append(store, stream, Poisoned())
    error = await failure(store, "Tally")
    assert isinstance(error, ValueError)
    assert error.__notes__ == [
        f"while applying event {poisoned} (poisoned), version 2 of stream {stream} to Tally {stream}"
    ]
    positions = {progress.name: progress.sequence for progress in await store.projection_progress()}
    assert positions["Tally:All"] == next(p.sequence for p in before if p.name == "Tally:All")
    async with store.query_session() as session:
        assert await session.load(Tally, stream) == Tally(id=stream, version=1, ticks=1)
        assert await session.query(DeadLetterEvent).count() == 0


@ports("DaemonErrorHandling", "an_unreadable_event_under_the_pause_policy_pauses_the_shard_as_a_serialization_failure")
async def test_waiting_at_an_event_that_cannot_be_read(stores: Open) -> None:
    store, stream = await stores(), uuid4()
    store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
    *_, last = await append(store, stream, Weighed(weight=1), Weighed(weight=2))
    execute(stores, """update mt_events set data = '{"Weight": "heavy"}' where seq_id = %s""", last)
    error = await failure(store, "Tally")
    assert isinstance(error, SerializationError)
    assert error.__notes__ == [f"while reading event {last} (weighed), version 2 of stream {stream}"]
    async with store.query_session() as session:
        assert await session.load(Tally, stream) is None


async def test_an_event_projection_names_the_event_too(stores: Open) -> None:
    store, stream = await stores(), uuid4()
    store.projections.add(Watcher(), ProjectionLifecycle.INLINE)
    with pytest.raises(ValueError, match="handled") as caught:
        await append(store, stream, Poisoned())
    [note] = caught.value.__notes__
    assert note.startswith("while Watcher handled event ")
    assert note.endswith(f"(poisoned), version 1 of stream {stream}")


# Names of event types


def cargo(name: str, **fields: Any) -> type[BaseModel]:  # noqa: ANN401
    """An event class as it may look in one build of an application."""
    return type(name, (BaseModel,), {"__annotations__": fields, "__module__": f"build_{uuid4().hex}"})


@ports(
    "EventTypeMapping",
    "an_event_type_moved_to_another_namespace_reads_back_as_the_type_registered_under_its_name",
    "a_renamed_event_type_reads_back_through_an_alias_for_the_name_it_was_stored_under",
    "an_aliased_event_type_is_stored_and_reported_under_its_alias",
)
async def test_event_types_that_move_or_change_their_names(stores: Open) -> None:
    old, labelled = cargo("CargoManifested", ship=str), cargo("CargoLabelled", label=str)
    new, relabelled = cargo("CargoManifested", ship=str), cargo("CargoRelabelled", label=str)
    before, stream = await stores(), uuid4()
    await append(before, stream, old(ship="Endurance"), labelled(label="fragile"))

    after = await stores()
    after.events.register(new)
    after.events.register_as("cargo_labelled", relabelled)
    await append(after, stream, relabelled(label="heavy"))
    async with after.query_session() as session:
        events = await session.events.fetch_stream(stream)
    assert [event.data for event in events] == [
        new(ship="Endurance"),
        relabelled(label="fragile"),
        relabelled(label="heavy"),
    ]
    assert [event.type_name for event in events] == ["cargo_manifested", "cargo_labelled", "cargo_labelled"]


# Events that were a mistake


@ports(
    "EventSkipping",
    "a_live_fold_leaves_skipped_events_out",
    "fetch_latest_leaves_skipped_events_out",
    "fetch_for_writing_leaves_skipped_events_out",
    "a_live_fold_of_a_string_keyed_stream_leaves_skipped_events_out",
    "fetch_latest_of_a_string_keyed_stream_leaves_skipped_events_out",
    "fetch_for_writing_a_string_keyed_stream_leaves_skipped_events_out",
)
@pytest.mark.parametrize("identity", list(StreamIdentity))
@pytest.mark.parametrize("last", [False, True])
async def test_skipping(stores: Open, identity: StreamIdentity, last: bool) -> None:
    """Also when it is the last event of the stream, after which the versions still go on."""
    store = await stores(identity)
    model: Any = Tally if identity is StreamIdentity.GUID else TallyByKey
    stream: StreamId = uuid4() if identity is StreamIdentity.GUID else "a stream"
    events = [Ticked(), Ticked(), Weighed(weight=5)] if last else [Ticked(), Weighed(weight=5), Ticked()]
    sequences = await append(store, stream, *events)
    await store.mark_events_as_skipped([sequences[events.index(Weighed(weight=5))]])
    async with store.lightweight_session() as session:
        tally = await session.events.aggregate_stream(model, stream)
        assert (tally.ticks, tally.weight) == (2, 0)
        assert await session.events.fetch_latest(model, stream) == tally
        fetched = await session.events.fetch_for_writing(model, stream)
        assert fetched.aggregate == tally
        fetched.append(Weighed(weight=1))
        await session.save_changes()
        assert await session.events.fetch_latest(model, stream) == model(id=stream, version=4, ticks=2, weight=1)


@pytest.mark.parametrize("lifecycle", list(SnapshotLifecycle))
async def test_repairing_a_snapshot(stores: Open, lifecycle: SnapshotLifecycle) -> None:
    store, stream = await stores(), uuid4()
    store.projections.snapshot(Tally, lifecycle)
    sequences = await append(store, stream, Ticked(), Weighed(weight=5), Ticked())
    await store.projection_daemon().catch_up()

    async def stored() -> Tally | None:
        async with store.query_session() as session:
            tally: Tally | None = await session.load(Tally, stream)
            return tally

    await store.mark_events_as_skipped(sequences[1:2])
    assert await stored() == Tally(id=stream, version=3, ticks=2, weight=5)
    await store.rebuild_single_stream(Tally, stream)
    assert await stored() == Tally(id=stream, version=3, ticks=2)
    await append(store, stream, Weighed(weight=1))
    await store.projection_daemon().catch_up()
    assert await stored() == Tally(id=stream, version=4, ticks=2, weight=1)


async def test_only_events_of_one_tenant_are_skipped(stores: Open) -> None:
    store = await stores(tenancy=TenancyStyle.CONJOINED)
    one, two = uuid4(), uuid4()
    sequences = [*await append(store, one, Ticked(), tenant="a"), *await append(store, two, Ticked(), tenant="b")]

    async def left(stream: UUID, tenant: str) -> int:
        async with store.query_session(tenant=tenant) as session:
            return len(await session.events.fetch_stream(stream))

    await store.mark_events_as_skipped(sequences, tenant="a")
    assert (await left(one, "a"), await left(two, "b")) == (0, 1)
    await store.mark_events_as_skipped(sequences)
    assert await left(two, "b") == 0
