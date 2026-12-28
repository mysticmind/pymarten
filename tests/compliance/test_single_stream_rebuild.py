"""Rebuilding one document. Ports ``SingleStreamRebuildCompliance``, and ``IdentityRebuildCompliance`` in part."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonMode,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventSlice,
    MultiStreamProjection,
    ProjectionLifecycle,
    ProjectionRunningElsewhereError,
    SingleStreamProjection,
    StoreOptions,
    TenancyStyle,
    applies,
)
from pymarten.events.daemon import lock_id_for
from tests.database import MartenDatabases

INLINE, ASYNC = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC
SOON = timedelta(seconds=15)
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))


def single(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"SingleStreamRebuildCompliance.{name}" for name in names))


def identity(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"IdentityRebuildCompliance.{name}" for name in names))


class Ticked(BaseModel):
    pass


class Poisoned(BaseModel):
    pass


class Closed(BaseModel):
    pass


class Noted(BaseModel):
    text: str


class Counter(BaseModel):
    id: UUID
    version: int = 0
    sequences: list[int] = []


class Counting(SingleStreamProjection[Counter]):
    def __init__(self) -> None:
        self.poisoned = False
        self.effects = 0

    @applies
    def on_ticked(self, event: Event[Ticked], counter: Counter) -> None:
        counter.sequences.append(event.sequence)

    @applies
    def on_poisoned(self, event: Event[Poisoned], counter: Counter) -> None:
        if self.poisoned:
            raise ValueError("poisoned")
        counter.sequences.append(event.sequence)

    def should_delete(self, _: Closed) -> bool:
        return True

    async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Counter], /) -> None:
        self.effects += len(changes.events)


class Total(BaseModel):
    id: str
    notes: int = 0


class Totals(MultiStreamProjection[Total]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Noted, lambda event: event.text)

    @applies
    def on_noted(self, _: Noted, total: Total) -> None:
        total.notes += 1


class World:
    def __init__(self, conninfo: str, store: DocumentStore, projection: Counting) -> None:
        self.conninfo, self.store, self.projection = conninfo, store, projection

    async def append(self, stream: UUID, *events: BaseModel, tenant: str | None = None) -> UUID:
        async with self.store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream, *events)
            await session.save_changes()
        return stream

    async def corrupt(self, stream: UUID, tenant: str | None = None) -> None:
        async with self.store.lightweight_session(tenant=tenant) as session:
            session.store(Counter(id=stream, sequences=[-1]))
            await session.save_changes()

    async def load(self, stream: UUID, tenant: str | None = None) -> Counter | None:
        async with self.store.query_session(tenant=tenant) as session:
            return await session.load(Counter, stream)

    async def is_right(self, stream: UUID, tenant: str | None = None) -> bool:
        async with self.store.query_session(tenant=tenant) as session:
            events = await session.events.fetch_stream(stream)
        sequences = [event.sequence for event in events if isinstance(event.data, Ticked | Poisoned)]
        return await self.load(stream, tenant) == Counter(id=stream, version=len(events), sequences=sequences)

    def execute(self, query: str) -> list[Any]:
        with psycopg.connect(self.conninfo, autocommit=True) as connection:
            cursor = connection.execute(query.encode())
            return cursor.fetchall() if cursor.description else []


type NewWorld = Callable[..., Awaitable[World]]


@pytest.fixture
async def new_world(marten_databases: MartenDatabases) -> AsyncIterator[NewWorld]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            lifecycle: ProjectionLifecycle = INLINE,
            *,
            soft_deleted: bool = False,
            **settings: Any,  # noqa: ANN401
        ) -> World:
            options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, **settings)
            conninfo = marten_databases.new(options)
            store = DocumentStore(conninfo, options)
            store.projections.add(projection := Counting(), lifecycle)
            store.projections.add(Totals(), INLINE)
            store.documents.register(Counter, soft_deleted=soft_deleted)
            return World(conninfo, await stack.enter_async_context(store), projection)

        yield create


@single(
    "the_store_says_it_can_rebuild_a_single_stream",
    "an_inline_projection_document_is_rebuilt_from_its_stream",
    "the_projection_name_overload_rebuilds_the_same_document",
    "only_the_named_stream_is_rebuilt",
)
@pytest.mark.parametrize("projection", [Counter, "Counter", Counting])
async def test_an_inline_document(new_world: NewWorld, projection: type | str) -> None:
    world = await new_world()
    wrong, other = await world.append(uuid4(), *[Ticked()] * 3), await world.append(uuid4(), Ticked())
    await world.corrupt(wrong)
    await world.corrupt(other)
    effects = world.projection.effects
    await world.store.rebuild_single_stream(projection, wrong)
    assert await world.is_right(wrong)
    assert not await world.is_right(other)
    assert world.projection.effects == effects
    await world.append(wrong, Ticked())
    assert await world.is_right(wrong)


async def test_a_document_that_cannot_be_read(new_world: NewWorld) -> None:
    world = await new_world()
    stream = await world.append(uuid4(), Ticked())
    world.execute("update mt_doc_counter set data = '{\"Sequences\": 7}'")
    with pytest.raises(Exception, match="not a valid Counter"):
        await world.load(stream)
    await world.store.rebuild_single_stream(Counter, stream)
    assert await world.is_right(stream)


@single("a_stream_that_folds_to_a_delete_leaves_no_document")
@identity("a_stream_that_folds_to_nothing_ends_with_no_document")
@pytest.mark.baseline(
    "DaemonTests.rebuilding_a_single_stream_beside_a_daemon.a_stream_that_folds_to_nothing_deletes_the_document",
)
async def test_no_document(new_world: NewWorld) -> None:
    world = await new_world()
    closed, unhandled = await world.append(uuid4(), Ticked(), Closed()), await world.append(uuid4(), Noted(text="a"))
    for stream in (closed, unhandled, uuid4()):
        await world.corrupt(stream)
        await world.store.rebuild_single_stream(Counter, stream)
        assert await world.load(stream) is None


@single(
    "a_document_type_no_projection_produces_is_refused",
    "an_unknown_projection_name_is_refused",
    "a_multi_stream_projection_is_refused",
    "an_identity_of_the_wrong_type_is_refused",
)
@identity("a_multi_stream_projection_that_cannot_find_one_identity_is_refused")
async def test_refusals(new_world: NewWorld) -> None:
    world = await new_world()
    for projection, stream, reason in (
        (Noted, uuid4(), "no inline or async projection"),
        ("Unknown", uuid4(), "no inline or async projection"),
        (Total, "a", r"or rebuild\(\)"),
        (Counter, "a", "is not an id"),
    ):
        with pytest.raises(ConfigurationError, match=reason):
            await world.store.rebuild_single_stream(projection, stream)


@single("an_async_projection_with_no_daemon_running_is_rebuilt_here")
@pytest.mark.baseline(
    "DaemonTests.rebuilding_a_single_stream_beside_a_daemon.rebuilds_offline_when_no_daemon_has_run_the_shard",
)
async def test_no_daemon(new_world: NewWorld) -> None:
    """If the projection never ran, it goes on after the rebuilt document."""
    world = await new_world(ASYNC)
    stream, other = await world.append(uuid4(), *[Ticked()] * 3), await world.append(uuid4(), Ticked())
    await world.corrupt(stream)
    await world.store.rebuild_single_stream(Counter, stream)
    assert await world.is_right(stream)
    await world.append(stream, Ticked())
    await world.store.projection_daemon().catch_up()
    assert await world.is_right(stream)
    assert await world.is_right(other)


@single("an_async_projection_whose_shard_runs_here_is_rebuilt_through_the_daemon")
@identity(
    "a_corrupted_document_is_restored_and_no_other_document_changes",
    "an_idle_caught_up_shard_completes_a_request_without_moving_its_progression",
    "side_effects_do_not_fire_during_the_refold",
)
@pytest.mark.parametrize("mode", list(DaemonMode))
@pytest.mark.baseline(
    "DaemonTests.rebuilding_a_single_stream_beside_a_daemon.goes_through_the_daemon_that_runs_the_shard_in_this_process",
)
async def test_a_running_daemon(new_world: NewWorld, mode: DaemonMode) -> None:
    world = await new_world(ASYNC)
    stream, other = await world.append(uuid4(), Ticked(), Ticked()), await world.append(uuid4(), Ticked())
    progress = "select last_seq_id from mt_event_progression where name = 'Counter:All'"
    async with world.store.projection_daemon(replace(QUICK, mode=mode)):
        await world.store.wait_for_non_stale_projection_data(SOON)
        await world.corrupt(stream)
        await world.corrupt(other)
        before = world.execute(progress), world.projection.effects
        await world.store.rebuild_single_stream(Counter, stream)
        assert await world.is_right(stream)
        assert not await world.is_right(other)
        assert (world.execute(progress), world.projection.effects) == before == ([(3,)], 3)


@identity(
    "no_event_is_applied_twice_while_rebuilding_during_appends", "no_event_is_lost_while_rebuilding_during_appends"
)
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_while_events_are_appended(new_world: NewWorld, lifecycle: ProjectionLifecycle) -> None:
    world = await new_world(lifecycle)
    stream, other = await world.append(uuid4(), Ticked()), await world.append(uuid4(), Ticked())
    async with world.store.projection_daemon(QUICK):
        await world.store.wait_for_non_stale_projection_data(SOON)

        async def append() -> None:
            for _ in range(40):
                await world.append(stream, Ticked())
                await world.append(other, Ticked(), Ticked())

        appending = asyncio.create_task(append())
        rebuilds = 0
        while not appending.done():
            await world.store.rebuild_single_stream(Counter, stream)
            rebuilds += 1
        await appending
        await world.store.wait_for_non_stale_projection_data(SOON)
    assert rebuilds > 3
    assert await world.is_right(stream)
    assert await world.is_right(other)


async def test_an_inline_document_waits_for_saves(new_world: NewWorld) -> None:
    """A save that has read the document must not have it changed before it writes."""
    world = await new_world()
    stream = await world.append(uuid4(), Ticked())
    async with await psycopg.AsyncConnection.connect(world.conninfo) as saving:
        await saving.execute("select from mt_streams where id = %s for update", (stream,))
        rebuilding = asyncio.create_task(world.store.rebuild_single_stream(Counter, stream))
        done, _ = await asyncio.wait({rebuilding}, timeout=0.5)
        assert not done
    await rebuilding
    assert await world.is_right(stream)


@identity("the_same_batch_callback_commits_with_the_rebuild")
@identity("neither_the_rebuild_nor_the_callback_persists_when_the_batch_fails")
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_noting_the_repair(new_world: NewWorld, lifecycle: ProjectionLifecycle) -> None:
    world = await new_world(lifecycle)
    stream = await world.append(uuid4(), Ticked(), Ticked())
    daemon = world.store.projection_daemon()
    await daemon.catch_up()
    await world.corrupt(stream)

    async def note(session: DocumentSession) -> None:
        repaired = await session.load(Counter, stream)
        assert repaired is not None
        assert repaired.sequences == [1, 2]
        session.store(Total(id="repairs", notes=1))

    async def fail(session: DocumentSession) -> None:
        await note(session)
        raise RuntimeError("no")

    async def append(session: DocumentSession) -> None:
        session.events.append(stream, Ticked())

    async def repairs() -> Total | None:
        async with world.store.query_session() as session:
            return await session.load(Total, "repairs")

    for action, error, message in ((fail, RuntimeError, "no"), (append, ConfigurationError, "cannot append")):
        with pytest.raises(error, match=message):
            await daemon.rebuild_identity(Counter, stream, in_same_transaction=action)
        assert await repairs() is None
        assert not await world.is_right(stream)
    await daemon.rebuild_identity(Counter, stream, in_same_transaction=note)
    assert await world.is_right(stream)
    assert await repairs() == Total(id="repairs", notes=1)


@identity("a_refold_that_recreates_a_soft_deleted_document_leaves_it_not_deleted")
@identity("a_refold_that_soft_deletes_still_soft_deletes")
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_soft_deleted_documents(new_world: NewWorld, lifecycle: ProjectionLifecycle) -> None:
    world = await new_world(lifecycle, soft_deleted=True)

    async def live() -> list[Counter]:
        async with world.store.query_session() as session:
            return await session.query(Counter).to_list()

    daemon = world.store.projection_daemon()
    stream = await world.append(uuid4(), Ticked())
    await daemon.catch_up()
    await world.append(stream, Closed())
    await daemon.catch_up()
    assert await live() == []
    world.execute("update mt_doc_counter set mt_deleted = false, mt_deleted_at = null")
    assert len(await live()) == 1
    await daemon.rebuild_identity(Counter, stream)
    assert await live() == []
    assert world.execute("select mt_deleted from mt_doc_counter") == [(True,)]

    await world.append(stream, Ticked())
    await daemon.catch_up()
    world.execute("update mt_doc_counter set mt_deleted = true, mt_deleted_at = now()")
    await daemon.rebuild_identity(Counter, stream)
    [counter] = await live()
    assert (counter.sequences, counter.version) == ([3], 3)


@identity("a_late_event_below_the_shard_position_is_included_after_a_rebuild")
@identity("with_the_aggregate_cache_on_the_cache_takes_the_rebuilt_aggregate")
async def test_an_event_that_was_missed(new_world: NewWorld) -> None:
    world = await new_world(ASYNC)
    stream = await world.append(uuid4(), Ticked())
    daemon = world.store.projection_daemon()
    await daemon.catch_up()
    await world.append(stream, Ticked())
    world.execute("update mt_event_progression set last_seq_id = 2 where name = 'Counter:All'")
    await world.append(stream, Ticked())
    await daemon.rebuild_identity(Counter, stream)
    counter = await world.load(stream)
    assert counter is not None
    assert counter.sequences == [1, 2]  # as far as the projection is
    await daemon.catch_up()
    assert await world.is_right(stream)
    await world.append(stream, Ticked())
    await daemon.catch_up()
    assert await world.is_right(stream)


@identity("a_poison_event_faults_the_request_and_the_shard_keeps_running")
async def test_a_failure(new_world: NewWorld) -> None:
    world = await new_world(ASYNC)
    stream, other = await world.append(uuid4(), Ticked(), Poisoned()), await world.append(uuid4(), Ticked())
    async with world.store.projection_daemon(QUICK) as daemon:
        await world.store.wait_for_non_stale_projection_data(SOON)
        await world.corrupt(stream)
        world.projection.poisoned = True
        with pytest.raises(ValueError, match="poisoned"):
            await world.store.rebuild_single_stream(Counter, stream)
        await world.append(other, Ticked())
        await world.store.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}
    assert await world.is_right(other)
    counter = await world.load(stream)
    assert counter is not None
    assert counter.sequences == [-1]


@pytest.mark.compliance("ParkedIdentityCompliance.a_per_identity_rebuild_of_a_parked_identity_unparks_it")
@pytest.mark.compliance("ParkedIdentityCompliance.a_batch_that_fails_rolls_back_the_unpark_with_the_document")
async def test_a_parked_document(new_world: NewWorld) -> None:
    world = await new_world(ASYNC)
    world.projection.poisoned = True
    stream = await world.append(uuid4(), Poisoned())
    await (daemon := world.store.projection_daemon()).catch_up()
    with pytest.raises(ValueError, match="poisoned"):
        await world.store.rebuild_single_stream(Counter, stream)
    assert len(await daemon.parked_identities()) == 1
    world.projection.poisoned = False
    await world.store.rebuild_single_stream(Counter, stream)
    assert await daemon.parked_identities() == []
    await world.append(stream, Ticked())
    await daemon.catch_up()
    assert await world.is_right(stream)


@identity("a_shard_not_running_here_is_refused")
@pytest.mark.baseline(
    "DaemonTests.rebuilding_a_single_stream_beside_a_daemon.is_refused_when_the_shard_is_live_on_another_node",
)
async def test_a_daemon_elsewhere(new_world: NewWorld) -> None:
    world = await new_world(ASYNC)
    stream = await world.append(uuid4(), Ticked())
    with psycopg.connect(world.conninfo, autocommit=True) as elsewhere:
        elsewhere.execute("select pg_advisory_lock(%s)", (lock_id_for("public", "Counter:All", QUICK.lock_id),))
        with pytest.raises(ProjectionRunningElsewhereError, match="Another process runs Counter"):
            await world.store.rebuild_single_stream(Counter, stream)
    await world.store.rebuild_single_stream(Counter, stream)
    assert await world.is_right(stream)


@single("a_tenant_rebuild_touches_only_that_tenants_document")
@identity("rebuilding_an_identity_for_one_tenant_leaves_another_tenants_untouched")
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_tenants(new_world: NewWorld, lifecycle: ProjectionLifecycle) -> None:
    world = await new_world(lifecycle, tenancy=TenancyStyle.CONJOINED)
    stream = uuid4()
    for tenant in ("red", "blue"):
        await world.append(stream, Ticked(), tenant=tenant)
    await world.store.projection_daemon().catch_up()
    for tenant in ("red", "blue"):
        await world.corrupt(stream, tenant)
    await world.store.rebuild_single_stream(Counter, stream, tenant="red")
    assert await world.is_right(stream, "red")
    assert not await world.is_right(stream, "blue")
    with pytest.raises(ConfigurationError, match="needs a tenant"):
        await world.store.rebuild_single_stream(Counter, stream)
