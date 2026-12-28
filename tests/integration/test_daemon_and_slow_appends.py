"""A whole daemon beside events that take long to save, and after a start with events that were there before."""

import asyncio
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventSlice,
    MultiStreamProjection,
    ProjectionLifecycle,
    ProjectionsBehindError,
    QuerySession,
    SingleStreamProjection,
    StoreOptions,
    TenancyStyle,
    applies,
)
from tests.compliance.test_side_effects import Outbox
from tests.database import MartenDatabases
from tests.integration.test_daemon_regressions import (
    ASYNC,
    INLINE,
    QUICK,
    SOON,
    Account,
    Accounts,
    Name,
    Names,
    Opened,
    OpenStore,
    Raised,
    Unrelated,
    append,
    every,
    open_store,
)

__all__ = ["open_store"]

GAPS = "DaemonTests.Bug_4953_outstanding_sequence_gap_skips"


class Seen(BaseModel):
    id: str
    sequences: list[int] = []


class AllSeen(MultiStreamProjection[Seen]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Raised, lambda _: "all")

    @applies
    def on_raised(self, event: Event[Raised], seen: Seen) -> None:
        seen.sequences.append(event.sequence)


async def stored(store: DocumentStore) -> list[int]:
    async with store.query_session() as session:
        return sorted(event.sequence for event in await session.events.query_all_raw_events().to_list())


async def slow_down(store: DocumentStore) -> None:
    """Events with the amount 0 take long to insert, after they have got their numbers."""
    async with store.lightweight_session() as session:
        session.queue_sql(
            t"create function slow() returns trigger language plpgsql as 'begin perform pg_sleep(2.5); return new; end'"
        )
        session.queue_sql(
            t"create trigger slow after insert on mt_events for each row"
            t" when (new.data ->> 'Amount' = '0') execute function slow()"
        )
        await session.save_changes()


async def slow_append(store: DocumentStore) -> asyncio.Task[None]:
    task = asyncio.create_task(append(store, (uuid4(), [Raised(amount=0)])))
    await asyncio.sleep(0.3)
    assert not task.done()
    return task


@pytest.mark.baseline(f"{GAPS}.running_daemon_holds_for_a_slow_append_instead_of_stale_skipping_it")
async def test_a_slow_append_beside_a_running_daemon(open_store: OpenStore) -> None:
    store = await open_store((AllSeen(), ASYNC))
    await store.storage.apply_all_configured_changes_to_database()
    await slow_down(store)
    options = replace(QUICK, stale_gap_after=timedelta(milliseconds=500))
    async with store.projection_daemon(options):
        slow = await slow_append(store)
        for number in range(1, 11):
            await append(store, *((uuid4(), [Raised(amount=number)]) for _ in range(3)))
        assert not slow.done()
        await slow
        await store.wait_for_non_stale_projection_data(SOON)
    sequences = await stored(store)
    assert len(sequences) == 31
    assert await every(store, Seen) == {"all": Seen(id="all", sequences=sequences)}


@pytest.mark.baseline(f"{GAPS}.rebuild_during_an_inflight_append_waits_instead_of_skipping")
async def test_a_slow_append_during_a_rebuild(open_store: OpenStore) -> None:
    store = await open_store((AllSeen(), ASYNC))
    await store.storage.apply_all_configured_changes_to_database()
    await slow_down(store)
    await append(store, *((uuid4(), [Raised(amount=1)]) for _ in range(8)))
    async with store.projection_daemon(replace(QUICK, stale_gap_after=timedelta(milliseconds=500))) as daemon:
        slow = await slow_append(store)
        await append(store, *((uuid4(), [Raised(amount=2)]) for _ in range(3)))
        await daemon.rebuild(AllSeen)
        await slow
        await store.wait_for_non_stale_projection_data(SOON)
    sequences = await stored(store)
    assert len(sequences) == 12
    assert await every(store, Seen) == {"all": Seen(id="all", sequences=sequences)}


class Noticed(BaseModel):
    name: str


class Notice(BaseModel):
    id: UUID
    name: str


class Notices(SingleStreamProjection[Notice]):
    def create(self, event: Event[Opened]) -> Notice:
        return Notice(id=UUID(str(event.stream_id)), name=event.data.name)

    async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Notice], /) -> None:
        if changes.snapshot:
            changes.publish_message(Noticed(name=changes.snapshot.name))


@pytest.mark.baseline(
    "DaemonTests.composite_side_effects_resume_after_startup_replay"
    ".side_effects_fire_for_events_appended_after_the_startup_replay"
)
async def test_messages_of_a_composite_after_the_start(marten_databases: MartenDatabases) -> None:
    outbox = Outbox()
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, message_outbox=outbox)
    async with DocumentStore(marten_databases.new(None), options) as store:
        composite = store.projections.composite("Both")
        composite.add(Accounts())
        composite.add(Notices(), stage=2)
        await append(store, *((uuid4(), [Opened(name=f"old {number}")]) for number in range(5)))
        async with store.projection_daemon(QUICK):
            await store.wait_for_non_stale_projection_data(SOON)
            assert len(await every(store, Notice)) == 5
            await append(store, *((uuid4(), [Opened(name=f"new {number}")]) for number in range(3)))
            await store.wait_for_non_stale_projection_data(SOON)
        assert len(await every(store, Notice)) == 8
        assert sorted(name for name in outbox.names if name and name.startswith("new")) == ["new 0", "new 1", "new 2"]


@pytest.mark.baseline("DaemonTests.build_aggregate_multiple_projections.bug_repro")
async def test_two_projections_of_different_events(open_store: OpenStore) -> None:
    store = await open_store((Accounts(), ASYNC), (Names(), ASYNC), (AllSeen(), ASYNC))
    first, second = uuid4(), uuid4()
    async with store.projection_daemon(QUICK) as daemon:
        for stream, event in (
            (first, Opened(name="A")),
            (second, Opened(name="B")),
            (second, Raised(amount=2)),
            (first, Raised(amount=1)),
        ):
            await append(store, (stream, [event]))
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}
    assert {progress.sequence for progress in await store.projection_progress()} == {4}
    assert await every(store, Account) == {
        first: Account(id=first, name="A", total=1),
        second: Account(id=second, name="B", total=2),
    }
    assert await every(store, Name) == {first: Name(id=first, name="a"), second: Name(id=second, name="b")}


@pytest.mark.baseline(
    "DaemonTests.daemon_context_catch_up_timeout_diagnostics"
    ".waiting_for_catch_up_without_a_daemon_names_the_shard_behind"
)
async def test_waiting_without_a_daemon(open_store: OpenStore) -> None:
    store = await open_store((Accounts(), ASYNC))
    await append(store, (uuid4(), [Opened(name="A"), Raised(amount=1)]))
    with pytest.raises(ProjectionsBehindError, match=r"event 2 in time: Account:All at 0\. Is a daemon") as caught:
        await store.wait_for_non_stale_projection_data(timedelta(milliseconds=300))
    assert caught.value.behind == {"Account:All": 0}


class Picky(SingleStreamProjection[Account]):
    """Not every event that could create a document does."""

    async def evolve_async(
        self, state: Account | None, identity: UUID, _: QuerySession, event: Event[Any]
    ) -> Account | None:
        match event.data:
            case Opened(name=name) if name != "nobody":
                return Account(id=identity, name=name)
            case Raised(amount=amount) if state is not None:
                return state.model_copy(update={"total": state.total + amount})
            case _:
                return state


@pytest.mark.baseline("DaemonTests.build_aggregate_projection.rebuild_with_null_creation_return")
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_streams_without_a_document(open_store: OpenStore, lifecycle: ProjectionLifecycle) -> None:
    store = await open_store((Picky(), lifecycle), tenancy=TenancyStyle.CONJOINED)
    kept = uuid4()
    await append(
        store,
        (kept, [Opened(name="x"), Raised(amount=1)]),
        (uuid4(), [Unrelated()]),
        (uuid4(), [Opened(name="nobody"), Raised(amount=1)]),
        tenant="a",
    )
    if lifecycle is INLINE:
        assert await every(store, Account, "a") == {kept: Account(id=kept, name="x", total=1)}
    await store.projection_daemon(QUICK).rebuild(Picky)
    assert await every(store, Account, "a") == {kept: Account(id=kept, name="x", total=1)}
    assert await every(store, Account, "b") == {}


@pytest.mark.baseline("DaemonTests.high_water_skip_retention.the_default_retention_is_seven_days_and_must_be_positive")
def test_settings_that_make_no_sense() -> None:
    assert DaemonOptions().skip_retention == timedelta(days=7)
    assert DaemonOptions(skip_retention=None).skip_retention is None
    for wrong in (timedelta(), timedelta(days=-1)):
        with pytest.raises(ConfigurationError, match="skip_retention"):
            DaemonOptions(skip_retention=wrong)
        with pytest.raises(ConfigurationError, match="heartbeat"):
            DaemonOptions(heartbeat=wrong)
    with pytest.raises(ConfigurationError, match="batch_size"):
        DaemonOptions(batch_size=0)
