"""The cache of aggregates for writing, for each way to build and to fetch them."""

import itertools
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

import pymarten.events.operations
from pymarten import (
    AutoCreate,
    CachedAggregate,
    ConcurrencyError,
    DocumentStore,
    Event,
    EventStream,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
)
from pymarten.session import DocumentSession
from tests.compliance.test_write_cache import RecordingCache
from tests.database import MartenDatabases

PATHS = "EventSourcingTests.caching_aggregates_on_every_fetch_for_writing_path"
LIVE = "EventSourcingTests.caching_live_aggregates_for_writing"
INLINE = "EventSourcingTests.caching_inline_aggregates_for_writing"
ASYNC = "EventSourcingTests.caching_async_aggregates_for_writing"
SESSION = "EventSourcingTests.aggregate_write_cache_session"
DIRECT = ("direct", "exclusive", "batch", "batch exclusive", "many")
WITH_VERSION = ("version", "batch version")


class A(BaseModel):
    pass


class B(BaseModel):
    pass


class Tally(BaseModel, frozen=True):
    id: UUID
    a: int = 0
    b: int = 0
    version: int = 0

    @classmethod
    def evolve(cls, state: Tally | None, event: Event[A | B]) -> Tally:
        state = state or cls(id=event.stream_id)  # type: ignore[arg-type]
        if isinstance(event.data, A):
            return state.model_copy(update={"a": state.a + 1})
        return state.model_copy(update={"b": state.b + 1})


class Setup:
    def __init__(self, store: DocumentStore, cache: RecordingCache, lifecycle: str, path: str) -> None:
        self.store, self.cache, self.lifecycle, self.path = store, cache, lifecycle, path
        self.is_inline = lifecycle == "inline"

    async def fetch(self, session: DocumentSession, stream_id: UUID, version: int) -> EventStream[Tally]:
        events, count = session.events, session.query(Tally).count()
        match self.path:
            case "direct":
                fetch = events.fetch_for_writing(Tally, stream_id)
            case "version":
                fetch = events.fetch_for_writing(Tally, stream_id, expected_version=version)
            case "exclusive":
                fetch = events.fetch_for_exclusive_writing(Tally, stream_id)
            case "batch":
                return (await session.batch(count, events.fetch_for_writing(Tally, stream_id)))[1]
            case "batch version":
                fetch = events.fetch_for_writing(Tally, stream_id, expected_version=version)
                return (await session.batch(count, fetch))[1]
            case "batch exclusive":
                return (await session.batch(count, events.fetch_for_exclusive_writing(Tally, stream_id)))[1]
            case _:
                count.close()
                return (await events.fetch_many_for_writing(Tally, [stream_id]))[0]
        count.close()
        return await fetch

    async def start(self, count: int, *, stream_id: UUID | None = None, tenant: str | None = None) -> UUID:
        stream_id = stream_id or uuid4()
        await self.append(stream_id, *[A()] * count, tenant=tenant)
        return stream_id

    async def append(self, stream_id: UUID, *events: BaseModel, tenant: str | None = None) -> None:
        async with self.store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream_id, *events)
            await session.save_changes()

    async def warm_up(self, stream_id: UUID, version: int) -> None:
        async with self.store.lightweight_session() as session:
            (await self.fetch(session, stream_id, version)).append(B())
            await session.save_changes()

    def entry(self) -> CachedAggregate:
        [entry] = self.cache._entries.values()
        return entry

    def replace(self, a: int, version: int | None = None) -> None:
        """Put something into the cache that could not have come from the database."""
        [(key, entry)] = self.cache._entries.items()
        version = entry.version if version is None else version
        poison = entry.aggregate.model_copy(update={"a": a, "version": version})
        self.cache.clear()
        self.cache.store(key, CachedAggregate(poison, version))


type MakeSetup = Callable[..., Awaitable[Setup]]


@pytest.fixture(
    params=itertools.product(("live", "inline", "async"), (*DIRECT, *WITH_VERSION)),
    ids=lambda param: "-".join(param).replace(" ", "-"),
)
async def make_setup(request: pytest.FixtureRequest, marten_databases: MartenDatabases) -> AsyncIterator[MakeSetup]:
    lifecycle, path = request.param

    async def make(tenancy: TenancyStyle = TenancyStyle.SINGLE) -> Setup:
        cache = RecordingCache()
        options = StoreOptions(
            schema=f"cached_{uuid4().hex}",
            auto_create=AutoCreate.CREATE_OR_UPDATE,
            aggregate_write_cache=cache,
            tenancy=tenancy,
        )
        store = DocumentStore(marten_databases.empty(), options)
        if lifecycle == "live":
            store.projections.live_stream_aggregation(Tally)
        else:
            store.projections.snapshot(Tally, SnapshotLifecycle[lifecycle.upper()])
        store.events.cache_for_writing(Tally)
        return Setup(await stack.enter_async_context(store), cache, lifecycle, path)

    async with AsyncExitStack[bool | None]() as stack:
        yield make


def tally(stream_id: UUID, a: int, b: int, version: int | None = None) -> Tally:
    return Tally(id=stream_id, a=a, b=b, version=a + b if version is None else version)


@pytest.mark.baseline(
    f"{PATHS}.each_hop_of_a_chain_is_served_from_the_cache",
    f"{LIVE}.each_hop_of_a_chain_reads_only_the_previous_hops_events",
    f"{INLINE}.repeated_fetch_write_rounds_stay_correct_across_many_hits",
)
async def test_each_round_uses_what_the_last_one_left(make_setup: MakeSetup, monkeypatch: pytest.MonkeyPatch) -> None:
    setup = await make_setup()
    replayed: list[int] = []
    monkeypatch.setattr(pymarten.events.operations, "measure_fetch", lambda _, __, count: replayed.append(count))
    stream_id = await setup.start(10)
    for hop in range(6):
        async with setup.store.lightweight_session() as session:
            stream = await setup.fetch(session, stream_id, 10 + 2 * hop)
            assert (stream.aggregate, stream.current_version) == (tally(stream_id, 10 + hop, hop), 10 + 2 * hop)
            stream.append(A(), B())
            await session.save_changes()
    assert setup.cache.hits == 5
    assert replayed == ([0] * 6 if setup.is_inline else [10, 2, 2, 2, 2, 2])


@pytest.mark.baseline(
    f"{PATHS}.a_cache_hit_folds_onto_the_cached_aggregate",
    f"{LIVE}.a_cache_hit_folds_only_the_events_after_the_cached_version",
    f"{LIVE}.an_exclusive_fetch_uses_the_cache_too",
    f"{INLINE}.a_cache_hit_returns_the_same_aggregate_as_the_uncached_path",
    f"{INLINE}.cold_fetch_misses_and_seeds_the_cache_only_after_the_commit",
    f"{ASYNC}.cache_hit_folds_only_the_delta",
    f"{ASYNC}.cold_fetch_matches_the_uncached_aggregate_and_seeds_the_cache",
    f"{SESSION}.async_fetch_puts_nothing_in_the_cache_before_the_commit",
)
async def test_only_later_events_are_added(make_setup: MakeSetup) -> None:
    setup = await make_setup()
    stream_id = await setup.start(3)
    async with setup.store.lightweight_session() as session:
        stream = await setup.fetch(session, stream_id, 3)
        assert stream.aggregate == tally(stream_id, 3, 0)
        assert not setup.cache._entries
        stream.append(B())
        await session.save_changes()
    assert setup.entry().version == (4 if setup.is_inline else 3)
    assert setup.cache.hits == 0

    setup.replace(a=100)
    more = 0 if setup.is_inline else 2
    await setup.append(stream_id, *[A()] * more)
    async with setup.store.lightweight_session() as session:
        stream = await setup.fetch(session, stream_id, 4 + more)
        assert (stream.aggregate, stream.current_version) == (tally(stream_id, 100 + more, 1, 4 + more), 4 + more)
        assert setup.cache.hits == 1
        stream.append(A())
        await session.save_changes()
    left = setup.entry()
    # An inline projection starts from the stored document, so what was wrong in the cache does not get into that.
    assert (left.version, left.aggregate.a) == ((5, 4) if setup.is_inline else (6, 102))


@pytest.mark.baseline(
    f"{PATHS}.a_cache_ahead_of_the_stream_is_not_used",
    f"{LIVE}.a_cache_ahead_of_the_database_falls_back_to_the_uncached_path",
    f"{ASYNC}.cache_ahead_of_the_database_falls_back_to_the_uncached_path",
)
async def test_an_entry_ahead_of_the_stream_is_replaced(make_setup: MakeSetup) -> None:
    setup = await make_setup()
    stream_id = await setup.start(3)
    await setup.warm_up(stream_id, 3)
    setup.replace(a=100, version=99)
    async with setup.store.lightweight_session() as session:
        stream = await setup.fetch(session, stream_id, 4)
        assert (stream.aggregate, setup.cache.hits) == (tally(stream_id, 3, 1), 1)
        stream.append(A())
        await session.save_changes()
    assert setup.entry() == CachedAggregate(
        tally(stream_id, 4, 1) if setup.is_inline else tally(stream_id, 3, 1), 5 if setup.is_inline else 4
    )


@pytest.mark.baseline(
    f"{PATHS}.a_stale_entry_still_yields_the_correct_aggregate",
    f"{LIVE}.a_stale_entry_still_yields_the_correct_aggregate",
    f"{INLINE}.a_stale_entry_falls_back_to_the_database_rather_than_returning_it",
    f"{ASYNC}.stale_cache_entry_still_yields_the_correct_aggregate",
)
async def test_a_stale_entry(make_setup: MakeSetup) -> None:
    setup = await make_setup()
    stream_id = await setup.start(3)
    await setup.warm_up(stream_id, 3)
    await setup.append(stream_id, A(), B(), A())
    async with setup.store.lightweight_session() as session:
        stream = await setup.fetch(session, stream_id, 7)
        assert (stream.aggregate, stream.current_version, setup.cache.hits) == (tally(stream_id, 5, 2), 7, 1)


@pytest.mark.baseline(f"{PATHS}.the_expected_version_is_checked_against_the_stream_not_the_cache")
@pytest.mark.parametrize(
    "make_setup", list(itertools.product(("live", "inline", "async"), WITH_VERSION)), indirect=True, ids="-".join
)
async def test_the_expected_version_is_that_of_the_stream(make_setup: MakeSetup) -> None:
    setup = await make_setup()
    stream_id = await setup.start(3)
    await setup.warm_up(stream_id, 3)
    await setup.append(stream_id, A())
    async with setup.store.lightweight_session() as session:
        with pytest.raises(ConcurrencyError):
            await setup.fetch(session, stream_id, 4)
        stream = await setup.fetch(session, stream_id, 5)
        assert (stream.aggregate, stream.current_version) == (tally(stream_id, 4, 1), 5)


@pytest.mark.baseline(
    f"{LIVE}.optimistic_concurrency_still_fires_against_a_warm_cache",
    f"{ASYNC}.optimistic_concurrency_still_fires_against_a_warm_cache",
    f"{INLINE}.a_failed_commit_leaves_no_entry_behind",
    f"{SESSION}.a_failed_commit_writes_nothing_back",
)
async def test_a_failed_save_leaves_nothing(make_setup: MakeSetup) -> None:
    setup = await make_setup()
    stream_id = await setup.start(3)
    await setup.warm_up(stream_id, 3)
    async with setup.store.lightweight_session() as session:
        stream = await setup.fetch(session, stream_id, 4)
        stream.append(A())
        if "exclusive" in setup.path:
            session.events.start_stream(uuid4(), A())
            session.events.start_stream(await setup.start(1), A())  # This one exists.
            with pytest.raises(Exception, match="already exists"):
                await session.save_changes()
        else:
            await setup.append(stream_id, B())
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
    assert not setup.cache._entries


@pytest.mark.baseline(
    f"{PATHS}.cached_aggregates_do_not_cross_tenants",
    f"{LIVE}.cached_aggregates_do_not_leak_across_tenants",
    f"{ASYNC}.cached_aggregates_do_not_leak_across_tenants",
)
async def test_tenants_have_entries_of_their_own(make_setup: MakeSetup) -> None:
    setup = await make_setup(TenancyStyle.CONJOINED)
    stream_id, starts = uuid4(), {"one": 3, "two": 5}
    for tenant, count in starts.items():
        await setup.start(count, stream_id=stream_id, tenant=tenant)
    for round_, (tenant, count) in itertools.product(range(3), starts.items()):
        async with setup.store.lightweight_session(tenant=tenant) as session:
            stream = await setup.fetch(session, stream_id, count + round_)
            assert stream.aggregate == tally(stream_id, count, round_)
            stream.append(B())
            await session.save_changes()
    assert setup.cache.hits == 4
    assert sorted(key.tenant_id for key in setup.cache._entries) == ["one", "two"]


@pytest.mark.baseline(
    f"{PATHS}.an_archived_live_stream_is_not_served_from_the_cache",
    f"{PATHS}.a_tombstoned_stream_is_not_served_from_the_cache_in_a_batch",
    f"{LIVE}.an_archived_stream_is_not_served_from_the_cache",
    f"{LIVE}.a_tombstoned_stream_is_not_served_from_the_cache",
)
@pytest.mark.parametrize("how", ["archive_stream", "tombstone_stream"])
async def test_a_stream_that_is_gone(make_setup: MakeSetup, how: str) -> None:
    setup = await make_setup()
    stream_id = await setup.start(3)
    await setup.warm_up(stream_id, 3)
    setup.replace(a=100)
    async with setup.store.lightweight_session() as session:
        getattr(session.events, how)(stream_id)
        await session.save_changes()
    async with setup.store.lightweight_session() as session:
        stream = await setup.fetch(session, stream_id, 4 if how == "archive_stream" else 0)
        assert stream.current_version == (4 if how == "archive_stream" else 0)
        # The document of an inline projection stays, but not what the cache made of it.
        assert stream.aggregate is None or (setup.is_inline and stream.aggregate.a == 3)


@pytest.mark.baseline(f"{LIVE}.folding_this_sessions_own_events_in_session_does_not_reach_the_cache")
async def test_events_that_are_not_saved_stay_out_of_the_cache(make_setup: MakeSetup) -> None:
    setup = await make_setup()
    stream_id = await setup.start(3)
    for round_ in range(3):
        async with setup.store.identity_session() as session:
            stream = await setup.fetch(session, stream_id, 3 + round_)
            stream.append(A())
            latest = await session.events.project_latest(Tally, stream_id)
            assert latest is not None
            assert latest.a == 4 + round_
            await session.save_changes()
    async with setup.store.lightweight_session() as session:
        assert (await setup.fetch(session, stream_id, 6)).aggregate == tally(stream_id, 6, 0)


@pytest.mark.baseline(
    f"{INLINE}.two_sessions_racing_one_stream_leave_exactly_one_entry_at_the_winning_version",
    f"{INLINE}.entries_do_not_cross_between_sessions_committing_different_streams",
    f"{ASYNC}.take_is_exclusive_so_two_readers_cannot_share_one_mutable_instance",
)
async def test_two_sessions_at_once(make_setup: MakeSetup) -> None:
    setup = await make_setup()
    one, two = await setup.start(1), await setup.start(2)
    await setup.warm_up(one, 1)
    store = setup.store
    async with store.lightweight_session() as first, store.lightweight_session() as second:
        a = await setup.fetch(first, one, 2)
        other = await setup.fetch(second, two, 2)
        a.append(B())
        other.append(B())
        await first.save_changes()
        await second.save_changes()
    if "exclusive" not in setup.path:
        async with store.lightweight_session() as first, store.lightweight_session() as second:
            winner, loser = await setup.fetch(first, one, 3), await setup.fetch(second, one, 3)
            assert winner.aggregate == loser.aggregate == tally(one, 1, 2)
            assert winner.aggregate is not loser.aggregate
            winner.append(B())
            loser.append(B())
            await first.save_changes()
            with pytest.raises(ConcurrencyError):
                await second.save_changes()
    else:
        await setup.warm_up(one, 3)
    assert {key.stream_id: entry.aggregate for key, entry in setup.cache._entries.items()} == (
        {one: tally(one, 1, 3), two: tally(two, 2, 1)}
        if setup.is_inline
        else {one: tally(one, 1, 2), two: tally(two, 2, 0)}
    )
