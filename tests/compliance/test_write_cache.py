"""Aggregates that are kept in memory for writing, ported from ``AggregateWriteCacheCompliance``."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from copy import deepcopy
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AggregateKey,
    AutoCreate,
    CachedAggregate,
    ConcurrencyError,
    DocumentStore,
    RecentlyUsedAggregates,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
    fields,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "AggregateWriteCache"


class LedgerStarted(BaseModel):
    owner: str


class AmountPosted(BaseModel):
    amount: int


class Ledger(BaseModel):
    id: UUID
    owner: str = ""
    balance: int = 0
    version: int = 0

    @applies
    def start(self, event: LedgerStarted) -> None:
        self.owner = event.owner

    @applies
    def post(self, event: AmountPosted) -> None:
        self.balance += event.amount


class RecordingCache(RecentlyUsedAggregates):
    def __init__(self) -> None:
        super().__init__(100)
        self.taken: list[AggregateKey] = []
        self.stored: list[AggregateKey] = []
        self.hits = 0

    def take(self, key: AggregateKey) -> CachedAggregate | None:
        self.taken.append(key)
        cached = super().take(key)
        self.hits += cached is not None
        return cached

    def store(self, key: AggregateKey, cached: CachedAggregate) -> None:
        self.stored.append(key)
        super().store(key, cached)

    def peek(self, key: AggregateKey) -> CachedAggregate | None:
        return deepcopy(self._entries.get(key))


type OpenStore = Callable[[SnapshotLifecycle | None], Awaitable[tuple[DocumentStore, RecordingCache]]]


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(lifecycle: SnapshotLifecycle | None) -> tuple[DocumentStore, RecordingCache]:
            cache = RecordingCache()
            options = StoreOptions(
                schema=f"cache_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY, aggregate_write_cache=cache
            )
            store = DocumentStore(marten_databases.empty(), options)
            store.events.register(LedgerStarted, AmountPosted)
            if lifecycle is not None:
                store.projections.snapshot(Ledger, lifecycle)
            store.events.cache_for_writing(Ledger)
            return await stack.enter_async_context(store), cache

        yield open_one


every_lifecycle = pytest.mark.parametrize("lifecycle", [None, *SnapshotLifecycle], ids=str)


async def open_ledger(store: DocumentStore, *amounts: int) -> UUID:
    async with store.lightweight_session() as session:
        stream = session.events.start_stream(None, LedgerStarted(owner="Hilda"), *map(posted, amounts))
        await session.save_changes()
    assert isinstance(stream, UUID)
    return stream


def posted(amount: int) -> AmountPosted:
    return AmountPosted(amount=amount)


async def post(store: DocumentStore, stream: UUID, amount: int) -> None:
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Ledger, stream)
        fetched.append(posted(amount))
        await session.save_changes()


async def fetch_only(store: DocumentStore, stream: UUID) -> None:
    async with store.lightweight_session() as session:
        await session.events.fetch_for_writing(Ledger, stream)
        await session.save_changes()


async def state(store: DocumentStore, stream: UUID) -> tuple[int, int, int]:
    """The balance, the version in the aggregate, and that of the stream."""
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Ledger, stream)
        assert fetched.aggregate is not None
        assert fetched.aggregate.owner == "Hilda"
        return fetched.aggregate.balance, fetched.aggregate.version, fetched.starting_version


@ports(
    SUITE,
    "the_cache_is_actually_consulted_when_a_type_opts_in",
    "the_stored_key_identifies_the_aggregate_it_came_from",
    "a_cache_hit_returns_the_state_a_cold_fetch_would_have",
    "an_async_snapshotted_aggregate_is_cached_too",
)
@every_lifecycle
async def test_the_second_fetch_uses_the_cache(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await open_ledger(store, 100)
    await post(store, stream, 10)
    [key] = cache.stored
    assert (key.aggregate_type, key.tenant_id, key.stream_id) == (Ledger, "*DEFAULT*", stream)
    assert key.store.endswith(store.options.schema)
    assert cache.hits == 0
    assert await state(store, stream) == (110, 3, 3)
    assert cache.hits == 1


@every_lifecycle
async def test_really_uses_what_is_in_the_cache(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await open_ledger(store, 100)
    await post(store, stream, 10)
    [key] = cache.stored
    cached = cache.peek(key)
    assert cached is not None
    # An inline snapshot is only of use if it is current. Of others, only later events are read.
    expected = 3 if lifecycle is SnapshotLifecycle.INLINE else 2
    assert (cached.version, cached.aggregate.version) == (expected, expected)
    cached.aggregate.balance += 1000
    cache.store(key, cached)
    assert await state(store, stream) == (1110, 3, 3)


@ports(SUITE, "a_type_that_did_not_opt_in_is_never_cached")
@pytest.mark.baseline(
    "EventSourcingTests.caching_live_aggregates_for_writing.caching_is_off_unless_the_aggregate_type_opts_in",
    "EventSourcingTests.caching_async_aggregates_for_writing.caching_is_off_unless_the_aggregate_type_opts_in",
)
async def test_other_types_are_not_cached(marten_databases: MartenDatabases) -> None:
    cache = RecordingCache()
    options = StoreOptions(aggregate_write_cache=cache)
    async with DocumentStore(marten_databases.for_options(options), options) as store:
        stream = await open_ledger(store, 100)
        await post(store, stream, 10)
        assert await state(store, stream) == (110, 3, 3)
    assert not cache.taken
    assert not cache.stored


@ports(SUITE, "two_streams_of_the_same_type_get_their_own_entries")
async def test_streams_have_entries_of_their_own(open_store: OpenStore) -> None:
    store, cache = await open_store(SnapshotLifecycle.INLINE)
    first, second = await open_ledger(store, 100), await open_ledger(store, 7)
    async with store.lightweight_session() as session:
        for stream in await session.events.fetch_many_for_writing(Ledger, [first, second]):
            stream.append(posted(1))
        await session.save_changes()
    assert (await state(store, second))[0] == 8
    assert (await state(store, first))[0] == 101
    assert cache.hits == 2


@ports(
    SUITE,
    "a_cached_baseline_still_sees_events_appended_by_someone_else",
    "an_async_cached_baseline_folds_the_delta_after_it",
)
@every_lifecycle
async def test_sees_the_events_of_others(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, _ = await open_store(lifecycle)
    stream = await open_ledger(store, 100)
    await post(store, stream, 10)
    async with store.lightweight_session() as session:
        session.events.append(stream, posted(25), posted(5))
        await session.save_changes()
    assert await state(store, stream) == (140, 5, 5)


@ports(
    SUITE,
    "a_cached_baseline_ahead_of_the_stream_heals_itself",
    "an_evicted_entry_falls_back_to_a_correct_uncached_fetch",
)
@every_lifecycle
async def test_does_not_use_what_cannot_be_right(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await open_ledger(store, 100)
    await post(store, stream, 10)
    wrong = Ledger(id=stream, owner="Hilda", balance=9999, version=500)
    cache.store(cache.stored[0], CachedAggregate(wrong, 500))
    assert await state(store, stream) == (110, 3, 3)
    assert await state(store, stream) == (110, 3, 3)
    cache.clear()
    assert await state(store, stream) == (110, 3, 3)


@ports(
    SUITE,
    "a_cached_baseline_cannot_suppress_a_concurrency_exception",
    "a_stale_expected_version_still_fails_against_a_warm_cache",
    "a_failed_commit_leaves_no_poisoned_entry_behind",
    "an_async_cached_baseline_cannot_suppress_a_concurrency_exception",
)
@every_lifecycle
async def test_conflicts_are_still_found(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, _ = await open_store(lifecycle)
    stream = await open_ledger(store, 100)
    await post(store, stream, 10)
    async with store.lightweight_session() as first, store.lightweight_session() as second:
        winner = await first.events.fetch_for_writing(Ledger, stream, expected_version=3)
        loser = await second.events.fetch_for_writing(Ledger, stream, expected_version=3)
        winner.append(posted(1))
        await first.save_changes()
        loser.append(posted(500))
        with pytest.raises(ConcurrencyError):
            await second.save_changes()
        with pytest.raises(ConcurrencyError):
            await second.events.fetch_for_writing(Ledger, stream, expected_version=99)
    assert await state(store, stream) == (111, 4, 4)


@every_lifecycle
async def test_changes_by_the_caller_do_not_get_into_the_cache(
    open_store: OpenStore, lifecycle: SnapshotLifecycle | None
) -> None:
    store, cache = await open_store(lifecycle)
    stream = await open_ledger(store, 100)
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Ledger, stream)
        assert fetched.aggregate is not None
        fetched.aggregate.balance = -1
        fetched.append(posted(10))
        await session.save_changes()
        fetched.aggregate.balance = -2
    assert cache.stored
    assert await state(store, stream) == (110, 3, 3)
    assert cache.hits == 1


@every_lifecycle
async def test_forgets_streams_that_are_gone(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await open_ledger(store, 100)
    await post(store, stream, 10)
    async with store.lightweight_session() as session:
        session.events.tombstone_stream(stream)
        session.delete(Ledger, stream)
        await session.save_changes()
        assert (await session.events.fetch_for_writing(Ledger, stream)).aggregate is None
    async with store.lightweight_session() as session:
        session.events.start_stream(stream, LedgerStarted(owner="Hilda"), *[posted(1)] * 4)
        await session.save_changes()
    assert await state(store, stream) == (4, 5, 5)
    assert cache.hits == 1


async def test_does_not_use_the_cache_for_archived_streams(open_store: OpenStore) -> None:
    store, cache = await open_store(None)
    stream = await open_ledger(store, 100)
    await fetch_only(store, stream)
    async with store.lightweight_session() as session:
        session.events.archive_stream(stream)
        await session.save_changes()
        assert (await session.events.fetch_for_writing(Ledger, stream)).aggregate is None
        await session.save_changes()
    assert (len(cache.stored), cache.hits) == (1, 1)


@every_lifecycle
async def test_forgets_everything_if_events_are_rewritten(
    open_store: OpenStore, lifecycle: SnapshotLifecycle | None
) -> None:
    store, cache = await open_store(lifecycle)
    stream = await open_ledger(store, 100)
    await post(store, stream, 10)
    async with store.lightweight_session() as session:
        event = (await session.events.fetch_stream(stream))[1]
        session.events.overwrite_event(replace(event, data=posted(200)))
        await session.save_changes()
        assert cache.peek(cache.stored[0]) is None
    if lifecycle is not None:
        await post(store, stream, 1)
        await store.projection_daemon().rebuild(Ledger)
        assert cache.peek(cache.stored[0]) is None
        assert (await state(store, stream))[0] == 211
    else:
        assert (await state(store, stream))[0] == 210


async def test_forgets_everything_when_the_database_is_emptied_or_one_stream_rebuilt(open_store: OpenStore) -> None:
    store, cache = await open_store(SnapshotLifecycle.INLINE)
    stream = await open_ledger(store, 100)
    await post(store, stream, 10)
    await store.rebuild_single_stream(Ledger, stream)
    assert cache.peek(cache.stored[0]) is None
    await post(store, stream, 10)
    assert cache.peek(cache.stored[0]) is not None
    await store.clean.delete_all_documents()
    assert cache.peek(cache.stored[0]) is None


async def test_snapshots_changed_in_the_same_save_are_not_mistaken(open_store: OpenStore) -> None:
    store, cache = await open_store(SnapshotLifecycle.INLINE)
    stream, ledger = await open_ledger(store, 100), fields(Ledger)
    async with store.lightweight_session() as session:
        await session.events.fetch_for_writing(Ledger, stream)
        session.patch(Ledger, stream).set(ledger.balance, 5)
        await session.save_changes()
    await fetch_only(store, stream)
    assert not cache.stored
    assert (await state(store, stream))[0] == 5
    stream = await open_ledger(store, 100)
    async with store.lightweight_session() as session:
        await session.events.fetch_for_writing(Ledger, stream)
        session.delete(Ledger, stream)
        await session.save_changes()
    assert not cache.stored


class LedgerId(RootModel[UUID]):
    pass


class TypedLedger(BaseModel):
    id: LedgerId
    balance: int = 0

    @applies
    def post(self, event: AmountPosted) -> None:
        self.balance += event.amount


async def test_caches_aggregates_of_each_tenant_and_with_typed_ids(marten_databases: MartenDatabases) -> None:
    cache = RecordingCache()
    options = StoreOptions(
        schema=f"cache_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_ONLY,
        aggregate_write_cache=cache,
        tenancy=TenancyStyle.CONJOINED,
    )
    store = DocumentStore(marten_databases.empty(), options)
    store.projections.snapshot(TypedLedger, SnapshotLifecycle.INLINE)
    store.events.cache_for_writing(TypedLedger)
    stream = uuid4()
    async with store:
        for round_ in range(3):
            async with store.lightweight_session(tenant="a") as session:
                for tenant, amount in (("a", 1), ("b", 10)):
                    nested = session if tenant == "a" else session.for_tenant(tenant)
                    fetched = await nested.events.fetch_for_writing(TypedLedger, stream)
                    balance = fetched.aggregate.balance if fetched.aggregate else 0
                    assert balance == round_ * amount
                    fetched.append(posted(amount))
                await session.save_changes()
            # The first time there was no aggregate to keep.
            assert len(cache.stored) == 2 * round_
    assert cache.hits == 2


async def test_an_older_state_does_not_replace_a_newer_one() -> None:
    cache = RecentlyUsedAggregates(2)
    keys = [AggregateKey(Ledger, "", "", str(i)) for i in range(3)]
    cache.store(keys[0], CachedAggregate("new", 7))
    cache.store(keys[0], CachedAggregate("old", 5))
    assert cache.take(keys[0]) == CachedAggregate("new", 7)
    assert cache.take(keys[0]) is None
    for key in (keys[0], keys[1], keys[0], keys[2]):
        cache.store(key, CachedAggregate("new", 7))
    assert [cache.take(key) is not None for key in keys] == [True, False, True]
    with pytest.raises(ValueError, match="at least one"):
        RecentlyUsedAggregates(0)
