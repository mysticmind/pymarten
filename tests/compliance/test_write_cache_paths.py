"""The write cache on every way to fetch an aggregate for writing. Ports a part of ``AggregateWriteCacheCompliance``."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack
from copy import deepcopy
from dataclasses import replace
from enum import Enum, auto
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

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
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "AggregateWriteCache"


class Ticked(BaseModel):
    pass


class Audited(BaseModel):
    """Changes nothing."""


class Closed(BaseModel):
    """The aggregate is gone after this event."""


class Tally(BaseModel):
    id: UUID
    ticks: int = 0

    def evolve(self, event: Ticked | Closed) -> Tally | None:
        if isinstance(event, Closed):
            return None
        self.ticks += 1
        return self


class Cache(RecentlyUsedAggregates):
    """Counts what is taken from it, and can do something in between."""

    def __init__(self) -> None:
        super().__init__(100)
        self.hits = 0
        self.keys: list[AggregateKey] = []
        self.meanwhile: Callable[[], None] | None = None

    def take(self, key: AggregateKey) -> CachedAggregate | None:
        if (meanwhile := self.meanwhile) is not None:
            self.meanwhile = None
            meanwhile()
        cached = super().take(key)
        self.hits += cached is not None
        return cached

    def store(self, key: AggregateKey, cached: CachedAggregate) -> None:
        self.keys.append(key)
        super().store(key, cached)

    def peek(self, stream: UUID) -> CachedAggregate | None:
        key = next((key for key in self._entries if key.stream_id == stream), None)
        return deepcopy(self._entries[key]) if key else None

    def replace(self, stream: UUID, ticks: int, *, version: int | None = None) -> None:
        """Put in something that nobody could get from the events, so that it shows whether it is used."""
        [key] = {key for key in self.keys if key.stream_id == stream}
        cached = self.take(key)
        assert cached is not None
        self.hits -= 1
        self.store(key, CachedAggregate(Tally(id=stream, ticks=ticks), version or cached.version))


class Way(Enum):
    PLAIN = auto()
    EXPECTED_VERSION = auto()
    EXCLUSIVE = auto()
    BATCHED = auto()
    BATCHED_EXPECTED_VERSION = auto()
    MANY = auto()

    async def fetch(self, session: Any, stream: UUID, version: int) -> Any:  # noqa: ANN401
        events = session.events
        match self:
            case Way.PLAIN:
                return await events.fetch_for_writing(Tally, stream)
            case Way.EXPECTED_VERSION:
                return await events.fetch_for_writing(Tally, stream, expected_version=version)
            case Way.EXCLUSIVE:
                return await events.fetch_for_exclusive_writing(Tally, stream)
            case Way.BATCHED:
                fetched, _ = await session.batch(
                    events.fetch_for_writing(Tally, stream), events.fetch_stream_state(stream)
                )
            case Way.BATCHED_EXPECTED_VERSION:
                fetched, _ = await session.batch(
                    events.fetch_for_writing(Tally, stream, expected_version=version), events.fetch_stream_state(stream)
                )
            case Way.MANY:
                [fetched] = await events.fetch_many_for_writing(Tally, [stream])
        return fetched


type OpenStore = Callable[..., Awaitable[tuple[DocumentStore, Cache]]]

every_way = pytest.mark.parametrize("way", Way, ids=lambda way: way.name.lower())
every_lifecycle = pytest.mark.parametrize("lifecycle", [None, *SnapshotLifecycle], ids=str)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(
            lifecycle: SnapshotLifecycle | None, tenancy: TenancyStyle = TenancyStyle.SINGLE
        ) -> tuple[DocumentStore, Cache]:
            cache = Cache()
            options = StoreOptions(
                schema=f"ways_{uuid4().hex}",
                auto_create=AutoCreate.CREATE_ONLY,
                aggregate_write_cache=cache,
                tenancy=tenancy,
            )
            store = DocumentStore(conninfo, options)
            store.events.register(Ticked, Audited, Closed)
            if lifecycle is not None:
                store.projections.snapshot(Tally, lifecycle)
            store.events.cache_for_writing(Tally)
            return await stack.enter_async_context(store), cache

        yield open_one


async def start(store: DocumentStore, ticks: int, *, tenant: str | None = None, stream: UUID | None = None) -> UUID:
    stream = stream or uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream, *(Ticked() for _ in range(ticks)))
        await session.save_changes()
    return stream


async def tick(store: DocumentStore, way: Way, stream: UUID, version: int, *, tenant: str | None = None) -> int:
    """How many ticks were fetched, before one more is saved."""
    async with store.lightweight_session(tenant=tenant) as session:
        fetched = await way.fetch(session, stream, version)
        assert fetched.starting_version == version
        found = fetched.aggregate.ticks
        fetched.append(Ticked())
        await session.save_changes()
    return found  # type: ignore[no-any-return]


async def append(store: DocumentStore, stream: UUID, *events: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()


@ports(SUITE, "each_hop_of_a_chain_starts_from_the_hop_before")
@every_way
@every_lifecycle
async def test_one_save_after_the_other(open_store: OpenStore, way: Way, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await start(store, 2)
    assert [await tick(store, way, stream, version) for version in range(2, 8)] == [2, 3, 4, 5, 6, 7]
    assert cache.hits == 5


@ports(SUITE, "a_cache_hit_is_folded_onto_the_cached_aggregate")
@every_way
@every_lifecycle
async def test_what_is_cached_is_used(open_store: OpenStore, way: Way, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await start(store, 3)
    await tick(store, way, stream, 3)
    before = cache.peek(stream)
    assert before is not None
    cache.replace(stream, 100)
    more = 0
    if lifecycle is not SnapshotLifecycle.INLINE:  # An inline one is only used if nothing was added since.
        more = 1
        await append(store, stream, Ticked())
    async with store.lightweight_session() as session:
        fetched = await way.fetch(session, stream, 4 + more)
    assert fetched.aggregate.ticks == 100 + (4 + more - before.version)


@ports(SUITE, "a_cache_ahead_of_the_stream_is_not_used", "a_stale_entry_still_yields_the_correct_aggregate")
@every_way
@every_lifecycle
async def test_what_is_wrong_or_old(open_store: OpenStore, way: Way, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await start(store, 3)
    await tick(store, way, stream, 3)
    await append(store, stream, Ticked(), Ticked())
    assert await tick(store, way, stream, 6) == 6
    cache.replace(stream, 100, version=50)
    assert await tick(store, way, stream, 7) == 7


@ports(SUITE, "the_expected_version_is_checked_against_the_stream_not_the_cache")
@pytest.mark.parametrize("way", [Way.EXPECTED_VERSION, Way.BATCHED_EXPECTED_VERSION])
@every_lifecycle
async def test_the_version_of_the_stream_counts(
    open_store: OpenStore, way: Way, lifecycle: SnapshotLifecycle | None
) -> None:
    store, cache = await open_store(lifecycle)
    stream = await start(store, 3)
    await tick(store, way, stream, 3)
    cache.replace(stream, 100, version=9)
    with pytest.raises(ConcurrencyError):
        await tick(store, way, stream, 9)
    assert await tick(store, way, stream, 4) == 4


@ports(SUITE, "an_archived_live_stream_is_not_served_from_the_cache")
@every_way
async def test_an_archived_stream(open_store: OpenStore, way: Way) -> None:
    store, cache = await open_store(None)
    stream = await start(store, 3)
    await tick(store, way, stream, 3)
    cache.replace(stream, 100, version=4)
    async with store.lightweight_session() as session:
        session.events.archive_stream(stream)
        await session.save_changes()
    async with store.lightweight_session() as session:
        fetched = await way.fetch(session, stream, 4)
        assert (fetched.starting_version, fetched.aggregate) == (4, None)


@ports(SUITE, "a_tombstoned_stream_is_not_served_from_the_cache")
@pytest.mark.parametrize("way", [Way.PLAIN, Way.BATCHED, Way.MANY])
@every_lifecycle
async def test_a_tombstoned_stream(open_store: OpenStore, way: Way, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await start(store, 3)
    await tick(store, way, stream, 3)
    cache.replace(stream, 100)
    async with store.lightweight_session() as session:
        session.events.tombstone_stream(stream)
        await session.save_changes()
    async with store.lightweight_session() as session:
        fetched = await way.fetch(session, stream, 0)
    assert fetched.starting_version == 0
    assert fetched.aggregate is None or fetched.aggregate.ticks < 100


@ports(SUITE, "fetch_many_for_writing_uses_each_streams_own_baseline")
@every_lifecycle
async def test_several_streams(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    streams = [await start(store, ticks) for ticks in (1, 2, 3)]
    for round_ in range(3):
        async with store.lightweight_session() as session:
            fetched = await session.events.fetch_many_for_writing(Tally, streams)
            ticks = [each.aggregate.ticks for each in fetched if each.aggregate is not None]
            assert ticks == [1 + round_, 2 + round_, 3 + round_]
            for each in fetched:
                each.append(Ticked())
            await session.save_changes()
    assert cache.hits == 6


@ports(SUITE, "cached_aggregates_do_not_cross_tenants")
@every_lifecycle
async def test_two_tenants(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle, TenancyStyle.CONJOINED)
    stream = await start(store, 1, tenant="red")
    await start(store, 5, tenant="blue", stream=stream)
    for round_ in range(3):
        assert await tick(store, Way.PLAIN, stream, 1 + round_, tenant="red") == 1 + round_
        assert await tick(store, Way.PLAIN, stream, 5 + round_, tenant="blue") == 5 + round_
    assert {key.tenant_id for key in cache.keys} == {"red", "blue"}
    assert cache.hits == 4


@ports(SUITE, "a_fetch_that_never_commits_writes_nothing_to_the_cache", "a_failed_commit_writes_nothing_back")
@every_lifecycle
async def test_without_a_save(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await start(store, 3)
    async with store.lightweight_session() as session:
        (await session.events.fetch_for_writing(Tally, stream)).append(Ticked())
    assert cache.keys == []
    async with store.lightweight_session() as session:
        loser = await session.events.fetch_for_writing(Tally, stream)
        await append(store, stream, Ticked())
        loser.append(Ticked(), Ticked())
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    assert cache.keys == []
    assert await tick(store, Way.PLAIN, stream, 4) == 4


@ports(SUITE, "a_commit_between_the_reads_is_not_folded_twice")
@pytest.mark.parametrize("cached", [False, True])
@every_lifecycle
async def test_a_save_during_a_fetch(
    open_store: OpenStore, conninfo: str, lifecycle: SnapshotLifecycle | None, *, cached: bool
) -> None:
    store, cache = await open_store(lifecycle)
    stream = await start(store, 3)
    version = 3
    if cached:
        await tick(store, Way.PLAIN, stream, 3)
        version = 4

    def save_elsewhere() -> None:
        async def save() -> None:
            async with DocumentStore(
                conninfo, replace(store.options, aggregate_write_cache=StoreOptions().aggregate_write_cache)
            ) as other:
                if lifecycle is not None:
                    other.projections.snapshot(Tally, lifecycle)
                await append(other, stream, Ticked())

        with ThreadPoolExecutor() as threads:
            threads.submit(asyncio.run, save()).result()

    # The cache is asked after the version of the stream was read, and before its events are.
    cache.meanwhile = save_elsewhere
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Tally, stream)
        assert cache.meanwhile is None
        assert fetched.aggregate is not None
        # Whichever of them it is, the aggregate is that of the version.
        assert fetched.aggregate.ticks == fetched.starting_version
        await session.save_changes()
    assert await tick(store, Way.PLAIN, stream, version + 1) == version + 1


@ports(SUITE, "reading_back_after_an_append_does_not_double_count_the_next_fetch_for_writing")
@pytest.mark.parametrize("project", [False, True])
@every_lifecycle
async def test_reading_back(open_store: OpenStore, lifecycle: SnapshotLifecycle | None, *, project: bool) -> None:
    store, cache = await open_store(lifecycle)
    stream = await start(store, 1)
    for version in (1, 2, 3):
        async with store.lightweight_session() as session:
            fetched = await session.events.fetch_for_writing(Tally, stream)
            assert fetched.aggregate is not None
            assert (fetched.aggregate.ticks, fetched.starting_version) == (version, version)
            fetched.append(Ticked())
            read = session.events.project_latest if project else session.events.fetch_latest
            back = await read(Tally, stream)
            assert back is not None
            assert back.ticks == version + project
            await session.save_changes()
    assert cache.hits == 2


@ports(SUITE, "an_append_the_inline_projection_ignores_keeps_the_cached_aggregate")
@every_lifecycle
async def test_an_event_that_changes_nothing(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, cache = await open_store(lifecycle)
    stream = await start(store, 1)
    await tick(store, Way.PLAIN, stream, 1)
    async with store.lightweight_session() as session:
        (await session.events.fetch_for_writing(Tally, stream)).append(Audited())
        await session.save_changes()
    assert cache.peek(stream) is not None
    hits = cache.hits
    assert await tick(store, Way.PLAIN, stream, 3) == 2
    assert cache.hits == hits + 1
    assert await tick(store, Way.PLAIN, stream, 4) == 3


@ports(SUITE, "an_inline_projection_that_deletes_the_aggregate_is_not_served_from_the_cache")
@every_lifecycle
async def test_an_event_that_ends_the_aggregate(open_store: OpenStore, lifecycle: SnapshotLifecycle | None) -> None:
    store, _ = await open_store(lifecycle)
    stream = await start(store, 1)
    await tick(store, Way.PLAIN, stream, 1)
    async with store.lightweight_session() as session:
        (await session.events.fetch_for_writing(Tally, stream)).append(Closed())
        await session.save_changes()
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Tally, stream)
        assert (fetched.starting_version, fetched.aggregate) == (3, None)
        if lifecycle is SnapshotLifecycle.INLINE:
            assert await session.load(Tally, stream) is None
