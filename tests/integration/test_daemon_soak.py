"""A daemon that runs while many sessions save, some of them fail, and it is stopped or loses its connections."""

import asyncio
import itertools
import random
import time
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import timedelta
from typing import Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeListener,
    ChangeSet,
    DaemonMode,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    EventRange,
    MultiStreamProjection,
    ProjectionLifecycle,
    ProjectionsBehindError,
    SnapshotLifecycle,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TagStorage,
    TenancyStyle,
    applies,
    projects,
)
from tests.database import MartenDatabases

QUICK = DaemonOptions(
    fast_polling=timedelta(milliseconds=20),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=300),
    park_failures=False,
)
SOON = timedelta(seconds=60)
DAEMON = "DaemonTests.basic_functionality"
AGGREGATES = "DaemonTests.build_aggregate_projection"


class Opened(BaseModel):
    region: str


class Moved(BaseModel):
    amount: int
    region: str


class Closed(BaseModel):
    pass


class Balance(BaseModel, frozen=True):
    id: UUID
    region: str
    amount: int = 0
    versions: tuple[int, ...] = ()

    @classmethod
    def evolve(cls, state: Balance | None, event: Event[Opened | Moved | Closed]) -> Balance | None:
        match event.data:
            case Opened(region=region):
                return cls(id=UUID(str(event.stream_id)), region=region, versions=(event.version,))
            case Moved(amount=amount) if state is not None:
                versions = (*state.versions, event.version)
                return state.model_copy(update={"amount": state.amount + amount, "versions": versions})
            case _:
                return None


class Region(BaseModel):
    id: str
    amount: int = 0
    sequences: list[int] = []


class Regions(MultiStreamProjection[Region]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Moved, lambda event: event.region)

    @applies
    def on_moved(self, event: Event[Moved], region: Region) -> None:
        region.amount += event.data.amount
        region.sequences.append(event.sequence)


class Entry(BaseModel):
    id: UUID
    amount: int


class Entries(EventProjection):
    @projects
    def on_moved(self, event: Event[Moved]) -> Entry:
        return Entry(id=event.id, amount=event.data.amount)


class Seen(BaseModel):
    id: UUID
    sequence: int


class Feed(Subscription):
    async def process_events(self, page: EventRange, _: SubscriptionController, session: SubscriptionSession) -> None:
        # A second time would be an error, because `insert` needs a new id.
        session.insert(*[Seen(id=event.id, sequence=event.sequence) for event in page.events])


class Bank:
    """Accounts that many tasks use at once, and what should come of it."""

    def __init__(self, conninfo: str, store: DocumentStore) -> None:
        self.conninfo, self.store = conninfo, store
        self.tenants = ("a", "b") if store.options.tenancy is TenancyStyle.CONJOINED else (None,)
        self.accounts: dict[tuple[str | None, UUID], tuple[str, list[Moved], bool]] = {}

    async def work(self, seed: int, saves: int = 12) -> None:
        dice = random.Random(seed)  # noqa: S311
        mine: list[tuple[str | None, UUID]] = []
        for _ in range(saves):
            tenant = dice.choice(self.tenants)
            async with self.store.lightweight_session(tenant=tenant) as session:
                own = [account for account in mine if account[0] == tenant and not self.accounts[account][2]]
                region = dice.choice(["north", "south", "east"])
                moves = [Moved(amount=dice.randint(-50, 50), region=region) for _ in range(dice.randint(1, 4))]
                closes = bool(own) and dice.random() < 0.2
                if own:
                    account = dice.choice(own)
                    session.events.append(account[1], *moves, *([Closed()] if closes else []))
                else:
                    account = (tenant, uuid4())
                    session.events.start_stream(account[1], Opened(region=region), *moves, aggregate=Balance)
                if dice.random() < 0.15:
                    # Takes sequence numbers, and never uses them.
                    session.insert(Entry(id=UUID(int=1), amount=0), Entry(id=UUID(int=1), amount=0))
                    with pytest.raises(Exception, match="exists"):
                        await session.save_changes()
                    continue
                await session.save_changes()
            if own:
                region, before, _ = self.accounts[account]
                self.accounts[account] = region, before + moves, closes
            else:
                mine.append(account)
                self.accounts[account] = region, moves, False
            await asyncio.sleep(dice.random() / 100)

    async def check(self) -> None:
        for tenant in self.tenants:
            accounts = {id_: rest for (owner, id_), rest in self.accounts.items() if owner == tenant}
            moves = [move for _, each, _ in accounts.values() for move in each]
            async with self.store.query_session(tenant=tenant) as session:
                balances = {balance.id: balance for balance in await session.query(Balance).to_list()}
                assert balances == {
                    id_: Balance(
                        id=id_,
                        region=region,
                        amount=sum(move.amount for move in each),
                        versions=tuple(range(1, len(each) + 2)),
                    )
                    for id_, (region, each, closed) in accounts.items()
                    if not closed
                }
                totals: Counter[str] = Counter()
                for move in moves:
                    totals[move.region] += move.amount
                regions = await session.query(Region).to_list()
                assert {region.id: region.amount for region in regions} == totals
                assert all(region.sequences == sorted(set(region.sequences)) for region in regions)
                assert sum(len(region.sequences) for region in regions) == len(moves)
                assert sorted(entry.amount for entry in await session.query(Entry).to_list()) == sorted(
                    move.amount for move in moves
                )

    def seen(self) -> tuple[int, int]:
        """How many events the subscription has received, and how many there are."""
        with psycopg.connect(self.conninfo) as connection:
            [row] = connection.execute(
                "select (select count(*) from mt_doc_seen), (select count(*) from mt_events)"
            ).fetchall()
        return row

    def cut_connections(self) -> None:
        with psycopg.connect(self.conninfo, autocommit=True) as connection:
            connection.execute(
                "select pg_terminate_backend(pid) from pg_stat_activity"
                " where datname = current_database() and pid <> pg_backend_pid() and query ilike '%progression%'"
            )


type OpenBank = Callable[..., Awaitable[Bank]]


@pytest.fixture
async def open_bank(marten_databases: MartenDatabases) -> AsyncIterator[OpenBank]:
    async with AsyncExitStack[Any]() as stack:

        async def create(tenancy: TenancyStyle, *, partitioned: bool = False, archived: bool = False) -> Bank:
            options = StoreOptions(
                auto_create=AutoCreate.CREATE_OR_UPDATE,
                tenancy=tenancy,
                partition_events_by_tenant=partitioned,
                partition_archived_streams=archived,
                tag_storage=TagStorage.TABLES,
            )
            conninfo = marten_databases.new(None)
            store = DocumentStore(conninfo, options)
            store.events.register(Opened, Moved, Closed)
            store.projections.snapshot(Balance, SnapshotLifecycle.ASYNC)
            store.projections.add(Regions(), ProjectionLifecycle.ASYNC)
            store.projections.add(Entries(), ProjectionLifecycle.ASYNC)
            store.projections.subscribe(Feed())
            await stack.enter_async_context(store)
            await store.storage.apply_all_configured_changes_to_database()
            if partitioned:
                await store.storage.add_tenants(["a", "b"])
            return Bank(conninfo, store)

        yield create


SCHEMAS = {
    "single": (TenancyStyle.SINGLE, False, False),
    "conjoined": (TenancyStyle.CONJOINED, False, False),
    "archived": (TenancyStyle.SINGLE, False, True),
    "by-tenant": (TenancyStyle.CONJOINED, True, False),
}


@pytest.mark.baseline(
    f"{DAEMON}.start_stop_and_restart_a_new_daemon",
    f"{DAEMON}.publish_multi_threaded",
    f"{AGGREGATES}.rebuild_the_projection_without_custom_name",
    "DaemonTests.multi_stream_projections.events_applied_in_sequence_across_streams",
)
@pytest.mark.parametrize("trouble", ["none", "restart", "two daemons", "lost connections"])
@pytest.mark.parametrize("schema", SCHEMAS)
async def test_every_event_is_applied_once_and_in_order(open_bank: OpenBank, schema: str, trouble: str) -> None:
    tenancy, partitioned, archived = SCHEMAS[schema]
    bank = await open_bank(tenancy, partitioned=partitioned, archived=archived)
    seeds = itertools.count(sum(map(ord, schema + trouble)))

    async def work() -> None:
        async with asyncio.TaskGroup() as tasks:
            for _ in range(6):
                tasks.create_task(bank.work(next(seeds)))

    async def disturb() -> None:
        for _ in range(4):
            await asyncio.sleep(0.08)
            if trouble == "lost connections":
                await asyncio.to_thread(bank.cut_connections)

    if trouble == "restart":
        for _ in range(3):
            working = asyncio.create_task(work())
            async with bank.store.projection_daemon(QUICK):
                await asyncio.sleep(0.15)
            await working
    async with AsyncExitStack[Any]() as stack:
        for _ in range(2 if trouble == "two daemons" else 1):
            await stack.enter_async_context(bank.store.projection_daemon(QUICK))
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(work())
            tasks.create_task(disturb())
        await bank.store.wait_for_non_stale_projection_data(SOON)
        await bank.check()
    received, stored = bank.seen()
    assert received == stored > 0

    daemon = bank.store.projection_daemon(QUICK)
    for projection in (Balance, Regions, Entries):
        await daemon.rebuild(projection)
    await bank.check()


# Starting and stopping

LIFECYCLE = "DaemonTests.daemon_lifecycle_regressions"
WAITS_FOR_WORK = -568490066


@pytest.mark.baseline(
    f"{LIFECYCLE}.an_unregistered_pass_lock_session_holds_the_daemon_behind_a_dead_gap",
    f"{LIFECYCLE}.a_registered_pass_lock_session_does_not_hold_the_daemon_behind_a_dead_gap",
    f"{LIFECYCLE}.a_registered_lock_holder_that_has_written_still_holds_the_gap",
)
@pytest.mark.parametrize(
    ("known", "writes", "goes_on"), [(False, False, False), (True, False, True), (True, True, False)]
)
async def test_holders_of_unrelated_locks(open_bank: OpenBank, *, known: bool, writes: bool, goes_on: bool) -> None:
    bank = await open_bank(TenancyStyle.SINGLE)
    await bank.work(1, saves=1)
    options = replace(QUICK, unrelated_locks=frozenset({WAITS_FOR_WORK} if known else ()))
    with psycopg.connect(bank.conninfo) as other:
        # It uses something first, because a session that did nothing since before the gap cannot matter anyway.
        other.execute("select pg_advisory_xact_lock(%s)", (WAITS_FOR_WORK,))
        with psycopg.connect(bank.conninfo) as lost:
            lost.execute("select nextval('mt_events_sequence')")
        other.execute("select 1")
        if writes:
            other.execute("create table unrelated ()")
        await bank.work(2, saves=1)
        async with bank.store.projection_daemon(options):
            if goes_on:
                await bank.store.wait_for_non_stale_projection_data(SOON)
                await bank.check()
            else:
                with pytest.raises(ProjectionsBehindError):
                    await bank.store.wait_for_non_stale_projection_data(timedelta(seconds=2))
                other.rollback()
                await bank.store.wait_for_non_stale_projection_data(SOON)
                await bank.check()


@pytest.mark.baseline(
    f"{LIFECYCLE}.stopping_the_coordinator_twice_is_quiet_and_safe",
    f"{LIFECYCLE}.daemon_accessors_after_stop_hand_back_fresh_daemons",
    f"{LIFECYCLE}.stopping_a_hotcold_coordinator_releases_its_locks_promptly",
    f"{DAEMON}.can_build_it_out_with_no_custom_logging",
)
@pytest.mark.parametrize("mode", list(DaemonMode))
async def test_stopping_is_quick_and_quiet(
    open_bank: OpenBank, caplog: pytest.LogCaptureFixture, mode: DaemonMode
) -> None:
    bank = await open_bank(TenancyStyle.SINGLE)
    for number in range(12):
        another = type(f"Entries{number}", (Entries,), {})
        bank.store.projections.add(another(), ProjectionLifecycle.ASYNC)
    options = replace(QUICK, mode=mode)
    held = "select count(*) from pg_locks where locktype = 'advisory' and granted"
    for seed in range(5):
        daemon = bank.store.projection_daemon(options)
        await daemon.start()
        await bank.work(seed, saves=3)
        start = time.perf_counter()
        await daemon.stop()
        await daemon.stop()
        assert time.perf_counter() - start < 2
        assert daemon.running == []
        with psycopg.connect(bank.conninfo) as connection:
            assert connection.execute(held).fetchone() == (0,)
    await bank.store.projection_daemon(options).catch_up()
    await bank.check()
    assert [record.message for record in caplog.records if record.levelname in ("WARNING", "ERROR")] == []


@pytest.mark.baseline(
    f"{DAEMON}.can_listen_for_commits_in_daemon",
    f"{DAEMON}.listeners_are_not_active_in_rebuilds",
    f"{DAEMON}.publish_single_file",
)
async def test_listeners_hear_nothing_of_rebuilds(marten_databases: MartenDatabases) -> None:
    heard: list[tuple[str, int]] = []

    class Listener(ChangeListener):
        @override
        async def before_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            heard.append(("before", len(changes.updated) + len(changes.inserted)))

        @override
        async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            heard.append(("after", len(changes.updated) + len(changes.inserted)))

    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, async_listeners=(Listener(),))
    async with DocumentStore(marten_databases.new(None), options) as store:
        store.projections.add(Entries(), ProjectionLifecycle.ASYNC)
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), Moved(amount=1, region="north"), Moved(amount=2, region="south"))
            await session.save_changes()
        assert heard == []
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        assert heard == [("before", 2), ("after", 2)]
        await daemon.rebuild(Entries)
        assert len(heard) == 2
        statistics = await store.fetch_event_store_statistics()
        assert (statistics.event_count, statistics.stream_count) == (2, 1)
