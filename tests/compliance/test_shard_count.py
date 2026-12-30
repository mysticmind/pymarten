"""Ports ``ShardCountCompliance``: a projection whose streams are shared among several shards."""

import asyncio
from collections.abc import Sequence
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonMode,
    DaemonOptions,
    DocumentStore,
    Event,
    EventProjection,
    MultiStreamProjection,
    ParkedOutcome,
    ProjectionDaemon,
    ProjectionLifecycle,
    RebuildIncompleteError,
    ShardCountError,
    SingleStreamProjection,
    SnapshotLifecycle,
    StartFrom,
    StoreOptions,
    StreamIdentity,
    applies,
    projects,
)
from pymarten.events.shards import SliceRange, slice_of
from tests.compliance.test_daemon import QUICK, SOON, Database, database  # noqa: F401
from tests.database import MartenDatabases

SUITE = "ShardCountCompliance"
ASYNC = ProjectionLifecycle.ASYNC
REBUILD_FENCE = 2**63 - 2
CREATING = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
POISONED: set[UUID] = set()


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{SUITE}.{name}" for name in names))


class Ticked(BaseModel):
    pass


class Tower(BaseModel):
    id: UUID
    ticks: list[int] = []


class Towers(SingleStreamProjection[Tower]):
    shard_count = 4

    @applies
    def on_ticked(self, event: Event[Ticked], tower: Tower) -> None:
        if tower.id in POISONED:
            raise ValueError("poisoned")
        tower.ticks.append(event.sequence)


class NamedTower(BaseModel):
    id: str
    ticks: list[int] = []

    @applies
    def on_ticked(self, event: Event[Ticked]) -> None:
        self.ticks.append(event.sequence)


class Balance(BaseModel):
    id: UUID
    amount: int = 0


class Balances(MultiStreamProjection[Balance]):
    shard_count = 4

    def __init__(self) -> None:
        super().__init__()
        self.identity_from_stream(Ticked)

    @applies
    def on_ticked(self, _: Ticked, balance: Balance) -> None:
        balance.amount += 1


def open_store(database: Database, *projections: SingleStreamProjection[Tower]) -> DocumentStore:  # noqa: F811
    store = DocumentStore(database.conninfo, CREATING)
    for projection in projections or (Towers(),):
        store.projections.add(projection, ASYNC)
    return store


def stream_in(slices: SliceRange) -> UUID:
    while True:
        if slices.first <= slice_of(stream := uuid4()) <= slices.last:
            return stream


ONE_EACH = SliceRange.all(4)


async def tick(store: DocumentStore, *streams: UUID | str, times: int = 1) -> None:
    async with store.lightweight_session() as session:
        for stream in streams:
            session.events.append(stream, *[Ticked() for _ in range(times)])
        await session.save_changes()


async def check_all_applied_once(store: DocumentStore, streams: Sequence[UUID]) -> None:
    async with store.query_session() as session:
        for stream in streams:
            tower = await session.load(Tower, stream)
            assert tower is not None, slice_of(stream)
            assert tower.ticks == [event.sequence for event in await session.events.fetch_stream(stream)]


async def settled(daemon: ProjectionDaemon) -> None:
    await daemon.catch_up(SOON)


async def note_progress(store: DocumentStore, database: Database, name: str, position: int = 1) -> None:  # noqa: F811
    await store.projection_progress()  # creates the tables
    database.run("insert into mt_event_progression (name, last_seq_id) values (%s, %s)", name, position)


@ports("the_shards_are_ranges_of_the_slices")
def test_slices() -> None:
    known: dict[UUID | str, int] = {
        UUID(int=0): 221,
        UUID("01234567-89ab-cdef-0123-456789abcdef"): 136,
        UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff"): 968,
        "order-1": 46,
        "back\\slash": 82,
        "東京": 76,
    }
    assert {stream: slice_of(stream) for stream in known} == known
    assert [each.key for each in SliceRange.all(4)] == ["0000-0255", "0256-0511", "0512-0767", "0768-1023"]


@pytest.mark.parametrize("count", [2, 4, 64, 256, 512, 1024])
def test_postgresql_finds_the_same_slices(database: Database, count: int) -> None:  # noqa: F811
    streams = [uuid4() for _ in range(40)]
    for is_uuid, ids in ((True, streams), (False, [f"tür-{each}" for each in streams])):
        for stream in ids:
            chosen = SliceRange.of(stream, count)
            for each in {chosen, *SliceRange.all(count)[:3], *SliceRange.all(count)[-3:]}:
                condition = each.condition(is_uuid=is_uuid).as_string()
                kind = "uuid" if is_uuid else "text"
                [found] = database.fetch(f"select {condition} from (select %s::{kind} as stream_id) e", stream)  # noqa: S608
                assert found == (each == chosen)


@ports("every_event_is_applied_by_exactly_one_shard")
@pytest.mark.parametrize("count", [2, 8])
async def test_every_event_is_applied_once(database: Database, count: int) -> None:  # noqa: F811
    towers = Towers()
    towers.shard_count = count
    async with open_store(database, towers) as store:
        streams = [uuid4() for _ in range(30)]
        await tick(store, *streams, times=2)
        async with store.projection_daemon(QUICK) as daemon:
            await tick(store, *streams[::3])
            await store.wait_for_non_stale_projection_data(SOON)
            assert daemon.running == [f"Tower:{each.key}" for each in SliceRange.all(count)]
        await check_all_applied_once(store, streams)


@ports("every_event_is_applied_by_exactly_one_shard_over_string_streams")
async def test_streams_with_names(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(stream_identity=StreamIdentity.STRING, auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.snapshot(NamedTower, SnapshotLifecycle.ASYNC, shard_count=8)
        names = [f"back\\slash-東京-{number}" for number in range(30)]
        await tick(store, *names, times=2)
        await settled(store.projection_daemon(QUICK))
        async with store.query_session() as session:
            towers = await session.query(NamedTower).to_list()
        assert {tower.id for tower in towers} == {*names}
        assert all(len(tower.ticks) == 2 for tower in towers)


async def test_many_streams_projection_by_stream(database: Database) -> None:  # noqa: F811
    async with DocumentStore(database.conninfo, CREATING) as store:
        store.projections.add(Balances(), ASYNC)
        streams = [uuid4() for _ in range(12)]
        await tick(store, *streams, times=3)
        await settled(store.projection_daemon(QUICK))
        async with store.query_session() as session:
            assert [each.amount for each in await session.query(Balance).to_list()] == [3] * 12


@ports("every_shard_has_its_own_progress_also_one_without_events")
async def test_each_has_progress(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        await tick(store, *(stream_in(ONE_EACH[0]) for _ in range(5)))
        await settled(store.projection_daemon(QUICK))
        found = {row.name: row.sequence for row in await store.projection_progress() if row.projection == "Tower"}
        assert found == {f"Tower:{each.key}": 5 for each in ONE_EACH}
        # .NET keeps others from beginning with a single shard in the same way. That is no progress.
        assert database.fetch("select last_seq_id from mt_event_progression where name = 'Tower:All'") == [2**63 - 1]
        assert await store.correct_projection_progress() == []
        position = store.projections.asynchronous[0]
        assert [each.shard_name for each in await store.projection_statuses()] == [*found]
        assert position.name == "Tower"


@ports("a_paused_shard_does_not_hold_up_the_others")
async def test_one_that_fails(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [stream_in(each) for each in ONE_EACH]
        POISONED.add(streams[1])
        try:
            async with store.projection_daemon(DaemonOptions(park_failures=False, batch_size=3)) as daemon:
                await tick(store, *streams)
                async with asyncio.timeout(SOON.total_seconds()):
                    while len([row for row in await store.projection_progress() if row.sequence == 4]) < 4:  # noqa: ASYNC110
                        await asyncio.sleep(0.02)  # those of three shards, and the high water mark
                    while not daemon.failures:  # noqa: ASYNC110
                        await asyncio.sleep(0.02)
                assert [*daemon.failures] == ["Tower:0256-0511"]
        finally:
            POISONED.clear()
        await check_all_applied_once(store, [streams[0], *streams[2:]])


@ports("a_rebuild_replays_every_shard_and_they_carry_on_from_there")
async def test_rebuild(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [uuid4() for _ in range(20)]
        await tick(store, *streams, times=2)
        async with store.projection_daemon(QUICK) as daemon:
            await store.wait_for_non_stale_projection_data(SOON)
            async with store.lightweight_session() as session:
                session.store(*(Tower(id=stream, ticks=[-1]) for stream in streams[:5]))
                await session.save_changes()
            await daemon.rebuild(Towers)
            await check_all_applied_once(store, streams)
            await tick(store, *streams)
            await store.wait_for_non_stale_projection_data(SOON)
            await check_all_applied_once(store, streams)


@ports("one_identity_is_rebuilt_by_the_shard_that_has_its_stream")
async def test_one_document(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [stream_in(each) for each in ONE_EACH]
        await tick(store, *streams, times=2)
        daemon = store.projection_daemon(QUICK)
        await settled(daemon)
        async with store.lightweight_session() as session:
            session.store(*(Tower(id=stream, ticks=[-1]) for stream in streams))
            await session.save_changes()
        for stream in streams:
            await daemon.rebuild_identity(Towers, stream)
        await check_all_applied_once(store, streams)


@ports("shards_do_not_start_beside_the_progress_of_another_shard_count")
@pytest.mark.parametrize("other", ["All", "0000-0511", "0064-0127"])
async def test_another_number(database: Database, other: str) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [uuid4() for _ in range(5)]
        await tick(store, *streams, times=2)
        await note_progress(store, database, f"Tower:{other}")
        daemon = store.projection_daemon(QUICK)
        with pytest.raises(ShardCountError, match=f"shard_count=4.*Tower:{other} has progress"):
            await settled(daemon)
        async with store.query_session() as session:
            assert await session.query(Tower).count() == 0
        await daemon.rebuild(Towers)
        await check_all_applied_once(store, streams)
        await tick(store, *streams)
        await settled(daemon)
        await check_all_applied_once(store, streams)


@ports("a_catch_up_refuses_a_changed_shard_count_too")
@pytest.mark.parametrize(("before", "after"), [(4, 1), (4, 8), (1, 4), (8, 4)])
async def test_changing_the_number(database: Database, before: int, after: int) -> None:  # noqa: F811
    old, new = Towers(), Towers()
    old.shard_count, new.shard_count = before, after
    streams = [uuid4() for _ in range(6)]
    async with open_store(database, old) as first, open_store(database, new) as second:
        await tick(first, *streams)
        running = first.projection_daemon(QUICK)
        await settled(running)
        await tick(first, *streams)
        with pytest.raises(ShardCountError):
            await settled(second.projection_daemon(QUICK))
        await second.projection_daemon(QUICK).rebuild(Towers)
        # Whoever still has the old number must not begin anew.
        await tick(first, *streams)
        with pytest.raises(ShardCountError):
            await settled(running)
        await settled(second.projection_daemon(QUICK))
        await check_all_applied_once(second, streams)


async def test_a_running_daemon_notices_a_rebuild_with_another_number(database: Database) -> None:  # noqa: F811
    old, new = Towers(), Towers()
    new.shard_count = 8
    streams = [uuid4() for _ in range(6)]
    async with open_store(database, old) as first, open_store(database, new) as second:
        await tick(first, *streams)
        async with first.projection_daemon(QUICK) as running:
            await first.wait_for_non_stale_projection_data(SOON)
            await second.projection_daemon(QUICK).rebuild(Towers)
            await tick(first, *streams)
            async with asyncio.timeout(SOON.total_seconds()):
                while len(running.failures) < 4:  # noqa: ASYNC110
                    await asyncio.sleep(0.02)
            assert all(isinstance(error, ShardCountError) for error in running.failures.values())
        await settled(second.projection_daemon(QUICK))
        await check_all_applied_once(second, streams)


@ports("the_progress_of_another_version_does_not_matter")
async def test_another_version(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [uuid4() for _ in range(5)]
        await tick(store, *streams)
        await note_progress(store, database, "Tower:V2:All")
        await settled(store.projection_daemon(QUICK))
        await check_all_applied_once(store, streams)


@ports("shards_do_not_start_while_another_node_rebuilds_the_projection")
async def test_a_rebuild_elsewhere(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [uuid4() for _ in range(5)]
        await tick(store, *streams)
        await note_progress(store, database, "Tower:All", REBUILD_FENCE)
        daemon = store.projection_daemon(QUICK)
        with pytest.raises(RebuildIncompleteError, match="has not finished"):
            await settled(daemon)
        await daemon.rebuild(Towers)
        await settled(daemon)
        await check_all_applied_once(store, streams)


@ports("an_identity_parks_in_its_own_shard_and_is_replayed_there")
async def test_parking(database: Database) -> None:  # noqa: F811
    async with open_store(database) as store:
        streams = [stream_in(each) for each in ONE_EACH]
        await tick(store, *streams)
        daemon = store.projection_daemon(QUICK)
        await settled(daemon)
        POISONED.update(streams)
        try:
            await tick(store, *streams)
            await settled(daemon)
        finally:
            POISONED.clear()
        keys = database.fetch("select shard_key from mt_parked_identities order by 1")
        assert keys == [each.key for each in ONE_EACH]
        assert [row.parked for row in await store.projection_progress() if row.projection == "Tower"] == [1] * 4
        await tick(store, *streams)
        await settled(daemon)
        result = await daemon.replay_parked_identity(Towers, streams[3])
        assert result.outcome is ParkedOutcome.REPLAYED
        assert len(await daemon.replay_parked_identities(Towers, oldest=1)) == 1
        assert len(await daemon.replay_parked_identities(Towers)) == 2
        assert await daemon.parked_identities(Towers) == []
        assert [row.parked for row in await store.projection_progress() if row.projection == "Tower"] == [0] * 4
        await check_all_applied_once(store, streams)


async def test_two_processes_share_the_work(database: Database) -> None:  # noqa: F811
    options = DaemonOptions(mode=DaemonMode.HOT_COLD, batch_size=3, fast_polling=QUICK.fast_polling)
    async with open_store(database) as first, open_store(database) as second:
        streams = [uuid4() for _ in range(20)]
        await tick(first, *streams)
        async with first.projection_daemon(options) as one, second.projection_daemon(options) as other:
            await first.wait_for_non_stale_projection_data(SOON)
            async with asyncio.timeout(SOON.total_seconds()):
                while len(one.running) != 2 or len(other.running) != 2:
                    await tick(first, *streams)  # They hand over while they are at work.
                    await asyncio.sleep(0.05)
            assert sorted([*one.running, *other.running]) == [f"Tower:{each.key}" for each in ONE_EACH]
            await other.stop()
            async with asyncio.timeout(SOON.total_seconds()):
                while len(one.running) < 4:  # noqa: ASYNC110
                    await asyncio.sleep(0.05)
            await tick(first, *streams)
            await first.wait_for_non_stale_projection_data(SOON)
        await check_all_applied_once(first, streams)


def shares(owners: str, members: int) -> tuple[int, int]:
    """How many shards process 1 leaves and takes. `owners` has the number of the process for each shard, or a dot."""
    from pymarten.events.daemon import ProjectionDaemon as Daemon
    from pymarten.events.daemon import _Shard
    from pymarten.telemetry import ShardTelemetry

    telemetry = ShardTelemetry("Tower", "")
    shards = [
        _Shard(Towers(), str(n), n, owned=owner == "1", telemetry=telemetry)  # type: ignore[arg-type]
        for n, owner in enumerate(owners)
    ]
    holders = {n: {int(owner)} for n, owner in enumerate(owners) if owner != "."}
    Daemon._share_out_one(shards, holders, set(range(1, members + 1)), 1, 0.0)
    free = [shard for shard in shards if shard.name.isdigit() and owners[int(shard.name)] == "."]
    return sum(shard.leaving for shard in shards), sum(not shard.barred for shard in free)


@pytest.mark.parametrize(
    ("owners", "members", "expected"),
    [
        ("....", 1, (0, 4)),
        ("....", 2, (0, 2)),
        ("1111", 2, (2, 0)),
        ("1122", 2, (0, 0)),
        ("1112", 2, (1, 0)),
        ("1122", 3, (1, 0)),
        ("1123", 3, (0, 0)),
        ("11..", 2, (1, 0)),
        ("9999", 2, (0, 0)),  # those of a daemon of .NET
        ("11", 4, (1, 0)),
    ],
)
def test_the_share_of_a_process(owners: str, members: int, expected: tuple[int, int]) -> None:
    assert shares(owners, members) == expected


async def test_a_shard_that_starts_later_misses_nothing(database: Database) -> None:  # noqa: F811
    towers = Towers()
    towers.start_from = StartFrom.after_inline()
    inline = Towers()
    inline.shard_count = 1
    streams = [stream_in(each) for each in ONE_EACH]
    async with DocumentStore(database.conninfo, CREATING) as store:
        store.projections.add(inline, ProjectionLifecycle.INLINE)
        await tick(store, *streams)
    async with open_store(database, towers) as store:
        await settled(store.projection_daemon(QUICK))
        assert [row.sequence for row in await store.projection_progress() if row.projection == "Tower"] == [4] * 4
        await tick(store, *streams)
        await settled(store.projection_daemon(QUICK))
        await check_all_applied_once(store, streams)


class Log(EventProjection):
    shard_count = 2

    @projects
    def ticked(self, event: Event[Ticked]) -> Balance:
        return Balance(id=event.id)


class ByName(MultiStreamProjection[Balance]):
    shard_count = 2

    def __init__(self) -> None:
        super().__init__()
        self.identity(Ticked, lambda _: uuid4())

    @applies
    def on_ticked(self, _: Ticked, balance: Balance) -> None:
        balance.amount += 1


def test_what_cannot_be_split() -> None:
    store = DocumentStore("dbname=unused")
    with pytest.raises(ConfigurationError, match="power of two"):
        store.projections.snapshot(NamedTower, SnapshotLifecycle.ASYNC, shard_count=3)
    with pytest.raises(ConfigurationError, match="must be async"):
        store.projections.snapshot(NamedTower, SnapshotLifecycle.INLINE, shard_count=2)
    with pytest.raises(ConfigurationError, match="builds no aggregates"):
        store.projections.add(Log(), ASYNC)
    with pytest.raises(ConfigurationError, match="ids of their streams"):
        store.projections.add(ByName(), ASYNC)
    with pytest.raises(ConfigurationError, match="part of Both"):
        store.projections.composite("Both").add(Towers())
