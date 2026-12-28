"""How far the daemon may go: it must not pass an event that is still being saved, nor wait for one that never comes."""

import asyncio
import random
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import AsyncExitStack, contextmanager
from datetime import timedelta
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import AsyncConnection
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, StoreOptions, TenancyStyle
from pymarten.events.high_water import FENCE, HIGH_WATER_MARK, HighWaterDetector
from tests.database import MartenDatabases

STALE = timedelta(milliseconds=200)
OWN_LOCK = 4444
GAPS, DETECTOR = "DaemonTests.GapDetectorTest", "DaemonTests.HighWaterDetectorTests"
OUTSTANDING = "DaemonTests.Bug_4953_outstanding_sequence_gap_skips"
CAP = "DaemonTests.Bug_4953_cap_bounds_fenceless_detector_holds"
IDLE = "DaemonTests.Bug_4953_idle_advisory_lock_sessions_do_not_block_gap_skips"
ZERO = "DaemonTests.Bug_5091_allocation_fence_at_mark_zero"
DURABLE = "DaemonTests.Bug_5108_durable_allocation_fence"
NEIGHBOUR = "DaemonTests.Bug_5605_gap_liveness_probe_scoped_to_current_database"


class Noted(BaseModel):
    pass


class World:
    def __init__(self, conninfo: str, store: DocumentStore, connection: AsyncConnection[Any]) -> None:
        self.conninfo, self.store, self.connection = conninfo, store, connection
        self.tenant = "acme" if store.options.tenancy is TenancyStyle.CONJOINED else None

    def detector(self, skip_live_after: timedelta | None = None, *locks: int) -> HighWaterDetector:
        """As in a daemon that has just started."""
        context = self.store._context
        assert context is not None
        return HighWaterDetector(context, STALE, [OWN_LOCK, *locks], skip_live_after)

    async def detect(self, detector: HighWaterDetector) -> int:
        return await detector.detect(self.connection)

    async def settle(self, detector: HighWaterDetector) -> int:
        """Twice: having moved the mark, the detector only looks at what follows, or notes that it is done, later."""
        await self.detect(detector)
        return await self.detect(detector)

    async def append(self, count: int) -> None:
        async with self.store.lightweight_session(tenant=self.tenant) as session:
            session.events.append(uuid4(), *[Noted() for _ in range(count)])
            await session.save_changes()

    @contextmanager
    def saving(self) -> Iterator[psycopg.Connection[Any]]:
        """A transaction that has drawn a number for its event, and does not commit by itself."""
        with psycopg.connect(self.conninfo) as connection:
            connection.execute(
                "insert into mt_events (seq_id, id, stream_id, version, data, type, tenant_id, mt_dotnet_type)"
                " select nextval('mt_events_sequence'), gen_random_uuid(), stream_id, 1000 + lastval(), data, type,"
                " tenant_id, mt_dotnet_type from mt_events where seq_id = 1"
            )
            try:
                yield connection
            finally:
                connection.rollback()

    def run(self, query: str, *values: object) -> list[Any]:
        with psycopg.connect(self.conninfo, autocommit=True) as connection:
            cursor = connection.execute(query.encode(), values)
            return cursor.fetchall() if cursor.description else []

    def lose(self, count: int = 1) -> None:
        """Draw numbers in a transaction that fails."""
        with psycopg.connect(self.conninfo) as connection:
            connection.execute("select nextval('mt_events_sequence') from generate_series(1, %s)", (count,))
            connection.rollback()

    def noted(self, name: str) -> int | None:
        rows = self.run("select last_seq_id from mt_event_progression where name = %s", name)
        return rows[0][0] if rows else None

    def skips(self) -> list[tuple[int, int]]:
        return self.run("select starting_sequence, ending_sequence from mt_high_water_skips order by 1")


type NewWorld = Callable[..., Any]


@pytest.fixture
async def new_world(marten_databases: MartenDatabases) -> AsyncIterator[NewWorld]:
    """Each in a database of its own, because the detector looks at all transactions there."""
    async with AsyncExitStack[Any]() as stack:

        async def create(tenancy: TenancyStyle = TenancyStyle.SINGLE) -> World:
            options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=tenancy)
            conninfo = marten_databases.new(options)
            store = await stack.enter_async_context(DocumentStore(conninfo, options))
            connection = await stack.enter_async_context(await AsyncConnection.connect(conninfo, autocommit=True))
            return World(conninfo, store, connection)

        yield create


async def wait() -> None:
    await asyncio.sleep(STALE.total_seconds() * 1.3)


# Where there are numbers without events


@pytest.mark.baseline(
    f"{DETECTOR}.find_all_zeros_with_no_state",
    f"{DETECTOR}.starting_from_first_detection_all_contiguous_events",
    f"{GAPS}.get_max_seq_id_if_no_gap",
    f"{GAPS}.get_max_seq_id_if_start_is_max_seq_id",
)
async def test_without_gaps(new_world: NewWorld) -> None:
    world = await new_world()
    detector = world.detector()
    assert await world.detect(detector) == 0
    assert world.noted(HIGH_WATER_MARK) is None
    for so_far in (5, 10):
        await world.append(5)
        for each in (detector, world.detector(), detector):
            assert await world.detect(each) == so_far
    assert world.noted(HIGH_WATER_MARK) == 10
    assert world.skips() == []


@pytest.mark.baseline(
    f"{GAPS}.detect_first_gap",
    f"{GAPS}.detect_gap_if_gap_is_right_after_start",
    f"{GAPS}.normal_path_holds_at_start_before_a_leading_gap_when_start_is_a_hole",
    f"{GAPS}.safe_zone_path_still_skips_a_leading_gap_forward_to_max",
    f"{DETECTOR}.starting_from_first_detection_some_gaps_with_zero_buffer",
    f"{DETECTOR}.second_run_detect_same_gap_when_stale",
    f"{DETECTOR}.starting_from_first_detection_some_gaps_with_nonzero_buffer",
    "DaemonTests.daemon_progress_regressions.a_field_of_dead_gaps_is_cleared_by_a_single_skip",
)
@pytest.mark.parametrize("seed", range(12))
async def test_random_gaps(new_world: NewWorld, seed: int) -> None:
    """Against a model that is as simple as can be."""
    rng = random.Random(seed)  # noqa: S311
    world = await new_world()
    total = rng.randint(20, 60)
    await world.append(total)
    missing = set(rng.sample(range(1, total + 1), rng.choice([1, 3, 10])))
    if rng.random() < 0.3:
        missing.add(1)
    if rng.random() < 0.3:
        missing.add(total)
    world.run("delete from mt_events where seq_id = any(%s)", list(missing))
    before = min(missing) - 1

    detector = world.detector()
    detector._values["step"] = rng.choice([1, 2, 7, 10_000])
    assert await world.detect(detector) == before
    assert await world.detect(detector) == before
    await wait()
    # Numbers that are drawn after the gap was seen belong to others, which may still be saving.
    more = rng.choice([0, 0, 4])
    if more:
        await world.append(more)
    assert await world.detect(detector) == total
    assert world.skips() == [(before, total)]
    assert await world.detect(detector) == total + more
    assert world.noted(HIGH_WATER_MARK) == total + more


@pytest.mark.baseline(
    f"{DETECTOR}.look_for_safe_harbor_time_if_there_are_gaps_between_highest_assigned_event_and_the_sequence",
)
async def test_numbers_at_the_end_that_nobody_used(new_world: NewWorld) -> None:
    world = await new_world()
    await world.append(8)
    detector = world.detector()
    assert await world.detect(detector) == 8
    for mark in (28, 48):
        world.lose(20)
        assert await world.detect(detector) == mark - 20
        await wait()
        assert await world.detect(detector) == mark
    await world.append(1)
    assert await world.detect(detector) == 49


# Transactions that could still fill a gap


@pytest.mark.baseline(
    f"{OUTSTANDING}.normal_detection_holds_before_an_open_transaction_gap",
    f"{OUTSTANDING}.safe_zone_detection_holds_while_the_reserving_transaction_is_alive",
    f"{OUTSTANDING}.safe_zone_detection_skips_a_dead_gap_after_the_threshold_and_records_it",
    f"{DURABLE}.a_persisted_fence_does_not_skip_past_a_genuinely_live_reserver",
    f"{IDLE}.a_genuinely_live_reserver_still_holds_the_gap_when_the_fence_is_present",
    f"{NEIGHBOUR}.a_live_reserver_in_this_database_still_holds_the_gap",
)
@pytest.mark.parametrize("commits", [True, False])
@pytest.mark.parametrize("restarts", [True, False])
async def test_an_event_that_is_being_saved(new_world: NewWorld, *, commits: bool, restarts: bool) -> None:
    world = await new_world()
    await world.append(8)
    detector = world.detector()
    assert await world.detect(detector) == 8
    with world.saving() as other:
        await world.append(3)
        if restarts:
            detector = world.detector()
        for _ in range(3):
            assert await world.detect(detector) == 8
            await wait()
        if commits:
            other.commit()
    assert await world.detect(detector) == 12
    assert world.skips() == ([] if commits else [(8, 12)])


@pytest.mark.baseline(
    f"{OUTSTANDING}.stale_fallback_holds_for_live_reservations_then_skips_to_the_observed_ceiling",
)
async def test_many_that_begin_to_save_after_a_quiet_time(new_world: NewWorld) -> None:
    world = await new_world()
    await world.append(8)
    detector = world.detector()
    assert await world.detect(detector) == 8
    world.run("update mt_event_progression set last_updated = now() - interval '1 hour'")
    with world.saving() as other:
        other.execute("select nextval('mt_events_sequence') from generate_series(1, 5000)")
        assert await world.detect(detector) == 8
        await wait()
        assert await world.detect(detector) == 8
    assert await world.detect(detector) == 5009


@pytest.mark.baseline(
    f"{ZERO}.a_dead_leading_gap_skips_despite_an_idle_advisory_lock_session",
    f"{ZERO}.a_live_reserver_of_the_leading_gap_still_holds_the_mark",
    f"{ZERO}.a_detector_that_never_saw_the_pristine_sequence_still_holds_conservatively",
    f"{IDLE}.dead_gap_skips_despite_an_ancient_idle_in_transaction_advisory_lock_session",
    f"{DURABLE}.a_fresh_detector_inherits_the_fence_its_predecessor_persisted",
)
@pytest.mark.parametrize("first", [0, 8])
@pytest.mark.parametrize("knows", ["saw it", "has read it", "nothing"])
async def test_a_session_that_does_nothing(new_world: NewWorld, first: int, knows: str) -> None:
    """It can only be left out if the numbers were certainly drawn after its last statement."""
    world = await new_world()
    if first:
        await world.append(first)
    detector = world.detector()
    with psycopg.connect(world.conninfo) as idle:
        idle.execute("select pg_advisory_xact_lock(17)")
        if knows != "nothing":
            assert await world.settle(detector) == first
        if knows == "has read it" and first:
            assert world.noted(FENCE) == first
        world.lose()
        await world.append(3)
        if knows == "has read it":
            detector = world.detector()
        assert await world.settle(detector) == first
        await wait()
        # Before the first event there is no mark, so what was seen then is not noted either.
        proven = knows == "saw it" or (knows == "has read it" and first > 0)
        assert await world.detect(detector) == (first + 4 if proven else first)
        idle.rollback()
    assert await world.detect(detector) == first + 4


@pytest.mark.baseline(f"{DURABLE}.the_daemons_own_advisory_lock_session_does_not_hold_a_dead_gap")
@pytest.mark.parametrize("own", [True, False])
async def test_a_session_that_holds_a_lock_of_the_daemon(new_world: NewWorld, *, own: bool) -> None:
    world = await new_world()
    await world.append(8)
    with psycopg.connect(world.conninfo) as other:
        other.execute("select pg_advisory_xact_lock(%s)", (OWN_LOCK if own else 17,))
        world.lose()
        await world.append(3)
        detector = world.detector()
        assert await world.settle(detector) == 8
        await wait()
        assert await world.detect(detector) == (12 if own else 8)


@pytest.mark.baseline(
    f"{NEIGHBOUR}.dead_gap_skips_despite_a_live_write_transaction_in_a_neighbouring_database",
)
async def test_other_databases_do_not_matter(new_world: NewWorld) -> None:
    world = await new_world()
    await world.append(8)
    detector = world.detector()
    assert await world.detect(detector) == 8
    with psycopg.connect(make_conninfo(world.conninfo, dbname="postgres")) as neighbour:
        neighbour.execute("select pg_current_xact_id()")
        world.lose()
        await world.append(3)
        assert await world.detect(detector) == 8
        neighbour.execute("select 1")
        await wait()
        assert await world.detect(detector) == 12


# A limit for waiting


@pytest.mark.baseline(
    f"{CAP}.cap_skips_a_pre_existing_dead_gap_despite_an_idle_listener_and_no_allocation_history",
    f"{CAP}.live_reserver_is_not_cap_skipped_before_the_cap_genuinely_elapses",
    f"{CAP}.detector_churn_does_not_postpone_the_cap_forever",
    f"{CAP}.conjoined_tenancy_routes_store_global_and_the_cap_still_bounds_detector_churn",
    f"{CAP}.running_daemon_resumed_after_the_gap_formed_skips_within_the_cap",
)
@pytest.mark.parametrize("restarts", [True, False])
@pytest.mark.parametrize("tenancy", list(TenancyStyle))
async def test_a_limit_for_waiting(new_world: NewWorld, tenancy: TenancyStyle, *, restarts: bool) -> None:
    world = await new_world(tenancy)
    await world.append(8)
    limit = STALE * 5
    detector = world.detector(limit)
    clock = asyncio.get_running_loop().time
    with world.saving():
        await world.append(3)
        start = clock()
        rounds = 0
        while True:
            if restarts:  # So often that none of them waits for as long as the limit.
                detector = world.detector(limit)
            assert await world.detect(detector) == 8
            await wait()
            rounds += 1
            if await world.detect(detector) == 12:
                break
            assert clock() - start < 10
    assert rounds > 2
    assert clock() - start >= limit.total_seconds()
    assert world.run("select reason from mt_high_water_skips") == [("LiveTransaction",)]


@pytest.mark.baseline(f"{CAP}.idle_store_first_live_append_is_not_cap_skipped")
async def test_a_quiet_time_does_not_count_as_waiting(new_world: NewWorld) -> None:
    world = await new_world()
    await world.append(8)
    limit = timedelta(minutes=10)
    assert await world.detect(world.detector(limit)) == 8
    world.run(
        "update mt_event_progression set last_updated = now() - interval '1 hour' where name = %s", HIGH_WATER_MARK
    )
    detector = world.detector(limit)
    with world.saving() as other:
        assert await world.detect(detector) == 8
        await wait()
        assert await world.detect(detector) == 8
        other.commit()
    assert await world.detect(detector) == 9
    assert world.skips() == []


async def test_an_old_gap_does_not_shorten_the_next_one(new_world: NewWorld) -> None:
    """What the limit is measured from is stored, and must start again for each gap."""
    world = await new_world()
    await world.append(1)
    limit = STALE * 4
    detector = world.detector(limit)
    for mark in (1, 3):
        with world.saving() as other:
            await world.append(1)
            assert await world.detect(detector) == mark
            await wait()
            await wait()
            assert await world.detect(detector) == mark
            other.commit()
        assert await world.detect(detector) == mark + 2
    assert world.skips() == []


@pytest.mark.baseline(f"{DURABLE}.correcting_progress_leaves_the_fence_row_alone")
async def test_correcting_progress(new_world: NewWorld) -> None:
    world = await new_world()
    await world.append(8)
    for _ in range(2):
        assert await world.detect(world.detector()) == 8
    seen = "select last_seq_id, last_updated from mt_event_progression where name = %s"
    [fence] = world.run(seen, FENCE)
    assert fence[0] == 8
    world.run("update mt_event_progression set last_seq_id = 500 where name = %s", HIGH_WATER_MARK)
    await world.store.correct_projection_progress()
    assert world.noted(HIGH_WATER_MARK) == 8
    assert world.run(seen, FENCE) == [fence]
    assert await world.store.projection_progress() == [
        row for row in await world.store.projection_progress() if row.name != FENCE
    ]
