"""What tells whether projections work and indexes are of use.

Ports ``ProjectionLagHealthCheckCompliance``, ``HighWaterAdvanceCompliance`` and ``DocumentIndexUsageCompliance``.
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AdvanceOutcome,
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    HighWaterAdvance,
    HighWaterPreview,
    Index,
    ParkedOutcome,
    SnapshotLifecycle,
    StoreOptions,
    applies,
)
from pymarten.health import HealthCheck, HealthReport, HealthStatus, HighWaterCheck, ParkedIdentitiesCheck
from pymarten.health import ProjectionLagCheck as LagCheck
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

LAG, ADVANCE, USAGE = "ProjectionLagHealthCheck", "HighWaterAdvance", "DocumentIndexUsage"
HEALTHY, DEGRADED, UNHEALTHY = HealthStatus.HEALTHY, HealthStatus.DEGRADED, HealthStatus.UNHEALTHY
SECONDS = timedelta(seconds=1)


class Kindled(BaseModel):
    fails: bool = False


class SignalFire(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_kindled(self, event: Kindled) -> None:
        if event.fails:
            raise ValueError("wet wood")
        self.count += 1


class Tally(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_kindled(self, _: Kindled) -> None:
        self.count += 1


class Vehicle(BaseModel):
    id: UUID
    color: str = "red"
    weight: int = 0


class Truck(Vehicle):
    axles: int = 2


class Clock:
    def __init__(self) -> None:
        self.now = datetime(2026, 1, 1, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY)) as store:
        store.projections.snapshot(SignalFire, SnapshotLifecycle.ASYNC)
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        store.documents.register(Vehicle, subclasses=[Truck], indexes=[Index("color"), Index("weight", unique=True)])
        yield store


async def append(store: DocumentStore, count: int = 1, *, fails: bool = False) -> None:
    async with store.lightweight_session() as session:
        for _ in range(count):
            session.events.append(uuid4(), Kindled(fails=fails))
        await session.save_changes()


def write(conninfo: str, query: str, *values: object) -> None:
    with psycopg.connect(conninfo) as connection:
        connection.execute(query.encode(), values)


def fall_behind(conninfo: str, name: str, events: int) -> None:
    """As if the projection had stopped before the last events."""
    write(
        conninfo,
        "update mt_event_progression set last_seq_id = mark.last_seq_id - %s"
        " from (select last_seq_id from mt_event_progression where name = 'HighWaterMark') as mark where name = %s",
        events,
        name,
    )


async def status(check: HealthCheck) -> HealthStatus:
    report = await check()
    assert report.error is None
    return report.status


# Projections that lag


@ports(LAG, "healthy_while_every_shard_keeps_up", "healthy_one_event_short_of_the_lag")
@ports(LAG, "unhealthy_at_the_lag_naming_only_the_stopped_shard")
async def test_projections_that_lag(store: DocumentStore, conninfo: str) -> None:
    check = LagCheck(store, max_event_lag=5)
    await append(store, 10)
    assert await status(check) is HEALTHY  # because no daemon has ever run
    await store.projection_daemon().catch_up()
    assert await check() == HealthReport(HEALTHY, "all projections keep up")
    fall_behind(conninfo, "SignalFire:All", 4)
    assert await status(check) is HEALTHY
    fall_behind(conninfo, "SignalFire:All", 5)
    report = await check()
    assert report == HealthReport(
        UNHEALTHY, "these projections are 5 events behind or more: SignalFire:All", details={"late": ["SignalFire:All"]}
    )
    write(conninfo, "delete from mt_event_progression where name = 'Tally:All'")
    assert (await check()).details == {"late": ["SignalFire:All", "Tally:All"]}
    await store.projection_daemon().catch_up()
    assert await status(check) is HEALTHY


@ports(LAG, "with_a_lag_time_unhealthy_only_once_the_shard_has_sat_still_that_long")
@ports(LAG, "with_a_lag_time_a_shard_that_catches_up_starts_its_clock_again")
@ports(LAG, "each_registration_times_the_shards_with_its_own_tracker")
async def test_projections_that_lag_for_long(store: DocumentStore, conninfo: str, clock: Clock) -> None:
    check, other = (LagCheck(store, max_event_lag=5, max_same_lag_time=30 * SECONDS, clock=clock) for _ in range(2))
    await append(store, 20)
    await store.projection_daemon().catch_up()
    fall_behind(conninfo, "SignalFire:All", 10)
    for wait, expected in ((0, HEALTHY), (20, HEALTHY), (10, UNHEALTHY)):
        clock.now += wait * SECONDS
        assert await status(check) is expected
    assert "for 0:00:30" in (await check()).description
    assert await status(other) is HEALTHY

    fall_behind(conninfo, "SignalFire:All", 9)  # it moves
    assert await status(check) is HEALTHY
    clock.now += 20 * SECONDS
    fall_behind(conninfo, "SignalFire:All", 0)
    assert await status(check) is HEALTHY
    fall_behind(conninfo, "SignalFire:All", 9)
    clock.now += 20 * SECONDS
    assert await status(check) is HEALTHY
    clock.now += 30 * SECONDS
    assert await status(check) is UNHEALTHY


@pytest.mark.compliance(
    "ProjectionLagHealthCheckCompliance.the_high_water_check_is_healthy_before_the_daemon_has_written_a_mark",
    "ProjectionLagHealthCheckCompliance.the_high_water_check_is_healthy_while_the_mark_keeps_up",
    "ProjectionLagHealthCheckCompliance.the_high_water_check_is_unhealthy_once_the_mark_sits_still_past_the_threshold_with_events_behind_it",
)
async def test_a_mark_that_does_not_move(store: DocumentStore, clock: Clock, conninfo: str) -> None:
    check = HighWaterCheck(store, clock=clock)
    await append(store)
    assert await status(check) is HEALTHY
    clock.now += 30 * SECONDS
    assert await status(check) is HEALTHY  # because one event is within the gap
    await append(store)
    assert await status(check) is HEALTHY
    clock.now += 29 * SECONDS
    assert await status(check) is HEALTHY
    clock.now += SECONDS
    report = await check()
    assert report.status is UNHEALTHY
    assert "has been at 0" in report.description
    await store.projection_daemon().catch_up()
    assert await status(check) is HEALTHY
    async with DocumentStore(conninfo) as plain:
        await append(store, 3)
        check = HighWaterCheck(plain, stale_after=timedelta(0))
        assert await check() == HealthReport(HEALTHY, "nothing here needs a daemon")


@ports(LAG, "a_mark_that_moves_before_the_threshold_starts_the_high_water_clock_again")
@ports(LAG, "each_high_water_registration_keeps_its_own_tracker")
async def test_a_mark_that_moves_in_time(store: DocumentStore, clock: Clock) -> None:
    check, later = (HighWaterCheck(store, stale_after=30 * SECONDS, clock=clock) for _ in range(2))
    await append(store, 3)
    assert await status(check) is HEALTHY
    clock.now += 20 * SECONDS
    await store.projection_daemon().catch_up()
    await append(store, 3)
    assert await status(check) is HEALTHY
    clock.now += 20 * SECONDS
    assert await status(check) is HEALTHY
    assert await status(later) is HEALTHY
    clock.now += 10 * SECONDS
    assert await status(check) is UNHEALTHY
    assert await status(later) is HEALTHY
    clock.now += 20 * SECONDS
    assert await status(later) is UNHEALTHY


@ports(LAG, "the_high_water_check_ignores_a_gap_within_the_minimum")
async def test_a_small_gap_is_normal(store: DocumentStore, clock: Clock) -> None:
    check = HighWaterCheck(store, stale_after=30 * SECONDS, minimum_gap=2, clock=clock)
    await append(store, 2)
    for _ in range(2):
        assert await status(check) is HEALTHY
        clock.now += 60 * SECONDS


@ports(LAG, "the_parked_identities_check_is_degraded_while_an_identity_is_parked_and_healthy_once_it_is_discarded")
async def test_a_parked_document_that_is_given_up(store: DocumentStore) -> None:
    check, daemon = ParkedIdentitiesCheck(store), store.projection_daemon()
    await append(store, fails=True)
    await daemon.catch_up()
    [parked] = await daemon.parked_identities()
    report = await check()
    assert report.status is DEGRADED
    assert report.description == f"1 document is parked: SignalFire: {parked.identity}"
    assert (await daemon.discard_parked_identity(SignalFire, parked.identity)).outcome is ParkedOutcome.DISCARDED
    assert await status(check) is HEALTHY


@pytest.mark.compliance(
    "ProjectionLagHealthCheckCompliance.the_parked_identities_check_is_healthy_with_nothing_parked",
    "ProjectionLagHealthCheckCompliance.the_parked_identities_check_is_unhealthy_while_a_shard_is_paused_at_the_parking_cap",
    "ProjectionLagHealthCheckCompliance.the_parked_identities_check_lists_at_most_ten_identities_of_a_projection",
)
async def test_parked_documents(store: DocumentStore) -> None:
    check = ParkedIdentitiesCheck(store)
    await append(store)
    assert await status(check) is HEALTHY
    await append(store, 7, fails=True)
    await store.projection_daemon().catch_up()
    report = await check()
    assert report.status is DEGRADED
    assert report.description.startswith("7 documents are parked: SignalFire: ")
    assert report.description.endswith(" and 2 more")
    assert len(report.details["SignalFire"]) == 5
    await append(store, fails=True)
    async with store.projection_daemon(DaemonOptions(max_parked=7, slow_polling=SECONDS / 20)) as daemon:
        while not daemon.failures:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        while (report := await check()).status is DEGRADED:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    assert report.status is UNHEALTHY
    assert report.details == {"waiting": ["SignalFire:All"]}


async def test_a_check_that_fails(store: DocumentStore, conninfo: str) -> None:
    await append(store)
    write(conninfo, "drop table mt_event_progression")
    for check in (LagCheck(store), HighWaterCheck(store), ParkedIdentitiesCheck(store)):
        report = await check()
        assert report.status is UNHEALTHY
        assert isinstance(report.error, psycopg.errors.UndefinedTable)


# Moving the high water mark


async def a_hole(store: DocumentStore, conninfo: str) -> tuple[int, int]:
    """The mark after some events, then a number without an event, and another event."""
    await append(store, 2)
    await store.projection_daemon().catch_up()
    write(conninfo, "select nextval('mt_events_sequence')")
    await append(store)
    return 2, 4


async def mark(store: DocumentStore) -> int | None:
    return next((row.sequence for row in await store.projection_progress() if row.name == "HighWaterMark"), None)


@ports(ADVANCE, "the_preview_reports_the_mark_the_ceiling_and_the_hole_and_writes_nothing")
@ports(ADVANCE, "an_advance_against_the_previewed_mark_moves_it_and_counts_what_it_skipped")
@ports(ADVANCE, "a_stale_expectation_is_refused_and_writes_nothing")
async def test_moving_the_mark(store: DocumentStore, conninfo: str) -> None:
    floor, last = await a_hole(store, conninfo)
    preview = await store.preview_high_water_advance()
    assert preview == HighWaterPreview(mark=floor, ceiling=last, missing=1)
    assert preview.would_advance
    refused = await store.advance_high_water_mark_to_latest(expected=floor - 1)
    assert refused == HighWaterAdvance(AdvanceOutcome.REFUSED, floor, floor, 0)
    assert await mark(store) == floor
    advance = await store.advance_high_water_mark_to_latest(expected=preview.mark)
    assert advance == HighWaterAdvance(AdvanceOutcome.ADVANCED, floor, last, 1)
    assert await mark(store) == last


@ports(ADVANCE, "a_mark_at_the_ceiling_is_left_alone_and_never_moves_backwards")
async def test_the_mark_never_moves_back(store: DocumentStore, conninfo: str) -> None:
    _, last = await a_hole(store, conninfo)
    write(conninfo, "update mt_event_progression set last_seq_id = %s where name = 'HighWaterMark'", last + 10)
    advance = await store.advance_high_water_mark_to_latest()
    assert advance == HighWaterAdvance(AdvanceOutcome.ALREADY_THERE, last + 10, last + 10, 0)
    assert await store.preview_high_water_advance() == HighWaterPreview(last + 10, last, 0)
    assert await mark(store) == last + 10


@ports(ADVANCE, "a_mark_never_stored_counts_as_zero_and_the_advance_writes_its_first_row")
@ports(ADVANCE, "no_events_is_already_at_the_ceiling_and_writes_nothing")
async def test_the_first_mark(store: DocumentStore) -> None:
    advance = await store.advance_high_water_mark_to_latest()
    assert advance == HighWaterAdvance(AdvanceOutcome.ALREADY_THERE, 0, 0, 0)
    assert await mark(store) is None
    await append(store, 2)
    assert await store.preview_high_water_advance() == HighWaterPreview(0, 2, 0)
    assert await mark(store) is None
    advance = await store.advance_high_water_mark_to_latest(expected=0)
    assert advance == HighWaterAdvance(AdvanceOutcome.ADVANCED, 0, 2, 0)
    assert await mark(store) == 2


# Indexes


@ports(
    USAGE,
    "the_report_names_the_type_as_asked_and_the_engine",
    "the_primary_key_is_reported_once_and_is_unique",
    "a_declared_index_is_reported",
    "a_declared_unique_index_is_reported_unique",
    "indexes_are_listed_once_each_in_name_order",
    "every_number_is_absent_or_plausible",
    "reading_index_usage_writes_nothing",
    "a_type_with_no_rows_is_still_reported",
    "a_sub_class_reports_its_roots_table",
)
async def test_index_usage(store: DocumentStore, conninfo: str) -> None:
    assert (await store.describe_index_usage(Vehicle)).indexes == []
    async with store.lightweight_session() as session:
        session.store(*[Vehicle(id=uuid4(), weight=i) for i in range(3)], Truck(id=uuid4(), weight=5))
        await session.save_changes()
    usage = await store.describe_index_usage(Vehicle)
    names = [each.name for each in usage.indexes]
    assert names == sorted(set(names))
    [key] = [each for each in usage.indexes if each.is_primary_key]
    assert (key.name, key.is_unique) == ("pkey_mt_doc_vehicle_id", True)
    [color] = [each for each in usage.indexes if "color" in each.name]
    [weight] = [each for each in usage.indexes if "weight" in each.name]
    assert (color.is_unique, color.is_primary_key, weight.is_unique) == (False, False, True)
    assert "Color" in color.definition
    assert all(each.size_bytes > 0 for each in usage.indexes)

    with psycopg.connect(conninfo, autocommit=True) as connection:
        connection.execute("set enable_seqscan = off")
        connection.execute("select from mt_doc_vehicle where id = %s", (uuid4(),))
        connection.execute("select pg_stat_force_next_flush()")
        connection.execute("select 1")
        counted = {each.name: each for each in (await store.describe_index_usage(Vehicle)).indexes}[key.name]
    assert counted.scans > 0
    assert counted.last_used is not None
    assert abs(counted.last_used - datetime.now(UTC)) < timedelta(hours=1)
    assert [each.name for each in (await store.describe_index_usage(Truck)).indexes] == names
    async with store.query_session() as session:
        assert await session.query(Vehicle).count() == 4
