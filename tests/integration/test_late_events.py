"""Events that are committed after daemons have gone on without them."""

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import dict_row
from pydantic import BaseModel

from pymarten import (
    AdvanceOutcome,
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    LateEventDetection,
    MultiStreamProjection,
    NewStream,
    OpenSkipError,
    ProjectionDaemon,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
)
from pymarten.events import daemon
from tests.database import MartenDatabases

SKIPS = "DaemonTests.late_events_in_skipped_ranges"
RETENTION = "DaemonTests.high_water_skip_retention"
COMPACTING = "EventSourcingTests.stream_compacting_and_open_high_water_skips"
SOON = timedelta(seconds=15)
QUICK = DaemonOptions(
    fast_polling=timedelta(milliseconds=10),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=200),
    skip_live_gap_after=timedelta(milliseconds=200),
)
DETECTION = LateEventDetection(interval=timedelta(milliseconds=100))


class Counted(BaseModel):
    amount: int
    tally: str = "all"


class Counter(BaseModel):
    id: UUID
    total: int = 0

    @applies
    def on_counted(self, event: Counted) -> None:
        self.total += event.amount


class NamedCounter(Counter):
    id: str  # type: ignore[assignment]


class Tally(BaseModel):
    id: str
    total: int = 0


class Tallies(MultiStreamProjection[Tally]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Counted, lambda event: event.tally)

    @applies
    def on_counted(self, event: Counted, tally: Tally) -> None:
        tally.total += event.amount


@pytest.fixture(params=[(StreamIdentity.GUID, TenancyStyle.SINGLE), (StreamIdentity.STRING, TenancyStyle.CONJOINED)])
def options(request: pytest.FixtureRequest) -> StoreOptions:
    identity, tenancy = request.param
    return StoreOptions(
        stream_identity=identity, tenancy=tenancy, auto_create=AutoCreate.CREATE_ONLY, late_events=DETECTION
    )


class Shop:
    """A store with a daemon's projections, and a transaction that can be late."""

    def __init__(self, conninfo: str, options: StoreOptions) -> None:
        self.conninfo = conninfo
        self.store = DocumentStore(conninfo, options)
        self.guids = options.stream_identity is StreamIdentity.GUID
        self.tenant = "acme" if options.tenancy is TenancyStyle.CONJOINED else None
        self.counter = Counter if self.guids else NamedCounter
        self.store.projections.snapshot(self.counter, SnapshotLifecycle.ASYNC)
        self.store.projections.add(Tallies(), ProjectionLifecycle.ASYNC)

    def new_id(self) -> UUID | str:
        return uuid4() if self.guids else uuid4().hex

    async def append(self, stream: UUID | str, *amounts: int) -> None:
        async with self.store.lightweight_session(tenant=self.tenant) as session:
            session.events.append(stream, *(Counted(amount=amount) for amount in amounts))
            await session.save_changes()

    async def total(self, stream: UUID | str) -> int | None:
        async with self.store.query_session(tenant=self.tenant) as session:
            found = await session.load(self.counter, stream)
            return found.total if found else None

    @asynccontextmanager
    async def late(self, stream: UUID | str) -> AsyncIterator[psycopg.AsyncConnection[Any]]:
        """Another append that takes long."""
        async with await psycopg.AsyncConnection.connect(self.conninfo) as slow:
            new = NewStream(id=stream, events=[Counted(amount=100)], aggregate=self.counter)
            await self.store.bulk_insert_streams([new], tenant=self.tenant, connection=slow)
            yield slow

    def rows(self, query: str, **values: object) -> list[dict[str, Any]]:
        with psycopg.connect(self.conninfo, row_factory=dict_row, autocommit=True) as connection:
            cursor = connection.execute(query, values)
            return cursor.fetchall() if cursor.description else []


@pytest.fixture
async def shop(marten_databases: MartenDatabases, options: StoreOptions) -> AsyncIterator[Shop]:
    shop = Shop(marten_databases.new(options), options)
    async with shop.store:
        yield shop


async def until(check: Callable[[], bool]) -> None:
    async with asyncio.timeout(SOON.total_seconds()):
        while not check():  # noqa: ASYNC110
            await asyncio.sleep(0.02)


@pytest.mark.baseline(
    f"{SKIPS}.an_event_committed_after_a_capped_skip_is_recorded_reported_and_folded_into_its_stream_exactly_once"
)
async def test_a_late_event_is_noted_and_taken_in_once(shop: Shop, caplog: pytest.LogCaptureFixture) -> None:
    first, late = shop.new_id(), shop.new_id()
    async with shop.late(late) as slow, shop.store.projection_daemon(QUICK):
        await shop.append(first, 1)
        await shop.store.wait_for_non_stale_projection_data(SOON)
        assert await shop.total(first) == 1
        [skip] = shop.rows("select * from mt_high_water_skips")
        assert (skip["starting_sequence"], skip["reason"], skip["gaps"], skip["closed_at"]) == (
            0,
            "LiveTransaction",
            [1, 1],
            None,
        )
        assert shop.rows("select * from mt_high_water_late_events") == []

        await slow.commit()

        def is_repaired() -> bool:
            [row] = shop.rows("select * from mt_high_water_late_events") or [{"repaired_projections": None}]
            return bool(row["repaired_projections"])

        await until(is_repaired)
        assert await shop.total(late) == 100
        [found] = shop.rows("select * from mt_high_water_late_events")
        assert found["detected_at"] is not None
        assert {**found, "detected_at": None} == {
            "seq_id": 1,
            "tenant_id": shop.tenant or "*DEFAULT*",
            "stream_id": str(late),
            "event_type": "counted",
            "skip_starting_sequence": 0,
            "skip_ending_sequence": skip["ending_sequence"],
            "skip_reason": "LiveTransaction",
            "detected_at": None,
            "repaired_projections": [shop.counter.__name__],
        }
        # The other projection cannot take it in, and later events go on as usual.
        await shop.append(late, 1)
        await shop.store.wait_for_non_stale_projection_data(SOON)
        assert await shop.total(late) == 101
        await asyncio.sleep(0.4)
        async with shop.store.query_session(tenant=shop.tenant) as session:
            assert (await session.load(Tally, "all")) == Tally(id="all", total=2)
    reports = [each for each in caplog.records if each.name == "pymarten.events.late_events"]
    assert [each.levelno for each in reports] == [logging.WARNING]


@pytest.mark.baseline(f"{SKIPS}.an_event_filling_a_range_skipped_by_proof_is_logged_as_a_detector_bug")
async def test_a_proof_that_was_wrong(shop: Shop, caplog: pytest.LogCaptureFixture) -> None:
    await shop.append(shop.new_id(), 1)
    shop.rows(
        "insert into mt_high_water_skips (ending_sequence, starting_sequence, reason, gaps)"
        " values (1, 0, 'Proven', '{1,1}')"
    )
    async with shop.store.projection_daemon(QUICK):

        def is_found() -> bool:
            return bool(shop.rows("select * from mt_high_water_late_events"))

        await until(is_found)
    [report] = [each for each in caplog.records if each.name == "pymarten.events.late_events"]
    assert report.levelno == logging.ERROR
    assert "this is a bug" in report.getMessage()


@pytest.mark.baseline(f"{SKIPS}.an_event_committed_after_a_manual_advance_is_recorded")
async def test_moving_the_mark_by_hand(shop: Shop) -> None:
    late = shop.new_id()
    async with shop.late(late) as slow:
        await shop.append(shop.new_id(), 1)
        advance = await shop.store.advance_high_water_mark_to_latest()
        assert (advance.outcome, advance.skipped) == (AdvanceOutcome.ADVANCED, 1)
        [skip] = shop.rows("select * from mt_high_water_skips")
        assert (
            skip["starting_sequence"],
            skip["ending_sequence"],
            skip["reason"],
            skip["gaps"],
            skip["tenant_id"],
        ) == (
            0,
            2,
            "Manual",
            [1, 1],
            "",
        )
        await slow.commit()
    async with shop.store.projection_daemon(QUICK):

        def is_found() -> bool:
            return [row["seq_id"] for row in shop.rows("select * from mt_high_water_late_events")] == [1]

        await until(is_found)


@pytest.mark.baseline(
    f"{SKIPS}.a_skipped_range_that_stays_empty_past_the_window_is_closed_and_not_checked_again",
    f"{SKIPS}.with_no_open_skip_holding_gaps_the_probe_still_closes_skips_and_hands_out_repairs",
)
async def test_looking_ends(shop: Shop) -> None:
    await shop.append(shop.new_id(), 1)
    shop.rows(
        "insert into mt_high_water_skips (ending_sequence, starting_sequence, gaps, timestamp) values"
        " (10, 5, '{6,7}', now() - interval '2 hours'), (20, 15, '{}', now()), (30, 25, null, now()),"
        " (40, 35, '{36,37}', now())"
    )
    async with shop.store.projection_daemon(QUICK):

        def are_closed() -> bool:
            rows = shop.rows("select ending_sequence as number from mt_high_water_skips where closed_at is null")
            return [row["number"] for row in rows] == [40]

        await until(are_closed)


@pytest.mark.baseline(f"{SKIPS}.late_event_detection_is_off_by_default_and_skips_are_still_recorded")
async def test_without_detection(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    shop = Shop(marten_databases.new(options), options)
    late = shop.new_id()
    async with shop.store, shop.late(late) as slow, shop.store.projection_daemon(QUICK):
        await shop.append(shop.new_id(), 1)
        await shop.store.wait_for_non_stale_projection_data(SOON)
        await slow.commit()
        await asyncio.sleep(0.4)
        assert await shop.total(late) is None
        assert [row["reason"] for row in shop.rows("select * from mt_high_water_skips")] == ["LiveTransaction"]
        assert shop.rows("select * from mt_high_water_late_events") == []


@pytest.mark.baseline(
    f"{RETENTION}.with_detection_on_only_skips_closed_past_the_retention_are_deleted",
    f"{RETENTION}.with_detection_off_skips_recorded_past_the_retention_are_deleted_open_or_closed",
    f"{RETENTION}.late_events_are_deleted_past_the_retention_once_repaired_and_no_open_skip_covers_them",
    f"{RETENTION}.a_null_retention_keeps_every_row",
    "DaemonTests.high_water_skip_retention.the_retention_is_configurable_but_never_shorter_than_the_detection_window",
)
@pytest.mark.parametrize("retention", [timedelta(days=7), timedelta(days=5), None])
@pytest.mark.parametrize("detects", [True, False])
async def test_old_notes_are_deleted(
    marten_databases: MartenDatabases, monkeypatch: pytest.MonkeyPatch, retention: timedelta | None, *, detects: bool
) -> None:
    # The window keeps the open skip open.
    detection = replace(DETECTION, window=timedelta(days=6.5)) if detects else None
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, late_events=detection)
    shop = Shop(marten_databases.new(options), options)
    async with shop.store:
        await shop.append(shop.new_id(), 1)
        shop.rows(
            "insert into mt_high_water_skips (ending_sequence, starting_sequence, gaps, timestamp, closed_at) values"
            " (1010, 1005, '{1006,1007}', now() - interval '9 days', now() - interval '8 days'),"
            " (1020, 1015, '{1016,1017}', now() - interval '9 days', now() - interval '6 days'),"
            " (1030, 1025, '{1026,1027}', now() - interval '5 days', null),"
            " (1040, 1035, '{1036,1037}', now() - interval '8 days', null)"
        )
        shop.rows(
            "insert into mt_high_water_late_events (seq_id, tenant_id, stream_id, event_type, skip_starting_sequence,"
            " skip_ending_sequence, repaired_projections, detected_at)"
            " select n, '*DEFAULT*', gen_random_uuid()::text, 'counted', n, n, names,"
            " now() - make_interval(days => days) from (values (1006, array['Counter'], 8),"
            " (1016, array['Counter'], 6), (1026, array['Counter'], 8)) as rows (n, names, days)"
        )
        quick = replace(QUICK, skip_retention=retention)
        # Without detection, the daemon would take up to a minute to begin.
        monkeypatch.setattr(daemon, "_PURGE_CHECK", timedelta(milliseconds=100))
        async with shop.store.projection_daemon(quick):
            await asyncio.sleep(0.6)
        skips = {row["ending_sequence"] for row in shop.rows("select * from mt_high_water_skips")}
        late = {row["seq_id"] for row in shop.rows("select * from mt_high_water_late_events")}
        if retention is None:
            assert (skips, late) == ({1010, 1020, 1030, 1040}, {1006, 1016, 1026})
        elif detects:
            # Notes are kept at least as long as events are looked for.
            assert (skips, late) == ({1020, 1030, 1040}, {1016, 1026})
        elif retention == timedelta(days=7):
            assert (skips, late) == ({1020, 1030}, {1016, 1026})
        else:
            assert (skips, late) == (set(), {1026})


@pytest.mark.baseline(
    f"{COMPACTING}.an_open_skip_with_the_events_in_its_gaps_refuses_compaction",
    f"{COMPACTING}.a_closed_skip_allows_compaction",
    f"{COMPACTING}.an_open_skip_outside_the_events_allows_compaction",
    f"{COMPACTING}.an_open_skip_over_the_events_whose_gaps_miss_them_allows_compaction",
    f"{COMPACTING}.open_skips_are_not_checked_without_late_event_detection",
)
@pytest.mark.parametrize("detects", [True, False])
async def test_compacting_waits(marten_databases: MartenDatabases, options: StoreOptions, *, detects: bool) -> None:
    options = replace(options, late_events=DETECTION if detects else None)
    shop = Shop(marten_databases.new(options), options)
    stream = shop.new_id()
    async with shop.store:
        await shop.append(stream, 1, 2, 3)
        async with shop.store.projection_daemon(replace(QUICK, skip_retention=None)):
            await shop.store.wait_for_non_stale_projection_data(SOON)
        shop.rows(
            "insert into mt_high_water_skips (ending_sequence, starting_sequence, tenant_id, gaps, closed_at) values"
            " (8, 0, '', '{1,3}', now()), (108, 100, '', '{101,105}', null), (9, 0, '', '{4,9}', null),"
            " (10, 0, 'another', '{1,9}', null), (11, 0, '', '{2,2,5,6}', null)"
        )
        async with shop.store.lightweight_session(tenant=shop.tenant) as session:
            if detects:
                with pytest.raises(
                    OpenSkipError, match=r"its events 2 may have .* gone from 0 to 11 without"
                ) as caught:
                    await session.events.compact_stream(shop.counter, stream)
                assert caught.value.sequences == (2,)
                shop.rows("update mt_high_water_skips set closed_at = now() where ending_sequence = 11")
            assert await session.events.compact_stream(shop.counter, stream)
            await session.save_changes()
            assert len(await session.events.fetch_stream(stream)) == 1


@pytest.mark.baseline(
    f"{SKIPS}.only_the_node_running_the_lead_shard_records_late_events",
    f"{SKIPS}.nothing_is_recorded_when_no_range_was_skipped",
    f"{RETENTION}.the_node_running_the_lead_shard_purges_on_its_high_water_poll",
    f"{RETENTION}.a_detector_without_a_daemon_never_purges_from_the_poll",
    f"{RETENTION}.the_first_owner_poll_purges_after_startup_polls_ran_before_any_shard_was_running",
    f"{RETENTION}.purge_runs_as_soon_as_ownership_is_acquired_rather_than_waiting_the_purge_interval",
)
async def test_daemons_that_share_the_work(shop: Shop, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the one that runs the first projection looks for late events, and forgets what is old."""

    def daemon_for(projection: str) -> tuple[ProjectionDaemon, AsyncMock, AsyncMock]:
        one = shop.store.projection_daemon(replace(QUICK, only=frozenset({projection})))
        log = one._late_events
        find, purge = AsyncMock(wraps=log.find), AsyncMock(wraps=log.purge)
        monkeypatch.setattr(log, "find", find)
        monkeypatch.setattr(log, "purge", purge)
        return one, find, purge

    def is_noted() -> bool:
        return bool(shop.rows("select seq_id from mt_high_water_late_events"))

    await shop.append(shop.new_id(), 1)
    shop.rows(
        "insert into mt_high_water_late_events (seq_id, tenant_id, stream_id, event_type, skip_starting_sequence,"
        " skip_ending_sequence, repaired_projections, detected_at) values"
        " (900, '*DEFAULT*', gen_random_uuid()::text, 'counted', 1, 2, %(names)s, now() - interval '9 days')",
        names=[shop.counter.__name__],
    )
    first, first_finds, first_purges = daemon_for(shop.counter.__name__)
    second, second_finds, second_purges = daemon_for("Tallies")
    async with second:
        await asyncio.sleep(0.5)
        assert is_noted()
        async with first:
            await until(lambda: not is_noted())
            await asyncio.sleep(0.3)
    assert first_finds.await_count > 1
    assert first_purges.await_count == 1
    assert second_finds.await_count == second_purges.await_count == 0


@pytest.mark.baseline(
    "DaemonTests.late_event_recovery_and_archived_streams.an_archived_stream_inside_an_open_skip_is_still_recorded_as_late"
)
@pytest.mark.parametrize("partitioned", [False, True])
async def test_late_events_of_an_archived_stream(
    marten_databases: MartenDatabases, options: StoreOptions, *, partitioned: bool
) -> None:
    options = replace(options, partition_archived_streams=partitioned)
    shop = Shop(marten_databases.new(options), options)
    async with shop.store:
        stream = shop.new_id()
        await shop.append(stream, 1, 2, 3)
        shop.rows(
            "insert into mt_high_water_skips (ending_sequence, starting_sequence, reason, gaps, timestamp)"
            " values (10, 0, 'LiveTransaction', array[1, 3]::bigint[], now())"
        )
        async with shop.store.lightweight_session(tenant=shop.tenant) as session:
            session.events.archive_stream(stream)
            await session.save_changes()
        async with shop.store.projection_daemon(QUICK):
            await until(lambda: len(shop.rows("select seq_id from mt_high_water_late_events")) == 3)


@pytest.mark.baseline(f"{SKIPS}.open_skips_are_found_through_a_partial_index")
async def test_open_skips_have_an_index(shop: Shop) -> None:
    await shop.store.storage.apply_all_configured_changes_to_database()
    found = shop.rows("select indexdef from pg_indexes where tablename = 'mt_high_water_skips'")
    assert [row for row in found if "WHERE (closed_at IS NULL)" in row["indexdef"]]
    await shop.store.storage.assert_database_matches_configuration()
