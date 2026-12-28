"""What the health checks answer in the scenarios of ``DaemonTests.ManualOnly``."""

from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, SnapshotLifecycle, StoreOptions, applies
from pymarten.health import HighWaterCheck, ProjectionLagCheck
from tests.compliance.test_health import HEALTHY, UNHEALTHY, Clock, fall_behind, status, write
from tests.database import MartenDatabases

LAG = "DaemonTests.ManualOnly.AsyncDaemonHealthCheckExtensionsTests"
MARK = "DaemonTests.ManualOnly.HighWaterHealthCheckTests"
PATIENCE = timedelta(seconds=30)


class Fake(BaseModel):
    pass


class Irrelevant(BaseModel):
    pass


class First(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_fake(self, _: Fake) -> None:
        self.count += 1


class Second(First):
    pass


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


@pytest.fixture
def clock() -> Clock:
    return Clock()


def open_store(conninfo: str, *models: type[BaseModel]) -> DocumentStore:
    store = DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE))
    for model in models:
        store.projections.snapshot(model, SnapshotLifecycle.ASYNC)
    return store


async def append(store: DocumentStore, count: int, event: type[BaseModel] = Fake) -> None:
    async with store.lightweight_session() as session:
        session.events.append(uuid4(), *(event() for _ in range(count)))
        await session.save_changes()


def set_mark(conninfo: str, sequence: int) -> None:
    write(
        conninfo,
        "insert into mt_event_progression (name, last_seq_id) values ('HighWaterMark', %s)"
        " on conflict (name) do update set last_seq_id = excluded.last_seq_id, last_updated = now()",
        sequence,
    )


@pytest.mark.baseline(
    f"{LAG}.should_be_healthy_without_events", f"{LAG}.should_be_healthy_with_one_projection_no_relevant_events"
)
async def test_nothing_to_do(conninfo: str) -> None:
    async with open_store(conninfo, First) as store:
        check = ProjectionLagCheck(store)
        await store.projection_daemon().catch_up()
        assert await status(check) is HEALTHY
        await append(store, 1, Irrelevant)
        await store.projection_daemon().catch_up()
        assert await status(check) is HEALTHY


@pytest.mark.baseline(
    f"{LAG}.should_be_healthy_with_all_projections_caught_up",
    f"{LAG}.should_be_unhealthy_with_no_projection_lag_allowed",
    f"{LAG}.should_be_unhealthy_with_one_projection_lagging",
)
async def test_projections_behind_the_mark(conninfo: str) -> None:
    async with open_store(conninfo, First, Second) as store:
        await append(store, 100)
        await store.projection_daemon().catch_up()
        assert await status(ProjectionLagCheck(store, max_event_lag=1)) is HEALTHY
        assert await status(ProjectionLagCheck(store, max_event_lag=0)) is UNHEALTHY
        fall_behind(conninfo, "Second:All", 100)
        report = await ProjectionLagCheck(store, max_event_lag=1)()
        assert report.status is UNHEALTHY
        assert report.details == {"late": ["Second:All"]}


@pytest.mark.parametrize(
    ("waits", "moves", "expected"),
    [
        pytest.param(
            timedelta(0),
            False,
            HEALTHY,
            marks=pytest.mark.baseline(
                f"{LAG}.should_be_healthy_with_one_projection_lagging_but_within_max_same_lag_time"
            ),
        ),
        pytest.param(
            PATIENCE + timedelta(milliseconds=1),
            False,
            UNHEALTHY,
            marks=pytest.mark.baseline(
                f"{LAG}.should_be_unhealthy_with_one_projection_lagging_for_more_than_max_same_lag_time"
            ),
        ),
        pytest.param(
            PATIENCE + timedelta(milliseconds=1),
            True,
            HEALTHY,
            marks=pytest.mark.baseline(
                f"{LAG}.should_be_healthy_with_one_projection_lagging_for_more_than_max_same_lag_time_but_progressing"
            ),
        ),
    ],
)
async def test_lagging_for_a_while(
    conninfo: str, clock: Clock, waits: timedelta, *, moves: bool, expected: object
) -> None:
    async with open_store(conninfo, First, Second) as store:
        await append(store, 100)
        await store.projection_daemon().catch_up()
        fall_behind(conninfo, "Second:All", 100)
        check = ProjectionLagCheck(store, max_event_lag=1, max_same_lag_time=PATIENCE, clock=clock)
        assert await status(check) is HEALTHY
        if moves:
            fall_behind(conninfo, "Second:All", 99)
        clock.now += waits
        assert await status(check) is expected


@pytest.mark.baseline(f"{MARK}.healthy_when_no_async_projections_even_if_mark_is_stuck")
async def test_a_mark_that_nobody_needs(conninfo: str, clock: Clock) -> None:
    async with open_store(conninfo) as store:
        await append(store, 20)
        set_mark(conninfo, 1)
        check = HighWaterCheck(store, stale_after=PATIENCE, clock=clock)
        for _ in range(2):
            assert await status(check) is HEALTHY
            clock.now += 2 * PATIENCE


@pytest.mark.parametrize(
    ("first", "later", "expected"),
    [
        pytest.param(20, 20, HEALTHY, marks=pytest.mark.baseline(f"{MARK}.healthy_when_mark_is_caught_up")),
        pytest.param(1, 10, HEALTHY, marks=pytest.mark.baseline(f"{MARK}.healthy_when_mark_advances_before_threshold")),
        pytest.param(
            1,
            1,
            UNHEALTHY,
            marks=pytest.mark.baseline(
                f"{MARK}.healthy_within_grace_window_when_mark_first_seen_behind",
                f"{MARK}.unhealthy_when_mark_stuck_behind_past_threshold",
            ),
        ),
    ],
)
async def test_a_mark_behind_the_events(conninfo: str, clock: Clock, first: int, later: int, expected: object) -> None:
    async with open_store(conninfo, First) as store:
        await append(store, 20)
        set_mark(conninfo, first)
        check = HighWaterCheck(store, stale_after=PATIENCE, clock=clock)
        assert await status(check) is HEALTHY
        set_mark(conninfo, later)
        clock.now += 2 * PATIENCE
        assert await status(check) is expected


@pytest.mark.baseline(f"{MARK}.the_extended_progression_heartbeat_column_is_never_consulted")
async def test_a_heartbeat_does_not_hide_a_stuck_mark(conninfo: str, clock: Clock) -> None:
    async with open_store(conninfo, First) as store:
        await append(store, 20)
        set_mark(conninfo, 1)
        check = HighWaterCheck(store, stale_after=PATIENCE, clock=clock)
        assert await status(check) is HEALTHY
        clock.now += 2 * PATIENCE
        write(conninfo, "update mt_event_progression set heartbeat = %s where name = 'HighWaterMark'", clock.now)
        with psycopg.connect(conninfo) as connection:
            assert connection.execute("select heartbeat from mt_event_progression").fetchall() == [(clock.now,)]
        assert await status(check) is UNHEALTHY
