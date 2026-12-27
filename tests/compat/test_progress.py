"""Each side can wait for the daemon of the other one, and learns from it why a projection does not go on."""

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from functools import partial
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    EventPosition,
    SnapshotLifecycle,
    StoreOptions,
    WaitOutcome,
    applies,
)
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases

OPTIONS = DaemonOptions(
    fast_polling=timedelta(milliseconds=50), slow_polling=timedelta(milliseconds=100), park_failures=False
)
SOON = timedelta(seconds=30)


class WeightMeasured(BaseModel):
    fails: bool = False


class Weighing(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_measured(self, event: WeightMeasured) -> None:
        if event.fails:
            raise ValueError("too heavy")
        self.count += 1


type Dotnet = partial[dict[str, Any]]


@pytest.fixture
def options() -> StoreOptions:
    return StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


@pytest.fixture
def dotnet(dotnet_marten: DotnetMarten, conninfo: str, options: StoreOptions) -> Dotnet:
    return partial(dotnet_marten, "progress", conninfo, options, schema=options.schema, timeoutSeconds=30)


@pytest.fixture
async def store(conninfo: str, options: StoreOptions) -> AsyncIterator[DocumentStore]:
    store = DocumentStore(conninfo, options)
    store.projections.snapshot(Weighing, SnapshotLifecycle.ASYNC)
    async with store:
        yield store


async def append(store: DocumentStore, *, fails: bool = False) -> EventPosition:
    async with store.lightweight_session() as session:
        session.events.start_stream(None, WeightMeasured(fails=fails))
        await session.save_changes()
        assert session.last_appended_position is not None
        return session.last_appended_position


async def test_dotnet_waits_for_our_daemon(store: DocumentStore, dotnet: Dotnet) -> None:
    good = await append(store)
    assert await asyncio.to_thread(dotnet, start="wait", taken=str(good), timeoutSeconds=0) == {
        "status": "TimedOut",
        "sequence": None,
    }
    async with store.projection_daemon(OPTIONS):
        result = await asyncio.to_thread(dotnet, start="wait", taken=str(good))
        assert result == {"status": "Reached", "sequence": good.sequence}
        running = (await asyncio.to_thread(dotnet, start="progress"))["Weighing:All"]
        assert running == {
            "sequence": good.sequence,
            "status": "Running",
            "reason": None,
            "category": None,
            "event": None,
            "type": None,
            "heartbeat": True,
        }
        bad = await append(store, fails=True)
        assert (await asyncio.to_thread(dotnet, start="wait", taken=str(bad)))["status"] == "Paused"
        paused = (await asyncio.to_thread(dotnet, start="progress"))["Weighing:All"]
        assert "ValueError: too heavy" in paused.pop("reason")
        expected = {
            "sequence": good.sequence,
            "status": "Paused",
            "category": "ApplyEvent",
            "event": bad.sequence,
            "type": "weight_measured",
            "heartbeat": True,
        }
        assert paused == expected
    stopped = (await asyncio.to_thread(dotnet, start="progress"))["Weighing:All"]
    assert "too heavy" in stopped.pop("reason")
    assert stopped == expected


async def test_we_wait_for_the_daemon_of_dotnet(store: DocumentStore, dotnet: Dotnet) -> None:
    good = EventPosition.parse(dotnet(start="append", stream=uuid4())["position"])
    assert (good.sequence, good.tenant_id) == (1, "*DEFAULT*")
    waiting = asyncio.create_task(store.wait_for_projections(good, Weighing, timeout=SOON))
    await asyncio.to_thread(dotnet, start="run", taken=str(good))
    assert (await waiting).reached

    bad = EventPosition.parse(dotnet(start="append", stream=uuid4(), broken=True)["position"])
    waiting = asyncio.create_task(store.wait_for_projections(bad, Weighing, timeout=SOON))
    await asyncio.to_thread(dotnet, start="run", taken=str(bad))
    assert (await waiting).outcome is WaitOutcome.PAUSED
    [progress] = [row for row in await store.projection_progress() if row.name == "Weighing:All"]
    assert (progress.sequence, progress.status) == (good.sequence, "Paused")
    assert progress.failure is not None
    assert progress.failure.category == "ApplyEvent"
    assert (progress.failure.event_sequence, progress.failure.event_type) == (bad.sequence, "weight_measured")


async def test_we_forget_a_failure_of_dotnet_once_it_is_repaired(store: DocumentStore, dotnet: Dotnet) -> None:
    bad = EventPosition.parse(dotnet(start="append", stream=uuid4(), broken=True)["position"])
    await asyncio.to_thread(dotnet, start="run", taken=str(bad))
    assert (await asyncio.to_thread(dotnet, start="progress"))["Weighing:All"]["category"] == "ApplyEvent"
    await store.mark_events_as_skipped([bad.sequence])
    async with store.projection_daemon(OPTIONS):
        assert (await store.wait_for_projections(bad, Weighing, timeout=SOON)).reached
    found = (await asyncio.to_thread(dotnet, start="progress"))["Weighing:All"]
    assert (found["sequence"], found["status"], found["category"]) == (bad.sequence, "Stopped", None)
