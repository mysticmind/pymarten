"""If one side goes on without an event, the other one finds it when it turns up."""

import asyncio
from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg.rows import dict_row

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    LateEventDetection,
    NewStream,
    SnapshotLifecycle,
    StoreOptions,
)
from tests.compat.bridge import DotnetMarten
from tests.compat.test_progress import Weighing, WeightMeasured
from tests.database import MartenDatabases

OPTIONS = StoreOptions(
    auto_create=AutoCreate.CREATE_OR_UPDATE, late_events=LateEventDetection(interval=timedelta(milliseconds=100))
)
QUICK = DaemonOptions(
    fast_polling=timedelta(milliseconds=50),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=200),
    skip_live_gap_after=timedelta(milliseconds=300),
)


def rows(conninfo: str, table: str) -> list[dict[str, Any]]:
    with psycopg.connect(conninfo, row_factory=dict_row) as connection:
        found = connection.execute(f"select * from {table}").fetchall()  # noqa: S608
    return [{name: value for name, value in row.items() if name not in {"timestamp", "detected_at"}} for row in found]


@pytest.mark.parametrize("python_skips", [True, False])
@pytest.mark.parametrize("python_finds", [True, False])
async def test_what_one_side_skipped(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, *, python_skips: bool, python_finds: bool
) -> None:
    conninfo = marten_databases.new(StoreOptions())
    late, other = uuid4(), uuid4()
    store = DocumentStore(conninfo, OPTIONS)
    store.projections.snapshot(Weighing, SnapshotLifecycle.ASYNC)

    async def run_daemon(python: bool, until: Callable[[], bool]) -> None:
        if not python:
            options = replace(OPTIONS, late_events=None)
            await asyncio.to_thread(
                dotnet_marten, "progress", conninfo, options, schema="public", start="look", runSeconds=3
            )
            assert until()
            return
        async with asyncio.timeout(20), store.projection_daemon(QUICK):
            while not until():  # noqa: ASYNC110
                await asyncio.sleep(0.05)

    def found() -> list[dict[str, Any]]:
        return rows(conninfo, "mt_high_water_late_events")

    async with store, await psycopg.AsyncConnection.connect(conninfo) as slow:
        await store.storage.apply_all_configured_changes_to_database()
        await store.bulk_insert_streams([NewStream(id=late, events=[WeightMeasured()])], connection=slow)
        await store.bulk_insert_streams([NewStream(id=other, events=[WeightMeasured()])])
        await run_daemon(python_skips, lambda: bool(rows(conninfo, "mt_high_water_skips")))
        assert rows(conninfo, "mt_high_water_skips") == [
            {
                "ending_sequence": 2,
                "tenant_id": "",
                "starting_sequence": 0,
                "reason": "LiveTransaction",
                "gaps": [1, 1],
                "closed_at": None,
            }
        ]
        await slow.commit()
        await run_daemon(python_finds, lambda: bool(found()) and bool(found()[0]["repaired_projections"]))
        assert found() == [
            {
                "seq_id": 1,
                "tenant_id": "*DEFAULT*",
                "stream_id": str(late),
                "event_type": "weight_measured",
                "skip_starting_sequence": 0,
                "skip_ending_sequence": 2,
                "skip_reason": "LiveTransaction",
                "repaired_projections": ["Weighing"],
            }
        ]
        async with store.query_session() as session:
            assert await session.load(Weighing, late) == Weighing(id=late, count=1)
