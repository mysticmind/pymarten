"""Statements read no more partitions and events than they need, however many tenants there are."""

import re
from collections.abc import AsyncIterator, Iterator
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    LateEventDetection,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
)
from pymarten.events import late_events
from tests.database import MartenDatabases

SUITE = "TenantPartitionedEventsTests"
TENANTS = ["red", "green", "blue"]
EVENTS, GAP = 2000, 1000


class Bumped(BaseModel):
    pass


class Bumps(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def bumped(self, _: Bumped) -> None:
        self.count += 1


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"plans_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        partition_events_by_tenant=True,
        late_events=LateEventDetection(),
    )
    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(Bumps, SnapshotLifecycle.INLINE)
        await store.storage.add_tenants(TENANTS)
        yield store


async def bump(store: DocumentStore, tenant: str, stream: UUID, times: int) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *(Bumped() for _ in range(times)))
        await session.save_changes()


def nodes(plan: dict[str, Any], above: tuple[str, ...] = ()) -> Iterator[tuple[dict[str, Any], tuple[str, ...]]]:
    yield plan, above
    for each in plan.get("Plans", []):
        yield from nodes(each, (*above, plan["Node Type"]))


@pytest.mark.baseline(
    f"{SUITE}.Bug_6306_late_event_probe_per_gap_lookup.the_probe_looks_up_each_gap_by_index_and_records_the_late_event"
)
async def test_the_search_for_late_events_reads_only_the_gaps(store: DocumentStore, conninfo: str) -> None:
    for tenant in TENANTS:
        await bump(store, tenant, uuid4(), EVENTS)
    log = late_events.LateEventLog(store._require_open()[0])
    schema = sql.Identifier(store.options.schema)
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:

        async def execute(query: str) -> psycopg.AsyncCursor[Any]:
            return await connection.execute(sql.SQL(query).format(s=schema, gap=GAP, last=EVENTS))

        await execute("create table {s}.held as select * from {s}.mt_events where tenant_id = 'red' and seq_id = {gap}")
        await execute("delete from {s}.mt_events where tenant_id = 'red' and seq_id = {gap}")
        await execute(
            "insert into {s}.mt_high_water_skips (ending_sequence, tenant_id, starting_sequence, reason, gaps)"
            " values ({last}, 'red', 5, 'LiveTransaction', array[{gap}, {gap}])"
        )
        await execute("analyze {s}.mt_events")
        explain = sql.SQL("explain (analyze, format json) ") + log._query(late_events._RECORD)
        [[[plan]]] = await (await connection.execute(explain)).fetchall()
        reads = [each for each in nodes(plan["Plan"]) if each[0].get("Relation Name", "").startswith("mt_events")]
        assert reads
        for node, above in reads:
            assert not {"Hash Join", "Merge Join"} & set(above)
            assert "low" in node.get("Index Cond", "") or node["Actual Rows"] * node["Actual Loops"] <= 1

        await execute("insert into {s}.mt_events select * from {s}.held")
        for _ in range(2):
            await log.find(connection, timedelta(hours=1))
            found = await execute(
                "select seq_id, tenant_id, skip_starting_sequence, skip_ending_sequence, skip_reason"
                " from {s}.mt_high_water_late_events"
            )
            assert await found.fetchall() == [(GAP, "red", 5, EVENTS, "LiveTransaction")]


@pytest.mark.baseline(
    f"{SUITE}.Bug_6317_inline_snapshot_upsert_prunes_mt_streams"
    ".the_upsert_plans_only_the_writing_tenants_mt_streams_partition"
)
async def test_a_save_reads_only_the_partitions_of_its_tenant(
    store: DocumentStore, conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    stream, sent = uuid4(), list[tuple[Any, Any]]()
    for tenant in TENANTS:
        await bump(store, tenant, stream, 1)
    execute, executemany = psycopg.AsyncCursor.execute, psycopg.AsyncCursor.executemany

    async def one(self: Any, query: Any, params: Any = None, **settings: Any) -> object:  # noqa: ANN401
        sent.append((query, params))
        return await execute(self, query, params, **settings)

    async def many(self: Any, query: Any, rows: Any, **settings: Any) -> None:  # noqa: ANN401
        rows = list(rows)
        sent.extend((query, row) for row in rows)
        await executemany(self, query, rows, **settings)

    with monkeypatch.context() as patch:
        patch.setattr(psycopg.AsyncCursor, "execute", one)
        patch.setattr(psycopg.AsyncCursor, "executemany", many)
        async with store.lightweight_session(tenant="red") as session:
            fetched = await session.events.fetch_for_writing(Bumps, stream)
            fetched.append(Bumped())
            await session.save_changes()
            assert len(await session.events.fetch_stream(stream)) == 2
    upserts, partitions = 0, set[str]()
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:
        for query, params in sent:
            text = query.as_string(connection) if isinstance(query, sql.Composable) else str(query)
            is_upsert = "insert into" in text and "mt_doc_bumps" in text
            upserts += is_upsert
            if is_upsert or re.search(r"mt_(streams|events)\b", text):
                plan = await (await connection.execute(sql.SQL("explain ") + query, params)).fetchall()
                lines = "\n".join(line for (line,) in plan)
                found = re.findall(r"\bon (?:\w+\.)?(mt_(?:streams|events)_\w+)", lines)
                partitions.update(found)
    assert upserts == 1
    assert partitions == {"mt_streams_red", "mt_events_red"}


PROBING = "DaemonTests.late_events_in_skipped_ranges"


@pytest.mark.baseline(
    f"{PROBING}.the_probe_reads_mt_events_only_through_the_recorded_gaps",
    f"{PROBING}.skips_without_gaps_never_make_the_probe_read_mt_events",
    f"{PROBING}.with_no_open_skip_holding_gaps_recording_reads_neither_the_skips_nor_mt_events",
)
async def test_the_search_for_late_events_of_many_tenants(conninfo: str) -> None:
    """Among them are skips that Marten 9 has noted, without the gaps in them."""
    options = StoreOptions(
        schema=f"plans_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        late_events=LateEventDetection(),
    )
    async with DocumentStore(conninfo, options) as store:
        for tenant in range(20):
            await bump(store, f"tenant{tenant}", uuid4(), 100)
        log = late_events.LateEventLog(store._require_open()[0])
    schema = sql.Identifier(options.schema)
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:

        async def execute(query: str) -> list[Any]:
            cursor = await connection.execute(sql.SQL(query).format(s=schema))
            return await cursor.fetchall() if cursor.description else []

        async def events_read() -> list[tuple[dict[str, Any], tuple[str, ...]]]:
            explain = sql.SQL("explain (analyze, format json) ") + log._query(late_events._RECORD)
            async with connection.transaction(force_rollback=True):
                [[[plan]]] = await (await connection.execute(explain)).fetchall()
            return [
                (node, above)
                for node, above in nodes(plan["Plan"])
                if node.get("Relation Name") == "mt_events" and node["Actual Loops"]
            ]

        skips = "insert into {s}.mt_high_water_skips (ending_sequence, tenant_id, starting_sequence, reason, gaps"
        await execute("analyze {s}.mt_high_water_skips")
        await execute(
            "insert into {s}.mt_high_water_skips (ending_sequence, tenant_id, starting_sequence)"
            " select n, '', n - 1 from generate_series(2, 1000) n"
        )
        await execute(f"{skips}, closed_at) values (2000, '', 1, 'Proven', array[2, 3], now())")
        assert not await events_read()

        await execute(f"{skips}) values (1500, '', 5, 'Proven', array[700, 700])")
        found = await events_read()
        assert found
        for node, above in found:
            assert not {"Hash Join", "Merge Join"} & set(above)
            assert "low" in node.get("Index Cond", "") or node["Actual Rows"] * node["Actual Loops"] <= 1
        await log.find(connection, timedelta(hours=1))
        assert await execute("select seq_id, skip_reason from {s}.mt_high_water_late_events") == [(700, "Proven")]
        assert await execute("select ending_sequence from {s}.mt_high_water_skips where closed_at is null") == [(1500,)]
