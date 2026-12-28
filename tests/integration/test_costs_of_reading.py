"""What it costs to count events, and to load no documents in a projection."""

import logging
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    EventProjection,
    EventSpan,
    ProjectionLifecycle,
    StoreOptions,
    TenancyStyle,
    projects,
)
from tests.database import MartenDatabases

QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=20), slow_polling=timedelta(milliseconds=50))


class Named(BaseModel):
    name: str


class Badge(BaseModel):
    id: UUID
    name: str = ""


def new_store(databases: MartenDatabases, **settings: Any) -> DocumentStore:  # noqa: ANN401
    schema = f"costs_{uuid4().hex}"
    options = StoreOptions(schema=schema, auto_create=AutoCreate.CREATE_OR_UPDATE, **settings)
    return DocumentStore(databases.empty(), options)


async def name_them(store: DocumentStore, *names: str, tenant: str | None = None) -> UUID:
    stream = uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.start_stream(stream, *(Named(name=name) for name in names))
        await session.save_changes()
    return stream


@pytest.mark.baseline("EventSourcingTests.event_range_counts_query_plan.a_range_count_reads_the_seq_id_index")
@pytest.mark.parametrize("partitioned", [False, True])
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_a_range_is_counted_with_the_index(
    marten_databases: MartenDatabases, monkeypatch: pytest.MonkeyPatch, tenancy: TenancyStyle, *, partitioned: bool
) -> None:
    tenants = ["acme", "globex"] if tenancy is TenancyStyle.CONJOINED else [None]
    async with new_store(marten_databases, tenancy=tenancy, partition_archived_streams=partitioned) as store:
        for tenant in tenants:
            await name_them(store, "one", tenant=tenant)
        archived = await name_them(store, "old", tenant=tenants[0])
        async with store.lightweight_session(tenant=tenants[0]) as session:
            session.events.archive_stream(archived)
            await session.save_changes()
        fill = sql.SQL("""
            insert into {schema}.mt_events
                (seq_id, id, stream_id, version, data, type, timestamp, tenant_id, mt_dotnet_type, is_archived)
            select nextval({sequence}), gen_random_uuid(), stream_id, 1000 + g, data, type, timestamp, tenant_id,
                mt_dotnet_type, is_archived
            from {schema}.mt_events, generate_series(1, 20000) g
        """).format(
            schema=sql.Identifier(store.options.schema),
            sequence=sql.Literal(f"{store.options.schema}.mt_events_sequence"),
        )
        async with await psycopg.AsyncConnection.connect(marten_databases.empty(), autocommit=True) as connection:
            await connection.execute(fill)
            await connection.execute(sql.SQL("analyze {}.mt_events").format(sql.Identifier(store.options.schema)))
        span = EventSpan(10_000, 10_200, tenants[0])
        [counted] = await store.count_events(span)
        assert 0 <= counted <= 200
        execute = psycopg.AsyncCursor.execute

        async def explain(self: Any, query: Any, *args: Any, **settings: Any) -> object:  # noqa: ANN401
            if isinstance(query, sql.Composed) and "unnest" in query.as_string():
                query = sql.SQL("explain ") + query
            return await execute(self, query, *args, **settings)

        monkeypatch.setattr(psycopg.AsyncCursor, "execute", explain)
        plan = "\n".join(map(str, await store.count_events(span)))
    assert "Index" in plan
    assert "Seq Scan" not in plan
    assert "Aggregate" in plan
    if partitioned:
        assert "mt_events_archived" not in plan


@pytest.mark.baseline("DaemonTests.projection_session_load_many_with_no_ids.no_ids_send_no_command")
async def test_a_projection_that_loads_nothing(
    marten_databases: MartenDatabases, caplog: pytest.LogCaptureFixture
) -> None:
    asked: list[tuple[int, int]] = []

    class Badges(EventProjection):
        @projects
        async def on_named(self, event: Named, session: DocumentSession) -> Badge:
            def reads() -> int:
                return sum("from" in text and "mt_doc_badge" in text for text in map(str.lower, caplog.messages))

            before = reads()
            assert await session.load_many(Badge, []) == []
            without = reads() - before
            assert await session.load_many(Badge, [uuid4()]) == []
            asked.append((without, reads() - before))
            return Badge(id=uuid4(), name=event.name)

    async with new_store(marten_databases) as store:
        store.projections.add(Badges(), ProjectionLifecycle.ASYNC)
        await name_them(store, "ann")
        with caplog.at_level(logging.DEBUG, "pymarten.sql"):
            await store.projection_daemon(QUICK).catch_up()
        async with store.query_session() as session:
            assert [badge.name for badge in await session.query(Badge).to_list()] == ["ann"]
    assert asked == [(0, 1)]
