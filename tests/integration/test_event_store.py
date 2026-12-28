"""Event store behaviour that the ported compliance suites do not cover yet."""

import asyncio
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    DEFAULT_TENANT,
    ArchivedStreamError,
    ConfigurationError,
    DocumentStore,
    SchemaMismatchError,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    TenancyStyle,
    UnknownEventTypeError,
)
from tests.database import MartenDatabases

CONJOINED = StoreOptions(tenancy=TenancyStyle.CONJOINED)


class Invoice(BaseModel):
    pass


class InvoiceIssued(BaseModel):
    total: Decimal
    due_in: timedelta


ISSUED = InvoiceIssued(total=Decimal("1234567890123.4500"), due_in=timedelta(days=30))


async def test_an_event_reads_back_exactly(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.for_options(StoreOptions())) as store:
        async with store.lightweight_session() as session:
            stream_id = session.events.start_stream(None, ISSUED, aggregate=Invoice)
            await session.save_changes()
        async with store.query_session() as session:
            [event] = await session.events.fetch_stream(stream_id)
            state = await session.events.fetch_stream_state(stream_id)

    assert event.data == ISSUED
    assert str(event.data.total) == "1234567890123.4500"
    assert (event.type_name, event.version, event.tenant_id) == ("invoice_issued", 1, DEFAULT_TENANT)
    assert event.sequence > 0
    assert state is not None
    assert state.aggregate_type == "invoice"


async def test_tenants_do_not_see_each_other(marten_databases: MartenDatabases) -> None:
    stream_id = uuid4()
    async with DocumentStore(marten_databases.for_options(CONJOINED), CONJOINED) as store:
        for tenant, count in (("acme", 1), ("globex", 2)):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(stream_id, *[ISSUED] * count)
                await session.save_changes()

        for tenant, count in (("acme", 1), ("globex", 2), ("initech", 0)):
            async with store.query_session(tenant=tenant) as session:
                events = await session.events.fetch_stream(stream_id)
                state = await session.events.fetch_stream_state(stream_id)
            assert [event.tenant_id for event in events] == [tenant] * count
            assert (state.version if state else 0) == count


async def test_a_multi_tenant_store_needs_a_tenant(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(marten_databases.for_options(CONJOINED), CONJOINED) as store:
        with pytest.raises(ConfigurationError, match="needs a tenant"):
            async with store.query_session():
                pass


async def test_a_failed_save_writes_nothing(marten_databases: MartenDatabases) -> None:
    taken, other = uuid4(), uuid4()
    async with DocumentStore(marten_databases.for_options(StoreOptions())) as store:
        async with store.lightweight_session() as session:
            session.events.start_stream(taken, ISSUED)
            await session.save_changes()
        async with store.lightweight_session() as session:
            session.events.append(other, ISSUED)
            session.events.start_stream(taken, ISSUED)
            with pytest.raises(StreamAlreadyExistsError):
                await session.save_changes()
        async with store.query_session() as session:
            assert await session.events.fetch_stream(other) == []


async def test_only_one_of_many_racing_starts_wins(marten_databases: MartenDatabases) -> None:
    stream_id = uuid4()
    async with DocumentStore(marten_databases.for_options(StoreOptions())) as store:

        async def start() -> None:
            async with store.lightweight_session() as session:
                session.events.start_stream(stream_id, ISSUED)
                await session.save_changes()

        results = await asyncio.gather(*(start() for _ in range(8)), return_exceptions=True)

    assert results.count(None) == 1
    assert sum(isinstance(result, StreamAlreadyExistsError) for result in results) == 7


async def test_concurrent_appends_all_arrive(marten_databases: MartenDatabases) -> None:
    first, second = uuid4(), uuid4()
    async with DocumentStore(marten_databases.for_options(StoreOptions())) as store:

        async def append(*streams: object) -> None:
            async with store.lightweight_session() as session:
                for stream in streams:
                    session.events.append(stream, ISSUED)  # type: ignore[arg-type]
                await session.save_changes()

        await append(first, second)
        # In opposite orders, which would deadlock if the streams were not locked in a fixed order.
        await asyncio.gather(*(append(*((first, second) if n % 2 else (second, first))) for n in range(20)))

        async with store.query_session() as session:
            for stream in (first, second):
                versions = [event.version for event in await session.events.fetch_stream(stream)]
                assert versions == list(range(1, 22))


async def test_an_archived_stream_refuses_events(marten_databases: MartenDatabases) -> None:
    stream_id = uuid4()
    conninfo = marten_databases.for_options(StoreOptions())
    async with DocumentStore(conninfo) as store, store.lightweight_session() as session:
        session.events.append(stream_id, ISSUED)
        await session.save_changes()
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            await connection.execute("update mt_streams set is_archived = true where id = %s", (stream_id,))

        session.events.append(stream_id, ISSUED)
        with pytest.raises(ArchivedStreamError):
            await session.save_changes()


@pytest.mark.parametrize("column", ["is_archived", "is_skipped"])
async def test_archived_and_skipped_events_are_left_out(marten_databases: MartenDatabases, column: str) -> None:
    stream_id = uuid4()
    conninfo = marten_databases.for_options(StoreOptions())
    async with DocumentStore(conninfo) as store, store.lightweight_session() as session:
        session.events.append(stream_id, ISSUED, ISSUED)
        await session.save_changes()
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            query = sql.SQL("update mt_events set {} = true where stream_id = %s and version = 1")
            await connection.execute(query.format(sql.Identifier(column)), (stream_id,))

        assert [event.version for event in await session.events.fetch_stream(stream_id)] == [2]


async def test_an_unregistered_event_type_is_reported(marten_databases: MartenDatabases) -> None:
    stream_id = uuid4()
    conninfo = marten_databases.for_options(StoreOptions())
    async with DocumentStore(conninfo) as store, store.lightweight_session() as session:
        session.events.append(stream_id, ISSUED)
        await session.save_changes()
    async with DocumentStore(conninfo) as store, store.query_session() as session:
        with pytest.raises(UnknownEventTypeError, match="invoice_issued"):
            await session.events.fetch_stream(stream_id)


async def test_a_stream_id_must_have_the_right_type(marten_databases: MartenDatabases) -> None:
    async with (
        DocumentStore(marten_databases.for_options(StoreOptions())) as store,
        store.lightweight_session() as session,
    ):
        with pytest.raises(ConfigurationError, match="GUID stream ids"):
            session.events.append("a-key", ISSUED)


@pytest.mark.parametrize(
    ("options", "problem"),
    [
        (StoreOptions(stream_identity=StreamIdentity.STRING), "stream ids are GUID, not STRING"),
        (CONJOINED, "event tenancy is SINGLE, not CONJOINED"),
        (
            StoreOptions(event_metadata=True),
            "does not record the causation_id, correlation_id, headers, user_name of events",
        ),
    ],
)
async def test_opening_a_store_checks_the_schema(
    marten_databases: MartenDatabases, options: StoreOptions, problem: str
) -> None:
    with pytest.raises(SchemaMismatchError, match=problem):
        async with DocumentStore(marten_databases.for_options(StoreOptions()), options):
            pass


async def test_a_missing_event_store_is_an_error_once_events_are_used(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(schema="elsewhere")
    async with DocumentStore(marten_databases.for_options(StoreOptions()), options) as store:
        async with store.query_session() as session:
            with pytest.raises(SchemaMismatchError, match="no Marten 10 event store"):
                await session.events.fetch_stream(uuid4())
        async with store.lightweight_session() as session:
            session.events.append(uuid4(), ISSUED)
            with pytest.raises(SchemaMismatchError, match="no Marten 10 event store"):
                await session.save_changes()
