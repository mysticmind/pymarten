"""Emptying a database, and filling it with initial data."""

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    EventStoreStatistics,
    ForeignKey,
    SnapshotLifecycle,
    StoreOptions,
    applies,
    fields,
)
from pymarten.events.tombstones import TombstoneWriter
from tests.database import MartenDatabases


class Company(BaseModel):
    id: int = 0
    name: str = ""


class User(BaseModel):
    id: str
    company_id: int | None = None


class Issue(BaseModel):
    id: str


class Begun(BaseModel):
    name: str


class Quest(BaseModel):
    id: UUID
    name: str = ""

    @applies
    def on_begun(self, event: Begun) -> None:
        self.name = event.name


async def add_company(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        if not await session.query(Company).where(fields(Company).name == "initial").count():
            session.store(Company(name="initial"))
            await session.save_changes()


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"clean_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, initial_data=(add_company,)
    )
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(Company)
    store.documents.register(User, foreign_keys=[ForeignKey("company_id", Company)])
    store.projections.snapshot(Quest, SnapshotLifecycle.ASYNC)
    async with store:
        yield store


async def _fill(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.store(company := Company(name="ACME"), Issue(id="a"), Issue(id="b"))
        await session.save_changes()
        session.store(User(id="a", company_id=company.id), User(id="b"))
        session.events.start_stream(None, Begun(name="Ring"), Begun(name="Sword"))
        await session.save_changes()


async def _counts(store: DocumentStore) -> list[int]:
    async with store.query_session() as session:
        return [await session.query(model).count() for model in (Company, User, Issue, Quest)]


async def _objects(store: DocumentStore) -> list[str]:
    async with await psycopg.AsyncConnection.connect(store._conninfo) as connection:
        query = r"""
            select relname from pg_class where relnamespace = %(schema)s::regnamespace and relname like 'mt\_%%'
            union all select proname from pg_proc where pronamespace = %(schema)s::regnamespace
        """
        cursor = await connection.execute(query, {"schema": store.options.schema})
        return [name for (name,) in await cursor.fetchall()]


@pytest.mark.baseline(
    "CoreTests.DocumentCleanerTests.delete_all_documents",
)
async def test_deletes_all_documents_but_no_events(store: DocumentStore) -> None:
    await _fill(store)
    await store.clean.delete_all_documents()
    assert await _counts(store) == [0, 0, 0, 0]
    assert (await store.fetch_event_store_statistics()).event_count == 2


@pytest.mark.baseline(
    "CoreTests.DocumentCleanerTests.clean_table",
)
async def test_deletes_documents_by_type_with_those_that_refer_to_them(store: DocumentStore) -> None:
    await _fill(store)
    await store.clean.delete_documents(Issue)
    assert await _counts(store) == [1, 2, 0, 0]
    await store.clean.delete_documents(Company)
    assert await _counts(store) == [0, 0, 0, 0]


@pytest.mark.baseline(
    "CoreTests.DocumentCleanerTests.delete_except_types",
    "CoreTests.DocumentCleanerTests.delete_except_types_async",
)
async def test_deletes_all_documents_except_some(store: DocumentStore) -> None:
    await _fill(store)
    await store.clean.delete_documents_except(Company, User)
    assert await _counts(store) == [1, 2, 0, 0]


@pytest.mark.baseline(
    "CoreTests.DocumentCleanerTests.delete_all_event_data",
    "CoreTests.DocumentCleanerTests.delete_all_event_data_async",
    "EventSourcingTests.event_statistics.fetch_from_empty_store",
)
async def test_deletes_all_events_and_starts_counting_again(store: DocumentStore) -> None:
    await _fill(store)
    await store.projection_daemon().catch_up()
    assert await store.projection_progress()
    await store.clean.delete_all_event_data()
    assert await store.fetch_event_store_statistics() == EventStoreStatistics(
        event_count=0, stream_count=0, event_sequence_number=1
    )
    assert await store.projection_progress() == []
    assert await _counts(store) == [1, 2, 2, 1]
    async with store.lightweight_session() as session:
        stream_id = session.events.start_stream(None, Begun(name="Ring"))
        await session.save_changes()
        [event] = await session.events.fetch_stream(stream_id)
    assert event.sequence == 1
    await store.projection_daemon().catch_up()
    assert (await _counts(store))[3] == 2


async def test_waits_for_tombstones_before_deleting_events(
    store: DocumentStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    write, written = TombstoneWriter._write, asyncio.Event()

    async def write_slowly(self: TombstoneWriter, sequences: tuple[int, ...], tenant_id: str) -> None:
        await asyncio.sleep(0.3)
        await write(self, sequences, tenant_id)
        written.set()

    monkeypatch.setattr(TombstoneWriter, "_write", write_slowly)
    async with store.lightweight_session() as session:
        stream_id = session.events.start_stream(None, Begun(name="Ring"))
        await session.save_changes()
        session.events.append(stream_id, Begun(name="Sword"))
        session.events.start_stream(stream_id, Begun(name="Ring"))
        with pytest.raises(Exception, match="already exists"):
            await session.save_changes()
    await store.clean.delete_all_event_data()
    await asyncio.wait_for(written.wait(), 5)
    assert (await store.fetch_event_store_statistics()).event_count == 0


@pytest.mark.baseline(
    "CoreTests.DocumentCleanerTests.completely_remove_document_type",
)
async def test_drops_the_table_of_a_type(store: DocumentStore) -> None:
    await _fill(store)
    await store.clean.completely_remove(Issue)
    assert "mt_doc_issue" not in await _objects(store)
    # It is created again.
    assert await _counts(store) == [1, 2, 0, 0]


@pytest.mark.baseline(
    "CoreTests.DocumentCleanerTests.completely_remove_everything",
    "CoreTests.DocumentCleanerTests.CanCleanSequences",
)
async def test_drops_everything(store: DocumentStore) -> None:
    await _fill(store)
    await store.clean.completely_remove_all()
    assert await _objects(store) == []
    await _fill(store)
    assert await _counts(store) == [1, 2, 2, 0]


@pytest.mark.baseline(
    "DocumentDbTests.reset_all_data_usage.reset_clears_and_sets_the_baseline",
)
async def test_resets_to_the_initial_data(store: DocumentStore) -> None:
    await _fill(store)
    for _ in range(2):
        await store.reset_all_data()
        assert await _counts(store) == [1, 0, 0, 0]
        assert (await store.fetch_event_store_statistics()).event_count == 0
    await store.populate_initial_data()
    assert await _counts(store) == [1, 0, 0, 0]


async def test_a_running_daemon_must_be_stopped_first(store: DocumentStore) -> None:
    async with store.projection_daemon():
        with pytest.raises(ConfigurationError, match="stop the daemon"):
            await store.clean.delete_all_event_data()
    await store.clean.delete_all_event_data()


async def test_the_store_need_not_be_open(store: DocumentStore) -> None:
    await _fill(store)
    other = DocumentStore(store._conninfo, StoreOptions(schema=store.options.schema))
    await other.clean.delete_all_documents()
    assert await _counts(store) == [0, 0, 0, 0]


@pytest.mark.baseline(
    "DocumentDbTests.hilo_prefetch_tests.resetting_the_floor_discards_a_block_reserved_below_it",
)
async def test_numeric_ids_continue_above_a_floor(store: DocumentStore) -> None:
    async def add() -> int:
        async with store.lightweight_session() as session:
            session.store(company := Company())
            await session.save_changes()
            return company.id

    assert await add() == 1
    await store.reset_hilo_sequence_floor(Company, 2500)
    assert await add() == 4001
    await store.reset_hilo_sequence_floor(Company, 10)
    assert await add() == 5001
    with pytest.raises(ConfigurationError, match="no numeric ids"):
        await store.reset_hilo_sequence_floor(User, 10)


async def test_the_high_water_mark_can_be_ahead(store: DocumentStore) -> None:
    await _fill(store)
    async with await psycopg.AsyncConnection.connect(store._conninfo) as connection:
        await connection.execute(f"select setval('{store.options.schema}.mt_events_sequence', 100)")
    # Only what is committed counts. A daemon finds out by itself what becomes of the rest.
    advance = await store.advance_high_water_mark_to_latest()
    [mark] = await store.projection_progress()
    assert (mark.name, mark.sequence) == ("HighWaterMark", advance.mark)
    assert advance.mark < 100
    async with store.projection_daemon():
        await store.wait_for_non_stale_projection_data(timedelta(seconds=10))
    assert (await _counts(store))[3] == 1
