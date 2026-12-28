"""What a store tells about its statements, and what it makes of errors."""

import logging
from collections.abc import AsyncIterator
from uuid import uuid4

import psycopg
import pytest
from psycopg_pool import PoolTimeout
from pydantic import BaseModel

from pymarten import AutoCreate, ConfigurationError, DocumentStore, StoreOptions, TargetServer, fields
from tests.database import MartenDatabases

TRANSFORMS = "CoreTests.application_exception_transforms"


class Visit(BaseModel):
    id: int
    guest: str = ""


v = fields(Visit)


class RefusedError(Exception):
    pass


def translate(error: psycopg.Error) -> Exception | None:
    return RefusedError(str(error)) if error.sqlstate in ("CT001", "40P01") else None


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    schema = f"statements_{uuid4().hex}"
    guard = """
        create function {schema}.guard(state text) returns int language plpgsql as
        $$ begin raise exception 'refused' using errcode = state; end; $$
    """
    options = StoreOptions(
        schema=schema,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        translate_error=translate,
        schema_objects=(guard,),
    )
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Visit)
        await store.storage.apply_all_configured_changes_to_database()
        async with store.lightweight_session() as session:
            session.store(Visit(id=1, guest="Ann"))
            await session.save_changes()
        yield store


@pytest.mark.baseline(
    "CoreTests.request_count_tracking.log_execute_success_1_async",
    "CoreTests.request_count_tracking.log_execute_success_2_async",
    "CoreTests.request_count_tracking.log_execute_failure_1_async",
)
async def test_counts_requests(store: DocumentStore) -> None:
    async with store.query_session() as session, store.query_session() as other:
        assert session.request_count == 0
        await session.load(Visit, 1)
        await session.query(Visit).count()
        assert session.request_count == 2
        with pytest.raises(psycopg.errors.UndefinedColumn):
            await session.query_rows(int, t"select missing")
        assert session.request_count == 3
        assert len([visit async for visit in session.query(Visit).stream()]) == 1
        assert session.request_count == 4
        assert other.request_count == 0


async def test_logs_statements(store: DocumentStore, caplog: pytest.LogCaptureFixture) -> None:
    async with store.query_session() as session:
        with caplog.at_level(logging.INFO, "pymarten.sql"):
            await session.query(Visit).count()
        assert not caplog.records
        with caplog.at_level(logging.DEBUG, "pymarten.sql"):
            await session.query(Visit).where(v.guest == "secret").count()
            async for _ in session.query(Visit).stream():
                pass
            with pytest.raises(psycopg.errors.UndefinedColumn):
                await session.query_rows(int, t"select missing")
    counted, streamed, failed = [record.getMessage() for record in caplog.records]
    assert "ms: select count(*)" in counted.lower()
    assert "mt_doc_visit" in counted
    assert "secret" not in counted
    assert "declare" in streamed.lower()
    assert failed.startswith("failed after")
    assert "UndefinedColumn: select missing" in failed


@pytest.mark.baseline(
    f"{TRANSFORMS}.a_guard_queued_in_the_committing_batch_surfaces_as_the_applications_exception",
    f"{TRANSFORMS}.a_raw_sql_query_surfaces_as_the_applications_exception",
    f"{TRANSFORMS}.a_linq_query_surfaces_as_the_applications_exception",
    f"{TRANSFORMS}.an_error_the_application_does_not_claim_still_gets_marten_s_translation",
)
async def test_translates_errors(store: DocumentStore) -> None:
    schema = store.options.schema
    async with store.lightweight_session() as session:
        session.store(Visit(id=2))
        session.queue_sql(t"select {schema:i}.guard('CT001')")
        with pytest.raises(RefusedError, match="refused") as caught:
            await session.save_changes()
        assert isinstance(caught.value.__cause__, psycopg.Error)
        session.eject_all_pending_changes()
        assert await session.query(Visit).count() == 1
        with pytest.raises(RefusedError):
            await session.query_rows(int, t"select {schema:i}.guard('CT001')")
        with pytest.raises(psycopg.errors.RaiseException):
            await session.query_rows(int, t"select {schema:i}.guard('P0001')")
        # This one is temporary.
        with pytest.raises(psycopg.errors.DeadlockDetected):
            await session.query_rows(int, t"select {schema:i}.guard('40P01')")


async def test_reads_from_another_server(store: DocumentStore, conninfo: str) -> None:
    schema = store.options.schema

    options = StoreOptions(schema=schema, read_from=TargetServer.PREFER_STANDBY)
    async with DocumentStore(conninfo, options) as two, two.query_session() as session:
        assert await session.load(Visit, 1) == Visit(id=1, guest="Ann")
        assert two._reading_pool.get_stats()["requests_num"] == 1
        async with two.lightweight_session() as writing:
            assert await writing.load(Visit, 1) == Visit(id=1, guest="Ann")
        assert two._reading_pool.get_stats()["requests_num"] == 1
    # Here is only the primary server.
    async with DocumentStore(conninfo, StoreOptions(schema=schema, read_from=TargetServer.STANDBY)) as two:
        two._reading_pool.timeout = 1
        async with two.query_session() as session:
            with pytest.raises(PoolTimeout):
                await session.load(Visit, 1)


def test_pool_size() -> None:
    with pytest.raises(ConfigurationError, match="at least one connection"):
        StoreOptions(pool_size=0)
