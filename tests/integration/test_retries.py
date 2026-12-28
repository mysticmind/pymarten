"""Reads that are tried again when the connection is lost."""

from collections.abc import AsyncIterator
from uuid import uuid4

import psycopg
import pytest
from psycopg import AsyncConnection, IsolationLevel
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, SessionOptions, StoreOptions, fields
from tests.database import MartenDatabases


class Parcel(BaseModel):
    id: int
    weight: int = 0


class Weighed(BaseModel):
    weight: int


p = fields(Parcel)
STREAM = uuid4()


@pytest.fixture
def name() -> str:
    """What the connections of the store are called."""
    return f"retries_{uuid4().hex}"


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def store(conninfo: str, name: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=name, auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(make_conninfo(conninfo, application_name=name), options) as store:
        store.events.register(Weighed)
        async with store.lightweight_session() as session:
            session.store(Parcel(id=1, weight=3))
            session.events.start_stream(STREAM, Weighed(weight=3))
            await session.save_changes()
            await session.events.fetch_stream(STREAM)
        yield store


def disconnect(conninfo: str, name: str) -> int:
    with psycopg.connect(conninfo, autocommit=True) as connection:
        ended = connection.execute(
            "select pg_terminate_backend(pid, 5000) from pg_stat_activity where application_name = %s", (name,)
        ).fetchall()
    return len(ended)


@pytest.mark.baseline("CoreTests.retry_mechanism.can_successfully_retry")
async def test_reads_survive_a_lost_connection(store: DocumentStore, conninfo: str, name: str) -> None:
    async with store.query_session() as session:
        assert disconnect(conninfo, name)
        assert await session.load(Parcel, 1) == Parcel(id=1, weight=3)
        assert disconnect(conninfo, name)
        assert await session.query(Parcel).where(p.weight == 3).count() == 1
        assert disconnect(conninfo, name)
        assert [event.data for event in await session.events.fetch_stream(STREAM)] == [Weighed(weight=3)]


async def test_a_transaction_is_not_repeated(store: DocumentStore, conninfo: str, name: str) -> None:
    options = SessionOptions(isolation=IsolationLevel.REPEATABLE_READ)
    async with store.query_session(options=options) as session:
        assert await session.query(Parcel).count() == 1
        disconnect(conninfo, name)
        with pytest.raises(psycopg.OperationalError):
            await session.query(Parcel).count()


@pytest.mark.parametrize("own", [True, False])
async def test_saves_are_only_repeated_on_our_connection(store: DocumentStore, conninfo: str, own: bool) -> None:
    attempts = 0

    async def fail_once(_: AsyncConnection[object]) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise psycopg.errors.DeadlockDetected

    async with await AsyncConnection.connect(conninfo) as connection:
        options = SessionOptions(connection=connection if own else None)
        async with store.lightweight_session(options=options) as session:
            session.store(Parcel(id=2))
            session.add_transaction_participant(fail_once)
            if own:
                with pytest.raises(psycopg.errors.DeadlockDetected):
                    await session.save_changes()
            else:
                await session.save_changes()
    assert attempts == (1 if own else 2)
