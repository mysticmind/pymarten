"""Sessions with a time limit, one transaction for everything, or the connection of the application."""

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import AsyncConnection, IsolationLevel
from psycopg.pq import TransactionStatus
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentNotFoundError,
    DocumentStore,
    SessionOptions,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases


class Account(BaseModel):
    id: str
    balance: int = 0


class Checked(BaseModel):
    id: str
    name: str = ""


class Revised(BaseModel):
    id: str
    version: int = 0


class Paid(BaseModel):
    amount: int


a = fields(Account)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"sessions_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(conninfo, options) as store:
        store.events.register(Paid)
        store.documents.register(Checked, concurrency=Concurrency.OPTIMISTIC)
        store.documents.register(Revised, concurrency=Concurrency.REVISIONS)
        async with store.lightweight_session() as session:
            session.store(Account(id="a", balance=1), Account(id="b", balance=1))
            await session.save_changes()
        yield store


async def balances(store: DocumentStore) -> list[int]:
    async with store.query_session() as session:
        return await session.query(Account).order_by(a.id).select(a.balance).to_list()


@pytest.mark.baseline(
    "DocumentDbTests.session_timeouts.should_respect_command_timeout_options",
    "CoreTests.SessionOptionsTests.can_define_custom_timeout",
)
async def test_timeouts(store: DocumentStore, conninfo: str) -> None:
    short = SessionOptions(timeout=timedelta(milliseconds=50))
    async with store.lightweight_session(options=short) as session:
        assert await session.load(Account, "a") is not None
        session.queue_sql(t"select pg_sleep(5)")
        with pytest.raises(psycopg.errors.QueryCanceled):
            await session.save_changes()
    # It ends with the transaction, so whoever gets the connection next is not affected.
    async with store.lightweight_session() as session:
        session.queue_sql(t"select pg_sleep(0.1)")
        await session.save_changes()
    options = StoreOptions(schema=store.options.schema, command_timeout=timedelta(milliseconds=50))
    async with DocumentStore(conninfo, options) as limited, limited.lightweight_session() as session:
        session.queue_sql(t"select pg_sleep(5)")
        with pytest.raises(psycopg.errors.QueryCanceled):
            await session.save_changes()


async def test_all_reads_see_the_same(store: DocumentStore) -> None:
    options = SessionOptions(isolation=IsolationLevel.REPEATABLE_READ)
    async with store.query_session(options=options) as session:
        assert await session.query(Account).count() == 2
        async with store.lightweight_session() as other:
            other.store(Account(id="c"))
            await other.save_changes()
        assert await session.query(Account).count() == 2
        assert await session.batch(session.query(Account).count(), session.load(Account, "c")) == (2, None)
        assert len([account async for account in session.query(Account).stream()]) == 2
    async with store.query_session() as session:
        assert await session.query(Account).count() == 3


@pytest.mark.baseline(
    "DocumentDbTests.serializable_transactions"
    ".should_respect_isolationlevel_and_be_read_only_transaction_when_serializable_isolation"
)
async def test_serializable(store: DocumentStore) -> None:
    options = SessionOptions(isolation=IsolationLevel.SERIALIZABLE)
    async with (
        store.lightweight_session(options=options) as one,
        store.lightweight_session(options=options) as two,
    ):
        # Each takes from another account, because the sum allows that. Together, they take too much.
        for session, name in ((one, "a"), (two, "b")):
            assert sum(await session.query(Account).select(a.balance).to_list()) == 2
            session.store(Account(id=name, balance=-1))
        await one.save_changes()
        with pytest.raises(ConcurrencyError) as refused:
            await two.save_changes()
        assert isinstance(refused.value.__cause__, psycopg.errors.SerializationFailure)
        # Afterwards, a new transaction sees what has happened.
        assert await two.query(Account).order_by(a.id).select(a.balance).to_list() == [-1, 1]
    assert await balances(store) == [-1, 1]
    async with store.query_session(options=options) as reading, reading._connection() as connection:
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            await connection.execute(t"delete from {store.options.schema:i}.mt_doc_account")


@pytest.mark.baseline("CoreTests.SessionOptionsTests.for_transaction")
async def test_joins_a_transaction(store: DocumentStore, conninfo: str) -> None:
    stream = uuid4()
    async with await AsyncConnection.connect(conninfo) as connection:
        await connection.execute("create temporary table notes (text text)")
        await connection.commit()
        options = SessionOptions(connection=connection)
        for commits in (False, True):
            await connection.execute("insert into notes values ('mine')")
            async with store.lightweight_session(options=options) as session:
                session.store(Account(id="a", balance=5))
                session.events.append(stream, Paid(amount=4))
                await session.save_changes()
                assert await session.query(Account).where(a.balance == 5).count() == 1
            assert connection.info.transaction_status == TransactionStatus.INTRANS
            assert await balances(store) == [1, 1]
            await (connection.commit() if commits else connection.rollback())
        assert await balances(store) == [5, 1]
        cursor = await connection.execute("select count(*) from notes")
        assert await cursor.fetchone() == (1,)
    async with store.query_session() as session:
        assert [event.data for event in await session.events.fetch_stream(stream)] == [Paid(amount=4)]


async def test_a_failed_save_leaves_the_rest_of_the_transaction(store: DocumentStore, conninfo: str) -> None:
    async with await AsyncConnection.connect(conninfo) as connection:
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            await connection.execute("create temporary table notes (text text)")
            session.store(Account(id="a", balance=7))
            session.update(Account(id="missing"))
            with pytest.raises(DocumentNotFoundError):
                await session.save_changes()
            session.eject_all_pending_changes()
            assert await session.query(Account).where(a.balance == 7).count() == 0
            session.store(Account(id="b", balance=8))
            await session.save_changes()
        await connection.commit()
        await connection.execute("select * from notes")
    assert await balances(store) == [1, 8]


@pytest.mark.baseline("CoreTests.SessionOptionsTests.session_with_custom_connection_reusable_after_saveChangesAsync")
async def test_without_a_transaction_a_save_commits(store: DocumentStore, conninfo: str) -> None:
    async with await AsyncConnection.connect(conninfo) as connection:
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            for balance in (2, 3):
                session.store(Account(id="a", balance=balance))
                await session.save_changes()
                assert await balances(store) == [balance, 1]
        assert connection.info.transaction_status == TransactionStatus.IDLE


async def test_row_security_of_the_application_stays(conninfo: str) -> None:
    options = StoreOptions(
        schema=f"sessions_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        row_level_security=True,
    )
    async with DocumentStore(conninfo, options) as store, await AsyncConnection.connect(conninfo) as connection:
        store.documents.register(Account)
        await connection.execute("select set_config('app.tenant_id', 'mine', true)")
        async with store.lightweight_session(tenant="acme", options=SessionOptions(connection=connection)) as session:
            session.store(Account(id="a"))
            await session.save_changes()
            assert await session.query(Account).count() == 1
        cursor = await connection.execute("select current_setting('app.tenant_id')")
        assert await cursor.fetchone() == ("mine",)


async def saved(store: DocumentStore, *documents: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.store(*documents)
        await session.save_changes()


@pytest.mark.baseline("CoreTests.SessionOptionsTests.the_default_concurrency_checks_is_enabled")
async def test_without_checking_versions(store: DocumentStore) -> None:
    await saved(store, Checked(id="a"), Revised(id="a"))
    await saved(store, revised := Revised(id="b"))
    revised.version = 9
    await saved(store, revised)
    for write in ("store", "update"):
        async with store.lightweight_session() as session:
            getattr(session, write)(Checked(id="a", name="other"))
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
        async with store.lightweight_session(options=SessionOptions(check_versions=False)) as session:
            getattr(session, write)(Checked(id="a", name=write))
            await session.save_changes()
            found = await session.load(Checked, "a")
            assert found == Checked(id="a", name=write)
            session.update_expected_version(found, UUID(int=1))
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
    async with store.lightweight_session(options=SessionOptions(check_versions=False)) as session:
        session.store(Revised(id="b", version=2))
        await session.save_changes()
        session.update(Checked(id="missing"))
        with pytest.raises(DocumentNotFoundError):
            await session.save_changes()


async def test_sessions_do_not_wait_for_each_other(store: DocumentStore) -> None:
    """Those that only keep a transaction for reading give it back, also if they fail."""
    options = SessionOptions(isolation=IsolationLevel.REPEATABLE_READ)

    async def read(number: int) -> None:
        async with store.query_session(options=options) as session:
            await session.query(Account).count()
            raise ZeroDivisionError(number)

    async with asyncio.timeout(20):
        results = await asyncio.gather(*map(read, range(20)), return_exceptions=True)
    assert {type(result) for result in results} == {ZeroDivisionError}


async def test_wrong_options(conninfo: str) -> None:
    with pytest.raises(ConfigurationError, match="at least a millisecond"):
        SessionOptions(timeout=timedelta())
    async with await AsyncConnection.connect(conninfo) as connection:
        with pytest.raises(ConfigurationError, match="own connection"):
            SessionOptions(connection=connection, isolation=IsolationLevel.SERIALIZABLE)
