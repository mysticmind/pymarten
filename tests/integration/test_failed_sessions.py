"""Sessions whose transaction has failed, and what an error tells."""

import asyncio
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import override
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import AsyncConnection, IsolationLevel
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    DocumentSession,
    DocumentStore,
    SessionListener,
    SessionOptions,
    SessionUnusableError,
    StoreOptions,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases

STICKY = "CoreTests.Bug_5577_sticky_lifetime_has_no_failure_state"
SERIALIZABLE = "CoreTests.Bug_5586_async_serializable_sessions"
TIMEOUT = "CoreTests.Bug_5262_partial_commit_on_batch_timeout"
IN_ONE = SessionOptions(isolation=IsolationLevel.SERIALIZABLE)


class Light(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    value: int = 0


class SwitchedOn(BaseModel):
    by: str = ""


class Lamp(BaseModel):
    id: UUID
    on: bool = False

    @applies
    def switch(self, _: SwitchedOn) -> Lamp:
        return self.model_copy(update={"on": True})


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"failed_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(conninfo, options) as store:
        store.events.register(SwitchedOn)
        async with store.lightweight_session() as session:
            session.store(Light(value=1))
            await session.save_changes()
        yield store


@pytest.mark.baseline(f"{STICKY}.a_timeout_must_not_leave_the_session_answering_bare_25P02")
@pytest.mark.parametrize("batched", [False, True])
async def test_after_a_timeout(store: DocumentStore, *, batched: bool) -> None:
    options = SessionOptions(isolation=IsolationLevel.SERIALIZABLE, timeout=timedelta(seconds=0.3))
    async with store.lightweight_session(options=options) as session:
        assert await session.query(Light).count() == 1
        slow = session.query_rows(str, t"select pg_sleep(5)::text")
        with pytest.raises(psycopg.errors.QueryCanceled) as timeout:
            await (session.batch(session.query(Light).count(), slow) if batched else slow)
        for _ in range(2):
            with pytest.raises(SessionUnusableError, match="something in its transaction has failed") as caught:
                await session.query(Light).count()
            assert caught.value.__cause__ is timeout.value
        # What saving would write may be based on what this has read, so that does not work either.
        session.store(Light())
        with pytest.raises(SessionUnusableError):
            await session.save_changes()
    async with store.query_session() as session:
        assert await session.query(Light).count() == 1


@pytest.mark.baseline(f"{STICKY}.a_retry_after_the_backend_dies_must_not_leave_the_transaction")
async def test_after_the_connection_is_lost(store: DocumentStore, conninfo: str) -> None:
    async with store.query_session(options=IN_ONE) as session:
        assert (await session.query(Light).one()).value == 1
        process = await session.query_rows(int, t"select pg_backend_pid()")
        async with store.lightweight_session() as other:
            light = await other.query(Light).one()
            light.value = 2
            other.store(light)
            await other.save_changes()
        assert (await session.query(Light).one()).value == 1
        async with await AsyncConnection.connect(conninfo) as killer:
            await killer.execute("select pg_terminate_backend(%s, 5000)", process)
        with pytest.raises(psycopg.OperationalError) as first:
            await session.query(Light).one()
        with pytest.raises(SessionUnusableError, match="lost its connection") as caught:
            await session.query(Light).one()
        assert caught.value.__cause__ is first.value
    async with store.query_session(options=IN_ONE) as session:
        assert (await session.query(Light).one()).value == 2


async def test_after_a_failure_with_a_lock(store: DocumentStore) -> None:
    """A stream that is locked for writing keeps the transaction as well."""
    stream_id = uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, SwitchedOn())
        await session.save_changes()
        await session.events.fetch_for_exclusive_writing(Lamp, stream_id)
        with pytest.raises(psycopg.errors.UndefinedColumn):
            await session.query_rows(int, t"select missing")
        with pytest.raises(SessionUnusableError) as caught:
            await session.query(Light).count()
        assert isinstance(caught.value.__cause__, psycopg.errors.UndefinedColumn)


@pytest.mark.baseline(
    "CoreTests.Bug_5583_caller_owned_transaction_failure_state.marten_does_not_roll_back_a_caller_owned_transaction"
)
async def test_the_transaction_of_the_caller(store: DocumentStore, conninfo: str) -> None:
    """Only what failed is undone there, so both can go on."""
    async with await AsyncConnection.connect(conninfo) as connection:
        await connection.execute("create temporary table notes (text text)")
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            with pytest.raises(psycopg.errors.UndefinedTable):
                await session.query_rows(int, t"select * from a_table_that_does_not_exist")
            assert await session.query(Light).count() == 1
            session.queue_sql(t"select missing")
            with pytest.raises(psycopg.errors.UndefinedColumn):
                await session.save_changes()
        assert connection.info.transaction_status is psycopg.pq.TransactionStatus.INTRANS
        await connection.execute("insert into notes values ('mine')")
        await connection.commit()


@pytest.mark.baseline(
    f"{SERIALIZABLE}.query_session_with_default_options_is_actually_serializable",
    f"{SERIALIZABLE}.document_session_with_default_options_is_actually_serializable",
    f"{SERIALIZABLE}.the_session_holds_one_snapshot_across_reads",
)
@pytest.mark.parametrize("name", ["query_session", "lightweight_session", "identity_session", "dirty_tracked_session"])
async def test_isolation(store: DocumentStore, name: str) -> None:
    async with getattr(store, name)(options=IN_ONE) as session:
        assert await session.query_rows(str, t"select current_setting('transaction_isolation')") == ["serializable"]
        assert await session.query(Light).count() == 1
        async with store.lightweight_session() as other:
            other.store(Light(value=2))
            await other.save_changes()
        assert await session.query(Light).count() == 1


@pytest.mark.baseline(f"{TIMEOUT}.batch_timeout_rolls_everything_back_and_runs_the_batch_once")
async def test_a_save_that_takes_too_long(store: DocumentStore) -> None:
    schema, count = store.options.schema, 30
    streams = [uuid4() for _ in range(count)]
    async with store.lightweight_session() as session:
        for stream in streams:
            session.events.start_stream(stream, SwitchedOn())
        session.queue_sql(t"create sequence {schema:i}.attempts")
        await session.save_changes()
    async with store.lightweight_session(options=SessionOptions(timeout=timedelta(seconds=0.5))) as session:
        for stream in streams:
            session.events.append(stream, SwitchedOn())
            session.store(Light())
        session.queue_sql(t"select nextval({f'{schema}.attempts'}::regclass), pg_sleep(5)")
        with pytest.raises(psycopg.errors.QueryCanceled) as caught:
            await session.save_changes()
        assert any("pg_sleep" in note for note in caught.value.__notes__)
    async with store.query_session() as session:
        assert await session.next_sequence_value(f"{schema}.attempts") == 2
        assert await session.query(Light).count() == 1
        states = [await session.events.fetch_stream_state(stream) for stream in streams]
        assert [state and state.version for state in states] == [1] * count
        assert [len(await session.events.fetch_stream(stream)) for stream in streams] == [1] * count


@pytest.mark.baseline(
    "CoreTests.batched_command_failures_report_their_sql.malformed_sql_in_a_batch_reports_the_failing_statement",
    "CoreTests.MartenCommandExceptionTests.a_big_batch_is_truncated_rather_than_dumped_in_full",
)
async def test_errors_tell_the_statement(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.store(Light())
        session.queue_sql(t"delete from {store.options.schema:i}.mt_doc_light where value = {'secret'} and")
        with pytest.raises(psycopg.errors.SyntaxError) as caught:
            await session.save_changes()
        [note] = caught.value.__notes__
        assert note.startswith("The statement was: delete from")
        assert note.endswith("mt_doc_light where value = $1 and")
        many = ", ".join(["%s"] * 3000)
        async with session._connection() as connection:
            with pytest.raises(psycopg.errors.UndefinedTable) as caught_too:
                await connection.execute(f"select {many} from missing", list(range(3000)))  # noqa: S608
        assert len(caught_too.value.__notes__[0]) < 2100


class Guarding(SessionListener):
    @override
    async def before_save_changes(self, session: DocumentSession) -> None:
        session.queue_sql(t"select 1 / 0")


class RefusedError(Exception):
    pass


TRANSFORMS = "CoreTests.application_exception_transforms"


@pytest.mark.baseline(
    f"{TRANSFORMS}.a_guard_queued_from_a_session_listener_surfaces_as_the_applications_exception",
    f"{TRANSFORMS}.without_a_registration_the_guard_is_a_marten_command_exception_as_before",
)
@pytest.mark.parametrize("translated", [False, True])
async def test_a_guard_in_a_listener(conninfo: str, *, translated: bool) -> None:
    def translate(error: psycopg.Error) -> Exception | None:
        return RefusedError() if translated and error.sqlstate == "22012" else None

    options = StoreOptions(schema=f"guards_{uuid4().hex}", auto_create=AutoCreate.ALL, translate_error=translate)
    async with DocumentStore(conninfo, options) as store:
        async with store.lightweight_session(listeners=[Guarding()]) as session:
            session.store(Light())
            with pytest.raises(RefusedError if translated else psycopg.errors.DivisionByZero):
                await session.save_changes()
        async with store.query_session() as reading:
            assert await reading.query(Light).count() == 0


@pytest.mark.baseline(
    "CoreTests.migrate_from_guid_to_int_based_revisions.automatic_conversion_of_guid_version_to_integer"
)
async def test_from_versions_to_revisions(conninfo: str) -> None:
    options = StoreOptions(schema=f"revisions_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    light = Light(value=1)
    async with DocumentStore(conninfo, options) as store, store.lightweight_session() as session:
        store.documents.register(Light, concurrency=Concurrency.OPTIMISTIC)
        session.store(light)
        await session.save_changes()
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Light, concurrency=Concurrency.REVISIONS)
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        async with store.lightweight_session() as session:
            assert await session.load(Light, light.id) == light
            session.store(light)
            await session.save_changes()
            state = await session.metadata_for(light)
            assert state is not None
            assert isinstance(state.version, int)


BREAKS = "CoreTests.session_and_transaction_regressions"


@pytest.mark.baseline(
    f"{BREAKS}.a_unit_of_work_whose_connection_breaks_reports_the_break",
    f"{BREAKS}.a_bulk_insert_whose_connection_breaks_reports_the_break",
)
@pytest.mark.parametrize("bulk", [False, True])
async def test_a_connection_that_breaks_while_saving(store: DocumentStore, conninfo: str, *, bulk: bool) -> None:
    async def save() -> None:
        if bulk:
            await store.bulk_insert([Light()])
            return
        async with store.lightweight_session() as session:
            session.store(Light())
            await session.save_changes()

    async with (
        await AsyncConnection.connect(conninfo) as holder,
        await AsyncConnection.connect(conninfo, autocommit=True) as killer,
    ):
        await holder.execute(t"lock table {store.options.schema:i}.mt_doc_light in share mode")
        saving = asyncio.create_task(save())
        kill = "select pg_terminate_backend(pid) from pg_stat_activity where %s = any(pg_blocking_pids(pid))"
        async with asyncio.timeout(20):
            while not await (await killer.execute(kill, (holder.info.backend_pid,))).fetchall():
                await asyncio.wait([saving], timeout=0.01)
        with pytest.raises(psycopg.errors.AdminShutdown):
            await saving
    async with store.query_session() as session:
        assert await session.query(Light).count() == 1


@pytest.mark.baseline(
    f"{BREAKS}.fires_after_the_commit_on_the_default_lifetime",
    f"{BREAKS}.fires_after_the_commit_on_a_caller_supplied_transaction",
    f"{BREAKS}.fires_after_the_commit_on_a_sticky_connection",
    f"{BREAKS}.does_not_fire_when_the_save_fails",
    f"{BREAKS}.a_participant_that_does_not_implement_the_new_member_still_works",
)
@pytest.mark.parametrize("own", ["none", "connection", "transaction"])
async def test_after_the_commit(store: DocumentStore, conninfo: str, own: str) -> None:
    calls: list[str] = []

    async def before(_: AsyncConnection[object]) -> None:
        calls.append("before")

    async def after() -> None:
        calls.append("after")

    async with await AsyncConnection.connect(conninfo) as connection:
        if own == "transaction":
            await connection.execute("select 1")
        options = SessionOptions(connection=None if own == "none" else connection)
        async with store.lightweight_session(options=options) as session:
            session.add_transaction_participant(before)
            session.add_transaction_participant(before, after)
            session.queue_sql(t"select missing")
            with pytest.raises(psycopg.errors.UndefinedColumn):
                await session.save_changes()
            session.eject_all_pending_changes()
            assert calls == []
            session.add_transaction_participant(before)
            session.add_transaction_participant(before, after)
            await session.save_changes()
            assert calls == ["before", "before", "after"]
            await session.save_changes()
            assert calls == ["before", "before", "after"]


@pytest.mark.baseline(
    "CoreTests.write_retries_are_skipped_at_high_isolation.the_default_session_keeps_its_retries",
    "CoreTests.write_retries_are_skipped_at_high_isolation"
    ".the_retry_pipeline_is_skipped_only_from_repeatable_read_upwards",
)
@pytest.mark.parametrize("isolation", [None, IsolationLevel.REPEATABLE_READ, IsolationLevel.SERIALIZABLE])
async def test_what_is_tried_again(store: DocumentStore, isolation: IsolationLevel | None) -> None:
    attempts = 0

    async def fail(_: AsyncConnection[object]) -> None:
        nonlocal attempts
        attempts += 1
        raise psycopg.errors.DeadlockDetected

    async with store.lightweight_session(options=SessionOptions(isolation=isolation)) as session:
        session.add_transaction_participant(fail)
        with pytest.raises(psycopg.errors.DeadlockDetected):
            await session.save_changes()
    assert attempts == (5 if isolation is None else 1)


@pytest.mark.baseline("CoreTests.operation_regressions.queued_sql_still_creates_extended_schema_objects_at_runtime")
async def test_queued_sql_can_use_objects_of_the_schema(conninfo: str) -> None:
    schema = f"objects_{uuid4().hex}"
    options = StoreOptions(
        schema=schema,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        schema_objects=("create table {schema}.names (name text)",),
    )
    async with DocumentStore(conninfo, options) as store, store.lightweight_session() as session:
        session.queue_sql(t"insert into {schema:i}.names values ({'one'})")
        await session.save_changes()
        assert await session.query_rows(str, t"select name from {schema:i}.names") == ["one"]


LEAK = "CoreTests.Bug_5881_begin_transaction_cancellation_leak"


@pytest.mark.baseline(
    *(
        f"{LEAK}.{name}"
        for name in (
            "lightweight_session_begin_transaction",
            "identity_session_begin_transaction_with_row_level_security",
            "auto_closing_command_with_row_level_security",
            "auto_closing_batch_with_row_level_security",
            "open_serializable_session",
            "open_serializable_session_that_fails_after_its_transaction_began",
            "open_serializable_session_with_row_level_security",
            "query_serializable_session",
            "query_serializable_session_with_row_level_security",
            "query_session_connection_is_read_only_transactional",
            "query_session_connection_with_row_level_security",
        )
    )
)
@pytest.mark.parametrize("secured", [False, True])
@pytest.mark.parametrize("isolated", [False, True])
@pytest.mark.parametrize("name", ["query_session", "lightweight_session"])
async def test_cancelling_does_not_lose_connections(conninfo: str, name: str, *, isolated: bool, secured: bool) -> None:
    """Whatever it is waiting for at that moment. The store has only one connection to lose."""
    schema = f"cancelled_{uuid4().hex}"
    options = StoreOptions(
        schema=schema,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        pool_size=1,
        tenancy=TenancyStyle.CONJOINED,
        row_level_security="app.tenant" if secured else False,
    )
    async with DocumentStore(make_conninfo(conninfo, application_name=schema), options) as store:
        store.documents.register(Light, tenancy=TenancyStyle.CONJOINED)
        async with store.lightweight_session(tenant="a") as session:
            session.store(Light())
            await session.save_changes()

        async def work() -> None:
            async with getattr(store, name)(tenant="a", options=IN_ONE if isolated else None) as session:
                assert await session.query(Light).count() == 1
                assert await session.batch(session.query(Light).count(), session.query(Light).exists()) == (1, True)

        cancelled = 0
        for steps in range(500):
            task = asyncio.create_task(work())
            for _ in range(steps):
                await asyncio.sleep(0.00005)
                if task.done():
                    break
            if task.done():
                break
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            cancelled += 1
        assert cancelled > 1
        async with asyncio.timeout(10):
            await work()
        async with await AsyncConnection.connect(conninfo, autocommit=True) as other:
            query = "select state from pg_stat_activity where application_name = %s and state <> 'idle'"
            assert await (await other.execute(query, (schema,))).fetchall() == []
