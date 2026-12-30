"""The connection of one session."""

import asyncio
import inspect
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Generator, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager, contextmanager
from copy import copy
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Self

import psycopg
from psycopg import AsyncConnection, IsolationLevel, sql
from psycopg.pq import TransactionStatus

from pymarten.errors import ConfigurationError, SessionUnusableError, StreamId, StreamLockedError, is_temporary
from pymarten.row_security import Access, access_of, apply_access, current_settings
from pymarten.statements import WatchedConnection
from pymarten.telemetry import SessionSpan, TrackLevel

type Connect = Callable[[], AbstractAsyncContextManager[AsyncConnection[Any]]]


@dataclass(slots=True)
class _Transaction:
    """A connection that is kept, and what it is used for."""

    connection: AsyncConnection[Any]
    stack: AsyncExitStack[bool | None]
    access: Access = ()
    """What is set, for whom."""
    users: list[tuple[asyncio.Task[Any] | None, Access]] = field(default_factory=list)
    failure: psycopg.Error | None = None
    """The last thing that went wrong in it."""

    def require_usable(self) -> None:
        """Tell what went wrong first, where PostgreSQL would only say that it ignores all statements since."""
        if self.connection.closed:
            raise SessionUnusableError("it has lost its connection") from self.failure
        if self.connection.info.transaction_status is TransactionStatus.INERROR:
            raise SessionUnusableError("something in its transaction has failed") from self.failure


@dataclass(slots=True)
class _State:
    """What the parts of a session that are for different tenants share."""

    reported: Exception | None = None
    batching: bool = False
    keep: bool = False
    """Whether a read of the batch wants to keep the connection after it."""
    held: _Transaction | None = None
    waiting: dict[asyncio.Task[Any] | None, StreamId] = field(default_factory=dict)
    """The streams that reads of the batch want to lock."""
    requests: int = 0
    """How many statements were sent."""
    ended: bool = False

    def count(self) -> None:
        self.requests += 1


@dataclass(frozen=True, slots=True, kw_only=True)
class SessionOptions:
    """How a session uses the database::

    async with store.lightweight_session(options=SessionOptions(timeout=timedelta(seconds=5))) as session:
    """

    timeout: timedelta | None = None
    """How long each statement may take, instead of `StoreOptions.command_timeout`."""
    isolation: IsolationLevel | None = None
    """Do everything in one transaction with this isolation, from the first use until the changes are saved.

    All reads then see the same data. `IsolationLevel.SERIALIZABLE` also refuses to save what is based on data that has
    changed since, with `ConcurrencyError`. Sessions that only read cannot write anything then.
    """
    connection: AsyncConnection[Any] | None = None
    """Your own connection, to do something else in the same transaction.

    If it is in a transaction, that goes on when the session is saved, and it is you who commits. If you undo it, the
    documents keep the versions that they were given, so load them again. Without a transaction, saving commits.
    """
    check_versions: bool = True
    """Whether documents with `concurrency` are only saved if they are still at the version that they had when loaded.

    `update_expected_version`, `update_revision` and the like check it in any case.
    """

    def __post_init__(self) -> None:
        if self.timeout is not None and self.timeout < timedelta(milliseconds=1):
            raise ConfigurationError("the timeout of a session must be at least a millisecond")
        if self.connection is not None and (self.timeout is not None or self.isolation is not None):
            raise ConfigurationError("set the timeout and the isolation of your own connection yourself")


class SessionConnection:
    """Borrows a pooled connection for each piece of work, or keeps one while the session holds locks."""

    def __init__(
        self,
        connect: Connect,
        span: SessionSpan | None = None,
        *,
        keeps: bool = False,
        is_nested: bool = False,
        recover: Callable[[], Awaitable[None]] | None = None,
        translate: Callable[[psycopg.Error], Exception | None] | None = None,
    ) -> None:
        self._connect = connect
        self._recover = recover
        self._translate = translate
        self._keeps = keeps
        """Whether everything belongs in one transaction, also reads."""
        self.is_nested = is_nested
        """Whether `connect` is a block within a transaction of the application."""
        self.span = span or SessionSpan(TrackLevel.NONE, "")
        self._access: Access = ()
        self._state = _State()

    def for_tenants(self, tenants: tuple[str, ...] | None, settings: Collection[str]) -> Self:
        """The same connection for these tenants, or for all, if there is row level security with these settings."""
        access = access_of(settings, tenants)
        if access == self._access:
            return self
        other = copy(self)
        other._access = access
        return other

    def end(self) -> None:
        """Refuse any further use, at the end of the session."""
        self._state.ended = True

    def _require_open(self) -> None:
        if self._state.ended:
            raise ConfigurationError("this session is closed; use it, and its queries, within its `async with`")

    @property
    def in_transaction(self) -> bool:
        return self._state.held is not None

    async def recover(self) -> None:
        """Replace other connections that were lost together with this one, as when the server restarts."""
        if self._recover is not None:
            await self._recover()

    @property
    def can_commit_early(self) -> bool:
        """Whether the last statements of a save can end the transaction, because all of it is that of the session."""
        if (held := self._state.held) is None or self.is_nested or self._access:
            return False
        return isinstance(held.connection, WatchedConnection)

    @property
    def can_repeat(self) -> bool:
        """Whether something that failed can be tried again, because it is not part of a longer transaction."""
        return not (self._state.held or self._state.batching or self._keeps or self.is_nested)

    @property
    def is_batching(self) -> bool:
        return self._state.batching

    @asynccontextmanager
    async def __call__(
        self, purpose: str = "marten.command.execution.started", *, single: bool = False
    ) -> AsyncGenerator[AsyncConnection[Any]]:
        """A connection, in a transaction. For a `single` statement that only reads, that can be left out."""
        self._require_open()
        self.span.add(purpose)
        try:
            if self._keeps:
                await self.begin()
            if self._state.held is not None:
                if not self._state.batching:
                    self._state.held.require_usable()
                async with self.acting():
                    yield self._state.held.connection
            else:
                async with self._connect() as connection:
                    await apply_access(connection, self._access)
                    with self._counting(connection):
                        if single:
                            async with _without_transaction(connection):
                                yield connection
                        else:
                            yield connection
        except Exception as error:
            self._remember(error)
            if error is not self._state.reported:  # by a use within this one
                self._state.reported = error
                self.span.fail(error)
            if translated := self._translated(error):
                self._state.reported = translated
                raise translated from error
            raise

    def _remember(self, error: BaseException) -> None:
        if self._state.held is not None and isinstance(error, psycopg.Error):
            self._state.held.failure = error

    def _translated(self, error: Exception) -> Exception | None:
        if self._translate is None or not isinstance(error, psycopg.Error) or is_temporary(error):
            return None
        return self._translate(error)

    @contextmanager
    def _counting(self, connection: AsyncConnection[Any]) -> Generator[None]:
        if not isinstance(connection, WatchedConnection):
            yield
            return
        connection.count = self._state.count
        try:
            yield
        finally:
            connection.count = None

    @property
    def request_count(self) -> int:
        return self._state.requests

    @asynccontextmanager
    async def acting(self) -> AsyncGenerator[None]:
        """Let the connection that is kept see what belongs to the tenant of this one."""
        held = self._state.held
        if held is None or not self._access:
            yield
            return
        user = (asyncio.current_task(), self._access)
        if any(task is not user[0] and access != self._access for task, access in held.users):
            raise ConfigurationError(
                "with row level security, one transaction cannot do something for two tenants at the same time"
            )
        held.users.append(user)
        try:
            await self._switch(held, self._access)
            yield
            held.users.remove(user)
        except BaseException:
            held.users.remove(user)
            held.access = ()  # The end of a savepoint may have undone it.
            raise
        if held.users:
            await self._switch(held, held.users[-1][1])

    @staticmethod
    async def _switch(held: _Transaction, access: Access) -> None:
        if held.access != access:
            held.access = access
            await apply_access(held.connection, access)

    async def begin(self) -> None:
        """Keep one connection, in a transaction, until `commit` or `rollback`."""
        self._require_open()
        self._state.keep = True
        if self._state.held is None:
            stack = AsyncExitStack[bool | None]()
            connection = await stack.enter_async_context(self._connect())
            stack.enter_context(self._counting(connection))
            self._state.held = _Transaction(connection, stack)
            async with self.acting():
                pass
        elif not self._state.batching:
            self._state.held.require_usable()

    async def batch(self, reads: Sequence[Awaitable[Any]]) -> list[Any]:
        """Do several reads at once, with as few round trips to the database as possible."""
        tasks: list[asyncio.Future[Any]] = []
        try:
            return await self._batch(reads, tasks)
        finally:
            if not tasks:  # It was refused or cancelled before the reads began, which Python would warn about.
                for read in filter(inspect.iscoroutine, reads):
                    read.close()

    async def _batch(self, reads: Sequence[Awaitable[Any]], tasks: list[asyncio.Future[Any]]) -> list[Any]:
        if self._state.batching:
            raise ConfigurationError("a batch cannot contain another one")
        was_held = self.in_transaction or self._keeps
        await self.begin()
        self._state.batching, self._state.keep = True, was_held
        self.span.add("marten.batch.execution.started")
        assert self._state.held is not None  # noqa: S101
        connection = self._state.held.connection
        failed, results = True, list[Any]()
        try:
            try:
                async with connection.pipeline():
                    tasks += map(asyncio.ensure_future, reads)
                    results = await asyncio.gather(*tasks, return_exceptions=True)
            except psycopg.OperationalError as end:
                # Without a connection, the pipeline cannot even end. The reads know why.
                known = next((each for each in results if isinstance(each, psycopg.OperationalError)), end)
                self._remember(known)
                raise known from None
            error = self._as_locked(_cause(results), tasks)
            failed = error is not None
        finally:
            self._state.batching = False
            self._state.waiting.clear()
            if failed:
                self._state.keep = was_held
            if not self._state.keep:
                await self.rollback()
        if error is not None:
            self._remember(error)  # The other reads had to fail because of it.
            raise error
        return results

    @contextmanager
    def locking(self, stream_id: StreamId) -> Generator[None]:
        """Waiting too long for a lock in here means that this stream is locked."""
        # In a batch, any of its reads can get the error, so that has to know which one was waiting.
        task = asyncio.current_task()
        self._state.waiting[task] = stream_id
        try:
            yield
        except (psycopg.errors.LockNotAvailable, psycopg.errors.QueryCanceled) as error:
            # With a short timeout, the session ends the waiting before the lock does.
            raise StreamLockedError(stream_id) from error
        self._state.waiting.pop(task, None)

    def _as_locked(self, error: BaseException | None, tasks: Sequence[asyncio.Future[Any]]) -> BaseException | None:
        if not isinstance(error, psycopg.errors.LockNotAvailable | psycopg.errors.QueryCanceled):
            return error
        # The database does one after the other, so the first one without a result is the one that failed.
        first = next((task for task in tasks if task.exception() is not None), None)
        if not isinstance(first, asyncio.Task) or first not in self._state.waiting:
            return error
        locked = StreamLockedError(self._state.waiting[first])
        locked.__cause__ = error
        return locked

    async def commit(self) -> None:
        if self._state.held is not None:
            held, self._state.held = self._state.held, None
            try:
                await held.stack.aclose()  # The pool commits when it takes the connection back.
            except psycopg.Error as error:  # such as from constraints that are checked last
                if translated := self._translated(error):
                    raise translated from error
                raise

    async def rollback(self) -> None:
        if self._state.batching:
            return  # The error that led to this ends the batch.
        if self._state.held is not None:
            held, self._state.held = self._state.held, None
            if self.is_nested:
                await held.stack.__aexit__(psycopg.Rollback, psycopg.Rollback(), None)
                return
            try:
                if not held.connection.closed:
                    await held.connection.rollback()
            except psycopg.OperationalError:
                # Without a connection, PostgreSQL undoes the transaction by itself.
                if not held.connection.closed:
                    raise
            finally:
                await held.stack.aclose()


@asynccontextmanager
async def _without_transaction(connection: AsyncConnection[Any]) -> AsyncGenerator[None]:
    """Save the trips to the database that begin and end a transaction, unless there is one already."""
    if not isinstance(connection, WatchedConnection) or not connection.can_begin:
        yield
        return
    await connection.set_autocommit(True)
    try:
        yield
    finally:
        if connection.info.transaction_status is TransactionStatus.IDLE:
            await connection.set_autocommit(False)
        else:  # It was interrupted. The pool replaces it.
            await connection.close()


def _cause(results: Sequence[object]) -> BaseException | None:
    """The error that made a batch fail. Postgres then skips the other queries, which fail for lack of a result."""
    errors = [result for result in results if isinstance(result, BaseException)]
    skipped = psycopg.ProgrammingError | psycopg.errors.PipelineAborted
    causes = (error for error in errors if not isinstance(error, skipped) or error.sqlstate)
    return next(causes, errors[0] if errors else None)


@asynccontextmanager
async def limited(
    connect: Connect, options: SessionOptions, longest: timedelta | None, *, reads_only: bool
) -> AsyncGenerator[AsyncConnection[Any]]:
    """A connection with these settings, until its transaction ends."""
    async with connect() as connection:
        if options.isolation is not None:
            # This has to come before any query.
            level = options.isolation.name.replace("_", " ")
            access = ", read only" if reads_only else ""
            await connection.execute(sql.SQL(f"set transaction isolation level {level}{access}"))
        if longest is not None:
            milliseconds = str(max(int(longest / timedelta(milliseconds=1)), 1))
            await connection.execute("select set_config('statement_timeout', %s, true)", (milliseconds,))
        yield connection


@asynccontextmanager
async def joining(connection: AsyncConnection[Any], settings: Collection[str]) -> AsyncGenerator[AsyncConnection[Any]]:
    """A connection of the application. What fails is undone, but not what the application did before."""
    async with connection.transaction():
        before = await current_settings(connection, settings)
        yield connection
        await apply_access(connection, before)
