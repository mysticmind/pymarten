"""The connection of one session."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from copy import copy
from dataclasses import dataclass, field
from typing import Any, Self

import psycopg
from psycopg import AsyncConnection

from pymarten.errors import ConfigurationError
from pymarten.row_security import Access, access_of, apply_access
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


@dataclass(slots=True)
class _State:
    """What the parts of a session that are for different tenants share."""

    reported: Exception | None = None
    batching: bool = False
    keep: bool = False
    """Whether a read of the batch wants to keep the connection after it."""
    held: _Transaction | None = None


class SessionConnection:
    """Borrows a pooled connection for each piece of work, or keeps one while the session holds locks."""

    def __init__(self, connect: Connect, span: SessionSpan | None = None) -> None:
        self._connect = connect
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

    @property
    def in_transaction(self) -> bool:
        return self._state.held is not None

    @property
    def is_batching(self) -> bool:
        return self._state.batching

    @asynccontextmanager
    async def __call__(self, purpose: str = "marten.command.execution.started") -> AsyncGenerator[AsyncConnection[Any]]:
        self.span.add(purpose)
        try:
            if self._state.held is not None:
                async with self.acting():
                    yield self._state.held.connection
            else:
                async with self._connect() as connection:
                    await apply_access(connection, self._access)
                    yield connection
        except Exception as error:
            if error is not self._state.reported:  # by a use within this one
                self._state.reported = error
                self.span.fail(error)
            raise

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
        self._state.keep = True
        if self._state.held is None:
            stack = AsyncExitStack[bool | None]()
            self._state.held = _Transaction(await stack.enter_async_context(self._connect()), stack)
            async with self.acting():
                pass

    async def batch(self, reads: Sequence[Awaitable[Any]]) -> list[Any]:
        """Do several reads at once, with as few round trips to the database as possible."""
        if self._state.batching:
            raise ConfigurationError("a batch cannot contain another one")
        was_held = self.in_transaction
        await self.begin()
        self._state.batching, self._state.keep = True, was_held
        self.span.add("marten.batch.execution.started")
        assert self._state.held is not None  # noqa: S101
        connection = self._state.held.connection
        failed = True
        try:
            async with connection.pipeline():
                results = await asyncio.gather(*reads, return_exceptions=True)
            error = _cause(results)
            failed = error is not None
        finally:
            self._state.batching = False
            if failed:
                self._state.keep = was_held
            if not self._state.keep:
                await self.rollback()
        if error is not None:
            raise error
        return results

    async def commit(self) -> None:
        if self._state.held is not None:
            held, self._state.held = self._state.held, None
            await held.stack.aclose()  # The pool commits when it takes the connection back.

    async def rollback(self) -> None:
        if self._state.batching:
            return  # The error that led to this ends the batch.
        if self._state.held is not None:
            held, self._state.held = self._state.held, None
            try:
                await held.connection.rollback()
            finally:
                await held.stack.aclose()


def _cause(results: Sequence[object]) -> BaseException | None:
    """The error that made a batch fail. Postgres then skips the other queries, which fail for lack of a result."""
    errors = [result for result in results if isinstance(result, BaseException)]
    skipped = psycopg.ProgrammingError | psycopg.errors.PipelineAborted
    causes = (error for error in errors if not isinstance(error, skipped) or error.sqlstate)
    return next(causes, errors[0] if errors else None)
