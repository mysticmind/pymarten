"""The connection of one session."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from typing import Any

import psycopg
from psycopg import AsyncConnection

from pymarten.errors import ConfigurationError
from pymarten.telemetry import SessionSpan, TrackLevel

type Connect = Callable[[], AbstractAsyncContextManager[AsyncConnection[Any]]]


class SessionConnection:
    """Borrows a pooled connection for each piece of work, or keeps one while the session holds locks."""

    def __init__(self, connect: Connect, span: SessionSpan | None = None) -> None:
        self._connect = connect
        self.span = span or SessionSpan(TrackLevel.NONE, "")
        self._reported: Exception | None = None
        self._batching = False
        self._keep = False
        """Whether a read of the batch wants to keep the connection after it."""
        self._held: tuple[AsyncConnection[Any], AsyncExitStack[bool | None]] | None = None

    @property
    def in_transaction(self) -> bool:
        return self._held is not None

    @property
    def is_batching(self) -> bool:
        return self._batching

    @asynccontextmanager
    async def __call__(self, purpose: str = "marten.command.execution.started") -> AsyncGenerator[AsyncConnection[Any]]:
        self.span.add(purpose)
        try:
            if self._held is not None:
                yield self._held[0]
            else:
                async with self._connect() as connection:
                    yield connection
        except Exception as error:
            if error is not self._reported:  # by a use within this one
                self._reported = error
                self.span.fail(error)
            raise

    async def begin(self) -> None:
        """Keep one connection, in a transaction, until `commit` or `rollback`."""
        self._keep = True
        if self._held is None:
            stack = AsyncExitStack[bool | None]()
            self._held = (await stack.enter_async_context(self._connect()), stack)

    async def batch(self, reads: Sequence[Awaitable[Any]]) -> list[Any]:
        """Do several reads at once, with as few round trips to the database as possible."""
        if self._batching:
            raise ConfigurationError("a batch cannot contain another one")
        was_held = self.in_transaction
        await self.begin()
        self._batching, self._keep = True, was_held
        self.span.add("marten.batch.execution.started")
        assert self._held is not None  # noqa: S101
        connection, _ = self._held
        failed = True
        try:
            async with connection.pipeline():
                results = await asyncio.gather(*reads, return_exceptions=True)
            error = _cause(results)
            failed = error is not None
        finally:
            self._batching = False
            if failed:
                self._keep = was_held
            if not self._keep:
                await self.rollback()
        if error is not None:
            raise error
        return results

    async def commit(self) -> None:
        if self._held is not None:
            (_, stack), self._held = self._held, None
            await stack.aclose()  # The pool commits when it takes the connection back.

    async def rollback(self) -> None:
        if self._batching:
            return  # The error that led to this ends the batch.
        if self._held is not None:
            (connection, stack), self._held = self._held, None
            try:
                await connection.rollback()
            finally:
                await stack.aclose()


def _cause(results: Sequence[object]) -> BaseException | None:
    """The error that made a batch fail. Postgres then skips the other queries, which fail for lack of a result."""
    errors = [result for result in results if isinstance(result, BaseException)]
    skipped = psycopg.ProgrammingError | psycopg.errors.PipelineAborted
    causes = (error for error in errors if not isinstance(error, skipped) or error.sqlstate)
    return next(causes, errors[0] if errors else None)
