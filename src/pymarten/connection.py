"""The connection of one session."""

from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from typing import Any

from psycopg import AsyncConnection

type Connect = Callable[[], AbstractAsyncContextManager[AsyncConnection[Any]]]


class SessionConnection:
    """Borrows a pooled connection for each piece of work, or keeps one while the session holds locks."""

    def __init__(self, connect: Connect) -> None:
        self._connect = connect
        self._held: tuple[AsyncConnection[Any], AsyncExitStack[bool | None]] | None = None

    @property
    def in_transaction(self) -> bool:
        return self._held is not None

    @asynccontextmanager
    async def __call__(self) -> AsyncGenerator[AsyncConnection[Any]]:
        if self._held is not None:
            yield self._held[0]
        else:
            async with self._connect() as connection:
                yield connection

    async def begin(self) -> None:
        """Keep one connection, in a transaction, until `commit` or `rollback`."""
        if self._held is None:
            stack = AsyncExitStack[bool | None]()
            self._held = (await stack.enter_async_context(self._connect()), stack)

    async def commit(self) -> None:
        if self._held is not None:
            (_, stack), self._held = self._held, None
            await stack.aclose()  # The pool commits when it takes the connection back.

    async def rollback(self) -> None:
        if self._held is not None:
            (connection, stack), self._held = self._held, None
            try:
                await connection.rollback()
            finally:
                await stack.aclose()
