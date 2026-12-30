"""Connections that tell which statements they send."""

import logging
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from textwrap import shorten
from time import perf_counter
from typing import Any, Self, override

import psycopg
from psycopg import AsyncCursor, AsyncServerCursor
from psycopg.pq import PipelineStatus, TransactionStatus

from pymarten.liveness import CheckedConnection

_LOGGER = logging.getLogger("pymarten.sql")
_LONGEST = 2000
"""How much of a statement an error tells."""


class WatchedConnection(CheckedConnection):
    """Logs every statement on the level DEBUG, with the time it took, but without the values of its parameters."""

    count: Callable[[], None] | None = None
    """Told about every statement, by the session that uses this connection at the moment."""

    def __init__(self, *args: Any, **settings: Any) -> None:  # noqa: ANN401
        super().__init__(*args, **settings)
        self.cursor_factory = WatchedCursor
        self.server_cursor_factory = _WatchedServerCursor
        self._begun = False
        """Whether we have begun the transaction, and not psycopg."""

    @property
    @override
    def autocommit(self) -> bool:
        # psycopg must not know of a transaction that we have begun, but whoever gets the connection should.
        return super().autocommit and not self._begun

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._set_autocommit(value)

    @property
    def can_begin(self) -> bool:
        """Whether the next statement begins a transaction."""
        info = self.info
        return (
            not self.autocommit
            and info.transaction_status is TransactionStatus.IDLE
            and info.pipeline_status is PipelineStatus.OFF
        )

    @asynccontextmanager
    async def beginning(self) -> AsyncGenerator[None]:
        """Begin a transaction together with the statement in here, which saves a trip to the database.

        psycopg waits until the transaction has begun, so it must not know of it before the end.
        """
        await self.set_autocommit(True)
        self._begun = True
        try:
            async with self.pipeline():
                await AsyncCursor(self).execute("begin isolation level read committed", prepare=False)
                yield
        finally:
            await self.forget_begun()

    @override
    async def commit(self) -> None:
        await super().commit()
        await self.forget_begun()

    @override
    async def rollback(self) -> None:
        await super().rollback()
        await self.forget_begun()

    async def forget_begun(self) -> None:
        """Leave it to psycopg again to begin transactions, once ours has ended in whatever way."""
        if self._begun and self.info.transaction_status is TransactionStatus.IDLE:
            self._begun = False
            await self.set_autocommit(False)


class _Watched(AsyncCursor[Any]):
    @override
    async def execute(self, query: Any, params: Any = None, **settings: Any) -> Self:
        connection = self.connection
        if isinstance(connection, WatchedConnection) and connection.count is not None:
            connection.count()
        start = perf_counter()
        try:
            await self._send(query, params, **settings)
        except psycopg.Error as error:
            text = self._text(query, params)
            _LOGGER.debug("failed after %.1f ms with %s: %s", _since(start), type(error).__name__, text)
            if connection.info.pipeline_status is PipelineStatus.OFF:  # Or it can be the error of an earlier one.
                error.add_note(f"The statement was: {shorten(text, _LONGEST, placeholder=' …')}")
            raise
        if _LOGGER.isEnabledFor(logging.DEBUG):
            _LOGGER.debug("%.1f ms: %s", _since(start), self._text(query, params))
        return self

    async def _send(self, query: Any, params: Any, **settings: Any) -> None:  # noqa: ANN401
        await super().execute(query, params, **settings)

    def _text(self, query: Any, params: Any) -> str:  # noqa: ANN401
        """What was sent, which does not contain any values."""
        sent = self._query
        if sent is None:  # psycopg does not keep it in a pipeline.
            try:
                sent = self._convert_query(query, params)
            except psycopg.Error:
                return type(query).__name__
        return " ".join(sent.query.decode(errors="replace").split())


class WatchedCursor(_Watched):
    @override
    async def _send(self, query: Any, params: Any, **settings: Any) -> None:
        connection = self.connection
        if isinstance(connection, WatchedConnection):
            await connection.forget_begun()
            # Only what has parameters is known to be a single statement.
            if params and connection.can_begin:
                async with connection.beginning():
                    await super()._send(query, params, **settings)
                return
        await super()._send(query, params, **settings)

    @override
    async def executemany(self, query: Any, params_seq: Any, *, returning: bool = False) -> None:
        if isinstance(params_seq, list) and len(params_seq) == 1:
            await self.execute(query, params_seq[0])
        else:
            await super().executemany(query, params_seq, returning=returning)


class _WatchedServerCursor(_Watched, AsyncServerCursor[Any]):
    """For results that are read bit by bit."""

    @override
    async def close(self) -> None:
        try:
            await super().close()
        finally:
            # If this was cancelled, the end of the transaction closes the cursor in the database.
            self._closed = True


def _since(start: float) -> float:
    return (perf_counter() - start) * 1000
