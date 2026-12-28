"""Connections that tell which statements they send."""

import logging
from collections.abc import Callable
from time import perf_counter
from typing import Any, Self, override

import psycopg
from psycopg import AsyncCursor, AsyncServerCursor

from pymarten.liveness import CheckedConnection

_LOGGER = logging.getLogger("pymarten.sql")


class WatchedConnection(CheckedConnection):
    """Logs every statement on the level DEBUG, with the time it took, but without the values of its parameters."""

    count: Callable[[], None] | None = None
    """Told about every statement, by the session that uses this connection at the moment."""

    def __init__(self, *args: Any, **settings: Any) -> None:  # noqa: ANN401
        super().__init__(*args, **settings)
        self.cursor_factory = WatchedCursor
        self.server_cursor_factory = _WatchedServerCursor


class _Watched(AsyncCursor[Any]):
    @override
    async def execute(self, query: Any, params: Any = None, **settings: Any) -> Self:
        connection = self.connection
        if isinstance(connection, WatchedConnection) and connection.count is not None:
            connection.count()
        if not _LOGGER.isEnabledFor(logging.DEBUG):
            return await super().execute(query, params, **settings)
        start = perf_counter()
        try:
            await super().execute(query, params, **settings)
        except psycopg.Error as error:
            _LOGGER.debug("failed after %.1f ms with %s: %s", _since(start), type(error).__name__, self._text(query))
            raise
        _LOGGER.debug("%.1f ms: %s", _since(start), self._text(query))
        return self

    def _text(self, query: Any) -> str:  # noqa: ANN401
        """What was sent, which does not contain any values."""
        sent = self._query.query if self._query is not None else None
        return " ".join(sent.decode(errors="replace").split()) if sent is not None else type(query).__name__


class WatchedCursor(_Watched):
    pass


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
