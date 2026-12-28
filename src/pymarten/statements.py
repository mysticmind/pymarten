"""Connections that tell which statements they send."""

import logging
from collections.abc import Callable
from textwrap import shorten
from time import perf_counter
from typing import Any, Self, override

import psycopg
from psycopg import AsyncCursor, AsyncServerCursor
from psycopg.pq import PipelineStatus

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


class _Watched(AsyncCursor[Any]):
    @override
    async def execute(self, query: Any, params: Any = None, **settings: Any) -> Self:
        connection = self.connection
        if isinstance(connection, WatchedConnection) and connection.count is not None:
            connection.count()
        start = perf_counter()
        try:
            await super().execute(query, params, **settings)
        except psycopg.Error as error:
            text = self._text(query)
            _LOGGER.debug("failed after %.1f ms with %s: %s", _since(start), type(error).__name__, text)
            if connection.info.pipeline_status is PipelineStatus.OFF:  # Or it can be the error of an earlier one.
                error.add_note(f"The statement was: {shorten(text, _LONGEST, placeholder=' …')}")
            raise
        if _LOGGER.isEnabledFor(logging.DEBUG):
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
