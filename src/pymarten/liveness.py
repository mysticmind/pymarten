"""Connections that notice when they lead nowhere.

A firewall or a host that fails can swallow everything without closing the connection. Whoever waits for an answer
then waits forever, and what the session has locked in the database stays locked.
"""

import asyncio
import logging
import os
import socket
from contextlib import suppress
from dataclasses import dataclass
from datetime import timedelta
from math import ceil
from types import TracebackType
from typing import Any, Self, override
from weakref import WeakSet

import psycopg
from psycopg import AsyncConnection, IsolationLevel
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg_pool import AsyncConnectionPool, PoolClosed

logger = logging.getLogger("pymarten")

LOST = "the connection to the database was lost without notice"
_GRACE = 1.0
"""How long an answer may still be on its way once the database is done."""
_KEY = "pid || '/' || extract(epoch from backend_start)"
"""Process ids are used again, so the start belongs to it."""
# The server also gives up on sessions whose client is gone, within about a minute.
_INTRODUCE = f"""
select pid, {_KEY}, set_config('tcp_keepalives_idle', '15', false), set_config('tcp_keepalives_interval', '5', false)
from pg_stat_activity where pid = pg_backend_pid()
"""  # noqa: S608
# With `track_activities` off, nobody can tell.
_IS_WORKING = f"select coalesce(state, '') not like 'idle%%' from pg_stat_activity where {_KEY} = %s"  # noqa: S608
_END = f"select pg_terminate_backend(pid) from pg_stat_activity where {_KEY} = any(%s)"  # noqa: S608


_STYLES = {"DateStyle": "ISO", "IntervalStyle": "postgres"}
"""How the server must write times to be understood. A database or role can have other settings."""


class OwnConnection(AsyncConnection[Any]):
    """Is always closed at the end of `async with`, also if the task is cancelled while this commits."""

    @override
    @classmethod
    async def connect(cls, conninfo: str = "", **settings: Any) -> Self:
        connection = await super().connect(conninfo, **settings)
        try:
            await connection._set_up()
        except BaseException:
            await connection.close()  # Nobody else has it yet.
            raise
        return connection

    async def _set_up(self) -> None:
        # As in .NET, whatever the database defaults to. Two appends to one stream would fail with a stricter one.
        await self.set_isolation_level(IsolationLevel.READ_COMMITTED)
        # The server has said how it writes them, so this usually takes no question.
        given = {name: self.info.parameter_status(name) or style for name, style in _STYLES.items()}
        if wrong := [name for name, style in _STYLES.items() if not given[name].startswith(style)]:
            for name in wrong:
                await self.execute("select set_config(%s, %s, false)", (name, _STYLES[name]))
            if not self.autocommit:
                await self.commit()

    @override
    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        try:
            await super().__aexit__(exc_type, exc, traceback)
        except asyncio.CancelledError:
            if getattr(self, "_pool", None) is None:
                await self.close()
            raise


@dataclass(slots=True)
class _Waiting:
    """One wait for an answer."""

    since: float
    checking: asyncio.Task[None] | None = None
    is_lost: bool = False


class CheckedConnection(OwnConnection):
    """Fails like a connection that breaks if the database is done, but its answer never arrives."""

    lifeline: Lifeline | None = None
    key: str = ""
    _waiting: _Waiting | None = None
    _timer: asyncio.TimerHandle | None = None
    """Looks at whatever is `_waiting` when it is due. Most answers come long before, so they share one timer."""
    _loop: asyncio.AbstractEventLoop | None = None
    """That of the timer, which is of no use to another one."""

    @override
    async def wait(self, *args: Any, **settings: Any) -> Any:
        lifeline = self.lifeline
        if lifeline is None:
            return await super().wait(*args, **settings)
        loop = asyncio.get_running_loop()
        waiting = self._waiting = _Waiting(loop.time())
        if self._timer is None or self._loop is not loop:
            self._loop = loop
            self._timer = loop.call_at(waiting.since + lifeline.check_after, self._look, lifeline, loop)
        answer = None
        try:
            answer = await super().wait(*args, **settings)
        except Exception:
            if not waiting.is_lost:
                raise
        finally:
            self._waiting = None
            if waiting.checking is not None:
                waiting.checking.cancel()
        if waiting.is_lost:
            await lifeline.replace_others()
            raise psycopg.OperationalError(LOST)
        if waiting.checking is not None:
            lifeline.keep(self.key)
        return answer

    def _look(self, lifeline: Lifeline, loop: asyncio.AbstractEventLoop) -> None:
        """Begin to check if the current wait takes too long. If it is a later one, look again when that is due."""
        self._timer = None
        if (waiting := self._waiting) is None:
            return  # The next wait starts the timer again.
        if (due := waiting.since + lifeline.check_after) > loop.time():
            self._timer = loop.call_at(due, self._look, lifeline, loop)
        else:
            waiting.checking = loop.create_task(self._check(lifeline, waiting))

    async def _check(self, lifeline: Lifeline, waiting: _Waiting) -> None:
        while await lifeline.is_working(self):  # noqa: ASYNC110
            await asyncio.sleep(lifeline.check_after)
        logger.warning("%s", LOST)
        waiting.is_lost = True
        self._hang_up()

    @override
    async def close(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        await super().close()

    def _hang_up(self) -> None:
        """End what waits for an answer at once. To cancel it would mean asking the database, and waiting again."""
        with suppress(OSError, psycopg.Error), socket.fromfd(self.fileno(), socket.AF_INET, socket.SOCK_STREAM) as ours:
            ours.shutdown(socket.SHUT_RDWR)


class Lifeline:
    """Looks after connections to one database. With no time to `check_after`, it leaves them alone."""

    def __init__(self, conninfo: str, check_after: timedelta | None) -> None:
        self._is_on = check_after is not None
        self.check_after = (check_after or timedelta(seconds=15)).total_seconds()
        self.conninfo = self._with_timeout(conninfo)
        self._abandoned: set[str] = set()
        self._pools = WeakSet[AsyncConnectionPool[AsyncConnection[Any]]]()

    def _with_timeout(self, conninfo: str) -> str:
        """Connecting can lead nowhere just as well, and would keep the workers of a pool busy for minutes."""
        is_given = "connect_timeout" in conninfo_to_dict(conninfo) or "PGCONNECT_TIMEOUT" in os.environ
        if is_given or not self._is_on:
            return conninfo
        return make_conninfo(conninfo, connect_timeout=max(2, ceil(self.check_after)))

    async def connect(self, *, autocommit: bool = False) -> AsyncConnection[Any]:
        connection = await CheckedConnection.connect(self.conninfo, autocommit=autocommit)
        try:
            await self.adopt(connection)
        except BaseException:
            await connection.close()
            raise
        return connection

    async def adopt(self, connection: AsyncConnection[Any]) -> None:
        """Look after a new connection from now on. Ends the sessions of those that were lost."""
        if not self._is_on or not isinstance(connection, CheckedConnection):
            return
        abandoned = list(self._abandoned)
        async with asyncio.timeout(self.check_after):
            row = await (await connection.execute(_INTRODUCE)).fetchone()
            if abandoned:
                await connection.execute(_END, (abandoned,))
            if not connection.autocommit:
                await connection.commit()
        self._abandoned.difference_update(abandoned)
        # Behind a pooler like PgBouncer, the session in the database can be that of somebody else at any time.
        if row is not None and row[0] == connection.info.backend_pid:
            connection.key, connection.lifeline = row[1], self

    def make_pool(
        self, connection_class: type[CheckedConnection], *, min_size: int, max_size: int, conninfo: str | None = None
    ) -> AsyncConnectionPool[AsyncConnection[Any]]:
        """A pool, not open yet, that replaces its connections once one was lost. It can prefer another server."""
        pool = AsyncConnectionPool[AsyncConnection[Any]](
            self._with_timeout(conninfo) if conninfo else self.conninfo,
            connection_class=connection_class,
            configure=self.adopt,
            min_size=min_size,
            max_size=max_size,
            open=False,
        )
        self._pools.add(pool)
        return pool

    async def replace_others(self) -> None:
        """What has swallowed one connection has probably swallowed those that are idle, too."""
        for pool in list(self._pools):
            with suppress(PoolClosed):
                await pool.drain()

    def keep(self, key: str) -> None:
        """The answer has come after all."""
        self._abandoned.discard(key)

    async def is_working(self, lost: CheckedConnection) -> bool:
        """Ask the database whether it still works for a session. If not, end that session."""
        try:
            async with (
                asyncio.timeout(self.check_after),
                await OwnConnection.connect(self._same_server(lost), autocommit=True) as connection,
            ):
                row = await (await connection.execute(_IS_WORKING, (lost.key,))).fetchone()
                if row is not None and row[0]:
                    return True
        except TimeoutError, psycopg.Error, OSError:
            # The next connection ends it.
            self._abandoned.add(lost.key)
            return False
        await asyncio.sleep(_GRACE)
        self._abandoned.add(lost.key)
        return False

    def _same_server(self, lost: CheckedConnection) -> str:
        """There can be several, of which each knows only its own sessions."""
        info = lost.info
        address = {"hostaddr": info.hostaddr} if info.hostaddr else {}
        return make_conninfo(self.conninfo, host=info.host, port=info.port, target_session_attrs="any", **address)
