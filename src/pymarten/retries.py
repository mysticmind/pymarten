"""When to try something again."""

import asyncio
import random
from collections.abc import Callable, Coroutine
from functools import wraps
from typing import Any, Concatenate, Protocol

import psycopg
from psycopg_pool import PoolTimeout

from pymarten.connection import SessionConnection

SAVE_DELAYS = (0.05, 0.1, 0.2, 0.4)
_READ_DELAYS = (0.05, 0.1, 0.2)

_TEMPORARY = frozenset(
    {
        "40000",  # transaction_rollback
        "40P01",  # deadlock_detected
        "53000",  # insufficient_resources
        "53100",  # disk_full
        "53200",  # out_of_memory
        "53300",  # too_many_connections
        "53400",  # configuration_limit_exceeded
        "55000",  # object_not_in_prerequisite_state
        "55006",  # object_in_use
        "55P03",  # lock_not_available
        "57P03",  # cannot_connect_now
        "58000",  # system_error
        "58030",  # io_error
    }
)
_DISCONNECTED = frozenset(
    {
        "57P01",  # admin_shutdown
        "57P02",  # crash_shutdown
        "57P05",  # idle_session_timeout
    }
)


def can_save_again(error: psycopg.Error) -> bool:
    """Whether a save is known to be undone, and trying again can help.

    These are the same errors as in .NET, which Postgres itself reported. Broken connections are not among them, because
    the save may have succeeded. Neither are serialization failures, because the changes were based on data that is no
    longer true.
    """
    return error.sqlstate in _TEMPORARY


def can_read_again(error: psycopg.Error) -> bool:
    """Whether a read can work next time. Timeouts are not repeated, because they have taken long enough already."""
    if error.sqlstate is None:
        # The connection broke, or could not be made.
        return isinstance(error, psycopg.OperationalError) and not isinstance(error, PoolTimeout)
    return error.sqlstate in _TEMPORARY | _DISCONNECTED or error.sqlstate.startswith("08")


async def pause(delay: float) -> None:
    """Not always equally long, or those that got in each other's way would do so again."""
    await asyncio.sleep(delay * random.uniform(0.5, 1.5))  # noqa: S311


class _Reads(Protocol):
    @property
    def reads_with(self) -> SessionConnection: ...


def repeatable[S: _Reads, **P, R](
    read: Callable[Concatenate[S, P], Coroutine[Any, Any, R]],
) -> Callable[Concatenate[S, P], Coroutine[Any, Any, R]]:
    """Let a method that only reads try again, unless it is part of a transaction, which would be gone."""

    @wraps(read)
    async def repeated(self: S, /, *args: P.args, **kwargs: P.kwargs) -> R:
        for delay in _READ_DELAYS if self.reads_with.can_repeat else ():
            try:
                return await read(self, *args, **kwargs)
            except psycopg.Error as error:
                if not can_read_again(error):
                    raise
                await pause(delay)
                if error.sqlstate not in _TEMPORARY:
                    await self.reads_with.recover()
        return await read(self, *args, **kwargs)

    return repeated
