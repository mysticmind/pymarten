"""Tells daemons about new events right away, instead of letting them find out."""

import asyncio
import logging
from typing import Any

from psycopg import AsyncConnection, AsyncCursor, sql

CHANNEL = "mt_events_appended"
"""That of .NET Marten, whose daemons are woken as well."""

logger = logging.getLogger("pymarten.daemon")


async def notify_appended(executor: AsyncConnection[Any] | AsyncCursor[Any]) -> None:
    """Wake the daemons of this database, once the transaction is committed."""
    await executor.execute("select pg_notify(%s, '')", (CHANNEL,))


async def listen(conninfo: str, appended: asyncio.Event, retry_after: float) -> None:
    """Set the event whenever somebody appends, until this is cancelled. Without a connection, keep trying."""
    is_known = False
    while True:
        try:
            async with await AsyncConnection.connect(conninfo, autocommit=True) as connection:
                await connection.execute(sql.SQL("listen {}").format(sql.Identifier(CHANNEL)))
                is_known = False
                # Something may have come before this.
                appended.set()
                async for _ in connection.notifies():
                    appended.set()
        except Exception:
            if not is_known:
                logger.exception("The daemon cannot listen for new events. It looks for them regularly instead")
            is_known = True
        await asyncio.sleep(retry_after)
