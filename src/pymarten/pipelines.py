"""Sends several statements before it waits for the first answer."""

from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any

from psycopg import AsyncConnection, AsyncCursor, DatabaseError
from psycopg.pq import TransactionStatus
from psycopg.rows import tuple_row

from pymarten.statements import WatchedConnection

type Statement = tuple[Any, Any]
"""The SQL, and its values: a list of them if it is to run several times, whose answers are then not kept."""


def pipeline_of(connection: AsyncConnection[Any]) -> AbstractAsyncContextManager[object]:
    """A pipeline that also begins the transaction if there is none. psycopg would wait for that."""
    if isinstance(connection, WatchedConnection) and connection.can_begin:
        return connection.beginning()
    return connection.pipeline()


def is_committed(connection: AsyncConnection[Any]) -> bool:
    """Whether a transaction that this session had begun has ended already, together with its last statements."""
    return isinstance(connection, WatchedConnection) and connection.info.transaction_status is TransactionStatus.IDLE


async def send_together(
    connection: AsyncConnection[Any], statements: Sequence[Statement], *, commit: bool = False
) -> tuple[list[AsyncCursor[Any]], BaseException | None]:
    """Send statements before waiting for the first answer. Returns a cursor for each, and what went wrong.

    The first cursor without a result is then the one that failed, and those before it have their answers.

    With `commit`, this also ends the transaction. PostgreSQL skips everything after an error, so it only does so if all
    of them have succeeded. Nothing may be left that could refuse the save because of an answer.
    """
    cursors = [connection.cursor(row_factory=tuple_row) for _ in statements]
    failure: BaseException | None = None
    try:
        async with pipeline_of(connection):
            try:
                for each, (query, values) in zip(cursors, statements, strict=True):
                    if isinstance(values, list):
                        await each.executemany(query, values)
                    else:
                        await each.execute(query, values)
                if commit:
                    # Not with a cursor of ours, which would count it as a request.
                    await AsyncCursor(connection).execute("commit", prepare=False)
            except DatabaseError as error:
                failure = error  # The end of the pipeline still brings the answers from before.
    except BaseException as error:
        failure = failure if failure is not None and isinstance(error, DatabaseError) else error
    return cursors, failure
