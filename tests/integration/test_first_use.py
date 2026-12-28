"""Several tasks that are the first to use a type of document."""

import asyncio
from typing import Any
from uuid import uuid4

import pytest
from psycopg import AsyncConnection, OperationalError
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, StoreOptions
from pymarten.documents import storage
from pymarten.documents.table import open_table
from tests.database import MartenDatabases


class Fresh(BaseModel):
    id: int


async def test_a_table_is_used_once_others_can_see_it(
    marten_databases: MartenDatabases, monkeypatch: pytest.MonkeyPatch
) -> None:
    committing = asyncio.Event()

    async def open_slowly(connection: AsyncConnection[Any], *rest: Any) -> Any:  # noqa: ANN401
        commit = connection.commit

        async def commit_slowly() -> None:
            committing.set()
            await asyncio.sleep(0.3)
            await commit()

        monkeypatch.setattr(connection, "commit", commit_slowly)
        return await open_table(connection, *rest)

    monkeypatch.setattr(storage, "open_table", open_slowly)
    options = StoreOptions(schema=f"fresh_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:

        async def save(number: int) -> None:
            async with store.lightweight_session() as session:
                session.insert(Fresh(id=number))
                await session.save_changes()

        first = asyncio.create_task(save(1))
        await committing.wait()
        await asyncio.gather(first, save(2), save(3))
        async with store.query_session() as session:
            assert await session.query(Fresh).count() == 3


async def test_ids_that_were_not_reserved_are_not_used(
    marten_databases: MartenDatabases, monkeypatch: pytest.MonkeyPatch
) -> None:
    options = StoreOptions(schema=f"fresh_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)

    async def save(store: DocumentStore) -> int:
        async with store.lightweight_session() as session:
            session.store(document := Fresh(id=0))
            await session.save_changes()
        return document.id

    async with (
        DocumentStore(marten_databases.empty(), options) as one,
        DocumentStore(marten_databases.empty(), options) as other,
    ):
        for store in (one, other):
            async with store.query_session() as session:
                assert await session.query(Fresh).count() == 0

        commit = AsyncConnection.commit
        committed: set[AsyncConnection[Any]] = set()

        async def fail(connection: AsyncConnection[Any]) -> None:
            if connection not in committed:  # The first time is when it was opened.
                committed.add(connection)
                return await commit(connection)
            await connection.close()
            raise OperationalError("the connection is lost")

        with monkeypatch.context() as patch:
            patch.setattr(AsyncConnection, "commit", fail)
            with pytest.raises(OperationalError):
                await save(one)
        assert await save(other) != await save(one)
