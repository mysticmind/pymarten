"""Both sides find streams by the natural keys that the other has stored."""

from collections.abc import AsyncIterator
from dataclasses import replace
from typing import Annotated, Any
from uuid import UUID

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    DuplicateNaturalKeyError,
    Int64,
    NaturalKey,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
    natural_key_source,
)
from pymarten.errors import StreamId
from tests.compat.bridge import DotnetError, DotnetMarten
from tests.compat.conftest import new_stream_id
from tests.compat.test_migrations import Schemas
from tests.database import MartenDatabases


class Code(RootModel[str], frozen=True):
    pass


class CabinBuilt(BaseModel):
    code: Code
    number: int
    serial: Int64


class CabinRenamed(BaseModel):
    code: Code


class CabinClosed(BaseModel):
    pass


class _Cabin(BaseModel):
    code: Annotated[Code | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def on_named(self, event: CabinBuilt | CabinRenamed) -> None:
        self.code = event.code

    @natural_key_source
    @staticmethod
    def code_after(_: CabinClosed) -> Code | None:
        return None

    @applies
    def on_closed(self, _: CabinClosed) -> None:
        self.code = None


class Cabin(_Cabin):
    id: UUID


class KeyedCabin(_Cabin):
    id: str


class CabinNumber(BaseModel):
    id: UUID
    number: Annotated[int, NaturalKey()] = 0

    @natural_key_source
    @applies
    def on_built(self, event: CabinBuilt) -> None:
        self.number = event.number


class CabinSerial(BaseModel):
    id: UUID
    serial: Annotated[Int64, NaturalKey()] = 0

    @natural_key_source
    @applies
    def on_built(self, event: CabinBuilt) -> None:
        self.serial = event.serial


@pytest.fixture
def schemas(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> Schemas:
    return Schemas(dotnet_marten, marten_databases.empty())


@pytest.fixture(params=[False, True], ids=["whole", "partitions"])
async def store(
    schemas: Schemas, options: StoreOptions, request: pytest.FixtureRequest
) -> AsyncIterator[DocumentStore]:
    options = replace(
        options,
        schema=schemas.ours,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        partition_archived_streams=request.param,
    )
    store = DocumentStore(schemas.conninfo, options)
    models: list[type[BaseModel]] = (
        [KeyedCabin] if options.stream_identity is StreamIdentity.STRING else [Cabin, CabinNumber, CabinSerial]
    )
    for model in models:
        store.projections.snapshot(model, SnapshotLifecycle.INLINE)
    async with store:
        yield store


async def _find(store: DocumentStore, tenant: str | None, code: str) -> StreamId | None:
    async with store.query_session(tenant=tenant) as session:
        model: type[Cabin | KeyedCabin] = (
            KeyedCabin if store.options.stream_identity is StreamIdentity.STRING else Cabin
        )
        cabin = await session.events.fetch_latest(model, Code(code))
        return cabin.id if cabin else None


async def _append(store: DocumentStore, tenant: str | None, stream_id: StreamId, event: BaseModel) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, event)
        await session.save_changes()


async def test_natural_keys(
    dotnet_marten: DotnetMarten, schemas: Schemas, store: DocumentStore, tenant: str | None, options: StoreOptions
) -> None:
    def dotnet(start: str, code: str, stream: StreamId | None = None, number: int = 7, schema: str = "") -> Any:  # noqa: ANN401
        return dotnet_marten(
            "natural_keys",
            schemas.conninfo,
            options,
            tenant=tenant,
            schema=schema or schemas.ours,
            start=start,
            stream=stream,
            taken=code,
            number=number,
            setup=["partitions"] if store.options.partition_archived_streams else [],
        )

    keyed = options.stream_identity is StreamIdentity.STRING
    python, other = new_stream_id(options), new_stream_id(options)
    await _append(store, tenant, python, CabinBuilt(code=Code("A"), number=7, serial=2**40 + 7))
    numbers = {} if keyed else {"by_number": str(python), "by_serial": str(python)}
    assert dotnet("find", "A") == {"by_code": str(python), **numbers}
    if not keyed:
        async with store.query_session(tenant=tenant) as session:
            assert await session.events.fetch_latest(CabinNumber, 7) == CabinNumber(id=UUID(str(python)), number=7)
            assert await session.events.fetch_latest(CabinSerial, 2**40 + 7) is not None

    # Each side refuses what the other has, and sees its changes.
    with pytest.raises(DotnetError, match="DuplicateNaturalKeyException"):
        dotnet("build", "A", other, 8)
    assert dotnet("build", "B", other, 8)["by_code"] == str(other)
    with pytest.raises(DuplicateNaturalKeyError):
        await _append(store, tenant, python, CabinRenamed(code=Code("B")))
    dotnet("rename", "C", python)
    assert [await _find(store, tenant, code) for code in "ABC"] == [None, other, python]
    await _append(store, tenant, other, CabinRenamed(code=Code("A")))
    assert [dotnet("find", code)["by_code"] for code in "AB"] == [str(other), None]
    dotnet("close", "A", other)
    await _append(store, tenant, python, CabinClosed())
    assert await _find(store, tenant, "A") is None
    assert dotnet("find", "C")["by_code"] is None

    dotnet("find", "A", schema=schemas.theirs)
    ours, theirs = schemas.describe(schemas.ours), schemas.describe(schemas.theirs)
    for kind in ("columns", "indexes", "constraints"):
        rows = [[row for row in schema[kind] if "natural_key" in str(row)] for schema in (ours, theirs)]
        assert rows[0]
        assert rows[0] == rows[1]
    await store.storage.assert_database_matches_configuration()
    with psycopg.connect(schemas.conninfo) as connection:
        table = sql.Identifier(schemas.ours, "mt_natural_key_keyedcabin" if keyed else "mt_natural_key_cabin")
        assert connection.execute(sql.SQL("select * from {}").format(table)).fetchall() == []
