"""Both sides keep the bytes of documents in the same column."""

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import AutoCreate, BinaryData, DocumentStore, StoreOptions, fields
from tests.compat.bridge import DotnetMarten
from tests.compat.test_migrations import Schemas
from tests.database import MartenDatabases


class Scan(BaseModel):
    id: str
    shelf: str = ""
    binary_data: BinaryData = None


class ColorScan(Scan):
    depth: int = 0


@pytest.mark.parametrize("dotnet_first", [False, True])
async def test_binary_documents(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, dotnet_first: bool
) -> None:
    schemas = Schemas(dotnet_marten, marten_databases.empty())
    options = StoreOptions(schema=schemas.ours, auto_create=AutoCreate.CREATE_OR_UPDATE)

    def dotnet(schema: str) -> object:
        return dotnet_marten("binary_documents", schemas.conninfo, options, schema=schema)

    if dotnet_first:
        dotnet(schemas.ours)
    async with DocumentStore(schemas.conninfo, options) as store:
        store.documents.register(Scan, duplicated=["shelf"], soft_deleted=True, subclasses=[ColorScan])
        async with store.lightweight_session() as session:
            session.store(Scan(id="python", shelf="D", binary_data=b"\xff\x00"))
            await session.save_changes()
            answer = dotnet(schemas.ours)
            assert answer == {"dotnet": "AJ+Slg==", "empty": "", "none": None, "python": "/wA="}
            assert await session.query(Scan).order_by(fields(Scan).id).to_list() == [
                Scan(id="dotnet", shelf="A", binary_data=bytes([0, 159, 146, 150])),
                ColorScan(id="empty", shelf="B", depth=8, binary_data=b""),
                Scan(id="none", shelf="C"),
                Scan(id="python", shelf="D", binary_data=b"\xff\x00"),
            ]
    with psycopg.connect(schemas.conninfo) as connection:
        query = sql.SQL("select data from {}").format(sql.Identifier(schemas.ours, "mt_doc_scan"))
        assert not any("BinaryData" in data for (data,) in connection.execute(query))
    dotnet(schemas.theirs)
    ours, theirs = schemas.describe(schemas.ours), schemas.describe(schemas.theirs)
    for kind in ("columns", "indexes"):
        assert [row for row in ours[kind] if "scan" in str(row)] == [row for row in theirs[kind] if "scan" in str(row)]
