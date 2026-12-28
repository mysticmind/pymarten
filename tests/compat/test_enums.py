"""Columns can have enums in another form than the JSON, and both sides fill them in and use them alike."""

from collections import Counter
from enum import Enum
from itertools import product

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, EnumStorage, JsonOptions, StoreOptions, fields
from tests.compat.bridge import DotnetMarten
from tests.compat.test_migrations import Schemas
from tests.database import MartenDatabases

REGRESSIONS = "DocumentDbTests.duplicated_field_regressions"


class Shade(Enum):
    RED = 0
    DARK_BLUE = 1


class Curtain(BaseModel):
    id: str
    shade: Shade = Shade.RED
    lining: Shade | None = None


@pytest.mark.baseline(
    f"{REGRESSIONS}.enum_serialized_as_string_duplicated_as_integer",
    "DocumentDbTests.duplicated_field.can_insert_document_with_duplicated_field_with_DuplicatedFieldEnumStorage_set_to_string",
)
@pytest.mark.parametrize("dotnet_adds", [False, True])
@pytest.mark.parametrize(("in_json", "in_column"), list(product(EnumStorage, EnumStorage)))
async def test_enums(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    in_json: EnumStorage,
    in_column: EnumStorage,
    *,
    dotnet_adds: bool,
) -> None:
    schemas = Schemas(dotnet_marten, marten_databases.empty())
    json = JsonOptions(enums=in_json, column_enums=in_column)
    options = StoreOptions(schema=schemas.ours, auto_create=AutoCreate.CREATE_OR_UPDATE, json=json)
    names = [
        *(["json_names"] if in_json is EnumStorage.STRING else []),
        *(["column_names"] if in_column is EnumStorage.STRING else []),
    ]

    def dotnet(start: str, *setup: str) -> object:
        return dotnet_marten(
            "enums", schemas.conninfo, options, schema=schemas.ours, start=start, setup=[*names, *setup]
        )

    async def store_ours(store: DocumentStore, name: str) -> None:
        async with store.lightweight_session() as session:
            session.store(Curtain(id=name, shade=Shade.DARK_BLUE, lining=Shade.RED), Curtain(id=f"{name}-plain"))
            await session.save_changes()

    # These were stored before there were columns.
    async with DocumentStore(schemas.conninfo, options) as store:
        await store_ours(store, "python-old")
    dotnet("dotnet-old")
    if dotnet_adds and in_json is in_column:  # Otherwise, Marten 10.7.0 fails or copies the wrong form.
        dotnet("dotnet", "duplicated")
    async with DocumentStore(schemas.conninfo, options) as store:
        store.documents.register(Curtain, duplicated=["shade", "lining"])
        await store_ours(store, "python")
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        theirs = dotnet("dotnet", "duplicated")
        await store.storage.assert_database_matches_configuration()
        c = fields(Curtain)
        async with store.query_session() as session:
            query = session.query(Curtain)
            blue = query.where(c.shade == Shade.DARK_BLUE)
            assert "d.shade =" in (await blue.to_command()).sql
            ours = {
                "blue": await blue.order_by(c.id).select(c.id).to_list(),
                "lined": await query.where(c.lining == Shade.RED).order_by(c.id).select(c.id).to_list(),
                "ordered": await query.order_by(c.shade, c.id).select(c.id).to_list(),
            }
            assert ours == theirs
            assert ours["blue"] == ours["lined"] == ["dotnet", "dotnet-old", "python", "python-old"]
            assert len(ours["ordered"]) == 8
    with psycopg.connect(schemas.conninfo) as connection:
        table = sql.Identifier(schemas.ours, "mt_doc_curtain")
        rows = connection.execute(sql.SQL("select shade, lining from {}").format(table)).fetchall()
    red, blue_one = ("Red", "DarkBlue") if in_column is EnumStorage.STRING else (0, 1)
    assert Counter(rows) == {(blue_one, red): 4, (red, None): 4}
