"""Columns can have enums in another form than the JSON, and both sides fill them in and use them alike."""

from collections import Counter
from enum import Enum
from itertools import product

import psycopg
import pytest
from psycopg import sql
from pydantic import AnyUrl, BaseModel, HttpUrl

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    EnumStorage,
    JsonOptions,
    StoreOptions,
    json_names,
)
from tests.compat.bridge import DotnetMarten
from tests.compat.test_migrations import Schemas
from tests.database import MartenDatabases
from tests.loose import fields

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


@json_names(PICK_UP="pick-up & go")
class Handover(Enum):
    HOME = 0
    PICK_UP = 1
    LOCKER = 2


class HandedOver(BaseModel):
    id: str
    handover: Handover = Handover.HOME
    tried: list[Handover] = []
    costs: dict[Handover, int] = {}


RENAMED = "CoreTests.serialization_regressions"


@pytest.mark.baseline(
    *(
        f"{RENAMED}.{name}"
        for name in (
            "a_duplicated_column_keeps_comparing_against_the_declared_name",
            "a_hashset_contains_finds_a_renamed_member",
            "a_list_contains_finds_a_renamed_member",
            "a_renamed_member_containing_an_escaped_character_is_decoded",
            "an_array_contains_finds_a_renamed_member",
            "can_be_found_by_the_member_it_was_stored_as",
            "in_finds_a_renamed_member",
            "is_one_of_finds_a_renamed_member",
            "select_a_nullable_renamed_member",
            "select_a_renamed_member",
            "select_a_renamed_member_in_a_batch",
            "select_a_renamed_member_through_first",
            "select_many_over_renamed_members",
            "the_declared_name_no_longer_matches_a_renamed_member",
        )
    )
)
@pytest.mark.parametrize("duplicated", [False, True])
@pytest.mark.parametrize(("in_json", "in_column"), list(product(EnumStorage, EnumStorage)))
async def test_renamed_members(
    dotnet_marten: DotnetMarten,
    marten_databases: MartenDatabases,
    in_json: EnumStorage,
    in_column: EnumStorage,
    *,
    duplicated: bool,
) -> None:
    schemas, by_name = Schemas(dotnet_marten, marten_databases.empty()), in_json is EnumStorage.STRING
    options = StoreOptions(
        schema=schemas.ours,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        json=JsonOptions(enums=in_json, column_enums=in_column),
    )
    setup = [
        "crates",
        *(["json_names"] if by_name else []),
        *(["column_names"] if in_column is EnumStorage.STRING else []),
        *(["duplicated"] if duplicated else []),
    ]
    async with DocumentStore(schemas.conninfo, options) as store:
        if duplicated:
            store.documents.register(HandedOver, duplicated=["handover"])
        async with store.lightweight_session() as session:
            crate = HandedOver(
                id="python",
                handover=Handover.PICK_UP,
                tried=[Handover.HOME, Handover.PICK_UP],
                costs={Handover.PICK_UP: 3},
            )
            session.store(crate, HandedOver(id="python-plain"))
            await session.save_changes()
        theirs = dotnet_marten("enums", schemas.conninfo, options, schema=schemas.ours, start="dotnet", setup=setup)
        p = fields(HandedOver)
        async with store.query_session() as session:
            query = session.query(HandedOver).order_by(p.id)
            both = ["dotnet", "python"]
            assert theirs == {
                "picked": both,
                "wanted": None if duplicated else both,  # .NET fails or finds nothing, because of a bug
                "tried": both,
                "read": ["PickUp Home+PickUp 3", "Home  0"] * 2,
            }
            for condition in (
                p.handover == Handover.PICK_UP,
                p.handover.in_([Handover.PICK_UP, Handover.LOCKER]),
                p.tried.contains(Handover.PICK_UP),
                p.costs[Handover.PICK_UP] == 3,
            ):
                assert await query.where(condition).select(p.id).to_list() == both
            assert await query.where(p.handover == Handover.LOCKER).count() == 0
            assert await query.select(p.handover).to_list() == [Handover.PICK_UP, Handover.HOME] * 2
            assert await query.select(p.handover).first() is Handover.PICK_UP
            [batched] = await session.batch(query.select(p.handover).first())
            assert batched is Handover.PICK_UP
            assert await session.load(HandedOver, "dotnet") == crate.model_copy(update={"id": "dotnet"})
        with psycopg.connect(schemas.conninfo) as connection:
            table = sql.Identifier(schemas.ours, "mt_doc_handedover")
            rows = connection.execute(sql.SQL("select data from {} where data -> 'Costs' <> '{{}}'").format(table))
            stored = "pick-up & go" if by_name else 1
            for (data,) in rows.fetchall():
                assert (data["Handover"], data["Tried"][1]) == (stored, stored)
                assert list(data["Costs"]) == ["pick-up & go"]
            if duplicated:
                columns = connection.execute(sql.SQL("select distinct handover from {}").format(table)).fetchall()
                names = {"PickUp", "Home"} if in_column is EnumStorage.STRING else {0, 1}
                assert {column for (column,) in columns} == names


async def test_renamed_members_in_a_new_column(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema="renamed_later", auto_create=AutoCreate.CREATE_OR_UPDATE, json=JsonOptions(enums=EnumStorage.STRING)
    )
    conninfo, p = marten_databases.new(None), fields(HandedOver)
    async with DocumentStore(conninfo, options) as store, store.lightweight_session() as session:
        session.store(HandedOver(id="old", handover=Handover.PICK_UP))
        await session.save_changes()
    async with DocumentStore(conninfo, options) as store, store.query_session() as query:
        store.documents.register(HandedOver, duplicated=["handover"])
        await store.storage.apply_all_configured_changes_to_database()
        found = query.query(HandedOver).where(p.handover == Handover.PICK_UP)
        assert "d.handover =" in (await found.to_command()).sql
        assert await found.select(p.handover).to_list() == [Handover.PICK_UP]


def test_mistakes_in_names() -> None:
    class Way(Enum):
        IN = 0
        OUT = 1

    with pytest.raises(ConfigurationError, match="has no UP"):
        json_names(UP="up")(Way)
    with pytest.raises(ConfigurationError, match="same name"):
        json_names(IN="out")(Way)


class Bookmark(BaseModel):
    id: str
    link: HttpUrl | None = None
    more: list[AnyUrl] = []


async def test_urls(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> None:
    """They have nothing to do with enums, but are values that .NET also writes as text: a `Uri`."""
    schemas, link = Schemas(dotnet_marten, marten_databases.empty()), fields(Bookmark).link
    options = StoreOptions(schema=schemas.ours, auto_create=AutoCreate.CREATE_OR_UPDATE)
    ours = Bookmark(id="python", link=HttpUrl("https://example.com/a?b=1"), more=[AnyUrl("ftp://example.com/x")])
    async with DocumentStore(schemas.conninfo, options) as store:
        async with store.lightweight_session() as session:
            session.store(ours)
            await session.save_changes()
        theirs = dotnet_marten(
            "enums", schemas.conninfo, options, schema=schemas.ours, start="dotnet", setup=["bookmarks"]
        )
        assert theirs["read"] == [
            f"{name} https://example.com/a?b=1 ftp://example.com/x" for name in ("dotnet", "python")
        ]
        async with store.query_session() as query:
            found = await query.query(Bookmark).where(link == ours.link).order_by(fields(Bookmark).id).to_list()
            assert found == [ours.model_copy(update={"id": "dotnet"}), ours]
