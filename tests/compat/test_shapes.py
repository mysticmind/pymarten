"""Both sides understand the calculated values, the enums as keys and the types of values that the other one stores."""

from decimal import Decimal
from enum import Enum
from json import loads as json_of
from typing import Annotated, Literal

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, Field, computed_field

from pymarten import AutoCreate, Casing, DocumentStore, EnumStorage, JsonOptions, StoreOptions
from tests.compat.bridge import DotnetMarten
from tests.compat.test_migrations import Schemas
from tests.database import MartenDatabases
from tests.loose import fields


class Shade(Enum):
    RED = 0
    DARK_BLUE = 1


class ByCard(BaseModel):
    type: Literal["card"] = Field(default="card", alias="$type")
    digits: str


class ByCash(BaseModel):
    type: Literal["cash"] = Field(default="cash", alias="$type")
    given: Decimal


class Hamper(BaseModel):
    id: str
    price: Decimal = Decimal(0)
    count: int = 0
    stock: dict[Shade, int] = {}
    payment: Annotated[ByCard | ByCash, Field(discriminator="type")] | None = None

    @computed_field  # type: ignore[prop-decorator]
    @property
    def total(self) -> Decimal:
        return self.price * self.count


@pytest.mark.parametrize("camel", [False, True])
@pytest.mark.parametrize("dotnet_first", [False, True])
async def test_shapes(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, *, dotnet_first: bool, camel: bool
) -> None:
    schemas = Schemas(dotnet_marten, marten_databases.empty())
    json = JsonOptions(casing=Casing.CAMEL, enums=EnumStorage.STRING) if camel else JsonOptions()
    options = StoreOptions(schema=schemas.ours, auto_create=AutoCreate.CREATE_OR_UPDATE, json=json)

    def dotnet(schema: str) -> object:
        return dotnet_marten("shapes", schemas.conninfo, options, schema=schema, number=int(camel))

    if dotnet_first:
        dotnet(schemas.ours)
    ours = [
        Hamper(id="python", price=Decimal("1.5"), count=6, stock={Shade.DARK_BLUE: 3}, payment=ByCard(digits="99")),
        Hamper(id="python-none"),
    ]
    async with DocumentStore(schemas.conninfo, options) as store:
        store.documents.register(Hamper, duplicated=["total"])
        async with store.lightweight_session() as session:
            session.store(*ours)
            await session.save_changes()
            assert dotnet(schemas.ours) == {
                "expensive": ["dotnet", "python"],
                "dotnet": {"total": 10.0, "blue": 7, "payment": "20"},
                "dotnet-card": {"total": 0, "blue": None, "payment": "1234"},
                "python": {"total": 9.0, "blue": 3, "payment": "99"},
                "python-none": {"total": 0, "blue": None, "payment": None},
            }
        async with store.query_session() as reader:
            b = fields(Hamper)
            query = reader.query(Hamper).order_by(b.id)
            assert await query.to_list() == [
                Hamper(
                    id="dotnet",
                    price=Decimal("2.5"),
                    count=4,
                    stock={Shade.DARK_BLUE: 7},
                    payment=ByCash(given=Decimal(20)),
                ),
                Hamper(id="dotnet-card", payment=ByCard(digits="1234")),
                *ours,
            ]
            names = query.select(b.id)
            assert await names.where(b.total > 5).to_list() == ["dotnet", "python"]
            assert await names.where(b.stock[Shade.DARK_BLUE] == 7).to_list() == ["dotnet"]
            assert await names.where(b.stock.has_key(Shade.DARK_BLUE)).to_list() == ["dotnet", "python"]
            assert await names.where(b.payment.is_type(ByCard)).to_list() == ["dotnet-card", "python"]
            assert await names.where(b.payment.as_type(ByCash).given > 1).to_list() == ["dotnet"]
            # Each side goes on where the other one stopped.
            ordered = reader.query(Hamper).order_by(b.total.desc(), b.id).json()
            name, cursor = "id" if camel else "Id", ""
            for ids in ("dotnet", "python"), ("dotnet-card", "python-none"):
                theirs = dotnet_marten(
                    "shapes", schemas.conninfo, options, schema=schemas.ours, number=int(camel), start=cursor
                )
                page = await ordered.page_after(theirs["next"], size=1)
                assert [json_of(text)[name] for text in (theirs["items"][1:-1], *page.items)] == [*ids]
                assert theirs["items"] == f"[{await reader.load_json(Hamper, ids[0])}]"
                cursor = page.next_cursor or ""
            assert cursor == ""
    with psycopg.connect(schemas.conninfo) as connection:
        select = sql.SQL("select data from {} where id in ('python-none', 'dotnet-card') order by id")
        rows = connection.execute(select.format(sql.Identifier(schemas.ours, "mt_doc_hamper"))).fetchall()
        assert rows[0][0].keys() == rows[1][0].keys()
    dotnet(schemas.theirs)
    created, theirs = schemas.describe(schemas.ours), schemas.describe(schemas.theirs)
    for kind in ("columns", "indexes"):
        assert [row for row in created[kind] if "hamper" in str(row)] == [
            row for row in theirs[kind] if "hamper" in str(row)
        ]
