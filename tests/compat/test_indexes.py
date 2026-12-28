"""Indexes and text searches are the same on both sides."""

from datetime import date
from typing import Any

import pytest
from pydantic import BaseModel, Field
from sqlalchemy import ColumnElement

from pymarten import (
    AutoCreate,
    DocumentStore,
    FullTextIndex,
    GinIndex,
    Index,
    IndexCasing,
    IndexMethod,
    Metadata,
    NgramIndex,
    StoreOptions,
    TenancyStyle,
    TextSearch,
    TextWeight,
    text_search,
)
from tests.compat.test_migrations import Schemas, schemas
from tests.loose import fields

__all__ = ["schemas"]


class Printer(BaseModel):
    city: str = ""
    branches: list[str] = []


class Chapter(BaseModel):
    name: str


class Pamphlet(BaseModel):
    id: str
    title: str = ""
    body: str = ""
    shelf: str = ""
    editor: str | None = None
    pages: int = 0
    printed_on: date = date(2024, 1, 1)
    printer: Printer = Field(default_factory=Printer)
    chapters: list[Chapter] = []


class Flyer(BaseModel):
    id: str
    text: str = ""
    tags: list[str] = []


INDEXES: list[Index | GinIndex | FullTextIndex | NgramIndex] = [
    Index("editor", descending=True),
    Index("title", casing=IndexCasing.LOWER),
    Index("pages", descending=True, nulls_first=False, where="(data ->> 'Pages')::int > 10"),
    Index("printer.city", method=IndexMethod.HASH),
    Index("title", "printed_on", unique=True, per_tenant=True, nulls_distinct=False, include=["shelf"]),
    Index("body", collation="C", name="body_in_order", fill_factor=80),
    Index(Metadata.LAST_MODIFIED),
    Index(Metadata.CREATED_AT),
    Index(Metadata.TENANT_ID),
    Index(Metadata.DELETED_AT),
    GinIndex("chapters"),
    GinIndex("printer.branches"),
    FullTextIndex("title", "body"),
    FullTextIndex("shelf", config="italian"),
    FullTextIndex({"title": TextWeight.A, "body": TextWeight.C}, config="simple", name="mt_weighted"),
    NgramIndex("title"),
    NgramIndex("printer.city"),
    NgramIndex("shelf"),
]

PAMPHLETS = [
    Pamphlet(id="1", title="Snow", body="Nothing about foxes, nothing at all"),
    Pamphlet(id="2", title="The fox in the snow", body="It is 100% white"),
    Pamphlet(id="3", title="Weather", body="Some snow and rain, and a fox"),
    Pamphlet(id="4", title="Foxtrot", body="Dancing in snowy places"),
]


@pytest.mark.parametrize("term", ["snow", "fox snow", "the snow", "sno", "it's 100% 'white'", "nothing", "snöw"])
@pytest.mark.parametrize("folded", [False, True], ids=["accents", "no accents"])
async def test_indexes(schemas: Schemas, term: str, folded: bool) -> None:
    def dotnet(schema: str) -> dict[str, Any]:
        return schemas._bridge("indexes", schemas.conninfo, options, schema=schema, start=term, number=int(folded))

    options = StoreOptions(schema=schemas.ours, auto_create=AutoCreate.CREATE_OR_UPDATE, ngrams_without_accents=folded)
    async with DocumentStore(schemas.conninfo, options) as store:
        store.documents.register(
            Pamphlet,
            tenancy=TenancyStyle.CONJOINED,
            soft_deleted=True,
            gin_index=True,
            duplicated=["shelf", "editor"],
            indexes=INDEXES,
        )
        store.documents.register(
            Flyer,
            indexes=[FullTextIndex()],
            storage_parameters={"fillfactor": 90, "autovacuum_vacuum_scale_factor": 0.01},
        )
        p, f = fields(Pamphlet), fields(Flyer)
        async with store.lightweight_session(tenant="acme") as session:
            session.store(*PAMPHLETS)
            session.store(Flyer(id="1", text="Sale", tags=["snow", "fox"]), Flyer(id="2", text="Nothing"))
            await session.save_changes()

            async def ids(*conditions: ColumnElement[bool]) -> list[str]:
                return await session.query(Pamphlet).where(*conditions).order_by(p.id).select(p.id).to_list()

            web = text_search(p, term, config="simple")
            grams = p.title.ngram_search(term)
            found = {
                "web": await session.query(Pamphlet).where(web).order_by(web.rank.desc()).select(p.id).to_list(),
                "plain": await ids(text_search(p, term, mode=TextSearch.PLAIN)),
                "phrase": await ids(text_search(p, term, mode=TextSearch.PHRASE)),
                "prefix": await ids(text_search(p, term, mode=TextSearch.PREFIX)),
                "ngram": await ids(grams),
                "ranked": await session.query(Pamphlet).where(grams).order_by(grams.rank.desc()).select(p.id).to_list(),
                "whole": await session.query(Flyer)
                .where(text_search(f, term, mode=TextSearch.PLAIN))
                .order_by(f.id)
                .select(f.id)
                .to_list(),
            }
        assert any(found.values()) or (term == "snöw" and not folded)
        assert found == dotnet(schemas.ours)
        await store.storage.assert_database_matches_configuration()
    dotnet(schemas.theirs)
    ours, theirs = schemas.describe(schemas.ours), schemas.describe(schemas.theirs)
    assert ours["indexes"] == theirs["indexes"]
    assert ours == theirs
