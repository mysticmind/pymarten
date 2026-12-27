"""Foreign keys are the same on both sides."""

from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, Field

from pymarten import AutoCreate, CascadeAction, DocumentStore, ForeignKey, StoreOptions, TenancyStyle
from tests.compat.test_migrations import Schemas, schemas

__all__ = ["schemas"]


class Writer(BaseModel):
    id: UUID = Field(default_factory=uuid4)


class Agency(BaseModel):
    id: str


class Book(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    writer_id: UUID | None = None
    agency_id: str | None = None
    sequel_to: UUID | None = None
    shelf: int | None = None


class Biography(BaseModel):
    id: UUID


@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_foreign_keys(schemas: Schemas, tenancy: TenancyStyle) -> None:
    tenant = "acme" if tenancy is TenancyStyle.CONJOINED else None
    options = StoreOptions(schema=schemas.ours, auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=tenancy)

    def dotnet(schema: str, step: str | None = None) -> dict[str, Any]:
        settings: Any = {"start": step} if step else {}
        return schemas._bridge("foreign_keys", schemas.conninfo, options, tenant=tenant, schema=schema, **settings)

    with psycopg.connect(schemas.conninfo) as connection:
        for schema in (schemas.ours, schemas.theirs):
            connection.execute(sql.SQL("create schema {}").format(sql.Identifier(schema)))
            table = sql.Identifier(schema, "shelves")
            connection.execute(sql.SQL("create table {} (code int primary key)").format(table))
            connection.execute(sql.SQL("insert into {} values (1)").format(table))

    async with DocumentStore(schemas.conninfo, options) as store:
        keys = [
            ForeignKey("writer_id", Writer, on_delete=CascadeAction.CASCADE),
            ForeignKey("agency_id", Agency, on_delete=CascadeAction.SET_NULL, on_update=CascadeAction.RESTRICT),
            ForeignKey("sequel_to", Book),
            ForeignKey("shelf", "shelves.code"),
        ]
        store.documents.register(Agency, tenancy=TenancyStyle.SINGLE)
        store.documents.register(Book, foreign_keys=keys)
        store.documents.register(Biography, foreign_keys=[ForeignKey("id", Writer)])
        async with store.lightweight_session(tenant=tenant) as session:
            writer, agency = Writer(), Agency(id="a")
            first = Book(writer_id=writer.id, agency_id="a", shelf=1)
            session.store(Biography(id=writer.id), first, Book(sequel_to=first.id), writer, agency)
            await session.save_changes()
        # .NET accepts this schema and uses it, and makes the same one by itself.
        assert dotnet(schemas.ours, "store") == {"books": 3, "biographies": 2}
        await store.storage.assert_database_matches_configuration()
    dotnet(schemas.theirs, "store")
    assert schemas.describe(schemas.ours) == schemas.describe(schemas.theirs)
