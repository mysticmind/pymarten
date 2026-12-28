"""PyMarten and .NET Marten 10.7 share documents, in tables that PyMarten created."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import IntEnum
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    DocumentStore,
    Index,
    Int64,
    StoreOptions,
)
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases
from tests.loose import fields


class Priority(IntEnum):
    NORMAL = 0
    EXPRESS = 1
    SAME_DAY = 2


class Destination(BaseModel):
    city: str
    street: str | None = None


class Parcel(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str
    reference: str
    count: int
    total: Decimal
    customer_id: UUID = UUID(int=0)
    priority: Priority
    window: timedelta
    placed_at: datetime
    ship_to: Destination | None
    tags: list[str]


class Invoice(BaseModel):
    id: int = 0
    customer: str
    version: int = 0


class Meter(BaseModel):
    id: Int64 = 0


class Note(BaseModel):
    id: str


class Tally(BaseModel):
    id: UUID = Field(default_factory=uuid4)


def a_parcel(parcel_id: UUID) -> Parcel:
    return Parcel(
        id=parcel_id,
        name="நன்றி",
        reference=str(parcel_id),
        count=3,
        total=Decimal("12345678901234567.89"),
        priority=Priority.SAME_DAY,
        window=timedelta(days=1, hours=2),
        placed_at=datetime(2026, 12, 27, 2, 50, 29, tzinfo=UTC),
        ship_to=Destination(city="Chennai"),
        tags=["a", "b"],
    )


class DotnetDocuments:
    def __init__(self, bridge: DotnetMarten, conninfo: str, options: StoreOptions, tenant: str | None) -> None:
        self._bridge = bridge
        self._conninfo = conninfo
        self._options = options
        self._tenant = tenant

    def __call__(self, command: str, document_id: UUID | None = None, number: int = 0) -> dict[str, Any]:
        return self._bridge(
            command,
            self._conninfo,
            self._options,
            tenant=self._tenant,
            stream=document_id,
            schema=self._options.schema,
            number=number,
        )


@pytest.fixture
async def shared(marten_databases: MartenDatabases, options: StoreOptions) -> AsyncIterator[DocumentStore]:
    options = replace(options, schema=f"shared_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(
            Parcel,
            soft_deleted=True,
            concurrency=Concurrency.OPTIMISTIC,
            metadata=True,
            gin_index=True,
            indexes=[
                Index("name"),
                Index("placed_at"),
                Index("ship_to.street"),
                Index("count", "customer_id"),
                Index("reference", unique=True),
            ],
            duplicated=["ship_to.city", "priority", "total", "customer_id"],
            dotnet_type="Parcel",
        )
        store.documents.register(Invoice, concurrency=Concurrency.REVISIONS)
        store.documents.register(Tally, concurrency=Concurrency.REVISIONS)
        yield store


@pytest.fixture
def dotnet(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, shared: DocumentStore, tenant: str | None
) -> DotnetDocuments:
    return DotnetDocuments(dotnet_marten, marten_databases.empty(), shared.options, tenant)


async def create_everything(store: DocumentStore, tenant: str | None) -> None:
    async with store.query_session(tenant=tenant) as session:
        for model in (Parcel, Invoice, Meter, Note, Tally):
            assert not await session.query(model).exists()
        is_guid = store.options.stream_identity.value == "uuid"
        assert await session.events.fetch_stream(uuid4() if is_guid else "none") == []


async def test_dotnet_accepts_the_schema(shared: DocumentStore, dotnet: DotnetDocuments, tenant: str | None) -> None:
    await create_everything(shared, tenant)
    dotnet("assert_schema")


async def test_dotnet_reads_what_python_stores(
    shared: DocumentStore, dotnet: DotnetDocuments, tenant: str | None
) -> None:
    parcel = a_parcel(uuid4())
    await create_everything(shared, tenant)
    async with shared.lightweight_session(tenant=tenant) as session:
        session.store(parcel)
        await session.save_changes()

        answer = dotnet("read_parcel", parcel.id)
        assert answer["parcel"] == {
            "Id": str(parcel.id),
            "Name": "நன்றி",
            "Reference": str(parcel.id),
            "Count": 3,
            "Total": Decimal("12345678901234567.89"),
            "CustomerId": str(UUID(int=0)),
            "Priority": 2,
            "Window": "1.02:00:00",
            "PlacedAt": "2026-12-27T02:50:29+00:00",
            "ShipTo": {"City": "Chennai", "Street": None, "Floor": 0},
            "Tags": ["a", "b"],
            "Secret": None,
        }
        assert (answer["found"], answer["deleted"]) == (1, 0)

        session.delete(parcel)
        await session.save_changes()
        answer = dotnet("read_parcel", parcel.id)
        assert (answer["found"], answer["deleted"]) == (0, 1)


async def test_python_reads_and_changes_what_dotnet_stores(
    shared: DocumentStore, dotnet: DotnetDocuments, tenant: str | None
) -> None:
    parcel_id = uuid4()
    p = fields(Parcel)
    await create_everything(shared, tenant)
    dotnet("store_parcel", parcel_id)
    async with shared.lightweight_session(tenant=tenant) as session:
        parcel = await session.load(Parcel, parcel_id)
        assert parcel == a_parcel(parcel_id)
        found = session.query(Parcel).where(
            p.ship_to.city == "Chennai", p.priority == Priority.SAME_DAY, p.total > 1, p.tags.contains("b")
        )
        assert await found.to_list() == [parcel]
        metadata = await session.metadata_for(parcel)
        assert metadata is not None
        assert (metadata.correlation_id, metadata.dotnet_type) == ("from .NET", "Parcel")

        # What Python does not know about stays, even in a nested object.
        parcel.count = 10
        session.store(parcel)
        await session.save_changes()
        answer = dotnet("read_parcel", parcel_id)["parcel"]
        assert (answer["Count"], answer["Secret"], answer["ShipTo"]["Floor"]) == (10, "keep me", 4)

        # Each side notices that the other was first.
        dotnet("change_parcel", parcel_id)
        parcel.count = 0
        session.store(parcel)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    assert dotnet("read_parcel", parcel_id)["parcel"]["Count"] == 11


async def test_numeric_ids_and_revisions_are_shared(
    shared: DocumentStore, dotnet: DotnetDocuments, tenant: str | None
) -> None:
    await create_everything(shared, tenant)
    ours = Invoice(customer="Python")
    async with shared.lightweight_session(tenant=tenant) as session:
        session.store(ours)
        await session.save_changes()
        assert (ours.id, ours.version) == (1, 1)
        theirs = dotnet("store_invoice")
        assert theirs["Id"] > 1_000  # From another block.
        assert await session.load(Invoice, theirs["Id"]) == Invoice(id=theirs["Id"], customer=".NET", version=1)

        assert dotnet("revise_invoice", number=1)["Version"] == 2
        loaded = await session.load(Invoice, 1)
        assert loaded == Invoice(id=1, customer="Python", version=2)
        ours.version = 2
        session.store(ours)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
