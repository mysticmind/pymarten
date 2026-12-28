"""Settings for all document types make the same tables on both sides."""

from decimal import Decimal
from typing import override
from uuid import uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    DocumentDefaults,
    DocumentStore,
    Duplicate,
    EventRange,
    Index,
    Metadata,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    fields,
)
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases


class Leaflet(BaseModel):
    id: str
    text: str


class Contract(Leaflet):
    pass


class Binder(BaseModel):
    id: str
    title: str
    code: str
    pages: int
    price: Decimal


class Printed(BaseModel):
    pages: int


class Printer(Subscription):
    """Makes sure that there is an event store, which has a table for dead letters."""

    name = "printer"

    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> None:
        """Do nothing."""


@pytest.mark.parametrize("dotnet_first", [False, True])
async def test_policies(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, dotnet_first: bool) -> None:
    conninfo = marten_databases.empty()
    options = StoreOptions(
        schema=f"policies_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        document_defaults=DocumentDefaults(
            soft_deleted=True,
            partition_by_deletion=True,
            informational=False,
            metadata=frozenset({Metadata.CORRELATION_ID}),
        ),
    )
    if dotnet_first:
        dotnet_marten("policies", conninfo, options, schema=options.schema, start="create")
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Leaflet)
        store.documents.register(
            Binder,
            tenancy=TenancyStyle.CONJOINED,
            start_indexes_by_tenant=True,
            duplicated=[
                Duplicate("title", type="varchar(50)", not_null=True),
                Duplicate("price", type="numeric(10,2)"),
            ],
            indexes=[
                Index("pages"),
                Index("title", name="by_title"),
                Index("code", name="code_of_all", unique=True),
                Index("code", "pages", name="code_of_tenant", unique=True, per_tenant=True),
            ],
        )
        store.events.register(Printed)
        store.projections.subscribe(Printer())
        store.documents.register(Contract, concurrency=Concurrency.OPTIMISTIC)
        assert bool(await store.storage.create_migration()) is not dotnet_first
        await store.storage.apply_all_configured_changes_to_database()
        async with store.lightweight_session() as session:
            session.store(Leaflet(id="python", text="python"), Contract(id="python", text="python"))
            await session.save_changes()
        theirs = dotnet_marten("policies", conninfo, options, schema=options.schema)
        assert theirs == {"changes": [], "found": ["dotnet", "python"]}
        assert not await store.storage.create_migration()
        async with store.lightweight_session() as session:
            assert await session.query(Leaflet).order_by(fields(Leaflet).id).select(fields(Leaflet).id).to_list() == [
                "dotnet",
                "python",
            ]
            session.store(Contract(id="dotnet", text="not seen before"))
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
