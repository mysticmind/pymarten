"""The optional indexes of events are the same on both sides."""

from functools import partial
from uuid import uuid4

import pytest
from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, StoreOptions, TenancyStyle
from tests.compat.bridge import DotnetMarten
from tests.database import MartenDatabases


class OrderPlaced(BaseModel):
    total: int


@pytest.mark.parametrize("dotnet_first", [False, True])
@pytest.mark.parametrize("partitions", [None, "archived", "tenants"])
async def test_indexes(
    dotnet_marten: DotnetMarten, marten_databases: MartenDatabases, partitions: str | None, dotnet_first: bool
) -> None:
    conninfo = marten_databases.empty()
    by_tenant = partitions == "tenants"
    options = StoreOptions(
        schema=f"event_options_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED if by_tenant else TenancyStyle.SINGLE,
        unique_event_ids=True,
        index_event_types=True,
        partition_archived_streams=partitions == "archived",
        partition_events_by_tenant=by_tenant,
    )
    compare = partial(
        dotnet_marten,
        "event_options",
        conninfo,
        options,
        schema=options.schema,
        setup=[partitions or ""],
        tenant="acme" if by_tenant else None,
    )
    if dotnet_first:
        assert compare(start="create") == {"changes": []}
    async with DocumentStore(conninfo, options) as store:
        store.events.register(OrderPlaced)
        if dotnet_first:
            assert "idx_mt_events_event" not in (await store.storage.create_migration()).update_sql
        await store.storage.apply_all_configured_changes_to_database()
        assert compare() == {"changes": []}
