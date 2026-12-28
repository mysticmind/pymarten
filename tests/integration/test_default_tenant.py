"""Stores that make every session name a tenant, and the tenant ids that they correct."""

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    DefaultTenantError,
    DocumentStore,
    NewStream,
    QuerySession,
    StoreOptions,
    TenancyStyle,
    TenantIdStyle,
    fields,
)
from tests.database import MartenDatabases

DISABLED = "DocumentDbTests.disabling_default_tenant_usage"
STYLE = "DocumentDbTests.tenant_id_style_is_applied_at_every_boundary"


class Note(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Started(BaseModel):
    name: str


OPENERS: dict[str, Callable[..., AbstractAsyncContextManager[QuerySession]]] = {
    "query": DocumentStore.query_session,
    "lightweight": DocumentStore.lightweight_session,
    "identity": DocumentStore.identity_session,
    "dirty": DocumentStore.dirty_tracked_session,
}


@pytest.mark.baseline(
    f"{DISABLED}.get_exception_when_creating_session_with_default_tenant_and_default_tenant_usage_disabled",
    f"{DISABLED}.get_exception_when_creating_query_session_with_default_tenant_and_default_tenant_usage_disabled",
    f"{DISABLED}.get_exception_when_creating_session_with_default_tenant_session_options_and_default_tenant_usage_disabled",
    f"{DISABLED}.get_exception_when_creating_query_session_with_default_tenant_session_options_and_default_tenant_usage_disabled",
)
@pytest.mark.parametrize("tenancy", TenancyStyle)
@pytest.mark.parametrize("opener", OPENERS)
async def test_the_default_tenant_can_be_refused(
    marten_databases: MartenDatabases, tenancy: TenancyStyle, opener: str
) -> None:
    options = StoreOptions(
        schema=f"tenants_{uuid4().hex}",
        tenancy=tenancy,
        allow_default_tenant=False,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Note, tenancy=TenancyStyle.CONJOINED)
        with pytest.raises(DefaultTenantError):
            async with OPENERS[opener](store, tenant=DEFAULT_TENANT):
                pass
        with pytest.raises(DefaultTenantError):
            await store.bulk_insert([Note()], tenant=DEFAULT_TENANT)
        with pytest.raises(DefaultTenantError):
            await store.bulk_insert_streams([NewStream(events=[Started(name="a")])], tenant=DEFAULT_TENANT)
        async with OPENERS[opener](store, tenant="acme") as session:
            assert await session.query(Note).to_list() == []
            assert await session.for_tenant(DEFAULT_TENANT).query(Note).to_list() == []


@pytest.mark.baseline(
    f"{STYLE}.bulk_insert_events_stamps_the_corrected_tenant_id",
    f"{STYLE}.tenant_is_one_of_corrects_the_values_it_filters_on",
)
async def test_tenant_ids_are_corrected(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"tenants_{uuid4().hex}",
        tenancy=TenancyStyle.CONJOINED,
        tenant_id_style=TenantIdStyle.FORCE_LOWER_CASE,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        stream = uuid4()
        await store.bulk_insert_streams([NewStream(events=[Started(name="bulk")], id=stream)], tenant="MIXEDCase")
        async with store.query_session(tenant="MIXEDCase") as session:
            [event] = await session.events.fetch_stream(stream)
            assert event.tenant_id == "mixedcase"
        for tenant in ("aaa", "bbb", "ccc"):
            await store.bulk_insert([Note(name=tenant)], tenant=tenant)
        async with store.query_session(tenant="other") as session:
            query = session.query(Note).for_tenants("AAA", "BBB").select(fields(Note).name)
            assert sorted(await query.to_list()) == ["aaa", "bbb"]
