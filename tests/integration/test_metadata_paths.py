"""Metadata reaches the fields of documents, whichever way they are written and read."""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    DocumentStore,
    Metadata,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases

SPECS = "DocumentDbTests.document_metadata_specs"
FLEXIBLE = "DocumentDbTests.FlexibleDocumentMetadataContext"
FETCHING = "DocumentDbTests.fetching_entity_metadata"
MARKERS = "DocumentDbTests.metadata_marker_interfaces"
LONG_AGO = datetime(2001, 1, 1, tzinfo=UTC)


class Tracked(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    other_id: UUID | None = None
    version: UUID | None = None
    changed: Annotated[datetime, Metadata.LAST_MODIFIED] = LONG_AGO
    created: Annotated[datetime, Metadata.CREATED_AT] = LONG_AGO
    correlation: Annotated[str | None, Metadata.CORRELATION_ID] = None
    causation: Annotated[str | None, Metadata.CAUSATION_ID] = None
    by: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None
    headers: Annotated[dict[str, Any] | None, Metadata.HEADERS] = None
    tenant: Annotated[str | None, Metadata.TENANT_ID] = None
    gone: Annotated[bool, Metadata.DELETED] = False
    gone_at: Annotated[datetime | None, Metadata.DELETED_AT] = None


class Plain(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Shop(BaseModel):
    id: UUID = Field(default_factory=uuid4)


class CoffeeShop(Shop):
    pass


t = fields(Tracked)


@pytest.fixture
def store(marten_databases: MartenDatabases) -> DocumentStore:
    options = StoreOptions(schema=f"meta_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(
        Tracked, tenancy=TenancyStyle.CONJOINED, soft_deleted=True, concurrency=Concurrency.OPTIMISTIC
    )
    return store


def is_recent(moment: datetime | None) -> bool:
    return moment is not None and abs(datetime.now(UTC) - moment) < timedelta(minutes=1)


@pytest.mark.baseline(
    f"{SPECS}.doc_metadata_is_mapped_for_query_includes",
    f"{SPECS}.doc_metadata_is_updated_for_user_supplied_query",
    f"{SPECS}.doc_metadata_is_mapped_for_conjoined_tenant",
    f"{SPECS}.doc_has_projected_data_after_storage",
    f"{SPECS}.doc_metadata_is_read_only_on_store",
    f"{SPECS}.set_the_metadata_projections_through_the_fluent_interface",
    f"{SPECS}.set_the_metadata_projections_via_attributes",
    f"{MARKERS}.implementing_ITenanted_makes_a_document_conjoined_tenanted",
    f"{MARKERS}.implementing_IVersioned_makes_a_document_versioned",
    f"{MARKERS}.using_IVersioned_end_to_end",
    f"{MARKERS}.implementing_ISoftDeleted_makes_a_document_soft_deleted",
    f"{MARKERS}.implementing_ITracked_makes_a_document_have_metadata",
    f"{MARKERS}.using_ITracked_end_to_end",
    "DocumentDbTests.when_mapping_to_the_version_and_others.last_modified_is_updated_on_the_document_when_it_is_saved",
    "DocumentDbTests.when_mapping_to_the_version_and_others.version_is_available_on_query_only",
    "DocumentDbTests.when_mapping_to_the_version_and_others.version_is_updated_on_the_document_when_it_is_saved",
    "DocumentDbTests.when_mapping_to_the_correlation_tracking.save_and_load_metadata_causation",
    "DocumentDbTests.when_mapping_to_the_correlation_tracking.save_and_load_metadata_correlation",
    "DocumentDbTests.when_mapping_to_the_correlation_tracking.save_and_load_metadata_last_modified_by",
    "DocumentDbTests.when_mapping_to_the_created_at_metadata.created_at_is_populated_on_query_only",
    "DocumentDbTests.when_using_the_user_defined_header_metadata.save_and_load_and_see_header_values",
)
async def test_every_way_to_read(store: DocumentStore) -> None:
    first = Tracked(name="first", tenant="nobody", by="nobody", headers={"no": 1})
    second = Tracked(name="second", other_id=first.id, gone=True)
    async with store:
        async with store.lightweight_session(tenant="acme") as session:
            assert await session.metadata_for(first) is None
            session.metadata.correlation_id = "correlation"
            session.metadata.causation_id = "cause"
            session.metadata.last_modified_by = "alice"
            session.metadata.headers = {"hour": 5}
            session.store(first, second)
            await session.save_changes()
            assert (first.correlation, first.causation, first.by) == ("correlation", "cause", "alice")
            assert first.version is not None

        def is_filled_in(found: Tracked) -> bool:
            assert (found.correlation, found.causation, found.by) == ("correlation", "cause", "alice")
            assert (found.headers, found.tenant, found.gone, found.gone_at) == ({"hour": 5}, "acme", False, None)
            assert found.version in (first.version, second.version)
            return is_recent(found.changed) and is_recent(found.created)

        for open_session in (
            store.query_session,
            store.lightweight_session,
            store.identity_session,
            store.dirty_tracked_session,
        ):
            async with open_session(tenant="acme") as reader:
                loaded = await reader.load(Tracked, first.id)
                assert loaded is not None
                assert is_filled_in(loaded)
            async with open_session(tenant="acme") as reader:
                queried = await reader.query(Tracked).where(t.tenant == "acme", t.by == "alice").to_list()
                assert len(queried) == 2
                assert all(map(is_filled_in, queried))
            async with open_session(tenant="acme") as reader:
                others: list[Tracked] = []
                query = reader.query(Tracked).where(t.id == second.id).include(Tracked, others, on=t.other_id)
                document, [included] = await query.one(), others
                assert (document.name, included.name) == ("second", "first")
                assert is_filled_in(document)
                assert is_filled_in(included)
            async with open_session(tenant="acme") as reader:
                [by_sql] = await reader.query_sql(Tracked, t"where data ->> 'Name' = {'first'}")
                assert is_filled_in(by_sql)

        before = first.changed
        async with store.lightweight_session(tenant="acme") as session:
            [by_sql] = await session.query_sql(Tracked, t"where data ->> 'Name' = {'first'}")
            by_sql.name = "changed"
            session.store(by_sql)
            await session.save_changes()
            changed = await session.load(Tracked, first.id)
            assert changed is not None
            assert changed.changed > before
            assert changed.version != first.version
            assert changed.by is None


@pytest.mark.baseline(
    f"{SPECS}.doc_metadata_is_mapped_for_bulk_inserted_conjoined_tenant",
    f"{SPECS}.versions_are_assigned_during_bulk_inserts_as_field",
    f"{SPECS}.versions_are_assigned_during_bulk_inserts_as_prop",
    f"{FLEXIBLE}.can_bulk_insert",
    f"{FLEXIBLE}.can_bulk_insert_async",
)
async def test_bulk_inserts(store: DocumentStore) -> None:
    documents = [Tracked(name=str(number)) for number in range(6)]
    async with store:
        assert await store.bulk_insert(documents, tenant="acme") == 6
        assert len({document.version for document in documents} - {None}) == 6
        async with store.query_session(tenant="acme") as session:
            found = await session.query(Tracked).where(t.tenant == "acme").to_list()
            assert {each.id: each.version for each in found} == {each.id: each.version for each in documents}
            assert all(is_recent(each.changed) and is_recent(each.created) for each in found)
            assert {(each.tenant, each.by, each.gone) for each in found} == {("acme", None, False)}


@pytest.mark.baseline(
    f"{FLEXIBLE}.can_save_and_load",
    f"{FLEXIBLE}.can_insert_and_load",
    f"{FLEXIBLE}.can_save_update_and_load_lightweight",
    f"{FLEXIBLE}.can_save_update_and_load_queryonly",
    f"{FLEXIBLE}.can_save_update_and_load_with_identity_map",
    f"{FLEXIBLE}.can_save_update_and_load_with_dirty_session",
)
@pytest.mark.parametrize(
    "settings",
    [
        {"metadata": [Metadata.HEADERS]},
        {"metadata": [Metadata.CORRELATION_ID, Metadata.CAUSATION_ID, Metadata.LAST_MODIFIED_BY]},
        {"metadata": [Metadata.CREATED_AT]},
        {"metadata": True},
        {"informational": False},
        {"informational": False, "soft_deleted": True},
        {"concurrency": Concurrency.OPTIMISTIC},
    ],
    ids=str,
)
@pytest.mark.parametrize("inserts", [True, False])
async def test_every_choice_of_columns(store: DocumentStore, settings: dict[str, Any], *, inserts: bool) -> None:
    store.documents.register(Plain, **settings)
    document = Plain(name="new")
    async with store:
        await store.bulk_insert([Plain() for _ in range(6)])
        async with store.lightweight_session() as session:
            session.metadata.correlation_id = "The Correlation"
            session.metadata.last_modified_by = "Last Person"
            if inserts:
                session.insert(document)
            else:
                session.store(document)
            await session.save_changes()
            for name in ("different", "again"):
                document.name = name
                session.update(document)
                await session.save_changes()
        for open_session in (
            store.query_session,
            store.lightweight_session,
            store.identity_session,
            store.dirty_tracked_session,
        ):
            async with open_session() as session:
                assert await session.load(Plain, document.id) == Plain(id=document.id, name="again")
                assert await session.query(Plain).count() == 7
        async with store.dirty_tracked_session() as session:
            loaded = await session.load(Plain, document.id)
            assert loaded is not None
            loaded.name = "tracked"
            await session.save_changes()
        async with store.query_session() as session:
            assert await session.load(Plain, document.id) == Plain(id=document.id, name="tracked")


@pytest.mark.baseline(
    f"{FETCHING}.total_miss_returns_null",
    f"{FETCHING}.hit_returns_values",
    f"{FETCHING}.hit_returns_values_async",
    f"{FETCHING}.created_timestamp_metadata_returns_default",
    f"{FETCHING}.created_timestamp_metadata_returns_default_async",
    f"{FETCHING}.created_timestamp_metadata_returns_timestamp",
    f"{FETCHING}.created_timestamp_metadata_returns_timestamp_async",
)
async def test_asking_for_metadata(store: DocumentStore) -> None:
    store.documents.register(Shop, subclasses=[CoffeeShop], soft_deleted=True)
    store.documents.register(Plain, metadata=[Metadata.CREATED_AT], dotnet_type="Shops.Plain")
    shop, plain = CoffeeShop(), Plain()
    async with store, store.lightweight_session() as session:
        assert await session.metadata_for(shop) is None
        session.store(shop, plain)
        await session.save_changes()
        found = await session.metadata_for(shop)
        assert found is not None
        assert isinstance(found.version, UUID)
        assert (found.created_at, found.deleted, found.deleted_at) == (None, False, None)
        assert found.stored_type == "coffee_shop"
        assert is_recent(found.last_modified)
        session.delete(shop)
        await session.save_changes()
        found = await session.metadata_for(shop)
        assert found is not None
        assert found.deleted
        assert is_recent(found.deleted_at)
        with_time = await session.metadata_for(plain)
        assert with_time is not None
        assert is_recent(with_time.created_at)
        assert with_time.dotnet_type == "Shops.Plain"
