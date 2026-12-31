"""One session for the documents of several tenants. Ports a part of ``DocumentConjoinedTenancyCompliance``."""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import AutoCreate, Concurrency, ConfigurationError, DocumentStore, StoreOptions, TenancyStyle
from tests.database import MartenDatabases

A, B, C = "acme", "globex", "initech"


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DocumentConjoinedTenancyCompliance.{name}" for name in names))


class Item(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    owner: str
    name: str = ""


class Versioned(Item):
    pass


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"views_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Versioned, concurrency=Concurrency.OPTIMISTIC)
        yield store


@pytest.fixture(params=["identity_session", "dirty_tracked_session"])
def open_session(store: DocumentStore, request: pytest.FixtureRequest) -> Any:  # noqa: ANN401
    """Opens a session that remembers its documents."""
    return getattr(store, request.param)


async def put(store: DocumentStore, tenant: str, *documents: Item) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.store(*documents)
        await session.save_changes()


async def shared(store: DocumentStore) -> UUID:
    """The id of a document that two tenants have, each their own."""
    item = uuid4()
    await put(store, A, Item(id=item, owner=A), Item(owner=A))
    await put(store, B, Item(id=item, owner=B))
    return item


@ports("reads_through_a_tenant_scope_answer_that_tenants_documents")
async def test_reading(store: DocumentStore) -> None:
    item = await shared(store)
    async with store.lightweight_session(tenant=C) as session:
        assert await session.load(Item, item) is None
        for tenant, count in {A: 2, B: 1}.items():
            view = session.for_tenant(tenant)
            assert await view.load(Item, item) == Item(id=item, owner=tenant)
            assert [each.owner for each in await view.query(Item).to_list()] == [tenant] * count
            assert await view.query(Item).count() == count


@ports("version_tracking_is_per_tenant_across_the_views_of_one_session")
async def test_versions(store: DocumentStore) -> None:
    item = uuid4()
    for tenant in A, B:
        await put(store, tenant, Versioned(id=item, owner=tenant))
    async with store.lightweight_session(tenant=A) as session:
        ours = await session.for_tenant(A).load(Versioned, item)
        assert ours is not None
        assert await session.for_tenant(B).load(Versioned, item) is not None
        ours.name = "changed"
        session.for_tenant(A).update(ours)
        await session.save_changes()
    for tenant, name in {A: "changed", B: ""}.items():
        async with store.query_session(tenant=tenant) as query:
            assert await query.load(Versioned, item) == Versioned(id=item, owner=tenant, name=name)


@ports("each_tenant_view_keeps_its_own_identity_map")
async def test_each_view_has_its_own_documents(store: DocumentStore, open_session: Any) -> None:  # noqa: ANN401
    item = await shared(store)
    async with open_session(tenant=C) as session:
        a, b = [await session.for_tenant(tenant).load(Item, item) for tenant in (A, B)]
        assert (a.owner, b.owner) == (A, B)
        assert await session.for_tenant(A).load(Item, item) is a
        assert await session.for_tenant(B).load(Item, item) is b
        b.name = "stored"
        session.for_tenant(B).store(b)
        assert await session.for_tenant(A).load(Item, item) is a
        assert await session.for_tenant(B).load(Item, item) is b
        session.for_tenant(A).delete(a)
        assert await session.for_tenant(B).load(Item, item) is b


@ports("storing_a_different_instance_through_a_tenant_view_leaves_other_views_alone")
async def test_another_object_with_the_same_id(store: DocumentStore, open_session: Any) -> None:  # noqa: ANN401
    item = await shared(store)
    async with open_session(tenant=C) as session:
        a, b = [await session.for_tenant(tenant).load(Item, item) for tenant in (A, B)]
        other = Item(id=item, owner=B, name="other")
        try:
            session.for_tenant(B).store(other)
        except ConfigurationError:
            other = b
        assert await session.for_tenant(A).load(Item, item) is a
        assert await session.for_tenant(B).load(Item, item) is other


@ports("storing_a_new_instance_through_a_tenant_view_leaves_another_views_cached_copy_alone")
async def test_a_new_document_with_the_same_id(store: DocumentStore, open_session: Any) -> None:  # noqa: ANN401
    item = uuid4()
    await put(store, A, Item(id=item, owner=A))
    async with open_session(tenant=C) as session:
        a = await session.for_tenant(A).load(Item, item)
        b = Item(id=item, owner=B)
        session.for_tenant(B).store(b)
        assert await session.for_tenant(A).load(Item, item) is a
        assert await session.for_tenant(B).load(Item, item) is b


@ports("a_pending_write_is_visible_only_through_its_own_tenant_view")
async def test_a_document_that_is_not_saved_yet(open_session: Any) -> None:  # noqa: ANN401
    async with open_session(tenant=C) as session:
        pending = Item(owner=A)
        session.for_tenant(A).store(pending)
        assert await session.for_tenant(A).load(Item, pending.id) is pending
        assert await session.for_tenant(B).load(Item, pending.id) is None
        assert await session.load(Item, pending.id) is None


@ports("a_tenant_view_of_the_sessions_own_tenant_shares_its_identity_map")
async def test_the_own_tenant(store: DocumentStore, open_session: Any) -> None:  # noqa: ANN401
    saved = Item(owner=A)
    await put(store, A, saved)
    async with open_session(tenant=A) as session:
        view = session.for_tenant(A)
        assert await session.load(Item, saved.id) is await view.load(Item, saved.id)
        for write, read in (view, session), (session, view):
            write.store(item := Item(owner=A))
            assert await read.load(Item, item.id) is item


@ports("writes_through_several_tenant_scopes_of_one_session_land_in_each_tenant")
async def test_writing(store: DocumentStore) -> None:
    counts = {A: 5, B: 7, C: 3, "own": 0}
    async with store.lightweight_session(tenant="own") as session:
        for tenant, count in counts.items():
            session.for_tenant(tenant).store(*(Item(owner=tenant) for _ in range(count)))
        await session.save_changes()
    for tenant, count in counts.items():
        async with store.query_session(tenant=tenant) as query:
            assert [item.owner for item in await query.query(Item).to_list()] == [tenant] * count
