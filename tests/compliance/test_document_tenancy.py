"""Documents of several tenants. Ports ``DocumentConjoinedTenancyCompliance``, and events in ``for_tenant``."""

from collections.abc import AsyncIterator
from typing import override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    ChangeSet,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    ForeignKey,
    SessionListener,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
)
from tests.compliance.widgets import Gadget, Widget, persist
from tests.database import MartenDatabases
from tests.loose import fields

A, B, C = "acme", "globex", "initech"


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DocumentConjoinedTenancyCompliance.{name}" for name in names))


class Shipment(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    supplier: str
    status: str = "new"


class Entry(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    customer: str
    amount: int
    version: int = 0


class Opened(BaseModel):
    by: str


class Account(BaseModel):
    id: UUID
    opened_by: str = ""

    @applies
    def on_opened(self, event: Opened) -> None:
        self.opened_by = event.by


w = fields(Widget)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"tenants_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Shipment, concurrency=Concurrency.OPTIMISTIC)
        store.documents.register(Gadget, duplicated=["weight"])
        store.documents.register(Entry, concurrency=Concurrency.REVISIONS)
        store.projections.snapshot(Account, SnapshotLifecycle.INLINE)
        yield store


async def arrange(store: DocumentStore) -> UUID:
    """Gives two tenants a widget with the same id, and the first one another."""
    shared = uuid4()
    await persist(
        store, Widget(id=shared, name="Shared", color=A, weight=1), Widget(name="OnlyA", color=A, weight=2), tenant=A
    )
    await persist(store, Widget(id=shared, name="Shared", color=B, weight=10), tenant=B)
    return shared


async def load[T: BaseModel](store: DocumentStore, tenant: str, model: type[T], document_id: UUID | str) -> T | None:
    async with store.query_session(tenant=tenant) as session:
        return await session.load(model, document_id)


async def name_of(store: DocumentStore, tenant: str, widget_id: UUID) -> str | None:
    widget = await load(store, tenant, Widget, widget_id)
    return widget.name if widget else None


@ports(
    "every_read_shape_with_no_where_is_scoped_to_the_session_tenant",
    "a_tenant_holding_nothing_reads_nothing_through_every_shape",
)
@pytest.mark.parametrize(("tenant", "weights"), [(A, [1, 2]), (B, [10]), (C, [])])
async def test_every_way_to_read(store: DocumentStore, tenant: str, weights: list[int]) -> None:
    await arrange(store)
    async with store.query_session(tenant=tenant) as session:
        widgets = session.query(Widget)
        assert [widget.color for widget in await widgets.to_list()] == [tenant] * len(weights)
        assert await widgets.count() == len(weights)
        assert await widgets.exists() == bool(weights)
        assert len(await widgets.where(w.weight > 0).to_list()) == len(weights)
        assert await widgets.select(w.color).distinct().to_list() == ([tenant] if weights else [])
        assert await widgets.order_by(w.weight).limit(10).select(w.weight).to_list() == weights
        assert await widgets.order_by(w.weight.desc()).offset(1).select(w.weight).to_list() == weights[:-1][::-1]
        first = await widgets.order_by(w.weight).first()
        assert (first and first.weight) == (weights[0] if weights else None)


@ports("load_of_a_shared_id_returns_the_session_tenants_document", "load_of_another_tenants_id_returns_null")
async def test_load(store: DocumentStore) -> None:
    shared = await arrange(store)
    for tenant in (A, B):
        await persist(store, Gadget(id="shared", kind=tenant), tenant=tenant)
    for tenant in (A, B):
        widget, gadget = await load(store, tenant, Widget, shared), await load(store, tenant, Gadget, "shared")
        assert widget is not None
        assert gadget is not None
        assert (widget.color, gadget.kind) == (tenant, tenant)
    assert await load(store, C, Widget, shared) is None


@ports(
    "the_same_document_id_lives_independently_in_two_tenants",
    "updating_in_one_tenant_leaves_the_other_tenants_document_alone",
)
async def test_the_same_id(store: DocumentStore) -> None:
    shared = await arrange(store)
    await persist(store, Widget(id=shared, name="Revised", color=A, weight=99), tenant=A)
    assert await load(store, A, Widget, shared) == Widget(id=shared, name="Revised", color=A, weight=99)
    assert await load(store, B, Widget, shared) == Widget(id=shared, name="Shared", color=B, weight=10)
    async with store.query_session(tenant=A) as session:
        assert await session.query(Widget).count() == 2
        assert await session.for_tenant(B).query(Widget).count() == 1


@ports("writes_through_a_tenant_scope_land_in_that_tenant_and_commit_with_the_session")
async def test_for_tenant(store: DocumentStore) -> None:
    shared, only_b = uuid4(), uuid4()
    async with store.lightweight_session(tenant=A) as session:
        session.store(Widget(id=shared, name="A"))
        other = session.for_tenant(B)
        other.store(Widget(id=shared, name="B"))
        other.insert(Widget(id=only_b, name="OnlyB"))
        assert session.for_tenant(B) is other
        assert session.for_tenant(A) is session
        assert other.for_tenant(A) is session
        await session.save_changes()
        assert await other.load(Widget, only_b) is not None
        assert await session.load(Widget, only_b) is None
    assert (await name_of(store, A, shared), await name_of(store, A, only_b)) == ("A", None)
    assert (await name_of(store, B, shared), await name_of(store, B, only_b)) == ("B", "OnlyB")


@ports("update_and_store_objects_through_a_tenant_scope_target_that_tenant")
async def test_update_for_tenant(store: DocumentStore) -> None:
    shared = await arrange(store)
    async with store.lightweight_session(tenant=A) as session:
        other = session.for_tenant(B)
        other.update(Widget(id=shared, name="Revised"))
        other.store(Gadget(id="gadget"), Widget())
        await session.save_changes()
    assert await name_of(store, A, shared) == "Shared"
    assert await name_of(store, B, shared) == "Revised"
    assert await load(store, A, Gadget, "gadget") is None
    assert await load(store, B, Gadget, "gadget") is not None


@ports("a_tenant_scope_writes_nothing_unless_the_session_saves")
async def test_only_the_session_saves(store: DocumentStore) -> None:
    widget = Widget(name="Abandoned")
    async with store.lightweight_session(tenant=A) as session:
        other = session.for_tenant(B)
        other.store(widget)
        with pytest.raises(ConfigurationError, match="save the session that `for_tenant` was called on"):
            await other.save_changes()
    assert await name_of(store, B, widget.id) is None
    async with store.lightweight_session(tenant=A) as session:
        session.for_tenant(B).store(widget)
        session.for_tenant(B).events.start_stream(widget.id, Opened(by="nobody"))
        session.eject_all_pending_changes()
        await session.save_changes()
        assert await session.for_tenant(B).events.fetch_stream(widget.id) == []
    assert await name_of(store, B, widget.id) is None


@ports("deletes_are_scoped_to_the_session_tenant_for_a_shared_id")
async def test_deletes(store: DocumentStore) -> None:
    shared = await arrange(store)
    async with store.lightweight_session(tenant=A) as session:
        session.delete(Widget, shared)
        await session.save_changes()
    assert await name_of(store, A, shared) is None
    assert await name_of(store, B, shared) == "Shared"

    for tenant in (A, B):
        await persist(store, Gadget(id="shared", kind=tenant), tenant=tenant)
    async with store.lightweight_session(tenant=B) as session:
        gadget = await session.load(Gadget, "shared")
        assert gadget is not None
        session.delete(gadget)
        await session.save_changes()
        assert await session.load(Gadget, "shared") is None
    assert await load(store, A, Gadget, "shared") is not None

    async with store.lightweight_session(tenant=B) as session:
        session.delete_where(Widget, w.weight > 0)
        await session.save_changes()
        assert await session.query(Widget).count() == 0
        assert await session.for_tenant(A).query(Widget).count() == 1


async def test_one_document_of_another_tenant(store: DocumentStore) -> None:
    g = fields(Gadget)
    for tenant in (A, B):
        await persist(store, Gadget(id="patched"), Gadget(id="deleted"), tenant=tenant)
    async with store.lightweight_session(tenant=A) as session:
        other = session.for_tenant(B)
        other.delete(Gadget, "deleted")
        other.patch(Gadget, "patched").set(g.weight, 5)
        await session.save_changes()
        assert await session.query(Gadget).order_by(g.id).select(g.id, g.weight).to_list() == [
            ("deleted", 0),
            ("patched", 0),
        ]
        assert await other.query(Gadget).select(g.id, g.weight).to_list() == [("patched", 5)]


async def test_all_changes_for_a_tenant(store: DocumentStore) -> None:
    shared = await arrange(store)
    async with store.lightweight_session(tenant=C) as session:
        session.for_tenant(A).patch(Widget, shared).set(w.name, "patched")
        session.for_tenant(B).patch_where(Widget, w.weight > 0).increment(w.weight, 5)
        session.for_tenant(A).delete_where(Widget, w.name == "OnlyA")
        await session.save_changes()
    async with store.query_session(tenant=C) as session:
        everything = session.query(Widget).for_all_tenants().order_by(w.weight).select(w.name, w.color, w.weight)
        assert await everything.to_list() == [("patched", A, 1), ("Shared", B, 15)]


@ports("optimistic_concurrency_is_scoped_to_the_tenant_for_a_shared_id")
async def test_versions(store: DocumentStore) -> None:
    shared = uuid4()
    for tenant in (A, B):
        await persist(store, Shipment(id=shared, supplier=tenant), tenant=tenant)
    stale = await load(store, A, Shipment, shared)
    assert stale is not None
    async with store.lightweight_session(tenant=A) as session:
        for tenant, status in ((A, "advanced"), (B, "shipped")):
            shipment = await session.for_tenant(tenant).load(Shipment, shared)
            assert shipment is not None
            shipment.status = status
            session.for_tenant(tenant).store(shipment)
        await session.save_changes()
    with pytest.raises(ConcurrencyError):
        await persist(store, stale, tenant=A)
    for tenant, status in ((A, "advanced"), (B, "shipped")):
        shipment = await load(store, tenant, Shipment, shared)
        assert shipment is not None
        assert shipment.status == status


@ports("numeric_revisions_are_counted_per_tenant_for_a_shared_id")
async def test_revisions(store: DocumentStore) -> None:
    shared = uuid4()
    await persist(store, Entry(id=shared, customer=A, amount=1), tenant=A)
    for _ in range(2):
        mine = await load(store, A, Entry, shared)
        assert mine is not None
        mine.version += 1
        await persist(store, mine, tenant=A)
    await persist(store, Entry(id=shared, customer=B, amount=100), tenant=B)
    assert await load(store, A, Entry, shared) == Entry(id=shared, customer=A, amount=1, version=3)
    assert await load(store, B, Entry, shared) == Entry(id=shared, customer=B, amount=100, version=1)


@ports("any_tenant_reads_across_the_boundary_and_tenant_is_one_of_narrows_it")
async def test_across_tenants(store: DocumentStore) -> None:
    shared = await arrange(store)
    await persist(store, Widget(color=C), tenant=C)
    async with store.query_session(tenant=A) as session:
        everything = await session.query(Widget).for_all_tenants().to_list()
        assert sorted(widget.color for widget in everything) == [A, A, B, C]
        assert sum(widget.id == shared for widget in everything) == 2
        some = await session.query(Widget).for_tenants(B, C).to_list()
        assert sorted(widget.color for widget in some) == [B, C]


@ports("the_tenant_filter_wraps_an_or_predicate", "the_tenant_filter_wraps_an_or_predicate_in_a_count")
async def test_or(store: DocumentStore) -> None:
    for tenant in (A, B):
        await persist(
            store,
            *(Widget(color=color, weight=weight) for weight, color in enumerate(("red", "orange", "blue", "red"), 1)),
            tenant=tenant,
        )
    async with store.query_session(tenant=A) as session:
        found = await session.query(Widget).where((w.color == "red") | (w.color == "orange")).to_list()
        assert sorted(widget.weight for widget in found) == [1, 2, 4]
        assert await session.query(Widget).where((w.color == "red") | (w.weight == 3)).count() == 3


async def test_events_for_tenant(store: DocumentStore) -> None:
    class Recorder(SessionListener):
        seen: ChangeSet | None = None

        @override
        async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            assert self.seen is None
            self.seen = changes

    account, recorder = uuid4(), Recorder()
    async with store.lightweight_session(tenant=A, listeners=[recorder]) as session:
        session.events.start_stream(account, Opened(by="alice"))
        session.for_tenant(B).events.start_stream(account, Opened(by="bob"))
        await session.save_changes()
        # The snapshots are those of the tenants, and the listener hears of everything at once.
        for tenant, name in ((A, "alice"), (B, "bob")):
            assert await session.for_tenant(tenant).load(Account, account) == Account(id=account, opened_by=name)
            [event] = await session.for_tenant(tenant).events.fetch_stream(account)
            assert (event.tenant_id, event.data) == (tenant, Opened(by=name))
        assert recorder.seen is not None
        assert [event.tenant_id for event in recorder.seen.events] == [A, B]
        # Only what is new is saved the next time.
        recorder.seen = None
        stream = await session.for_tenant(B).events.fetch_for_writing(Account, account)
        stream.append(Opened(by="carol"))
        await session.save_changes()
        assert await session.for_tenant(B).load(Account, account) == Account(id=account, opened_by="carol")
        assert len(await session.events.fetch_stream(account)) == 1


async def test_a_failure_undoes_all_tenants(store: DocumentStore) -> None:
    account = uuid4()
    async with store.lightweight_session(tenant=B) as session:
        session.events.start_stream(account, Opened(by="bob"))
        await session.save_changes()
    async with store.lightweight_session(tenant=A) as session:
        session.store(Widget(id=account))
        session.events.start_stream(account, Opened(by="alice"))
        session.for_tenant(B).events.start_stream(account, Opened(by="carol"))
        with pytest.raises(Exception, match=str(account)):
            await session.save_changes()
    assert await name_of(store, A, account) is None
    assert await load(store, A, Account, account) is None


async def test_deleting_for_one_tenant_and_storing_for_another(store: DocumentStore) -> None:
    class Recorder(SessionListener):
        stored = 0

        @override
        async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            self.stored += len(changes.updated)

    shared, recorder = await arrange(store), Recorder()
    async with store.lightweight_session(tenant=A, listeners=[recorder]) as session:
        session.for_tenant(B).store(Widget(id=shared, name="B"))
        session.delete(Widget, shared)
        await session.save_changes()
    assert (await name_of(store, A, shared), await name_of(store, B, shared)) == (None, "B")
    assert recorder.stored == 1


async def test_which_tenants_there_are(documents: DocumentStore) -> None:
    async with documents.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="has no tenants"):
            session.for_tenant(A)
    documents.documents.register(Widget, tenancy=TenancyStyle.CONJOINED)
    # The session itself has no tenant, but the part of it that the widget is for has.
    async with documents.lightweight_session() as session:
        session.store(Gadget(id="shared"))
        session.for_tenant(A).store(widget := Widget(name="A"))
        await session.save_changes()
        assert await session.for_tenant(A).load(Widget, widget.id) == widget
        with pytest.raises(ConfigurationError, match="Widget is multi-tenant, so the session needs a tenant"):
            await session.load(Widget, widget.id)


class Brand(BaseModel):
    id: str


class Product(BaseModel):
    id: str
    brand: str


async def test_foreign_keys_across_tenants(documents: DocumentStore) -> None:
    documents.documents.register(Product, tenancy=TenancyStyle.CONJOINED, foreign_keys=[ForeignKey("brand", Brand)])
    async with documents.lightweight_session(tenant=A) as session:
        session.for_tenant(B).store(Product(id="p", brand="b"))
        session.store(Brand(id="b"))
        await session.save_changes()
        assert await session.for_tenant(B).load(Product, "p") == Product(id="p", brand="b")
