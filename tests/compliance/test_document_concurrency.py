"""Ports ``GuidOptimisticConcurrencyCompliance``, ``NumericRevisionCompliance`` and ``SoftDeleteCompliance``, and tests
tenants, metadata and saving documents together with events."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, ConfigDict, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentStore,
    Index,
    Metadata,
    StoreOptions,
    TenancyStyle,
)
from tests.compliance.widgets import Widget, persist
from tests.database import MartenDatabases
from tests.loose import fields

GUIDS = "GuidOptimisticConcurrencyCompliance"
REVISIONS = "NumericRevisionCompliance"
SOFT = "SoftDeleteCompliance"


class Shipment(BaseModel):
    """Has no version field, so the version stays behind the scenes."""

    id: UUID = Field(default_factory=uuid4)
    status: str = "draft"


class Pallet(Shipment):
    etag: UUID | None = None


class Ledger(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    customer: str = "Acme"
    version: int = 0


@pytest.fixture
def versioned(documents: DocumentStore) -> DocumentStore:
    documents.documents.register(Shipment, concurrency=Concurrency.OPTIMISTIC)
    documents.documents.register(Pallet, concurrency=Concurrency.OPTIMISTIC, version_field="etag")
    documents.documents.register(Ledger, concurrency=Concurrency.REVISIONS)
    return documents


async def reload[T: Shipment | Ledger](store: DocumentStore, document: T) -> T:
    async with store.query_session() as session:
        loaded = await session.load(type(document), document.id)
    assert loaded is not None
    return loaded


@pytest.mark.compliance(
    f"{GUIDS}.a_versioned_document_can_be_created",
    f"{GUIDS}.a_document_loaded_in_one_session_can_be_stored_through_another",
    f"{GUIDS}.a_stale_instance_is_refused_and_the_winner_stands",
    f"{GUIDS}.a_successful_write_moves_the_instances_own_version_on",
    f"{GUIDS}.a_mapped_version_document_loaded_in_one_session_can_be_stored_through_another",
    f"{GUIDS}.a_stale_mapped_version_is_refused_and_the_winner_stands",
    f"{GUIDS}.a_new_instance_with_a_default_mapped_version_still_inserts",
    f"{GUIDS}.a_successful_write_moves_the_mapped_member_on",
)
@pytest.mark.parametrize("model", [Shipment, Pallet])
async def test_a_stale_document_is_refused(versioned: DocumentStore, model: type[Shipment]) -> None:
    created = model()
    await persist(versioned, created)
    first, second = await reload(versioned, created), await reload(versioned, created)
    for status in ("shipped", "delivered"):
        first.status = status
        await persist(versioned, first)
    second.status = "cancelled"
    with pytest.raises(ConcurrencyError):
        await persist(versioned, second)
    with pytest.raises(ConcurrencyError):
        await persist(versioned, model(id=created.id))
    assert (await reload(versioned, created)).status == "delivered"


@pytest.mark.compliance(f"{GUIDS}.a_mapped_version_member_is_stamped_and_read_back")
async def test_the_version_field_is_filled_in(versioned: DocumentStore) -> None:
    pallet = Pallet()
    await persist(versioned, pallet)
    assert pallet.etag is not None
    assert (await reload(versioned, pallet)).etag == pallet.etag


@pytest.mark.compliance(f"{GUIDS}.a_type_with_no_version_member_is_unguarded")
async def test_other_types_are_not_guarded(versioned: DocumentStore) -> None:
    widget = Widget(weight=1)
    await persist(versioned, widget)
    await persist(versioned, widget.model_copy(update={"weight": 2}))
    await persist(versioned, widget)


async def test_updates_and_expected_versions(versioned: DocumentStore) -> None:
    pallet = Pallet()
    await persist(versioned, pallet)
    stale = pallet.model_copy()
    async with versioned.lightweight_session() as session:
        session.update(pallet)
        session.store(pallet)  # Expects the version that the update gives it.
        await session.save_changes()
        assert pallet.etag is not None
        session.update_expected_version(Pallet(id=pallet.id, status="expected"), pallet.etag)
        await session.save_changes()
        session.update(stale)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    assert (await reload(versioned, pallet)).status == "expected"


async def test_a_failed_save_leaves_the_version_alone(versioned: DocumentStore) -> None:
    pallet, stale = Pallet(), Pallet()
    await persist(versioned, pallet, stale)
    etag, stale.etag = pallet.etag, uuid4()
    with pytest.raises(ConcurrencyError):
        await persist(versioned, pallet, stale)
    assert pallet.etag == etag
    await persist(versioned, pallet)


@pytest.mark.compliance(
    f"{REVISIONS}.a_new_document_lands_at_revision_one",
    f"{REVISIONS}.a_new_document_lands_at_an_explicit_revision",
    f"{REVISIONS}.an_explicit_insert_revision_becomes_the_stored_revision",
    f"{REVISIONS}.an_auto_revision_increments_the_stored_value",
    f"{REVISIONS}.an_explicit_revision_greater_than_the_stored_one_is_accepted",
    f"{REVISIONS}.an_explicit_revision_equal_to_the_stored_one_is_refused",
    f"{REVISIONS}.an_explicit_revision_below_the_stored_one_is_refused",
    f"{REVISIONS}.an_explicit_revision_may_jump_non_contiguously",
    f"{REVISIONS}.an_auto_revision_wins_even_when_the_stored_revision_is_far_ahead",
)
@pytest.mark.parametrize(
    ("given", "stored"),
    [
        ([0], 1),
        ([7], 7),
        ([7, 0], 8),
        ([0, 0, 0], 3),
        ([0, 2], 2),
        ([0, 1], None),
        ([0, 0, 0, 2], None),
        ([0, 0, 0, 10], 10),
        ([0, 10, 0], 11),
    ],
)
async def test_revisions(versioned: DocumentStore, given: list[int], stored: int | None) -> None:
    ledger_id = uuid4()
    *earlier, last = [Ledger(id=ledger_id, customer=f"{i}", version=version) for i, version in enumerate(given)]
    for ledger in earlier:
        await persist(versioned, ledger)
    if stored is None:
        with pytest.raises(ConcurrencyError):
            await persist(versioned, last)
        last = earlier[-1]
    else:
        await persist(versioned, last)
        assert last.version == stored
    assert await reload(versioned, last) == last


async def test_update_revision(versioned: DocumentStore) -> None:
    ledger = Ledger()
    await persist(versioned, ledger)
    async with versioned.lightweight_session() as session:
        session.update_revision(ledger, 5)
        await session.save_changes()
        assert ledger.version == 5
        session.try_update_revision(Ledger(id=ledger.id, customer="late"), 5)
        await session.save_changes()
        session.update_revision(ledger, 5)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    assert await reload(versioned, ledger) == Ledger(id=ledger.id, customer="Acme", version=5)


class Archivable(BaseModel):
    model_config = ConfigDict(frozen=True)
    id: UUID = Field(default_factory=uuid4)
    title: str
    deleted: bool = False
    deleted_at: datetime | None = None


a = fields(Archivable)


@pytest.fixture(params=[None, Metadata.DELETED], ids=["one_table", "partitions"])
async def archive(documents: DocumentStore, request: pytest.FixtureRequest) -> DocumentStore:
    """Holds a live and a deleted document."""
    documents.documents.register(Archivable, soft_deleted=True, partition_by=request.param)
    doomed = Archivable(title="deleted")
    await persist(documents, Archivable(title="live"), doomed)
    async with documents.lightweight_session() as session:
        session.delete(doomed)
        await session.save_changes()
    return documents


@pytest.mark.compliance(
    f"{SOFT}.a_soft_deleted_document_is_excluded_from_query_and_count",
    f"{SOFT}.maybe_deleted_returns_live_and_deleted_rows",
    f"{SOFT}.is_deleted_returns_only_deleted_rows",
    f"{SOFT}.deleted_since_and_before_bracket_the_deletion",
    f"{SOFT}.the_soft_delete_filter_wraps_an_or_predicate",
    f"{SOFT}.the_soft_delete_filter_wraps_an_or_predicate_in_a_count",
)
async def test_queries_hide_deleted_documents(archive: DocumentStore) -> None:
    before, after = (datetime.now(UTC) + timedelta(minutes=minutes) for minutes in (-5, 5))
    async with archive.query_session() as session:
        query = session.query(Archivable).select(a.title).order_by(a.title)
        assert await query.to_list() == ["live"]
        assert await query.where(sa.or_(a.title == "live", a.title == "deleted")).to_list() == ["live"]
        assert await query.where(sa.or_(a.title == "live", a.title == "deleted")).count() == 1
        assert await query.include_deleted().to_list() == ["deleted", "live"]
        assert await query.only_deleted().to_list() == ["deleted"]
        assert await query.deleted_since(before).to_list() == ["deleted"]
        assert await query.deleted_since(after).to_list() == []
        assert await query.deleted_before(after).to_list() == ["deleted"]
        assert await query.deleted_before(before).to_list() == []


@pytest.mark.compliance(
    f"{SOFT}.a_soft_deleted_document_does_not_load_as_live",
    f"{SOFT}.the_soft_deleted_members_are_populated_on_read",
    f"{SOFT}.deleting_an_already_deleted_row_does_not_restamp_it",
    f"{SOFT}.undo_delete_where_restores_and_clears_the_timestamp",
    f"{SOFT}.delete_where_soft_deletes",
)
async def test_deleting_and_bringing_back(archive: DocumentStore) -> None:
    async with archive.lightweight_session() as session:
        live = await session.query(Archivable).one()
        assert (live.deleted, live.deleted_at) == (False, None)
        deleted = await session.query(Archivable).only_deleted().one()
        assert deleted.deleted
        assert deleted.deleted_at is not None
        assert await session.load(Archivable, deleted.id) == deleted

        await asyncio.sleep(0.01)
        session.delete(Archivable, deleted.id)
        session.delete_where(Archivable, a.id == deleted.id)
        await session.save_changes()
        assert await session.load(Archivable, deleted.id) == deleted

        session.undo_delete_where(Archivable, a.id == deleted.id)
        session.delete_where(Archivable, a.title == "live")
        await session.save_changes()
        assert await session.query(Archivable).to_list() == [Archivable(id=deleted.id, title="deleted")]
        assert await session.query(Archivable).only_deleted().select(a.title).to_list() == ["live"]

        # Storing a deleted document brings it back too.
        session.store(live)
        await session.save_changes()
        assert await session.query(Archivable).count() == 2


@pytest.mark.compliance(
    f"{SOFT}.hard_delete_where_removes_a_soft_deleted_row", f"{SOFT}.hard_delete_where_removes_a_live_row_outright"
)
async def test_hard_deletes(archive: DocumentStore) -> None:
    async with archive.lightweight_session() as session:
        query = session.query(Archivable).include_deleted()
        session.hard_delete_where(Archivable, a.title == "deleted")
        await session.save_changes()
        assert await query.select(a.title).to_list() == ["live"]
        session.hard_delete(await query.one())
        await session.save_changes()
        assert not await query.exists()


@pytest.mark.compliance(f"{SOFT}.an_operator_against_a_type_that_is_not_soft_deleted_is_refused")
async def test_other_types_refuse_soft_delete_operators(archive: DocumentStore) -> None:
    async with archive.lightweight_session() as session:
        query = session.query(Widget)
        now = datetime.now(UTC)
        for operator in (
            query.include_deleted,
            query.only_deleted,
            lambda: query.deleted_since(now),
            lambda: query.deleted_before(now),
            lambda: session.undo_delete_where(Widget, sa.true()),
        ):
            with pytest.raises(ConfigurationError, match="does not use soft deletes"):
                operator()


@pytest.fixture
async def tenants(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"tenants_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        yield store


async def test_tenants_never_see_each_others_documents(tenants: DocumentStore) -> None:
    w = fields(Widget)
    ours = Widget(name="ours")
    theirs = Widget(id=ours.id, name="theirs")
    await persist(tenants, ours, tenant="acme")
    await persist(tenants, theirs, tenant="globex")
    everything = sa.or_(w.name == "ours", w.name == "theirs")
    async with tenants.lightweight_session(tenant="acme") as session:
        assert await session.load(Widget, ours.id) == ours
        assert await session.query(Widget).where(everything).to_list() == [ours]
        assert await session.query_sql(Widget, t"where true or true") == [ours]
        metadata = await session.metadata_for(ours)
        assert metadata is not None
        assert metadata.tenant_id == "acme"
        names = session.query(Widget).select(w.name).order_by(w.name)
        assert await names.for_all_tenants().to_list() == ["ours", "theirs"]
        assert await names.for_tenants("globex", "other").to_list() == ["theirs"]

        session.update(Widget(id=ours.id, name="changed"))
        await session.save_changes()
        session.delete(Widget, ours.id)
        session.delete_where(Widget, everything)
        session.hard_delete_where(Widget, everything)
        await session.save_changes()
        assert not await session.query(Widget).exists()
    async with tenants.query_session(tenant="globex") as session:
        assert await session.query(Widget).to_list() == [theirs]


async def test_tenancy_can_differ_by_document_type(documents: DocumentStore) -> None:
    documents.documents.register(Ledger, tenancy=TenancyStyle.CONJOINED)
    await persist(documents, Ledger(), Widget(), tenant="acme")
    async with documents.query_session(tenant="globex") as session:
        assert not await session.query(Ledger).exists()
        assert await session.query(Widget).count() == 1
        with pytest.raises(ConfigurationError, match="not multi-tenant"):
            session.query(Widget).for_all_tenants()
    async with documents.query_session() as session:
        with pytest.raises(ConfigurationError, match="needs a tenant"):
            await session.query(Ledger).exists()


async def test_metadata(documents: DocumentStore) -> None:
    documents.documents.register(Widget, metadata=True, dotnet_type="Shop.Widget")
    widget = Widget()
    async with documents.lightweight_session() as session:
        assert await session.metadata_for(widget) is None
        session.metadata.correlation_id = "correlation"
        session.metadata.causation_id = "causation"
        session.metadata.last_modified_by = "someone"
        session.metadata.headers["attempt"] = 2
        session.store(widget)
        await session.save_changes()
        created = await session.metadata_for(widget)
        session.store(widget)
        await session.save_changes()
        changed = await session.metadata_for(widget)
        assert await session.query(Widget).modified_since(datetime.now(UTC) + timedelta(minutes=5)).to_list() == []
        assert await session.query(Widget).modified_before(datetime.now(UTC) + timedelta(minutes=5)).count() == 1
    assert created is not None
    assert (created.correlation_id, created.causation_id, created.last_modified_by, created.headers) == (
        "correlation",
        "causation",
        "someone",
        {"attempt": 2},
    )
    assert created.dotnet_type == "Shop.Widget"
    assert changed is not None
    assert created.last_modified is not None
    assert changed.last_modified is not None
    assert changed.created_at == created.created_at
    assert changed.last_modified > created.last_modified
    assert changed.version != created.version


async def test_a_unique_index_is_enforced(documents: DocumentStore) -> None:
    documents.documents.register(Widget, indexes=[Index("name", unique=True)])
    await persist(documents, Widget(name="only"))
    with pytest.raises(DocumentAlreadyExistsError, match="unique index mt_doc_widget_uidx_name"):
        await persist(documents, Widget(name="only"))


class WidgetMade(BaseModel):
    name: str


async def test_documents_and_events_are_saved_together(documents: DocumentStore) -> None:
    widget, stream_id = Widget(), uuid4()
    async with documents.lightweight_session() as session:
        session.store(widget)
        session.events.start_stream(stream_id, WidgetMade(name="cog"))
        await session.save_changes()
        # The document would be fine, but starting the stream again fails.
        session.store(widget.model_copy(update={"name": "changed"}))
        session.events.start_stream(stream_id, WidgetMade(name="cog"))
        with pytest.raises(Exception, match="already exists"):
            await session.save_changes()
    async with documents.query_session() as session:
        assert await session.load(Widget, widget.id) == widget
        [event] = await session.events.fetch_stream(stream_id)
        assert event.data == WidgetMade(name="cog")
