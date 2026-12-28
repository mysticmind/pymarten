"""What sessions know and do, from ``SessionMechanics``, ``Bugs/Storage`` and ``Bugs/Tenancy`` of DocumentDbTests."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    DocumentSession,
    DocumentStore,
    Int64,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases


class Global(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    label: str = ""


class Tenanted(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    label: str = ""


class Note(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    text: str = ""


class Counted(BaseModel):
    id: int = 0
    text: str = ""


class Long(BaseModel):
    id: Int64 = 0


class Named(BaseModel):
    id: str
    numbers: list[int] = []


n = fields(Note)
TENANCY = "DocumentDbTests.document_tenancy_regressions"
STORAGE = "DocumentDbTests.document_storage_regressions"
SHARED = "DocumentDbTests.document_storage_shared_store_regressions"


def names(prefix: str, text: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"{prefix}.{name}" for name in text.split()))


def store_of(database: str) -> DocumentStore:
    options = StoreOptions(schema=f"mechanics_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    store = DocumentStore(database, options)
    store.documents.register(Tenanted, tenancy=TenancyStyle.CONJOINED)
    store.documents.register(Note, concurrency=Concurrency.REVISIONS, soft_deleted=True)
    for model in (Global, Counted, Long, Named):
        store.documents.register(model)
    return store


@pytest.fixture
def store(marten_databases: MartenDatabases) -> DocumentStore:
    return store_of(marten_databases.empty())


def session_of(store: DocumentStore, kind: str, tenant: str | None = None) -> Any:  # noqa: ANN401
    return getattr(store, f"{kind}_session")(tenant=tenant)


@names(
    TENANCY,
    """
    pending_tenantless_document_is_visible_through_for_tenant
    pending_tenantless_document_is_visible_through_load_many_for_tenant
    committed_tenantless_document_resolves_to_the_same_instance_across_tenants
    tenantless_document_stored_through_for_tenant_is_visible_to_the_parent_session
    """,
)
@pytest.mark.parametrize("kind", ["identity", "dirty_tracked"])
async def test_documents_of_no_tenant_are_the_same_in_every_view(store: DocumentStore, kind: str) -> None:
    async with store:
        saved = Global(label="saved")
        async with store.lightweight_session() as session:
            session.store(saved)
            await session.save_changes()
        async with session_of(store, kind) as session:
            one, two = Global(label="one"), Global(label="two")
            session.store(one)
            session.for_tenant("a").store(two)
            for view in (session, session.for_tenant("a"), session.for_tenant("b")):
                assert await view.load(Global, one.id) is one
                assert await view.load(Global, two.id) is two
                assert {each.id for each in await view.load_many(Global, [one.id, two.id])} == {one.id, two.id}
            found = await session.for_tenant("a").load(Global, saved.id)
            assert found == saved
            assert await session.for_tenant("b").load(Global, saved.id) is found
            assert await session.load(Global, saved.id) is found
            await session.save_changes()
            assert await session.query(Global).count() == 3


class Guarded(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    text: str = ""


@pytest.mark.parametrize("kind", ["lightweight", "identity", "dirty_tracked"])
async def test_documents_of_no_tenant_are_saved_once(store: DocumentStore, kind: str) -> None:
    store.documents.register(Guarded, concurrency=Concurrency.OPTIMISTIC)
    async with store, session_of(store, kind) as session:
        first, second = Guarded(), Guarded()
        session.for_tenant("a").store(first, second)
        first.text = "changed"
        session.store(first)
        session.for_tenant("b").eject(second)
        assert session.pending_changes.updated == (first,)
        await session.save_changes()
        assert await session.query(Guarded).select(fields(Guarded).text).to_list() == ["changed"]
        first.text = "changed again"
        session.for_tenant("b").store(first)
        await session.save_changes()
        assert await session.query(Guarded).select(fields(Guarded).text).to_list() == ["changed again"]


@names(
    TENANCY,
    """
    conjoined_documents_stay_isolated_per_tenant mixed_store_shares_only_the_tenancy_neutral_document
    load_across_tenants_via_for_tenant_dirty_tracking load_across_tenants_via_for_tenant_identity_only
    store_across_tenants_does_not_overwrite_other_tenant_cache delete_via_for_tenant_ejects_only_that_tenants_cache
    for_tenant_matching_the_sessions_own_tenant_shares_the_identity_map
    base_session_cannot_see_other_tenants_pending_conjoined_write
    same_tenant_view_sees_its_own_pending_conjoined_write
    for_tenant_matching_base_tenant_shares_pending_writes_both_directions
    """,
)
@pytest.mark.parametrize("kind", ["identity", "dirty_tracked"])
async def test_documents_of_tenants_stay_apart(store: DocumentStore, kind: str) -> None:
    async with store:
        shared = uuid4()
        for tenant in ("a", "b"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(Tenanted(id=shared, label=tenant))
                await session.save_changes()
        async with session_of(store, kind, "a") as session:
            of_a, of_b = [await session.for_tenant(tenant).load(Tenanted, shared) for tenant in ("a", "b")]
            assert (of_a.label, of_b.label) == ("a", "b")
            assert await session.load(Tenanted, shared) is of_a

            # What waits to be saved for one tenant is only known to its own views.
            pending = Tenanted(label="pending")
            session.for_tenant("b").store(pending)
            assert await session.load(Tenanted, pending.id) is None
            assert await session.for_tenant("b").load(Tenanted, pending.id) is pending
            own, viewed = Tenanted(label="own"), Tenanted(label="viewed")
            session.store(own)
            session.for_tenant("a").store(viewed)
            assert await session.for_tenant("a").load(Tenanted, own.id) is own
            assert await session.load(Tenanted, viewed.id) is viewed

            session.for_tenant("b").delete(Tenanted, shared)
            assert await session.load(Tenanted, shared) is of_a
            await session.save_changes()
            assert await session.for_tenant("b").load(Tenanted, shared) is None
        async with store.query_session(tenant="a") as query:
            assert await query.query(Tenanted).count() == 3
            assert await query.for_tenant("b").query(Tenanted).count() == 1


@names(
    STORAGE,
    """
    undo_delete_where_before_a_revisioned_upsert_of_the_same_type
    hard_delete_where_before_a_revisioned_upsert_of_the_same_type
    a_genuinely_stale_revision_is_still_refused_after_the_statement
    """,
)
@pytest.mark.parametrize("statement", ["undo_delete_where", "hard_delete_where"])
async def test_statements_before_a_revision(store: DocumentStore, statement: str) -> None:
    async with store:
        note = Note(text="one")
        async with store.lightweight_session() as session:
            session.store(note)
            await session.save_changes()
            getattr(session, statement)(Note, n.text == "matches nothing")
            session.update_revision(note, 2)
            await session.save_changes()
            metadata = await session.metadata_for(note)
            assert metadata is not None
            assert metadata.version == 2
            getattr(session, statement)(Note, n.text == "matches nothing")
            session.update_revision(note, 1)
            with pytest.raises(ConcurrencyError):
                await session.save_changes()


@names(
    STORAGE,
    """
    Deleting_Single_DocType_In_One_Session_Works Deleting_Multiple_DocTypes_In_One_Session_Works
    Delete_Where_Within_Same_Session_Doesnt_Affect_Actual_Delete mixing_id_types_lightweight
    mixing_id_types_identity mixing_id_types_dirty_checking
    """,
)
@names(SHARED, "deletewhere_and_store upsert_then_delete_should_delete")
@pytest.mark.parametrize("kind", ["lightweight", "identity", "dirty_tracked"])
async def test_deletes_in_any_order(store: DocumentStore, kind: str) -> None:
    async with store, session_of(store, kind) as session:
        again = Counted(id=2)
        documents = [Global(), Counted(id=1), Long(id=1), Named(id="1"), Global(), again, Named(id="2")]
        session.store(*documents)
        await session.save_changes()
        for document in documents[:4]:
            session.delete(document)
        session.delete_where(Named, fields(Named).id == "nothing")
        session.delete_where(Counted, fields(Counted).id == 2)
        again.text = "again"
        session.store(again, Counted(id=3))
        session.delete(Counted, 3)
        await session.save_changes()
        assert await session.query(Global).count() == 1
        assert not await session.query(Long).exists()
        assert [each.id for each in await session.query(Named).to_list()] == ["2"]
        assert await session.query(Counted).to_list() == [Counted(id=2, text="again")]


@names(
    SHARED,
    "every_item_faults_when_the_batch_fails_at_its_first_statement an_item_read_before_the_failure_keeps_its_result",
)
@pytest.mark.parametrize("position", [0, 1, 2])
async def test_a_batch_that_fails_leaves_the_session_usable(store: DocumentStore, position: int) -> None:
    async with store, store.lightweight_session() as session:
        document = Global(label="a")
        session.store(document)
        await session.save_changes()
        reads: list[Any] = [session.load(Global, document.id), session.query(Global).count()]
        reads.insert(position, session.query_sql(Global, t"where no_such_column = 1"))
        with pytest.raises(psycopg.errors.UndefinedColumn):
            await session.batch(*reads)
        assert await session.batch(session.load(Global, document.id), session.query(Global).count()) == (document, 1)


@names(STORAGE, "can_read_back_a_document_holding_an_appended_sequence a_materialised_sequence_still_round_trips")
async def test_any_sequence_in_a_list(store: DocumentStore) -> None:
    """Lists that were set to something else that has items, which Pydantic does not check on assignment."""
    async with store, store.lightweight_session() as session:
        for name, numbers in {"tuple": (1, 2), "range": range(3), "keys": {4: "", 5: ""}.keys()}.items():
            document = Named(id=name)
            document.numbers = numbers  # type: ignore[assignment]
            session.store(document)
        await session.save_changes()
        found = {each.id: each.numbers for each in await session.query(Named).to_list()}
        assert found == {"tuple": [1, 2], "range": [0, 1, 2], "keys": [4, 5]}


@names(
    "DocumentDbTests.last_modified_on_a_non_utc_connection",
    """
    the_connection_really_is_not_at_utc patching_stamps_last_modified_at_the_real_instant
    an_ordinary_update_was_never_affected modified_since_finds_a_document_that_was_just_patched
    """,
)
async def test_times_do_not_depend_on_the_time_zone(marten_databases: MartenDatabases) -> None:
    store = store_of(make_conninfo(marten_databases.empty(), options="-c TimeZone=Asia/Kolkata"))
    async with store, store.lightweight_session() as session:

        async def modified(note: Note) -> datetime:
            metadata = await session.metadata_for(note)
            assert metadata is not None
            assert metadata.last_modified is not None
            return metadata.last_modified

        assert await session.query_rows(str, t"select current_setting('TimeZone')") == ["Asia/Kolkata"]
        start = datetime.now(UTC) - timedelta(minutes=1)
        note = Note(text="a")
        session.store(note)
        await session.save_changes()
        assert start < await modified(note) < start + timedelta(minutes=2)
        session.patch(Note, note.id).set(n.text, "b")
        await session.save_changes()
        assert start < await modified(note) < start + timedelta(minutes=2)
        assert await session.query(Note).modified_since(start).count() == 1
        assert await session.query(Note).modified_before(start).count() == 0
        session.delete(note)
        await session.save_changes()
        assert await session.query(Note).deleted_since(start).count() == 1
        assert await session.query(Note).deleted_before(start).count() == 0


@names(
    "DocumentDbTests.UnitOfWork_PendingChanges_Functionality_Tests",
    """
    a_later_operation_on_the_same_document_replaces_the_earlier_one
    storing_a_document_again_after_ejecting_it_queues_one_operation
    storing_a_document_again_after_ejecting_everything_queues_one_operation
    storing_a_document_again_after_saving_queues_one_operation
    many_distinct_documents_each_keep_their_own_operation
    """,
)
@pytest.mark.parametrize("kind", ["lightweight", "identity", "dirty_tracked"])
async def test_one_change_for_each_document(store: DocumentStore, kind: str) -> None:
    def pending(session: DocumentSession) -> int:
        changes = session.pending_changes
        return len(changes.inserted) + len(changes.updated) + len(changes.deleted)

    async with store, session_of(store, kind) as session:
        document = Counted(id=1, text="a")
        session.store(document)
        session.store(document)
        assert pending(session) == 1
        session.eject(document)
        assert pending(session) == 0
        session.store(document)
        assert pending(session) == 1
        session.eject_all_pending_changes()
        assert pending(session) == 0
        session.store(document)
        await session.save_changes()
        assert pending(session) == 0
        document.text = "b"
        session.store(document)
        assert pending(session) == 1
        session.delete(document)
        assert pending(session) == 1
        session.store(*(Counted(id=number) for number in range(10, 60)))
        assert pending(session) == 51
        await session.save_changes()
        assert await session.query(Counted).count() == 50
