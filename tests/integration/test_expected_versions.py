"""Changes that depend on the version of a document, and ids that are made of numbers."""

from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    ForeignKey,
    Hilo,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases

DELETES = "DocumentDbTests.delete_expected_version"
ASSERTS = "DocumentDbTests.assert_expected_version"
HILO = "DocumentDbTests.hilo_configuration_overrides"


class Versioned(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class SoftVersioned(Versioned):
    pass


class Tenanted(Versioned):
    pass


class Revisioned(BaseModel):
    id: str
    name: str = ""
    version: int = 0


class Plain(Versioned):
    pass


class Child(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    parent_id: UUID


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"versions_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Versioned, concurrency=Concurrency.OPTIMISTIC)
        store.documents.register(SoftVersioned, concurrency=Concurrency.OPTIMISTIC, soft_deleted=True)
        store.documents.register(Tenanted, concurrency=Concurrency.OPTIMISTIC, tenancy=TenancyStyle.CONJOINED)
        store.documents.register(Revisioned, concurrency=Concurrency.REVISIONS)
        store.documents.register(Child, foreign_keys=[ForeignKey("parent_id", Versioned)])
        yield store


async def saved(store: DocumentStore, document: BaseModel, tenant: str | None = None) -> UUID:
    async with store.lightweight_session(tenant=tenant) as session:
        session.store(document)
        await session.save_changes()
        metadata = await session.metadata_for(document)
    assert metadata is not None
    assert isinstance(metadata.version, UUID)
    return metadata.version


@pytest.mark.baseline(
    f"{DELETES}.matching_version_deletes_the_document",
    f"{DELETES}.stale_version_throws_and_leaves_the_document",
    f"{DELETES}.missing_document_throws_concurrency_exception",
    f"{DELETES}.entity_overload_deletes_when_the_version_matches",
    f"{DELETES}.a_failed_check_rolls_back_the_rest_of_the_unit_of_work",
    f"{DELETES}.ordinary_delete_still_succeeds_after_a_concurrent_update",
)
async def test_deletes_one_version(store: DocumentStore) -> None:
    document, other = Versioned(name="a"), Versioned(name="other")
    stale = await saved(store, document)
    current = await saved(store, document)
    async with store.lightweight_session() as session:
        session.store(other)
        session.delete_expected_version(Versioned, document.id, stale)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
        session.eject_all_pending_changes()
        assert await session.load(Versioned, document.id) == document
        assert await session.load(Versioned, other.id) is None
        session.delete_expected_version(document, current)
        await session.save_changes()
        assert await session.load(Versioned, document.id) is None
        session.delete_expected_version(document, current)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


@pytest.mark.baseline(
    f"{DELETES}.soft_delete_with_matching_version_marks_the_row_deleted_without_changing_version",
    f"{ASSERTS}.soft_deleted_document_fails_the_assertion",
)
async def test_soft_deletes(store: DocumentStore) -> None:
    document = SoftVersioned(name="soft")
    version = await saved(store, document)
    async with store.lightweight_session() as session:
        session.delete_expected_version(document, version)
        await session.save_changes()
        assert await session.query(SoftVersioned).count() == 0
        metadata = await session.metadata_for(document)
        assert metadata is not None
        assert metadata.version == version
        session.assert_expected_version(document, version)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


@pytest.mark.baseline(f"{DELETES}.the_check_is_scoped_to_the_tenant_on_a_conjoined_table")
async def test_tenants(store: DocumentStore) -> None:
    document = Tenanted(name="mine")
    version = await saved(store, document, "one")
    async with store.lightweight_session(tenant="two") as session:
        session.delete_expected_version(document, version)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


@pytest.mark.baseline(
    f"{DELETES}.matching_revision_deletes_the_document",
    f"{DELETES}.a_revision_is_matched_on_equality",
    f"{DELETES}.object_and_string_id_overloads",
    f"{ASSERTS}.matching_revision_succeeds_without_changing_the_revision",
    f"{ASSERTS}.stale_revision_throws",
)
async def test_revisions(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.store(Revisioned(id="a"))
        await session.save_changes()
        for wrong in (0, 2):
            session.delete_expected_version(Revisioned, "a", wrong)
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
            session.eject_all_pending_changes()
        session.assert_expected_version(Revisioned, "a", 1)
        await session.save_changes()
        found = await session.load(Revisioned, "a")
        assert found is not None
        assert found.version == 1
        session.delete_expected_version(found, 1)
        await session.save_changes()
        assert await session.load(Revisioned, "a") is None


@pytest.mark.baseline(
    f"{ASSERTS}.matching_version_succeeds_without_changing_the_document",
    f"{ASSERTS}.stale_version_throws_and_rolls_back_other_writes",
    f"{ASSERTS}.missing_document_throws_concurrency_exception",
    f"{ASSERTS}.entity_overload_checks_the_loaded_version",
)
async def test_changes_depend_on_another_document(store: DocumentStore) -> None:
    parent = Versioned(name="parent")
    stale = await saved(store, parent)
    current = await saved(store, parent)
    child = Child(parent_id=parent.id)
    async with store.lightweight_session() as session:
        session.assert_expected_version(parent, stale)
        session.store(child)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
        assert await session.load(Child, child.id) is None
        session.eject_all_pending_changes()
        session.assert_expected_version(Versioned, parent.id, current)
        session.store(child)
        await session.save_changes()
        assert await session.load(Child, child.id) == child
        metadata = await session.metadata_for(parent)
        assert metadata is not None
        assert metadata.version == current


@pytest.mark.baseline(
    f"{DELETES}.delete_expected_version_on_a_type_without_concurrency_throws",
    f"{DELETES}.delete_expected_revision_on_a_guid_versioned_type_throws",
    f"{ASSERTS}.assert_expected_version_on_a_type_without_concurrency_throws",
)
async def test_wrong_versions(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="not registered with `concurrency`"):
            session.delete_expected_version(Plain(), uuid4())
        with pytest.raises(ConfigurationError, match="of type UUID"):
            session.delete_expected_version(Versioned(), 1)
        with pytest.raises(ConfigurationError, match="of type int"):
            session.assert_expected_version(Revisioned, "a", uuid4())


class Whole(BaseModel):
    id: int = 0


class Half(BaseModel):
    id: int = 0


class Ticket(BaseModel):
    id: str = ""


@pytest.mark.baseline(
    f"{HILO}.can_establish_the_hilo_starting_point",
    f"{HILO}.override_the_global_settings",
    f"{HILO}.override_by_document_on_marten_registry",
    f"{HILO}.create_docs_with_global_id",
    "DocumentDbTests.IdentityKeyGenerationTests"
    ".When_documents_are_stored_after_each_other_then_the_first_id_should_be_less_than_the_second",
)
async def test_numbers(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"numbers_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        hilo=Hilo(max_lo=2, sequence_name="Entity"),
    )
    conninfo = marten_databases.empty()
    documents = [Whole(), Half(), Whole(), Ticket(), Ticket(id="given")]
    for expected in ([1, 2, 3, "ticket/1"], [5, 6, 7, "ticket/6"]):
        async with DocumentStore(conninfo, options) as store:
            store.documents.register(Ticket, identity_key=True, hilo=Hilo(max_lo=5))
            documents = [Whole(), Half(), Whole(), Ticket(), Ticket(id="given")]
            async with store.lightweight_session() as session:
                session.store(*documents)
                await session.save_changes()
            assert [getattr(document, "id") for document in documents] == [*expected, "given"]  # noqa: B009
    async with DocumentStore(conninfo, options) as store:
        with pytest.raises(ConfigurationError, match="str as its id"):
            store.documents.register(Whole, identity_key=True)
        store.documents.register(Ticket, identity_key=True, hilo=Hilo(max_lo=5))
        bulk = [Ticket() for _ in range(3)]
        await store.bulk_insert(bulk)
        assert [ticket.id for ticket in bulk] == ["ticket/11", "ticket/12", "ticket/13"]
        async with store.query_session() as session:
            assert await session.query(Ticket).where(fields(Ticket).id.startswith("ticket/")).count() == 5
    with pytest.raises(ConfigurationError, match="at least one"):
        Hilo(max_lo=0)
