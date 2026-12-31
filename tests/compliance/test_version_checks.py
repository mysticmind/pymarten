"""Ports the parts of ``GuidOptimisticConcurrencyCompliance`` and ``NumericRevisionCompliance`` about expected versions.

A document is deleted only if it is still at a version, or a save depends on a document that it does not change.
"""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    StoreOptions,
    TenancyStyle,
)
from tests.compliance.widgets import Widget, persist
from tests.database import MartenDatabases

GUIDS = "GuidOptimisticConcurrencyCompliance"
REVISIONS = "NumericRevisionCompliance"


class Parcel(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    status: str = "draft"
    version: UUID | None = None


class ArchivedParcel(Parcel):
    pass


class TenantParcel(Parcel):
    pass


class Entry(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    status: str = "draft"
    version: int = 0


class ArchivedEntry(Entry):
    pass


type Versioned = Parcel | Entry


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.new(options), options) as store:
        guids, revisions = Concurrency.OPTIMISTIC, Concurrency.REVISIONS
        store.documents.register(Parcel, concurrency=guids, version_field="version")
        store.documents.register(ArchivedParcel, concurrency=guids, version_field="version", soft_deleted=True)
        store.documents.register(
            TenantParcel, concurrency=guids, version_field="version", tenancy=TenancyStyle.CONJOINED
        )
        store.documents.register(Entry, concurrency=revisions)
        store.documents.register(ArchivedEntry, concurrency=revisions, soft_deleted=True)
        yield store


async def stored[T: Versioned](store: DocumentStore, model: type[T], status: str = "draft") -> T:
    document = model(status=status)
    await persist(store, document)
    return document


async def reload[T: Versioned](store: DocumentStore, document: T, tenant: str | None = None) -> T | None:
    async with store.query_session(tenant=tenant) as session:
        return await session.load(type(document), document.id)


async def change(store: DocumentStore, document: Versioned) -> None:
    async with store.lightweight_session() as session:
        found = await session.load(type(document), document.id)
        assert found is not None
        found.status = "changed"
        if isinstance(found, Entry):
            found.version = 0  # The next one, whatever that is.
        session.store(found)
        await session.save_changes()


def version_of(document: Versioned) -> Any:  # noqa: ANN401
    assert document.version
    return document.version


async def assert_refused(session: DocumentSession) -> None:
    with pytest.raises(ConcurrencyError):
        await session.save_changes()


both = pytest.mark.parametrize("model", [Parcel, Entry])
archived = pytest.mark.parametrize("model", [ArchivedParcel, ArchivedEntry])


@pytest.mark.compliance(
    f"{GUIDS}.a_version_checked_delete_at_the_current_version_deletes_the_document",
    f"{GUIDS}.a_version_checked_delete_by_entity_deletes_the_document",
    f"{REVISIONS}.a_revision_checked_delete_at_the_current_revision_deletes_the_document",
    f"{REVISIONS}.a_revision_checked_delete_by_entity_deletes_the_document",
)
@both
@pytest.mark.parametrize("by_id", [False, True])
async def test_a_delete_at_the_current_version(store: DocumentStore, model: type[Versioned], *, by_id: bool) -> None:
    document = await stored(store, model)
    async with store.lightweight_session() as session:
        if by_id:
            session.delete_expected_version(model, document.id, version_of(document))
        else:
            session.delete_expected_version(document, version_of(document))
        await session.save_changes()
    assert await reload(store, document) is None


@pytest.mark.compliance(
    f"{GUIDS}.a_version_checked_delete_at_a_stale_version_is_refused_and_the_document_stands",
    f"{REVISIONS}.a_revision_checked_delete_at_a_stale_revision_is_refused_and_the_document_stands",
)
@both
async def test_a_delete_at_an_old_version(store: DocumentStore, model: type[Versioned]) -> None:
    document = await stored(store, model)
    await change(store, document)
    async with store.lightweight_session() as session:
        session.delete_expected_version(model, document.id, version_of(document))
        await assert_refused(session)
    left = await reload(store, document)
    assert left is not None
    assert left.status == "changed"


@pytest.mark.compliance(f"{REVISIONS}.a_revision_is_matched_on_equality")
@pytest.mark.parametrize("expected", [0, 2])
async def test_a_revision_must_be_the_same(store: DocumentStore, expected: int) -> None:
    """A later one is no better than an earlier one, unlike the revision of a document that is stored."""
    entry = await stored(store, Entry)
    async with store.lightweight_session() as session:
        session.delete_expected_version(Entry, entry.id, expected)
        await assert_refused(session)
    assert await reload(store, entry) == entry


@pytest.mark.compliance(
    f"{GUIDS}.a_version_checked_delete_of_a_missing_document_is_refused",
    f"{GUIDS}.an_expected_version_assertion_of_a_missing_document_is_refused",
)
@both
@pytest.mark.parametrize("delete", [False, True])
async def test_a_document_that_does_not_exist(store: DocumentStore, model: type[Versioned], *, delete: bool) -> None:
    async with store.lightweight_session() as session:
        check = session.delete_expected_version if delete else session.assert_expected_version
        check(model, uuid4(), uuid4() if model is Parcel else 1)
        await assert_refused(session)


@pytest.mark.compliance(f"{GUIDS}.an_ordinary_delete_is_not_version_checked")
@both
async def test_a_plain_delete_of_an_old_version(store: DocumentStore, model: type[Versioned]) -> None:
    document = await stored(store, model)
    await change(store, document)
    async with store.lightweight_session() as session:
        session.delete(document)
        await session.save_changes()
    assert await reload(store, document) is None


@pytest.mark.compliance(f"{GUIDS}.a_refused_version_checked_delete_rolls_back_the_unit_of_work")
@pytest.mark.parametrize("delete_first", [False, True])
async def test_nothing_is_saved_beside_a_refused_delete(store: DocumentStore, *, delete_first: bool) -> None:
    parcel, bystander = await stored(store, Parcel), Parcel()
    async with store.lightweight_session() as session:
        if delete_first:
            session.delete_expected_version(Parcel, parcel.id, uuid4())
        session.store(bystander)
        if not delete_first:
            session.delete_expected_version(Parcel, parcel.id, uuid4())
        await assert_refused(session)
    assert await reload(store, parcel) == parcel
    assert await reload(store, bystander) is None


@pytest.mark.compliance(f"{GUIDS}.two_version_checked_deletes_commit_in_one_save")
@both
async def test_two_deletes_in_one_save(store: DocumentStore, model: type[Versioned]) -> None:
    documents = [await stored(store, model) for _ in range(2)]
    async with store.lightweight_session() as session:
        for document in documents:
            session.delete_expected_version(document, version_of(document))
        await session.save_changes()
    assert [await reload(store, document) for document in documents] == [None, None]


@pytest.mark.compliance(
    f"{GUIDS}.a_version_checked_soft_delete_keeps_the_version_and_matches_only_a_live_row",
    f"{GUIDS}.a_version_checked_delete_by_entity_soft_deletes_a_soft_deleted_type",
    f"{REVISIONS}.a_revision_checked_soft_delete_keeps_the_revision_and_matches_only_a_live_row",
)
@archived
@pytest.mark.parametrize("by_id", [False, True])
async def test_a_soft_delete(store: DocumentStore, model: type[Versioned], *, by_id: bool) -> None:
    document = await stored(store, model)
    version = version_of(document)
    async with store.lightweight_session() as session:
        if by_id:
            session.delete_expected_version(model, document.id, version)
        else:
            session.delete_expected_version(document, version)
        await session.save_changes()
    async with store.lightweight_session() as session:
        assert await session.query(model).to_list() == []
        (deleted,) = await session.query(model).only_deleted().to_list()
        assert (deleted.id, deleted.version) == (document.id, version)
        session.delete_expected_version(model, document.id, version)
        await assert_refused(session)


@pytest.mark.compliance(
    f"{GUIDS}.a_version_checked_delete_is_scoped_to_the_tenant",
    f"{GUIDS}.an_expected_version_assertion_is_scoped_to_the_tenant",
)
async def test_a_version_of_another_tenant(store: DocumentStore) -> None:
    red = TenantParcel(status="red")
    blue = TenantParcel(id=red.id, status="blue")
    for parcel in red, blue:
        async with store.lightweight_session(tenant=parcel.status) as session:
            session.store(parcel)
            await session.save_changes()
    for delete in False, True:
        async with store.lightweight_session(tenant="red") as session:
            check = session.delete_expected_version if delete else session.assert_expected_version
            check(TenantParcel, red.id, version_of(blue))
            await assert_refused(session)
        async with store.lightweight_session(tenant="blue") as session:
            view = session.for_tenant("red")
            check = view.delete_expected_version if delete else view.assert_expected_version
            check(TenantParcel, red.id, version_of(red))
            await session.save_changes()
    assert await reload(store, red, "red") is None
    assert await reload(store, blue, "blue") == blue


@pytest.mark.compliance(
    f"{GUIDS}.a_version_checked_delete_is_refused_for_a_type_that_does_not_carry_that_version",
    f"{GUIDS}.an_expected_version_assertion_is_refused_for_a_type_that_does_not_carry_that_version",
)
@pytest.mark.parametrize("delete", [False, True])
@pytest.mark.parametrize(("model", "version"), [(Widget, uuid4()), (Widget, 1), (Parcel, 1), (Entry, uuid4())])
async def test_another_kind_of_version(
    store: DocumentStore, model: type[Any], version: UUID | int, *, delete: bool
) -> None:
    async with store.lightweight_session() as session:
        check = session.delete_expected_version if delete else session.assert_expected_version
        with pytest.raises((ConfigurationError, TypeError)):
            check(model, uuid4(), version)
        await session.save_changes()  # What was refused is not pending.


@pytest.mark.compliance(
    f"{GUIDS}.an_expected_version_assertion_at_the_current_version_writes_nothing",
    f"{GUIDS}.the_entity_overload_of_the_assertion_checks_the_version_it_is_given",
    f"{REVISIONS}.an_expected_revision_assertion_at_the_current_revision_writes_nothing",
)
@both
async def test_a_check_changes_nothing(store: DocumentStore, model: type[Versioned]) -> None:
    document = await stored(store, model, "stable")
    async with store.lightweight_session() as session:
        session.assert_expected_version(model, document.id, version_of(document))
        await session.save_changes()
        session.assert_expected_version(document, version_of(document))
        await session.save_changes()
        # The given version counts, not that of the document.
        session.assert_expected_version(document, uuid4() if model is Parcel else 7)
        await assert_refused(session)
    assert await reload(store, document) == document


@pytest.mark.compliance(
    f"{GUIDS}.a_stale_expected_version_assertion_rolls_back_the_other_writes",
    f"{REVISIONS}.a_stale_expected_revision_assertion_is_refused",
)
@both
async def test_a_save_that_depends_on_an_old_version(store: DocumentStore, model: type[Versioned]) -> None:
    guarded, other = await stored(store, model), await stored(store, model)
    await change(store, guarded)
    async with store.lightweight_session() as session:
        found = await session.load(model, other.id)
        assert found is not None
        session.assert_expected_version(model, guarded.id, version_of(guarded))
        found.status = "should not stay"
        session.store(found)
        await assert_refused(session)
    left = await reload(store, guarded)
    assert left is not None
    assert left.status == "changed"
    assert await reload(store, other) == other


@pytest.mark.compliance(f"{GUIDS}.an_expected_version_assertion_fails_on_a_soft_deleted_document")
@archived
async def test_a_check_of_a_deleted_document(store: DocumentStore, model: type[Versioned]) -> None:
    document = await stored(store, model)
    async with store.lightweight_session() as session:
        session.delete(model, document.id)
        await session.save_changes()
        session.assert_expected_version(model, document.id, version_of(document))
        await assert_refused(session)


@pytest.mark.compliance(
    f"{REVISIONS}.a_version_checked_delete_beside_a_revisioned_write_commits_both",
    f"{REVISIONS}.an_expected_version_assertion_beside_a_revisioned_write_commits_the_write",
)
@pytest.mark.parametrize("delete", [False, True])
async def test_both_kinds_of_versions_in_one_save(store: DocumentStore, *, delete: bool) -> None:
    parcel, entry = await stored(store, Parcel), await stored(store, Entry)
    async with store.lightweight_session() as session:
        check = session.delete_expected_version if delete else session.assert_expected_version
        check(Parcel, parcel.id, version_of(parcel))
        session.store(Entry(id=entry.id, status="two", version=2))
        await session.save_changes()
    assert await reload(store, parcel) == (None if delete else parcel)
    assert await reload(store, entry) == Entry(id=entry.id, status="two", version=2)
