"""Versions and revisions of documents, for each type of session and way to save."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    DocumentStore,
    Int64,
    SessionOptions,
    StoreOptions,
    fields,
)
from pymarten.session import DocumentSession
from tests.database import MartenDatabases

REVISIONS = "DocumentDbTests.numeric_revisioning"
STORED = "DocumentDbTests.Bug_5788_store_honours_numeric_revision"
OPTIMISTIC = "DocumentDbTests.optimistic_concurrency"
UPDATES = "DocumentDbTests.optimistic_concurrency_with_update_method"
END_TO_END = "DocumentDbTests.end_to_end_versioned_docs"

type Open = Callable[..., AbstractAsyncContextManager[DocumentSession]]


class Document(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Revised(Document):
    version: int = 0


class Long(Document):
    version: Int64 = 0


class Mapped(Document):
    unconventional: Int64 = 0


class Shop(Document):
    version: UUID | None = None


class Hidden(Document):
    """Has no field for the version."""


class Employee(Document):
    pass


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"documents_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    store = DocumentStore(marten_databases.empty(), options)
    store.documents.register(Revised, concurrency=Concurrency.REVISIONS)
    store.documents.register(Long, concurrency=Concurrency.REVISIONS)
    store.documents.register(Mapped, concurrency=Concurrency.REVISIONS, version_field="unconventional")
    store.documents.register(Shop, concurrency=Concurrency.OPTIMISTIC)
    store.documents.register(Hidden, concurrency=Concurrency.OPTIMISTIC)
    async with store:
        yield store


@pytest.fixture(params=["lightweight", "identity", "dirty_tracked"])
def open_session(request: pytest.FixtureRequest, store: DocumentStore) -> Open:
    opened: Open = getattr(store, f"{request.param}_session")
    return opened


@pytest.fixture(
    params=[(Revised, "version"), (Long, "version"), (Mapped, "unconventional")], ids=["int", "long", "mapped"]
)
def revised(request: pytest.FixtureRequest) -> tuple[type[Document], str]:
    model, field = request.param
    return model, field


async def save(store: DocumentStore, *documents: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.store(*documents)
        await session.save_changes()


async def stored(store: DocumentStore, document: Document) -> tuple[Any, str]:
    """The version in the column, which is not the one in the JSON, and the name."""
    async with store.query_session() as session:
        metadata, loaded = await session.metadata_for(document), await session.load(type(document), document.id)
    assert metadata is not None
    assert loaded is not None
    return metadata.version, loaded.name


@pytest.mark.baseline(
    f"{STORED}.A_restoring_a_loaded_document_at_its_loaded_revision_is_refused",
    f"{STORED}.B_a_stale_second_writer_is_refused",
    f"{STORED}.C_an_explicit_revision_lands_at_exactly_that_value",
    f"{STORED}.E_a_zero_revision_is_the_auto_sentinel",
    f"{STORED}.long_versioned_documents_follow_the_same_rule",
    f"{STORED}.a_mapped_revision_member_follows_the_same_rule",
    f"{REVISIONS}.use_mapped_property_for_numeric_versioning",
    f"{REVISIONS}.load_and_update_revisioned_document_from_identity_map_session",
    f"{REVISIONS}.load_and_update_revisioned_document_from_dirty_session",
    "DocumentDbTests.long_versioned_revisioning.round_trips_a_version_greater_than_int32",
)
@pytest.mark.parametrize("change", ["store", "update"])
@pytest.mark.parametrize("given", [0, 1, 2, 3, 10, 2**31 + 5])
async def test_the_revision_of_a_document_is_what_it_becomes(
    store: DocumentStore, open_session: Open, revised: tuple[type[Document], str], change: str, given: int
) -> None:
    model, field = revised
    if model is Revised and given > 2**31:
        given //= 2
    first = model(name="original")
    await save(store, first)
    await save(store, first.model_copy(update={field: 2}))
    async with open_session() as session:
        loaded = await session.load(model, first.id)
        assert loaded is not None
        assert getattr(loaded, field) == 2
        loaded.name = "changed"
        setattr(loaded, field, given)
        getattr(session, change)(loaded)
        if given in (1, 2):
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
        else:
            await session.save_changes()
            assert getattr(loaded, field) == (given or 3)
    assert await stored(store, first) == ((2, "original") if given in (1, 2) else (given or 3, "changed"))


@pytest.mark.baseline(
    f"{STORED}.D_update_revision_is_unchanged",
    f"{REVISIONS}.load_and_update_revisioned_document_by_revision_from_identity_map_session",
    f"{REVISIONS}.load_and_update_revisioned_document_by_revision_from_dirty_session",
    f"{REVISIONS}.optimistic_concurrency_failure_with_update_revision",
    f"{REVISIONS}.optimistic_concurrency_failure_with_update_revision_when_revision_number_equal_in_new_doc_and_db",
    f"{REVISIONS}.optimistic_concurrency_failure_with_update_revision_when_revision_number_equal_in_the_same_doc_and_db",
    f"{REVISIONS}.optimistic_concurrency_miss_with_try_update_revision",
    f"{REVISIONS}.update_revision_and_jumping_multiples",
)
@pytest.mark.parametrize("is_new_instance", [False, True])
async def test_update_revision(
    store: DocumentStore, open_session: Open, revised: tuple[type[Document], str], *, is_new_instance: bool
) -> None:
    model, _ = revised
    first = model(name="original")
    await save(store, first)

    async def changed(session: DocumentSession, name: str) -> Document:
        if is_new_instance:
            return model(id=first.id, name=name)
        loaded = await session.load(model, first.id)
        assert loaded is not None
        loaded.name = name
        return loaded

    for revision in (2, 3, 10):
        async with open_session() as session:
            session.update_revision(await changed(session, f"at {revision}"), revision)
            await session.save_changes()
        assert await stored(store, first) == (revision, f"at {revision}")
    for revision in (2, 10):
        async with open_session() as session:
            session.update_revision(await changed(session, "late"), revision)
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
        async with open_session() as session:
            session.try_update_revision(await changed(session, "late"), revision)
            await session.save_changes()
    assert await stored(store, first) == (10, "at 10")


@pytest.mark.baseline(
    f"{REVISIONS}.happy_path_insert",
    f"{REVISIONS}.fetch_document_metadata",
    f"{REVISIONS}.bulk_inserts",
    f"{REVISIONS}.store_with_no_revision_from_start_succeeds_with_revision_1",
    f"{STORED}.an_explicit_revision_on_a_new_document_is_honoured",
)
@pytest.mark.parametrize("how", ["store", "insert", "bulk_insert"])
async def test_the_first_revision(store: DocumentStore, revised: tuple[type[Document], str], how: str) -> None:
    model, field = revised
    documents = [model(name=name) for name in ("a", "b", "c")]
    imported = model.model_validate({"name": "imported", field: 7})
    if how == "bulk_insert":
        await store.bulk_insert(documents)
    else:
        async with store.lightweight_session() as session:
            getattr(session, how)(*documents, imported)
            await session.save_changes()
        assert [getattr(document, field) for document in documents] == [1, 1, 1]
        assert await stored(store, imported) == (7, "imported")
    for document in documents:
        assert await stored(store, document) == (1, document.name)


@pytest.mark.baseline(
    f"{REVISIONS}.store_twice_with_no_version_can_override",
    f"{REVISIONS}.update_just_overwrites_and_increments_version",
    f"{REVISIONS}.overwrite_increments_version",
    f"{STORED}.concurrency_checks_disabled_still_overwrites",
)
@pytest.mark.parametrize("change", ["store", "update"])
async def test_overwriting(
    store: DocumentStore, open_session: Open, revised: tuple[type[Document], str], change: str
) -> None:
    model, field = revised
    first = model(name="original")
    await save(store, first)
    async with open_session() as session:
        getattr(session, change)(model(id=first.id, name="no revision"))
        await session.save_changes()
    assert await stored(store, first) == (2, "no revision")
    async with open_session(options=SessionOptions(check_versions=False)) as session:
        stale = model.model_validate({"id": first.id, "name": "forced", field: 1})
        getattr(session, change)(stale)
        if change == "update":  # As in .NET, this checks revisions even so.
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
        else:
            await session.save_changes()
            assert getattr(stale, field) == 3
    assert await stored(store, first) == ((2, "no revision") if change == "update" else (3, "forced"))


@pytest.mark.baseline(f"{REVISIONS}.concurrent_update_revision_does_not_silently_lose_writes")
@pytest.mark.parametrize("model", [Revised, Shop])
async def test_one_of_many_writers_wins(store: DocumentStore, model: type[Document]) -> None:
    first = model(name="original")
    await save(store, first)

    async def write(number: int) -> str | None:
        async with store.lightweight_session() as session:
            loaded = await session.load(model, first.id)
            assert loaded is not None
            loaded.name = f"writer {number}"
            if isinstance(loaded, Revised):
                session.update_revision(loaded, 2)
            else:
                session.store(loaded)
            await barrier.wait()
            try:
                await session.save_changes()
            except ConcurrencyError:
                return None
            return loaded.name

    count = 8
    barrier = asyncio.Barrier(count)
    [winner] = filter(None, await asyncio.gather(*map(write, range(count))))
    assert (await stored(store, first))[1] == winner


@pytest.fixture(params=[Shop, Hidden])
def shop(request: pytest.FixtureRequest) -> type[Document]:
    model: type[Document] = request.param
    return model


@pytest.mark.baseline(
    f"{OPTIMISTIC}.can_insert_with_optimistic_concurrency",
    f"{OPTIMISTIC}.can_insert_with_optimistic_concurrency_94_async",
    f"{OPTIMISTIC}.can_insert_with_optimistic_concurrency_95",
    f"{OPTIMISTIC}.can_insert_with_optimistic_concurrency_95_async",
    f"{OPTIMISTIC}.can_store_same_document_multiple_times_with_optimistic_concurrency",
    f"{OPTIMISTIC}.can_update_with_optimistic_concurrency",
    f"{OPTIMISTIC}.can_update_with_optimistic_concurrenc_async",
    f"{OPTIMISTIC}.can_update_with_optimistic_concurrency_95",
    f"{OPTIMISTIC}.can_update_with_optimistic_concurrency_95_async",
    f"{OPTIMISTIC}.can_do_multiple_updates_in_a_row_standard",
    f"{OPTIMISTIC}.can_do_multiple_updates_in_a_row_standard_async",
    f"{OPTIMISTIC}.Bug_669_can_store_and_update_same_document_with_optimistic_concurrency_and_dirty_tracking",
    f"{UPDATES}.can_update_with_optimistic_concurrency",
    f"{UPDATES}.can_update_with_optimistic_concurrency_async",
    f"{END_TO_END}.save_initial_version_of_the_doc_and_see_the_initial_version_assigned",
    f"{END_TO_END}.save_initial_version_of_the_doc_and_see_the_initial_version_assigned_async",
)
@pytest.mark.parametrize("change", ["store", "update"])
async def test_several_saves_in_a_row(
    store: DocumentStore, open_session: Open, shop: type[Document], change: str
) -> None:
    first = shop()
    versions = set()
    async with open_session() as session:
        session.store(first)
        session.store(first)
        first.name = "changed before the save"
        await session.save_changes()
        version, name = await stored(store, first)
        assert name == "changed before the save"
        assert not isinstance(first, Shop) or first.version == version
        versions.add(version)
    async with open_session() as session:
        loaded = await session.load(shop, first.id)
        assert loaded is not None
        for name in ("Mozart's", "Cafe Medici"):
            loaded.name = name
            getattr(session, change)(loaded)
            await session.save_changes()
            version, now = await stored(store, first)
            assert now == name
            versions.add(version)
    assert len(versions) == 3


@pytest.mark.baseline(
    f"{OPTIMISTIC}.update_with_stale_version",
    f"{OPTIMISTIC}.update_with_stale_version_async",
    f"{OPTIMISTIC}.update_with_stale_version_standard",
    f"{OPTIMISTIC}.update_with_stale_version_standard_async",
    f"{OPTIMISTIC}.update_with_stale_version_standard_sync",
    f"{OPTIMISTIC}.overwrite_with_stale_version_standard",
    f"{UPDATES}.update_with_stale_version_throws_exception",
    f"{UPDATES}.update_with_stale_version_throws_exception_async",
    f"{UPDATES}.update_with_stale_version_and_disabled_checks",
    f"{END_TO_END}.overwrite_behavior",
    f"{END_TO_END}.overwrite_behavior_with_props",
    f"{END_TO_END}.overwrite_behavior_async",
)
@pytest.mark.parametrize("checks", [True, False])
@pytest.mark.parametrize("change", ["store", "update"])
async def test_a_stale_document(
    store: DocumentStore, open_session: Open, shop: type[Document], change: str, *, checks: bool
) -> None:
    first = shop(name="original")
    await save(store, first)
    original, _ = await stored(store, first)
    async with open_session(options=SessionOptions(check_versions=checks)) as slow, open_session() as quick:
        for session, name in ((slow, "slow"), (quick, "quick")):
            loaded = await session.load(shop, first.id)
            assert loaded is not None
            loaded.name = name
            getattr(session, change)(loaded)
        await quick.save_changes()
        between, name = await stored(store, first)
        assert name == "quick"
        if checks:
            with pytest.raises(ConcurrencyError):
                await slow.save_changes()
            assert await stored(store, first) == (between, "quick")
        else:
            await slow.save_changes()
            after, name = await stored(store, first)
            assert name == "slow"
            assert len({original, between, after}) == 3


@pytest.mark.baseline(
    f"{OPTIMISTIC}.update_multiple_docs_at_a_time_happy_path",
    f"{OPTIMISTIC}.update_multiple_docs_at_a_time_happy_path_async",
    f"{OPTIMISTIC}.can_update_and_delete_related_documents",
    f"{OPTIMISTIC}.can_update_and_delete_related_documents_synchronous",
)
async def test_several_documents_at_once(store: DocumentStore, open_session: Open, shop: type[Document]) -> None:
    first, second, gone = shop(), shop(), Employee()
    await save(store, first, second, gone)
    async with open_session() as session:
        for document in (first, second):
            loaded = await session.load(shop, document.id)
            assert loaded is not None
            loaded.name = f"changed {document.id}"
            session.store(loaded)
        session.delete(gone)
        await session.save_changes()
        assert await session.query(shop).where(fields(shop).name.startswith("changed")).count() == 2
        assert await session.load(Employee, gone.id) is None


@pytest.mark.baseline(
    f"{OPTIMISTIC}.update_multiple_docs_at_a_time_sad_path",
    f"{OPTIMISTIC}.update_multiple_docs_at_a_time_sad_path_async",
)
async def test_one_stale_document_stops_the_others(store: DocumentStore, open_session: Open) -> None:
    documents = [Shop(name="old"), Shop(name="old"), Shop(name="old")]
    await save(store, *documents)
    async with open_session() as session:
        for document in documents:
            loaded = await session.load(Shop, document.id)
            assert loaded is not None
            loaded.name = "new"
            session.store(loaded)
        async with store.lightweight_session() as other:
            other.store(documents[1].model_copy(update={"name": "other"}))
            await other.save_changes()
        with pytest.raises(ConcurrencyError):
            await session.save_changes()
    assert [(await stored(store, document))[1] for document in documents] == ["old", "other", "old"]


@pytest.mark.baseline(
    f"{OPTIMISTIC}.store_with_the_right_version",
    f"{OPTIMISTIC}.store_with_the_right_version_async",
    f"{OPTIMISTIC}.store_with_the_right_version_sad_path",
    f"{OPTIMISTIC}.store_with_the_right_version_sad_path_async",
    "DocumentDbTests.assert_expected_version.disabled_session_concurrency_still_honors_the_assertion",
    "DocumentDbTests.delete_expected_version.disabled_session_concurrency_still_honors_delete_expected_version",
    "DocumentDbTests.delete_expected_version.an_identity_map_session_forgets_the_deleted_document",
)
@pytest.mark.parametrize("checks", [True, False])
async def test_expected_versions(
    store: DocumentStore, open_session: Open, shop: type[Document], *, checks: bool
) -> None:
    first = shop(name="original")
    await save(store, first)
    options = SessionOptions(check_versions=checks)
    for change in ("update", "assert", "delete"):
        async with open_session(options=options) as session:
            loaded = await session.load(shop, first.id)
            assert loaded is not None
            getattr(session, f"{change}_expected_version")(loaded, uuid4())
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
        version, _ = await stored(store, first)
        async with open_session(options=options) as session:
            loaded = await session.load(shop, first.id)
            assert loaded is not None
            loaded.name = change
            getattr(session, f"{change}_expected_version")(loaded, version)
            await session.save_changes()
            assert (await session.load(shop, first.id) is None) == (change == "delete")


@pytest.mark.baseline(
    "DocumentDbTests.assert_expected_version.mixed_batch_with_a_revisioned_upsert_keeps_result_sets_aligned",
    "DocumentDbTests.delete_expected_version.mixed_batch_with_a_revisioned_upsert_keeps_result_sets_aligned",
)
@pytest.mark.parametrize("wrong", [None, "guarded", "doomed", "revised"])
async def test_checks_among_other_changes(store: DocumentStore, open_session: Open, wrong: str | None) -> None:
    guarded, doomed, revised, new = Shop(name="g"), Shop(name="d"), Revised(name="r"), Revised(name="n")
    await save(store, guarded, doomed, revised)
    assert guarded.version is not None
    assert doomed.version is not None
    ids = {"guarded": guarded.id, "doomed": doomed.id, "revised": revised.id}
    async with open_session() as session:
        session.assert_expected_version(guarded, uuid4() if wrong == "guarded" else guarded.version)
        session.store(new)
        session.delete_expected_version(doomed, uuid4() if wrong == "doomed" else doomed.version)
        session.update_revision(Revised(id=revised.id, name="changed"), 1 if wrong == "revised" else 2)
        if wrong is None:
            await session.save_changes()
        else:
            with pytest.raises(ConcurrencyError, match=str(ids[wrong])):
                await session.save_changes()
    async with store.query_session() as query:
        assert (await query.load(Shop, doomed.id) is None) == (wrong is None)
        assert (await query.load(Revised, new.id) is not None) == (wrong is None)
    assert await stored(store, revised) == ((2, "changed") if wrong is None else (1, "r"))
