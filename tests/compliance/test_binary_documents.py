"""Documents whose large content has a column of its own. Ports ``BinaryDocumentCompliance``."""

import random
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    BinaryData,
    BulkInsertMode,
    Casing,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    Index,
    JsonOptions,
    SchemaMismatchError,
    StoreOptions,
    TenancyStyle,
)
from tests.compliance.widgets import persist
from tests.database import MartenDatabases
from tests.loose import fields


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"BinaryDocumentCompliance.{name}" for name in names))


class StoredFile(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    tags: list[str] = []
    content: BinaryData = None


f = fields(StoredFile)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)) as store:
        yield store


async def load(store: DocumentStore, *ids: UUID) -> list[StoredFile]:
    async with store.query_session() as session:
        return await session.load_many(StoredFile, ids)


@pytest.mark.baseline(
    "DocumentDbTests.binary_documents.store_and_load_round_trip",
    "DocumentDbTests.binary_documents.a_null_payload_is_stored_as_null_and_loads_as_null",
    "DocumentDbTests.binary_documents.an_empty_payload_is_not_null",
    "DocumentDbTests.binary_documents.large_payload_round_trip",
    "DocumentDbTests.binary_documents.load_many_and_linq_queries_carry_the_payload",
)
@ports(
    "the_payload_round_trips_with_the_document",
    "a_null_payload_loads_as_null",
    "an_empty_payload_is_not_null",
    "a_large_payload_round_trips",
    "load_many_carries_each_payload",
)
async def test_bytes_are_loaded_with_their_document(store: DocumentStore) -> None:
    large = random.Random(6351).randbytes(2 * 1024 * 1024)  # noqa: S311
    files = [StoredFile(name=str(i), content=each) for i, each in enumerate([b"%PDF-1.7", None, b"", large])]
    await persist(store, *files)
    found = {file.id: file for file in await load(store, *(file.id for file in files))}
    assert [found[file.id] for file in files] == files


@pytest.mark.baseline(
    "DocumentDbTests.binary_documents.insert_update_and_store_all_write_the_payload",
    "DocumentDbTests.binary_documents.patching_leaves_the_payload_alone",
    "DocumentDbTests.binary_documents.soft_deleted_binary_documents_keep_their_payload",
    "DocumentDbTests.binary_documents.works_with_numeric_revisions",
    "DocumentDbTests.binary_documents.works_with_optimistic_concurrency",
)
@pytest.mark.parametrize("concurrency", Concurrency)
@ports(
    "storing_again_replaces_and_clears_the_payload",
    "patching_leaves_the_payload_alone",
    "soft_deleted_binary_documents_keep_their_payload",
    "works_with_numeric_revisions",
    "works_with_optimistic_concurrency",
)
async def test_changing_the_bytes(store: DocumentStore, concurrency: Concurrency) -> None:
    store.documents.register(StoredFile, concurrency=concurrency, soft_deleted=True)
    file = StoredFile(name="versions", content=b"v1")
    await persist(store, file)
    for content in (b"v2", None, b"v3"):
        [stored] = await load(store, file.id)
        stored.content = content
        async with store.lightweight_session() as session:
            session.update(stored)
            await session.save_changes()
        [stored] = await load(store, file.id)
        assert stored.content == content
    async with store.lightweight_session() as session:
        session.patch(StoredFile, file.id).set(f.name, "patched")
        session.delete(StoredFile, file.id)
        await session.save_changes()
        [deleted] = await session.query(StoredFile).include_deleted().to_list()
        assert (deleted.name, deleted.content) == ("patched", b"v3")
        session.undo_delete_where(StoredFile, f.id == file.id)
        await session.save_changes()
        assert [each.content for each in await session.query(StoredFile).to_list()] == [b"v3"]


@pytest.mark.baseline(
    "DocumentDbTests.binary_documents.linq_can_filter_on_whether_there_is_a_payload",
    "DocumentDbTests.binary_documents.a_select_projection_of_the_metadata_never_reads_the_payload",
)
@ports(
    "a_linq_query_for_the_document_carries_the_payload",
    "a_projection_of_the_metadata_still_reads",
    "a_paged_query_carries_the_payload",
)
async def test_queries(store: DocumentStore) -> None:
    await persist(
        store,
        *(StoredFile(name=name, content=content) for name, content in {"a": b"A", "b": b"B", "c": None}.items()),
    )
    async with store.query_session() as session:
        query = session.query(StoredFile).order_by(f.name)
        assert [file.content for file in await query.to_list()] == [b"A", b"B", None]
        assert [file.content for file in await query.where(f.name == "b").to_list()] == [b"B"]
        second = await session.query(StoredFile).order_by(f.name.desc()).offset(1).first()
        assert second is not None
        assert (second.name, second.content) == ("b", b"B")
        assert await query.select(f.name).to_list() == ["a", "b", "c"]
        assert [file.name for file in await query.where(f.content == None).to_list()] == ["c"]  # noqa: E711
        assert await query.where(f.content != None).select(f.name).to_list() == ["a", "b"]  # noqa: E711
        assert await query.where(f.content == b"B").select(f.name, f.content).to_list() == [("b", b"B")]


@pytest.mark.compliance(
    "DocumentHierarchyCompliance.a_binary_hierarchy_carries_the_payload_through_the_root_and_the_sub_class"
)
@pytest.mark.baseline(
    "DocumentDbTests.binary_documents.hierarchies_store_the_payload_on_the_root_table",
)
async def test_a_subclass(store: DocumentStore) -> None:
    class Photo(StoredFile):
        width: int = 0

    store.documents.register(StoredFile, subclasses=[Photo])
    photo = Photo(name="beach", width=800, content=b"jpg")
    await persist(store, photo)
    plain = StoredFile(name="notes", content=b"txt")
    await persist(store, plain)
    assert await load(store, photo.id) == [photo]
    async with store.query_session() as session:
        assert await session.load(Photo, photo.id) == photo
        assert await session.query(StoredFile).order_by(f.name).to_list() == [photo, plain]
        assert await session.query(Photo).to_list() == [photo]


@pytest.mark.baseline(
    "DocumentDbTests.binary_documents.the_column_is_added_to_an_existing_table_by_a_migration",
    "DocumentDbTests.binary_documents.the_mapping_has_the_column_only_for_a_binary_document",
)
async def test_adding_the_column_later(conninfo: str, store: DocumentStore) -> None:
    class Plain(BaseModel):
        id: UUID

    store.documents.register(Plain, alias="storedfile")
    old = Plain(id=uuid4())
    await persist(store, old)
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(conninfo, options) as later:
        assert await load(later, old.id) == [StoredFile(id=old.id)]
        await persist(later, StoredFile(content=b"new"))
    async with DocumentStore(conninfo, options) as without:
        without.documents.register(Plain, alias="storedfile")
        with pytest.raises(SchemaMismatchError, match="holds the bytes of documents"):
            await persist(without, old)


@pytest.mark.compliance("DocumentHierarchyCompliance.a_sub_class_cannot_be_binary_under_a_root_that_is_not")
@pytest.mark.baseline(
    "DocumentDbTests.binary_documents.a_sub_class_cannot_be_binary_under_a_root_that_is_not",
)
async def test_mistakes(store: DocumentStore) -> None:
    class Two(BaseModel):
        id: UUID
        first: BinaryData = None
        second: BinaryData = None

    class Root(BaseModel):
        id: UUID

    class Leaf(Root):
        content: BinaryData = None

    with pytest.raises(ConfigurationError, match="Two can only have one field"):
        store.documents.register(Two)
    with pytest.raises(ConfigurationError, match="Root itself must have the field content"):
        store.documents.register(Root, subclasses=[Leaf])
    with pytest.raises(ConfigurationError, match="cannot be duplicated or indexed"):
        store.documents.register(StoredFile, indexes=[Index("content")])
    async with store.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="a patch cannot change it"):
            session.patch(StoredFile, uuid4()).set(f.content, b"")


BINARY = "DocumentDbTests.binary_documents"


class Invoice(BaseModel):
    id: str
    file_id: UUID


@ports("batched_queries_carry_the_payload", "include_carries_the_payload_of_the_included_document")
@pytest.mark.baseline(
    *(
        f"{BINARY}.{name}"
        for name in (
            "the_bytes_are_stored_in_mt_binary_and_never_in_the_json",
            "camel_casing_does_not_let_the_bytes_into_the_json",
            "bulk_insert_writes_the_payload",
            "batched_queries_carry_the_payload",
            "include_carries_the_payload_of_the_included_document",
        )
    )
)
@pytest.mark.parametrize("casing", Casing)
async def test_where_the_bytes_go(marten_databases: MartenDatabases, casing: Casing) -> None:
    conninfo = marten_databases.new(options := StoreOptions(json=JsonOptions(casing=casing)))
    async with DocumentStore(conninfo, replace(options, auto_create=AutoCreate.CREATE_OR_UPDATE)) as store:
        file = StoredFile(name="a", content=b"%PDF")
        await store.bulk_insert([file])
        await persist(store, Invoice(id="1", file_id=file.id))
        async with store.query_session() as session:
            [(data, content)] = await session.query_rows(
                (dict[str, Any], bytes), t"select data, mt_binary from mt_doc_storedfile"
            )
            assert {key.lower() for key in data} == {"id", "name", "tags"}
            assert content == b"%PDF"
            files: list[StoredFile] = []
            await session.query(Invoice).include(StoredFile, files, on=fields(Invoice).file_id).to_list()
            assert files == [file]
            assert await session.batch(session.load(StoredFile, file.id), session.query(StoredFile).to_list()) == (
                file,
                [file],
            )


@ports(
    "identity_map_returns_the_same_instance_with_the_payload",
    "dirty_tracking_saves_a_change_to_the_payload_alone",
    "dirty_tracking_writes_nothing_when_nothing_changed",
    "dirty_tracking_follows_the_payload_after_a_save",
)
@pytest.mark.baseline(
    *(
        f"{BINARY}.{name}"
        for name in (
            "identity_map_returns_the_same_instance_with_the_payload",
            "dirty_tracking_saves_a_change_to_the_payload_alone",
            "dirty_tracking_writes_nothing_when_nothing_changed",
            "dirty_tracking_follows_the_payload_after_a_save",
        )
    )
)
async def test_sessions_that_remember_documents(store: DocumentStore) -> None:
    file = StoredFile(name="a", content=b"1")
    await persist(store, file)
    async with store.identity_session() as identity:
        first = await identity.load(StoredFile, file.id)
        assert first is await identity.load(StoredFile, file.id)
        assert first == file

    async def changed() -> datetime | None:
        async with store.query_session() as query:
            found = await query.metadata_for(file)
            return found.last_modified if found else None

    async with store.dirty_tracked_session() as session:
        tracked = await session.load(StoredFile, file.id)
        assert tracked is not None
        before = await changed()
        await session.save_changes()
        assert await changed() == before
        for content in (b"2", None, b"3"):
            tracked.content = content
            await session.save_changes()
            assert [each.content for each in await load(store, file.id)] == [content]
        before = await changed()
        tracked.content = bytes([ord("3")])  # The same content in another object.
        await session.save_changes()
        assert await changed() == before


@ports("conjoined_tenancy_keeps_each_tenants_payload", "works_with_a_string_identity")
@pytest.mark.baseline(
    f"{BINARY}.conjoined_tenancy_keeps_each_tenants_payload", f"{BINARY}.works_with_a_string_identity"
)
async def test_bytes_of_tenants(store: DocumentStore) -> None:
    class Page(BaseModel):
        id: str
        content: BinaryData = None

    store.documents.register(Page, tenancy=TenancyStyle.CONJOINED)
    for tenant in ("a", "b"):
        async with store.lightweight_session(tenant=tenant) as session:
            session.store(Page(id="home", content=tenant.encode()))
            await session.save_changes()
    for tenant in ("a", "b"):
        async with store.query_session(tenant=tenant) as query:
            assert await query.query(Page).to_list() == [Page(id="home", content=tenant.encode())]
    await store.bulk_insert([Page(id="home", content=b"c"), Page(id="empty")], tenant="c")
    for tenant, contents in {"c": [b"c", None], "a": [b"a"]}.items():
        async with store.query_session(tenant=tenant) as query:
            pages = await query.load_many(Page, ["home", "empty"])
            assert sorted((page.content for page in pages), key=lambda content: content is None) == contents


@ports("insert_update_and_store_all_write_the_payload", "bulk_insert_writes_the_payload")
async def test_each_way_to_write(store: DocumentStore) -> None:
    file = StoredFile(name="versions")
    async with store.lightweight_session() as session:
        for write, content in (
            (session.insert, b"v1"),
            (session.update, b"v2"),
            (session.store, b"v3"),
            (session.store, None),
        ):
            file.content = content
            write(file)
            await session.save_changes()
            assert [each.content for each in await load(store, file.id)] == [content]
    files = [StoredFile(name=f"bulk {i}", content=None if i % 5 == 0 else f"bulk {i}".encode()) for i in range(50)]
    await store.bulk_insert(files)
    assert sorted(await load(store, *(each.id for each in files)), key=lambda each: each.id) == sorted(
        files, key=lambda each: each.id
    )
    files[1].content = b"replaced"
    await store.bulk_insert([files[1]], mode=BulkInsertMode.OVERWRITE_EXISTING)
    assert [each.content for each in await load(store, files[1].id)] == [b"replaced"]


@ports("linq_can_filter_on_whether_there_is_a_payload")
async def test_whether_there_are_bytes(store: DocumentStore) -> None:
    await persist(
        store,
        StoredFile(name="with", content=b"some"),
        StoredFile(name="empty", content=b""),
        StoredFile(name="without"),
    )
    async with store.query_session() as session:
        names = session.query(StoredFile).order_by(f.name).select(f.name)
        assert await names.where(f.content.is_(None)).to_list() == ["without"]
        assert await names.where(f.content.is_not(None)).to_list() == ["empty", "with"]
        assert await names.where(f.content.is_not(None), f.name == "with").to_list() == ["with"]
