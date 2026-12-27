"""Documents whose large content has a column of its own. Ports ``BinaryDocumentCompliance``."""

import random
from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    BinaryData,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    Index,
    SchemaMismatchError,
    StoreOptions,
    fields,
)
from tests.compliance.widgets import persist
from tests.database import MartenDatabases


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


@pytest.mark.parametrize("concurrency", Concurrency)
@ports("storing_again_replaces_and_clears_the_payload")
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


@ports("a_linq_query_for_the_document_carries_the_payload", "a_projection_of_the_metadata_still_reads")
async def test_queries(store: DocumentStore) -> None:
    await persist(
        store,
        *(StoredFile(name=name, content=content) for name, content in {"a": b"A", "b": b"B", "c": None}.items()),
    )
    async with store.query_session() as session:
        query = session.query(StoredFile).order_by(f.name)
        assert [file.content for file in await query.to_list()] == [b"A", b"B", None]
        assert [file.content for file in await query.where(f.name == "b").to_list()] == [b"B"]
        assert await query.select(f.name).to_list() == ["a", "b", "c"]
        assert [file.name for file in await query.where(f.content == None).to_list()] == ["c"]  # noqa: E711
        assert await query.where(f.content != None).select(f.name).to_list() == ["a", "b"]  # noqa: E711
        assert await query.where(f.content == b"B").select(f.name, f.content).to_list() == [("b", b"B")]


async def test_a_subclass(store: DocumentStore) -> None:
    class Photo(StoredFile):
        width: int = 0

    store.documents.register(StoredFile, subclasses=[Photo])
    photo = Photo(name="beach", width=800, content=b"jpg")
    await persist(store, photo)
    assert await load(store, photo.id) == [photo]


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
