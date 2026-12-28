"""Storing many documents at once."""

from collections.abc import AsyncIterator, Iterator
from datetime import date
from enum import IntEnum
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    BinaryData,
    BulkInsertMode,
    Concurrency,
    DocumentAlreadyExistsError,
    DocumentStore,
    ForeignKey,
    Index,
    Metadata,
    StoreOptions,
    TenancyStyle,
)
from tests.compliance.widgets import Gadget, Widget
from tests.database import MartenDatabases

BULK = "DocumentDbTests.bulk_loading_Tests"
EVERY = pytest.mark.parametrize("mode", list(BulkInsertMode), ids=lambda mode: mode.name.lower())


class Numbered(BaseModel):
    id: int = 0
    name: str = ""


class Versioned(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    version: UUID | None = None


class Revised(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    version: int = 0


class Level(IntEnum):
    LOW = 1
    HIGH = 2


class Rich(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    text: str
    day: date | None = None
    tags: list[str] = []
    level: Level = Level.LOW
    content: BinaryData | None = None
    changed_by: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None


class Animal(BaseModel):
    id: UUID = Field(default_factory=uuid4)


class Cat(Animal):
    lives: int = 9


class Dog(Animal):
    tricks: int = 0


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"bulk_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Versioned, concurrency=Concurrency.OPTIMISTIC)
        store.documents.register(Revised, concurrency=Concurrency.REVISIONS)
        store.documents.register(Rich, duplicated=["text", "day", "tags", "level"])
        yield store


async def everything[T: BaseModel](store: DocumentStore, model: type[T], tenant: str | None = None) -> list[T]:
    async with store.query_session(tenant=tenant) as session:
        return await session.query(model).to_list()


@pytest.mark.baseline(
    f"{BULK}.load_with_small_batch",
    f"{BULK}.load_with_multiple_batches",
    f"{BULK}.load_with_small_batch_and_ignore_duplicates_smoke_test",
    f"{BULK}.load_with_small_batch_and_overwrites_smoke_test",
    "DocumentDbTests.bulk_insert_regressions"
    ".load_with_batch_larger_than_batch_size_and_overwrite_existing_on_empty_database",
    "DocumentDbTests.bulk_loading_Tests.load_with_multiple_batches_async",
    "DocumentDbTests.bulk_loading_Tests.load_with_small_batch_async",
    "DocumentDbTests.bulk_loading_Tests.load_with_small_batch_and_ignore_duplicates_smoke_test_async",
    "DocumentDbTests.bulk_loading_Tests.load_with_small_batch_and_overwrites_smoke_test_async",
)
@EVERY
async def test_more_than_one_batch(store: DocumentStore, mode: BulkInsertMode) -> None:
    def widgets() -> Iterator[Widget]:
        for number in range(2500):
            yield Widget(name=f"w{number}", weight=number)

    async def later() -> AsyncIterator[Widget]:
        for widget in widgets():
            yield widget

    assert await store.bulk_insert(widgets(), mode) == 2500
    assert await store.bulk_insert(later(), mode) == 2500
    assert await store.bulk_insert([], mode) == 0
    assert sorted(widget.weight for widget in await everything(store, Widget)) == [n for n in range(2500) for _ in "ab"]


@pytest.mark.baseline(
    f"{BULK}.load_with_ignore_duplicates",
    f"{BULK}.load_with_overwrite_duplicates",
    "DocumentDbTests.bulk_insert_regressions.inserts_only_duplicate_raises_document_already_exists",
    "DocumentDbTests.bulk_loading_Tests.load_with_ignore_duplicates_async",
    "DocumentDbTests.bulk_loading_Tests.load_with_overwrite_duplicates_async",
    "DocumentDbTests.bulk_loading_Tests.load_across_multiple_tenants_async",
)
@pytest.mark.parametrize("tenancy", list(TenancyStyle), ids=lambda tenancy: tenancy.name.lower())
async def test_what_is_there_already(marten_databases: MartenDatabases, tenancy: TenancyStyle) -> None:
    options = StoreOptions(schema=f"bulk_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=tenancy)
    tenant, other = ("a", "b") if tenancy is TenancyStyle.CONJOINED else (None, None)
    async with DocumentStore(marten_databases.empty(), options) as store:
        old = Widget(name="old")
        assert await store.bulk_insert([old], tenant=tenant) == 1
        changed, new = Widget(id=old.id, name="changed"), Widget(name="new")
        if other is not None:
            assert await store.bulk_insert([Widget(id=old.id, name="of b")], tenant=other) == 1
        with pytest.raises(DocumentAlreadyExistsError):
            await store.bulk_insert([new, changed], tenant=tenant)
        assert await everything(store, Widget, tenant) == [old]
        assert await store.bulk_insert([changed, new], BulkInsertMode.IGNORE_DUPLICATES, tenant=tenant) == 1
        assert {widget.name for widget in await everything(store, Widget, tenant)} == {"old", "new"}
        assert await store.bulk_insert([changed, new], BulkInsertMode.OVERWRITE_EXISTING, tenant=tenant) == 2
        assert {widget.name for widget in await everything(store, Widget, tenant)} == {"changed", "new"}
        if other is not None:
            assert [widget.name for widget in await everything(store, Widget, other)] == ["of b"]


async def test_the_same_document_twice(store: DocumentStore) -> None:
    def twice(document_id: UUID) -> list[Widget]:
        return [Widget(id=document_id, name="first"), Widget(id=document_id, name="last")]

    with pytest.raises(DocumentAlreadyExistsError):
        await store.bulk_insert(twice(uuid4()))
    await store.bulk_insert(twice(ignored := uuid4()), BulkInsertMode.IGNORE_DUPLICATES)
    await store.bulk_insert(twice(overwritten := uuid4()), BulkInsertMode.OVERWRITE_EXISTING)
    found = {widget.id: widget.name for widget in await everything(store, Widget)}
    assert found == {ignored: "first", overwritten: "last"}


@pytest.mark.baseline(
    f"{BULK}.overwrite_if_version_matches_respects_expected_version",
    f"{BULK}.overwrite_if_version_matches_respects_expected_revision",
    "DocumentDbTests.bulk_insert_regressions.bulk_overwrite_increments_the_stored_revision",
    "DocumentDbTests.bulk_insert_regressions.can_do_a_bulk_insert",
)
@pytest.mark.parametrize("model", [Versioned, Revised])
async def test_versions(store: DocumentStore, model: type[Versioned] | type[Revised]) -> None:
    one, two = model(name="one"), model(name="two")
    await store.bulk_insert([one, two])
    async with store.query_session() as session:
        stored = await session.load(model, one.id)
        assert stored == one
        assert stored.version
    if model is Versioned:
        async with store.lightweight_session() as session:
            session.store(two)  # It knows its version, so it can be saved.
            await session.save_changes()

    right, wrong = one.model_copy(update={"name": "right"}), model(id=two.id, name="wrong")
    new = model(name="new")
    assert await store.bulk_insert([right, wrong, new], BulkInsertMode.OVERWRITE_IF_VERSION_MATCHES) == 2
    found = {each.id: each for each in await everything(store, model)}
    assert {each.name for each in found.values()} == {"right", "two", "new"}
    assert found[one.id].version not in (one.version, None)
    if model is Revised:
        assert found[one.id].version == 2
        await store.bulk_insert([Revised(id=one.id, name="again")], BulkInsertMode.OVERWRITE_EXISTING)
        assert max(int(each.version or 0) for each in await everything(store, model)) == 3


@pytest.mark.baseline(
    "DocumentDbTests.bulk_insert_regressions.unassigned_guid_ids_are_assigned",
    "DocumentDbTests.bulk_insert_regressions.unassigned_hilo_ids_are_assigned",
)
@EVERY
async def test_ids_are_assigned(store: DocumentStore, mode: BulkInsertMode) -> None:
    numbered, widgets = [Numbered(name="a"), Numbered(name="b")], [Widget(id=UUID(int=0)), Widget(id=UUID(int=0))]
    assert await store.bulk_insert([*numbered, *widgets], mode) == 4
    assert numbered[0].id
    assert {each.id for each in await everything(store, Numbered)} == {each.id for each in numbered}
    assert {each.id for each in await everything(store, Widget)} == {each.id for each in widgets}
    assert len({each.id for each in widgets} | {UUID(int=0)}) == 3


@pytest.mark.baseline(
    f"{BULK}.can_bulk_insert_mixed_list_of_objects",
    f"{BULK}.load_with_small_batch_and_duplicated_fields",
    f"{BULK}.can_bulk_insert_soft_deletable_documents_when_using_overwrite_mode",
    "DocumentDbTests.bulk_insert_regressions.two_sub_classes_of_one_hierarchy",
    "DocumentDbTests.bulk_insert_regressions.bulk_insert_a_duplicated_string_array",
    "DocumentDbTests.bulk_loading_Tests.load_with_small_batch_and_duplicated_data_field",
    "DocumentDbTests.bulk_loading_Tests.load_with_small_batch_and_duplicated_data_field_async",
    "DocumentDbTests.bulk_loading_Tests.load_with_small_batch_and_duplicated_fields_async",
    "DocumentDbTests.bulk_loading_Tests.can_bulk_insert_mixed_list_of_objects_by_objects",
    "DocumentDbTests.bulk_insert_regressions.can_do_a_bulk_insert_against_the_child_type",
    "DocumentDbTests.bulk_insert_regressions.can_do_a_bulk_insert_against_the_parent",
)
@EVERY
async def test_all_kinds_of_documents(
    store: DocumentStore, marten_databases: MartenDatabases, mode: BulkInsertMode
) -> None:
    store.documents.register(Animal, subclasses=[Cat, Dog])
    store.documents.register(Gadget, soft_deleted=True)
    odd = 'tab\t "quote" back\\slash \\N {a,b} \n ü'
    rich = Rich(text=odd, day=date(2026, 2, 28), tags=[odd, "", "NULL"], level=Level.HIGH, content=b"\0\\x\xff")
    plain, cat, dog = Rich(text=""), Cat(lives=7), Dog(tricks=2)
    assert await store.bulk_insert([rich, cat, Gadget(id="g"), dog, plain], mode) == 5
    assert sorted(await everything(store, Rich), key=lambda each: each.text) == [plain, rich]
    assert await everything(store, Cat) == [cat]
    assert await everything(store, Dog) == [dog]
    assert await everything(store, Gadget) == [Gadget(id="g")]
    async with store.query_session() as session:
        assert await session.query_sql(Rich, t"where d.text = {odd} and d.level = 2") == [rich]

    # The rows are the same as those that a session writes.
    async with await psycopg.AsyncConnection.connect(marten_databases.empty()) as connection:

        async def rows() -> list[list[tuple[Any, ...]]]:
            queries = [
                sql.SQL("select to_jsonb(t) - 'mt_version' - 'mt_last_modified' from {} t order by id").format(
                    sql.Identifier(store.options.schema, table)
                )
                for table in ("mt_doc_rich", "mt_doc_animal", "mt_doc_gadget")
            ]
            return [await (await connection.execute(query)).fetchall() for query in queries]

        copied = await rows()
        async with store.lightweight_session() as session:
            session.store(rich, cat, dog, plain, Gadget(id="g"))
            await session.save_changes()
        assert await rows() == copied


async def test_overwriting_brings_back_what_was_deleted(store: DocumentStore) -> None:
    store.documents.register(Gadget, soft_deleted=True)
    await store.bulk_insert([Gadget(id="g")])
    async with store.lightweight_session() as session:
        session.delete(Gadget, "g")
        await session.save_changes()
    assert await everything(store, Gadget) == []
    await store.bulk_insert([Gadget(id="g", kind="new")], BulkInsertMode.OVERWRITE_EXISTING)
    assert await everything(store, Gadget) == [Gadget(id="g", kind="new")]


class Room(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    house: UUID


class House(BaseModel):
    id: UUID = Field(default_factory=uuid4)


async def test_foreign_keys_and_unique_indexes(store: DocumentStore) -> None:
    store.documents.register(House)
    store.documents.register(Room, foreign_keys=[ForeignKey("house", House)], indexes=[Index("house", unique=True)])
    house = House()
    assert await store.bulk_insert([Room(house=house.id), house]) == 2
    for mode in BulkInsertMode:
        with pytest.raises(DocumentAlreadyExistsError, match="unique index"):
            await store.bulk_insert([Room(house=house.id)], mode)


@pytest.mark.baseline(
    f"{BULK}.load_enlist_transaction",
    f"{BULK}.load_enlist_transaction_no_commit",
    f"{BULK}.can_bulk_insert_mixed_list_of_objects_enlist_transaction",
    "DocumentDbTests.bulk_loading_Tests.load_enlist_transaction_async",
    "DocumentDbTests.bulk_loading_Tests.load_enlist_transaction_async_no_commit",
    "DocumentDbTests.bulk_loading_Tests.can_bulk_insert_mixed_list_of_objects_enlist_transaction_async",
)
@EVERY
async def test_a_transaction_of_your_own(
    store: DocumentStore, marten_databases: MartenDatabases, mode: BulkInsertMode
) -> None:
    kept, lost = Widget(name="kept"), Widget(name="lost")
    async with await psycopg.AsyncConnection.connect(marten_databases.empty()) as connection:
        await store.bulk_insert([lost], mode, connection=connection)
        await connection.rollback()
        await store.bulk_insert([kept], mode, connection=connection)
        await store.bulk_insert(
            [Widget(id=kept.id), Widget(name="too")], BulkInsertMode.IGNORE_DUPLICATES, connection=connection
        )
        with pytest.raises(DocumentAlreadyExistsError):
            await store.bulk_insert([kept], connection=connection)
        assert await everything(store, Widget) == []
        await connection.commit()
    assert {widget.name for widget in await everything(store, Widget)} == {"kept", "too"}


async def test_nothing_is_stored_if_the_documents_fail(store: DocumentStore) -> None:
    def widgets() -> Iterator[Widget]:
        for _ in range(1500):
            yield Widget()
        raise RuntimeError("the file is broken")

    with pytest.raises(RuntimeError, match="broken"):
        await store.bulk_insert(widgets())
    assert await everything(store, Widget) == []
