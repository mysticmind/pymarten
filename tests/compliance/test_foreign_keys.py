"""Ports ``DocumentForeignKeyCompliance``."""

from collections.abc import AsyncIterator
from itertools import permutations
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.errors import ForeignKeyViolation
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    CascadeAction,
    ConfigurationError,
    DocumentStore,
    ForeignKey,
    StoreOptions,
    TenancyStyle,
)
from tests.compliance.widgets import persist
from tests.database import MartenDatabases
from tests.loose import fields


def compliance(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DocumentForeignKeyCompliance.{name}" for name in names))


class Author(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""


class Issue(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    author_id: UUID | None = None


class Comment(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    author_id: UUID | None = None


class Profile(BaseModel):
    id: UUID


class Board(BaseModel):
    id: UUID = Field(default_factory=uuid4)


class Card(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    author_id: UUID
    board_id: UUID


class TaskCard(Card):
    task: str


class NoteCard(Card):
    note: str


class Invoice(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    customer_code: int | None = None


class Node(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    parent_id: UUID | None = None


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.new(options), options) as store:
        register = store.documents.register
        register(Issue, foreign_keys=[ForeignKey("author_id", Author)])
        register(Comment, foreign_keys=[ForeignKey("author_id", Author, on_delete=CascadeAction.CASCADE)])
        register(Profile, foreign_keys=[ForeignKey("id", Author, on_delete=CascadeAction.CASCADE)])
        keys = [ForeignKey("author_id", Author), ForeignKey("board_id", Board)]
        register(Card, foreign_keys=keys, subclasses=[TaskCard, NoteCard])
        register(Invoice, foreign_keys=[ForeignKey("customer_code", "customers.code")])
        register(Node, foreign_keys=[ForeignKey("parent_id", Node)])
        yield store


async def load(store: DocumentStore, *documents: Any) -> list[Any]:  # noqa: ANN401
    async with store.query_session() as session:
        return [await session.load(type(document), document.id) for document in documents]


@compliance(
    "a_document_with_no_reference_is_unconstrained",
    "a_reference_to_an_existing_document_is_accepted",
    "a_reference_to_a_missing_document_is_refused",
    "a_reference_can_move_to_another_existing_document",
    "a_reference_can_be_cleared",
    "moving_a_reference_to_a_missing_document_is_refused",
    "deleting_the_referencing_document_leaves_the_referenced_one",
    "deleting_a_referenced_document_is_refused_by_default",
    "deleting_a_referenced_document_cascades_when_the_key_says_so",
)
async def test_references(store: DocumentStore) -> None:
    first, second = Author(name="first"), Author(name="second")
    issue, free = Issue(author_id=first.id), Issue()
    await persist(store, issue, free, first, second)
    assert await load(store, issue, free) == [issue, free]

    lost = Issue(author_id=uuid4())
    async with store.lightweight_session() as session:
        session.insert(lost)
        with pytest.raises(ForeignKeyViolation):
            await session.save_changes()
    async with store.lightweight_session() as session:
        session.update(Issue(id=issue.id, author_id=uuid4()))
        with pytest.raises(ForeignKeyViolation):
            await session.save_changes()
    assert await load(store, lost, issue) == [None, issue]

    issue.author_id = second.id
    await persist(store, issue)
    async with store.lightweight_session() as session:
        session.delete(second)
        with pytest.raises(ForeignKeyViolation):
            await session.save_changes()
    assert await load(store, issue, second) == [issue, second]
    issue.author_id = None
    await persist(store, issue)
    async with store.lightweight_session() as session:
        session.delete(issue)
        await session.save_changes()
    assert await load(store, issue, second) == [None, second]

    comment, anonymous = Comment(author_id=first.id), Comment()
    await persist(store, comment, anonymous)
    async with store.lightweight_session() as session:
        session.delete(first)
        await session.save_changes()
    assert await load(store, first, comment, anonymous) == [None, None, anonymous]


@compliance(
    "inserts_are_ordered_so_a_reference_never_precedes_its_document",
    "deletes_are_ordered_so_a_document_outlives_its_references",
    "sub_classes_referencing_two_documents_are_written_after_both",
)
@pytest.mark.baseline(
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.related_inserts_ordered_correctly",
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.related_upserts_ordered_correctly",
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.related_inserts_ordered_incorrectly",
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.related_inserts_on_subclass_fk_in_ordered_incorrectly",
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.related_inserts_on_subclass_fk_out_ordered_incorrectly",
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.related_deletes_ordered_correctly",
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.related_deletes_ordered_incorrectly",
)
async def test_order_of_changes(store: DocumentStore) -> None:
    author, board = Author(), Board()
    task = TaskCard(author_id=author.id, board_id=board.id, task="write")
    note = NoteCard(author_id=author.id, board_id=board.id, note="read")
    await load(store, author, task)
    for order in permutations([author, task, note, board]):
        await persist(store, *order)
        assert await load(store, task, note, author) == [task, note, author]
        async with store.lightweight_session() as session:
            for document in order:
                session.delete(document)
            await session.save_changes()
        assert await load(store, author, board, task, note) == [None] * 4


@pytest.mark.baseline(
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.related_deletes_and_related_upserts_ordered_incorrectly",
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.related_deletes_and_related_inserts_ordered_incorrectly",
    "DocumentDbTests.UnitOfWork_Operation_Ordering_Tests.upsert_followed_by_delete_should_order_correctly",
)
async def test_order_of_mixed_changes(store: DocumentStore) -> None:
    old, new = Author(), Author()
    issue = Issue(author_id=old.id)
    await persist(store, old, issue)
    async with store.lightweight_session() as session:
        # Only possible as: new author, issue, old author.
        session.delete(old)
        issue.author_id = new.id
        session.store(issue)
        session.store(new)
        await session.save_changes()
    assert await load(store, old, new, issue) == [None, new, issue]

    # Changes to one document stay in order, as do those with conditions.
    async with store.lightweight_session() as session:
        i = fields(Issue)
        session.delete(issue)
        again = Issue(id=issue.id, author_id=new.id)
        session.store(again)
        extra = Issue()
        session.store(extra)
        session.delete_where(Issue, i.author_id.is_(None))
        late = Issue()
        session.store(late, new)
        await session.save_changes()
    assert await load(store, again, extra, late) == [again, None, late]
    async with store.lightweight_session() as session:
        session.delete_where(Author, fields(Author).id == new.id)
        session.delete_where(Issue, i.author_id == new.id)
        await session.save_changes()
    assert await load(store, again, late, new) == [None, late, None]


async def test_references_to_the_same_type(store: DocumentStore) -> None:
    top = Node()
    middle = Node(parent_id=top.id)
    leaf = Node(parent_id=middle.id)
    # The order is up to the caller here, as in .NET.
    await persist(store, top, middle, leaf)
    async with store.lightweight_session() as session:
        for node in (leaf, middle, top):
            session.delete(node)
        await session.save_changes()
    assert await load(store, top, middle, leaf) == [None] * 3


@compliance("the_identity_can_be_the_foreign_key")
async def test_the_id_as_a_reference(store: DocumentStore) -> None:
    author = Author()
    profile = Profile(id=author.id)
    await persist(store, profile, author)
    assert await load(store, profile) == [profile]
    with pytest.raises(ForeignKeyViolation):
        await persist(store, Profile(id=uuid4()))
    async with store.lightweight_session() as session:
        session.delete(author)
        await session.save_changes()
    assert await load(store, profile) == [None]


@compliance("a_reference_to_an_existing_external_row_is_accepted", "a_reference_to_a_missing_external_row_is_refused")
async def test_references_to_other_tables(store: DocumentStore) -> None:
    async with await psycopg.AsyncConnection.connect(store._conninfo) as connection:
        await connection.execute("create table customers (code integer primary key)")
        await connection.execute("insert into customers values (1), (2)")
    invoice, lost = Invoice(customer_code=2), Invoice(customer_code=404)
    await persist(store, invoice)
    with pytest.raises(ForeignKeyViolation):
        await persist(store, lost)
    assert await load(store, invoice, lost) == [invoice, None]


@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_schema(marten_databases: MartenDatabases, tenancy: TenancyStyle) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=tenancy)
    conninfo = marten_databases.new(options)

    def new_store(*keys: ForeignKey, on_board: list[ForeignKey] | None = None) -> DocumentStore:
        store = DocumentStore(conninfo, options)
        store.documents.register(Issue, foreign_keys=keys)
        if on_board:
            store.documents.register(Author, foreign_keys=on_board)
        return store

    async def definitions() -> list[str]:
        async with await psycopg.AsyncConnection.connect(conninfo) as connection:
            cursor = await connection.execute(
                "select pg_get_constraintdef(oid) from pg_constraint where contype = 'f'"
                " and conrelid::regclass::text like 'mt_doc%' order by conname"
            )
            return [text for (text,) in await cursor.fetchall()]

    tenant = "tenant_id, " if tenancy is TenancyStyle.CONJOINED else ""
    key = f"FOREIGN KEY ({tenant}author_id) REFERENCES mt_doc_author({tenant}id)"
    plain, cascading = (
        ForeignKey("author_id", Author),
        ForeignKey("author_id", Author, on_delete=CascadeAction.SET_NULL, on_update=CascadeAction.CASCADE),
    )
    for store, expected in (
        (new_store(), []),
        (new_store(plain), [key]),
        (new_store(cascading), [f"{key} ON UPDATE CASCADE ON DELETE SET NULL"]),  # noqa: S608
        (new_store(ForeignKey("author_id", Author, name="Mine")), [key]),
        (new_store(), []),
        # Tables that refer to each other
        (
            new_store(plain, on_board=[ForeignKey("id", Issue)]),
            [f"FOREIGN KEY ({tenant}id) REFERENCES mt_doc_issue({tenant}id)", key],
        ),
    ):
        storage = store.storage
        script = await storage.to_database_script()
        assert script.count("FOREIGN KEY") == len(expected)
        await storage.apply_all_configured_changes_to_database()
        await storage.assert_database_matches_configuration()
        assert await definitions() == expected


async def test_mistakes(marten_databases: MartenDatabases) -> None:
    class Shared(BaseModel):
        id: UUID
        author_id: UUID
        name: str

    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    mistakes: list[tuple[str, list[ForeignKey]]] = [
        ("no field 'autor'", [ForeignKey("autor", Author)]),
        ("ids are of type uuid, not varchar", [ForeignKey("name", Author)]),
        ("ids are not unique", [ForeignKey("author_id", Board)]),
        ("the same name", [ForeignKey("author_id", Author), ForeignKey("author_id", Issue)]),
    ]

    async def register_and_use(store: DocumentStore, keys: list[ForeignKey]) -> None:
        store.documents.register(Shared, foreign_keys=keys)
        async with store.query_session() as session:
            await session.query(Shared).count()

    for problem, keys in mistakes:
        async with DocumentStore(marten_databases.new(options), options) as store:
            store.documents.register(Board, tenancy=TenancyStyle.CONJOINED)
            with pytest.raises(ConfigurationError, match=problem):
                await register_and_use(store, keys)
    with pytest.raises(ConfigurationError, match=r"schema\.table\.column"):
        ForeignKey("author_id", "authors")
