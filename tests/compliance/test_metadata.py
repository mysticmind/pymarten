"""Metadata of documents. Ports ``DocumentMetadataCompliance``, and what Marten's attributes for fields do."""

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentMetadata,
    DocumentStore,
    Index,
    Metadata,
    Query,
    SchemaMismatchError,
    StoreOptions,
    TenancyStyle,
)
from tests.compliance.widgets import Widget, persist
from tests.database import MartenDatabases
from tests.loose import fields


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DocumentMetadataCompliance.{name}" for name in names))


class Note(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    text: str = ""
    last_modified: Annotated[datetime | None, Metadata.LAST_MODIFIED] = None
    created_on: Annotated[datetime | None, Metadata.CREATED_AT] = None
    correlation_id: Annotated[str | None, Metadata.CORRELATION_ID] = None
    causation: Annotated[str, Metadata.CAUSATION_ID] = "none"
    last_modified_by: Annotated[str, Metadata.LAST_MODIFIED_BY] | None = None
    headers: Annotated[dict[str, Any], Metadata.HEADERS] = Field(default_factory=dict)


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str


n = fields(Note)


@pytest.fixture
async def store(documents: DocumentStore) -> DocumentStore:
    documents.documents.register(User, metadata=[Metadata.CREATED_AT])
    return documents


async def save(
    store: DocumentStore,
    note: Note,
    correlation: str | None = None,
    causation: str | None = None,
    by: str | None = None,
) -> Note:
    async with store.lightweight_session() as session:
        session.metadata.correlation_id = correlation or None
        session.metadata.causation_id = causation or None
        session.metadata.last_modified_by = by or None
        session.store(note)
        await session.save_changes()
    return await load(store, note.id)


async def load(store: DocumentStore, note_id: UUID) -> Note:
    async with store.query_session() as session:
        note = await session.load(Note, note_id)
    assert note is not None
    return note


def is_recent(moment: datetime | None) -> bool:
    return moment is not None and abs(datetime.now(UTC) - moment) < timedelta(minutes=1)


@ports("a_tracked_document_carries_the_sessions_metadata", "mapped_tracking_metadata_is_read_onto_the_document")
async def test_tracked(store: DocumentStore) -> None:
    loaded = await save(store, Note(text="mapped"), "The Correlation", "The Cause", "Last Person")
    async with store.query_session() as session:
        queried = await session.query(Note).where(n.id == loaded.id).one()
    for note in (loaded, queried):
        assert (note.correlation_id, note.causation, note.last_modified_by) == (
            "The Correlation",
            "The Cause",
            "Last Person",
        )


@ports(
    "the_session_wins_over_values_already_on_the_document",
    "values_on_the_document_do_not_override_the_mapped_metadata",
)
async def test_values_of_the_document_are_ignored(store: DocumentStore) -> None:
    long_ago = datetime(2020, 1, 1, tzinfo=UTC)
    note = Note(
        correlation_id="mine", causation="mine", last_modified_by="mine", created_on=long_ago, last_modified=long_ago
    )
    loaded = await save(store, note, "correlation-2", "causation-2", "bob")
    assert (loaded.correlation_id, loaded.causation, loaded.last_modified_by) == ("correlation-2", "causation-2", "bob")
    assert is_recent(loaded.created_on)
    assert is_recent(loaded.last_modified)
    # Nothing recorded: what the document says does not count either.
    loaded = await save(store, note)
    assert (loaded.correlation_id, loaded.causation, loaded.last_modified_by) == (None, "none", None)


async def test_a_saved_document_shows_its_metadata(store: DocumentStore) -> None:
    note = Note(correlation_id="mine")
    await save(store, note, by="alice")
    assert (note.correlation_id, note.last_modified_by) == (None, "alice")


@ports("each_save_restamps_the_tracking_metadata", "each_save_restamps_the_mapped_tracking_metadata")
async def test_each_save(store: DocumentStore) -> None:
    edited = await save(store, Note(text="first"), "correlation-a", "causation-a", "alice")
    edited.text = "second"
    loaded = await save(store, edited, "correlation-b", "causation-b", "bob")
    assert (loaded.text, loaded.correlation_id) == ("second", "correlation-b")
    assert (loaded.causation, loaded.last_modified_by) == ("causation-b", "bob")


@ports(
    "mapped_last_modified_is_read_onto_the_document_and_moves_forward",
    "mapped_created_is_read_onto_the_document_and_never_moves",
)
async def test_moments(store: DocumentStore) -> None:
    first = await save(store, Note(text="first"))
    assert is_recent(first.last_modified)
    assert is_recent(first.created_on)
    assert first.created_on is not None
    assert first.created_on.tzinfo is UTC
    second = await save(store, first.model_copy(update={"text": "second"}))
    assert second.created_on == first.created_on
    assert second.last_modified is not None
    assert first.last_modified is not None
    assert second.last_modified > first.last_modified


@ports("created_does_not_move_on_an_update", "last_modified_moves_forward_on_an_update")
async def test_metadata_for(store: DocumentStore) -> None:
    store.documents.register(Widget, metadata=[Metadata.CREATED_AT])
    widget = Widget(name="original")

    async def metadata() -> DocumentMetadata:
        await persist(store, widget)
        async with store.query_session() as session:
            found = await session.metadata_for(widget)
        assert found is not None
        return found

    before, after = await metadata(), await metadata()
    assert before.created_at is not None
    assert after.created_at == before.created_at
    assert before.last_modified is not None
    assert after.last_modified is not None
    assert after.last_modified > before.last_modified


@ports("mapped_headers_carry_the_sessions_headers", "a_session_header_reads_back_through_the_metadata_context")
async def test_headers(store: DocumentStore) -> None:
    note, other = Note(text="headed"), Note(text="other")
    async with store.lightweight_session() as session:
        assert not session.metadata.headers
        session.metadata.headers |= {"name": "Jeremy", "hour": 5}
        assert session.metadata.headers["hour"] == 5
        session.store(note)
        await session.save_changes()
    assert (await load(store, note.id)).headers == {"name": "Jeremy", "hour": 5}
    assert (await save(store, other)).headers == {}
    async with store.query_session() as session:
        assert await session.query(Note).where(n.headers["name"] == "Jeremy").select(n.id).to_list() == [note.id]
        for condition in (n.headers["hour"] == 5, n.headers["hour"] > 4, n.headers["hour"].in_([4, 5])):
            assert await session.query(Note).where(condition).select(n.id).to_list() == [note.id]
        assert not await session.query(Note).where(n.headers["hour"] == 6).exists()
        assert await session.query(Note).where(n.headers.has_key("hour")).select(n.headers).to_list() == [
            {"name": "Jeremy", "hour": 5}
        ]


async def names(
    store: DocumentStore, condition: Callable[[Query[User]], Query[User]], besides: str | None = None
) -> list[str]:
    u = fields(User)
    async with store.query_session() as session:
        query = condition(session.query(User)).where(u.name != (besides or "")).order_by(u.name)
        return await query.select(u.name).to_list()


async def stamps(store: DocumentStore, user: User) -> tuple[datetime, datetime]:
    async with store.query_session() as session:
        found = await session.metadata_for(user)
    assert found is not None
    assert found.last_modified is not None
    assert found.created_at is not None
    return found.last_modified, found.created_at


@pytest.fixture
def users() -> list[User]:
    return [User(name=name) for name in ("foo", "bar", "baz", "jack")]


@ports("modified_since_finds_the_documents_written_after_the_instant")
async def test_modified_since(store: DocumentStore, users: list[User]) -> None:
    await persist(store, *users)
    epoch, _ = await stamps(store, users[3])
    await persist(store, *users[2:])
    assert await names(store, lambda query: query.modified_since(epoch)) == ["baz", "jack"]
    assert await names(store, lambda query: query.modified_since(epoch), "baz") == ["jack"]


@ports("modified_before_finds_the_documents_last_written_before_the_instant")
async def test_modified_before(store: DocumentStore, users: list[User]) -> None:
    await persist(store, *users)
    await persist(store, *users[2:])
    epoch, _ = await stamps(store, users[3])
    assert await names(store, lambda query: query.modified_before(epoch)) == ["bar", "foo"]
    assert await names(store, lambda query: query.modified_before(epoch), "bar") == ["foo"]


@ports("created_since_finds_the_documents_created_after_the_instant")
async def test_created_since(store: DocumentStore, users: list[User]) -> None:
    await persist(store, *users[:2])
    _, created = await stamps(store, users[1])
    await persist(store, *users[2:])
    assert await names(store, lambda query: query.created_since(created)) == ["baz", "jack"]
    assert await names(store, lambda query: query.created_since(created), "baz") == ["jack"]


@ports("created_before_finds_the_documents_created_before_the_instant")
async def test_created_before(store: DocumentStore, users: list[User]) -> None:
    await persist(store, *users[:2])
    await persist(store, *users[2:])
    _, created = await stamps(store, users[3])
    await persist(store, users[0])  # An update does not change when it was created.
    assert await names(store, lambda query: query.created_before(created)) == ["bar", "foo"]
    assert await names(store, lambda query: query.created_before(created), "bar") == ["foo"]


async def test_only_what_was_asked_for(store: DocumentStore) -> None:
    await persist(store, User(name="foo"), Widget())
    async with store.query_session() as session:
        assert (await stamps(store, await session.query(User).one()))[1]
        with pytest.raises(ConfigurationError, match="does not record when"):
            session.query(Widget).created_since(datetime.now(UTC))


async def test_queries_use_the_columns(store: DocumentStore) -> None:
    before = datetime.now(UTC)
    first = await save(store, Note(text="a", last_modified_by="not me"), by="alice")
    await asyncio.sleep(0.01)
    second = await save(store, Note(text="b"), by="bob")
    assert first.created_on is not None
    assert second.created_on is not None
    async with store.query_session() as session:
        notes = session.query(Note)
        assert await notes.where(n.last_modified_by == "alice").select(n.text).to_list() == ["a"]
        assert await notes.where(n.last_modified_by.startswith("bo")).select(n.text).to_list() == ["b"]
        assert await notes.order_by(n.created_on.desc()).select(n.text).to_list() == ["b", "a"]
        assert await notes.where(n.created_on > first.created_on).select(n.text).to_list() == ["b"]
        assert await notes.where(n.created_on.year == before.year, n.text == "a").count() in (0, 1)
        found = await notes.order_by(n.text).select(n.created_on.hour, n.created_on.minute).to_list()
        assert found == [(note.created_on.hour, note.created_on.minute) for note in (first, second) if note.created_on]
        other = fields(Note, alias="other")
        pairs = notes.join(other, n.last_modified_by != other.last_modified_by)
        assert await pairs.order_by(n.text).select(other.last_modified_by).to_list() == ["bob", "alice"]


async def test_an_index_is_on_the_column(store: DocumentStore) -> None:
    store.documents.register(Note, indexes=[Index("last_modified_by")])
    await save(store, Note())
    await persist(store, User(name="foo"))
    await store.storage.assert_database_matches_configuration()


class Animal(BaseModel):
    id: str
    kind: Annotated[str | None, Metadata.STORED_TYPE] = None


class Dog(Animal):
    owner: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None


class Task(BaseModel):
    id: str
    tenant: Annotated[str, Metadata.TENANT_ID] = ""
    is_deleted: Annotated[bool, Metadata.DELETED] = False
    ended: Annotated[datetime | None, Metadata.DELETED_AT] = None
    changed: Annotated[datetime | None, Metadata.LAST_MODIFIED] = None
    version: int = 0


async def test_other_metadata(store: DocumentStore) -> None:
    store.documents.register(Animal, subclasses=[Dog])
    store.documents.register(Task, tenancy=TenancyStyle.CONJOINED, soft_deleted=True, concurrency=Concurrency.REVISIONS)
    async with store.lightweight_session(tenant="acme") as session:
        session.metadata.last_modified_by = "alice"
        session.store(Animal(id="cat"), Dog(id="dog"), Task(id="task"))
        await session.save_changes()
        assert await session.load(Animal, "cat") == Animal(id="cat", kind="BASE")
        assert await session.load(Animal, "dog") == Dog(id="dog", kind="dog", owner="alice")
        session.delete(Task, "task")
        await session.save_changes()
        task = await session.load(Task, "task")
    assert task is not None
    assert (task.tenant, task.is_deleted, task.version) == ("acme", True, 1)
    assert is_recent(task.ended)


class WrongType(BaseModel):
    id: UUID
    created: Annotated[str, Metadata.CREATED_AT]


class Deletable(BaseModel):
    id: UUID
    gone: Annotated[bool, Metadata.DELETED] = False


class Twice(BaseModel):
    id: UUID


class First(Twice):
    who: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None


class Second(Twice):
    who: Annotated[str | None, Metadata.CORRELATION_ID] = None


@pytest.mark.parametrize(
    ("model", "settings", "problem"),
    [
        (WrongType, {}, "WrongType.created must be of type datetime"),
        (Deletable, {}, "Deletable has no DELETED for gone"),
        (Task, {"soft_deleted": True}, "Task has no TENANT_ID for tenant"),
        (Animal, {}, "Animal has no STORED_TYPE for kind"),
        (Twice, {"subclasses": [First, Second]}, "who of Second is other metadata in another class"),
        (Note, {"duplicated": ["causation"]}, "Note.causation has a column already"),
        (Widget, {"metadata": [Metadata.DELETED]}, "DELETED cannot be chosen"),
    ],
)
def test_mistakes(model: type[BaseModel], settings: dict[str, Any], problem: str) -> None:
    store = DocumentStore("", StoreOptions())
    with pytest.raises(ConfigurationError, match=problem):
        store.documents.register(model, **settings)


@pytest.fixture
async def unchangeable(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    """A store whose tables were made for other settings."""
    conninfo = marten_databases.empty()
    options = StoreOptions(schema=f"documents_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)

    class Note(BaseModel):
        id: UUID = Field(default_factory=uuid4)

    async with DocumentStore(conninfo, options) as store:
        await persist(store, Note())
    async with DocumentStore(conninfo, StoreOptions(schema=options.schema)) as store:
        yield store


async def test_a_missing_column_is_an_error(unchangeable: DocumentStore) -> None:
    unchangeable.documents.register(Note, alias="note")
    async with unchangeable.query_session() as session:
        with pytest.raises(SchemaMismatchError, match="it has no column causation_id, correlation_id, headers"):
            await session.query(Note).to_list()
