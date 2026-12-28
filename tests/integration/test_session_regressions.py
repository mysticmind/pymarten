"""What sessions and batches return, and what they refuse. From ``DocumentDbTests``."""

import json
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime, timedelta
from typing import Any, override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, Field
from sqlalchemy import func

from pymarten import (
    AutoCreate,
    BinaryData,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Index,
    NewStream,
    NoDocumentError,
    Query,
    QuerySession,
    SessionListener,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    TenantIdStyle,
    applies,
    fields,
)
from tests.database import MartenDatabases

LISTENERS = "DocumentDbTests.Using_Local_DocumentSessionListener_Tests"
JSON = "DocumentDbTests.document_session_find_json_async_Tests"
UNSAVED = "DocumentDbTests.not_tracked_document_session_load_not_yet_persisted_document_Tests"


class Issue(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    title: str = ""
    tags: list[str] | None = None


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    born: datetime = datetime(2000, 1, 1, tzinfo=UTC)


class Admin(User):
    pass


class Number(BaseModel):
    id: int


class Revised(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    value: str = ""
    version: int = 0


u, n = fields(User), fields(Number)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"sessions_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(User, subclasses=[Admin], duplicated=["born"])
        store.documents.register(Revised, concurrency=Concurrency.REVISIONS)
        yield store


@pytest.fixture
async def session(store: DocumentStore) -> AsyncIterator[DocumentSession]:
    async with store.lightweight_session() as session:
        yield session


@pytest.mark.baseline(
    f"{JSON}.when_find_then_a_json_should_be_returned",
    f"{JSON}.when_find_then_a_null_should_be_returned",
    "DocumentDbTests.get_raw_json_Tests.when_get_json_then_raw_json_should_be_returned_async",
)
async def test_json_of_one_document(session: DocumentSession) -> None:
    issue = Issue(title="Issue 2")
    session.store(issue)
    await session.save_changes()
    text = await session.load_json(Issue, issue.id)
    assert text is not None
    assert json.loads(text) == {"Id": str(issue.id), "Title": "Issue 2", "Tags": None}
    assert await session.load_json(Issue, uuid4()) is None
    title = fields(Issue).title
    assert json.loads(await session.query(Issue).where(title == "Issue 2").json().one()) == json.loads(text)


@pytest.mark.baseline(
    f"{UNSAVED}.then_a_new_document_should_be_returned",
    f"{UNSAVED}.given_document_is_already_added_then_a_new_document_should_be_returned",
    f"{UNSAVED}.given_document_with_same_id_is_already_added_then_exception_should_occur",
    "DocumentDbTests.document_session_load_already_loaded_document_Tests.when_loading_then_a_different_document_should_be_returned",
    "DocumentDbTests.document_session_load_already_loaded_document_Tests.when_loading_then_a_different_document_should_be_returned_async",
)
async def test_a_lightweight_session_keeps_no_documents(session: DocumentSession) -> None:
    user = User(name="Tim")
    session.store(user)
    session.store(user)
    assert await session.load(User, user.id) is None
    await session.save_changes()
    first, second = await session.load(User, user.id), await session.load(User, user.id)
    assert first == second == user
    assert len({id(user), id(first), id(second)}) == 3


@pytest.mark.baseline(
    "DocumentDbTests.streaming_json_results.first_async_throws_when_none_returned",
    "DocumentDbTests.streaming_json_results.first_throws_when_none_returned",
    "DocumentDbTests.compiled_json_queries_on_a_new_table.streaming_many_documents_finds_none_instead_of_failing",
    "DocumentDbTests.compiled_json_queries_on_a_new_table.streaming_one_document_finds_nothing_instead_of_failing",
)
async def test_json_of_nothing(session: DocumentSession) -> None:
    """Also if there is no table yet."""
    found = session.query(Issue).where(fields(Issue).title == "nothing").json()
    assert json.loads(await found.to_text()) == []
    assert b"".join([part async for part in found.stream()]) == b"[]"
    assert await found.first() is None
    assert await found.one_or_none() is None
    with pytest.raises(NoDocumentError):
        await found.one()


@pytest.mark.baseline(
    "DocumentDbTests.batched_querying_with_aggregate_functions.can_run_aggregate_functions",
    "DocumentDbTests.batched_querying_acceptance_Tests.can_use_select_transformations_to_another_type_in_batch",
)
async def test_batches(session: DocumentSession) -> None:
    class Name(BaseModel):
        name: str

    session.store(*(Number(id=each) for each in (1, 3, 5, 6)), *(User(name=name) for name in ("b", "a", "c")))
    await session.save_changes()
    numbers = session.query(Number)
    names = session.query(User).order_by(u.name).select_as(Name, name=u.name)
    smallest, largest, total, average = await session.batch(
        numbers.min(n.id), numbers.max(n.id), numbers.sum(n.id), numbers.average(n.id)
    )
    assert (smallest, largest, total, float(average or 0)) == (1, 6, 15, 3.75)
    every, first, nobody = await session.batch(names.to_list(), names.first(), names.where(u.name == "x").first())
    assert every == [Name(name="a"), Name(name="b"), Name(name="c")]
    assert (first, nobody) == (Name(name="a"), None)


@pytest.mark.baseline(
    "DocumentDbTests.TruncateTableTests.truncate_by_document",
    "DocumentDbTests.Bug_1484_store_overloads_Tests.persist_mutliple_entites_as_enumerable_and_count",
)
async def test_many_documents_come_and_go(store: DocumentStore, session: DocumentSession) -> None:
    session.store(*[Admin(name="a"), Admin(name="b")])
    await session.save_changes()
    assert await session.query(Admin).count() == 2
    await store.clean.delete_documents(User)
    assert await session.query(Admin).count() == 0


@pytest.mark.baseline(
    "DocumentDbTests.document_identity_shared_store_regressions.try_to_loadmany_a_guid_identified_type_with_wrong_type_async"
)
@pytest.mark.parametrize("load", [lambda s: s.load(User, 111), lambda s: s.load_many(User, [111, 222])])
async def test_ids_of_the_wrong_type(session: DocumentSession, load: Callable[[Any], Any]) -> None:
    with pytest.raises((TypeError, ConfigurationError)):
        await load(session)


@pytest.mark.baseline("DocumentDbTests.DocumentSession_disposal_locking.throw_disposed_ex_after_disposed")
@pytest.mark.parametrize("kind", ["query", "lightweight", "identity", "dirty_tracked"])
async def test_a_closed_session(store: DocumentStore, kind: str) -> None:
    opened: Callable[[], AbstractAsyncContextManager[Any]] = getattr(store, f"{kind}_session")
    async with opened() as session:
        assert await session.load(User, uuid4()) is None
        query = session.query(User)
    for use in (lambda: session.load(User, uuid4()), query.to_list, lambda: session.events.fetch_stream(uuid4())):
        with pytest.raises(ConfigurationError, match="this session is closed"):
            await use()


@pytest.mark.baseline(
    "DocumentDbTests.duplicated_field_regressions.cannot_query_on_duplicated_datetime_field",
    "DocumentDbTests.querying_shared_store_regressions.can_query_against_DateTime",
    "DocumentDbTests.querying_shared_store_regressions.can_query_against_DateTimeOffset",
)
async def test_times_in_columns(session: DocumentSession) -> None:
    now = datetime.now(UTC)
    session.store(*(User(name=f"{days}", born=now - timedelta(days=days)) for days in (1, 3, 5)))
    await session.save_changes()
    query = session.query(User)
    assert await query.min(u.born) == now - timedelta(days=5)
    assert await query.where(u.born == now - timedelta(days=3)).select(u.name).to_list() == ["3"]
    assert await query.where(u.born > now - timedelta(days=4)).max(u.born) == now - timedelta(days=1)


@pytest.mark.baseline("DocumentDbTests.Bug_5788_store_honours_numeric_revision.store_objects_follows_the_same_rule")
async def test_a_stale_revision_among_others(session: DocumentSession) -> None:
    document = Revised(value="new")
    session.store(document)
    await session.save_changes()
    session.store(User(name="a"), Revised(id=document.id, value="stale", version=1))
    with pytest.raises(ConcurrencyError):
        await session.save_changes()
    found = await session.load(Revised, document.id)
    assert found is not None
    assert (found.value, found.version) == ("new", 1)


@pytest.mark.baseline(
    "DocumentDbTests.query_through_mixed_population_multi_tenanted.query_tenanted_data_with_any_tenant_predicate"
)
async def test_documents_of_any_tenant(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"any_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(User, subclasses=[Admin])
        for tenant in ("one", "two"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(Admin(name=tenant), User(name=tenant))
                await session.save_changes()
        async with store.query_session(tenant="one") as query:
            admins = query.query(Admin).order_by(u.name).select(u.name)
            assert await admins.to_list() == ["one"]
            assert await admins.for_all_tenants().to_list() == ["one", "two"]
            assert await admins.for_all_tenants().where(func.lower(u.name) == "two").to_list() == ["two"]


async def test_index_names_that_are_too_long(marten_databases: MartenDatabases) -> None:
    """.NET refuses those that are given. Here they are shortened, as .NET shortens the names that it makes itself."""
    options = StoreOptions(schema=f"long_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store, store.query_session() as session:
        store.documents.register(User, indexes=[Index("name", name="index_" * 12), Index("born", name="index_" * 13)])
        assert await session.query(User).to_list() == []
        assert (await store.storage.create_migration()).update_sql == ""


class Listener(SessionListener):
    def __init__(self) -> None:
        self.added: list[BaseModel] = []

    @override
    def document_added(self, document: BaseModel) -> None:
        self.added.append(document)


@pytest.mark.baseline(
    f"{LISTENERS}.call_listener_events_on_document_store",
    f"{LISTENERS}.call_listener_events_on_document_store_objects",
)
async def test_several_listeners_of_a_store(marten_databases: MartenDatabases) -> None:
    listeners = Listener(), Listener()
    options = StoreOptions(schema=f"heard_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, listeners=listeners)
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        documents = [User(name="a"), Issue(title="b")]
        session.store(*documents)
        assert [each.added for each in listeners] == [documents, documents]


class Opened(BaseModel):
    title: str = ""


@pytest.mark.baseline("DocumentDbTests.ejecting_all_pending_changes.will_clear_all_event_operations")
async def test_ejecting_events(store: DocumentStore, session: DocumentSession) -> None:
    kept, started, appended = uuid4(), uuid4(), uuid4()
    session.events.append(kept, Opened(title="before"))
    await session.save_changes()
    session.events.start_stream(started, Opened())
    session.events.append(appended, Opened())
    session.events.append(kept, Opened())
    assert len(session.pending_streams) == 3
    session.eject_all_pending_changes()
    assert not [*session.pending_streams]
    session.events.append(kept, Opened(title="after"))
    await session.save_changes()
    async with store.query_session() as query:
        assert await query.events.fetch_stream(started) == await query.events.fetch_stream(appended) == []
        assert [event.data for event in await query.events.fetch_stream(kept)] == [
            Opened(title="before"),
            Opened(title="after"),
        ]


class StoredFile(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    content: BinaryData = None


def files_named(session: QuerySession, name: str) -> Query[StoredFile]:
    return session.query(StoredFile).where(fields(StoredFile).name == name)


@pytest.mark.baseline(
    "DocumentDbTests.binary_documents.compiled_queries_carry_the_payload",
    "DocumentDbTests.streaming_json_results.streaming_compiled_query_list_to_JSON",
)
async def test_queries_from_functions(session: DocumentSession) -> None:
    session.store(StoredFile(name="a", content=b"\x00bytes"), StoredFile(name="b"))
    await session.save_changes()
    assert (await files_named(session, "a").one()).content == b"\x00bytes"
    [document] = json.loads(await files_named(session, "b").json().to_text())
    assert document["Name"] == "b"


class Ledger(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def open(self, _: Opened) -> None:
        self.count += 1


@pytest.mark.baseline(
    "DocumentDbTests.tenant_id_style_on_admin_operations.rebuild_single_stream_by_guid_uses_the_corrected_tenant_id"
)
async def test_rebuilding_for_a_tenant_in_another_case(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"cased_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        tenant_id_style=TenantIdStyle.FORCE_UPPER_CASE,
    )
    stream = uuid4()
    store = DocumentStore(marten_databases.empty(), options)
    store.projections.snapshot(Ledger, SnapshotLifecycle.ASYNC)
    async with store:
        await store.bulk_insert_streams([NewStream(id=stream, events=[Opened(), Opened()])], tenant="acme")
        await store.rebuild_single_stream(Ledger, stream, tenant="Acme")
        async with store.query_session(tenant="aCME") as session:
            assert session.tenant_id == "ACME"
            assert await session.load(Ledger, stream) == Ledger(id=stream, count=2)
