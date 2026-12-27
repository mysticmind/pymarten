"""Sessions that remember their documents."""

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from typing import override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, ConfigDict, Field

from pymarten import (
    AutoCreate,
    Concurrency,
    ConcurrencyError,
    ConfigurationError,
    DeletedDocument,
    DocumentSession,
    DocumentStore,
    Event,
    SessionListener,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
    fields,
)
from tests.database import MartenDatabases

MECHANICS = "DocumentDbTests.identity_map_mechanics"
QUERIES = "LinqTests.identity_map_mechanics"
DIRTY = "DocumentDbTests.dirty_tracked_sessions"
EJECTING = "DocumentDbTests.ejecting_documents"
PENDING = "DocumentDbTests.UnitOfWork_PendingChanges_Functionality_Tests"
KINDS = ("lightweight", "identity", "dirty_tracked")
TRACKING = KINDS[1:]


class User(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    first_name: str = ""
    last_name: str = ""
    tags: list[str] = []


class Admin(User):
    region: str = ""


class Target(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    number: int = 0


class FriendCount(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: UUID
    number: int


class Ticket(BaseModel):
    id: int = 0
    title: str = ""


class Ledger(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    owner: str = ""
    version: int = 0


class Page(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    text: str = ""
    etag: UUID | None = None


class Deposited(BaseModel):
    amount: int


class Account(BaseModel):
    id: UUID
    balance: int = 0

    @classmethod
    def create(cls, event: Event[Deposited]) -> Account:
        assert isinstance(event.stream_id, UUID)
        return cls(id=event.stream_id, balance=event.data.amount)

    @applies
    def on_deposited(self, event: Deposited) -> None:
        self.balance += event.amount


u = fields(User)
t = fields(Target)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"tracking_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Ledger, concurrency=Concurrency.REVISIONS)
        store.documents.register(Page, concurrency=Concurrency.OPTIMISTIC, version_field="etag")
        store.documents.register(User, subclasses=[Admin])
        yield store


def open_session(store: DocumentStore, kind: str) -> AbstractAsyncContextManager[DocumentSession]:
    session: AbstractAsyncContextManager[DocumentSession] = getattr(store, f"{kind}_session")()
    return session


async def save(store: DocumentStore, *documents: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.store(*documents)
        await session.save_changes()


async def stored[T: BaseModel](store: DocumentStore, document: T) -> T | None:
    async with store.query_session() as session:
        return await session.load(type(document), document.id)  # type: ignore[attr-defined]


@pytest.mark.baseline(
    f"{MECHANICS}.when_loading_then_the_document_should_be_returned",
    f"{MECHANICS}.when_loading_by_ids_then_the_same_document_should_be_returned",
    f"{MECHANICS}.then_a_document_can_be_added_with_then_specified_id",
)
@pytest.mark.parametrize("kind", KINDS)
async def test_the_same_object(store: DocumentStore, kind: str) -> None:
    user = User(first_name="Tim")
    async with open_session(store, kind) as session:
        assert await session.load(User, user.id) is None
        session.store(user)
        await session.save_changes()
    async with open_session(store, kind) as session:
        first = await session.load(User, user.id)
        assert first == user
        assert (await session.load(User, user.id) is first) == (kind != "lightweight")
        many = await session.load_many(User, [user.id, uuid4()])
        assert len(many) == 1
        assert (many[0] is first) == (kind != "lightweight")
        # Those of a batch are read at the same time.
        other = User()
        await save(store, other)
        a, b = await session.batch(session.load(User, other.id), session.load(User, other.id))
        assert (a is b) == (kind != "lightweight")


@pytest.mark.baseline(
    f"{MECHANICS}.finding_documents_in_map_but_not_yet_persisted",
    f"{MECHANICS}.finding_documents_in_map_but_not_yet_persisted_2",
    f"{MECHANICS}.given_document_with_same_id_is_already_added_then_exception_should_occur",
    f"{MECHANICS}.given_record_with_same_id_already_added_then_map_should_be_updated",
)
@pytest.mark.parametrize("kind", TRACKING)
async def test_documents_that_are_not_saved_yet(store: DocumentStore, kind: str) -> None:
    async with open_session(store, kind) as session:
        user = User(first_name="Tim")
        session.store(user)
        session.store(user)
        assert await session.load(User, user.id) is user
        for documents in ([User(id=user.id)], [twin := User(), twin.model_copy()]):
            with pytest.raises(ConfigurationError, match="already has another object for User"):
                session.store(*documents)
        assert session.pending_changes.updated == (user,)

        count = FriendCount(id=uuid4(), number=1)
        session.store(count)
        updated = count.model_copy(update={"number": 3})
        session.store(updated)
        assert await session.load(FriendCount, count.id) is updated
        await session.save_changes()
    assert await stored(store, count) == updated


@pytest.mark.baseline(
    f"{QUERIES}.single_runs_through_the_identity_map",
    f"{QUERIES}.first_runs_through_the_identity_map",
    f"{QUERIES}.query_runs_through_identity_map",
    f"{QUERIES}.single_runs_through_the_identity_map_async",
    f"{QUERIES}.first_runs_through_the_identity_map_async",
    f"{QUERIES}.query_runs_through_identity_map_async",
)
async def test_queries(store: DocumentStore) -> None:
    jeremy, jens, jeff, corey = (User(first_name=name) for name in ("Jeremy", "Jens", "Jeff", "Corey"))
    async with store.identity_session() as session:
        session.store(jeremy, jens, jeff, corey)
        await session.save_changes()
        query = session.query(User)
        assert await query.where(u.first_name == "Jeremy").one() is jeremy
        assert await query.where(u.first_name == "Corey").one_or_none() is corey
        by_name = query.where(u.first_name.startswith("J")).order_by(u.first_name)
        assert await by_name.first() is jeff
        found = await by_name.to_list()
        assert all(a is b for a, b in zip(found, [jeff, jens, jeremy], strict=True))
        [sql] = await session.query_sql(User, t"where d.data ->> 'FirstName' = 'Jens'")
        assert sql is jens


@pytest.mark.baseline(f"{MECHANICS}.opt_into_identity_map_with_lightweight_sessions")
async def test_the_same_object_for_one_type(store: DocumentStore) -> None:
    user, target = User(), Target()
    await save(store, user, target)
    async with store.lightweight_session() as session:
        session.use_identity_map_for(Target)
        assert await session.load(Target, target.id) is await session.load(Target, target.id)
        assert await session.load(User, user.id) is not await session.load(User, user.id)


@pytest.mark.baseline(
    f"{MECHANICS}.when_querying_and_modifying_multiple_documents_should_track_and_persist",
    f"{MECHANICS}.when_querying_and_modifying_multiple_documents_should_track_and_persist_dirty",
)
@pytest.mark.parametrize("kind", KINDS)
async def test_changing_what_a_query_found(store: DocumentStore, kind: str) -> None:
    async with open_session(store, kind) as session:
        for i in range(3):
            session.store(User(first_name="James", last_name=f"Worthy {i}"))
        await session.save_changes()
    async with open_session(store, kind) as session:
        for user in await session.query(User).where(u.first_name == "James").to_list():
            user.last_name += " - updated"
        await session.save_changes()
    async with store.identity_session() as session:
        names = await session.query(User).order_by(u.last_name).select(u.last_name).to_list()
    ending = " - updated" if kind == "dirty_tracked" else ""
    assert names == [f"Worthy {i}{ending}" for i in range(3)]


@pytest.mark.baseline(
    f"{DIRTY}.store_and_update_a_document",
    f"{DIRTY}.store_and_update_a_document_in_same_session",
    f"{DIRTY}.store_reload_and_update_a_document_in_same_dirty_tracked_session",
)
async def test_saving_changes_again_and_again(store: DocumentStore) -> None:
    user = User(first_name="James")
    async with store.dirty_tracked_session() as session:
        session.store(user)
        await session.save_changes()
        for name in ("Jens", "Tim", "Max"):
            loaded = await session.load(User, user.id)
            assert loaded is user
            loaded.first_name = name
            loaded.tags.append(name)
            await session.save_changes()
            assert session.pending_changes.updated == ()
    assert await stored(store, user) == User(id=user.id, first_name="Max", tags=["Jens", "Tim", "Max"])
    async with store.dirty_tracked_session() as session:
        loaded = await session.load(User, user.id)
        assert loaded
        loaded.first_name = "Hank"
        await session.save_changes()
    assert (await stored(store, user) or user).first_name == "Hank"


@pytest.mark.baseline(
    f"{DIRTY}.store_reload_update_and_delete_document_in_same_dirty_tracked_session",
    f"{DIRTY}.store_reload_update_and_delete_by_id_in_same_dirty_tracked_session",
)
@pytest.mark.parametrize("by_id", [False, True])
async def test_deleting_a_changed_document(store: DocumentStore, *, by_id: bool) -> None:
    user = User(first_name="James")
    async with store.dirty_tracked_session() as session:
        session.store(user)
        await session.save_changes()
        user.first_name = "Jens"
        if by_id:
            session.delete(User, user.id)
        else:
            session.delete(user)
        await session.save_changes()
        assert await session.load(User, user.id) is None
    assert await stored(store, user) is None


@pytest.mark.baseline(f"{DIRTY}.store_reload_delete_reload_and_update_document_in_same_dirty_tracked_session")
async def test_changing_a_document_after_deleting_it(store: DocumentStore) -> None:
    user = User(first_name="James")
    async with store.dirty_tracked_session() as session:
        session.store(user)
        await session.save_changes()
        session.delete(user)
        again = await session.load(User, user.id)
        assert again is not user
        assert again
        again.first_name = "Jens"
        await session.save_changes()
        # This one is really gone.
        session.delete(again)
        await session.load(User, user.id)
        await session.save_changes()
        assert await session.load(User, user.id) is None


@pytest.mark.baseline(
    f"{DIRTY}.store_reload_update_and_eject_document_in_same_dirty_tracked_session",
    f"{EJECTING}.demonstrate_eject",
    f"{EJECTING}.eject_a_document_clears_it_from_the_identity_map_regular",
    f"{EJECTING}.eject_a_document_clears_it_from_the_identity_map_dirty",
    f"{EJECTING}.eject_a_document_clears_it_from_the_unit_of_work_regular",
    f"{EJECTING}.eject_a_document_clears_it_from_the_unit_of_work_dirty",
    f"{EJECTING}.eject_a_document_clears_it_from_the_unit_of_work_lightweight",
)
@pytest.mark.parametrize("kind", KINDS)
async def test_ejecting(store: DocumentStore, kind: str) -> None:
    kept, ejected, changed = Target(), Target(), Target()
    await save(store, changed)
    async with open_session(store, kind) as session:
        session.store(kept, ejected)
        loaded = await session.load(Target, changed.id)
        assert loaded
        loaded.number = 5
        session.eject(loaded)
        session.eject(ejected)
        assert await session.load(Target, ejected.id) is None
        await session.save_changes()
        # It is as if the session had never seen it.
        session.store(Target(id=ejected.id))
        session.eject_all_pending_changes()
    async with store.query_session() as query:
        assert {d.id: d.number for d in await query.query(Target).to_list()} == {kept.id: 0, changed.id: 0}


@pytest.mark.baseline(
    f"{EJECTING}.eject_a_document_type_clears_it_from_the_identity_map_regular",
    f"{EJECTING}.eject_a_document_type_clears_it_from_the_identity_map_dirty",
    f"{EJECTING}.eject_a_document_type_clears_it_from_the_unit_of_work_regular",
    f"{EJECTING}.eject_a_document_type_clears_updates_from_the_unit_of_work_regular",
    f"{EJECTING}.eject_a_document_type_clears_it_from_the_unit_of_work_dirty",
    f"{EJECTING}.eject_a_document_type_clears_updates_from_the_unit_of_work_dirty",
    f"{EJECTING}.eject_a_document_type_clears_it_from_the_unit_of_work_lightweight",
    f"{EJECTING}.eject_a_document_type_clears_updates_from_the_unit_of_work_lightweight",
)
@pytest.mark.parametrize("kind", KINDS)
async def test_ejecting_a_type(store: DocumentStore, kind: str) -> None:
    targets, users, gone = [Target(number=1), Target(number=2)], [User(), User()], Target()
    await save(store, targets[1], users[1], gone)
    async with open_session(store, kind) as session:
        targets[1].number, users[1].first_name = 4, "Jens"
        session.insert(targets[0], users[0])
        session.update(targets[1], users[1])
        session.delete(gone)
        session.eject_all_of_type(Target)
        assert session.pending_changes.inserted == (users[0],)
        assert session.pending_changes.updated == (users[1],)
        assert await session.load(Target, targets[0].id) is None
        assert (await session.load(User, users[0].id) is users[0]) == (kind != "lightweight")
        await session.save_changes()
    async with store.query_session() as query:
        assert await query.query(Target).select(t.number).to_list() == [2]
        assert sorted(await query.query(User).select(u.first_name).to_list()) == ["", "Jens"]


@pytest.mark.baseline(
    f"{PENDING}.pending_changes_from_store",
    f"{PENDING}.pending_changes_operations_from_store",
    f"{PENDING}.pending_changes_operations_by_generic_type",
    f"{PENDING}.pending_changes_operations_by_type",
    f"{PENDING}.pending_changes_by_type",
    f"{PENDING}.pending_deletions",
    f"{PENDING}.pending_with_dirty_checks",
    "DocumentDbTests.DocumentSession_change_set_tracking_Tests.categorize_changes_inserts_and_deletions",
    "DocumentDbTests.ejecting_all_pending_changes.will_clear_all_document_changes",
)
async def test_pending_changes(store: DocumentStore) -> None:
    async with store.dirty_tracked_session() as session:
        users, targets = [User() for _ in range(4)], [Target() for _ in range(4)]
        for documents in (users, targets):
            session.store(documents[0])
            session.insert(documents[1])
            session.update(documents[2])
            session.delete(documents[3])
        session.delete(User, users[0].id)
        pending = session.pending_changes
        assert pending.inserted == (users[1], targets[1])
        assert pending.updated == (users[2], targets[0], targets[2])  # What is deleted afterwards is only that.
        assert pending.deleted == (
            DeletedDocument(User, users[3].id),
            DeletedDocument(Target, targets[3].id),
            DeletedDocument(User, users[0].id),
        )
        session.eject_all_pending_changes()
        assert (session.pending_changes.inserted, session.pending_changes.updated) == ((), ())
        users[2].first_name = "nobody looks for this"
        assert session.pending_changes.updated == ()
    await save(store, *users)
    async with store.dirty_tracked_session() as session:
        changed, _ = [await session.load(User, user.id) for user in users[:2]]
        assert changed
        changed.first_name = "Hank"
        assert session.pending_changes.updated == (changed,)


@pytest.mark.baseline(
    f"{PENDING}.a_later_operation_on_the_same_document_replaces_the_earlier_one",
    f"{PENDING}.storing_a_document_again_after_ejecting_it_queues_one_operation",
    f"{PENDING}.storing_a_document_again_after_ejecting_everything_queues_one_operation",
    f"{PENDING}.storing_a_document_again_after_saving_queues_one_operation",
    f"{PENDING}.many_distinct_documents_each_keep_their_own_operation",
)
async def test_a_later_change_replaces_the_earlier_one(store: DocumentStore) -> None:
    users = [User() for _ in range(500)]
    async with store.lightweight_session() as session:
        session.store(*users)
        session.insert(users[250])
        assert session.pending_changes.inserted == (users[250],)
        assert len(session.pending_changes.updated) == 499
        session.eject(users[250])
        session.store(users[250])
        session.insert(users[250])
        assert (len(session.pending_changes.inserted), len(session.pending_changes.updated)) == (1, 499)
        session.eject_all_pending_changes()
        session.update(users[0])
        session.insert(users[0])
        await session.save_changes()
        session.insert(users[0])
        session.store(users[0])
        assert not session.pending_changes.inserted
        assert session.pending_changes.updated == (users[0],)
        await session.save_changes()

        # Which revision it becomes shows how often it was written.
        ledger = Ledger()
        session.store(ledger)
        session.store(ledger)
        await session.save_changes()
        assert ledger.version == 1
        # Something can depend on a write that comes before it.
        user = User(first_name="Tim")
        session.store(user)
        session.patch(User, user.id).set(u.last_name, "patched")
        session.store(user)
        assert len(session.pending_changes.updated) == 2
        session.eject_all_pending_changes()
        # A revision that was asked for is not forgotten.
        session.update_revision(ledger, 1)
        ledger.version = 0
        session.store(ledger)
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


async def test_versions(store: DocumentStore) -> None:
    page, ledger = Page(text="draft"), Ledger(owner="Tim")
    await save(store, page, ledger)
    async with store.dirty_tracked_session() as session, store.dirty_tracked_session() as other:
        ours, theirs = await session.load(Page, page.id), await other.load(Page, page.id)
        loaded = await session.load(Ledger, ledger.id)
        assert ours
        assert theirs
        assert loaded
        for i in range(3):
            ours.text = loaded.owner = f"changed {i}"
            await session.save_changes()
            # The new versions are no changes of their own.
            assert session.pending_changes.updated == ()
        assert loaded.version == 4
        theirs.text = "too late"
        with pytest.raises(ConcurrencyError):
            await other.save_changes()
        # It is still a change afterwards.
        assert other.pending_changes.updated == (theirs,)
        # Revisions are only checked if you say so.
        stale = await other.load(Ledger, ledger.id)
        assert stale
        other.eject(theirs)
        await save(store, Ledger(id=ledger.id, owner="someone else"))
        stale.owner = "Max"
        await other.save_changes()
        assert stale.version == 6
        stale.owner = "Tim"
        other.update_revision(stale, 6)
        with pytest.raises(ConcurrencyError):
            await other.save_changes()


async def test_ids_that_are_assigned_when_saving(store: DocumentStore) -> None:
    async with store.dirty_tracked_session() as session:
        first, second = Ticket(title="a"), Ticket(title="b")
        session.store(first, second)
        await session.save_changes()
        assert first.id != second.id
        assert await session.load(Ticket, second.id) is second
        second.title = "c"
        await session.save_changes()
    assert await stored(store, second) == second


async def test_patched_documents_are_read_again(store: DocumentStore) -> None:
    user, target = User(first_name="Tim"), Target()
    await save(store, user, target)
    async with store.identity_session() as session:
        loaded, kept = await session.load(User, user.id), await session.load(Target, target.id)
        session.patch(User, user.id).set(u.first_name, "Jens")
        await session.save_changes()
        again = await session.load(User, user.id)
        assert again is not loaded
        assert again
        assert again.first_name == "Jens"
        assert await session.load(Target, target.id) is kept


@pytest.mark.parametrize("kind", TRACKING)
async def test_documents_of_projections(store: DocumentStore, kind: str) -> None:
    store.projections.snapshot(Account, SnapshotLifecycle.INLINE)
    async with open_session(store, kind) as session:
        stream_id = uuid4()
        session.events.start_stream(stream_id, Deposited(amount=1))
        await session.save_changes()
        loaded = await session.load(Account, stream_id)
        assert loaded == Account(id=stream_id, balance=1)
        # Events are not folded onto what the user made of a document.
        loaded.balance = 100
        session.eject(loaded)
        loaded = await session.load(Account, stream_id)
        assert loaded
        session.events.append(stream_id, Deposited(amount=2))
        await session.save_changes()
        loaded = await session.load(Account, stream_id)
        assert loaded == Account(id=stream_id, balance=3)
        loaded.balance = 100
        writing = await session.events.fetch_for_writing(Account, stream_id)
        assert writing.aggregate
        assert writing.aggregate.balance == 3


async def test_classes_of_a_hierarchy(store: DocumentStore) -> None:
    admin, user = Admin(first_name="Tim", region="EU"), User(first_name="Jens")
    await save(store, admin, user)
    async with store.dirty_tracked_session() as session:
        loaded = await session.load(User, admin.id)
        assert isinstance(loaded, Admin)
        assert await session.load(Admin, admin.id) is loaded
        assert await session.load(User, user.id)
        assert await session.load(Admin, user.id) is None
        loaded.region = "US"
        await session.save_changes()
    assert await stored(store, admin) == admin.model_copy(update={"region": "US"})


class Changer(SessionListener):
    def __init__(self, user: User) -> None:
        self.user = user
        self.loaded: list[BaseModel] = []
        self.added: list[BaseModel] = []

    @override
    async def before_save_changes(self, session: DocumentSession) -> None:
        assert self.user in session.pending_changes.updated
        self.user.last_name = "from a listener"
        if other := await session.load(Target, self.user.id):
            other.number = 7

    @override
    def document_loaded(self, document: BaseModel) -> None:
        self.loaded.append(document)

    @override
    def document_added(self, document: BaseModel) -> None:
        self.added.append(document)


@pytest.mark.baseline(
    *(
        f"DocumentDbTests.Using_{scope}_DocumentSessionListener_Tests.{name}_and_dirty_tracking_session"
        for scope in ("Global", "Local")
        for name in (
            "call_listener_events_on_document_store",
            "call_listener_events_on_document_store_objects",
            "call_listener_events_on_document_load",
            "call_listener_events_on_document_query",
        )
    )
)
async def test_listeners(store: DocumentStore) -> None:
    user = User(first_name="Tim")
    target = Target(id=user.id)
    await save(store, target)
    listener = Changer(user)
    async with store.dirty_tracked_session(listeners=[listener]) as session:
        session.store(user)
        await session.save_changes()
        assert listener.added == [user]
        [loaded] = listener.loaded
        await session.query(Target).to_list()
        await session.load(Target, target.id)
        assert listener.loaded == [loaded]  # It was loaded only once.
    assert (await stored(store, target) or target).number == 7
    assert (await stored(store, user) or user).last_name == "from a listener"
    listener.loaded.clear()
    async with store.dirty_tracked_session(listeners=[listener]) as session:
        assert await session.query(Target).to_list() == listener.loaded != []


async def test_tenants(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        schema=f"tracking_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(User, tenancy=TenancyStyle.CONJOINED)
        user_id = uuid4()
        async with store.dirty_tracked_session(tenant="red") as session:
            session.store(User(id=user_id, first_name="red"))
            session.for_tenant("blue").store(User(id=user_id, first_name="blue"))
            await session.save_changes()
        async with store.dirty_tracked_session(tenant="red") as session:
            blue = session.for_tenant("blue")
            loaded = [await session.load(User, user_id), await blue.load(User, user_id)]
            assert [user and user.first_name for user in loaded] == ["red", "blue"]
            for user in loaded:
                assert user
                user.last_name = "changed"
            everyone = await session.query(User).for_all_tenants().order_by(u.first_name).to_list()
            assert [user.first_name for user in everyone] == ["blue", "red"]
            for user in everyone:
                user.last_name = "not tracked"
            await session.save_changes()
        async with store.query_session(tenant="red") as query:
            found = await query.query(User).for_all_tenants().order_by(u.first_name).to_list()
            assert [(user.first_name, user.last_name) for user in found] == [("blue", "changed"), ("red", "changed")]
