"""Listeners. Ports ``DocumentCommitListenerCompliance`` and Marten's own tests of session and daemon listeners."""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from typing import Any, override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeListener,
    ChangeSet,
    Concurrency,
    DeletedDocument,
    DocumentSession,
    DocumentStore,
    Int64,
    SessionListener,
    SnapshotLifecycle,
    StoreOptions,
    Subscription,
    applies,
    fields,
)
from tests.compliance.widgets import Gadget, Widget, load, persist
from tests.database import MartenDatabases

INLINE, ASYNC = SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DocumentCommitListenerCompliance.{name}" for name in names))


class Recorder(SessionListener):
    def __init__(self) -> None:
        self.commits: list[tuple[DocumentSession, ChangeSet]] = []
        self.saves = 0
        self.loaded: list[BaseModel] = []
        self.added: list[BaseModel] = []

    @override
    async def before_save_changes(self, session: DocumentSession) -> None:
        self.saves += 1

    @override
    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        self.commits.append((session, changes))

    @override
    def document_loaded(self, document: BaseModel) -> None:
        self.loaded.append(document)

    @override
    def document_added(self, document: BaseModel) -> None:
        self.added.append(document)

    def last(self) -> ChangeSet:
        [*_, (_, changes)] = self.commits
        return changes


class Watcher(ChangeListener):
    def __init__(self) -> None:
        self.before: list[ChangeSet] = []
        self.after: list[ChangeSet] = []

    @override
    async def before_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        self.before.append(changes)

    @override
    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        self.after.append(changes)


class Paid(BaseModel):
    amount: int


class Closed(BaseModel):
    pass


class Ignored(BaseModel):
    pass


class Account(BaseModel):
    id: UUID
    version: int = 0
    paid: int = 0

    @applies
    def on_paid(self, event: Paid) -> None:
        self.paid += event.amount

    def should_delete(self, _: Closed) -> bool:
        return True


class Letter(BaseModel):
    id: str
    text: str = ""


class Revised(BaseModel):
    id: UUID
    version: int = 0


class Numbered(BaseModel):
    id: Int64 | None = None


type Open = Callable[..., Awaitable[DocumentStore]]


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[Open]:
    conninfo = marten_databases.new(StoreOptions())
    async with AsyncExitStack[Any]() as stack:

        async def create(*listeners: SessionListener, lifecycle: SnapshotLifecycle = INLINE, **settings: Any) -> Any:  # noqa: ANN401
            options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, listeners=listeners, **settings)
            store = DocumentStore(conninfo, options)
            store.projections.snapshot(Account, lifecycle)
            store.documents.register(Letter, soft_deleted=True)
            store.documents.register(Revised, concurrency=Concurrency.REVISIONS)
            return await stack.enter_async_context(store)

        yield create


async def append(store: DocumentStore, stream: UUID, *events: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()


# Sessions


@ports(
    "a_listener_fires_after_a_successful_commit",
    "every_registered_listener_is_invoked",
    "the_change_set_carries_the_written_document",
    "a_document_written_twice_is_reported_by_both_commits",
    "the_committing_session_is_handed_to_the_listener",
)
async def test_after_commit(open_store: Open) -> None:
    first, second = Recorder(), Recorder()
    store = await open_store(first, second)
    widget = Widget(name="Strut", weight=7)
    async with store.lightweight_session() as session:
        session.store(widget)
        await session.save_changes()
        [(told, changes)] = first.commits
        assert told is session
    assert (len(second.commits), first.saves, second.saves) == (1, 1, 1)
    assert changes == ChangeSet(inserted=(), updated=(widget,), deleted=(), events=())
    revised = widget.model_copy(update={"name": "Revised"})
    await persist(store, revised)
    assert first.last().updated == (revised,)


@ports("each_commit_raises_its_own_callback", "the_change_set_survives_the_session_moving_on")
async def test_each_commit_has_its_own_changes(open_store: Open) -> None:
    store = await open_store(recorder := Recorder())
    async with store.lightweight_session() as session:
        for name in ("First", "Second"):
            session.store(Widget(name=name))
            await session.save_changes()
        await session.save_changes()  # nothing
    names = [
        [widget.name for widget in changes.updated if isinstance(widget, Widget)] for _, changes in recorder.commits
    ]
    assert names == [["First"], ["Second"]]
    assert recorder.saves == 2


@ports("a_deleted_document_is_reported_by_type_and_identity")
async def test_deletions(open_store: Open) -> None:
    store = await open_store(recorder := Recorder())
    widget, letter = Widget(name="Doomed"), Letter(id="l", text="x")
    await persist(store, widget, letter, Gadget(id="g", kind="k"))
    async with store.lightweight_session() as session:
        session.delete(widget)
        session.delete(Letter, "l")
        session.delete_where(Gadget, fields(Gadget).kind == "k")
        await session.save_changes()
        assert recorder.last().deleted == (
            DeletedDocument(Widget, widget.id),
            DeletedDocument(Letter, "l"),
            DeletedDocument(Gadget, None),
        )
        session.undo_delete_where(Letter, fields(Letter).text == "x")
        await session.save_changes()
        assert recorder.last().deleted == ()
        session.hard_delete_where(Letter, fields(Letter).text == "x")
        await session.save_changes()
        assert recorder.last().deleted == (DeletedDocument(Letter, None),)


async def test_what_counts_as_what(open_store: Open) -> None:
    """What had no effect is left out."""
    store = await open_store(recorder := Recorder())
    new, stored, gone, back = (Widget(name=name) for name in ("new", "stored", "gone", "back"))
    revised = Revised(id=uuid4())
    async with store.lightweight_session() as session:
        session.insert(new)
        session.store(stored, gone, back)
        session.delete(gone)
        session.delete(back)
        session.store(back)
        session.update_revision(revised, 5)
        await session.save_changes()
        assert recorder.last().inserted == (new,)
        assert recorder.last().updated == (stored, back, revised)
        assert recorder.last().deleted == (DeletedDocument(Widget, gone.id), DeletedDocument(Widget, back.id))
        session.update(stored)
        session.try_update_revision(revised, 3)
        await session.save_changes()
        assert recorder.last().updated == (stored,)


@ports(
    "the_listener_does_not_fire_for_work_that_was_never_committed",
    "the_listener_fires_if_and_only_if_the_commit_succeeded",
)
async def test_nothing_saved(open_store: Open) -> None:
    store = await open_store(recorder := Recorder())
    async with store.lightweight_session() as session:
        session.store(Widget())
    async with store.lightweight_session() as session:
        session.store(widget := Widget())
        saving = asyncio.create_task(session.save_changes())
        await asyncio.sleep(0)
        saving.cancel()
        with pytest.raises(asyncio.CancelledError):
            await saving
        assert recorder.commits == []
        session.eject_all_pending_changes()
        session.store(widget)
        session.insert(widget.model_copy())
        with pytest.raises(Exception, match="exists"):
            await session.save_changes()
    assert recorder.commits == []


async def test_events_and_their_inline_documents(open_store: Open) -> None:
    store = await open_store(recorder := Recorder())
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.store(widget := Widget())
        session.events.append(stream, Paid(amount=2), Paid(amount=3))
        await session.save_changes()
    assert recorder.last().updated == (widget, Account(id=stream, version=2, paid=5))
    assert [(event.version, event.sequence) for event in recorder.last().events] == [(1, 1), (2, 2)]


@pytest.mark.compliance("StreamArchivingCompliance.creating_and_deleting_within_one_batch_reports_no_deletion")
async def test_a_document_that_never_was(open_store: Open) -> None:
    store = await open_store(recorder := Recorder())
    await append(store, uuid4(), Paid(amount=1), Closed())
    assert recorder.last().deleted == ()
    await append(store, real := uuid4(), Paid(amount=1))
    await append(store, real, Closed())
    assert recorder.last().deleted == (DeletedDocument(Account, real),)


async def test_changes_before_a_save(open_store: Open) -> None:
    """Unlike in .NET Marten 10.7.0, that works for events too."""

    class Audit(Recorder):
        @override
        async def before_save_changes(self, session: DocumentSession) -> None:
            session.store(note)
            session.events.append(stream, Paid(amount=1))

    note, stream = Widget(name="audit"), uuid4()
    store = await open_store(audit := Audit())
    await append(store, stream, Paid(amount=1))
    assert await load(store, note.id) == note
    assert audit.last().updated == (note, Account(id=stream, version=2, paid=2))
    assert len(audit.last().events) == 2


async def test_failing_listeners(open_store: Open) -> None:
    class Failing(SessionListener):
        hook = "before"

        @override
        async def before_save_changes(self, session: DocumentSession) -> None:
            if self.hook == "before":
                raise ValueError("before")

        @override
        async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            if self.hook == "after":
                raise ValueError("after")

    recorder = Recorder()
    store = await open_store(recorder, failing := Failing())
    async with store.lightweight_session() as session:
        session.store(first := Widget())
        with pytest.raises(ValueError, match="before"):
            await session.save_changes()
        assert await load(store, first.id) is None
        failing.hook = "after"
        with pytest.raises(ValueError, match="after"):
            await session.save_changes()
        assert await load(store, first.id) == first
        failing.hook = ""
        session.store(second := Widget())
        await session.save_changes()
        assert recorder.last().updated == (second,)  # .NET would save and report the first one again


@pytest.mark.baseline(
    "DocumentDbTests.Using_Global_DocumentSessionListener_Tests.call_listener_events_on_synchronous_session_saves_async",
    "DocumentDbTests.Using_Local_DocumentSessionListener_Tests.call_listener_events_on_synchronous_session_saves_async",
)
async def test_listeners_of_one_session(open_store: Open) -> None:
    order: list[str] = []

    class Named(SessionListener):
        def __init__(self, name: str) -> None:
            self.name = name

        @override
        async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            order.append(self.name)

    store = await open_store(Named("store"))
    async with store.lightweight_session(listeners=[Named("session")]) as session:
        session.store(Widget())
        await session.save_changes()
    await persist(store, Widget())
    assert order == ["store", "session", "store"]


@pytest.mark.baseline(
    "DocumentDbTests.Using_Global_DocumentSessionListener_Tests.call_listener_events_on_document_store",
    "DocumentDbTests.Using_Global_DocumentSessionListener_Tests.call_listener_events_on_document_store_objects",
    "DocumentDbTests.Using_Global_DocumentSessionListener_Tests.call_listener_events_on_document_load",
    "DocumentDbTests.Using_Global_DocumentSessionListener_Tests.call_listener_events_on_document_query",
    "DocumentDbTests.Using_Global_DocumentSessionListener_Tests.call_listener_events_on_document_load_with_lightweightsession",
    "DocumentDbTests.Using_Local_DocumentSessionListener_Tests.call_listener_events_on_document_load",
    "DocumentDbTests.Using_Local_DocumentSessionListener_Tests.call_listener_events_on_document_query",
)
async def test_documents_loaded_and_added(open_store: Open) -> None:
    store = await open_store(recorder := Recorder())
    widget, new, numbered = Widget(), Widget(), Numbered()
    async with store.lightweight_session() as session:
        session.store(widget)
        session.insert(new)
        session.store(numbered)
        assert recorder.added == [widget, new, numbered]
        assert numbered.id is None
        await session.save_changes()
        assert recorder.loaded == []
        await session.load(Widget, widget.id)
    async with store.query_session(listeners=[own := Recorder()]) as query:
        await query.query(Widget).where(fields(Widget).id == new.id).to_list()
        await query.query_sql(Widget, t"where d.id = {widget.id}")
        await query.query(Widget).count()
    assert recorder.loaded == [widget, new, widget]
    assert own.loaded == [new, widget]


# The daemon


async def test_the_daemon(open_store: Open) -> None:
    watcher = Watcher()
    store = await open_store(recorder := Recorder(), lifecycle=ASYNC, async_listeners=(watcher,))
    await append(store, stream := uuid4(), Paid(amount=1), Paid(amount=2))
    assert recorder.last().updated == ()
    daemon = store.projection_daemon()
    await daemon.catch_up()
    [changes] = watcher.after
    assert changes.updated == (Account(id=stream, version=2, paid=3),)
    assert watcher.before == watcher.after
    await append(store, uuid4(), Ignored())
    await daemon.catch_up()
    await daemon.rebuild(Account)
    assert len(watcher.after) == 1
    assert len(recorder.commits) == 2
    await append(store, stream, Closed())
    await daemon.catch_up()
    assert watcher.after[-1].deleted == (DeletedDocument(Account, stream),)


async def test_changes_before_the_daemon_commits(open_store: Open) -> None:
    class Failing(Watcher):
        broken = True

        @override
        async def before_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            await super().before_commit(session, changes)
            session.store(note)
            session.events.append(other, Paid(amount=9))
            if self.broken:
                raise ValueError("broken")

    note, other = Widget(name="note"), uuid4()
    store = await open_store(lifecycle=ASYNC, async_listeners=(failing := Failing(),))
    await append(store, stream := uuid4(), Paid(amount=1))
    daemon = store.projection_daemon()
    with pytest.raises(ValueError, match="broken"):
        await daemon.catch_up()
    async with store.query_session() as session:
        assert await session.load(Account, stream) is None
    assert await load(store, note.id) is None
    assert failing.after == []
    failing.broken = False
    await daemon.catch_up()
    account = Account(id=stream, version=1, paid=1)
    assert [changes.updated for changes in failing.before] == [(account,), (account,)]
    [changes] = failing.after
    assert changes.updated == (account, note)
    assert [event.stream_id for event in changes.events] == [other]


async def test_an_error_after_the_daemon_commits(open_store: Open, caplog: pytest.LogCaptureFixture) -> None:
    class Failing(ChangeListener):
        @override
        async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            raise ValueError("broken")

    watcher = Watcher()
    store = await open_store(lifecycle=ASYNC, async_listeners=(Failing(), watcher))
    await append(store, stream := uuid4(), Paid(amount=1))
    with caplog.at_level(logging.ERROR):
        await store.projection_daemon().catch_up()
    assert "Failing failed after a commit" in caplog.text
    assert len(watcher.after) == 1
    async with store.query_session() as session:
        assert await session.load(Account, stream) == Account(id=stream, version=1, paid=1)


async def test_subscriptions(open_store: Open) -> None:
    """The listener that a subscription returns comes after those of the store."""

    class Copying(Subscription):
        async def process_events(self, page: Any, controller: Any, session: DocumentSession) -> ChangeListener:  # noqa: ANN401, ARG002
            session.store(*(Gadget(id=f"{event.sequence}") for event in page.events))
            return own

    class Adding(Watcher):
        @override
        async def before_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
            await super().before_commit(session, changes)
            session.store(Gadget(id="added"))

    adding, own = Adding(), Watcher()
    store = await open_store(async_listeners=(adding,))
    store.projections.subscribe(Copying())
    await append(store, uuid4(), Paid(amount=1), Paid(amount=2))
    await store.projection_daemon().catch_up()
    one, two, added = Gadget(id="1"), Gadget(id="2"), Gadget(id="added")
    assert [changes.updated for changes in adding.before] == [(one, two)]
    assert [changes.updated for changes in (*own.before, *own.after, *adding.after)] == [(one, two, added)] * 3
