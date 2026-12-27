"""What every save guarantees. Ports ``DocumentWriteContractCompliance``."""

from collections.abc import Awaitable, Callable
from typing import Any, override
from uuid import UUID, uuid4

import pytest
from psycopg import AsyncConnection
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    ChangeSet,
    DocumentAlreadyExistsError,
    DocumentNotFoundError,
    DocumentSession,
    DocumentStore,
    ForeignKey,
    SessionListener,
)
from tests.compliance.widgets import Gadget, Widget, load, persist


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"DocumentWriteContractCompliance.{name}" for name in names))


class CouponCode(RootModel[UUID], frozen=True):
    pass


class Coupon(BaseModel):
    id: CouponCode = Field(default_factory=lambda: CouponCode(uuid4()))
    description: str = ""


class Recorder(SessionListener):
    def __init__(self, probe: Callable[[], Awaitable[bool]] | None = None) -> None:
        self.hooks: list[str] = []
        self.seen: list[bool] = []
        self.probe = probe
        self.participant: Participant | None = None

    async def _record(self, hook: str) -> None:
        self.hooks.append(hook)
        if self.probe:
            self.seen.append(await self.probe())

    @override
    async def before_save_changes(self, session: DocumentSession) -> None:
        await self._record("before")
        if self.participant:
            session.add_transaction_participant(self.participant)

    @override
    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        await self._record("after")


class Participant:
    def __init__(self, error: Exception | None = None) -> None:
        self.calls = 0
        self.error = error

    async def __call__(self, connection: AsyncConnection[Any]) -> None:
        self.calls += 1
        assert not connection.autocommit
        if self.error:
            raise self.error


@ports("insert_stores_documents_that_do_not_exist_yet")
async def test_insert(documents: DocumentStore) -> None:
    widget, gadget = Widget(name="Inserted", weight=3), Gadget(id="inserted", kind="lever")
    async with documents.lightweight_session() as session:
        session.insert(widget, gadget)
        await session.save_changes()
        assert await session.load(Widget, widget.id) == widget
        assert await session.load(Gadget, gadget.id) == gadget


@ports("insert_of_an_identity_that_exists_fails_and_keeps_the_stored_document")
async def test_insert_twice(documents: DocumentStore) -> None:
    original = Widget(name="Original")
    await persist(documents, original)
    async with documents.lightweight_session() as session:
        session.insert(Widget(id=original.id, name="Duplicate"))
        with pytest.raises(DocumentAlreadyExistsError):
            await session.save_changes()
    assert await load(documents, original.id) == original


@ports("update_replaces_a_document_that_exists", "update_of_a_document_that_does_not_exist_fails_and_stores_nothing")
async def test_update(documents: DocumentStore) -> None:
    await persist(documents, before := Widget(name="Before", weight=1))
    after, nowhere = Widget(id=before.id, name="After", weight=2), Widget(name="Nowhere")
    async with documents.lightweight_session() as session:
        session.update(after)
        await session.save_changes()
        session.update(nowhere)
        with pytest.raises(DocumentNotFoundError):
            await session.save_changes()
    assert await load(documents, before.id) == after
    assert await load(documents, nowhere.id) is None


@ports(
    "check_exists_finds_a_stored_document_by_each_identity_style",
    "check_exists_is_false_for_a_document_that_was_never_stored",
    "store_objects_stores_each_document_as_its_runtime_type",
)
async def test_mixed_types(documents: DocumentStore) -> None:
    stored = [Widget(name="Mixed", weight=7), Gadget(id="mixed", kind="pawl"), Coupon(description="Mixed")]
    await persist(documents, *stored)
    async with documents.query_session() as session:
        for document in stored:
            assert await session.load(type(document), document.id) == document  # type: ignore[attr-defined]
            assert await session.check_exists(type(document), document.id)  # type: ignore[attr-defined]
        assert not await session.check_exists(Widget, uuid4())
        assert not await session.check_exists(Gadget, "missing")
        assert not await session.check_exists(Coupon, CouponCode(uuid4()))


@ports("a_save_listener_brackets_the_commit", "a_save_listener_runs_on_every_save_of_the_session")
async def test_listener(documents: DocumentStore) -> None:
    widget = Widget(name="Bracketed")

    async def is_stored() -> bool:
        return await load(documents, widget.id) is not None

    listener = Recorder(is_stored)
    async with documents.lightweight_session(listeners=[listener]) as session:
        session.store(widget)
        await session.save_changes()
        assert (listener.hooks, listener.seen) == (["before", "after"], [False, True])
        session.store(Widget())
        await session.save_changes()
    assert listener.hooks == ["before", "after"] * 2


@ports("a_save_listener_is_not_told_about_a_commit_that_failed")
async def test_listener_of_a_failure(documents: DocumentStore) -> None:
    await persist(documents, widget := Widget())
    listener = Recorder()
    async with documents.lightweight_session(listeners=[listener]) as session:
        session.insert(widget)
        with pytest.raises(DocumentAlreadyExistsError):
            await session.save_changes()
    assert listener.hooks == ["before"]


@ports("a_participant_runs_inside_the_commit_with_the_documents", "a_participant_is_released_when_its_commit_lands")
async def test_participant(documents: DocumentStore) -> None:
    widget, participant = Widget(), Participant()
    async with documents.lightweight_session() as session:
        session.store(widget)
        session.add_transaction_participant(participant)
        await session.save_changes()
        assert participant.calls == 1
        session.store(Widget())
        await session.save_changes()
    assert participant.calls == 1
    assert await load(documents, widget.id) == widget


@ports("a_participant_that_throws_rolls_the_documents_back")
async def test_participant_that_fails(documents: DocumentStore) -> None:
    widget, participant = Widget(), Participant(ValueError("the participant refuses this commit"))
    async with documents.lightweight_session() as session:
        session.store(widget)
        session.add_transaction_participant(participant)
        with pytest.raises(ValueError, match="refuses"):
            await session.save_changes()
        assert await load(documents, widget.id) is None
        # It stays, like the other changes.
        participant.error = None
        await session.save_changes()
    assert participant.calls == 2
    assert await load(documents, widget.id) == widget


@ports(
    "a_participant_runs_on_an_otherwise_empty_unit_of_work",
    "a_participant_enlisted_from_a_save_listener_joins_the_same_commit",
)
async def test_participant_of_a_listener(documents: DocumentStore) -> None:
    participant, listener = Participant(), Recorder()
    async with documents.lightweight_session(listeners=[listener]) as session:
        session.add_transaction_participant(participant)
        await session.save_changes()
        assert participant.calls == 1
        listener.participant = Participant()
        session.store(Widget())
        await session.save_changes()
        assert (participant.calls, listener.participant.calls) == (1, 1)
        session.add_transaction_participant(participant)
        session.eject_all_pending_changes()
        await session.save_changes()
    assert participant.calls == 1


async def test_a_participant_writes_in_the_transaction(documents: DocumentStore) -> None:
    async def write(connection: AsyncConnection[Any]) -> None:
        await connection.execute(t"insert into {log:i} values ({widget.name})")

    widget = Widget(name="100% {sure}")
    log = f"log_of_{widget.id.hex}"
    async with documents.lightweight_session() as session:
        session.queue_sql(t"create table {log:i} (name text)")
        session.store(widget)
        session.add_transaction_participant(write)
        await session.save_changes()
        rows = await session.query_sql(Widget, t"join {log:i} l on l.name = d.data ->> 'Name'")
    assert rows == [widget]


class Owner(BaseModel):
    id: str


class Pet(BaseModel):
    id: str
    owner: str


async def test_queued_sql_keeps_its_place(documents: DocumentStore) -> None:
    documents.documents.register(Pet, foreign_keys=[ForeignKey("owner", Owner)])
    await persist(documents, Owner(id="alice"), Pet(id="rex", owner="alice"))
    schema = documents.options.schema
    table, label = "mt_doc_pet", "50% off"
    async with documents.lightweight_session() as session:
        session.store(Pet(id="tom", owner="bob"), Owner(id="bob"))
        session.queue_sql(t"update {schema:i}.{table:i} set data = data || jsonb_build_object('Label', {label}::text)")
        session.store(Pet(id="kit", owner="carl"), Owner(id="carl"))
        await session.save_changes()
        labelled = await session.query_sql(Pet, t"where d.data ->> 'Label' = {label} order by d.id")
        assert [pet.id for pet in labelled] == ["rex", "tom"]
        # Undone with everything else.
        session.queue_sql(t"delete from {schema:i}.{table:i}")
        session.insert(Owner(id="bob"))
        with pytest.raises(DocumentAlreadyExistsError):
            await session.save_changes()
        assert await session.query(Pet).count() == 3
