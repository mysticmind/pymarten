"""Ports ``StreamQueryPlanCompliance``, ``PendingStreamActionsCompliance`` and ``StreamIdentityGuardCompliance``."""

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    DocumentSession,
    DocumentStore,
    NewEvent,
    PendingAppend,
    QuerySession,
    SessionListener,
    StoreOptions,
    StreamIdentity,
    applies,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

PLANS, PENDING, GUARD = "StreamQueryPlan", "PendingStreamActions", "StreamIdentityGuard"


class ExpeditionStarted(BaseModel):
    name: str


class ExplorerJoined(BaseModel):
    explorer: str


STARTED, BILBO, THORIN = (
    ExpeditionStarted(name="Erebor"),
    ExplorerJoined(explorer="Bilbo"),
    ExplorerJoined(explorer="T"),
)


@pytest.fixture(params=list(StreamIdentity), ids=lambda identity: identity.name.lower())
async def new_id(request: pytest.FixtureRequest) -> Callable[[], Any]:
    return uuid4 if request.param is StreamIdentity.GUID else lambda: f"expedition/{uuid4().hex}"


@pytest.fixture
def options(new_id: Callable[[], Any]) -> StoreOptions:
    return StoreOptions(stream_identity=StreamIdentity.GUID if new_id is uuid4 else StreamIdentity.STRING)


@pytest.fixture
def either_store(marten_databases: MartenDatabases, options: StoreOptions) -> DocumentStore:
    return DocumentStore(marten_databases.for_options(options), options)


async def an_expedition(store: DocumentStore, stream_id: UUID | str) -> None:
    async with store.lightweight_session() as session:
        session.events.start_stream(stream_id, STARTED, BILBO, THORIN)
        await session.save_changes()


# A plan is a function that reads something. It can be awaited alone, or with others in a batch.


async def alone[T](_: QuerySession, read: Awaitable[T]) -> T:
    return await read


async def in_a_batch[T](session: QuerySession, read: Awaitable[T]) -> T:
    result, _ = await session.batch(read, session.events.fetch_stream_state(_unused(session)))
    return result


def _unused(session: QuerySession) -> UUID | str:
    return uuid4() if session.events._context.options.stream_identity is StreamIdentity.GUID else "unused"


@ports(
    PLANS,
    "the_stream_state_plan_returns_the_stream_state",
    "the_stream_state_plan_is_null_for_a_stream_that_does_not_exist",
    "the_stream_plan_returns_the_events_in_version_order",
    "the_stream_plan_honours_the_version_cap",
    "the_stream_plan_is_empty_for_a_stream_that_does_not_exist",
    "the_plans_work_against_string_stream_identity",
)
@pytest.mark.parametrize("run", [alone, in_a_batch])
async def test_reads_of_streams_can_be_plans(
    either_store: DocumentStore, new_id: Callable[[], Any], run: Callable[[QuerySession, Awaitable[Any]], Any]
) -> None:
    stream_id = new_id()
    async with either_store as store, store.query_session() as session:
        await an_expedition(store, stream_id)
        state = await run(session, session.events.fetch_stream_state(stream_id))
        assert (state.id, state.version, state.is_archived) == (stream_id, 3, False)
        assert await run(session, session.events.fetch_stream_state(new_id())) is None
        events = await run(session, session.events.fetch_stream(stream_id))
        assert [(event.version, event.data) for event in events] == [(1, STARTED), (2, BILBO), (3, THORIN)]
        assert {event.stream_id for event in events} == {stream_id}
        events = await run(session, session.events.fetch_stream(stream_id, version=2))
        assert [event.version for event in events] == [1, 2]
        assert await run(session, session.events.fetch_stream(new_id())) == []


@ports(PLANS, "running_a_plan_does_not_commit_pending_session_work")
async def test_reading_saves_nothing(store: DocumentStore) -> None:
    stream_id = uuid4()
    await an_expedition(store, stream_id)
    async with store.lightweight_session() as session:
        session.events.append(stream_id, ExplorerJoined(explorer="Balin"))
        for run in (alone, in_a_batch):
            state = await run(session, session.events.fetch_stream_state(stream_id))
            assert state is not None
            assert state.version == 3


# Pending streams


class Widget(BaseModel):
    id: UUID


def pending(session: DocumentSession) -> dict[UUID | str, tuple[bool, list[BaseModel]]]:
    return {
        stream.stream_id: (stream.is_new, [event.data for event in stream.events]) for stream in session.pending_streams
    }


@ports(
    PENDING,
    "a_session_with_nothing_enlisted_has_no_pending_streams",
    "enlisting_documents_alone_does_not_produce_a_pending_stream",
    "a_started_stream_is_pending_before_the_commit",
    "pending_streams_carry_every_event_enlisted_for_a_stream_in_order",
    "several_streams_are_all_pending_together",
    "appending_to_an_existing_stream_is_pending_too",
    "a_pending_stream_reports_whether_it_starts_a_stream_or_appends",
    "committing_clears_the_pending_streams",
    "pending_streams_are_reported_per_session",
)
async def test_a_session_tells_what_it_will_append(store: DocumentStore) -> None:
    old, new = uuid4(), uuid4()
    await an_expedition(store, old)
    async with store.lightweight_session() as session, store.lightweight_session() as other:
        assert session.pending_streams == ()
        session.store(Widget(id=uuid4()))
        await session.events.fetch_for_writing(GuidLetters, old)
        assert session.pending_streams == ()
        session.events.start_stream(new, STARTED)
        session.events.append(old, BILBO)
        session.events.append(new, THORIN)
        assert pending(session) == {new: (True, [STARTED, THORIN]), old: (False, [BILBO])}
        assert other.pending_streams == ()
        session.eject_all_pending_changes()
        assert session.pending_streams == ()
        session.events.append(old, BILBO)
        await session.save_changes()
        assert session.pending_streams == ()


async def test_pending_streams_of_other_tenants(conjoined_store: DocumentStore) -> None:
    stream_id = uuid4()
    event = NewEvent(BILBO, timestamp=datetime.now(UTC))
    async with conjoined_store.lightweight_session(tenant="a") as session:
        session.for_tenant("b").events.append(stream_id, event)
        assert session.pending_streams == (PendingAppend(stream_id, (event,), is_new=False, tenant_id="b"),)


async def test_a_listener_sees_the_pending_streams(store: DocumentStore) -> None:
    seen = []

    class Audit(SessionListener):
        async def before_save_changes(self, session: DocumentSession) -> None:
            seen.append(pending(session))

    stream_id = uuid4()
    async with store.lightweight_session(listeners=[Audit()]) as session:
        session.events.append(stream_id, BILBO)
        await session.save_changes()
    assert seen == [{stream_id: (False, [BILBO])}]


# Empty ids


class Letters(BaseModel):
    id: UUID | str
    count: int = 0

    @applies
    def on_joined(self, _: ExplorerJoined | ExpeditionStarted) -> None:
        self.count += 1


class GuidLetters(Letters):
    id: UUID


class KeyedLetters(Letters):
    id: str


@ports(
    GUARD,
    "fetching_the_empty_guid_reads_nothing",
    "aggregating_the_empty_guid_does_not_fold_the_whole_store",
    "fetching_the_latest_of_the_empty_guid_does_not_fold_the_whole_store",
    "compacting_the_empty_guid_is_refused",
    "compacting_the_empty_guid_leaves_every_other_stream_alone",
    "the_empty_guid_cannot_be_started_or_appended_to",
    "fetching_an_empty_or_null_key_reads_nothing",
    "aggregating_an_empty_or_null_key_does_not_fold_the_whole_store",
    "fetching_the_latest_of_an_empty_or_null_key_does_not_fold_the_whole_store",
    "fetching_an_empty_or_null_key_for_writing_is_refused",
    "compacting_an_empty_or_null_key_is_refused_and_leaves_every_stream_alone",
    "an_empty_or_null_key_cannot_be_started_or_appended_to",
)
async def test_an_empty_id_is_no_stream(either_store: DocumentStore, new_id: Callable[[], Any]) -> None:
    empty: UUID | str = UUID(int=0) if new_id is uuid4 else ""
    model: type[Letters] = GuidLetters if new_id is uuid4 else KeyedLetters
    first, second = new_id(), new_id()
    async with either_store as store, store.lightweight_session() as session:
        await an_expedition(store, first)
        await an_expedition(store, second)
        assert await session.events.fetch_stream(empty) == []
        assert await session.events.fetch_stream_state(empty) is None
        assert await session.events.aggregate_stream(model, empty) is None
        assert await session.events.fetch_latest(model, empty) is None
        with pytest.raises(ValueError, match="empty id"):
            session.events.start_stream(empty, STARTED)
        with pytest.raises(ValueError, match="empty id"):
            session.events.append(empty, STARTED)
        for refused in (
            session.events.compact_stream(model, empty),
            session.events.fetch_for_writing(model, empty),
            session.events.fetch_for_exclusive_writing(model, empty),
        ):
            with pytest.raises(ValueError, match="empty id"):
                await refused
        await session.save_changes()
        for stream_id in (first, second):
            events = await session.events.fetch_stream(stream_id)
            assert [event.data for event in events] == [STARTED, BILBO, THORIN]
