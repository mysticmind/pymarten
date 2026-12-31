"""Aggregates that one method builds from all events, and events that are enriched.

Ports ``SelfAggregatingEvolveCompliance`` and the rest of ``AutoDiscoveredAggregateCompliance``.
"""

from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AsyncExitStack
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, ConfigDict, Field

from pymarten import (
    ActionType,
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionLifecycle,
    QuerySession,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    applies,
)
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "SelfAggregatingEvolve"


class A(BaseModel):
    pass


class B(BaseModel):
    pass


class C(BaseModel):
    pass


class Counts(BaseModel):
    id: UUID
    a: int = 0
    b: int = 0
    c: int = 0


class MutableWithMetadata(Counts):
    def evolve(self, event: Event[Any]) -> None:
        match event:
            case Event(data=A()):
                self.a += 1
            case Event(data=B()):
                self.b += 1
            case Event(data=C()):
                self.c += 1


class MutableWithData(Counts):
    def evolve(self, event: A | B | C) -> None:
        match event:
            case A():
                self.a += 1
            case B():
                self.b += 1
            case C():
                self.c += 1


class Frozen(Counts):
    model_config = ConfigDict(frozen=True)

    def evolve(self, event: Event[A | B | C]) -> Frozen:
        match event.data:
            case A():
                return self.model_copy(update={"a": self.a + 1})
            case B():
                return self.model_copy(update={"b": self.b + 1})
            case C():
                return self.model_copy(update={"c": self.c + 1})


class Async(Counts):
    async def evolve_async(self, event: Event[A | B | C], session: QuerySession) -> None:
        assert session.tenant_id == event.tenant_id
        MutableWithMetadata.evolve(self, event)  # type: ignore[arg-type]


class AsyncFrozen(Counts):
    model_config = ConfigDict(frozen=True)

    async def evolve_async(self, event: A | B | C, _: QuerySession) -> AsyncFrozen:
        name = type(event).__name__.lower()
        return self.model_copy(update={name: getattr(self, name) + 1})


type OpenStore = Callable[[Callable[[DocumentStore], object]], Any]


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(register: Callable[[DocumentStore], object]) -> DocumentStore:
            options = StoreOptions(schema=f"explicit_{uuid4().hex}", auto_create=AutoCreate.CREATE_ONLY)
            store = DocumentStore(marten_databases.empty(), options)
            register(store)
            return await stack.enter_async_context(store)

        yield open_one


async def append(store: DocumentStore, stream: UUID, *events: BaseModel) -> UUID:
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()
    return stream


async def load[T: BaseModel](store: DocumentStore, model: type[T], document_id: UUID | str) -> T | None:
    async with store.query_session() as session:
        return await session.load(model, document_id)


@ports(
    SUITE,
    "mutable_ievent_evolve_inline",
    "mutable_object_evolve_inline",
    "immutable_ievent_evolve_inline",
    "immutable_object_evolve_inline",
    "async_evolve_inline",
    "immutable_async_evolve_inline",
    "mutable_ievent_evolve_with_append_to_existing_stream",
    "live_aggregation_with_evolve",
)
@ports("AutoDiscoveredAggregate", "auto_discovered_type_works_for_live_aggregation")
@pytest.mark.parametrize("model", [MutableWithMetadata, MutableWithData, Frozen, Async, AsyncFrozen])
async def test_models_with_one_method(open_store: OpenStore, model: type[Counts]) -> None:
    store = await open_store(lambda store: store.projections.snapshot(model, SnapshotLifecycle.INLINE))
    store.events.register(A, B, C)
    stream = await append(store, uuid4(), A(), B(), A(), C())
    assert await load(store, model, stream) == model(id=stream, a=2, b=1, c=1)
    await append(store, stream, C(), A())
    assert await load(store, model, stream) == model(id=stream, a=3, b=1, c=2)
    # Without any registration too.
    other = await open_store(lambda store: store.events.register(A, B, C))
    stream = await append(other, uuid4(), A(), B(), C())
    async with other.query_session() as session:
        assert await session.events.aggregate_stream(model, stream) == model(id=stream, a=1, b=1, c=1)


class Opened(BaseModel):
    owner: str


class Posted(BaseModel):
    amount: int


class Closed(BaseModel):
    pass


class Noted(BaseModel):
    """Not for the projections here."""


type AccountEvent = Opened | Posted | Closed


class Account(BaseModel):
    id: UUID
    owner: str
    balance: int = 0
    version: int = 0


class SelfMade(BaseModel):
    """Its fields have no defaults, so it is created by a method of its own."""

    id: UUID
    owner: str
    balance: int = 0
    version: int = 0

    @classmethod
    def create(cls, event: Event[Opened]) -> SelfMade:
        assert isinstance(event.stream_id, UUID)
        return cls(id=event.stream_id, owner=event.data.owner)

    def evolve(self, event: Posted | Closed) -> SelfMade | None:
        match event:
            case Posted(amount=amount):
                self.balance += amount
                return self
            case Closed():
                return None


class Accounts(SingleStreamProjection[Account]):
    def evolve(self, account: Account | None, account_id: UUID, event: Event[AccountEvent]) -> Account | None:
        assert not isinstance(event.data, Noted)
        match event.data:
            case Opened(owner=owner):
                return Account(id=account_id, owner=owner)
            case Posted(amount=0):
                raise ValueError("nothing was posted")
            case Posted(amount=amount) if account:
                account.balance += amount
            case Closed():
                return None
        return account


every_lifecycle = pytest.mark.parametrize("lifecycle", list(ProjectionLifecycle), ids=lambda each: each.name.lower())


async def current[T: BaseModel](
    store: DocumentStore, model: type[T], stream: UUID, lifecycle: ProjectionLifecycle
) -> T | None:
    if lifecycle is ProjectionLifecycle.ASYNC:
        async with store.projection_daemon() as daemon:
            await daemon.catch_up()
    async with store.query_session() as session:
        latest = await session.events.fetch_latest(model, stream)
        if lifecycle is ProjectionLifecycle.INLINE:
            assert await session.load(model, stream) == latest
        return latest


@every_lifecycle
async def test_a_projection_with_one_method(open_store: OpenStore, lifecycle: ProjectionLifecycle) -> None:
    store = await open_store(lambda store: store.projections.add(Accounts(), lifecycle))
    store.events.register(Noted)
    stream = await append(store, uuid4(), Noted(), Opened(owner="Ann"), Posted(amount=5), Noted())
    assert await current(store, Account, stream, lifecycle) == Account(id=stream, owner="Ann", balance=5, version=4)
    await append(store, stream, Posted(amount=2))
    assert await current(store, Account, stream, lifecycle) == Account(id=stream, owner="Ann", balance=7, version=5)
    await append(store, stream, Closed(), Noted(), Posted(amount=9))
    assert await current(store, Account, stream, lifecycle) is None
    await append(store, stream, Opened(owner="Bob"))
    assert await current(store, Account, stream, lifecycle) == Account(id=stream, owner="Bob", version=9)


async def test_a_model_can_have_create_too(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.snapshot(SelfMade, SnapshotLifecycle.INLINE))
    stream = await append(store, uuid4(), Opened(owner="Ann"), Posted(amount=5))
    assert await load(store, SelfMade, stream) == SelfMade(id=stream, owner="Ann", balance=5, version=2)
    await append(store, stream, Closed(), Opened(owner="Bob"))
    assert await load(store, SelfMade, stream) == SelfMade(id=stream, owner="Bob", version=4)


async def test_the_daemon_only_reads_the_events_that_are_named(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Accounts(), ProjectionLifecycle.ASYNC))
    [usage] = store.projections.asynchronous
    assert {Opened, Posted, Closed} < set(usage.event_types)
    assert object not in usage.event_types


async def test_continues_from_a_compacted_stream(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Accounts(), ProjectionLifecycle.LIVE))
    stream = await append(store, uuid4(), Opened(owner="Ann"), Posted(amount=5))
    async with store.lightweight_session() as session:
        assert await session.events.compact_stream(Account, stream)
        await session.save_changes()
        assert await session.events.fetch_latest(Account, stream) == Account(
            id=stream, owner="Ann", balance=5, version=2
        )
        session.events.append(stream, Posted(amount=1))
        await session.save_changes()
        latest = await session.events.fetch_latest(Account, stream)
    assert latest is not None
    assert latest.balance == 6


async def test_errors_name_the_event(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Accounts(), ProjectionLifecycle.INLINE))
    stream = uuid4()
    with pytest.raises(ValueError, match="nothing was posted") as raised:
        await append(store, stream, Opened(owner="Ann"), Posted(amount=0))
    [note] = raised.value.__notes__
    assert f"Accounts.evolve took event 2 (posted), version 2 of stream {stream}" in note


async def test_the_daemon_parks_what_the_method_cannot_handle(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Accounts(), ProjectionLifecycle.ASYNC))
    bad = await append(store, uuid4(), Opened(owner="Ann"), Posted(amount=0), Posted(amount=3))
    good = await append(store, uuid4(), Opened(owner="Bob"))
    async with store.projection_daemon() as daemon:
        await daemon.catch_up()
        [parked] = await daemon.parked_identities(Account)
        assert parked.identity == bad
        assert await load(store, Account, good) is not None
        await daemon.discard_parked_identity(Account, bad)
    assert await load(store, Account, bad) == Account(id=bad, owner="Ann", balance=3, version=3)


class User(BaseModel):
    id: str
    name: str


class Assigned(BaseModel):
    user: str
    name: str | None = Field(default=None, exclude=True)


class Task(BaseModel):
    id: UUID
    assignee: str | None = None


class LookingUp(SingleStreamProjection[Task]):
    async def evolve_async(self, _: Task | None, task_id: UUID, session: QuerySession, event: Event[Assigned]) -> Task:
        user = await session.load(User, event.data.user)
        return Task(id=task_id, assignee=user.name if user else None)


class Enriched(SingleStreamProjection[Task]):
    def __init__(self) -> None:
        self.batches: list[int] = []

    async def enrich_events(self, session: QuerySession, events: Sequence[Event[Any]]) -> None:
        self.batches.append(len(events))
        users = await session.load_many(User, {event.data.user for event in events})
        names = {user.id: user.name for user in users}
        for event in events:
            event.data.name = names.get(event.data.user)

    @applies
    def on_assigned(self, event: Assigned, task: Task) -> None:
        task.assignee = event.name


@every_lifecycle
@pytest.mark.parametrize("projection", [LookingUp, Enriched])
async def test_looks_up_documents(
    open_store: OpenStore, projection: type[SingleStreamProjection[Task]], lifecycle: ProjectionLifecycle
) -> None:
    store = await open_store(lambda store: store.projections.add(projection(), lifecycle))
    store.events.register(Noted)
    async with store.lightweight_session() as session:
        session.store(User(id="ann", name="Ann Lee"), User(id="bob", name="Bob Hall"))
        await session.save_changes()
    stream = await append(store, uuid4(), Noted(), Assigned(user="bob"), Assigned(user="ann"))
    assert await current(store, Task, stream, lifecycle) == Task(id=stream, assignee="Ann Lee")
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Task, stream)
        assert fetched.aggregate == Task(id=stream, assignee="Ann Lee")
        # What was looked up is not part of the event.
        event = (await session.events.fetch_stream(stream))[-1]
        assert event.data == Assigned(user="ann")


async def test_the_daemon_enriches_the_events_of_all_documents_at_once(open_store: OpenStore) -> None:
    projection = Enriched()
    store = await open_store(lambda store: store.projections.add(projection, ProjectionLifecycle.ASYNC))
    store.events.register(Noted)
    for _ in range(3):
        await append(store, uuid4(), Noted(), Assigned(user="ann"), Assigned(user="bob"))
    async with store.projection_daemon() as daemon:
        await daemon.catch_up()
    assert projection.batches == [6]


class Hired(BaseModel):
    departments: list[str]


class Department(BaseModel):
    id: str
    people: int = 0


class Departments(MultiStreamProjection[Department]):
    def __init__(self) -> None:
        super().__init__()
        self.identities(Hired, lambda event: event.departments)

    def evolve(self, department: Department | None, name: str, _: Event[Hired]) -> Department:
        # The event alone does not tell which of its departments this is.
        department = department or Department(id=name)
        department.people += 1
        return department


class Dissolved(BaseModel):
    department: str


class Offices(MultiStreamProjection[Department]):
    def __init__(self) -> None:
        super().__init__()
        self.identities(Hired, lambda event: event.departments)
        self.identity(Dissolved, lambda event: event.department)

    def evolve(self, department: Department | None, name: str, event: Event[Hired | Dissolved]) -> Department | None:
        if isinstance(event.data, Dissolved):
            return None
        return Department(id=name, people=department.people + 1 if department else 1)


@pytest.mark.compliance(
    "MultiStreamProjectionCompliance.an_explicit_evolve_creates_the_document_again_after_a_delete_event_in_one_save_or_two",
    "MultiStreamProjectionCompliance.an_explicit_evolve_still_deletes_when_the_delete_event_comes_last",
    "MultiStreamProjectionCompliance.the_async_daemon_creates_the_document_again_after_a_delete_event_in_the_same_page",
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_a_deleted_document_can_come_back(open_store: OpenStore, lifecycle: ProjectionLifecycle) -> None:
    store = await open_store(lambda store: store.projections.add(Offices(), lifecycle))

    def hired(name: str) -> Hired:
        return Hired(departments=[name])

    def gone(name: str) -> Dissolved:
        return Dissolved(department=name)

    await append(store, uuid4(), hired("once"), hired("once"), hired("twice"), hired("last"))
    await append(store, uuid4(), gone("once"), hired("once"))
    await append(store, uuid4(), gone("twice"))
    if lifecycle is ProjectionLifecycle.INLINE:
        assert await load(store, Department, "twice") is None
    await append(store, uuid4(), hired("twice"), gone("last"), hired("last"), gone("last"))

    async def check() -> None:
        for name in ("once", "twice"):
            assert await load(store, Department, name) == Department(id=name, people=1)
        assert await load(store, Department, "last") is None

    if lifecycle is ProjectionLifecycle.ASYNC:
        await store.projection_daemon().catch_up()
    await check()
    await store.projection_daemon().rebuild(Offices)
    await check()


async def test_documents_of_many_streams_get_their_id(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Departments(), ProjectionLifecycle.INLINE))
    await append(store, uuid4(), Hired(departments=["Sales", "Support"]))
    await append(store, uuid4(), Hired(departments=["Sales"]))
    assert await load(store, Department, "Sales") == Department(id="Sales", people=2)
    assert await load(store, Department, "Support") == Department(id="Support", people=1)


class Start(BaseModel):
    pass


class Increment(BaseModel):
    pass


class End(BaseModel):
    pass


class EndForGood(BaseModel):
    pass


class Restart(BaseModel):
    pass


type Switch = Start | Increment | End | EndForGood | Restart


class Machine(BaseModel):
    id: UUID
    count: int = 0
    is_on: bool = True


class Machines(SingleStreamProjection[Machine]):
    """Like ``StartAndStopProjection`` of Marten."""

    def determine_action(
        self, machine: Machine | None, machine_id: UUID, events: Sequence[Event[Switch]]
    ) -> tuple[Machine | None, ActionType]:
        action = ActionType.STORE
        if machine is None and not any(isinstance(event.data, Start) for event in events):
            return None, ActionType.NOTHING
        for event in events:
            match event.data:
                case Start():
                    machine = Machine(id=machine_id)
                case Increment() if machine and machine.is_on:
                    machine.count += 1
                case End() if machine:
                    machine.is_on = False
                    action = ActionType.STORE_THEN_SOFT_DELETE
                case Restart() if machine:
                    machine.is_on = True
                    action = ActionType.UNDELETE_AND_STORE
                case EndForGood():
                    return machine, ActionType.HARD_DELETE
        if machine and not machine.is_on and action is ActionType.STORE:
            return machine, ActionType.NOTHING
        return machine, action


def soft_deleted(lifecycle: ProjectionLifecycle) -> Callable[[DocumentStore], object]:
    def register(store: DocumentStore) -> None:
        store.projections.add(Machines(), lifecycle)
        store.documents.register(Machine, soft_deleted=True)

    return register


@pytest.mark.baseline(
    "EventSourcingTests.using_custom_aggregate_with_soft_deletes_and_update_only_events.update_only_when_aggregate_does_not_exist",
    "EventSourcingTests.using_custom_aggregate_with_soft_deletes_and_update_only_events.start_and_increment",
    "EventSourcingTests.using_custom_aggregate_with_soft_deletes_and_update_only_events.trigger_initial_delete",
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC], ids=["inline", "async"])
async def test_documents_can_be_deleted_and_come_back(open_store: OpenStore, lifecycle: ProjectionLifecycle) -> None:
    store = await open_store(soft_deleted(lifecycle))

    async def state(*events: BaseModel) -> tuple[int | None, int | None]:
        """The count in the document, and among those that are not deleted."""
        await append(store, stream, *events)
        if lifecycle is ProjectionLifecycle.ASYNC:
            async with store.projection_daemon() as daemon:
                await daemon.catch_up()
        async with store.query_session() as session:
            document, visible = await session.load(Machine, stream), await session.query(Machine).to_list()
        return document.count if document else None, visible[0].count if visible else None

    stream = uuid4()
    assert await state(Increment()) == (None, None)
    assert await state(Start(), Increment()) == (1, 1)
    assert await state(Increment(), End(), Increment()) == (2, None)
    assert await state(Increment()) == (2, None)
    assert await state(Restart(), Increment()) == (3, 3)
    assert await state(EndForGood()) == (None, None)


@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC], ids=["inline", "async"])
async def test_other_projections_do_not_continue_a_deleted_document(
    open_store: OpenStore, lifecycle: ProjectionLifecycle
) -> None:
    """It is as if the document were gone, so that live aggregates are the same."""

    def register(store: DocumentStore) -> None:
        store.projections.add(Accounts(), lifecycle)
        store.projections.add(Departments(), lifecycle)
        store.documents.register(Account, soft_deleted=True)
        store.documents.register(Department, soft_deleted=True)

    store = await open_store(register)
    stream = await append(store, uuid4(), Opened(owner="Ann"), Posted(amount=5), Hired(departments=["Sales"]))
    assert await current(store, Account, stream, lifecycle) is not None
    await append(store, stream, Closed())
    async with store.lightweight_session() as session:
        # Before the daemon knows of it, too.
        assert await session.events.fetch_latest(Account, stream) is None
        session.delete(Department, "Sales")
        await session.save_changes()
    if lifecycle is ProjectionLifecycle.ASYNC:
        await store.projection_daemon().catch_up()
    async with store.query_session() as session:
        assert await session.query(Account).to_list() == []
        # Soft-deleted documents can still be loaded.
        assert await session.load(Account, stream) is not None
        assert await session.events.fetch_latest(Account, stream) is None
    await append(store, stream, Posted(amount=7), Hired(departments=["Sales"]))
    async with store.query_session() as session:
        assert await session.events.fetch_latest(Account, stream) is None
    if lifecycle is ProjectionLifecycle.ASYNC:
        await store.projection_daemon().catch_up()
    async with store.query_session() as session:
        assert await session.query(Account).to_list() == []
        assert await session.query(Department).to_list() == [Department(id="Sales", people=1)]
    await append(store, stream, Opened(owner="Bob"))
    latest = await current(store, Account, stream, lifecycle)
    assert latest == Account(id=stream, owner="Bob", version=7)
    async with store.query_session() as session:
        assert len(await session.query(Account).to_list()) == 1
    async with store.lightweight_session() as session:
        session.delete(Account, stream)
        await session.save_changes()
        session.events.append(stream, Posted(amount=1))
        await session.save_changes()
        assert await session.events.fetch_latest(Account, stream) is None


async def test_live_aggregates_can_decide_too(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Machines(), ProjectionLifecycle.LIVE))
    stream = await append(store, uuid4(), Start(), Increment(), End())
    async with store.query_session() as session:
        assert await session.events.fetch_latest(Machine, stream) == Machine(id=stream, count=1, is_on=False)
    await append(store, stream, EndForGood())
    async with store.query_session() as session:
        assert await session.events.fetch_latest(Machine, stream) is None


async def test_rebuilds_decide_again(open_store: OpenStore) -> None:
    store = await open_store(soft_deleted(ProjectionLifecycle.INLINE))
    ended, gone = await append(store, uuid4(), Start(), End()), await append(store, uuid4(), Start(), EndForGood())
    async with store.lightweight_session() as session:
        session.store(Machine(id=ended, count=99), Machine(id=gone))
        await session.save_changes()
    for stream in (ended, gone):
        await store.rebuild_single_stream(Machine, stream)
    assert await load(store, Machine, ended) == Machine(id=ended, is_on=False)
    assert await load(store, Machine, gone) is None
    async with store.query_session() as session:
        assert await session.query(Machine).to_list() == []
    await store.projection_daemon().rebuild(Machine)
    assert await load(store, Machine, ended) == Machine(id=ended, is_on=False)


async def test_some_actions_need_soft_deletes(open_store: OpenStore) -> None:
    store = await open_store(lambda store: store.projections.add(Machines(), ProjectionLifecycle.INLINE))
    with pytest.raises(ConfigurationError, match="needs soft deletes, which Machine does not have"):
        await append(store, uuid4(), Start(), End())


class Both(SingleStreamProjection[Account]):
    def evolve(self, account: Account | None, _: UUID, __: Event[Any]) -> Account | None:
        return account

    async def evolve_async(self, account: Account | None, _: UUID, __: QuerySession, ___: Event[Any]) -> Account | None:
        return account


class Mixed(SingleStreamProjection[Account]):
    def evolve(self, account: Account | None, _: UUID, __: Event[Any]) -> Account | None:
        return account

    @applies
    def on_posted(self, event: Posted, account: Account) -> None:
        pass


class TooFew(SingleStreamProjection[Account]):
    def evolve(self, account: Account | None, _: Event[Any]) -> Account | None:  # type: ignore[override]
        return account


class HalfMetadata(SingleStreamProjection[Account]):
    def evolve(self, account: Account | None, _: UUID, __: Event[Opened] | Posted) -> Account | None:
        return account


@pytest.mark.parametrize(
    ("projection", "problem"),
    [
        (Both, "must override only one of evolve and evolve_async"),
        (Mixed, "takes all events, so there can be no create, @applies or should_delete method"),
        (TooFew, r"must be evolve\(self, snapshot, identity, event\)"),
        (HalfMetadata, r"must take Event\[...\] for all types of events, or for none"),
    ],
)
async def test_refuses_methods_that_cannot_work(
    marten_databases: MartenDatabases, projection: type[SingleStreamProjection[Account]], problem: str
) -> None:
    store = DocumentStore(marten_databases.empty())
    with pytest.raises(ConfigurationError, match=problem):
        store.projections.add(projection(), ProjectionLifecycle.INLINE)
