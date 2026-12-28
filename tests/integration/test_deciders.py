"""The decider pattern: pure functions that decide on events and evolve the state."""

import asyncio
from collections.abc import Callable, Iterator
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    Decision,
    DocumentStore,
    Event,
    EventTag,
    NaturalKey,
    NewEvent,
    SnapshotLifecycle,
    StoreOptions,
    TagQuery,
    natural_key_source,
)
from tests.database import MartenDatabases


class Number(RootModel[str], frozen=True):
    pass


class Opened(BaseModel):
    number: Number


class Deposited(BaseModel):
    amount: int


class Withdrawn(BaseModel):
    amount: int


class Closed(BaseModel):
    pass


type AccountEvent = Opened | Deposited | Withdrawn | Closed


class Account(BaseModel, frozen=True):
    id: UUID
    number: Annotated[Number, NaturalKey()]
    balance: int = 0
    version: int = 0

    @natural_key_source
    @staticmethod
    def number_of(event: Opened) -> Number:
        return event.number

    @classmethod
    def evolve(cls, account: Account | None, event: Event[AccountEvent]) -> Account | None:
        match event.data:
            case Opened(number=number):
                return cls(id=event.stream_id, number=number)  # type: ignore[arg-type]
            case Deposited(amount=amount) if account:
                return account.model_copy(update={"balance": account.balance + amount})
            case Withdrawn(amount=amount) if account:
                return account.model_copy(update={"balance": account.balance - amount})
            case Closed():
                return None
        return account


class Open(BaseModel):
    number: Number
    deposit: int = 0


class Withdraw(BaseModel):
    amount: int


class Close(BaseModel):
    pass


class RefusedError(Exception):
    pass


def decide(command: Open | Withdraw | Close, account: Account | None) -> Iterator[AccountEvent]:
    match command:
        case Open(number=number, deposit=deposit) if account is None:
            yield Opened(number=number)
            if deposit:
                yield Deposited(amount=deposit)
        case Withdraw(amount=amount) if account and account.balance >= amount:
            yield Withdrawn(amount=amount)
        case Close() if account:
            if account.balance:
                yield Withdrawn(amount=account.balance)
            yield Closed()
        case _:
            raise RefusedError(command)


type MakeStore = Callable[..., DocumentStore]


@pytest.fixture
def make_store(marten_databases: MartenDatabases) -> MakeStore:
    def make(lifecycle: SnapshotLifecycle | None = None) -> DocumentStore:
        options = StoreOptions(schema=f"decide_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
        store = DocumentStore(marten_databases.empty(), options)
        if lifecycle:
            store.projections.snapshot(Account, lifecycle)
        else:
            store.projections.live_stream_aggregation(Account)
        return store

    return make


def test_deciding_needs_no_database() -> None:
    account = Account(id=uuid4(), number=Number("a"), balance=5)
    assert list(decide(Withdraw(amount=5), account)) == [Withdrawn(amount=5)]
    with pytest.raises(RefusedError):
        list(decide(Withdraw(amount=6), account))


@pytest.mark.parametrize("lifecycle", [None, *SnapshotLifecycle])
async def test_the_life_of_a_stream(make_store: MakeStore, lifecycle: SnapshotLifecycle | None) -> None:
    stream_id, number = uuid4(), Number("a-17")
    async with make_store(lifecycle) as store:
        opened = await store.decide(Account, stream_id, decide, Open(number=number, deposit=10))
        assert (opened.id, opened.current_version, opened.aggregate) == (stream_id, 2, None)
        assert [event.data for event in opened.events] == [Opened(number=number), Deposited(amount=10)]
        with pytest.raises(RefusedError):
            await store.decide(Account, stream_id, decide, Withdraw(amount=11))

        by_key = await store.decide(Account, number, decide, Withdraw(amount=3))
        assert (by_key.id, by_key.current_version) == (stream_id, 3)
        async with store.lightweight_session() as session:
            expected = Account(id=stream_id, number=number, balance=7, version=3)
            assert await session.events.fetch_latest(Account, stream_id) == expected
            assert await session.events.aggregate_stream(Account, stream_id) == expected
            await session.events.decide(Account, stream_id, decide, Withdraw(amount=7))
            assert await session.events.fetch_latest(Account, stream_id) == expected
            await session.save_changes()
        await store.decide(Account, stream_id, decide, Close())
        async with store.query_session() as query:
            assert await query.events.fetch_latest(Account, stream_id) is None


async def test_a_conflict_is_decided_again(make_store: MakeStore) -> None:
    stream_id = uuid4()
    async with make_store(SnapshotLifecycle.INLINE) as store:
        await store.decide(Account, stream_id, decide, Open(number=Number("a"), deposit=3))

        async def withdraw() -> bool:
            try:
                await store.decide(Account, stream_id, decide, Withdraw(amount=1), retries=20)
            except RefusedError:
                return False
            return True

        assert sum(await asyncio.gather(*[withdraw() for _ in range(6)])) == 3
        async with store.query_session() as query:
            account = await query.events.fetch_latest(Account, stream_id)
            assert account is not None
            assert account.balance == 0


async def test_when_to_give_up(make_store: MakeStore) -> None:
    stream_id = uuid4()
    async with make_store() as store:
        states: list[int] = []
        loop = asyncio.get_running_loop()

        def slow(_: Close, account: Account | None) -> Deposited:
            assert account is not None
            states.append(account.balance)
            asyncio.run_coroutine_threadsafe(interfere(), other_loop).result(10)
            return Deposited(amount=100)

        async def interfere() -> None:
            async with DocumentStore(store_conninfo, store.options) as other, other.lightweight_session() as session:
                session.events.append(stream_id, Deposited(amount=1))
                await session.save_changes()

        store_conninfo = store._conninfo
        other_loop = asyncio.new_event_loop()
        runner = loop.run_in_executor(None, other_loop.run_forever)
        try:
            await store.decide(Account, stream_id, decide, Open(number=Number("a")))
            with pytest.raises(ConcurrencyError):
                await store.decide(Account, stream_id, slow, Close(), retries=2)
            assert states == [0, 1, 2]
            with pytest.raises(ConcurrencyError):
                await store.decide(Account, stream_id, slow, Close(), expected_version=1)
            assert states == [0, 1, 2]
            with pytest.raises(ConcurrencyError):
                await store.decide(Account, stream_id, slow, Close(), expected_version=4)
            assert states == [0, 1, 2, 3]
        finally:
            other_loop.call_soon_threadsafe(other_loop.stop)
            await runner
            other_loop.close()


async def test_what_a_decider_can_return(make_store: MakeStore) -> None:
    stream_id = uuid4()
    one = Deposited(amount=1)
    async with make_store() as store:
        cases: list[tuple[Decision, int]] = [
            (one, 1),
            (NewEvent(one), 1),
            ([one, NewEvent(one)], 2),
            (None, 0),
            ([], 0),
        ]

        def give(decision: Decision, _: Account | None) -> Decision:
            return decision

        for decision, count in cases:
            stream = await store.decide(Account, stream_id, give, decision)
            assert len(stream.events) == count

        async def late(_: None, __: Account | None) -> None:
            pass

        wrong: list[tuple[Any, str]] = [
            (late, "must not be async"),
            (lambda _, __: 5, "must return events or None, not 5"),
            (lambda _, __: ["x"], "not a list with 'x'"),
        ]
        for function, problem in wrong:
            with pytest.raises(ConfigurationError, match=problem):
                await store.decide(Account, stream_id, function, None)


class CourseId(RootModel[UUID], frozen=True):
    pass


class Enrolled(BaseModel):
    course: Annotated[CourseId, EventTag()]


class Enrollments(BaseModel, frozen=True):
    count: int = 0

    @staticmethod
    def evolve(state: Enrollments | None, _: Enrolled) -> Enrollments:
        return Enrollments(count=(state.count if state else 0) + 1)


def enroll(course: CourseId, state: Enrollments | None) -> Enrolled:
    if state is not None and state.count >= 2:
        raise RefusedError
    return Enrolled(course=course)


async def test_deciding_on_events_of_many_streams(make_store: MakeStore) -> None:
    store = make_store()
    store.events.register_tag(CourseId, "course")
    course = CourseId(uuid4())
    async with store:
        query = TagQuery(course)
        results = await asyncio.gather(
            *[store.decide_by_tags(Enrollments, query, enroll, course, retries=20) for _ in range(5)],
            return_exceptions=True,
        )
        assert sorted(type(result).__name__ for result in results) == ["EventBoundary"] * 2 + ["RefusedError"] * 3


def test_mistakes_in_evolve() -> None:
    class NoResult(BaseModel):
        id: UUID

        @classmethod
        def evolve(cls, state: NoResult | None, event: Opened) -> None:
            pass

    class NoState(BaseModel):
        id: UUID

        @classmethod
        def evolve(cls, event: Opened) -> NoState:
            raise NotImplementedError

    for model, problem in ((NoResult, "must return the next state"), (NoState, r"must be evolve\(cls, state, event\)")):
        with pytest.raises(ConfigurationError, match=problem):
            DocumentStore("", StoreOptions()).projections.snapshot(model, SnapshotLifecycle.INLINE)


class Counter(BaseModel):
    """Not frozen, so nothing keeps a decider from changing it."""

    id: UUID
    count: int = 0

    @classmethod
    def evolve(cls, state: Counter | None, event: Event[Deposited]) -> Counter:
        before = state.count if state else 0
        return cls(id=event.stream_id, count=before + event.data.amount)  # type: ignore[arg-type]


def meddle(amount: int, state: Counter | None) -> Deposited:
    if state is not None:
        state.count += 1000
    return Deposited(amount=amount)


@pytest.mark.baseline(
    "EventSourcingTests.fetching_inline_aggregates_for_writing.decider_pattern_snapshot_matches_event_rebuild_4509"
)
@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("lifecycle", SnapshotLifecycle)
@pytest.mark.parametrize("kind", ["lightweight", "identity", "dirty_tracked"])
async def test_a_decider_that_changes_the_state_does_no_harm(
    make_store: MakeStore, lifecycle: SnapshotLifecycle, kind: str, *, cached: bool
) -> None:
    store = make_store()
    store.projections.snapshot(Counter, lifecycle)
    if cached:
        store.events.cache_for_writing(Counter)
    stream_id = uuid4()
    async with store:
        for _ in range(3):
            async with getattr(store, f"{kind}_session")() as session:
                await session.events.decide(Counter, stream_id, meddle, 1)
                await session.save_changes()
                await session.events.decide(Counter, stream_id, meddle, 1)
                await session.save_changes()
        await store.projection_daemon().catch_up()
        async with store.query_session() as query:
            assert await query.load(Counter, stream_id) == Counter(id=stream_id, count=6)
            assert await query.events.aggregate_stream(Counter, stream_id) == Counter(id=stream_id, count=6)
