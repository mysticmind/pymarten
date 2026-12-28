"""Projections of random streams, which must not depend on how and when they run."""

import asyncio
from collections.abc import AsyncIterator, Callable
from random import Random
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    DocumentStore,
    Event,
    EventProjection,
    MultiStreamProjection,
    ProjectionLifecycle,
    SingleStreamProjection,
    StoreOptions,
    applies,
    projects,
)
from tests.database import MartenDatabases


class Opened(BaseModel):
    owner: str


class Paid(BaseModel):
    amount: int
    to: list[str] = []


class Renamed(BaseModel):
    owner: str


class Closed(BaseModel):
    pass


type Happened = Opened | Paid | Renamed | Closed


class Account(BaseModel):
    id: UUID
    owner: str = ""
    total: int = 0
    history: list[int] = []


class AsyncAccount(Account):
    pass


class LiveAccount(Account):
    pass


class Receiver(BaseModel):
    id: str
    total: int = 0
    payments: list[str] = []


class AsyncReceiver(Receiver):
    pass


class Payment(BaseModel):
    id: UUID
    amount: int


class AsyncPayment(Payment):
    pass


class Accounts[T: Account](SingleStreamProjection[T]):
    @applies
    def opened(self, event: Event[Opened], account: T) -> None:
        account.owner = event.data.owner
        account.history.append(event.version)

    @applies
    def paid(self, event: Event[Paid], account: T) -> None:
        account.total += event.data.amount
        account.history.append(event.version)

    @applies
    def renamed(self, event: Renamed, account: T) -> T:
        return account.model_copy(update={"owner": event.owner})

    def should_delete(self, event: Closed) -> bool:
        return isinstance(event, Closed)


class InlineAccounts(Accounts[Account]):
    pass


class LaterAccounts(Accounts[AsyncAccount]):
    pass


class LiveAccounts(Accounts[LiveAccount]):
    pass


class Receivers[T: Receiver](MultiStreamProjection[T]):
    def __init__(self) -> None:
        super().__init__()
        self.identities(Paid, lambda event: event.to)

    @applies
    def paid(self, event: Event[Paid], receiver: T) -> None:
        receiver.total += event.data.amount
        receiver.payments.append(f"{event.stream_id} {event.version}")


class InlineReceivers(Receivers[Receiver]):
    pass


class LaterReceivers(Receivers[AsyncReceiver]):
    pass


class InlinePayments(EventProjection):
    @projects
    def paid(self, event: Event[Paid]) -> Payment | None:
        return Payment(id=event.id, amount=event.data.amount) if event.data.amount > 0 else None


class LaterPayments(EventProjection):
    @projects
    def paid(self, event: Event[Paid]) -> AsyncPayment | None:
        return AsyncPayment(id=event.id, amount=event.data.amount) if event.data.amount > 0 else None


def folded(stream_id: UUID, events: list[Happened]) -> Account | None:
    """What an account should be."""
    account: Account | None = None
    for version, event in enumerate(events, 1):
        if isinstance(event, Closed):
            account = None
            continue
        account = account or Account(id=stream_id)
        match event:
            case Opened():
                account.owner = event.owner
                account.history.append(version)
            case Paid():
                account.total += event.amount
                account.history.append(version)
            case Renamed():
                account.owner = event.owner
    return account


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"random_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        for inline in (InlineAccounts(), InlineReceivers(), InlinePayments()):
            store.projections.add(inline, ProjectionLifecycle.INLINE)
        for later in (LaterAccounts(), LaterReceivers(), LaterPayments()):
            store.projections.add(later, ProjectionLifecycle.ASYNC)
        store.projections.add(LiveAccounts(), ProjectionLifecycle.LIVE)
        yield store


async def check(store: DocumentStore, streams: dict[UUID, list[Happened]], *, in_order: bool) -> None:
    expected = {key: account.model_dump() for key, events in streams.items() if (account := folded(key, events))}
    payments = sorted(
        event.amount for events in streams.values() for event in events if isinstance(event, Paid) and event.amount > 0
    )
    async with store.query_session() as session:
        for model in (Account, AsyncAccount):
            found = await session.query(model).to_list()
            assert {account.id: account.model_dump() for account in found} == expected, model
        for key in streams:
            live = await session.events.aggregate_stream(LiveAccount, key)
            assert (live and live.model_dump()) == expected.get(key)
        stored = await session.events.query_all_raw_events().to_list()
        receivers: dict[str, Receiver] = {}
        for event in stored:
            if isinstance(event.data, Paid):
                for name in dict.fromkeys(event.data.to):
                    receiver = receivers.setdefault(name, Receiver(id=name))
                    receiver.total += event.data.amount
                    receiver.payments.append(f"{event.stream_id} {event.version}")
        for kind in (Receiver, AsyncReceiver):
            built = {receiver.id: receiver for receiver in await session.query(kind).to_list()}
            assert built.keys() == receivers.keys()
            for name, receiver in receivers.items():
                assert built[name].total == receiver.total
                if in_order or kind is AsyncReceiver:
                    assert built[name].payments == receiver.payments, kind
                else:
                    # Inline projections see events when they are saved, and sessions can overtake each other.
                    assert sorted(built[name].payments) == sorted(receiver.payments)
        for single in (Payment, AsyncPayment):
            assert sorted(payment.amount for payment in await session.query(single).to_list()) == payments, single


@pytest.mark.parametrize("seed", [1, 2, 3])
async def test_every_way_gives_the_same(store: DocumentStore, seed: int) -> None:
    random = Random(seed)  # noqa: S311
    names = ["Ann", "Bob", "Cy", "Di"]
    streams: dict[UUID, list[Happened]] = {uuid4(): [] for _ in range(8)}
    make: list[Callable[[], Happened]] = [
        lambda: Opened(owner=random.choice(names)),
        lambda: Paid(amount=random.randint(-3, 9), to=random.choices(names, k=random.randint(0, 3))),
        lambda: Paid(amount=random.randint(-3, 9), to=[random.choice(names)]),
        lambda: Renamed(owner=random.choice(names)),
        Closed,
    ]

    async def work(keys: list[UUID]) -> None:
        for _ in range(12):
            added = {key: [random.choice(make)() for _ in range(random.randint(1, 4))] for key in keys}
            while True:
                async with store.lightweight_session() as session:
                    for key, events in added.items():
                        if random.random() < 0.5:
                            session.events.append(key, *events)
                        else:
                            stream = await session.events.fetch_for_writing(random.choice([Account, LiveAccount]), key)
                            stream.append(*events)
                    try:
                        await session.save_changes()
                    except ConcurrencyError:
                        continue
                break
            for key, events in added.items():
                streams[key] += events

    keys = [*streams]
    async with store.projection_daemon() as daemon:
        # Streams of their own, but documents that all of them change.
        await asyncio.gather(*(work(keys[i : i + 2]) for i in range(0, 8, 2)))
        await daemon.catch_up()
        await check(store, streams, in_order=False)
    await store.projection_daemon().rebuild_all()
    await check(store, streams, in_order=True)
