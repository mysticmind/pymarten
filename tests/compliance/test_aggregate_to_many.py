"""Ports ``AggregateToManyCompliance``."""

from collections.abc import AsyncIterator, Sequence
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    Event,
    EventGrouping,
    MultiStreamProjection,
    ProjectionLifecycle,
    QuerySession,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases
from tests.loose import fields

e = fields(Event)


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"AggregateToManyCompliance.{name}" for name in names))


class Deposited(BaseModel):
    account: UUID
    amount: int


class Frozen(BaseModel):
    account: UUID


class Balance(BaseModel):
    id: UUID
    amount: int = 0


class Balances(MultiStreamProjection[Balance]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Deposited, lambda event: event.account)
        self.identity(Frozen, lambda event: event.account)

    @applies
    def on_deposited(self, event: Deposited, balance: Balance) -> None:
        balance.amount += event.amount

    def should_delete(self, _: Frozen) -> bool:
        return True


class PointsEarned(BaseModel):
    card: UUID
    points: int


class CardOwner(BaseModel):
    id: UUID
    member: UUID


class Loyalty(BaseModel):
    id: UUID
    points: int = 0


class Loyalties(MultiStreamProjection[Loyalty]):
    def __init__(self) -> None:
        super().__init__()
        self.custom_grouping(self.by_member)

    async def by_member(self, session: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
        for event in events:
            if isinstance(event.data, PointsEarned) and (owner := await session.load(CardOwner, event.data.card)):
                grouping.add_event(owner.member, event)

    @applies
    def on_earned(self, event: PointsEarned, loyalty: Loyalty) -> None:
        loyalty.points += event.points


class PerStream(BaseModel):
    id: UUID
    version: int = 0
    total: int = 0

    @applies
    def on_deposited(self, event: Deposited) -> None:
        self.total += event.amount


class Unrelated(BaseModel):
    id: UUID


@pytest.fixture(params=[TenancyStyle.SINGLE, TenancyStyle.CONJOINED])
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(tenancy=request.param, auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.add(Balances(), ProjectionLifecycle.ASYNC)
        store.projections.add(Loyalties(), ProjectionLifecycle.ASYNC)
        store.projections.snapshot(PerStream, SnapshotLifecycle.ASYNC)
        yield store


async def save(store: DocumentStore, stream: UUID, *events: BaseModel, tenant: str = "a") -> None:
    async with store.lightweight_session(tenant=tenant_of(store, tenant)) as session:
        session.events.append(stream, *events)
        await session.save_changes()


def tenant_of(store: DocumentStore, tenant: str = "a") -> str | None:
    return tenant if store.options.tenancy is TenancyStyle.CONJOINED else None


@ports(
    "fans_a_cross_stream_query_out_to_one_aggregate_per_identity",
    "excludes_aggregates_that_should_delete",
    "empty_query_returns_empty_list",
)
async def test_one_aggregate_for_each_identity(store: DocumentStore) -> None:
    one, two, other, gone, first, second = (uuid4() for _ in range(6))
    await save(store, first, Deposited(account=one, amount=100), Deposited(account=two, amount=50))
    await save(store, second, Deposited(account=one, amount=25), Deposited(account=gone, amount=9))
    await save(store, second, Frozen(account=gone))
    await save(store, uuid4(), Deposited(account=other, amount=1))
    async with store.query_session(tenant=tenant_of(store)) as session:
        events = session.events.query_all_raw_events().where(e.stream_id.in_([first, second]))
        assert await events.aggregate_to_many(Balance) == [Balance(id=one, amount=125), Balance(id=two, amount=50)]
        assert await events.aggregate_to_many(PerStream) == [
            PerStream(id=first, version=2, total=150),
            PerStream(id=second, version=3, total=34),
        ]
        assert await events.where(e.stream_id == uuid4()).aggregate_to_many(Balance) == []
        assert await session.query(Balance).count() == 0


@ports("enrichment_reads_reference_data_from_the_live_session")
async def test_the_projection_can_read_documents(store: DocumentStore) -> None:
    cards, one, two = [uuid4() for _ in range(3)], uuid4(), uuid4()
    async with store.lightweight_session(tenant=tenant_of(store)) as session:
        session.store(*(CardOwner(id=card, member=member) for card, member in zip(cards, (one, one, two), strict=True)))
        await session.save_changes()
        session.events.append(
            uuid4(), *(PointsEarned(card=card, points=points) for card, points in zip(cards, (10, 5, 20), strict=True))
        )
        await session.save_changes()
        loyalties = await session.events.query_all_raw_events().aggregate_to_many(Loyalty)
    assert loyalties == [Loyalty(id=one, points=15), Loyalty(id=two, points=20)]


@ports("throws_when_no_projection_produces_the_aggregate_type")
async def test_refusals(store: DocumentStore) -> None:
    async with store.query_session(tenant=tenant_of(store)) as session:
        with pytest.raises(ConfigurationError, match="no registered projection builds Unrelated"):
            await session.events.query_all_raw_events().aggregate_to_many(Unrelated)
        with pytest.raises(ConfigurationError, match="needs whole events"):
            await session.events.query_raw_event_data_only(Deposited).aggregate_to_many(Balance)


@pytest.mark.parametrize("store", [TenancyStyle.CONJOINED], indirect=True)
async def test_tenants_stay_apart(store: DocumentStore) -> None:
    account = uuid4()
    await save(store, uuid4(), Deposited(account=account, amount=1), tenant="a")
    await save(store, uuid4(), Deposited(account=account, amount=2), tenant="b")
    async with store.query_session(tenant="a") as session:
        balances = await session.events.query_all_raw_events().for_all_tenants().aggregate_to_many(Balance)
    assert sorted(balance.amount for balance in balances) == [1, 2]
