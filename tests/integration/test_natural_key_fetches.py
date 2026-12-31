"""Every way to fetch a stream by its natural key, in every lifecycle and with both types of stream ids."""

from collections.abc import AsyncIterator, Awaitable, Callable
from decimal import Decimal
from typing import Annotated, Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    DuplicateNaturalKeyError,
    MappedNaturalKey,
    NaturalKey,
    ProjectionLifecycle,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    natural_key_source,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

FETCHING = "fetching_by_natural_key"
SAMPLES = "natural_key_documentation_samples"
UNIQUE = "natural_key_uniqueness"
MAPPED = "mapped_and_async_natural_keys"


def baseline(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"EventSourcingTests.{suite}.{name}" for name in names))


class Number(RootModel[str], frozen=True):
    pass


class Placed(BaseModel):
    number: Number | None
    customer: str


class ItemAdded(BaseModel):
    price: Decimal


class Renumbered(BaseModel):
    number: Number


class _Order(BaseModel):
    version: int = 0
    number: Annotated[Number | None, NaturalKey()] = None
    customer: str = ""
    total: Decimal = Decimal(0)

    @natural_key_source
    @applies
    def on_placed(self, event: Placed) -> None:
        self.number, self.customer = event.number, event.customer

    @natural_key_source
    @applies
    def on_renumbered(self, event: Renumbered) -> None:
        self.number = event.number

    @applies
    def on_item(self, event: ItemAdded) -> None:
        self.total += event.price


class GuidOrder(_Order):
    id: UUID


class KeyedOrder(_Order):
    id: str


class GuidItems(BaseModel):
    """Another view of the same streams, found by the key of the order."""

    id: UUID
    number: Annotated[Number | None, MappedNaturalKey(GuidOrder)] = None
    items: int = 0

    @applies
    def on_placed(self, event: Placed | Renumbered) -> None:
        self.number = event.number

    @applies
    def on_item(self, _: ItemAdded) -> None:
        self.items += 1


class Orders:
    def __init__(self, store: DocumentStore, lifecycle: ProjectionLifecycle) -> None:
        self.store = store
        self.lifecycle = lifecycle
        self.by_guid = store.options.stream_identity is StreamIdentity.GUID
        self.tenant = "acme" if store.options.tenancy is TenancyStyle.CONJOINED else None
        self.model: type[GuidOrder | KeyedOrder] = GuidOrder if self.by_guid else KeyedOrder

    async def append(self, stream: StreamId, *events: BaseModel, tenant: str | None = None) -> None:
        async with self.store.lightweight_session(tenant=tenant or self.tenant) as session:
            session.events.append(stream, *events)
            await session.save_changes()

    async def place(self, number: str, *prices: int, tenant: str | None = None) -> StreamId:
        stream: StreamId = uuid4() if self.by_guid else f"order/{uuid4()}"
        items = [ItemAdded(price=Decimal(price)) for price in prices]
        await self.append(stream, Placed(number=Number(number), customer="Alice"), *items, tenant=tenant)
        return stream

    async def catch_up(self) -> None:
        if self.lifecycle is ProjectionLifecycle.ASYNC:
            await self.store.projection_daemon().catch_up()

    async def latest(self, number: str) -> _Order | None:
        async with self.store.query_session(tenant=self.tenant) as session:
            return await session.events.fetch_latest(self.model, Number(number))


@pytest.fixture(params=ProjectionLifecycle, ids=lambda lifecycle: lifecycle.name.lower())
def lifecycle(request: pytest.FixtureRequest) -> Any:  # noqa: ANN401
    return request.param


@pytest.fixture(
    params=[
        (StreamIdentity.GUID, TenancyStyle.SINGLE),
        (StreamIdentity.STRING, TenancyStyle.SINGLE),
        (StreamIdentity.GUID, TenancyStyle.CONJOINED),
    ],
    ids=["guid", "string", "tenants"],
)
async def orders(
    request: pytest.FixtureRequest, marten_databases: MartenDatabases, lifecycle: ProjectionLifecycle
) -> AsyncIterator[Orders]:
    identity, tenancy = request.param
    options = StoreOptions(
        schema=f"key_fetches_{uuid4().hex}",
        stream_identity=identity,
        tenancy=tenancy,
        auto_create=AutoCreate.CREATE_OR_UPDATE,
    )
    store = DocumentStore(marten_databases.empty(), options)
    orders = Orders(store, lifecycle)
    if lifecycle is ProjectionLifecycle.LIVE:
        store.projections.live_stream_aggregation(orders.model)
    else:
        store.projections.snapshot(orders.model, SnapshotLifecycle[lifecycle.name])
    async with store:
        yield orders


type Fetch = Callable[[DocumentSession, type[_Order], Any], Awaitable[tuple[_Order | None, int | None]]]


async def for_writing(session: DocumentSession, model: type[_Order], key: Number) -> tuple[_Order | None, int | None]:
    stream = await session.events.fetch_for_writing(model, key)
    return stream.aggregate, stream.current_version


async def exclusively(session: DocumentSession, model: type[_Order], key: Number) -> tuple[_Order | None, int | None]:
    stream = await session.events.fetch_for_exclusive_writing(model, key)
    return stream.aggregate, stream.current_version


async def among_many(session: DocumentSession, model: type[_Order], key: Number) -> tuple[_Order | None, int | None]:
    [_, stream] = await session.events.fetch_many_for_writing(model, [Number("unknown"), key])
    return stream.aggregate, stream.current_version


async def the_latest(session: DocumentSession, model: type[_Order], key: Number) -> tuple[_Order | None, int | None]:
    order = await session.events.fetch_latest(model, key)
    return order, order.version if order else None


async def in_a_batch(session: DocumentSession, model: type[_Order], key: Number) -> tuple[_Order | None, int | None]:
    order, _ = await session.batch(
        session.events.fetch_latest(model, key), session.events.fetch_latest(model, Number("unknown"))
    )
    return order, order.version if order else None


@pytest.mark.compliance(
    "NaturalKeyCompliance.live_fetch_for_writing_by_natural_key",
    "NaturalKeyCompliance.live_fetch_latest_by_natural_key",
)
@baseline(
    FETCHING,
    "fetch_for_writing_existing_stream_by_natural_key",
    "fetch_latest_by_natural_key",
    "fetch_for_exclusive_writing_by_natural_key",
    "natural_key_with_wrapped_string_type",
    "live_fetch_for_writing_by_natural_key",
    "live_fetch_latest_by_natural_key",
    "string_identity_fetch_for_writing_by_natural_key",
)
@baseline("natural_key_fetch_matrix", "fetches_the_stream_by_its_key")
@baseline("async_fetch_by_natural_key_edge_cases", "an_async_aggregate_fetched_twice_in_one_session_is_folded_once")
@pytest.mark.parametrize("behind", [False, True], ids=["", "behind"])
@pytest.mark.parametrize("fetch", [for_writing, exclusively, among_many, the_latest, in_a_batch])
async def test_a_stream_is_found_by_its_key(orders: Orders, fetch: Fetch, *, behind: bool) -> None:
    stream = await orders.place("A-1", 10)
    await orders.place("A-2", 99)
    if orders.tenant:
        await orders.place("A-1", 77, tenant="globex")
    await orders.catch_up()
    if behind:
        await orders.append(stream, ItemAdded(price=Decimal(5)))
    expected: dict[str, object] = {"id": stream, "number": "A-1", "customer": "Alice"}
    expected |= {"total": 15, "version": 3} if behind else {"total": 10, "version": 2}
    async with orders.store.lightweight_session(tenant=orders.tenant) as session:
        for _ in range(2):
            order, version = await fetch(session, orders.model, Number("A-1"))
            assert order == orders.model.model_validate(expected)
            assert version == expected["version"]


@baseline(
    FETCHING,
    "fetch_for_writing_new_stream_by_natural_key_returns_null_aggregate",
    "fetch_for_writing_and_append_events_by_natural_key",
    "fetch_for_writing_with_expected_version_by_natural_key",
    "concurrent_fetches_by_natural_key_with_optimistic_concurrency",
)
async def test_writing_to_a_stream_by_its_key(orders: Orders) -> None:
    key = Number("A-1")
    async with orders.store.lightweight_session(tenant=orders.tenant) as session:
        new = await session.events.fetch_for_writing(orders.model, key)
        assert (new.aggregate, new.current_version) == (None, 0)
    await orders.place("A-1", 10)
    async with (
        orders.store.lightweight_session(tenant=orders.tenant) as first,
        orders.store.lightweight_session(tenant=orders.tenant) as second,
    ):
        for session in first, second:
            stream = await session.events.fetch_for_writing(orders.model, key, expected_version=2)
            stream.append(ItemAdded(price=Decimal(5)))
        await first.save_changes()
        with pytest.raises(ConcurrencyError):
            await second.save_changes()
    async with orders.store.lightweight_session(tenant=orders.tenant) as session:
        with pytest.raises(ConcurrencyError):
            await session.events.fetch_for_writing(orders.model, key, expected_version=2)
        stream = await session.events.fetch_for_writing(orders.model, key, expected_version=3)
        assert stream.aggregate is not None
        assert stream.aggregate.total == 15


@baseline("natural_key_fetch_matrix", "fetches_many_streams_by_their_keys")
@baseline("natural_key_fetch_many_for_writing", "fetches_many_by_natural_key_in_one_round_trip")
async def test_many_streams_by_their_keys(orders: Orders) -> None:
    first, second = await orders.place("A-1", 10), await orders.place("A-2", 20, 1)
    async with orders.store.lightweight_session(tenant=orders.tenant) as session:
        keys = [Number("A-2"), Number("A-3"), Number("A-1")]
        streams = await session.events.fetch_many_for_writing(orders.model, keys)
        assert [stream.current_version for stream in streams] == [3, 0, 2]
        assert [stream.aggregate and stream.aggregate.total for stream in streams] == [21, None, 10]
        assert (streams[0].id, streams[2].id) == (second, first)
        for stream in streams[0], streams[2]:
            stream.append(ItemAdded(price=Decimal(1)))
        await session.save_changes()
    totals = [order.total if (order := await orders.latest(number)) else None for number in ("A-1", "A-2", "A-3")]
    assert totals == [11, 22, None]


@baseline(FETCHING, "null_natural_key_value_is_silently_skipped")
async def test_a_key_that_comes_later(orders: Orders) -> None:
    stream: StreamId = uuid4() if orders.by_guid else "late"
    await orders.append(stream, Placed(number=None, customer="Frank"))
    await orders.append(stream, Renumbered(number=Number("A-9")))
    order = await orders.latest("A-9")
    assert order is not None
    assert (order.customer, order.version) == ("Frank", 2)


@baseline(
    UNIQUE,
    "several_streams_claiming_distinct_keys_in_one_batch_all_commit",
    "a_duplicate_inside_a_multi_claim_batch_is_refused_and_names_both_streams",
    "an_archived_streams_key_can_be_claimed_by_a_new_stream",
)
@baseline(SAMPLES, "a_second_stream_cannot_claim_a_key_in_use")
async def test_one_stream_per_key(orders: Orders) -> None:
    original = await orders.place("A-1", 10)
    ids: list[StreamId] = [uuid4() if orders.by_guid else str(uuid4()) for _ in range(3)]
    async with orders.store.lightweight_session(tenant=orders.tenant) as session:
        for number, stream in zip(("B-1", "A-1"), ids, strict=False):
            session.events.start_stream(stream, Placed(number=Number(number), customer="Bob"))
        with pytest.raises(DuplicateNaturalKeyError) as caught:
            await session.save_changes()
    error = caught.value
    assert (error.key, error.aggregate_type) == ("A-1", orders.model)
    assert (error.existing_stream_id, error.claiming_stream_id) == (original, ids[1])
    assert await orders.latest("B-1") is None

    async with orders.store.lightweight_session(tenant=orders.tenant) as session:
        session.events.archive_stream(original)
        await session.save_changes()
    async with orders.store.lightweight_session(tenant=orders.tenant) as session:
        for number, stream in zip(("A-1", "A-2", "A-3"), ids, strict=True):
            session.events.start_stream(stream, Placed(number=Number(number), customer="Bob"))
        session.events.append(ids[2], Renumbered(number=Number("A-3-revised")))
        await session.save_changes()
    found = [await orders.latest(number) for number in ("A-1", "A-2", "A-3-revised")]
    assert [order and order.model_dump()["id"] for order in found] == ids
    assert await orders.latest("A-3") is None


@baseline(MAPPED, "an_async_aggregate_that_owns_its_key_keeps_its_lookup_through_the_daemon_and_a_rebuild")
@baseline("natural_key_regressions", "rebuild_snapshot_should_populate_naturalkey_table")
async def test_a_rebuild_keeps_the_keys(orders: Orders) -> None:
    if orders.lifecycle is ProjectionLifecycle.LIVE:
        pytest.skip("nothing to rebuild")
    stream = await orders.place("A-1", 10)
    # Before a daemon has run.
    assert await orders.latest("A-1") is not None
    await orders.catch_up()
    await orders.store.projection_daemon().rebuild(orders.model)
    async with orders.store.query_session(tenant=orders.tenant) as session:
        order = await session.load(orders.model, stream)
    assert order is not None
    assert order.total == 10
    assert await orders.latest("A-1") == order


@baseline(MAPPED, "a_mapped_key_fetches_an_async_aggregate_through_the_owners_lookup")
@baseline(
    "batch_querying_by_natural_key",
    "fetch_latest_by_natural_keys_in_one_round_trip",
    "async_fetches_by_natural_key_go_anywhere_in_a_batch_beside_an_exclusive_fetch",
)
async def test_a_view_that_uses_the_key_of_the_order(marten_databases: MartenDatabases) -> None:
    store = DocumentStore(
        marten_databases.empty(),
        StoreOptions(schema=f"key_views_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE),
    )
    store.projections.snapshot(GuidOrder, SnapshotLifecycle.INLINE)
    store.projections.snapshot(GuidItems, SnapshotLifecycle.ASYNC)
    orders = Orders(store, ProjectionLifecycle.ASYNC)
    async with store:
        first, second = await orders.place("A-1", 10, 5), await orders.place("A-2", 1)
        async with store.lightweight_session() as session:
            locked, writing, latest, owner, missing = await session.batch(
                session.events.fetch_for_exclusive_writing(GuidOrder, Number("A-1")),
                session.events.fetch_for_writing(GuidItems, Number("A-1")),
                session.events.fetch_latest(GuidItems, Number("A-2")),
                session.events.fetch_latest(GuidOrder, Number("A-2")),
                session.events.fetch_latest(GuidItems, Number("A-3")),
            )
            assert (locked.id, locked.current_version, writing.id) == (first, 3, first)
            assert writing.aggregate == GuidItems(id=first, number=Number("A-1"), items=2)  # type: ignore[arg-type]
            assert latest == GuidItems(id=second, number=Number("A-2"), items=1)  # type: ignore[arg-type]
            assert owner is not None
            assert owner.id == second
            assert await session.events.fetch_latest(GuidOrder, first) == locked.aggregate
            assert missing is None


@baseline(MAPPED, "a_mapped_key_whose_source_is_not_registered_fails_when_the_store_is_built")
async def test_a_view_without_the_order(marten_databases: MartenDatabases) -> None:
    store = DocumentStore(marten_databases.empty(), StoreOptions(schema=f"key_views_{uuid4().hex}"))
    with pytest.raises(ConfigurationError, match="GuidOrder"):
        store.projections.snapshot(GuidItems, SnapshotLifecycle.ASYNC)
